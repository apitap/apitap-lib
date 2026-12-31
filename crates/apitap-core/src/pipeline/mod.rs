//! The one generic transfer driver.
//!
//! Every route runs the same six-phase lifecycle — knobs, probe, lane negotiation,
//! staging, parallel workers over a span queue, count + atomic swap — so it lives here
//! exactly once, generic over [`Source`] and [`Sink`]. Each instantiation is fully
//! monomorphized: the hot loops (the sources' workers and the sinks' loaders) compile
//! to the same code as the hand-written routes they replaced, no dynamic dispatch.
//!
//! Adding a database = implement [`crate::source::Source`] in `source/<name>.rs`
//! and/or [`crate::sink::Sink`] in `sink/<name>.rs`, then add the scheme arms in
//! [`dispatch`] — nothing here changes.

pub(crate) mod dispatch;

use crate::error::{Error, Result};
use crate::plan::{Delta, WireFormat};
use crate::sink::{PipeResidency, Sink};
use crate::source::Source;
use crate::wire::bqparquet::RowGroup;
use crate::{Mode, TableResult, TransferOptions, TransferReport};
use std::future::Future;

/// Credential-free source identity for the destination's state table:
/// `scheme://host:port/db::table`. NEVER includes userinfo.
/// Collapse URL-scheme aliases to one canonical spelling per engine. THE single
/// alias authority: route dispatch and `source_identity` both call it, so an
/// alias spelling can never route one way while forking the watermark identity
/// the other way. Only the routing/identity string is normalized — sinks still
/// parse the original URL (`clickhouse+https` keeps its TLS meaning there).
pub(crate) fn norm(scheme: &str) -> &str {
    match scheme {
        "postgresql" => "postgres",
        "clickhouse+https" => "clickhouse",
        other => other,
    }
}

/// Which SERVER and database a URL points at, normalized — the half of
/// [`source_identity`] that has nothing to do with a table.
///
/// Split out because two mechanisms need the same answer and used to compute it
/// differently, which is the whole of finding A1: `_apitap_state` keyed its
/// watermark on this normalized form while `RunId::mint` hashed the raw URL
/// string. So `postgres://h/db` and `postgresql://h:5432/db?application_name=x`
/// shared one watermark but minted two different `source_hash` values — the
/// concurrency guard read that as fan-in, refused neither run, and both landed
/// the same delta. One normalization, one call site each, and the two can no
/// longer disagree.
///
/// Credentials and query are dropped: they are how the SAME server gets spelled
/// differently, never how two servers differ.
pub(crate) fn source_origin(src_url: &str) -> String {
    match reqwest::Url::parse(src_url) {
        Ok(u) => {
            // Normalize so equivalent URLs yield ONE identity — a scheme alias or an
            // elided default port must not silently fork the watermark.
            let scheme = norm(u.scheme());
            let host = u.host_str().unwrap_or("unknown");
            // Postgres: the server sqlx actually dials (MASTER review M-6) —
            // `?host=`/`port`/`dbname` and PG* override the authority, so two
            // `?host=` servers no longer share one watermark row. The
            // authority's own spelling is kept when it IS the effective host,
            // so existing state rows keep their identity.
            if scheme == "postgres" {
                if let Ok(o) =
                    <sqlx::postgres::PgConnectOptions as std::str::FromStr>::from_str(src_url)
                {
                    let resolved = match o.get_socket() {
                        Some(p) => p.display().to_string(),
                        None => o.get_host().to_string(),
                    };
                    let decoded = crate::wire::walsender::percent_decode(host).unwrap_or_default();
                    let host = if decoded == resolved {
                        host.to_string()
                    } else {
                        resolved
                    };
                    let db = o.get_database().unwrap_or("");
                    return format!("{scheme}://{host}:{}/{db}", o.get_port());
                }
            }
            let port = u.port().unwrap_or(match scheme {
                "postgres" => crate::dialect::postgres::DEFAULT_PORT,
                "mysql" => crate::dialect::mysql::DEFAULT_PORT,
                _ => 0,
            });
            let db = u.path().trim_matches('/');
            format!("{scheme}://{host}:{port}/{db}")
        }
        // Defensive: strip anything before '@' so credentials can never leak.
        Err(_) => src_url.rsplit('@').next().unwrap_or("unknown").to_string(),
    }
}

pub(crate) fn source_identity(src_url: &str, table: &str) -> String {
    let origin = source_origin(src_url);
    // Qualify the table half so 'events' and 'public.events' (the same Postgres
    // table) share one identity. Read the scheme back off the origin rather
    // than re-parsing: it is already normalized there, and an unparseable URL
    // has no scheme to match, which is the pre-existing behaviour.
    let table = if origin.starts_with("postgres://") {
        crate::dialect::postgres::canonical_table(table)
    } else {
        table.to_string()
    };
    format!("{origin}::{table}")
}

/// The container/cgroup memory limit, if one is set (v2 `memory.max`, v1 fallback).
///
/// `APITAP_MEM_BUDGET` overrides it for containers this engine SHARES with a
/// hungry consumer — a polars sink, an embedded engine. The auto-sizing here
/// spends the whole limit on batches and pipes, so on a shared box the cgroup
/// number is the machine's budget, not ours: measured on the TPC-H lake demo,
/// `read().lazy().sink_parquet()` in a 256 MB container is OOM-killed at the
/// cgroup-derived size (and still is at 384 MB, since the batches grow with
/// the box), and lands cleanly with `APITAP_MEM_BUDGET=96M`. Plain bytes, or
/// an `M`/`G` suffix.
pub(crate) fn mem_limit_bytes() -> Option<u64> {
    if let Ok(s) = std::env::var("APITAP_MEM_BUDGET") {
        let s = s.trim();
        let (num, mult) = match s.chars().last() {
            Some('M') | Some('m') => (&s[..s.len() - 1], 1 << 20),
            Some('G') | Some('g') => (&s[..s.len() - 1], 1 << 30),
            _ => (s, 1),
        };
        if let Ok(n) = num.trim().parse::<u64>() {
            if n > 0 {
                return Some(n.saturating_mul(mult));
            }
        }
    }
    if let Ok(s) = std::env::var("APITAP_MEM_LIMIT_MB") {
        if let Ok(mb) = s.trim().parse::<u64>() {
            if mb > 0 {
                return Some(mb.saturating_mul(1 << 20));
            }
        }
    }
    // The root of the cgroup filesystem is the right answer only when this
    // process is in its own cgroup NAMESPACE — Docker's default, and k8s. It
    // is the WRONG answer for `--cgroupns=host`, for
    // `systemd-run --property=MemoryMax=`, for a nested cgroup, and for many
    // CI runners: there `/sys/fs/cgroup/memory.max` is the HOST's limit (or
    // "max"), the real limit sits further down the tree, and auto-sizing then
    // plans for a machine it does not have. Which is why the walk below
    // happens first, and the root files stay as the fallback.
    static CACHED_CGROUP_MEM: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *CACHED_CGROUP_MEM.get_or_init(|| {
        if let Some(n) = cgroup_limit_from_proc() {
            return Some(n);
        }
        if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
            let s = s.trim();
            if s != "max" {
                if let Ok(n) = s.parse::<u64>() {
                    return Some(n);
                }
            }
        }
        if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes") {
            if let Ok(n) = s.trim().parse::<u64>() {
                if n < (1 << 60) {
                    return Some(n);
                }
            }
        }
        None
    })
}

/// The container/cgroup CPU quota, in cores, if one is set.
///
/// v2 answers `cpu.max` as `"<quota> <period>"` in microseconds ("max" = no
/// quota at that level); v1 answers through `cpu.cfs_quota_us` /
/// `cpu.cfs_period_us` on the `cpu` controller's mount. The walk starts at
/// this process's own cgroup — so `--cgroupns=host` and nested slices read
/// their own quota instead of the host root's "max" — and takes the SMALLEST
/// quota on the path to the mount root, the same rule the memory walk uses,
/// because that is what the kernel enforces: a child capped at half a core
/// inside a two-core parent is a half-core. A level that sets none ("max",
/// absent files, a non-positive quota) limits nothing.
///
/// `None` = nothing on the path caps the process, which lane-sizing treats as
/// "spend the memory headroom", not as a limit of zero.
pub(crate) fn cpu_limit_cores() -> Option<f64> {
    static CACHED_CPU_CORES: std::sync::OnceLock<Option<f64>> = std::sync::OnceLock::new();
    *CACHED_CPU_CORES.get_or_init(|| {
        let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
        // v2 unified hierarchy: one "0::<path>" line, one cgroup2 mount.
        if let Some(rel) = own
            .lines()
            .find_map(|l| l.strip_prefix("0::").map(str::trim))
        {
            if let Some((point, root)) = cgroup_mount(&mounts, "cgroup2", None) {
                let rel = rel.strip_prefix(root.as_str()).unwrap_or(rel);
                if let Some(cores) = smallest_cpu_limit_up(&point, rel, true) {
                    return Some(cores);
                }
            }
        }
        // v1 (or the hybrid host's real hierarchy): the process's line for the cpu
        // controller, then the mount whose super-options carry it.
        let rel = own.lines().find_map(|l| {
            let mut f = l.splitn(3, ':');
            f.next()?;
            if !f.next()?.split(',').any(|c| c == "cpu") {
                return None;
            }
            Some(f.next()?.trim().to_string())
        })?;
        let (point, root) = cgroup_mount(&mounts, "cgroup", Some("cpu"))?;
        let rel = rel.strip_prefix(root.as_str()).unwrap_or(&rel);
        smallest_cpu_limit_up(&point, rel, false)
    })
}

/// The `(mount point, root)` of a cgroup hierarchy from `/proc/self/mountinfo`:
/// `fstype` is `cgroup2` (unified) or `cgroup` (v1, where `controller` must be
/// listed in the super-options).
fn cgroup_mount(mounts: &str, fstype: &str, controller: Option<&str>) -> Option<(String, String)> {
    mounts.lines().find_map(|l| {
        let (pre, post) = l.split_once(" - ")?;
        let mut post_f = post.split_whitespace();
        if post_f.next()? != fstype {
            return None;
        }
        if let Some(c) = controller {
            // Super-options are the token after the (single) v1 fstype.
            if !post_f.nth(1)?.split(',').any(|o| o == c) {
                return None;
            }
        }
        let mut pre_f = pre.split_whitespace().skip(3);
        let root = pre_f.next()?.to_string();
        let point = pre_f.next()?.to_string();
        Some((point, root))
    })
}

/// Read the CPU quota at every level from `<mount><rel>` up to `<mount>`, and
/// return the smallest `quota/period` in cores. v2 keeps both numbers in one
/// `cpu.max` file; v1 splits them across the two CFS files.
fn smallest_cpu_limit_up(mount: &str, rel: &str, v2: bool) -> Option<f64> {
    let mut dir = std::path::PathBuf::from(mount);
    dir.push(rel.trim_start_matches('/'));
    let mut best: Option<f64> = None;
    loop {
        let cores = if v2 {
            std::fs::read_to_string(dir.join("cpu.max"))
                .ok()
                .and_then(|s| cpu_max_cores(s.trim()))
        } else {
            cfs_quota_cores(&dir)
        };
        if let Some(c) = cores {
            best = Some(best.map_or(c, |b: f64| b.min(c)));
        }
        if dir.as_os_str().len() <= mount.len() || !dir.pop() {
            break;
        }
    }
    best
}

/// `cpu.max`'s `"<quota> <period>"` in cores; `None` for "max" at this level.
fn cpu_max_cores(s: &str) -> Option<f64> {
    let mut it = s.split_whitespace();
    let quota: u64 = it.next()?.parse().ok()?;
    let period: u64 = it.next()?.parse().ok()?;
    (quota > 0 && period > 0).then(|| quota as f64 / period as f64)
}

/// v1's CFS pair in cores; a non-positive quota (the unconstrained `-1`)
/// limits nothing.
fn cfs_quota_cores(dir: &std::path::Path) -> Option<f64> {
    let quota = std::fs::read_to_string(dir.join("cpu.cfs_quota_us")).ok()?;
    let period = std::fs::read_to_string(dir.join("cpu.cfs_period_us")).ok()?;
    let (q, p) = (
        quota.trim().parse::<i64>().ok()?,
        period.trim().parse::<u64>().ok()?,
    );
    (q > 0 && p > 0).then(|| q as f64 / p as f64)
}

/// Resolve this process's OWN memory cgroup through `/proc/self/cgroup` and
/// `/proc/self/mountinfo`, then take the SMALLEST limit on the path from that
/// cgroup up to the root.
///
/// The smallest wins because that is what the kernel enforces: a container
/// with 8 GB inside a slice capped at 512 MB gets 512 MB, and planning for
/// 8 GB there is how a process ends up OOM-killed by a limit it never read.
///
/// Returns `None` when nothing on the path sets a limit — an unconstrained
/// process, which is not the same as a limit of zero.
fn cgroup_limit_from_proc() -> Option<u64> {
    let mounts = std::fs::read_to_string("/proc/self/mountinfo").ok()?;
    let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;

    // v2: a single "0::<path>" line, one unified hierarchy.
    let v2_path = own
        .lines()
        .find_map(|l| l.strip_prefix("0::").map(|p| p.trim().to_string()));
    if let Some(rel) = v2_path {
        // The mount whose filesystem type is cgroup2 gives the root on disk,
        // and its ROOT field says which part of `rel` is already included in
        // that mount point (the namespace case, where rel is just "/").
        if let Some((mount_point, mount_root)) = cgroup_mount(&mounts, "cgroup2", None) {
            let rel = rel.strip_prefix(&mount_root).unwrap_or(&rel);
            // Fall THROUGH on None rather than returning it. A hybrid host
            // (RHEL/CentOS 8, Amazon Linux 2 — systemd's hybrid mode) mounts
            // cgroup2 at /sys/fs/cgroup/unified with no controllers attached,
            // so `memory.max` does not exist anywhere on that path and this
            // walk finds nothing — while the real limit sits in the v1
            // hierarchy the code below reads. Returning here skipped it, and
            // the caller then planned for the whole machine inside a 256 MB
            // cap: exactly the failure this function was written to prevent.
            if let Some(n) = smallest_limit_up(&mount_point, rel, "memory.max", |v| {
                (v != "max").then(|| v.parse::<u64>().ok()).flatten()
            }) {
                return Some(n);
            }
        }
    }

    // v1: find the line for the memory controller, then the matching mount.
    let rel = own.lines().find_map(|l| {
        let mut f = l.splitn(3, ':');
        f.next()?;
        let ctrls = f.next()?;
        if !ctrls.split(',').any(|c| c == "memory") {
            return None;
        }
        Some(f.next()?.trim().to_string())
    })?;
    let (point, root) = cgroup_mount(&mounts, "cgroup", Some("memory"))?;
    let rel = rel.strip_prefix(&root).unwrap_or(&rel);
    smallest_limit_up(&point, rel, "memory.limit_in_bytes", |v| {
        v.parse::<u64>().ok().filter(|n| *n < (1 << 60))
    })
}

/// Read `file` at every level from `<mount><rel>` up to `<mount>`, and return
/// the smallest value `parse` accepts.
fn smallest_limit_up(
    mount: &str,
    rel: &str,
    file: &str,
    parse: impl Fn(&str) -> Option<u64>,
) -> Option<u64> {
    let mut dir = std::path::PathBuf::from(mount);
    dir.push(rel.trim_start_matches('/'));
    let mut best: Option<u64> = None;
    loop {
        if let Ok(s) = std::fs::read_to_string(dir.join(file)) {
            if let Some(n) = parse(s.trim()) {
                best = Some(best.map_or(n, |b: u64| b.min(n)));
            }
        }
        if dir.as_os_str().len() <= mount.len() || !dir.pop() {
            break;
        }
    }
    best
}

/// The whole-process reserve every lane keeps before pipes are paid for.
pub(crate) const RESERVE: u64 = 40 << 20;
/// The measured chunk-scale whole-pipe term of the pg→ch ladder: encode
/// buffers, channel slots, HTTP/COPY write buffers. Budgets are MEASURED, not
/// guessed — whole-container cgroup `memory.peak` on the 100 GB pg→ch ladder
/// (benchmarks/profiling.md): 1 pipe 44.1 MB, 2 pipes 72.4 MB, 3 pipes 113.6 MB,
/// 5 pipes 170.8 MB → ~29-32 MB marginal per pipe at the 4 MiB default chunk,
/// ~40 MB base. 10× chunk per pipe + the reserve covers the worst measured cell
/// with ≥25% headroom: a 128 MB cap auto-runs 2 pipes (measured peak 72.4 MB —
/// the old 96 MiB reserve forced 1 pipe and doubled the wall time), 256 MB still
/// picks the proven 5, and 44-80 MB caps stay at 1.
pub(crate) const PIPE_CHUNKS: u64 = 10;
/// The 0.56.0 default chunk; memory-starved auto runs can thin to [`THIN_CHUNK`]
/// because pipes are worth more than buffer depth — measured (10M pg→ch): a
/// 128 MB cap runs 2×4 MiB in 30.7 s vs 4×2 MiB in 24.4 s; an 80 MB cap 1×4 MiB
/// in 57.4 s vs 2×2 MiB in 31.3 s, peaks ≤61% of the cap. Routes whose CPU ask
/// is already satisfied never take this path, so big boxes keep the deeper
/// buffers.
const DEFAULT_CHUNK: usize = 4 << 20;
const THIN_CHUNK: usize = 2 << 20;

/// The Arrow read lane's swept calibration, moved here verbatim from
/// read_impl.rs; the read path hands [`fit`] this price instead of the transfer
/// model's. RE-CALIBRATED 2026-08-08: the previous model (40 MB reserve,
/// 36 MB/pipe → 6 pipes at 256 MB) was fitted against an engine that no longer
/// exists: it recorded 6 pipes peaking at 211 MB, and the same 6 pipes now peak
/// at 133 MB. Buffer recycling and the frame-native rows freed that headroom,
/// and nothing ever spent it — so every tier was running short of pipes.
///
/// Re-swept on the 10M × 15-col read leg at 0.5 core, 2-3 interleaved rounds per
/// point, peak RSS from cgroup memory.peak:
///   256 MB:  2 → 38.6s/92MB   4 → 23.3s/107MB  6 → 13.5s/133MB
///            8 → 12.4s/190MB 12 → 12.4s/222MB 16 → 12.7s/252MB
///   128 MB:  2 → 37.5s/59MB   3 → 24.2s/68MB   4 → 22.9s/72MB
///            5 → 15.3s/85MB   6 → 13.4s/106MB
///    64 MB:  1 → 48.1s/31MB   2 → 41.2s/44MB
/// 16 MB reserve + 22 MB/pipe lands on 8 / 5 / 2 — each one measured, none
/// peaking past 74% of its cage, and the reserve keeps a sub-60 MB budget on the
/// single pipe the 44 MB floor needs. The cap stays at 8 because past the knee
/// memory buys nothing: at 256 MB, 12 pipes is no faster than 8 and 16 is SLOWER
/// at 99% of the cage.
pub(crate) const READ_RESERVE: u64 = 16 << 20;
pub(crate) const READ_PIPE: u64 = 22 << 20;
pub(crate) const READ_PIPE_CAP: usize = 8;

/// One price function for every lane: the reserve the whole process keeps, the
/// pipeline's chunk-scale term per pipe, and what the sink's loader declares it
/// holds on top ([`crate::sink::Sink::pipe_residency`]).
#[derive(Clone, Copy, Debug)]
pub(crate) struct PipeCost {
    pub reserve: u64,
    pub pipe_chunks: u64,
    pub residency: PipeResidency,
}

impl PipeCost {
    pub(crate) const fn transfer(r: PipeResidency) -> Self {
        Self {
            reserve: RESERVE,
            pipe_chunks: PIPE_CHUNKS,
            residency: r,
        }
    }
    pub(crate) const READ: Self = Self::read_with(0);
    /// The read lane's price with the consumer's own residency beside it:
    /// what the code consuming the batches holds whatever the pipe count
    /// (to_parquet's writer, measured ~85 MB at the cage, against an Arrow
    /// drain's ~0). Round I: the swept read price was calibrated on the drain,
    /// so a to_parquet consumer planned 8 pipes at 256 MB and peaked at
    /// 212-230 MB; the per-pipe slope (~16.5 MB) is the same for both
    /// consumers, so only the reserve differs.
    pub(crate) const fn read_with(consumer: u64) -> Self {
        Self {
            reserve: READ_RESERVE.saturating_add(consumer),
            pipe_chunks: 0,
            residency: PipeResidency {
                fixed: READ_PIPE,
                per_row_group: 0,
                chunks: 0,
            },
        }
    }
    pub(crate) fn pipe_bytes(&self, chunk: usize, rg: RowGroup) -> u64 {
        let r = &self.residency;
        (self.pipe_chunks + r.chunks) * chunk as u64 + r.fixed + r.per_row_group * rg.bytes() as u64
    }
    fn allowed(&self, chunk: usize, rg: RowGroup, mem: u64) -> u64 {
        mem.saturating_sub(self.reserve) / self.pipe_bytes(chunk, rg).max(1)
    }
    /// The row-group ladder this lane may walk: the full one when the sink has a
    /// row group to price, else only the top rung (so `fit`'s result is unique).
    fn rungs(&self) -> &'static [RowGroup] {
        if self.residency.per_row_group > 0 {
            &RowGroup::LADDER
        } else {
            &RowGroup::LADDER[..1]
        }
    }
    fn largest_rung(&self, chunk: usize, pipes: u64, mem: u64) -> Option<RowGroup> {
        self.rungs()
            .iter()
            .copied()
            .find(|&rg| self.allowed(chunk, rg, mem) >= pipes)
    }
}

/// The planner's answer: the chunk and parquet row-group size one pipe gets, and
/// how many pipes run. The parquet sinks read `row_group`; the pooled sinks read
/// `pipes`; both were priced by the same [`PipeCost`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PipeShape {
    pub chunk: usize,
    pub row_group: RowGroup,
    pub pipes: usize,
}

impl PipeShape {
    pub(crate) fn model_peak(&self, cost: &PipeCost) -> u64 {
        self.pipes as u64 * cost.pipe_bytes(self.chunk, self.row_group) + cost.reserve
    }
}

/// Pure. Enumeration order is the tie-break: fat before thin, larger row group
/// before smaller. A candidate replaces the best only on STRICTLY more pipes.
/// That is 0.56.0's `thin > fat` and "big boxes keep the deeper buffers", and it
/// makes the row group irrelevant for STREAMING. Scores are clamped to ≥1
/// exactly like 0.56.0's `allowed.max(1)`. One pipe always runs, with the fat
/// chunk (measured at 44-80 MB, profiling.md), and its row group is the largest
/// rung one fat pipe fits, else the floor.
pub(crate) fn fit(
    ask: usize,
    pinned: Option<usize>,
    mem: Option<u64>,
    cost: &PipeCost,
) -> PipeShape {
    let ask = ask.max(1) as u64;
    let fat = pinned.unwrap_or(DEFAULT_CHUNK);
    let only = [fat];
    let both = [DEFAULT_CHUNK, THIN_CHUNK];
    let chunks: &[usize] = if pinned.is_some() { &only } else { &both };
    let rungs = cost.rungs();
    let Some(mem) = mem else {
        return PipeShape {
            chunk: fat,
            row_group: rungs[0],
            pipes: ask as usize,
        };
    };
    let mut best = (0u64, fat, rungs[0]);
    for &c in chunks {
        for &rg in rungs {
            let s = cost.allowed(c, rg, mem).min(ask).max(1);
            if s > best.0 {
                best = (s, c, rg);
            }
        }
    }
    if best.0 <= 1 {
        // The documented one-pipe floor: the fat chunk and the largest rung one
        // fat pipe fits (else the smallest rung). A cage below one pipe's price
        // runs above the model — the pre-0.57 behaviour, stated in §8.
        let rg = cost
            .largest_rung(fat, 1, mem)
            .unwrap_or(*rungs.last().expect("ladder"));
        return PipeShape {
            chunk: fat,
            row_group: rg,
            pipes: 1,
        };
    }
    PipeShape {
        chunk: best.1,
        row_group: best.2,
        pipes: best.0 as usize,
    }
}

/// An EXPLICIT parallel is never overridden. Its row group is the largest rung
/// whose p pipes fit, else the floor. A note is printed only when the engine
/// chose a smaller row group, i.e. never on a STREAMING route.
fn explicit(p: usize, pinned: Option<usize>, mem: Option<u64>, cost: &PipeCost) -> PipeShape {
    let chunk = pinned.unwrap_or(DEFAULT_CHUNK);
    let rungs = cost.rungs();
    let row_group = match mem {
        None => rungs[0],
        Some(m) => cost
            .largest_rung(chunk, p as u64, m)
            .unwrap_or(*rungs.last().expect("ladder")),
    };
    if row_group != rungs[0] {
        let m = mem.expect("smaller rung implies a limit");
        if cost.allowed(chunk, row_group, m) >= p as u64 {
            crate::progress::note(&format!(
                "parallel={p}: parquet row groups sized to {} MiB so {p} pipes fit the {} MiB memory limit",
                row_group.bytes() >> 20,
                m >> 20
            ));
        } else {
            crate::progress::note(&format!(
                "parallel={p} is more than this destination's memory model fits in {} MiB ({} pipes); running {p} as asked with {} MiB row groups",
                m >> 20,
                fit(p, pinned, mem, cost).pipes,
                row_group.bytes() >> 20
            ));
        }
    }
    PipeShape {
        chunk,
        row_group,
        pipes: p,
    }
}

/// Per-route tuning that is legitimately different between routes (measured, not
/// guessed — see benchmarks/README.md).
pub(crate) struct Profile {
    /// CPU-count → auto pipe count (before the memory cap).
    pub auto_parallel: fn(usize) -> usize,
    /// Spans per pipe in the work queue. >1 = tail balancing; 1 = one span per pipe.
    pub span_mult: usize,
    /// Most pipes ONE TABLE can use. Single-stream sources (a CSV file, a sheet
    /// tab) set 1: a multi-table budget then bounds tables-in-flight instead of
    /// letting one big file ask for the whole budget, convoy the fair semaphore
    /// behind its dead ask, and stream alone anyway. `usize::MAX` = no cap.
    pub table_pipe_cap: usize,
}

/// Resolve the knobs every route shares. An explicit `parallel` is never
/// overridden; the auto value is fitted to the cgroup budget with what the
/// destination holds per pipe priced in — a 256 MB container at the CPU-derived
/// pipe count was OOM-killed before this, and four parquet pipes were invisible
/// to the old price (0.56.0 audit §3.15).
pub(crate) fn knobs(
    opts: &TransferOptions,
    profile: &Profile,
    residency: PipeResidency,
) -> Result<PipeShape> {
    knobs_denom(opts, profile, residency, 1)
}

/// [`knobs`] with the memory budget divided by `denom`: a slots=N retry's
/// bootstrap loads whole tables while its N-1 sibling groups drain beside it
/// in the same process, and the cage ceiling must hold for the SUM — so the
/// nested load plans against its share exactly the way the drains divide
/// their window bytes (deep review 3, D18 finding 1). `denom` = 1 is every
/// other caller: a first-run slots=N bootstrap reads 0 draining siblings
/// (they are parked on the bootstrap turn holding ~nothing) and keeps the
/// full single-table plan. An uncapped process divides nothing — there is no
/// cage to share — and an explicit `parallel` is never overridden, only its
/// row groups are fitted to the share.
pub(crate) fn knobs_denom(
    opts: &TransferOptions,
    profile: &Profile,
    residency: PipeResidency,
    denom: usize,
) -> Result<PipeShape> {
    if opts.parallel == Some(0) {
        return Err(Error::InvalidInput("parallel must be at least 1".into()));
    }
    let pinned = opts.chunk_bytes.map(|c| c.max(64 * 1024));
    let (cost, mem) = (
        PipeCost::transfer(residency),
        mem_limit_bytes().map(|m| m / (denom as u64).max(1)),
    );
    let shape = match opts.parallel {
        Some(p) => explicit(p, pinned, mem, &cost),
        None => fit((profile.auto_parallel)(num_cpus::get()), pinned, mem, &cost),
    };
    // APITAP_DEBUG already exists (lease.rs); the leg records this line as a
    // server-side fact about the plan.
    if std::env::var_os("APITAP_DEBUG").is_some() {
        eprintln!(
            "[plan] chunk={}KiB row_group={}MiB pipes={} model_peak={}MiB mem_limit={}",
            shape.chunk >> 10,
            shape.row_group.bytes() >> 20,
            shape.pipes,
            shape.model_peak(&cost) >> 20,
            mem.map_or("none".into(), |m| format!("{}MiB", m >> 20))
        );
    }
    Ok(shape)
}

fn format_negotiation_error(
    engine: &str,
    offered: &[&str],
    rejected: &[crate::plan::RejectedCol],
) -> Error {
    if !rejected.is_empty() {
        let prefix = format!("no common wire format for {engine} → this destination. ");
        return Error::InvalidInput(format!(
            "{prefix}{}",
            crate::plan::format_wire_rejection(rejected, prefix.chars().count(), "")
        ));
    }
    Error::InvalidInput(format!(
        "no common wire format for {engine} → this destination (it accepts: {}). \
         Other causes: a column type excluded from a lane, or gcs:// without \
         format=parquet — see the route matrix in docs/usage.md",
        offered.join(", ")
    ))
}

fn negotiation_error<S: Source, K: Sink>(
    src: &S,
    sink: &K,
    plan: &crate::plan::TablePlan,
) -> Error {
    let mut offered = Vec::new();
    let mut rejected: Vec<crate::plan::RejectedCol> = Vec::new();
    for &f in sink.accepts() {
        offered.push(match f {
            WireFormat::PgCopyBinary => "binary COPY",
            WireFormat::RowBinary => "RowBinary",
            WireFormat::TabSeparated => "PG text",
            WireFormat::MyTsv => "MySQL text",
        });
        let cols = if src.can_produce(plan, f) && !sink.lane_ok(plan, f) {
            sink.lane_rejected_cols(plan, f)
        } else if !src.can_produce(plan, f) {
            src.uncovered_cols(plan, f)
        } else {
            Vec::new()
        };
        for col in cols {
            rejected.push(col);
        }
    }
    format_negotiation_error(plan.engine, &offered, &rejected)
}

pub(crate) const BOOTSTRAP_EXIT_ERR: &str = "bootstrap cancelled: process exit requested";

pub(crate) fn bootstrap_exit_error() -> Error {
    Error::Transfer(BOOTSTRAP_EXIT_ERR.into())
}

/// True for a secondary cancellation error emitted by a sibling table/worker
/// after another table in the same bootstrap group already failed.
pub(crate) fn is_bootstrap_sibling_cancel_msg(m: &str) -> bool {
    m.contains("a sibling worker failed first")
        || m.contains("a sibling table bootstrap failed first")
}

pub(crate) fn is_bootstrap_sibling_cancel(e: &Error) -> bool {
    matches!(e, Error::Transfer(m) if is_bootstrap_sibling_cancel_msg(m))
}

type BeforeReleaseHook =
    Box<dyn FnOnce() -> std::pin::Pin<Box<dyn Future<Output = bool> + Send>> + Send>;

/// Shared cancellation and pre-release coordination for ONE CDC initial
/// bootstrap group. Never used by bulk full loads or Resync.
///
/// Guarantees strict cleanup ordering on both normal bootstrap errors and
/// process-exit shutdown:
/// (a) cancel copy & close walsender -> (b) conditional drop_slot ->
/// (c) release destination marker -> (d) best-effort run-id file cleanup.
pub(crate) struct BootstrapCtrl {
    cancelled: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
    fenced_reason: std::sync::Mutex<Option<String>>,
    iceberg_epoch: std::sync::Mutex<Option<crate::ice_marker::EpochLease>>,
    group_markers: std::sync::Mutex<Option<std::sync::Arc<crate::sink::iceberg::GroupMarkerHandle>>>,
    first_err: std::sync::Mutex<Option<(String, String)>>,
    before_release_done: tokio::sync::OnceCell<()>,
    before_release_ok: std::sync::atomic::AtomicBool,
    before_release: tokio::sync::Mutex<Option<BeforeReleaseHook>>,
}

impl BootstrapCtrl {
    pub(crate) fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            cancelled: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
            fenced_reason: std::sync::Mutex::new(None),
            iceberg_epoch: std::sync::Mutex::new(None),
            group_markers: std::sync::Mutex::new(None),
            first_err: std::sync::Mutex::new(None),
            before_release_done: tokio::sync::OnceCell::new(),
            before_release_ok: std::sync::atomic::AtomicBool::new(true),
            before_release: tokio::sync::Mutex::new(None),
        })
    }

    pub(crate) fn with_before_release<F, Fut>(hook: F) -> std::sync::Arc<Self>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = bool> + Send + 'static,
    {
        std::sync::Arc::new(Self {
            cancelled: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
            fenced_reason: std::sync::Mutex::new(None),
            iceberg_epoch: std::sync::Mutex::new(None),
            group_markers: std::sync::Mutex::new(None),
            first_err: std::sync::Mutex::new(None),
            before_release_done: tokio::sync::OnceCell::new(),
            before_release_ok: std::sync::atomic::AtomicBool::new(true),
            before_release: tokio::sync::Mutex::new(Some(Box::new(move || Box::pin(hook())))),
        })
    }

    pub(crate) fn set_group_markers(
        &self,
        gm: Option<std::sync::Arc<crate::sink::iceberg::GroupMarkerHandle>>,
    ) {
        *self.group_markers.lock().unwrap_or_else(|e| e.into_inner()) = gm;
    }

    pub(crate) fn group_markers(
        &self,
    ) -> Option<std::sync::Arc<crate::sink::iceberg::GroupMarkerHandle>> {
        self.group_markers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn set_iceberg_epoch(&self, lease: Option<crate::ice_marker::EpochLease>) {
        *self.iceberg_epoch.lock().unwrap_or_else(|e| e.into_inner()) = lease;
    }

    pub(crate) fn iceberg_epoch(&self) -> Option<crate::ice_marker::EpochLease> {
        self.iceberg_epoch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn mark_fenced(&self, reason: &str) {
        {
            let mut slot = self.fenced_reason.lock().unwrap_or_else(|e| e.into_inner());
            if slot.is_none() {
                *slot = Some(reason.to_string());
            }
        }
        self.cancel();
    }

    pub(crate) fn is_fenced(&self) -> bool {
        self.fenced_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    pub(crate) fn fenced_reason(&self) -> Option<String> {
        self.fenced_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Record the first real table failure BEFORE cancelling siblings or
    /// closing the walsender, so a sibling that later fails with a secondary
    /// cancellation or snapshot-closed error cannot mask the root cause.
    pub(crate) fn record_first_err(&self, table: &str, msg: &str) {
        if crate::shutdown::process_exit_requested() {
            return;
        }
        if is_bootstrap_sibling_cancel_msg(msg) {
            return;
        }
        let mut slot = self.first_err.lock().unwrap_or_else(|e| e.into_inner());
        if slot.is_none() {
            *slot = Some((table.to_string(), msg.to_string()));
        }
    }

    pub(crate) fn first_err(&self) -> Option<(String, String)> {
        self.first_err.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub(crate) fn cancel(&self) {
        self.cancelled
            .store(true, std::sync::atomic::Ordering::Release);
        self.notify.notify_waiters();
    }

    pub(crate) async fn wait_cancelled(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_cancelled() { return; }
            tokio::select! { biased; _ = crate::shutdown::wait_process_exit() => return, _ = notified => {} }
            if self.is_cancelled() { return; }
        }
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(std::sync::atomic::Ordering::Acquire)
            || crate::shutdown::process_exit_requested()
    }

    pub(crate) fn cancel_error(&self) -> Error {
        if let Some(reason) = self.fenced_reason() {
            Error::Fenced(reason)
        } else if crate::shutdown::process_exit_requested() {
            bootstrap_exit_error()
        } else {
            Error::Transfer(
                "cancelled: a sibling table bootstrap failed first — its error is the one reported"
                    .into(),
            )
        }
    }

    /// Execute the pre-release hook at most once; concurrent callers await
    /// the same `OnceCell` so no sibling releases its destination marker
    /// before the hook (walsender close + conditional `drop_slot`) finishes.
    pub(crate) async fn run_before_release(&self) -> bool {
        let _ = self
            .before_release_done
            .get_or_init(|| async {
                let hook = self.before_release.lock().await.take();
                if let Some(h) = hook {
                    let ok = h().await;
                    self.before_release_ok.store(ok, std::sync::atomic::Ordering::Release);
                }
            })
            .await;
        self.before_release_ok.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Await `fut` normally while the process is alive. If process exit was
/// already requested or fires while `fut` is in flight, bound the remaining
/// wait to `min(grace, exit_remaining(PROCESS_EXIT_BUDGET) - reserve)`
/// evaluated when shutdown triggers.
///
/// Uses `biased;` checking `wait_process_exit()` first so when process exit
/// is already active and the post-reserve budget is zero, `fut` is never
/// polled (avoiding starting new network I/O with zero time left).
pub(crate) async fn await_with_shutdown_grace_reserved<F, T>(
    fut: F,
    grace: std::time::Duration,
    reserve: std::time::Duration,
) -> std::result::Result<T, ()>
where
    F: Future<Output = T>,
{
    tokio::pin!(fut);
    tokio::select! {
        biased;
        _ = crate::shutdown::wait_process_exit() => {
            let rem = crate::shutdown::exit_remaining(
                crate::shutdown::PROCESS_EXIT_BUDGET,
            )
            .saturating_sub(reserve)
            .min(grace);
            if rem.is_zero() {
                return Err(());
            }
            match tokio::time::timeout(rem, &mut fut).await {
                Ok(res) => Ok(res),
                Err(_) => Err(()),
            }
        }
        res = &mut fut => Ok(res),
    }
}

/// Await an already-started publish/commit future without cancelling it
/// unless process exit has been requested AND `grace` elapses while still
/// in flight. Returns `Ok(val)` if the future settled, or `Err(())` if
/// process exit was requested and `grace` expired while still unsettled.
pub(crate) async fn await_with_shutdown_grace<F, T>(
    fut: F,
    grace: std::time::Duration,
) -> std::result::Result<T, ()>
where
    F: Future<Output = T>,
{
    await_with_shutdown_grace_reserved(fut, grace, std::time::Duration::ZERO).await
}

async fn race_cancel<T>(bootstrap: &Option<std::sync::Arc<BootstrapCtrl>>, fut: impl Future<Output = Result<T>>) -> Result<T> {
    match bootstrap {
        Some(c) => { tokio::select! { biased; _ = c.wait_cancelled() => Err(c.cancel_error()), r = fut => r } }
        None => crate::shutdown::race_exit(fut).await.unwrap_or_else(|()| Err(bootstrap_exit_error())),
    }
}

/// B351: Result of probing unfiltered `M = MAX(cursor)` on the source during
/// `run_many`'s pre-phase, along with the exact instant the probe finished so
/// `run_inner` sleeps only the remaining time until `probed_at + L` (and sleeps
/// 0 when `M <= watermark` or `Empty`).
struct PreprobedAppend {
    probe: crate::plan::AppendMaxProbe,
    probed_at: std::time::Instant,
}

/// B351: Wait `dur` so in-flight source transactions with cursor `<= M` can
/// commit before opening the read snapshot, racing against process exit,
/// `BootstrapCtrl` cancellation, and `shutdown::requested()`.
async fn append_settle_wait(
    dur: std::time::Duration,
    bootstrap: &Option<std::sync::Arc<BootstrapCtrl>>,
) -> Result<()> {
    if dur.is_zero() {
        return Ok(());
    }
    let sleep_fut = async {
        let deadline = tokio::time::Instant::now() + dur;
        loop {
            if crate::shutdown::requested() {
                return Err(bootstrap_exit_error());
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Ok(());
            }
            let step = (deadline - now).min(std::time::Duration::from_millis(25));
            tokio::time::sleep(step).await;
        }
    };
    race_cancel(bootstrap, sleep_fut).await
}

/// The whole transfer, once: probe → negotiate → stage → fan out → count → swap.
/// `started` is taken by the caller BEFORE connecting, so `elapsed_ms` includes
/// connection time (as the report always has). Borrows the source so a multi-table
/// run can drive many tables through one source (and its one pool).
///
/// `resolve` picks the FINAL pipe count once the real span count is known:
/// a single-table run passes `|n| parallel.min(n).max(1)` (the old behavior);
/// a multi-table run re-fits its budget grant there (see [`Grant::resize`]).
#[allow(clippy::too_many_arguments)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub(crate) async fn run<S: Source, K: Sink, R: FnOnce(usize) -> usize>(
    src: &S,
    sink: K,
    table: &str,
    opts: &TransferOptions,
    profile: &Profile,
    chunk: usize,
    parallel: usize,
    resolve: R,
    started: std::time::Instant,
    source_id: &str,
    bootstrap: Option<std::sync::Arc<BootstrapCtrl>>,
) -> Result<TransferReport> {
    let settle_dur = if opts.mode == Mode::Append {
        std::time::Duration::from_secs(opts.append_settle_secs)
    } else {
        std::time::Duration::ZERO
    };
    run_inner(
        src,
        sink,
        table,
        opts,
        profile,
        chunk,
        parallel,
        resolve,
        started,
        source_id,
        bootstrap,
        settle_dur,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_inner<S: Source, K: Sink, R: FnOnce(usize) -> usize>(
    src: &S,
    mut sink: K,
    table: &str,
    opts: &TransferOptions,
    profile: &Profile,
    chunk: usize,
    parallel: usize,
    resolve: R,
    started: std::time::Instant,
    source_id: &str,
    bootstrap: Option<std::sync::Arc<BootstrapCtrl>>,
    settle_dur: std::time::Duration,
    preprobed: Option<PreprobedAppend>,
) -> Result<TransferReport> {
    let check_bootstrap_cancel = || -> Result<()> {
        if let Some(ctrl) = &bootstrap {
            if ctrl.is_cancelled() {
                return Err(ctrl.cancel_error());
            }
        } else if crate::shutdown::process_exit_requested() {
            return Err(bootstrap_exit_error());
        }
        Ok(())
    };
    check_bootstrap_cancel()?;
    let mut plan = race_cancel(&bootstrap, src.probe(table)).await?;
    // An incremental run auto-picks only a single-column key (D6); a replace
    // still splits its read on any lone integer key column.
    // A source may name its own split column (ClickHouse: the leading
    // sorting key, the only split that prunes granules); a replace keeps it
    // when there is no lone integer key, instead of reading one stream (D26).
    plan.cursor = opts.cursor.clone().or_else(|| match opts.mode {
        Mode::Replace => plan.single_int_pk().or_else(|| plan.cursor.clone()),
        _ => plan.auto_cursor(),
    });
    // The source's own view of the cursor, before the sink rewrites the
    // column flags for its DDL (see `TablePlan::source_cursor_nullable`).
    if plan.cursor_col.is_none() {
        plan.cursor_col = plan.cursor_plan().cloned();
    }
    sink.adjust_plan(&mut plan);

    // Incremental resolution: find the watermark in the DESTINATION (stateless — no
    // side files, no meta tables), or bootstrap as a full replace when the table
    // doesn't exist yet.
    let mut mode = opts.mode;
    let mut delta: Option<Delta> = None;
    // For the post-announcement re-read (R2-3): the cursor the state row was
    // read with, and the watermark it held then.
    let mut incremental: Option<(String, Option<String>)> = None;
    if mode != Mode::Replace {
        let cursor = plan.cursor.clone().ok_or_else(|| {
            Error::InvalidInput(
                "append/merge needs a cursor column: pass cursor=... (integer or \
                 timestamp) or give the table a single-column integer primary key"
                    .into(),
            )
        })?;
        let cursor_col = plan
            .cols
            .iter()
            .find(|c| c.name == cursor)
            .cloned()
            .ok_or_else(|| {
                Error::InvalidInput(format!("cursor column '{cursor}' not in source table"))
            })?;
        let quoted = src.cursor_quoted(&cursor_col.udt)?;
        let st =
            race_cancel(&bootstrap, sink.dest_state(&mut plan, mode, &cursor, source_id)).await?;
        // This read happens BEFORE `prepare` announces the run, and a peer
        // can commit the table in between — its staging is then gone, the
        // peer check below sees nothing, and this run loads (W, W2] a second
        // time on a keyless table (review round 2 R2-3). The re-read after
        // the announcement compares against this.
        incremental = Some((cursor.clone(), st.watermark.clone()));
        let lower_literal = if !st.exists {
            mode = Mode::Replace; // first run: bootstrap the table with a full load
            None
        } else if let Some(wm) = st.watermark.as_deref() {
            let literal = if quoted {
                // Per-dialect: the source's own parser decides what has to be
                // escaped, and it is the source this clause is sent to.
                src.cursor_literal(wm)
            } else {
                // The watermark comes from destination DATA — never embed it raw
                // without proving it is the number it claims to be.
                wm.parse::<i128>().map_err(|_| {
                    Error::InvalidInput(format!(
                        "destination watermark '{wm}' is not an integer — the cursor \
                         column's types have drifted; run once with mode='replace'"
                    ))
                })?;
                wm.to_string()
            };
            Some(literal)
        } else {
            None
        };

        // B351: Append-only data-derived upper bound `M = MAX(cursor)` + settle
        // delay `L` (`Mode::Merge` is explicitly excluded). Zero extra
        // `dest_state` queries: `run_many` pre-phase probes only source
        // `MAX(cursor)` + `probed_at`, and we compare `M` against `st.watermark`
        // here after the single normal `dest_state`.
        if opts.mode == Mode::Append && !settle_dur.is_zero() {
            let (probe, probed_at) = match preprobed {
                Some(pre) => (pre.probe, pre.probed_at),
                None => {
                    let p = race_cancel(
                        &bootstrap,
                        src.probe_append_max_cursor(table, &cursor_col, None),
                    )
                    .await?;
                    (p, std::time::Instant::now())
                }
            };
            match probe {
                crate::plan::AppendMaxProbe::Empty if st.exists && st.watermark.is_some() => {
                    // Watermarked Append with NULL MAX(cursor) (empty / all-NULL source):
                    // skip settle wait (0 wait) and finish cleanly with 0 rows.
                    return Ok(TransferReport {
                        rows: 0,
                        elapsed_ms: started.elapsed().as_millis() as u64,
                        parallel: 0,
                    });
                }
                crate::plan::AppendMaxProbe::Bound(ref upper_lit)
                    if st.exists
                        && lower_literal.as_deref().is_some_and(|lo| {
                            crate::plan::append_upper_le_watermark(upper_lit, lo, quoted)
                                == Some(true)
                        }) =>
                {
                    // No new rows above watermark (`M <= wm`, including unchanged
                    // table or deleted-tail): skip settle wait (0 wait) and finish
                    // cleanly with 0 rows.
                    return Ok(TransferReport {
                        rows: 0,
                        elapsed_ms: started.elapsed().as_millis() as u64,
                        parallel: 0,
                    });
                }
                crate::plan::AppendMaxProbe::Bound(upper_lit) => {
                    let rem = (probed_at + settle_dur)
                        .saturating_duration_since(std::time::Instant::now());
                    append_settle_wait(rem, &bootstrap).await?;
                    delta = match lower_literal {
                        Some(lo) => Some(Delta {
                            col: cursor,
                            op: ">",
                            literal: lo,
                            upper_literal: Some(upper_lit),
                        }),
                        // First / unwatermarked copy keeps lower bound OPEN and
                        // includes `OR cursor IS NULL`.
                        None => Some(Delta {
                            col: cursor,
                            op: "",
                            literal: String::new(),
                            upper_literal: Some(upper_lit),
                        }),
                    };
                }
                crate::plan::AppendMaxProbe::Empty | crate::plan::AppendMaxProbe::Unsupported => {
                    // First copy with empty/all-NULL table stays unfiltered (`delta = None`);
                    // unsafe/unsupported cursor literal falls back cleanly to unbounded Append.
                    if let Some(lo) = lower_literal {
                        delta = Some(Delta {
                            col: cursor,
                            op: ">",
                            literal: lo,
                            upper_literal: None,
                        });
                    }
                }
            }
        } else if let Some(lo) = lower_literal {
            delta = Some(Delta {
                col: cursor,
                op: if mode == Mode::Merge { ">=" } else { ">" },
                literal: lo,
                upper_literal: None,
            });
        } // exists but empty: full read, incremental landing
    }

    let format = sink
        .accepts()
        .iter()
        .copied()
        .find(|f| sink.lane_ok(&plan, *f) && src.can_produce(&plan, *f))
        .ok_or_else(|| negotiation_error(src, &sink, &plan))?;
    let lane = src.plan_lane(&plan, format);

    // A single-table run has no denominator yet (the multi-table path sets the
    // run-wide sum before any table starts, and first-writer-wins keeps this
    // from overwriting it). One catalog query buys the percent readout, and
    // only when someone is watching.
    if crate::progress::is_on() {
        if let Ok(cat) = race_cancel(&bootstrap, src.catalog(None, Some(&[table.to_string()]))).await {
            crate::progress::set_total_estimate(cat.first().map(|(_, est)| *est).unwrap_or(-1));
        }
    }

    check_bootstrap_cancel()?;
    if let Err(e) = sink.prepare(&plan, &lane, opts.durable, mode).await {
        // `prepare` announced this run before it scanned, and it did not get to
        // the point where something else makes the run visible. Take the
        // announcement back, or the next run of this table refuses over a run
        // that never started — see `Sink::release_lock`.
        if let Some(ctrl) = &bootstrap {
            if matches!(&e, Error::Fenced(_)) {
                ctrl.mark_fenced(&e.to_string());
            } else {
                ctrl.record_first_err(table, &e.to_string());
                ctrl.cancel();
                if !ctrl.is_fenced() {
                    ctrl.run_before_release().await;
                }
            }
        }
        sink.release_lock().await;
        return Err(e);
    }

    // The announcement is visible now; re-read the state row the load's delta
    // was built from. A peer that committed between that read and the
    // announcement removed its staging, so nothing else refuses this run —
    // and the load would repeat (W, W2] on a keyless table, silently (review
    // round 2 R2-3; the residual window between this re-read and the
    // finalize's own write is what the PG-side CAS follow-up closes).
    //
    // Both exits below leave AFTER `prepare` created staging, which is this
    // run's announcement from here on: they go through `discard`, or the
    // leftover reads as a live peer and every later run of the table refuses
    // (MASTER review M-33 — the refusal itself used to leave it).
    if let Some((cursor, wm_read)) = &incremental {
        let st2 = match race_cancel(&bootstrap, sink.dest_state(&mut plan, mode, cursor, source_id)).await {
            Ok(st) => st,
            Err(e) => {
                if let Some(ctrl) = &bootstrap {
                    if matches!(&e, Error::Fenced(_)) {
                        ctrl.mark_fenced(&e.to_string());
                    } else {
                        ctrl.record_first_err(table, &e.to_string());
                        ctrl.cancel();
                        if !ctrl.is_fenced() {
                            ctrl.run_before_release().await;
                        }
                    }
                }
                abandon_staging(&sink, table).await;
                return Err(e);
            }
        };
        if watermark_moved(wm_read, &st2.watermark) {
            let err = Error::InvalidInput(
                "another run committed this destination between this load's \
                 watermark read and its announcement — loading now would repeat \
                 the changes it already landed (duplicate rows on a keyless \
                 table). Its staging is gone, so nothing else can refuse this \
                 run; apitap refuses here. Re-run: the watermark this run would \
                 have read is the one the peer wrote."
                    .into(),
            );
            if let Some(ctrl) = &bootstrap {
                ctrl.record_first_err(table, &err.to_string());
                ctrl.cancel();
                if !ctrl.is_fenced() {
                    ctrl.run_before_release().await;
                }
            }
            abandon_staging(&sink, table).await;
            return Err(err);
        }
    }

    // Everything from here to finalize runs inside this block so that ONE error
    // arm covers all of it. It used to be a straight `?` chain, and every `?`
    // returned past the staging object prepare had just created. Before 0.55.0
    // that leftover cost disk; since 0.55.0 the next run reads a foreign token
    // as a live peer and REFUSES, so a dropped connection turned every
    // subsequent run of that table into `locked: another apitap run is already
    // loading this table — it started 4s ago` about a run that had died. The
    // e2e rig hid it by dropping the destination between cases.
    let staged = async {
        check_bootstrap_cancel()?;
        let want = if parallel > 1 {
            parallel * profile.span_mult
        } else {
            1
        };
        let stmts = race_cancel(
            &bootstrap,
            src.span_stmts(table, &plan, &lane, want, delta.as_ref()),
        )
        .await?;
        check_bootstrap_cancel()?;
        let used = resolve(stmts.len()).min(stmts.len()).max(1);
        // One crew per set: `Pipes::open` aborts the already-open loaders if
        // the k-th fails, and `run_workers` cannot resolve while any worker
        // task exists — every loader is finished or aborted inside it. That
        // ordering is what makes `discard` below run after the last write.
        let pipes =
            crate::pipe::Pipes::open_with_bootstrap(used, bootstrap.clone(), || sink.loader())
                .await?;
        crate::progress::set_pipes(used);

        check_bootstrap_cancel()?;
        let loaded = src.run_workers(&plan, &lane, stmts, pipes, chunk).await?;
        let rows = race_cancel(&bootstrap, sink.rows_staged(loaded)).await?;
        check_bootstrap_cancel()?;
        sink.finalize(rows, mode).await?;
        Ok((rows, used))
    };
    // A panic in span planning, rows_staged or finalize (outside the workers'
    // own catch) skipped the discard below: the staging and its announcement
    // stayed, and every later run of the table refused as `locked` (P2-12).
    // It now takes the error arm like any other failure.
    let staged: Result<(u64, usize)> =
        futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(staged))
            .await
            .unwrap_or_else(|p| {
                Err(Error::Transfer(format!(
                    "panicked: {}",
                    crate::pipe::panic_text(&*p)
                )))
            });

    let (rows, used) = match staged {
        Ok(v) => v,
        Err(e) => {
            // Best-effort, and the ORIGINAL error is what the caller gets: why
            // the run failed is more useful at 3am than why the cleanup did.
            // The cleanup failing is still worth a line, because it is the
            // difference between "re-run" and "drop this object first".
            if let Some(ctrl) = &bootstrap {
                if matches!(&e, Error::Fenced(_)) {
                    ctrl.mark_fenced(&e.to_string());
                } else {
                    ctrl.record_first_err(table, &e.to_string());
                    ctrl.cancel();
                    if !ctrl.is_fenced() {
                        ctrl.run_before_release().await;
                    }
                }
            }
            if let Err(d) = sink.discard().await {
                crate::progress::note(&format!(
                    "could not drop this run's staging after the error below ({d}); the next run of {table} will refuse until it is removed"
                ));
            }
            return Err(e);
        }
    };

    Ok(TransferReport {
        rows,
        elapsed_ms: started.elapsed().as_millis() as u64,
        parallel: if rows == 0 { 0 } else { used },
    })
}

/// Take back what `prepare` created on an exit before the load: the staging
/// object and the announcement. Best-effort; the caller returns its own error.
async fn abandon_staging<S: Sink>(sink: &S, table: &str) {
    if let Err(d) = sink.discard().await {
        crate::progress::note(&format!(
            "could not drop this run's staging ({d}); the next run of {table} will \
             refuse until it is removed"
        ));
    }
    sink.release_lock().await;
}

/// One table of a multi-table run: source name (as the user gave it / the catalog
/// listed it) and the planner's row estimate (`-1` = unknown).
#[derive(Debug)]
pub(crate) struct TableJob {
    pub table: String,
    pub est_rows: i64,
}

/// A pipe is only worth having above roughly this many rows — below it, span setup
/// and the extra connection cost more than the parallel read wins (the 1M-row
/// benchmarks ran best at ~32–64k rows/pipe).
const ROWS_PER_PIPE: i64 = 32 * 1024;

/// How many pipes a table WANTS from the shared budget. Unknown sizes ask for
/// everything (a never-analyzed big table throttled to one pipe is the worse
/// failure mode); tiny tables ask for one and leave the rest to their siblings.
fn desired_pipes(est_rows: i64, budget: usize, table_pipe_cap: usize) -> usize {
    let cap = budget.min(table_pipe_cap).max(1);
    if est_rows < 0 {
        cap
    } else {
        usize::try_from(est_rows / ROWS_PER_PIPE)
            .unwrap_or(cap)
            .clamp(1, cap)
    }
}

/// The pipes one table holds from the shared budget, acquired ATOMICALLY
/// (`acquire_many`): tokio's fair semaphore hands released permits to the front
/// waiter first, so a queued table wakes holding its WHOLE ask — never 1 permit
/// with a dead top-up (released permits go to queued waiters, so a
/// wake-then-`try_acquire` loop would find nothing free and pin a 10M-row table
/// to a single pipe while the budget idles).
struct Grant<'a> {
    sem: &'a tokio::sync::Semaphore,
    held: Vec<tokio::sync::SemaphorePermit<'a>>,
    count: usize,
}

impl<'a> Grant<'a> {
    async fn acquire(sem: &'a tokio::sync::Semaphore, want: usize) -> Self {
        let permit = sem
            .acquire_many(want as u32)
            .await
            .expect("budget semaphore is never closed");
        Self {
            sem,
            held: vec![permit],
            count: want,
        }
    }

    /// Re-fit the grant once the REAL span count is known: excess goes back to the
    /// siblings immediately (a 1-span table — PK-less MySQL, say — must not sit on
    /// 32 permits for its whole stream), a shortfall tops up best-effort (planner
    /// stats under-asked; whatever is free now beats streaming under-parallel).
    /// Returns what is now held (≥ 1).
    fn resize(&mut self, target: usize) -> usize {
        let target = target.max(1);
        while self.count > target {
            let take = self.count - target;
            let last = self
                .held
                .last_mut()
                .expect("grant holds at least one permit");
            let n = last.num_permits();
            if n <= take {
                self.held.pop();
                self.count -= n;
            } else {
                drop(last.split(take));
                self.count -= take;
            }
        }
        // Grow one permit at a time: try_acquire_many is all-or-nothing, and a
        // partial top-up (3 free when 5 were wanted) is still worth taking.
        while self.count < target {
            match self.sem.try_acquire() {
                Ok(p) => {
                    self.held.push(p);
                    self.count += 1;
                }
                Err(_) => break,
            }
        }
        self.count
    }
}

/// Many tables through ONE pipe budget. The budget is the same number a
/// single-table run gets (CPU heuristic capped by the cgroup memory model), so
/// peak memory is the single-table ceiling — `budget × pipe_bytes + reserve` —
/// no matter how many tables are in flight.
///
/// Scheduling: largest-first (LPT). Each table atomically acquires its desired
/// pipe count (see [`Grant`]), then RESIZES to the real span count the moment the
/// spans are known — so a table that can't split frees its pipes for the
/// siblings, and one whose stats under-estimated tops back up from whatever is
/// free. Every table holds ≥ 1 permit while it runs, which alone bounds
/// tables-in-flight at `budget`.
///
/// Failure isolation: one table's error lands in ITS result and releases its
/// permits; the siblings keep running. Every table keeps the single-table
/// guarantees (atomic swap, 0-row guard) because each runs the unchanged [`run`].
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_many<S, K, F, Fut>(
    src: &S,
    jobs: Vec<TableJob>,
    opts: &TransferOptions,
    profile: &Profile,
    chunk: usize,
    budget: usize,
    src_url: &str,
    make_sink: F,
) -> Result<Vec<TableResult>>
where
    S: Source,
    K: Sink,
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<K>>,
{
    run_many_inner(src, jobs, opts, profile, chunk, budget, src_url, make_sink, None).await
}

#[allow(clippy::too_many_arguments)]
async fn run_many_inner<S, K, F, Fut>(
    src: &S,
    mut jobs: Vec<TableJob>,
    opts: &TransferOptions,
    profile: &Profile,
    chunk: usize,
    budget: usize,
    src_url: &str,
    make_sink: F,
    settle_override: Option<std::time::Duration>,
) -> Result<Vec<TableResult>>
where
    S: Source,
    K: Sink,
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<K>>,
{
    use futures::stream::{FuturesUnordered, StreamExt};

    if crate::shutdown::process_exit_requested() {
        return Err(bootstrap_exit_error());
    }
    let exited = |table: String| TableResult { table, rows: 0, elapsed_ms: 0, parallel: 0, error: Some(bootstrap_exit_error().to_string()) };
    // Largest first; unknown (-1) sorts largest of all.
    jobs.sort_by_key(|j| std::cmp::Reverse(if j.est_rows < 0 { i64::MAX } else { j.est_rows }));
    // The progress row counter spans the whole run, so its denominator must
    // too: the sum of every table's catalog estimate, and nothing at all if
    // even one table has no estimate (a partial sum would read as a lead the
    // run does not have).
    crate::progress::set_total_estimate(if jobs.iter().any(|j| j.est_rows < 0) {
        -1
    } else {
        jobs.iter().map(|j| j.est_rows).sum()
    });

    // B351: Pre-phase probes ONLY unfiltered source `MAX(cursor)` + completion
    // timestamp `probed_at` across eligible Append tables — ZERO `dest_state`
    // calls, ZERO sink creation, and ZERO wait here. Inside `run_inner` (after
    // the normal `dest_state`), tables with `M <= wm` or `Empty` skip waiting
    // completely (0 wait), while tables with new rows sleep only the remaining
    // time until `probed_at + L` (so total settle wait is <= L per pipeline).
    let settle_dur = if opts.mode == Mode::Append {
        settle_override.unwrap_or_else(|| std::time::Duration::from_secs(opts.append_settle_secs))
    } else {
        std::time::Duration::ZERO
    };
    let mut preprobed: std::collections::HashMap<String, PreprobedAppend> =
        if opts.mode == Mode::Append && !settle_dur.is_zero() && !jobs.is_empty() {
            let conc = budget.clamp(1, 8);
            let probe_results: Vec<Option<(String, PreprobedAppend)>> =
                futures::stream::iter(jobs.iter().map(|j| j.table.clone()))
                    .map(|table_name| async move {
                        if crate::shutdown::process_exit_requested()
                            || crate::shutdown::requested()
                        {
                            return None;
                        }
                        let mut plan = crate::shutdown::race_exit(src.probe(&table_name))
                            .await
                            .ok()?
                            .ok()?;
                        plan.cursor = opts.cursor.clone().or_else(|| plan.auto_cursor());
                        if plan.cursor_col.is_none() {
                            plan.cursor_col = plan.cursor_plan().cloned();
                        }
                        let cursor = plan.cursor.clone()?;
                        let col = plan.cols.iter().find(|c| c.name == cursor)?.clone();
                        let probe = crate::shutdown::race_exit(
                            src.probe_append_max_cursor(&table_name, &col, None),
                        )
                        .await
                        .ok()?
                        .ok()?;
                        Some((
                            table_name,
                            PreprobedAppend {
                                probe,
                                probed_at: std::time::Instant::now(),
                            },
                        ))
                    })
                    .buffer_unordered(conc)
                    .collect()
                    .await;
            if crate::shutdown::process_exit_requested() || crate::shutdown::requested() {
                return Err(bootstrap_exit_error());
            }
            probe_results.into_iter().flatten().collect()
        } else {
            std::collections::HashMap::new()
        };

    let n_jobs = jobs.len();
    crate::progress::set_tables_total_if_unset(n_jobs);
    let sem = tokio::sync::Semaphore::new(budget);
    let mut futs = FuturesUnordered::new();
    for job in jobs {
        let sem = &sem;
        let make_sink = &make_sink;
        let pre = preprobed.remove(&job.table);
        futs.push(async move {
            // Atomic ask (FIFO fair — a queued table wakes with ALL of it), refit
            // to the real span count inside run(). When >=4 medium tables (<= 2M
            // rows each, e.g. 100 tables × 1M rows) share a multi-pipe budget,
            // capping each medium table's ask to budget/4 overlaps probe/DDL/swap
            // across 4 concurrent tables instead of serializing 1-by-1.
            let per_table_cap = if n_jobs >= 4 && budget >= 4 && job.est_rows >= 0 && job.est_rows <= 2_000_000 {
                profile.table_pipe_cap.min((budget / 4).max(2))
            } else {
                profile.table_pipe_cap
            };
            if crate::shutdown::process_exit_requested() { return exited(job.table); }
            let desired = desired_pipes(job.est_rows, budget, per_table_cap);
            let Ok(mut grant) = crate::shutdown::race_exit(Grant::acquire(sem, desired)).await else { return exited(job.table); };
            if crate::shutdown::process_exit_requested() { return exited(job.table); }
            let granted = grant.count;

            let started = std::time::Instant::now();
            let source_id = source_identity(src_url, &job.table);
            crate::progress::set_label(&job.table);
            // Caught per table: a panic in one table's probe or prepare
            // unwound through run_many and DROPPED every sibling mid-flight,
            // so their discard never ran and their staging stayed, `locked`
            // for every later run. It is now that table's error (P2).
            let out = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async {
                let sink = make_sink(job.table.clone()).await?;
                run_inner(
                    src,
                    sink,
                    &job.table,
                    opts,
                    profile,
                    chunk,
                    granted,
                    |spans| grant.resize(spans.min(budget.min(per_table_cap))),
                    started,
                    &source_id,
                    None,
                    settle_dur,
                    pre,
                )
                .await
            }))
            .await
            .unwrap_or_else(|p| {
                Err(Error::Transfer(format!(
                    "panicked: {}",
                    crate::pipe::panic_text(&*p)
                )))
            });

            crate::progress::table_done();
            match out {
                Ok(r) => TableResult {
                    table: job.table,
                    rows: r.rows,
                    elapsed_ms: r.elapsed_ms,
                    parallel: r.parallel,
                    error: None,
                },
                Err(e) => TableResult {
                    table: job.table,
                    rows: 0,
                    elapsed_ms: started.elapsed().as_millis() as u64,
                    parallel: granted,
                    error: Some(e.to_string()),
                },
            }
        });
    }

    let mut results = Vec::new();
    while let Some(r) = futs.next().await {
        results.push(r);
    }
    Ok(results)
}

/// Did the destination watermark move between the load's read and the
/// post-announcement re-read? (`None` = no watermark row: first run.) A move
/// means a peer committed while this run was announcing (review R2-3).
fn watermark_moved(read: &Option<String>, now: &Option<String>) -> bool {
    read != now
}

#[cfg(test)]
mod tests {
    /// M-6: two `?host=` servers are two identities; a URL without overrides
    /// keeps the exact identity it had before (existing state rows).
    /// Round I: the read lane prices the consumer's residency. At 256 MiB a
    /// drain (reserve 0) keeps its 8 pipes; a consumer holding ~120 MiB
    /// (to_parquet's writer with headroom) gets 5, whose measured peak is
    /// ~183 MB; on 512 MiB / 1 GiB it is back at the cap. RED on cand7: the
    /// read price had no consumer term, so every consumer got 8 at 256 MiB.
    #[test]
    fn read_lane_prices_the_consumers_reserve() {
        let mib = |n: u64| n << 20;
        let pipes = |consumer: u64, mem: u64| {
            fit(READ_PIPE_CAP, Some(4 << 20), Some(mem), &PipeCost::read_with(consumer)).pipes
        };
        assert_eq!(pipes(0, mib(256)), 8, "an Arrow drain keeps its pipes");
        assert_eq!(PipeCost::read_with(0).reserve, PipeCost::READ.reserve);
        assert_eq!(pipes(mib(118), mib(256)), 5,
                   "to_parquet at the cage: _to_parquet_reserve(0) = 118 MiB");
        assert_eq!(pipes(mib(130), mib(256)), 5, "the 5/4 boundary");
        assert_eq!(pipes(mib(131), mib(256)), 4, "one MiB past it");
        assert_eq!(pipes(mib(226), mib(512)), 8, "1 core / 512 MiB with 64 MiB row groups");
        assert_eq!(pipes(mib(334), mib(1024)), 8, "2 cores / 1 GiB with 128 MiB row groups");
        // A consumer larger than the cage still runs one pipe.
        assert_eq!(pipes(mib(400), mib(256)), 1);
        // A bogus reserve does not overflow the claim math.
        assert_eq!(pipes(u64::MAX, mib(256)), 1);
    }

    #[test]
    fn the_source_origin_is_the_server_sqlx_dials() {
        let _g = crate::dialect::postgres::env_guard();
        for v in ["PGHOST", "PGHOSTADDR", "PGPORT", "PGDATABASE"] {
            std::env::remove_var(v);
        }
        let o = super::source_origin;
        assert_eq!(o("postgres://u:p@h/db"), "postgres://h:5432/db");
        assert_eq!(
            o("postgresql://u:p@h:5433/db?application_name=x"),
            "postgres://h:5433/db"
        );
        assert_eq!(
            o("postgres://u:p@%2Fvar%2Frun%2Fpostgresql/db"),
            o("postgres://u:p@%2Fvar%2Frun%2Fpostgresql/db?application_name=y")
        );
        assert_ne!(
            o("postgres://u:p@lb/db?host=a"),
            o("postgres://u:p@lb/db?host=b")
        );
        assert_eq!(
            o("postgres://u:p@lb:1/x?host=a&port=2&dbname=y"),
            "postgres://a:2/y"
        );
        assert_eq!(o("mysql://u:p@h/db"), "mysql://h:3306/db");
    }

    /// R2-3: any change — moved watermark, a row appearing or vanishing — is
    /// a refusal, not a proceed.
    #[test]
    fn watermark_moved_detects_any_change() {
        assert!(!super::watermark_moved(&None, &None));
        assert!(!super::watermark_moved(
            &Some("5".into()),
            &Some("5".into())
        ));
        assert!(super::watermark_moved(&Some("5".into()), &Some("7".into())));
        assert!(super::watermark_moved(&Some("5".into()), &None));
        assert!(super::watermark_moved(&None, &Some("5".into())));
    }
    use super::*;
    use crate::wire::bqparquet::parquet_residency;

    /// The nested-cgroup case this walker exists for: a container that says
    /// 8 GB, inside a slice capped at 512 MB. The kernel enforces the 512 MB,
    /// and reading only the leaf — or only the root — plans for a machine the
    /// process does not have.
    #[test]
    fn the_smallest_limit_on_the_path_is_the_one_that_applies() {
        let base =
            std::env::temp_dir().join(format!("apitap-cg-{}-{}", std::process::id(), line!()));
        let leaf = base.join("system.slice/app.service/container");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(base.join("system.slice/memory.max"), "536870912\n").unwrap();
        std::fs::write(leaf.join("memory.max"), "8589934592\n").unwrap();
        // Root and the intermediate level are uncapped.
        std::fs::write(base.join("memory.max"), "max\n").unwrap();

        let got = smallest_limit_up(
            base.to_str().unwrap(),
            "/system.slice/app.service/container",
            "memory.max",
            |v| (v != "max").then(|| v.parse::<u64>().ok()).flatten(),
        );
        assert_eq!(got, Some(536_870_912));

        // Nothing capped anywhere is not a limit of zero — it is no limit.
        std::fs::remove_file(base.join("system.slice/memory.max")).unwrap();
        std::fs::remove_file(leaf.join("memory.max")).unwrap();
        let none = smallest_limit_up(
            base.to_str().unwrap(),
            "/system.slice/app.service/container",
            "memory.max",
            |v| (v != "max").then(|| v.parse::<u64>().ok()).flatten(),
        );
        assert_eq!(none, None);
        std::fs::remove_dir_all(&base).ok();
    }

    /// D18 finding 1: a bootstrap that shares the cage with draining
    /// siblings plans against its SHARE. 200 MiB gives this profile 4 pipes
    /// by the memory fit; half the budget gives it 1 — the share is priced
    /// by the same planner, not a magic number.
    #[test]
    fn knobs_denom_plans_the_share_not_the_whole_cage() {
        std::env::set_var("APITAP_MEM_BUDGET", "200M");
        let prof = Profile {
            auto_parallel: |c: usize| (c * 8).clamp(2, 32),
            span_mult: 6,
            table_pipe_cap: usize::MAX,
        };
        let o = TransferOptions::default();
        let full = knobs_denom(&o, &prof, PipeResidency::STREAMING, 1).unwrap();
        let share = knobs_denom(&o, &prof, PipeResidency::STREAMING, 2).unwrap();
        std::env::remove_var("APITAP_MEM_BUDGET");
        assert!(share.pipes < full.pipes, "full {full:?} vs share {share:?}");
        let cost = PipeCost::transfer(PipeResidency::STREAMING);
        assert!(share.model_peak(&cost) <= 100 << 20, "share peak {share:?}");
        assert!(full.model_peak(&cost) > 100 << 20, "full peak {full:?}");
    }

    /// The CPU walk is the memory walk's rule: the SMALLEST quota on the path
    /// applies, a level that names none limits nothing, and a leaf "max" inside
    /// a capped parent is still capped by the parent. RED controls: replacing
    /// `b.min(c)` with `c` fails the nested case; treating a missing file as
    /// `Some(0.0)` fails the uncapped case; dropping the v1 split-file walk
    /// fails the last assert.
    #[test]
    fn the_smallest_cpu_quota_on_the_path_is_the_one_that_applies() {
        let base =
            std::env::temp_dir().join(format!("apitap-cpu-{}-{}", std::process::id(), line!()));
        let leaf = base.join("system.slice/app.service/container");
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(base.join("system.slice/cpu.max"), "200000 100000\n").unwrap();
        std::fs::write(leaf.join("cpu.max"), "50000 100000\n").unwrap();
        std::fs::write(base.join("cpu.max"), "max 100000\n").unwrap();

        assert_eq!(
            smallest_cpu_limit_up(
                base.to_str().unwrap(),
                "/system.slice/app.service/container",
                true
            ),
            Some(0.5)
        );

        // A leaf "max" does not erase the parent's quota.
        std::fs::write(leaf.join("cpu.max"), "max 100000\n").unwrap();
        assert_eq!(
            smallest_cpu_limit_up(
                base.to_str().unwrap(),
                "/system.slice/app.service/container",
                true
            ),
            Some(2.0)
        );

        // Nothing capped anywhere is not a limit of zero.
        std::fs::remove_file(base.join("system.slice/cpu.max")).unwrap();
        assert_eq!(
            smallest_cpu_limit_up(
                base.to_str().unwrap(),
                "/system.slice/app.service/container",
                true
            ),
            None
        );

        // v1's split files take the same minimum.
        std::fs::write(base.join("system.slice/cpu.cfs_quota_us"), "250000\n").unwrap();
        std::fs::write(base.join("system.slice/cpu.cfs_period_us"), "100000\n").unwrap();
        assert_eq!(
            smallest_cpu_limit_up(
                base.to_str().unwrap(),
                "/system.slice/app.service/container",
                false
            ),
            Some(2.5)
        );
        std::fs::remove_dir_all(&base).ok();
    }

    /// The mount lookup both walks share: a v1 line is only the cpu
    /// controller's mount when the super-options list it (not `cpuacct`).
    #[test]
    fn cgroup_mount_matches_the_controller_not_its_neighbour() {
        let mi = "36 25 0:32 / /sys/fs/cgroup/cpu rw,nosuid,nodev,noexec,relatime \
                  - cgroup cgroup rw,cpu,cpuacct\n\
                  37 25 0:33 / /sys/fs/cgroup/memory rw,nosuid,nodev,noexec,relatime \
                  - cgroup cgroup rw,memory\n\
                  29 25 0:30 / /sys/fs/cgroup rw,nosuid,nodev,noexec,relatime \
                  - cgroup2 cgroup2 rw\n";
        assert_eq!(
            cgroup_mount(mi, "cgroup", Some("cpu")),
            Some(("/sys/fs/cgroup/cpu".to_string(), "/".to_string()))
        );
        assert_eq!(
            cgroup_mount(mi, "cgroup", Some("memory")),
            Some(("/sys/fs/cgroup/memory".to_string(), "/".to_string()))
        );
        assert_eq!(
            cgroup_mount(mi, "cgroup2", None),
            Some(("/sys/fs/cgroup".to_string(), "/".to_string()))
        );
        assert_eq!(cgroup_mount(mi, "cgroup", Some("cpuset")), None);
    }

    /// Locks the memory→pipes budget to the MEASURED 100 GB ladder
    /// (benchmarks/profiling.md): peaks were 44.1 MB @1 pipe, 72.4 @2, 113.6 @3,
    /// 170.8 @5 — every cell this table allows ran with ≥25% headroom, and the
    /// one cell that OOM'd (2 pipes in 64 MB) stays disallowed. The oracle grid
    /// then proves `fit`'s STREAMING plan is 0.56.0's plan, cell for cell (I2).
    ///
    /// RED controls: `s > best.0` → `>=` makes (256 MiB, ask 2) take the thin
    /// chunk and the grid fails; `best.0 <= 1` → `< 1` returns that thin chunk
    /// on the 64 MiB cell instead of the fat one; `PIPE_CHUNKS = 8` makes the
    /// 256 MiB fat ladder cell read 6.
    #[test]
    fn mem_budget_matches_the_measured_ladder() {
        const MB: u64 = 1024 * 1024;
        let c = PipeCost::transfer(PipeResidency::STREAMING);
        // Fat-only ladder: the measured cells, through the same `allowed` the
        // planner scores with.
        for (mem, want) in [(44u64, 1), (64, 1), (80, 1), (128, 2), (256, 5)] {
            assert_eq!(
                c.allowed(DEFAULT_CHUNK, RowGroup::Mib24, mem * MB)
                    .max(1)
                    .min(32),
                want,
                "{mem} MiB"
            );
        }
        // Big boxes: memory stops being the governor, the CPU ask passes through.
        assert_eq!(fit(5, None, Some(4096 * MB), &c).pipes, 5);
        // The thin-chunk lever, and the clamp that keeps the 64 MiB cell on the
        // fat chunk (the design's scoring bug fix).
        assert_eq!(
            fit(32, None, Some(128 * MB), &c),
            PipeShape {
                chunk: 2 << 20,
                row_group: RowGroup::Mib24,
                pipes: 4
            }
        );
        assert_eq!(
            fit(32, None, Some(256 * MB), &c),
            PipeShape {
                chunk: 2 << 20,
                row_group: RowGroup::Mib24,
                pipes: 10
            }
        );
        for mem in [16u64, 44, 64, 80, 100, 128, 200, 256, 512, 1024, 4096] {
            for ask in [1usize, 2, 4, 5, 8, 16, 32] {
                for pinned in [None, Some(64 << 10), Some(1 << 20), Some(8 << 20)] {
                    let got = fit(ask, pinned, Some(mem * MB), &c);
                    let (chunk, pipes) = knobs_0_56(ask, pinned, mem * MB);
                    assert_eq!(
                        (got.chunk, got.pipes),
                        (chunk, pipes),
                        "mem={mem} ask={ask} pinned={pinned:?}"
                    );
                    assert_eq!(got.row_group, RowGroup::Mib24, "STREAMING has one rung");
                }
            }
        }
    }

    /// 0.56.0's `knobs` + `mem_capped`, verbatim (pipeline/mod.rs:287-312 and
    /// :263-268 at d45f932), as the oracle for STREAMING bit-identity (I2).
    fn knobs_0_56(ask: usize, pinned: Option<usize>, mem: u64) -> (usize, usize) {
        fn mem_capped_0_56(requested: usize, chunk: usize, mem: u64) -> usize {
            let reserve: u64 = 40 * 1024 * 1024;
            let per_pipe = (chunk as u64) * 10;
            let allowed = mem.saturating_sub(reserve) / per_pipe.max(1);
            requested.min((allowed.max(1)) as usize)
        }
        let chunk = pinned.unwrap_or(DEFAULT_CHUNK);
        let fat = mem_capped_0_56(ask, chunk, mem);
        if pinned.is_none() && fat < ask {
            let thin = mem_capped_0_56(ask, THIN_CHUNK, mem);
            if thin > fat {
                return (THIN_CHUNK, thin);
            }
        }
        (chunk, fat)
    }

    /// §3.15's cells: at 256 MiB/4 cores 0.56.0 planned 8 × 2 MiB × rg24 (≈264
    /// MiB + chrome), at 128 MiB/2 cores 4 × 2 MiB × rg24 (≈172 MiB + chrome).
    /// Every fitted cell's MODEL peak fits the cage, and the shapes are exact.
    /// The 128 MiB cells are one pipe: E1 measured the 2-pipe rg4 plan E1's own
    /// model at 126 MiB peaking 134 MB (OOM) in a 128 MB cage, so the row-group
    /// multiplier is 3 (bqparquet.rs) and the 128 MiB tier takes its
    /// measured-safe one-pipe plan (75 MB peak).
    /// RED control: point `planned` at `knobs_0_56` with Mib24 — every cell then
    /// rebuilds the 0.56.0 overcommit above.
    #[test]
    fn parquet_pipes_fit_the_cage_they_are_planned_into() {
        const MB: u64 = 1024 * 1024;
        let c = PipeCost::transfer(parquet_residency(false));
        for (mem, ask, want) in [
            (
                128u64,
                4usize,
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 1,
                },
            ),
            (
                128,
                2,
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 1,
                },
            ),
            (
                256,
                8,
                PipeShape {
                    chunk: 2 << 20,
                    row_group: RowGroup::Mib4,
                    pipes: 4,
                },
            ),
            (
                256,
                4,
                PipeShape {
                    chunk: 2 << 20,
                    row_group: RowGroup::Mib4,
                    pipes: 4,
                },
            ),
            (
                256,
                2,
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 2,
                },
            ),
            (
                1024,
                8,
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 8,
                },
            ),
        ] {
            let s = planned(mem * MB, ask, &c);
            assert_eq!(s, want, "mem={mem} ask={ask}");
            assert!(
                s.model_peak(&c) <= mem * MB,
                "mem={mem} ask={ask}: model peak {} MiB > cage",
                s.model_peak(&c) >> 20
            );
        }
    }

    fn planned(mem: u64, ask: usize, c: &PipeCost) -> PipeShape {
        fit(ask, None, Some(mem), c)
    }

    /// I3: at the headline tier the merge companion is paid for by shrinking the
    /// row group, so the two pipes survive; with E1's `PER_ROW_GROUP = 3` the
    /// plain parquet route sits on the same 8 MiB rung. RED controls: Iceberg
    /// declaring `parquet_residency(false)` for merge, or a one-rung ladder.
    #[test]
    fn iceberg_merge_keeps_two_pipes_at_the_headline_tier_by_shrinking_the_row_group() {
        use crate::sink::{iceberg::IcebergSink, Sink};
        const MB: u64 = 1024 * 1024;
        let merge = PipeCost::transfer(IcebergSink::pipe_residency(Mode::Merge));
        let plain = PipeCost::transfer(IcebergSink::pipe_residency(Mode::Replace));
        assert_eq!(
            fit(2, None, Some(256 * MB), &merge),
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib8,
                pipes: 2
            }
        );
        assert_eq!(
            fit(2, None, Some(256 * MB), &plain),
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib8,
                pipes: 2
            }
        );
        assert_eq!(
            fit(2, None, Some(128 * MB), &merge),
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib4,
                pipes: 1
            }
        );
    }

    /// Every parquet sink keeps two pipes at the 0.5 CPU / 256 MiB headline
    /// tier in replace mode (I3), on the 8 MiB rung E1's `PER_ROW_GROUP = 3`
    /// prices. RED control: `PER_ROW_GROUP = 2` buys the 24 MiB rung back and
    /// costs the measured 128 MiB cell; the brief's RED direction (3) is now
    /// the shipped calibration, so the control is its inverse.
    #[test]
    fn every_parquet_sink_keeps_two_pipes_at_the_headline_tier() {
        use crate::sink::{bigquery::BqSink, gcs::GcsSink, iceberg::IcebergSink, s3::S3Sink, Sink};
        const MB: u64 = 1024 * 1024;
        for (name, r, want_rg) in [
            ("s3", S3Sink::pipe_residency(Mode::Replace), RowGroup::Mib8),
            (
                "gcs",
                GcsSink::pipe_residency(Mode::Replace),
                RowGroup::Mib8,
            ),
            ("bq", BqSink::pipe_residency(Mode::Replace), RowGroup::Mib8),
            (
                "ice",
                IcebergSink::pipe_residency(Mode::Replace),
                RowGroup::Mib8,
            ),
        ] {
            assert_eq!(
                fit(2, None, Some(256 * MB), &PipeCost::transfer(r)),
                PipeShape {
                    chunk: 4 << 20,
                    row_group: want_rg,
                    pipes: 2
                },
                "{name}"
            );
        }
    }

    /// I8: an explicit parallel is never overridden; the row group drops to a
    /// rung that fits, or the floor, and the pipe count stands. STREAMING has no
    /// smaller rung, so it never prints the note. RED control: route `explicit`
    /// through `fit` → 8 pipes become 5.
    #[test]
    fn explicit_parallel_is_never_overridden() {
        const MB: u64 = 1024 * 1024;
        let c = PipeCost::transfer(parquet_residency(false));
        assert_eq!(
            explicit(8, None, Some(256 * MB), &c),
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib4,
                pipes: 8
            }
        );
        // Four pipes at the fat chunk fit no rung: the floor is used and the
        // count stands. The model's own four-pipe answer for this cell is
        // 2 MiB / Mib8.
        assert_eq!(
            explicit(4, None, Some(256 * MB), &c),
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib4,
                pipes: 4
            }
        );
        assert_eq!(
            explicit(4, Some(2 << 20), Some(256 * MB), &c),
            PipeShape {
                chunk: 2 << 20,
                row_group: RowGroup::Mib4,
                pipes: 4
            }
        );
        let s = PipeCost::transfer(PipeResidency::STREAMING);
        assert_eq!(
            explicit(16, None, Some(256 * MB), &s),
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib24,
                pipes: 16
            }
        );
    }

    /// The read lane's swept calibration (read_impl.rs:130-153), through the
    /// same `fit` as every other lane: 2/5/8 pipes at 64/128/256 MiB, one below
    /// the 44 MB floor, capped at 8 past the knee. RED control: `READ_RESERVE =
    /// 40 MiB` drops the 64 MiB cell to 1.
    #[test]
    fn read_pipes_match_the_swept_calibration() {
        const MB: u64 = 1024 * 1024;
        for (mem, want) in [
            (64u64, 2usize),
            (128, 5),
            (256, 8),
            (44, 1),
            (16, 1),
            (0, 1),
            (1024, 8),
        ] {
            assert_eq!(
                fit(
                    READ_PIPE_CAP,
                    Some(DEFAULT_CHUNK),
                    Some(mem * MB),
                    &PipeCost::READ
                )
                .pipes,
                want,
                "{mem} MiB"
            );
        }
    }

    #[test]
    fn source_identity_is_normalized_and_credential_free() {
        let a = source_identity("postgres://user:s3cret@db.example:5432/prod", "public.t");
        let b = source_identity("postgresql://other:pw@db.example/prod", "public.t");
        assert_eq!(a, b); // scheme alias + elided default port normalize away
        assert_eq!(a, "postgres://db.example:5432/prod::public.t");
        // unqualified and public-qualified Postgres tables share one identity
        assert_eq!(
            source_identity("postgres://x:y@h/db", "t"),
            source_identity("postgres://h/db", "public.t")
        );
        assert!(!a.contains("s3cret") && !a.contains("user"));
        let m = source_identity("mysql://root:pw@127.0.0.1/bench", "events");
        assert_eq!(m, "mysql://127.0.0.1:3306/bench::events");
    }

    #[test]
    fn desired_pipes_sizes_the_ask() {
        // Unknown (-1) asks for the whole budget: a never-analyzed big table
        // throttled to one pipe is the worse failure mode.
        assert_eq!(desired_pipes(-1, 8, usize::MAX), 8);
        // single-stream cap: unknown/big sizes ask 1, never the whole budget
        assert_eq!(desired_pipes(-1, 8, 1), 1);
        assert_eq!(desired_pipes(i64::MAX, 8, 1), 1);
        // Tiny and empty tables ask for exactly one.
        assert_eq!(desired_pipes(0, 8, usize::MAX), 1);
        assert_eq!(desired_pipes(100, 8, usize::MAX), 1);
        assert_eq!(desired_pipes(ROWS_PER_PIPE - 1, 8, usize::MAX), 1);
        // Scales by ROWS_PER_PIPE, clamped to the budget.
        assert_eq!(desired_pipes(ROWS_PER_PIPE * 3, 8, usize::MAX), 3);
        assert_eq!(desired_pipes(i64::MAX, 8, usize::MAX), 8);
    }

    #[tokio::test]
    async fn grant_acquires_atomically_and_resizes_both_ways() {
        let sem = tokio::sync::Semaphore::new(8);
        let mut g = Grant::acquire(&sem, 5).await;
        assert_eq!(g.count, 5);
        assert_eq!(sem.available_permits(), 3);

        // Shrink releases the excess back to the siblings immediately.
        assert_eq!(g.resize(2), 2);
        assert_eq!(sem.available_permits(), 6);

        // Grow is BEST-EFFORT PARTIAL: wanting 100 with 6 free takes the 6
        // (try_acquire_many alone would be all-or-nothing and take zero).
        assert_eq!(g.resize(100), 8);
        assert_eq!(sem.available_permits(), 0);

        // Floor is one pipe — a grant never resizes to nothing.
        assert_eq!(g.resize(0), 1);
        assert_eq!(sem.available_permits(), 7);

        // Dropping the grant returns everything.
        drop(g);
        assert_eq!(sem.available_permits(), 8);
    }

    #[tokio::test]
    async fn grant_queued_waiter_wakes_with_its_whole_ask() {
        // The bug this design exists to prevent: a queued table waking with one
        // permit and a dead top-up. acquire_many is atomic — the front waiter
        // gets its FULL ask when permits free up.
        let sem = std::sync::Arc::new(tokio::sync::Semaphore::new(4));
        let first = Grant::acquire(&sem, 4).await; // drains the budget
        let sem2 = sem.clone();
        let waiter = tokio::spawn(async move {
            let g = Grant::acquire(&sem2, 3).await;
            g.count
        });
        tokio::task::yield_now().await; // waiter is queued behind the drain
        drop(first); // release all 4
        assert_eq!(waiter.await.unwrap(), 3); // woke with 3, not 1
    }

    #[test]
    fn negotiation_error_lists_all_rejected_columns_with_types_and_limits() {
        let single = super::format_negotiation_error(
            "mysql",
            &["binary COPY"],
            &[crate::plan::RejectedCol::cast(
                "amt",
                "decimal(40,2)",
                "BigQuery DECIMAL/NUMERIC precision is up to 38 digits",
            )],
        )
        .to_string();
        assert!(
            single.starts_with(
                "invalid input: no common wire format for mysql → this destination. Columns its wire format can't carry:"
            ),
            "{single}"
        );
        assert!(!single.contains("(it accepts:"), "{single}");
        assert!(single.contains("Columns its wire format can't carry: amt (decimal(40,2)) — cast them"), "{single}");
        assert!(single.contains("Limits: BigQuery DECIMAL/NUMERIC precision is up to 38 digits."), "{single}");
        assert!(!single.contains("9 fractional"), "{single}");

        let multi = super::format_negotiation_error(
            "postgres",
            &["MySQL text"],
            &[
                crate::plan::RejectedCol::cast(
                    "a",
                    "numeric(70,2)",
                    "MySQL DECIMAL precision is up to 65 digits with scale 0..=30 and scale <= precision",
                ),
                crate::plan::RejectedCol::cast(
                    "b",
                    "numeric(40,35)",
                    "MySQL DECIMAL precision is up to 65 digits with scale 0..=30 and scale <= precision",
                ),
                crate::plan::RejectedCol::cast(
                    "dur",
                    "interval",
                    "interval is not supported by the MySQL text lane",
                ),
            ],
        )
        .to_string();
        assert!(multi.contains("Columns its wire format can't carry: a (numeric(70,2)), b (numeric(40,35)), dur (interval) — cast them"), "{multi}");
        assert_eq!(multi.matches("up to 65 digits").count(), 1, "{multi}");

        let fallback = super::format_negotiation_error("postgres", &["binary COPY"], &[]).to_string();
        assert!(fallback.contains("(it accepts: binary COPY)"), "{fallback}");
        assert!(fallback.contains("Other causes:"), "{fallback}");

        let ten: Vec<crate::plan::RejectedCol> = [
            ("total_amount_usd", "decimal(40,2)"),
            ("net_tax_rate", "decimal(50,6)"),
            ("gross_revenue_amt", "decimal(45,4)"),
            ("unit_cost_price", "decimal(39,2)"),
            ("discount_amount", "decimal(42,3)"),
            ("freight_charge", "decimal(48,2)"),
            ("handling_fee_usd", "decimal(44,4)"),
            ("invoice_balance", "decimal(55,8)"),
            ("credit_limit_amt", "decimal(60,2)"),
            ("settlement_total", "decimal(65,10)"),
        ]
        .into_iter()
        .map(|(n, t)| {
            crate::plan::RejectedCol::cast(
                n,
                t,
                "BigQuery DECIMAL/NUMERIC precision is up to 38 digits",
            )
        })
        .collect();
        let cdc_prefix = "slot group 1/2 (public.orders_1) failed: invalid input: log_based: bootstrap of 'public.financial_transactions' failed (no state written; retry re-bootstraps): ";
        assert_eq!(cdc_prefix.chars().count(), 160);
        for offered in [
            &["binary COPY"][..],
            &["binary COPY", "PG text"][..],
        ] {
            let msg = super::format_negotiation_error("mysql", offered, &ten).to_string();
            let full = format!("{cdc_prefix}{msg}");
            assert!(full.chars().count() <= 2000, "{offered:?} len={}: {full}", full.chars().count());
            assert!(!msg.contains(" more — cast them"), "{offered:?}: {msg}");
            assert!(full.contains(" — cast them in a source view (for CDC, alter the column type at the source instead of a view)."), "{offered:?}: {full}");
            assert!(full.contains("Limits: BigQuery DECIMAL/NUMERIC precision is up to 38 digits."), "{offered:?}: {full}");
            for c in &ten {
                assert!(
                    full.contains(&c.name),
                    "{offered:?} missing {}: {full}",
                    c.name
                );
            }
        }
    }

    #[test]
    fn await_with_shutdown_grace_returns_settled_or_err_on_timeout() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let ok = super::await_with_shutdown_grace(
                async { 42usize },
                std::time::Duration::from_millis(50),
            )
            .await;
            assert_eq!(ok, Ok(42));

            let timed_out = super::await_with_shutdown_grace(
                async {
                    crate::shutdown::request_process_exit();
                    std::future::pending::<()>().await;
                },
                std::time::Duration::from_millis(20),
            )
            .await;
            assert_eq!(timed_out, Err(()));
        });
    }

    struct ExitBulkLoader;

    impl crate::sink::Loader for ExitBulkLoader {
        async fn send(&mut self, _buf: Vec<u8>) -> crate::error::Result<()> { Ok(()) }
        async fn finish(self) -> crate::error::Result<u64> { Ok(1) }
        async fn abort(self, cause: crate::error::Error) -> crate::error::Error { cause }
    }

    struct ExitBulkSource;

    impl crate::source::Source for ExitBulkSource {
        async fn probe(&self, _table: &str) -> crate::error::Result<crate::plan::TablePlan> {
            Ok(crate::plan::TablePlan { engine: "test", cols: Vec::new(), cursor: None, pk_cols: Vec::new(), cursor_col: None, pg_rel: None })
        }
        async fn catalog(&self, _s: Option<&str>, _t: Option<&[String]>) -> crate::error::Result<Vec<(String, i64)>> { Ok(Vec::new()) }
        fn cursor_quoted(&self, _udt: &str) -> crate::error::Result<bool> { Ok(false) }
        fn can_produce(&self, _plan: &crate::plan::TablePlan, format: super::WireFormat) -> bool { format == super::WireFormat::PgCopyBinary }
        fn plan_lane(&self, _plan: &crate::plan::TablePlan, format: super::WireFormat) -> crate::plan::Lane {
            crate::plan::Lane { format, cols: Vec::new(), raw_frames: false, push_where: None }
        }
        async fn span_stmts(&self, _t: &str, _p: &crate::plan::TablePlan, _l: &crate::plan::Lane, _w: usize, _d: Option<&super::Delta>) -> crate::error::Result<Vec<String>> {
            Ok(vec!["SELECT 1".into()])
        }
        async fn run_workers<L: crate::sink::Loader>(&self, _p: &crate::plan::TablePlan, _l: &crate::plan::Lane, stmts: Vec<String>, pipes: crate::pipe::Pipes<L>, _c: usize) -> crate::error::Result<u64> {
            struct Body;
            impl<L: crate::sink::Loader> crate::pipe::PipeBody<L> for Body {
                async fn run(self, pipe: &mut crate::pipe::Pipe<L>, spans: crate::pipe::Spans) -> crate::error::Result<crate::pipe::Rows> {
                    let _ = spans.next()?;
                    pipe.send(vec![1]).await?;
                    crate::shutdown::request_process_exit();
                    spans.wait_cancelled().await;
                    Err(spans.cancel_error())
                }
            }
            pipes.run_inline(stmts, Body).await
        }
    }

    struct ExitBulkSink {
        finalized: std::sync::Arc<std::sync::atomic::AtomicBool>,
        discarded: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl crate::sink::Sink for ExitBulkSink {
        type Loader = ExitBulkLoader;
        fn accepts(&self) -> &[super::WireFormat] { &[super::WireFormat::PgCopyBinary] }
        fn pipe_residency(_mode: crate::Mode) -> crate::sink::PipeResidency { crate::sink::PipeResidency::STREAMING }
        async fn prepare(&mut self, _p: &crate::plan::TablePlan, _l: &crate::plan::Lane, _d: bool, _m: crate::Mode) -> crate::error::Result<()> { Ok(()) }
        async fn loader(&self) -> crate::error::Result<ExitBulkLoader> { Ok(ExitBulkLoader) }
        async fn rows_staged(&self, loaded: u64) -> crate::error::Result<u64> { Ok(loaded) }
        async fn finalize(&self, _rows: u64, _mode: crate::Mode) -> crate::error::Result<()> {
            self.finalized.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn discard(&self) -> crate::error::Result<()> {
            self.discarded.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    #[test]
    fn bulk_run_process_exit_skips_finalize_and_calls_discard() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let finalized = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let discarded = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sink = ExitBulkSink { finalized: finalized.clone(), discarded: discarded.clone() };
            let profile = super::Profile { auto_parallel: |_| 1, span_mult: 1, table_pipe_cap: 1 };
            let opts = crate::TransferOptions::default();
            let err = super::run(&ExitBulkSource, sink, "t", &opts, &profile, 64 << 10, 1, |n| n, std::time::Instant::now(), "src", None)
                .await
                .expect_err("process exit must abort bulk transfer");
            assert_eq!(err.to_string(), format!("transfer: {}", super::BOOTSTRAP_EXIT_ERR));
            assert!(!finalized.load(std::sync::atomic::Ordering::SeqCst));
            assert!(discarded.load(std::sync::atomic::Ordering::SeqCst));
        });
    }

    struct StalledRowsStagedSink {
        finalized: std::sync::Arc<std::sync::atomic::AtomicBool>,
        discarded: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl crate::sink::Sink for StalledRowsStagedSink {
        type Loader = ExitBulkLoader;
        fn accepts(&self) -> &[super::WireFormat] { &[super::WireFormat::PgCopyBinary] }
        fn pipe_residency(_mode: crate::Mode) -> crate::sink::PipeResidency { crate::sink::PipeResidency::STREAMING }
        async fn prepare(&mut self, _p: &crate::plan::TablePlan, _l: &crate::plan::Lane, _d: bool, _m: crate::Mode) -> crate::error::Result<()> { Ok(()) }
        async fn loader(&self) -> crate::error::Result<ExitBulkLoader> { Ok(ExitBulkLoader) }
        async fn rows_staged(&self, _loaded: u64) -> crate::error::Result<u64> {
            crate::shutdown::request_process_exit();
            std::future::pending::<crate::error::Result<u64>>().await
        }
        async fn finalize(&self, _rows: u64, _mode: crate::Mode) -> crate::error::Result<()> {
            self.finalized.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn discard(&self) -> crate::error::Result<()> {
            self.discarded.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
    }

    struct FastExitSource;

    impl crate::source::Source for FastExitSource {
        async fn probe(&self, _table: &str) -> crate::error::Result<crate::plan::TablePlan> {
            Ok(crate::plan::TablePlan { engine: "test", cols: Vec::new(), cursor: None, pk_cols: Vec::new(), cursor_col: None, pg_rel: None })
        }
        async fn catalog(&self, _s: Option<&str>, _t: Option<&[String]>) -> crate::error::Result<Vec<(String, i64)>> { Ok(Vec::new()) }
        fn cursor_quoted(&self, _udt: &str) -> crate::error::Result<bool> { Ok(false) }
        fn can_produce(&self, _plan: &crate::plan::TablePlan, format: super::WireFormat) -> bool { format == super::WireFormat::PgCopyBinary }
        fn plan_lane(&self, _plan: &crate::plan::TablePlan, format: super::WireFormat) -> crate::plan::Lane {
            crate::plan::Lane { format, cols: Vec::new(), raw_frames: false, push_where: None }
        }
        async fn span_stmts(&self, _t: &str, _p: &crate::plan::TablePlan, _l: &crate::plan::Lane, _w: usize, _d: Option<&super::Delta>) -> crate::error::Result<Vec<String>> {
            Ok(vec!["SELECT 1".into()])
        }
        async fn run_workers<L: crate::sink::Loader>(&self, _p: &crate::plan::TablePlan, _l: &crate::plan::Lane, stmts: Vec<String>, pipes: crate::pipe::Pipes<L>, _c: usize) -> crate::error::Result<u64> {
            struct Body;
            impl<L: crate::sink::Loader> crate::pipe::PipeBody<L> for Body {
                async fn run(self, pipe: &mut crate::pipe::Pipe<L>, spans: crate::pipe::Spans) -> crate::error::Result<crate::pipe::Rows> {
                    while let Some(_) = spans.next()? {
                        pipe.send(vec![1]).await?;
                    }
                    Ok(crate::pipe::Rows::FromLoader)
                }
            }
            pipes.run_inline(stmts, Body).await
        }
    }

    #[test]
    fn process_exit_during_rows_staged_cancels_and_discards_without_finalize() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let finalized = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let discarded = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sink = StalledRowsStagedSink { finalized: finalized.clone(), discarded: discarded.clone() };
            let profile = super::Profile { auto_parallel: |_| 1, span_mult: 1, table_pipe_cap: 1 };
            let opts = crate::TransferOptions::default();
            let err = tokio::time::timeout(
                std::time::Duration::from_secs(1),
                super::run(&FastExitSource, sink, "t", &opts, &profile, 64 << 10, 1, |n| n, std::time::Instant::now(), "src", None),
            )
            .await
            .expect("rows_staged must cancel promptly on process exit")
            .expect_err("process exit during rows_staged must fail");
            assert_eq!(err.to_string(), format!("transfer: {}", super::BOOTSTRAP_EXIT_ERR));
            assert!(!finalized.load(std::sync::atomic::Ordering::SeqCst));
            assert!(discarded.load(std::sync::atomic::Ordering::SeqCst));
        });
    }

    struct B351FakeSource {
        probe_reply: std::sync::Arc<
            std::sync::Mutex<std::collections::HashMap<String, crate::plan::AppendMaxProbe>>,
        >,
        probe_calls: std::sync::Arc<std::sync::Mutex<Vec<(String, Option<String>, std::time::Instant)>>>,
        seen_deltas: std::sync::Arc<std::sync::Mutex<Vec<(String, Option<super::Delta>, std::time::Instant)>>>,
    }

    impl crate::source::Source for B351FakeSource {
        async fn probe(&self, _table: &str) -> crate::error::Result<crate::plan::TablePlan> {
            let col = crate::plan::ColumnPlan {
                name: "id".into(),
                nullable: true,
                int_pk: true,
                native_ddl: Some("bigint".into()),
                udt: "int8".into(),
                precision: None,
                scale: None,
                base: None,
            };
            Ok(crate::plan::TablePlan {
                engine: "postgres",
                cols: vec![col.clone()],
                cursor: Some("id".into()),
                pk_cols: vec!["id".into()],
                cursor_col: Some(col),
                pg_rel: None,
            })
        }
        async fn catalog(&self, _s: Option<&str>, _t: Option<&[String]>) -> crate::error::Result<Vec<(String, i64)>> {
            Ok(Vec::new())
        }
        fn cursor_quoted(&self, _udt: &str) -> crate::error::Result<bool> {
            Ok(false)
        }
        async fn probe_append_max_cursor(
            &self,
            table: &str,
            _cursor_col: &crate::plan::ColumnPlan,
            lower_literal: Option<&str>,
        ) -> crate::error::Result<crate::plan::AppendMaxProbe> {
            self.probe_calls.lock().unwrap().push((
                table.to_string(),
                lower_literal.map(str::to_string),
                std::time::Instant::now(),
            ));
            Ok(self
                .probe_reply
                .lock()
                .unwrap()
                .get(table)
                .cloned()
                .unwrap_or(crate::plan::AppendMaxProbe::Unsupported))
        }
        fn can_produce(&self, _plan: &crate::plan::TablePlan, format: super::WireFormat) -> bool {
            format == super::WireFormat::PgCopyBinary
        }
        fn plan_lane(&self, _plan: &crate::plan::TablePlan, format: super::WireFormat) -> crate::plan::Lane {
            crate::plan::Lane {
                format,
                cols: Vec::new(),
                raw_frames: false,
                push_where: None,
            }
        }
        async fn span_stmts(
            &self,
            table: &str,
            _p: &crate::plan::TablePlan,
            _l: &crate::plan::Lane,
            _w: usize,
            delta: Option<&super::Delta>,
        ) -> crate::error::Result<Vec<String>> {
            self.seen_deltas.lock().unwrap().push((
                table.to_string(),
                delta.cloned(),
                std::time::Instant::now(),
            ));
            Ok(vec!["SELECT 1".into()])
        }
        async fn run_workers<L: crate::sink::Loader>(
            &self,
            _p: &crate::plan::TablePlan,
            _l: &crate::plan::Lane,
            stmts: Vec<String>,
            pipes: crate::pipe::Pipes<L>,
            _c: usize,
        ) -> crate::error::Result<u64> {
            struct Body;
            impl<L: crate::sink::Loader> crate::pipe::PipeBody<L> for Body {
                async fn run(
                    self,
                    pipe: &mut crate::pipe::Pipe<L>,
                    spans: crate::pipe::Spans,
                ) -> crate::error::Result<crate::pipe::Rows> {
                    while spans.next()?.is_some() {
                        pipe.send(vec![1]).await?;
                    }
                    Ok(crate::pipe::Rows::FromLoader)
                }
            }
            pipes.run_inline(stmts, Body).await
        }
    }

    struct B351FakeSink {
        dest_state: crate::plan::DestState,
        dest_state_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        prepared: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        finalized: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl crate::sink::Sink for B351FakeSink {
        type Loader = ExitBulkLoader;
        fn accepts(&self) -> &[super::WireFormat] {
            &[super::WireFormat::PgCopyBinary]
        }
        fn pipe_residency(_mode: crate::Mode) -> crate::sink::PipeResidency {
            crate::sink::PipeResidency::STREAMING
        }
        async fn dest_state(
            &mut self,
            _plan: &mut crate::plan::TablePlan,
            _mode: crate::Mode,
            _cursor: &str,
            _source_id: &str,
        ) -> crate::error::Result<crate::plan::DestState> {
            self.dest_state_calls
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self.dest_state.clone())
        }
        async fn prepare(
            &mut self,
            _p: &crate::plan::TablePlan,
            _l: &crate::plan::Lane,
            _d: bool,
            _m: crate::Mode,
        ) -> crate::error::Result<()> {
            self.prepared.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn loader(&self) -> crate::error::Result<ExitBulkLoader> {
            Ok(ExitBulkLoader)
        }
        async fn rows_staged(&self, loaded: u64) -> crate::error::Result<u64> {
            Ok(loaded)
        }
        async fn finalize(&self, _rows: u64, _mode: crate::Mode) -> crate::error::Result<()> {
            self.finalized.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        }
        async fn discard(&self) -> crate::error::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn b351_append_first_copy_watermarked_unsupported_and_merge_exclusion() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let profile = super::Profile {
            auto_parallel: |_| 1,
            span_mult: 1,
            table_pipe_cap: 1,
        };
        let mk_src = |entries: Vec<(&str, crate::plan::AppendMaxProbe)>| B351FakeSource {
            probe_reply: std::sync::Arc::new(std::sync::Mutex::new(
                entries
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v))
                    .collect(),
            )),
            probe_calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            seen_deltas: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        let mk_sink = |exists: bool, wm: Option<&str>| {
            let ds = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let prep = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let fin = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let s = B351FakeSink {
                dest_state: crate::plan::DestState {
                    exists,
                    watermark: wm.map(str::to_string),
                },
                dest_state_calls: ds.clone(),
                prepared: prep.clone(),
                finalized: fin.clone(),
            };
            (s, prep, fin)
        };

        rt.block_on(async {
            let mut opts_append = crate::TransferOptions::default();
            opts_append.mode = crate::Mode::Append;
            opts_append.append_settle_secs = 1;

            // 1. QA mandatory: First copy (!exists) with Bound("100") -> open lower + (id <= 100 OR id IS NULL).
            let src1 = mk_src(vec![("t_first", crate::plan::AppendMaxProbe::Bound("100".into()))]);
            let (sink1, prep1, fin1) = mk_sink(false, None);
            let r1 = super::run_inner(
                &src1,
                sink1,
                "t_first",
                &opts_append,
                &profile,
                64 << 10,
                1,
                |n| n,
                std::time::Instant::now(),
                "src",
                None,
                std::time::Duration::from_millis(30),
                None,
            )
            .await
            .unwrap();
            assert_eq!(r1.rows, 1);
            assert_eq!(prep1.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(fin1.load(std::sync::atomic::Ordering::SeqCst), 1);
            let d1 = src1.seen_deltas.lock().unwrap()[0].1.clone().unwrap();
            assert!(!d1.has_lower());
            assert_eq!(d1.upper_literal.as_deref(), Some("100"));
            assert_eq!(
                d1.sql_and_predicate("\"id\"", |s| s.to_string()),
                " AND (\"id\" <= 100 OR \"id\" IS NULL)"
            );

            // 2. QA mandatory: First copy with Empty (all-NULL / empty table) -> full unfiltered read (delta = None).
            let src2 = mk_src(vec![("t_nulls", crate::plan::AppendMaxProbe::Empty)]);
            let (sink2, prep2, fin2) = mk_sink(false, None);
            super::run_inner(
                &src2,
                sink2,
                "t_nulls",
                &opts_append,
                &profile,
                64 << 10,
                1,
                |n| n,
                std::time::Instant::now(),
                "src",
                None,
                std::time::Duration::from_millis(30),
                None,
            )
            .await
            .unwrap();
            assert_eq!(prep2.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(fin2.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(src2.seen_deltas.lock().unwrap()[0].1.is_none());

            // 3. Watermarked Append with Bound("100") -> unfiltered MAX() probe, id > 50 AND id <= 100.
            let src3 = mk_src(vec![("t_wm", crate::plan::AppendMaxProbe::Bound("100".into()))]);
            let (sink3, _, _) = mk_sink(true, Some("50"));
            super::run_inner(
                &src3,
                sink3,
                "t_wm",
                &opts_append,
                &profile,
                64 << 10,
                1,
                |n| n,
                std::time::Instant::now(),
                "src",
                None,
                std::time::Duration::from_millis(30),
                None,
            )
            .await
            .unwrap();
            assert_eq!(src3.probe_calls.lock().unwrap()[0].1.as_deref(), None);
            let d3 = src3.seen_deltas.lock().unwrap()[0].1.clone().unwrap();
            assert_eq!(
                d3.sql_and_predicate("\"id\"", |s| s.to_string()),
                " AND \"id\" > 50 AND \"id\" <= 100"
            );
            // Snapshot opened strictly AFTER the settle wait.
            let probe_at = src3.probe_calls.lock().unwrap()[0].2;
            let span_at = src3.seen_deltas.lock().unwrap()[0].2;
            assert!(
                span_at.saturating_duration_since(probe_at) >= std::time::Duration::from_millis(25),
                "span_stmts must open after settle wait"
            );

            // 3b. Watermarked Append with M == wm (and M < wm deleted-tail) -> 0 wait, 0 rows!
            for (tbl, bound) in [("t_eq", "50"), ("t_lt", "40")] {
                let src_noop = mk_src(vec![(tbl, crate::plan::AppendMaxProbe::Bound(bound.into()))]);
                let (sink_noop, prep_noop, fin_noop) = mk_sink(true, Some("50"));
                let t_noop = std::time::Instant::now();
                let r_noop = super::run_inner(
                    &src_noop,
                    sink_noop,
                    tbl,
                    &opts_append,
                    &profile,
                    64 << 10,
                    1,
                    |n| n,
                    std::time::Instant::now(),
                    "src",
                    None,
                    std::time::Duration::from_secs(2),
                    None,
                )
                .await
                .unwrap();
                assert_eq!(r_noop.rows, 0, "{tbl}");
                assert_eq!(r_noop.parallel, 0, "{tbl}");
                assert!(
                    t_noop.elapsed() < std::time::Duration::from_millis(100),
                    "{tbl}: must skip settle wait when M <= wm, took {:?}",
                    t_noop.elapsed()
                );
                assert_eq!(prep_noop.load(std::sync::atomic::Ordering::SeqCst), 0);
                assert_eq!(fin_noop.load(std::sync::atomic::Ordering::SeqCst), 0);
            }

            // 4. Watermarked Append with Empty (NULL MAX > wm) -> 0-row clean finish, no prepare/finalize.
            let src4 = mk_src(vec![("t_empty", crate::plan::AppendMaxProbe::Empty)]);
            let (sink4, prep4, fin4) = mk_sink(true, Some("50"));
            let r4 = super::run_inner(
                &src4,
                sink4,
                "t_empty",
                &opts_append,
                &profile,
                64 << 10,
                1,
                |n| n,
                std::time::Instant::now(),
                "src",
                None,
                std::time::Duration::from_millis(30),
                None,
            )
            .await
            .unwrap();
            assert_eq!(r4.rows, 0);
            assert_eq!(r4.parallel, 0);
            assert_eq!(prep4.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(fin4.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(src4.seen_deltas.lock().unwrap().is_empty());

            // 5. Unsupported M -> clean fallback to unbounded Append (no upper bound, no sleep).
            let src5 = mk_src(vec![("t_unsup", crate::plan::AppendMaxProbe::Unsupported)]);
            let (sink5, _, _) = mk_sink(true, Some("50"));
            super::run_inner(
                &src5,
                sink5,
                "t_unsup",
                &opts_append,
                &profile,
                64 << 10,
                1,
                |n| n,
                std::time::Instant::now(),
                "src",
                None,
                std::time::Duration::from_millis(500),
                None,
            )
            .await
            .unwrap();
            let d5 = src5.seen_deltas.lock().unwrap()[0].1.clone().unwrap();
            assert_eq!(d5.sql_and_predicate("\"id\"", |s| s.to_string()), " AND \"id\" > 50");

            // 6. Mode::Merge COMPLETELY ignores append_settle_secs (0 probes, 0 sleep, op ">=", upper None).
            let mut opts_merge = crate::TransferOptions::default();
            opts_merge.mode = crate::Mode::Merge;
            opts_merge.append_settle_secs = 5;
            let src6 = mk_src(vec![("t_merge", crate::plan::AppendMaxProbe::Bound("999".into()))]);
            let (sink6, _, _) = mk_sink(true, Some("50"));
            let t0 = std::time::Instant::now();
            super::run(
                &src6,
                sink6,
                "t_merge",
                &opts_merge,
                &profile,
                64 << 10,
                1,
                |n| n,
                std::time::Instant::now(),
                "src",
                None,
            )
            .await
            .unwrap();
            assert!(t0.elapsed() < std::time::Duration::from_millis(200));
            assert!(src6.probe_calls.lock().unwrap().is_empty());
            let d6 = src6.seen_deltas.lock().unwrap()[0].1.clone().unwrap();
            assert_eq!(d6.op, ">=");
            assert!(d6.upper_literal.is_none());
        });
    }

    #[test]
    fn b351_run_many_single_prephase_settle_and_shutdown_cancel() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let profile = super::Profile {
            auto_parallel: |_| 1,
            span_mult: 1,
            table_pipe_cap: 1,
        };

        rt.block_on(async {
            // A. 4 Append tables settle ONCE (~80ms total, NOT 4 * 80ms = 320ms),
            //    with 1 unfiltered MAX() probe per table, ZERO extra dest_state
            //    calls in pre-phase (exact 2 per table = 8 total: normal + R2-3),
            //    and all snapshots opened after probed_at + 80ms.
            let src = B351FakeSource {
                probe_reply: std::sync::Arc::new(std::sync::Mutex::new(
                    ["t1", "t2", "t3", "t4"]
                        .into_iter()
                        .enumerate()
                        .map(|(i, t)| (t.to_string(), crate::plan::AppendMaxProbe::Bound(format!("{}", 100 + i))))
                        .collect(),
                )),
                probe_calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
                seen_deltas: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            };
            let jobs: Vec<super::TableJob> = ["t1", "t2", "t3", "t4"]
                .into_iter()
                .map(|t| super::TableJob { table: t.into(), est_rows: 10 })
                .collect();
            let mut opts = crate::TransferOptions::default();
            opts.mode = crate::Mode::Append;
            opts.append_settle_secs = 3;
            let ds_calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let t0 = std::time::Instant::now();
            let res = super::run_many_inner(
                &src,
                jobs,
                &opts,
                &profile,
                64 << 10,
                2,
                "postgres://h/db",
                |_t| {
                    let ds_calls = ds_calls.clone();
                    async move {
                        Ok(B351FakeSink {
                            dest_state: crate::plan::DestState {
                                exists: true,
                                watermark: Some("50".into()),
                            },
                            dest_state_calls: ds_calls,
                            prepared: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                            finalized: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                        })
                    }
                },
                Some(std::time::Duration::from_millis(80)),
            )
            .await
            .unwrap();
            let elapsed = t0.elapsed();
            assert_eq!(res.len(), 4);
            assert!(res.iter().all(|r| r.error.is_none()), "{res:?}");
            assert_eq!(
                ds_calls.load(std::sync::atomic::Ordering::SeqCst),
                8,
                "zero extra dest_state calls in pre-phase (exactly 2 per table: normal + post-prepare R2-3)"
            );
            {
                let pc = src.probe_calls.lock().unwrap();
                assert_eq!(
                    pc.len(),
                    4,
                    "each table must be probed exactly once in pre-phase (no duplicate probe)"
                );
                assert!(
                    pc.iter().all(|(_, lo, _)| lo.is_none()),
                    "pre-phase must probe unfiltered MAX(cursor): {pc:?}"
                );
            }
            assert!(
                elapsed >= std::time::Duration::from_millis(75)
                    && elapsed < std::time::Duration::from_millis(240),
                "expected single ~80ms settle window across all 4 tables, got {elapsed:?}"
            );
            let probe_by_table: std::collections::HashMap<String, std::time::Instant> = src
                .probe_calls
                .lock()
                .unwrap()
                .iter()
                .map(|(t, _, ts)| (t.clone(), *ts))
                .collect();
            for (tbl, delta, span_at) in src.seen_deltas.lock().unwrap().iter() {
                assert!(delta.as_ref().and_then(|d| d.upper_literal.as_ref()).is_some(), "{tbl}");
                let probed_at = probe_by_table[tbl];
                assert!(
                    span_at.saturating_duration_since(probed_at) >= std::time::Duration::from_millis(70),
                    "{tbl}: span_stmts opened before probed_at + settle finished"
                );
            }

            // A2. When M == wm (or M < wm) across all 4 tables: 0 settle wait,
            //     0 rows, and exactly 1 dest_state call per table (4 total)!
            let src_idle = B351FakeSource {
                probe_reply: std::sync::Arc::new(std::sync::Mutex::new(
                    std::collections::HashMap::from([
                        ("t1".into(), crate::plan::AppendMaxProbe::Bound("50".into())),
                        ("t2".into(), crate::plan::AppendMaxProbe::Bound("50".into())),
                        ("t3".into(), crate::plan::AppendMaxProbe::Bound("40".into())),
                        ("t4".into(), crate::plan::AppendMaxProbe::Empty),
                    ]),
                )),
                probe_calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
                seen_deltas: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            };
            let idle_ds = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let idle_prep = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let t_idle = std::time::Instant::now();
            let res_idle = super::run_many_inner(
                &src_idle,
                ["t1", "t2", "t3", "t4"]
                    .into_iter()
                    .map(|t| super::TableJob { table: t.into(), est_rows: 10 })
                    .collect(),
                &opts,
                &profile,
                64 << 10,
                2,
                "postgres://h/db",
                |_t| {
                    let idle_ds = idle_ds.clone();
                    let idle_prep = idle_prep.clone();
                    async move {
                        Ok(B351FakeSink {
                            dest_state: crate::plan::DestState {
                                exists: true,
                                watermark: Some("50".into()),
                            },
                            dest_state_calls: idle_ds,
                            prepared: idle_prep,
                            finalized: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                        })
                    }
                },
                Some(std::time::Duration::from_secs(2)),
            )
            .await
            .unwrap();
            assert!(
                t_idle.elapsed() < std::time::Duration::from_millis(120),
                "0 wait when M <= wm / Empty across all tables, took {:?}",
                t_idle.elapsed()
            );
            assert_eq!(idle_ds.load(std::sync::atomic::Ordering::SeqCst), 4);
            assert_eq!(idle_prep.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(res_idle.iter().all(|r| r.error.is_none() && r.rows == 0));

            // B. Shutdown cancels the settle wait promptly.
            let src_cancel = B351FakeSource {
                probe_reply: std::sync::Arc::new(std::sync::Mutex::new(
                    std::collections::HashMap::from([(
                        "t1".to_string(),
                        crate::plan::AppendMaxProbe::Bound("100".into()),
                    )]),
                )),
                probe_calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
                seen_deltas: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            };
            tokio::spawn(async {
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                crate::shutdown::request_process_exit();
            });
            let t_cancel = std::time::Instant::now();
            let res_cancel = super::run_many_inner(
                &src_cancel,
                vec![super::TableJob { table: "t1".into(), est_rows: 10 }],
                &opts,
                &profile,
                64 << 10,
                1,
                "postgres://h/db",
                |_t| async {
                    Ok(B351FakeSink {
                        dest_state: crate::plan::DestState {
                            exists: true,
                            watermark: Some("50".into()),
                        },
                        dest_state_calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                        prepared: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                        finalized: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                    })
                },
                Some(std::time::Duration::from_secs(3)),
            )
            .await
            .unwrap();
            assert_eq!(
                res_cancel[0].error.as_deref(),
                Some(format!("transfer: {}", super::BOOTSTRAP_EXIT_ERR).as_str())
            );
            assert!(
                t_cancel.elapsed() < std::time::Duration::from_millis(400),
                "settle wait cancellation took {:?}",
                t_cancel.elapsed()
            );
        });
    }
}
