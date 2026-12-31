//! # apitap-core
//!
//! The transfer engine behind [apitap](https://apitap.dev): move whole tables between
//! databases at wire speed, in bounded memory, from a laptop or a 256 MB container.
//!
//! Architecture: one generic [`driver`] runs every route's lifecycle (probe → wire-
//! format negotiation → staging → parallel span workers → count → atomic swap) over
//! per-database [`source`]/[`sink`] implementations that implement `Source` and/or `Sink`. Encoders stay
//! monomorphized — the fast lanes (raw binary COPY passthrough, binary→RowBinary
//! transcode, wire-decode→binary encode) compile to the same hot loops as the
//! hand-written routes they replaced.
//!
//! ```no_run
//! # async fn demo() -> apitap_core::Result<()> {
//! let report = apitap_core::transfer(
//!     "postgres://user:pass@src-host/db",
//!     "postgres://user:pass@dst-host/db",
//!     "public.events",
//!     &apitap_core::TransferOptions::default(),
//! )
//! .await?;
//! println!("{} rows in {} ms", report.rows, report.elapsed_ms);
//! # Ok(()) }
//! ```

// Every `unsafe` operation states its own justification, even inside a
// function that is already unsafe to call — an unsafe fn's signature says
// what the CALLER must guarantee, not that its body may do anything.
#![deny(unsafe_op_in_unsafe_fn)]

mod aws;
mod dialect;
mod error;
mod gcp;
mod guard;
mod http;
pub(crate) mod ice_marker;
pub(crate) mod ice_read;
mod lease;
mod logbased;
mod naming;
pub(crate) mod pipe;
mod pipeline;
mod plan;
mod pool_scope;
mod progress;
mod read;
mod rcvbuf;
mod read_impl;
pub mod shutdown;
mod sink;
mod source;
mod sql;
mod urlerr;
mod wire;

pub use error::{Error, Result};
pub use logbased::mysource::mysql_cols_state_json;
pub use progress::{live_progress_snapshot, live_wait_reason, live_wait_reason_after, LiveProgressSnapshot};
pub use read::{read_schema, read_start, ArrowField, ReadHandle, ReadOptions};
pub use sql::{
    run as sql_run, run_into as sql_run_into, run_into_with_timeout as sql_run_into_with_timeout,
    run_live as sql_run_live, run_stream as sql_run_stream,
    run_stream_with_timeout as sql_run_stream_with_timeout,
    run_with_timeout as sql_run_with_timeout, set_sql_shared_budget_bytes,
    sql_shared_budget_bytes, sql_shared_used_bytes, SqlResult,
};
pub use wire::arrowcol::{ArrowBatch, ArrowKind, BatchBuilder, FinishedCol};

/// The memory limit the engine sizes itself from — `APITAP_MEM_BUDGET`, then
/// this process's own cgroup (v2, then v1) — or `None` when there is none.
/// Exported so the Python shim sizes its buffers from the same number.
pub fn mem_limit_bytes() -> Option<u64> {
    pipeline::mem_limit_bytes()
}

/// Hand the allocator's free memory back to the kernel. glibc keeps what a
/// phase freed in its arenas, and the cgroup still counts it: between the
/// phases of a join (dimensions loaded, a build, a probe) that kept TPC-H Q9
/// at ~240 MB in a 256 MB cage until its second probe was OOM-killed.
pub(crate) fn trim_heap() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    if let Some(limit) = pipeline::mem_limit_bytes() {
        if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/memory.current") {
            if let Ok(cur) = s.trim().parse::<u64>() {
                if cur < limit * 9 / 20 {
                    return;
                }
            }
        }
    }
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: malloc_trim only returns free pages; it takes no pointers.
    unsafe {
        libc::malloc_trim(0);
    }
}

/// One-time allocator sizing to the CPU this process may use, called when the
/// module loads (before threads take arenas). glibc gives a process up to 8
/// malloc arenas per core it SEES — a 0.5-core container on a 16-core host
/// sees 16, so every worker thread gets an arena of its own, each trimmed
/// back to the kernel and faulted (zeroed) in again apart. Capping them to
/// the quota (twice its cores, at least 4) measured ~1 s of CPU off a 20 GB
/// view bootstrap at 0.5 core, peak memory no higher; with more cores the
/// cap rises with them, and with no quota glibc's own choice stands.
pub fn tune_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // glibc's malloc.h: M_ARENA_MAX.
        const M_ARENA_MAX: libc::c_int = -8;
        static ONCE: std::sync::Once = std::sync::Once::new();
        ONCE.call_once(|| {
            if let Some(c) = pipeline::cpu_limit_cores() {
                let n = ((c.ceil() as libc::c_int) * 2).max(4);
                // SAFETY: mallopt only sets a tunable; it is thread-safe and
                // takes no pointers.
                unsafe {
                    libc::mallopt(M_ARENA_MAX, n);
                }
            }
        });
    }
}

/// How rows land in the destination table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mode {
    /// Full refresh: load into staging, atomically swap the whole table (default).
    #[default]
    Replace,
    /// Incremental append: load only rows with `cursor >` the destination's current
    /// `max(cursor)` and add them to the existing table. Stateless — the watermark
    /// lives in the destination data itself. If the destination table doesn't exist
    /// yet, the run bootstraps as a full `Replace`.
    Append,
    /// Incremental upsert (Postgres destinations): rows with `cursor >=` the
    /// watermark are merged by the destination's primary key
    /// (`INSERT … ON CONFLICT DO UPDATE`). Bootstraps like `Append`.
    Merge,
    /// Batch CDC from a Postgres source's logical replication slot: every
    /// operation the WAL saw — inserts, updates (PK changes included),
    /// deletes, truncates — drained since the last run and applied set-based.
    /// The first run creates the slot and bootstraps with a full load pinned
    /// to the slot's exported snapshot (gap-free, duplicate-free); the LSN
    /// watermark commits in the same destination transaction as the data,
    /// and the slot is only advanced afterwards. See docs/design/log_based.md.
    LogBased,
}

impl std::str::FromStr for Mode {
    type Err = Error;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "replace" => Ok(Mode::Replace),
            "append" => Ok(Mode::Append),
            "merge" => Ok(Mode::Merge),
            "log_based" => Ok(Mode::LogBased),
            other => Err(Error::InvalidInput(format!(
                "mode must be 'replace', 'append', 'merge' or 'log_based' (got '{other}')"
            ))),
        }
    }
}

/// The tuning environment a run reads, checked before it starts: a value
/// that is set but not what the knob takes is refused by name, not ignored
/// (QA p13: `APITAP_RECV_BUF_BYTES=junk` ran on the default, silently).
pub fn check_env() -> Result<()> {
    rcvbuf::check_env()?;
    sink::bigquery::check_test_fail_env()?;
    for &(name, kind) in ENV_NUMBERS {
        match std::env::var(name) {
            Err(std::env::VarError::NotPresent) => {}
            Err(std::env::VarError::NotUnicode(v)) => return Err(bad_env_number(name, &v.to_string_lossy(), kind)),
            Ok(v) if !env_number_ok(&v, kind) => return Err(bad_env_number(name, &v, kind)),
            Ok(_) => {}
        }
    }
    Ok(())
}

/// How an `APITAP_*` number is read where it is used (each site's own parse).
#[derive(Clone, Copy)]
enum EnvNum {
    /// A whole number as written (`"42"`; `" 42"` is not one there).
    Int,
    /// A whole number, spaces around it ignored.
    IntTrim,
    /// A byte count with an optional K/M/G suffix (`logbased::run::parse_size`).
    Size,
    /// A byte count with an optional M/G suffix (`APITAP_MEM_BUDGET`).
    SizeMG,
    /// Seconds as a decimal number.
    Float,
    /// A whole number, or `0`/`off`.
    IntOrOff,
}

/// Every `APITAP_*` knob that takes a number (W1 round P review: a typo in one
/// fell back to its default in silence, as `APITAP_RECV_BUF_BYTES=junk` did,
/// so a run looked tuned and was not). A value its site cannot read is refused
/// by name before anything starts; an empty value counts as unset. Lenient on
/// purpose, not listed: `APITAP_DEBUG` (its presence is the switch), the on/off
/// switches compared with `0`/`1`, and the test levers
/// `APITAP_SQL_PROBE_RANGE_DELAY_MS`, `APITAP_SQL_TEST_LIMIT_LEAK`,
/// `APITAP_LEDGER_RAW`, `APITAP_TEST_SECS`. `APITAP_DECODE_WORKMEM` refuses
/// junk where it is read; the test lever `APITAP_TEST_BQ_FAIL`
/// (`<load|copy>:<reason>:<n>`) is checked by its own shape in `check_env`.
const ENV_NUMBERS: &[(&str, EnvNum)] = &[
    ("APITAP_RUNTIME_WORKERS", EnvNum::Int),
    ("APITAP_BATCH_BYTES", EnvNum::Int),
    ("APITAP_BQ_APPLY_LANES", EnvNum::Int),
    ("APITAP_CDC_APPLY_LANES", EnvNum::Int),
    ("APITAP_CDC_WINDOW_BYTES", EnvNum::Int),
    ("APITAP_FOLLOW_SECS", EnvNum::Int),
    ("APITAP_GSHEETS_PAGE_ROWS", EnvNum::Int),
    ("APITAP_S3_COPY_PART_BYTES", EnvNum::Int),
    ("APITAP_WINDOW_DEPTH", EnvNum::Int),
    ("APITAP_WINDOW_MAX_SECS", EnvNum::Int),
    ("APITAP_SQL_PROBE_PIPES", EnvNum::Int),
    ("APITAP_REPLICATION_SILENCE_SECS", EnvNum::Int),
    ("APITAP_CH_SYNC_TIMEOUT_S", EnvNum::IntTrim),
    ("APITAP_GITHUB_MAX_PAGES", EnvNum::IntTrim),
    ("APITAP_HTTP_POOL_IDLE_MS", EnvNum::IntTrim),
    ("APITAP_HTTP_READ_TIMEOUT", EnvNum::IntTrim),
    ("APITAP_HTTP_CONNECT_TIMEOUT", EnvNum::IntTrim),
    ("APITAP_HTTP_REQUEST_TIMEOUT", EnvNum::IntTrim),
    ("APITAP_LEASE_TTL_SECS", EnvNum::IntTrim),
    ("APITAP_MY_WINDOW_SECS", EnvNum::IntTrim),
    ("APITAP_PG_CONNECT_TIMEOUT_SECS", EnvNum::IntTrim),
    ("APITAP_SLOT_WAL_WARN", EnvNum::Size),
    ("APITAP_SQL_BUILD_BYTES", EnvNum::Size),
    ("APITAP_SQL_GROUP_BYTES", EnvNum::Size),
    ("APITAP_SQL_OVERLAP_CHUNK", EnvNum::Size),
    ("APITAP_SQL_STAGE_BYTES", EnvNum::Size),
    ("APITAP_SQL_VIEW_BUCKET_BYTES", EnvNum::Size),
    ("APITAP_TX_BUF_BYTES", EnvNum::Size),
    ("APITAP_CH_MAX_BODY", EnvNum::Size),
    ("APITAP_MEM_BUDGET", EnvNum::SizeMG),
    ("APITAP_MEM_LIMIT_MB", EnvNum::IntTrim),
    ("APITAP_PROGRESS_INTERVAL", EnvNum::Float),
    ("APITAP_READ_COALESCE_US", EnvNum::IntOrOff),
];

fn env_number_ok(v: &str, kind: EnvNum) -> bool {
    if v.is_empty() {
        return true;
    }
    match kind {
        EnvNum::Int => v.parse::<u64>().is_ok(),
        EnvNum::IntTrim => v.trim().parse::<u64>().is_ok(),
        EnvNum::Size => logbased::run::parse_size(v).is_some(),
        EnvNum::SizeMG => {
            let t = v.trim();
            let num = t.strip_suffix(['M', 'm', 'G', 'g']).unwrap_or(t);
            num.trim().parse::<u64>().is_ok()
        }
        EnvNum::Float => v.trim().parse::<f64>().is_ok_and(|x| x.is_finite()),
        EnvNum::IntOrOff => v == "0" || v.eq_ignore_ascii_case("off") || v.parse::<u64>().is_ok(),
    }
}

fn bad_env_number(name: &str, v: &str, kind: EnvNum) -> Error {
    let want = match kind {
        EnvNum::Int | EnvNum::IntTrim => "a whole number (e.g. 4)",
        EnvNum::Size => "a byte count, optionally with K, M or G (e.g. 64M)",
        EnvNum::SizeMG => "a byte count, optionally with M or G (e.g. 96M)",
        EnvNum::Float => "a number of seconds (e.g. 2.5)",
        EnvNum::IntOrOff => "a whole number, or 0/off",
    };
    Error::InvalidInput(format!(
        "{name}='{v}' is not {want}: it would have been ignored and the default used. Fix it, or unset it for the default"
    ))
}

/// `APITAP_RUNTIME_WORKERS`: unset/0 -> `None` (the quota decides; junk is
/// refused by [`check_env`] at every entry);
/// `1` -> `Some(1)` (current_thread); N -> N worker threads. Exists so the
/// regime-B question can be re-measured at the half-core tier.
pub fn runtime_workers_override() -> Option<usize> {
    std::env::var("APITAP_RUNTIME_WORKERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n >= 1)
}

/// Tuning for [`transfer`]. `Default` = auto: parallelism from the CPU count and the
/// cgroup memory budget, 4 MiB send coalescing, cursor auto-detected from the table's
/// integer primary key.
#[derive(Debug, Clone)]
pub struct TransferOptions {
    /// Concurrent range pipes. `None` = auto (route-specific CPU heuristic, capped by
    /// the container's memory AND by what the destination holds per pipe: every sink
    /// declares its `PipeResidency`, and the planner prices it with the chunk, so a
    /// parquet lane in a small cage loses a row group or a part buffer before it
    /// loses a pipe). Each pipe holds one connection on both sides.
    pub parallel: Option<usize>,
    /// Numeric column used to split the table into ranges. `None` = auto-detect the
    /// single-column integer primary key; if there is none, Postgres sources fall back
    /// to TID ranges and other sources to a single stream.
    pub cursor: Option<String>,
    /// Destination table. `None` = same name as the source table.
    pub dest_table: Option<String>,
    /// Bytes to coalesce per send (floor 64 KiB). `None` = auto: 4 MiB, and when
    /// the memory budget caps the pipe count below the CPU ask, the engine may
    /// thin the chunk to 2 MiB to buy pipes instead — measured 1.3-1.8× faster
    /// on memory-starved boxes (see `pipeline::knobs`). An explicit value is
    /// honored verbatim and never thinned.
    pub chunk_bytes: Option<usize>,
    /// Postgres destinations only. `false` loads into an UNLOGGED table — skipping WAL
    /// roughly halves the destination's write cost — and the swapped-in table REMAINS
    /// unlogged: Postgres truncates it during crash recovery until you run
    /// `ALTER TABLE … SET LOGGED`. Default `true` (fully durable). Other destinations
    /// ignore the flag. Incremental delta runs always stage UNLOGGED (their staging
    /// never becomes the final table) and never change the final table's durability;
    /// a bootstrap run is an effective replace and honors this flag.
    pub durable: bool,
    /// Replace (default), incremental append, or incremental merge — see [`Mode`].
    pub mode: Mode,
    /// ClickHouse destinations only: engine of the table apitap creates, any
    /// MergeTree-family spelling incl. Replicated, e.g.
    /// `"ReplacingMergeTree(ins_dt)"` or
    /// `"ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/db/t', '{replica}', v)"`.
    /// `None` = plain `MergeTree`. Ignored when the destination table already exists
    /// (the existing table is the structural authority).
    pub engine: Option<String>,
    /// ClickHouse destinations only: ORDER BY clause of the created table
    /// (e.g. `"id"` or `"client_id, id"`). `None` = the cursor column, else `tuple()`.
    pub order_by: Option<String>,
    /// Analytical destinations: PARTITION BY of the table apitap creates.
    ///
    /// `None` = MONTHLY on the changelog's own `_apitap_at`
    /// (`toYYYYMM(_apitap_at)` on ClickHouse, `TIMESTAMP_TRUNC(_apitap_at,
    /// MONTH)` on BigQuery). Monthly rather than daily because **BigQuery caps
    /// the number of partitions per table**: daily runs out in roughly a decade
    /// or three depending on the cap in force, monthly in centuries. A
    /// changelog is meant to live a long time, so daily is a time bomb on
    /// exactly the tables this mode is for. Partitioning does not speed
    /// up the `__current` view (that scans every version per key by design) —
    /// it buys RETENTION (drop partitions older than N months) and time-range
    /// audit queries.
    ///
    /// Set it to override the column: a plain COLUMN NAME means MONTHLY on that
    /// column on BOTH engines, so `partition_by="created_at"` needs no dialect
    /// knowledge (and cannot accidentally mean ClickHouse's literal
    /// `PARTITION BY created_at`, which is one partition per timestamp).
    ///
    /// ClickHouse takes anything that is not a plain identifier as a verbatim
    /// expression — the escape hatch for another granularity. BigQuery takes a
    /// partitioning COLUMN and can only
    /// partition on DATE/TIMESTAMP/DATETIME or an integer range — it CANNOT
    /// partition on a STRING, so `"_apitap_op"` is refused there (op belongs in
    /// the cluster key, where it prunes just as well). The emitted DDL adapts to
    /// the column's declared type and always lands MONTHLY:
    /// `DATE_TRUNC(c, MONTH)` / `TIMESTAMP_TRUNC(c, MONTH)` /
    /// `DATETIME_TRUNC(c, MONTH)`. A `DATE` column is NOT used bare — bare is
    /// daily, which is the time bomb monthly exists to defuse. Ignored when the
    /// table already exists.
    pub partition_by: Option<String>,
    /// PER-TABLE `partition_by`, for multi-table runs where each table wants a
    /// different time column. Keyed by the table name as it was passed in
    /// `tables`, and also matched against the resolved `schema.table` and the
    /// bare name, so `"orders"` finds `public.orders` and vice versa.
    ///
    /// A table with no entry falls back to `partition_by`, then to the monthly
    /// default. Empty = nothing per-table.
    pub partition_by_per_table: std::collections::HashMap<String, String>,
    /// PER-TABLE `order_by`, resolved exactly like `partition_by_per_table`.
    pub order_by_per_table: std::collections::HashMap<String, String>,
    /// ClickHouse destinations only: run the final table's DDL `ON CLUSTER` this
    /// cluster. Requires a `Replicated*` engine (data reaches other replicas through
    /// replication, not through the insert).
    pub on_cluster: Option<String>,
    /// `mode="log_based"` into an ANALYTICAL destination (ClickHouse, BigQuery):
    /// apply the change stream as pure INSERTs instead of updating rows in place.
    ///
    /// `false` (default) keeps the destination a REPLICA of the source: the window
    /// is applied with delete+insert (ClickHouse) or one MERGE (BigQuery), so the
    /// table holds current state only.
    ///
    /// `true` makes the destination a CHANGELOG: every change is appended with
    /// `_apitap_op` (`I`/`U`/`D`), `_apitap_lsn`, `_apitap_seq` and `_apitap_at`,
    /// and a companion `<table>__current` view derives the current state. Nothing
    /// is ever updated or deleted, which (a) removes BigQuery's per-window MERGE
    /// job floor — a window becomes a load job plus one `INSERT … SELECT` — and
    /// (b) removes ClickHouse mutations entirely, so the destination never
    /// rewrites parts. BigQuery still needs a billed project either way: an
    /// `INSERT` is row-level DML, which sandbox projects reject.
    ///
    /// On replay, `<table>__current` stays correct — the newest record per key
    /// wins and a re-applied event carries the same values. The LOG is the part
    /// that is at-least-once: on ClickHouse the append and the watermark are two
    /// statements, so a crash between them leaves rows that the re-drain appends
    /// again, under a NEW `_apitap_lsn` (window boundaries are cut by a byte
    /// budget and a wall clock, so they are not reproducible). Deduplicate an
    /// audit query with the view, or by `(key, _apitap_op, payload)` — not by
    /// assuming `(lsn, seq)` repeats.
    ///
    /// Refused loudly by the row-store destinations (Postgres, MySQL, Iceberg) —
    /// a table that only ever grows is the wrong shape for them, and silently
    /// giving a user a replica when they asked for a changelog is worse than an
    /// error. Ignored by every bulk mode.
    pub changelog: bool,
    /// `mode="log_based"`, multi-table, Postgres sources only: split the table
    /// list across N replication slots and run the N pipelines CONCURRENTLY.
    /// `None` = 1 (one slot for the whole group, the historical behavior).
    ///
    /// Why this exists: Postgres decodes each logical slot in ONE walsender
    /// process, and that process saturates a core long before apitap does —
    /// measured on an 88-core box with everything idle: the walsender pegged at
    /// 99.9% of one core while apitap used 0.41 of its own. Splitting 100
    /// tables across 4 slots took the same 100M-change drain from 121,789 to
    /// 278,947 changes/s (2.29×, verified 100/100). It is not 4×, because
    /// every slot decodes the ENTIRE WAL and discards other groups' tables —
    /// publications filter at output, not at decode — so the gain flattens as
    /// N grows: fitted on the two measured points, ~74% of walsender cost
    /// shards and ~26% repeats per slot. The useful range is roughly 4-16.
    ///
    /// Costs, so nobody discovers them in production: the SOURCE pays one
    /// pegged core per slot; each slot holds WAL independently (the slowest
    /// group gates WAL removal, and `max_replication_slots` must cover N);
    /// and during a BOOTSTRAP each group carries a full bulk-pipeline budget,
    /// so peak memory is ~N× a single group's (an explicit `parallel=P` gives
    /// EACH group P pipes — N×P total). The steady-state drain divides its
    /// per-window byte budget by N, so the recorded ceiling (memory bounded by
    /// the largest transaction) becomes N × largest transaction per process.
    /// Budget ~0.5 CPU core per slot for apitap itself.
    ///
    /// Group assignment is deterministic: the sorted table list is cut into N
    /// contiguous chunks, and each chunk's slot name hashes its membership —
    /// the same list with the same `slots` resumes the same slots. CHANGING
    /// `slots` re-groups the tables, which renames every slot; the existing
    /// per-table state then trips the torn-group / slot-is-GONE guards loudly
    /// instead of silently losing the WAL between old and new slots. Clear the
    /// group state (and drop the old slots) to re-bootstrap under the new N.
    ///
    /// Rejected loudly for: bulk modes, single-table runs, MySQL sources (one
    /// binlog stream — N groups would each decode the full binlog for zero
    /// shared gain), and `slots=0`.
    pub slots: Option<usize>,
    /// `slots="auto"`: derive N from the client's cgroup CPU quota (one slot
    /// per ~0.25 core, clamped to the table count and 8). Measured basis:
    /// 0.5 core -> 2 slots delivered 2.96M changes/min (§14.9).
    pub slots_auto: bool,
    /// Internal, set only by a log_based bootstrap's full load: a Replace that
    /// read 0 rows still publishes an EMPTY destination table (D4). The 0-row
    /// guard keeps a bulk replace from wiping a destination on an empty read;
    /// a CDC bootstrap is the opposite case, because every later window needs
    /// the target to exist and a re-bootstrap must not keep stale rows.
    #[doc(hidden)]
    pub publish_empty: bool,
    /// Internal: BigQuery CDC bootstrap passes the PK clustering columns here
    /// (without setting ClickHouse-only `order_by`) so the initial Load Job
    /// creates clustered tables directly and skips the post-bootstrap CTAS.
    #[doc(hidden)]
    pub bq_cluster_by: Option<String>,
    /// `mode="log_based"`, Postgres sources only: replication slot names already
    /// owned by sibling pipelines or sibling slot groups (for example, passed by
    /// an agent orchestrating multiple pipelines against the same Postgres
    /// source). `other_slots_report` excludes exact matches in this list so
    /// healthy scheduled sibling slots that appear `active = false` between
    /// drain cycles are not flagged as orphan drop candidates. Empty by default.
    pub known_pg_slots: Vec<String>,
    /// `mode="append"` only (ignored by `Mode::Merge`, `Mode::Replace`, and
    /// `Mode::LogBased`): when `> 0`, probes `M = MAX(cursor)` on the source,
    /// waits `append_settle_secs` seconds (once per pipeline in `transfer_many` /
    /// `transfer_schema`) so in-flight transactions with cursor `<= M` can commit,
    /// and pins the read snapshot's upper bound to `cursor <= M` (or
    /// `(cursor <= M OR cursor IS NULL)` on a first/unwatermarked load). Default
    /// `0` (disabled — zero extra `MAX()` probe and zero delay).
    pub append_settle_secs: u64,
}

impl Default for TransferOptions {
    fn default() -> Self {
        Self {
            parallel: None,
            cursor: None,
            dest_table: None,
            chunk_bytes: None,
            durable: true,
            mode: Mode::Replace,
            engine: None,
            order_by: None,
            on_cluster: None,
            partition_by: None,
            slots: None,
            slots_auto: false,
            partition_by_per_table: std::collections::HashMap::new(),
            order_by_per_table: std::collections::HashMap::new(),
            changelog: false,
            publish_empty: false,
            bq_cluster_by: None,
            known_pg_slots: Vec::new(),
            append_settle_secs: 0,
        }
    }
}

/// What a [`transfer`] did.
#[derive(Debug, Clone)]
pub struct TransferReport {
    /// Rows landed in the destination.
    pub rows: u64,
    /// Wall-clock duration of the whole transfer.
    pub elapsed_ms: u64,
    /// Concurrent pipes actually used (0 = empty source, 1 = single stream).
    pub parallel: usize,
}

/// One table's outcome inside a [`transfer_many`]/[`transfer_schema`] run.
#[derive(Debug, Clone)]
pub struct TableResult {
    /// Source table, as given (list) or as the catalog listed it (schema).
    /// The destination table always has the same name in a multi-table run.
    pub table: String,
    /// Rows landed (0 on error — a failed table commits nothing).
    pub rows: u64,
    /// Wall-clock for THIS table, from the moment it got its pipes.
    pub elapsed_ms: u64,
    /// Pipes this table ran with (its slice of the shared budget).
    pub parallel: usize,
    /// `None` = success. A failed table never poisons its siblings: each table
    /// keeps the single-table atomicity, so the destination holds either the
    /// previous table or the complete new one — never a partial.
    pub error: Option<String>,
}

/// What a multi-table transfer did. Per-table detail in `tables`; a table-level
/// failure lands there (not as an `Err`), so one bad table doesn't hide the
/// results of the ones that landed.
#[derive(Debug, Clone)]
pub struct MultiReport {
    /// Rows landed across all SUCCESSFUL tables.
    pub rows: u64,
    /// Wall-clock duration of the whole run.
    pub elapsed_ms: u64,
    /// The shared pipe budget — the same number a single-table run would get, so
    /// peak memory stays at the single-table ceiling no matter the table count.
    pub budget: usize,
    /// Per-table outcomes, in completion order.
    pub tables: Vec<TableResult>,
}

/// Copy `table` from the source database to the destination, atomically replacing the
/// destination table. The route is picked by the URL schemes; each pair negotiates the
/// fastest wire format both sides speak:
///
/// - `postgres://` → `postgres://` — raw binary `COPY` passthrough (no row decode).
/// - `postgres://` → `clickhouse://` — binary COPY transcoded in-flight to RowBinary
///   (text fallback for exotic types), swapped in with `EXCHANGE TABLES`.
/// - `mysql://` → `clickhouse://` — wire decode → RowBinary.
/// - `mysql://` → `postgres://` — wire decode → binary COPY.
///
/// Guarantees, on every route:
///
/// - **Atomic**: readers of the destination table never see a partial load; a mid-run
///   failure leaves the previous table exactly as it was.
/// - **0-row guard**: an empty source never wipes an existing destination table.
/// - **Bounded memory**: bytes stream with TCP backpressure; memory use is
///   `parallel × chunk_bytes` plus socket buffers, regardless of table size.
/// Report progress around a running transfer. The closing line takes the row
/// count the caller is about to return, so the summary and `TransferReport`
/// can never disagree; an error path drops the reporter instead, which stops
/// it without printing a completion that did not happen.
async fn reported<T, F>(
    label: &str,
    unit: progress::Unit,
    tables: usize,
    rows_of: impl Fn(&T) -> u64,
    fut: F,
) -> Result<T>
where
    F: std::future::Future<Output = Result<T>>,
{
    let rep = progress::Reporter::start(label, unit, -1, tables);
    let out = fut.await;
    if let (Some(r), Ok(v)) = (rep, &out) {
        r.finish(rows_of(v));
    }
    out
}

pub async fn transfer(
    src_url: &str,
    dst_url: &str,
    table: &str,
    opts: &TransferOptions,
) -> Result<TransferReport> {
    if opts.mode == Mode::LogBased {
        if opts.slots.unwrap_or(1) != 1 {
            return Err(Error::InvalidInput(
                "slots needs a multi-table log_based run — one table cannot be \
                 split across replication slots"
                    .into(),
            ));
        }
        return reported(
            table,
            progress::Unit::Changes,
            0,
            |r: &TransferReport| r.rows,
            logbased::run::run_task(src_url, dst_url, table, opts),
        )
        .await;
    }
    if opts.slots.is_some() {
        return Err(Error::InvalidInput(
            "slots applies to mode=\"log_based\" only — bulk modes already \
             parallelize through `parallel`"
                .into(),
        ));
    }
    reported(
        table,
        progress::Unit::Rows,
        0,
        |r: &TransferReport| r.rows,
        pipeline::dispatch::single(src_url, dst_url, table, opts, None, 1, None),
    )
    .await
}

/// The bulk arm of [`transfer`], for a run spawned INSIDE `parent` — the CDC
/// bootstrap's full load, and nothing else. The load mints its own token that
/// names the drain as its parent, so the drain's lock and marker neither refuse
/// it nor get deleted by it, and the drain keeps them for the whole first run.
/// Not public: no `TransferOptions` field carries a parent, because the Python
/// binding builds that struct by literal.
///
/// `mem_denom` divides the load's memory plan: a slots=N retry bootstraps
/// this group while its siblings drain beside it in the same process, and
/// the cage ceiling must hold for the sum (deep review 3, D18 finding 1).
/// Every other caller passes 1.
pub(crate) async fn transfer_within(
    parent: &naming::RunId,
    src_url: &str,
    dst_url: &str,
    table: &str,
    opts: &TransferOptions,
    mem_denom: usize,
    bootstrap: Option<std::sync::Arc<pipeline::BootstrapCtrl>>,
) -> Result<TransferReport> {
    if opts.mode == Mode::LogBased {
        return Err(Error::InvalidInput("a nested run is never a drain".into()));
    }
    if opts.slots.is_some() {
        return Err(Error::InvalidInput(
            "slots applies to mode=\"log_based\" only — bulk modes already \
             parallelize through `parallel`"
                .into(),
        ));
    }
    reported(
        table,
        progress::Unit::Rows,
        0,
        |r: &TransferReport| r.rows,
        pipeline::dispatch::single(src_url, dst_url, table, opts, Some(parent), mem_denom, bootstrap),
    )
    .await
}

/// Copy MANY tables in one call, through ONE resource budget.
///
/// The budget is exactly what a single-table [`transfer`] would get (route CPU
/// heuristic capped by the cgroup memory model — or an explicit `opts.parallel`),
/// shared across every table: big tables take many pipes, small ones take one, and
/// peak memory stays at the single-table ceiling regardless of table count. Tables
/// run largest-first over shared connection pools, so N small tables cost far less
/// than N separate `transfer` calls.
///
/// Destination tables keep their source names (`opts.dest_table` is rejected).
/// A failing table records its error in [`MultiReport::tables`] and releases its
/// pipes; the others keep going. `Err` is reserved for setup-level failures
/// (unknown table, bad URL, colliding destination names).
pub async fn transfer_many(
    src_url: &str,
    dst_url: &str,
    tables: &[String],
    opts: &TransferOptions,
) -> Result<MultiReport> {
    if opts.mode == Mode::LogBased {
        // The list is ONE slot group (one publication, one drain pass, one
        // shared watermark) — or, with `slots=N`, N such groups running
        // concurrently. Never the bulk pipeline (which would run a cursor
        // merge and silently drop deletes).
        return reported(
            tables.first().map(String::as_str).unwrap_or("(none)"),
            progress::Unit::Changes,
            tables.len(),
            |r: &MultiReport| r.tables.iter().map(|t| t.rows).sum(),
            logbased::run::run_many(src_url, dst_url, tables, opts),
        )
        .await;
    }
    if opts.slots.is_some() {
        return Err(Error::InvalidInput(
            "slots applies to mode=\"log_based\" only — bulk modes already \
             parallelize through `parallel`"
                .into(),
        ));
    }
    reported(
        tables.first().map(String::as_str).unwrap_or("(none)"),
        progress::Unit::Rows,
        tables.len(),
        |r: &MultiReport| r.tables.iter().map(|t| t.rows).sum(),
        pipeline::dispatch::multi(
            src_url,
            dst_url,
            pipeline::dispatch::TableSel::List(tables),
            opts,
        ),
    )
    .await
}

/// Copy MANY tables where EACH table names its own [`Mode`]. The call is
/// partitioned by mode: every bulk mode (replace/append/merge) runs through
/// the shared-budget pipeline as its own [`transfer_many`]-equivalent group,
/// and all `log_based` tables form ONE replication-slot group. Groups run
/// sequentially; per-table outcomes come back in ONE report (bulk tables
/// keep their per-table failure isolation; a CDC group fails as a unit —
/// its watermark is shared, so nothing is ever half-confirmed).
pub async fn transfer_tables(
    src_url: &str,
    dst_url: &str,
    specs: &[(String, Mode)],
    opts: &TransferOptions,
) -> Result<MultiReport> {
    let started = std::time::Instant::now();
    if specs.is_empty() {
        return Err(Error::InvalidInput("tables list is empty".into()));
    }
    {
        let mut names: Vec<&str> = specs.iter().map(|(t, _)| t.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        if names.len() != specs.len() {
            return Err(Error::InvalidInput(
                "the same table appears twice in the per-table mode map".into(),
            ));
        }
    }
    let first_label = specs.first().map(|(t, _)| t.as_str()).unwrap_or("(none)");
    let unit = if specs.iter().all(|(_, m)| *m == Mode::LogBased) {
        progress::Unit::Changes
    } else {
        progress::Unit::Rows
    };
    reported(
        first_label,
        unit,
        specs.len(),
        |r: &MultiReport| r.rows,
        async move {
            // Partition preserving the caller's order within each mode group.
            let group = |m: Mode| -> Vec<String> {
                specs
                    .iter()
                    .filter(|(_, mm)| *mm == m)
                    .map(|(t, _)| t.clone())
                    .collect()
            };
            let mut results: Vec<TableResult> = Vec::with_capacity(specs.len());
            let mut budget = 0usize;
            for mode in [Mode::Replace, Mode::Append, Mode::Merge, Mode::LogBased] {
                let tables = group(mode);
                if tables.is_empty() {
                    continue;
                }
                let mut o = opts.clone();
                o.mode = mode;
                let r = if mode == Mode::LogBased {
                    logbased::run::run_many(src_url, dst_url, &tables, &o).await
                } else {
                    pipeline::dispatch::multi(
                        src_url,
                        dst_url,
                        pipeline::dispatch::TableSel::List(&tables),
                        &o,
                    )
                    .await
                };
                match r {
                    Ok(r) => {
                        budget = budget.max(r.budget);
                        results.extend(r.tables);
                    }
                    // A group that failed to start is its tables' error, not the
                    // call's: returning it with `?` dropped the report of groups that
                    // had already landed (a replace swapped, an append committed), so
                    // the caller could not tell which tables changed (P2).
                    Err(e) => {
                        let msg = e.to_string();
                        results.extend(tables.into_iter().map(|table| TableResult {
                            table,
                            rows: 0,
                            elapsed_ms: 0,
                            parallel: 0,
                            error: Some(msg.clone()),
                        }));
                    }
                }
            }
            Ok(MultiReport {
                rows: results
                    .iter()
                    .filter(|t| t.error.is_none())
                    .map(|t| t.rows)
                    .sum(),
                elapsed_ms: started.elapsed().as_millis() as u64,
                budget,
                tables: results,
            })
        },
    )
    .await
}

/// Copy EVERY table of a schema (MySQL: a database) in one call — same budget,
/// scheduling and guarantees as [`transfer_many`]. apitap's own artifacts
/// (`*__apitap_staging`, `_apitap_state`) are excluded; Postgres also brings
/// materialized views and skips partition children (the parent covers them).
pub async fn transfer_schema(
    src_url: &str,
    dst_url: &str,
    schema: Option<&str>,
    opts: &TransferOptions,
) -> Result<MultiReport> {
    if opts.mode == Mode::LogBased {
        return Err(Error::InvalidInput(
            "log_based over a whole schema isn't supported yet — pass the \
             tables explicitly (tables=[…] shares ONE replication slot)"
                .into(),
        ));
    }
    reported(
        schema.unwrap_or("(schema)"),
        progress::Unit::Rows,
        0,
        |r: &MultiReport| r.rows,
        pipeline::dispatch::multi(
            src_url,
            dst_url,
            pipeline::dispatch::TableSel::Schema(schema),
            opts,
        ),
    )
    .await
}

/// Zero-cost BigQuery metadata probe (`__TABLES__`, 0 bytes billed) returning
/// `(non_empty_tables, total_rows)` for live dashboard progress telemetry.
pub async fn bq_live_table_stats(dst_url: &str, tables: &[String]) -> Result<(u64, u64)> {
    sink::bigquery::live_table_stats(dst_url, tables).await
}

#[cfg(test)]
mod runtime_workers_tests {
    /// The runtime-workers knob: unset/junk/0 -> None (quota decides), 1 ->
    /// Some(1) (current_thread), N -> N (regime B re-test at half core).
    #[test]
    fn runtime_workers_override_is_none_unless_positive() {
        std::env::remove_var("APITAP_RUNTIME_WORKERS");
        assert_eq!(super::runtime_workers_override(), None);
        std::env::set_var("APITAP_RUNTIME_WORKERS", "0");
        assert_eq!(super::runtime_workers_override(), None);
        std::env::set_var("APITAP_RUNTIME_WORKERS", "junk");
        assert_eq!(super::runtime_workers_override(), None);
        std::env::set_var("APITAP_RUNTIME_WORKERS", "1");
        assert_eq!(super::runtime_workers_override(), Some(1));
        std::env::set_var("APITAP_RUNTIME_WORKERS", "2");
        assert_eq!(super::runtime_workers_override(), Some(2));
        std::env::remove_var("APITAP_RUNTIME_WORKERS");
    }
}
