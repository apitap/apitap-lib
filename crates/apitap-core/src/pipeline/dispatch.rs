//! Route dispatch: the (source scheme, destination scheme) table that binds one
//! [`crate::source`] and one [`crate::sink`] onto the generic pipeline, plus the
//! budget derivation (per-route CPU heuristics × the cgroup memory model).
//!
//! ADDING A ROUTE = one line in [`routes!`]. ADDING AN ENGINE = implement the
//! trait in `source/` or `sink/`, add a ~5-line scheme adapter here, then add
//! its route lines. Everything stays monomorphized: each table line instantiates
//! `one::<S, D>` / `many::<S, D>` at compile time — no dynamic dispatch anywhere
//! on the hot path, and per-route perf character lives in the [`Profile`] column.

use super::{norm, PipeShape, Profile};
use crate::error::{Error, Result};
use crate::sink::bigquery::{BqConn, BqSink};
use crate::sink::clickhouse::{ChConn, ChDdl, ChSink};
use crate::sink::gcs::{GcsConn, GcsSink};
use crate::sink::iceberg::{IcebergConn, IcebergSink};
use crate::sink::mysql::MySqlSink;
use crate::sink::postgres::PgSink;
use crate::sink::s3::{S3Conn, S3Sink};
use crate::source::clickhouse::ChSource;
use crate::source::github::GithubSource;
use crate::source::github_api::GithubApiSource;
use crate::source::gsheets::GsheetsSource;
use crate::source::sqlresult::SqlResultSource;
use crate::source::mysql::MySqlSource;
use crate::source::postgres::PgSource;
use crate::{MultiReport, TransferOptions, TransferReport};

// Per-route pipe heuristics (all measured — see benchmarks/README.md):
// byte-relay pipes into a Postgres COPY are writer-bound (more pipes contend on the
// destination), ClickHouse pipes are mostly I/O with a light transcode (~0.1 core
// each), MySQL feeders pay real decode CPU.
fn pg_pg_parallel(cores: usize) -> usize {
    cores.clamp(1, 8)
}
fn to_ch_parallel(cores: usize) -> usize {
    (cores * 8).clamp(2, 32)
}
// MySQL→ClickHouse: MySQL feeders decode binary rows per column and scan InnoDB
// range spans; measured on 11.8M × 15 wide cols: 8 pipes at 0.5c/256m (750K/s,
// 69 MB peak vs 4 pipes 590K/s) and 16 pipes on 8–16 cores beat 32 pipes on
// wall time while cutting memory by ~65% and halving span PREPARE churn.
fn my_ch_parallel(cores: usize) -> usize {
    (cores * 8).clamp(8, 16)
}
// Measured (2026-08-02, 11.8M rows, 16-core host): the pg dest saturates at
// ~8 concurrent COPYs — 8 pipes 26.0s, 12 25.9s, 16 28.4s (contention). The
// small tiers keep cores*4 (source decode is real CPU there); the cap stops
// big boxes from over-asking, which also halves peak memory on this route.
fn my_pg_parallel(cores: usize) -> usize {
    (cores * 4).clamp(2, 8)
}
// MySQL→MySQL: source decode is real CPU (like MySQL→PG) and the dest LOAD DATA
// is server-bound; scale with cores, capped for the small tiers.
fn my_my_parallel(cores: usize) -> usize {
    (cores * 4).clamp(2, 16)
}
// BigQuery pipes: writer slots (`SharedBqWriter` on RowGroup::Mib8/Mib24) fed by
// `BqSink::reader_fan_in` (8 readers at 0.5c/256m -> 2 shared writers + 7 parallel
// multipart uploaders; up to 4 writers + 12 multipart uploaders at 4c/1GB, avoiding
// 8x24 MiB L3 cache thrashing across 4 physical vCPUs).
fn to_bq_parallel(cores: usize) -> usize {
    cores.clamp(2, 4)
}
// GCS/S3/Iceberg pipes: read + parquet-encode + object-store upload;
// bandwidth saturates past ~8 pipes.
fn to_gcs_parallel(cores: usize) -> usize {
    (cores * 2).clamp(2, 8)
}
// Google Sheets reads are one API stream; parallelism buys nothing.
fn gsheets_parallel(_cores: usize) -> usize {
    1
}
// GitHub: one stream per file (RFC-4180 can't byte-range split), so parallelism
// is ACROSS files — download + parse + encode is light-moderate CPU per pipe.
fn github_parallel(cores: usize) -> usize {
    (cores * 2).clamp(1, 16)
}

// Named per-route profiles — a route line references ONE of these instead of
// restating the literal; a new route adds a line here.
const PG_PG: Profile = Profile {
    auto_parallel: pg_pg_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
const TO_CH: Profile = Profile {
    auto_parallel: to_ch_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
const MY_CH: Profile = Profile {
    auto_parallel: my_ch_parallel,
    span_mult: 4,
    table_pipe_cap: usize::MAX,
};
const MY_PG: Profile = Profile {
    auto_parallel: my_pg_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
const MY_MY: Profile = Profile {
    auto_parallel: my_my_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
const TO_BQ: Profile = Profile {
    auto_parallel: to_bq_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
// GCS shares object-store upload character: read + gzip/parquet-encode + upload,
// bandwidth saturates past ~8 pipes.
const TO_GCS: Profile = Profile {
    auto_parallel: to_gcs_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
// Same shape as GCS: object-store staging, parquet lane, no compose cap.
const TO_S3: Profile = TO_GCS;
// Iceberg = the S3 write path + a catalog commit at the end; same shape.
const TO_ICEBERG: Profile = TO_GCS;
// ch→ch: both ends are HTTP against a columnar server that parallelizes each
// query internally. The client only relays bytes (RowBinary in, RowBinary out),
// so pipes buy overlapped network + server-side scans, not client CPU — the
// same shape as the other ClickHouse-bound routes.
const CH_CH: Profile = Profile {
    auto_parallel: to_ch_parallel,
    span_mult: 6,
    table_pipe_cap: usize::MAX,
};
const GSHEETS: Profile = Profile {
    auto_parallel: gsheets_parallel,
    span_mult: 1,
    table_pipe_cap: 1,
};
const GITHUB: Profile = Profile {
    auto_parallel: github_parallel,
    span_mult: 1,
    table_pipe_cap: 1,
};
// Same single-stream shape for the API entities (pagination is serial; the
// multi-table budget parallelizes ACROSS entities).
const GH_API: Profile = Profile {
    auto_parallel: github_parallel,
    span_mult: 1,
    table_pipe_cap: 1,
};

/// The single-table pipe resolver: exactly `parallel`, clamped to the span count.
fn exact(parallel: usize) -> impl FnOnce(usize) -> usize {
    move |n| parallel.min(n).max(1)
}

/// Per-route sink configuration, one struct for every sink kind — each impl
/// reads the fields it cares about and ignores the rest.
#[derive(Clone)]
struct SinkCfg {
    /// Postgres only: overlap the encode with the COPY send. True for the raw
    /// pg→pg relay; false where the feeder's per-row encode is CPU-heavy and
    /// overlapping was measured slower (see `PgSink::overlap_send`).
    pg_overlap: bool,
    /// ClickHouse only: engine/order_by/on_cluster DDL options.
    ch_ddl: ChDdl,
    /// The planner's fitted shape: parquet sinks read `row_group`, pooled sinks
    /// read `pipes` (the loader budget). One plan per run, so every table of a
    /// run is priced by the same sink type and mode.
    shape: PipeShape,
    /// This run's identity, carried into every scratch object it creates.
    ///
    /// Minted once per dispatch and shared by every table in the run: two
    /// tables have different `bare` names, so their artifacts cannot collide
    /// with each other whatever the token says, and sharing it means an
    /// operator looking at a listing can see which staging objects belong
    /// together. See `crate::naming::RunId`.
    run: crate::naming::RunId,
    /// BigQuery only: publish an empty destination on a 0-row Replace — a
    /// log_based bootstrap's load (D4, `TransferOptions::publish_empty`).
    publish_empty: bool,
    /// BigQuery only: PK clustering columns for native Load Job clustering.
    bq_cluster_by: Option<String>,
    /// True when the caller explicitly passed `parallel=N` (BigQuery keeps the
    /// text/CSV lane on explicit `parallel<=3` for legacy INT64-bool / lane tests).
    explicit_parallel: bool,
    /// True ONLY for CDC initial bootstrap runs (`transfer_within`). Never set
    /// for bulk full loads or Resync.
    is_cdc_bootstrap: bool,
    /// Group-shared `apitap.epoch` lease for Iceberg CDC initial bootstrap.
    iceberg_epoch: Option<crate::ice_marker::EpochLease>,
    /// Shared bootstrap controller so Iceberg's keeper can trip `mark_fenced`.
    bootstrap_ctrl: Option<std::sync::Arc<super::BootstrapCtrl>>,
}
/// The run identity every bulk transfer mints, from the source ORIGIN.
///
/// A named function rather than two inline `RunId::mint` calls because the
/// ARGUMENT is the whole of finding A1 and a test has to be able to pin it.
/// 0.55.0 passed the raw URL string here while `_apitap_state` keyed its
/// watermark on the normalized origin, so `postgres://h/db` and
/// `postgresql://h:5432/db?application_name=x` read ONE watermark and minted
/// TWO source hashes; `peer_blocks` read that as fan-in — two unrelated
/// sources into one table, which is allowed — refused neither run, and both
/// landed the same delta. A destination with no unique key kept every row
/// twice, under two green runs.
///
/// Credentials, query and scheme alias are exactly how one server gets spelled
/// two ways, never how two servers differ. The table is deliberately NOT in
/// here: two runs of different tables never share an artifact name anyway.
pub(crate) fn mint_run(mode: crate::Mode, src_url: &str) -> Result<crate::naming::RunId> {
    Ok(crate::naming::RunId::mint_bulk(
        land_kind(mode)?,
        &super::source_origin(src_url),
    ))
}

/// The identity of a bulk run spawned inside `parent` — the CDC bootstrap's
/// full load. Its own token (its own staging, its own lock), naming the drain
/// it runs for, so the drain's markers are `Found::Parent` to it: not a peer,
/// never deleted. That is what lets the drain keep its lock and lease through
/// the whole first run.
pub(crate) fn mint_run_within(
    mode: crate::Mode,
    src_url: &str,
    parent: &crate::naming::RunId,
) -> Result<crate::naming::RunId> {
    Ok(crate::naming::RunId::mint_within(
        land_kind(mode)?,
        &super::source_origin(src_url),
        parent,
    ))
}

/// How this run's mode lands rows, which is what decides whether a concurrent
/// run of the same table can be allowed to proceed.
///
/// `log_based` never reaches the bulk dispatcher (`transfer` routes it to the
/// CDC lane first), and it must not: a Cdc token names only EMPTY markers, which
/// is what makes a dead drain's objects collectable. A bulk run minting one
/// would have its staging — which holds data — collected by the next run. So
/// the arm is an error, not a mapping.
fn land_kind(mode: crate::Mode) -> Result<crate::naming::BulkKind> {
    use crate::naming::BulkKind;
    match mode {
        crate::Mode::Replace => Ok(BulkKind::Swap),
        crate::Mode::Append | crate::Mode::Merge => Ok(BulkKind::Incremental),
        crate::Mode::LogBased => Err(Error::InvalidInput(
            "log_based reached the bulk dispatcher".into(),
        )),
    }
}

/// A source engine, keyed by URL scheme: how to open it with a given pool size.
trait SrcScheme {
    type Src: crate::source::Source;
    async fn connect(url: &str, pool: usize) -> Result<Self::Src>;
}

struct PgFrom;
impl SrcScheme for PgFrom {
    type Src = PgSource;
    async fn connect(url: &str, pool: usize) -> Result<PgSource> {
        PgSource::connect_for_transfer(url, pool).await
    }
}
struct MyFrom;
impl SrcScheme for MyFrom {
    type Src = MySqlSource;
    async fn connect(url: &str, pool: usize) -> Result<MySqlSource> {
        MySqlSource::connect(url, pool).await
    }
}
struct ChFrom;
impl SrcScheme for ChFrom {
    type Src = ChSource;
    async fn connect(url: &str, pool: usize) -> Result<ChSource> {
        ChSource::connect(url, pool).await
    }
}
struct GsFrom;
impl SrcScheme for GsFrom {
    type Src = GsheetsSource;
    async fn connect(url: &str, _pool: usize) -> Result<GsheetsSource> {
        GsheetsSource::connect(url).await
    }
}
/// `apitap.sql(..., dest=...)`'s computed answer (`apitap-sql://<token>`).
struct SqlFrom;
impl SrcScheme for SqlFrom {
    type Src = SqlResultSource;
    async fn connect(url: &str, _pool: usize) -> Result<SqlResultSource> {
        SqlResultSource::connect(url).await
    }
}
struct GhApiFrom;
impl SrcScheme for GhApiFrom {
    type Src = GithubApiSource;
    async fn connect(url: &str, _pool: usize) -> Result<GithubApiSource> {
        GithubApiSource::connect(url).await
    }
}
struct GhFrom;
impl SrcScheme for GhFrom {
    type Src = GithubSource;
    async fn connect(url: &str, _pool: usize) -> Result<GithubSource> {
        GithubSource::connect(url).await
    }
}

/// A destination engine, keyed by URL scheme. `connect` serves single-table
/// runs; `shared` + `bind` serve multi-table runs (auth/pool once, then one
/// cheap bind per table — a 200-table schema must not open 200 pools).
trait DstScheme {
    type Sink: crate::sink::Sink;
    /// The once-per-run resource `bind` clones from (pool / HTTP client / token).
    type Shared: Clone;
    /// True where the sink drops schema qualifiers (`a.events` → `events`), so
    /// multi-table pre-flight can refuse silent overwrites up front.
    const BARE_DEST: bool;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<Self::Sink>;
    async fn shared(url: &str, cfg: &SinkCfg) -> Result<Self::Shared>;
    fn bind(shared: Self::Shared, table: &str, cfg: &SinkCfg) -> Result<Self::Sink>;
}

struct PgTo;
impl DstScheme for PgTo {
    type Sink = PgSink;
    type Shared = sqlx::PgPool;
    const BARE_DEST: bool = false;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<PgSink> {
        PgSink::connect(
            url,
            dest_table,
            cfg.shape.pipes + 1,
            cfg.pg_overlap,
            &cfg.run,
        )
        .await
    }
    async fn shared(url: &str, cfg: &SinkCfg) -> Result<sqlx::PgPool> {
        // +8 headroom over the budget: pipes take most connections, the extra
        // covers the short-lived control work (probe/DDL/finalize) of tables
        // waiting in flight.
        PgSink::shared_pool(url, cfg.shape.pipes + 8).await
    }
    fn bind(shared: sqlx::PgPool, table: &str, cfg: &SinkCfg) -> Result<PgSink> {
        PgSink::bind(shared, table, cfg.pg_overlap, &cfg.run)
    }
}
struct ChTo;
impl DstScheme for ChTo {
    type Sink = ChSink;
    type Shared = ChConn;
    const BARE_DEST: bool = true;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<ChSink> {
        let mut s = ChSink::connect(
            url,
            dest_table,
            cfg.ch_ddl.clone().for_table(dest_table),
            &cfg.run,
        )?;
        s.publish_empty = cfg.publish_empty;
        Ok(s)
    }
    async fn shared(url: &str, _cfg: &SinkCfg) -> Result<ChConn> {
        // Parse once: the reqwest client inside ChConn is shared by every table.
        ChConn::parse(url)
    }
    fn bind(shared: ChConn, table: &str, cfg: &SinkCfg) -> Result<ChSink> {
        let mut s = ChSink::bind(shared, table, cfg.ch_ddl.clone().for_table(table), &cfg.run)?;
        s.publish_empty = cfg.publish_empty;
        Ok(s)
    }
}
struct MyTo;
impl DstScheme for MyTo {
    type Sink = MySqlSink;
    type Shared = crate::sink::mysql::MySqlShared;
    const BARE_DEST: bool = true;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<MySqlSink> {
        MySqlSink::connect(url, dest_table, &cfg.run).await
    }
    async fn shared(url: &str, _cfg: &SinkCfg) -> Result<Self::Shared> {
        MySqlSink::shared_pool(url)
    }
    fn bind(shared: Self::Shared, table: &str, cfg: &SinkCfg) -> Result<MySqlSink> {
        Ok(MySqlSink::bind(shared, table, &cfg.run))
    }
}
struct GcsTo;
impl DstScheme for GcsTo {
    type Sink = GcsSink;
    type Shared = GcsConn;
    const BARE_DEST: bool = true;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<GcsSink> {
        GcsSink::bind(GcsConn::parse(url).await?, dest_table, cfg.shape, &cfg.run)
    }
    async fn shared(url: &str, _cfg: &SinkCfg) -> Result<GcsConn> {
        // Authenticate once — the token and client are shared by every table.
        GcsConn::parse(url).await
    }
    fn bind(shared: GcsConn, table: &str, cfg: &SinkCfg) -> Result<GcsSink> {
        GcsSink::bind(shared, table, cfg.shape, &cfg.run)
    }
}
struct S3To;
impl DstScheme for S3To {
    type Sink = S3Sink;
    type Shared = S3Conn;
    const BARE_DEST: bool = true;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<S3Sink> {
        S3Sink::bind(S3Conn::parse(url).await?, dest_table, cfg.shape, &cfg.run)
    }
    async fn shared(url: &str, _cfg: &SinkCfg) -> Result<S3Conn> {
        S3Conn::parse(url).await
    }
    fn bind(shared: S3Conn, table: &str, cfg: &SinkCfg) -> Result<S3Sink> {
        S3Sink::bind(shared, table, cfg.shape, &cfg.run)
    }
}
struct IceTo;
impl DstScheme for IceTo {
    type Sink = IcebergSink;
    type Shared = IcebergConn;
    const BARE_DEST: bool = true;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<IcebergSink> {
        let mut s = IcebergSink::bind_with_cap(
            IcebergConn::parse(url).await?,
            dest_table,
            cfg.shape,
            &cfg.run,
            cfg.explicit_parallel,
        )?;
        s.is_cdc_bootstrap = cfg.is_cdc_bootstrap;
        if let Some(lease) = &cfg.iceberg_epoch {
            s.set_epoch_lease(lease.clone());
        }
        if let Some(ctrl) = &cfg.bootstrap_ctrl {
            s.attach_bootstrap_ctrl(ctrl.clone());
            if let Some(gm) = ctrl.group_markers() {
                s.set_group_markers(gm);
            }
        }
        Ok(s)
    }
    async fn shared(url: &str, _cfg: &SinkCfg) -> Result<IcebergConn> {
        IcebergConn::parse(url).await
    }
    fn bind(shared: IcebergConn, table: &str, cfg: &SinkCfg) -> Result<IcebergSink> {
        let mut s =
            IcebergSink::bind_with_cap(shared, table, cfg.shape, &cfg.run, cfg.explicit_parallel)?;
        s.is_cdc_bootstrap = cfg.is_cdc_bootstrap;
        if let Some(lease) = &cfg.iceberg_epoch {
            s.set_epoch_lease(lease.clone());
        }
        if let Some(ctrl) = &cfg.bootstrap_ctrl {
            s.attach_bootstrap_ctrl(ctrl.clone());
            if let Some(gm) = ctrl.group_markers() {
                s.set_group_markers(gm);
            }
        }
        Ok(s)
    }
}
struct BqTo;
impl DstScheme for BqTo {
    type Sink = BqSink;
    type Shared = BqConn;
    const BARE_DEST: bool = true;
    async fn connect(url: &str, dest_table: &str, cfg: &SinkCfg) -> Result<BqSink> {
        let mut s = BqSink::connect(url, dest_table, cfg.shape, &cfg.run).await?;
        s.publish_empty = cfg.publish_empty;
        s.is_cdc_bootstrap = cfg.is_cdc_bootstrap;
        s.apply_explicit_parallel(cfg.explicit_parallel);
        s.apply_cluster_by(cfg.bq_cluster_by.as_deref());
        Ok(s)
    }
    async fn shared(url: &str, _cfg: &SinkCfg) -> Result<BqConn> {
        // Authenticate once (JWT sign + OAuth round-trip live in parse) — a
        // 200-table schema must not hit the token endpoint 200 times.
        BqConn::parse(url).await
    }
    fn bind(shared: BqConn, table: &str, cfg: &SinkCfg) -> Result<BqSink> {
        // BigQuery has no schema qualifiers — land `public.events` as `events`.
        let bare = table.rsplit_once('.').map_or(table, |(_, b)| b);
        let mut s = BqSink::bind(shared, bare, cfg.shape, &cfg.run)?;
        s.publish_empty = cfg.publish_empty;
        s.is_cdc_bootstrap = cfg.is_cdc_bootstrap;
        s.apply_explicit_parallel(cfg.explicit_parallel);
        s.apply_cluster_by(cfg.bq_cluster_by.as_deref());
        Ok(s)
    }
}

/// One single-table transfer over a (source, destination) pair: resolve knobs,
/// open both ends, hand off to the shared pipeline.
#[allow(clippy::too_many_arguments)]
async fn one<S: SrcScheme, D: DstScheme>(
    profile: Profile,
    pg_overlap: bool,
    src_url: &str,
    dst_url: &str,
    table: &str,
    opts: &TransferOptions,
    ch_ddl: ChDdl,
    started: std::time::Instant,
    parent: Option<&crate::naming::RunId>,
    denom: usize,
    bootstrap: Option<std::sync::Arc<super::BootstrapCtrl>>,
) -> Result<TransferReport> {
    if let Some(c) = &bootstrap {
        if c.is_cancelled() {
            return Err(c.cancel_error());
        }
    } else if crate::shutdown::process_exit_requested() {
        return Err(super::bootstrap_exit_error());
    }
    let dest_table = opts.dest_table.as_deref().unwrap_or(table);
    let source_id = super::source_identity(src_url, table);
    let shape = super::knobs_denom(
        opts,
        &profile,
        <D::Sink as crate::sink::Sink>::pipe_residency(opts.mode),
        denom,
    )?;
    // One table can never use more pipes than the profile's per-table cap —
    // clamping HERE also sizes the connection pools honestly for single-stream
    // sources (a 1-pipe github read must not open a 33-connection pool). The
    // row group was fitted for the uncapped ask; for a single-stream route that
    // is safe, not optimal (§2.D §8).
    let shape = PipeShape {
        pipes: shape.pipes.min(profile.table_pipe_cap).max(1),
        ..shape
    };
    let mem_share = super::mem_limit_bytes().map(|m| m / (denom as u64).max(1));
    let reader_pipes = <D::Sink as crate::sink::Sink>::reader_fan_in(
        shape.pipes,
        opts.parallel.is_some(),
        profile.table_pipe_cap,
        mem_share,
    );
    let cfg = SinkCfg {
        pg_overlap,
        ch_ddl,
        shape,
        run: match parent {
            Some(p) => mint_run_within(opts.mode, src_url, p)?,
            None => mint_run(opts.mode, src_url)?,
        },
        publish_empty: opts.publish_empty,
        bq_cluster_by: opts.bq_cluster_by.clone(),
        explicit_parallel: opts.parallel.is_some(),
        is_cdc_bootstrap: bootstrap.is_some(),
        iceberg_epoch: bootstrap.as_ref().and_then(|c| c.iceberg_epoch()),
        bootstrap_ctrl: bootstrap.clone(),
    };
    let (src, sink) = super::race_cancel(&bootstrap, async {
        tokio::try_join!(
            S::connect(src_url, reader_pipes + 1),
            D::connect(dst_url, dest_table, &cfg),
        )
    })
    .await?;
    super::run(
        &src,
        sink,
        table,
        opts,
        &profile,
        shape.chunk,
        reader_pipes,
        exact(reader_pipes),
        started,
        &source_id,
        bootstrap,
    )
    .await
}

/// One multi-table run: budget once, source pool once, sink resources once —
/// then every table runs the unchanged single-table lifecycle inside the
/// shared budget.
async fn many<S: SrcScheme, D: DstScheme>(
    profile: Profile,
    pg_overlap: bool,
    src_url: &str,
    dst_url: &str,
    sel: TableSel<'_>,
    opts: &TransferOptions,
    ch_ddl: ChDdl,
) -> Result<(usize, Vec<crate::TableResult>)> {
    if crate::shutdown::process_exit_requested() {
        return Err(super::bootstrap_exit_error());
    }
    let shape = super::knobs(
        opts,
        &profile,
        <D::Sink as crate::sink::Sink>::pipe_residency(opts.mode),
    )?;
    let budget = shape.pipes;
    let fan_in_budget = <D::Sink as crate::sink::Sink>::reader_fan_in(
        budget,
        opts.parallel.is_some(),
        profile.table_pipe_cap,
        super::mem_limit_bytes(),
    );
    let cfg = SinkCfg {
        pg_overlap,
        ch_ddl,
        shape,
        run: mint_run(opts.mode, src_url)?,
        publish_empty: opts.publish_empty,
        bq_cluster_by: opts.bq_cluster_by.clone(),
        explicit_parallel: opts.parallel.is_some(),
        is_cdc_bootstrap: false,
        iceberg_epoch: None,
        bootstrap_ctrl: None,
    };
    let src = crate::shutdown::race_exit(S::connect(src_url, budget.max(fan_in_budget) + 8))
        .await
        .map_err(|()| super::bootstrap_exit_error())??;
    let jobs = crate::shutdown::race_exit(jobs_for(&src, &sel, D::BARE_DEST))
        .await
        .map_err(|()| super::bootstrap_exit_error())??;
    let effective_budget = if jobs.len() == 1 {
        fan_in_budget
    } else {
        budget
    };
    let shared = crate::shutdown::race_exit(D::shared(dst_url, &cfg))
        .await
        .map_err(|()| super::bootstrap_exit_error())??;
    let mk = |t: String| {
        let (shared, cfg) = (shared.clone(), cfg.clone());
        async move { D::bind(shared, &t, &cfg) }
    };
    let r = super::run_many(
        &src,
        jobs,
        opts,
        &profile,
        shape.chunk,
        effective_budget,
        src_url,
        mk,
    )
    .await?;
    Ok((effective_budget, r))
}

/// THE route table. One line per supported pair: source adapter, destination
/// adapter, profile, and the pg_overlap flag (dead on non-Postgres dests\n/// by construction — only PgTo reads it). The macro expands it into the
/// single-table match, the multi-table match, and the "supported:" list in the
/// unsupported-route error — the three can never drift apart.
macro_rules! routes {
    ($( $sname:literal -> $dname:literal : $S:ty => $D:ty, $prof:expr, pg_overlap = $ov:expr );+ $(;)?) => {
        #[allow(clippy::too_many_arguments)]
        async fn route_single(
            s: &str, d: &str,
            src_url: &str, dst_url: &str, table: &str,
            opts: &TransferOptions, ch_ddl: ChDdl, started: std::time::Instant,
            parent: Option<&crate::naming::RunId>, denom: usize,
            bootstrap: Option<std::sync::Arc<super::BootstrapCtrl>>,
        ) -> Result<TransferReport> {
            match (s, d) {
                $( ($sname, $dname) =>
                    one::<$S, $D>($prof, $ov, src_url, dst_url, table, opts, ch_ddl, started,
                                  parent, denom, bootstrap).await, )+
                (s, d) => Err(unsupported(s, d)),
            }
        }
        async fn route_multi(
            s: &str, d: &str,
            src_url: &str, dst_url: &str, sel: TableSel<'_>,
            opts: &TransferOptions, ch_ddl: ChDdl,
        ) -> Result<(usize, Vec<crate::TableResult>)> {
            match (s, d) {
                $( ($sname, $dname) =>
                    many::<$S, $D>($prof, $ov, src_url, dst_url, sel, opts, ch_ddl).await, )+
                (s, d) => Err(unsupported(s, d)),
            }
        }
        /// Every table pair, for guard tests: entries must be norm() fixed
        /// points (an alias spelling would be silently unreachable) and unique
        /// (a duplicate would silently lose to the first line).
        #[cfg(test)]
        const ROUTES: &[(&str, &str)] = &[ $( ($sname, $dname) ),+ ];
        fn unsupported(s: &str, d: &str) -> Error {
            Error::InvalidInput(format!(
                "unsupported route {s}:// → {d}:// (supported: {})",
                [ $( concat!($sname, "→", $dname) ),+ ].join(", "),
            ))
        }
    };
}

routes! {
    "postgres" -> "postgres"   : PgFrom => PgTo, PG_PG,   pg_overlap = true;
    "postgres" -> "clickhouse" : PgFrom => ChTo, TO_CH,   pg_overlap = false;
    "postgres" -> "mysql"      : PgFrom => MyTo, MY_MY,   pg_overlap = false;
    "postgres" -> "bigquery"   : PgFrom => BqTo, TO_BQ,   pg_overlap = false;
    "mysql"    -> "clickhouse" : MyFrom => ChTo, MY_CH,   pg_overlap = false;
    "mysql"    -> "postgres"   : MyFrom => PgTo, MY_PG,   pg_overlap = true;
    "mysql"    -> "mysql"      : MyFrom => MyTo, MY_MY,   pg_overlap = false;
    "gsheets"  -> "postgres"   : GsFrom => PgTo, GSHEETS, pg_overlap = false;
    "gsheets"  -> "clickhouse" : GsFrom => ChTo, GSHEETS, pg_overlap = false;
    "gsheets"  -> "mysql"      : GsFrom => MyTo, GSHEETS, pg_overlap = false;
    "github"   -> "postgres"   : GhFrom => PgTo, GITHUB,  pg_overlap = false;
    "github"   -> "clickhouse" : GhFrom => ChTo, GITHUB,  pg_overlap = false;
    "github"   -> "mysql"      : GhFrom => MyTo, GITHUB,  pg_overlap = false;
    "postgres" -> "gcs"        : PgFrom => GcsTo, TO_GCS,  pg_overlap = false;
    "postgres" -> "s3"         : PgFrom => S3To, TO_S3,  pg_overlap = false;
    "postgres" -> "iceberg"    : PgFrom => IceTo, TO_ICEBERG, pg_overlap = false;
    "github+api" -> "postgres"  : GhApiFrom => PgTo, GH_API, pg_overlap = false;
    "github+api" -> "clickhouse": GhApiFrom => ChTo, GH_API, pg_overlap = false;
    "github+api" -> "mysql"     : GhApiFrom => MyTo, GH_API, pg_overlap = false;
    "github+api" -> "bigquery"  : GhApiFrom => BqTo, GH_API, pg_overlap = false;
    "github+api" -> "gcs"       : GhApiFrom => GcsTo, GH_API, pg_overlap = false;
    "github+api" -> "s3"        : GhApiFrom => S3To, GH_API, pg_overlap = false;
    "github+api" -> "iceberg"   : GhApiFrom => IceTo, GH_API, pg_overlap = false;
    "mysql"    -> "bigquery"   : MyFrom => BqTo, TO_BQ,   pg_overlap = false;
    "mysql"    -> "gcs"        : MyFrom => GcsTo, TO_GCS, pg_overlap = false;
    "mysql"    -> "s3"         : MyFrom => S3To, TO_S3, pg_overlap = false;
    "mysql"    -> "iceberg"    : MyFrom => IceTo, TO_ICEBERG, pg_overlap = false;
    "gsheets"  -> "bigquery"   : GsFrom => BqTo, GSHEETS, pg_overlap = false;
    "gsheets"  -> "gcs"        : GsFrom => GcsTo, GSHEETS, pg_overlap = false;
    "gsheets"  -> "s3"         : GsFrom => S3To, GSHEETS, pg_overlap = false;
    "gsheets"  -> "iceberg"    : GsFrom => IceTo, GSHEETS, pg_overlap = false;
    "github"   -> "bigquery"   : GhFrom => BqTo, GITHUB,  pg_overlap = false;
    "github"   -> "gcs"        : GhFrom => GcsTo, GITHUB, pg_overlap = false;
    "github"   -> "s3"         : GhFrom => S3To, GITHUB, pg_overlap = false;
    "github"   -> "iceberg"    : GhFrom => IceTo, GITHUB, pg_overlap = false;
    "clickhouse" -> "clickhouse": ChFrom => ChTo, CH_CH, pg_overlap = false;
    "apitap-sql" -> "postgres"  : SqlFrom => PgTo, GSHEETS, pg_overlap = false;
    "apitap-sql" -> "clickhouse": SqlFrom => ChTo, GSHEETS, pg_overlap = false;
    "apitap-sql" -> "mysql"     : SqlFrom => MyTo, GSHEETS, pg_overlap = false;
    "apitap-sql" -> "bigquery"  : SqlFrom => BqTo, GSHEETS, pg_overlap = false;
    "apitap-sql" -> "gcs"       : SqlFrom => GcsTo, GSHEETS, pg_overlap = false;
    "apitap-sql" -> "s3"        : SqlFrom => S3To, GSHEETS, pg_overlap = false;
    "apitap-sql" -> "iceberg"   : SqlFrom => IceTo, GSHEETS, pg_overlap = false;
}

/// Pairs consciously NOT in the table, each with its reason — the completeness
/// test forces every (source, destination) combination to be either WIRED or
/// listed HERE. Adding a source without covering every destination fails the
/// build, on purpose: "new source reaches every destination" is a contract now.
#[cfg(test)]
const NOT_YET: &[(&str, &str, &str)] = &[
    // The ClickHouse source speaks RowBinary — which is exactly what the
    // ClickHouse sink eats, so ch→ch needs no encoder at all. Every other
    // destination wants PgCopyBinary (postgres/s3/iceberg, and the parquet
    // lanes of gcs/bigquery) or MyTsv (mysql): each is a new data-plane
    // encoder, per the cost model in plan.rs.
    (
        "clickhouse",
        "postgres",
        "needs a ClickHouse→PgCopyBinary encoder",
    ),
    ("clickhouse", "mysql", "needs a ClickHouse→MyTsv encoder"),
    (
        "clickhouse",
        "bigquery",
        "needs a ClickHouse→PgCopyBinary encoder",
    ),
    (
        "clickhouse",
        "gcs",
        "needs a ClickHouse→PgCopyBinary encoder",
    ),
    (
        "clickhouse",
        "s3",
        "needs a ClickHouse→PgCopyBinary encoder",
    ),
    (
        "clickhouse",
        "iceberg",
        "needs a ClickHouse→PgCopyBinary encoder",
    ),
];

pub(crate) async fn single(
    src_url: &str,
    dst_url: &str,
    table: &str,
    opts: &TransferOptions,
    parent: Option<&crate::naming::RunId>,
    denom: usize,
    bootstrap: Option<std::sync::Arc<super::BootstrapCtrl>>,
) -> Result<TransferReport> {
    let started = std::time::Instant::now();
    let src_scheme = norm(src_url.split("://").next().unwrap_or(""));
    let dst_scheme = norm(dst_url.split("://").next().unwrap_or(""));
    let ch_ddl = ChDdl::from_opts(opts, dst_scheme == "clickhouse")?;
    route_single(
        src_scheme, dst_scheme, src_url, dst_url, table, opts, ch_ddl, started, parent, denom,
        bootstrap,
    )
    .await
}

/// Which tables a multi-table run moves.
pub(crate) enum TableSel<'a> {
    /// An explicit list, every name verified against the source catalog up front.
    List(&'a [String]),
    /// Every base table (+ Postgres matviews) in one schema. `None` = the MySQL
    /// URL's database; Postgres has no such default and requires the name.
    Schema(Option<&'a str>),
}

async fn jobs_for<S: crate::source::Source>(
    src: &S,
    sel: &TableSel<'_>,
    bare_dest: bool,
) -> Result<Vec<super::TableJob>> {
    let cat = match sel {
        TableSel::List(ts) => {
            if ts.is_empty() {
                return Err(Error::InvalidInput("tables list is empty".into()));
            }
            src.catalog(None, Some(ts)).await?
        }
        TableSel::Schema(s) => src.catalog(*s, None).await?,
    };
    if cat.is_empty() {
        return Err(Error::InvalidInput(
            "no tables to transfer (empty schema?)".into(),
        ));
    }
    // Multi-table keeps source names, and ClickHouse/MySQL/BigQuery sinks drop the
    // schema qualifier — `a.events` and `b.events` would silently overwrite each
    // other there. Postgres keeps qualifiers, but `events` and `public.events` are
    // ONE relation under the default search_path (the same normalization
    // `source_identity` applies), so unqualified names normalize before the check.
    // Refuse up front instead of racing two loads into one staging table.
    let mut seen = std::collections::HashSet::new();
    for (name, _) in &cat {
        let key = if bare_dest {
            name.rsplit_once('.')
                .map_or(name.as_str(), |(_, t)| t)
                .to_string()
        } else {
            // Same rule as source_identity — ONE copy, in the dialect.
            crate::dialect::postgres::canonical_table(name)
        };
        if !seen.insert(key.clone()) {
            return Err(Error::InvalidInput(format!(
                "two source tables land on the same destination table '{key}' — \
                 transfer them in separate calls"
            )));
        }
    }
    // Naming one of apitap's own artifacts as a table to transfer is always a
    // mistake — most often a `schema=` run against a destination that apitap
    // itself has written to. Discovery hides them now, but an explicit
    // `tables=[...]` can still reach one, and copying a half-written staging
    // table somewhere is never what anybody meant.
    for key in &seen {
        let bare = key.rsplit_once('.').map_or(key.as_str(), |(_, t)| t);
        if crate::naming::is_artifact(bare) {
            return Err(Error::InvalidInput(format!(
                "'{key}' is one of apitap's own working tables, not a table to \
                 transfer — it holds a partial load or replication state, and \
                 its contents are meaningless outside the run that made it"
            )));
        }
    }
    // A sibling named like another table's staging artifact would get DROPped by
    // that table's prepare mid-run — reserve the `__apitap_*` namespace up front.
    for key in &seen {
        // Derived from the enum, never a literal list: this reserved exactly
        // two of the nine suffixes in use, so a user table named like any of
        // the other seven was silently destroyed by a sibling's run.
        for suffix in crate::naming::Artifact::ALL
            .iter()
            .filter(|a| a.reserved())
            .map(|a| a.suffix())
        {
            if let Some(base) = key.strip_suffix(suffix) {
                if seen.contains(base) {
                    return Err(Error::InvalidInput(format!(
                        "table '{key}' collides with the staging artifacts of \
                         '{base}' — transfer them in separate calls"
                    )));
                }
            }
        }
    }
    Ok(cat
        .into_iter()
        .map(|(table, est_rows)| super::TableJob { table, est_rows })
        .collect())
}

pub(crate) async fn multi(
    src_url: &str,
    dst_url: &str,
    sel: TableSel<'_>,
    opts: &TransferOptions,
) -> Result<MultiReport> {
    let started = std::time::Instant::now();
    let src_scheme = norm(src_url.split("://").next().unwrap_or(""));
    let dst_scheme = norm(dst_url.split("://").next().unwrap_or(""));
    if opts.dest_table.is_some() {
        return Err(Error::InvalidInput(
            "dest_table applies to single-table transfers — multi-table runs keep \
             the source names"
                .into(),
        ));
    }
    let ch_ddl = ChDdl::from_opts(opts, dst_scheme == "clickhouse")?;
    let (budget, results) =
        route_multi(src_scheme, dst_scheme, src_url, dst_url, sel, opts, ch_ddl).await?;

    Ok(MultiReport {
        rows: results
            .iter()
            .filter(|r| r.error.is_none())
            .map(|r| r.rows)
            .sum(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        budget,
        tables: results,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{Delta, Lane, TablePlan, WireFormat};

    /// The bulk dispatcher cannot mint a drain's identity. A Cdc token names
    /// only empty markers, and that is what lets a dead drain's objects be
    /// collected; a bulk run holding one would have its staging collected
    /// under it by the next run.
    #[test]
    fn mint_bulk_never_yields_cdc() {
        use crate::naming::{BulkKind, LandKind};
        assert!(land_kind(crate::Mode::LogBased).is_err());
        assert!(mint_run(crate::Mode::LogBased, "postgres://h/db").is_err());
        assert_eq!(land_kind(crate::Mode::Replace).unwrap(), BulkKind::Swap);
        assert_eq!(
            land_kind(crate::Mode::Append).unwrap(),
            BulkKind::Incremental
        );
        assert_eq!(
            land_kind(crate::Mode::Merge).unwrap(),
            BulkKind::Incremental
        );
        for (mode, want) in [
            (crate::Mode::Replace, LandKind::Swap),
            (crate::Mode::Append, LandKind::Incremental),
            (crate::Mode::Merge, LandKind::Incremental),
        ] {
            assert_eq!(
                mint_run(mode, "postgres://h/db").unwrap().kind(),
                want,
                "{mode:?}"
            );
        }
    }

    /// A Source that only answers catalog() — jobs_for touches nothing else.
    struct FakeCatalog(Vec<(&'static str, i64)>);
    impl crate::source::Source for FakeCatalog {
        fn cursor_quoted(&self, _udt: &str) -> Result<bool> {
            unimplemented!()
        }
        async fn probe(&self, _t: &str) -> Result<TablePlan> {
            unimplemented!()
        }
        async fn catalog(
            &self,
            _schema: Option<&str>,
            _tables: Option<&[String]>,
        ) -> Result<Vec<(String, i64)>> {
            Ok(self.0.iter().map(|(n, e)| (n.to_string(), *e)).collect())
        }
        fn can_produce(&self, _p: &TablePlan, _f: WireFormat) -> bool {
            unimplemented!()
        }
        fn plan_lane(&self, _p: &TablePlan, _f: WireFormat) -> Lane {
            unimplemented!()
        }
        async fn span_stmts(
            &self,
            _t: &str,
            _p: &TablePlan,
            _l: &Lane,
            _w: usize,
            _d: Option<&Delta>,
        ) -> Result<Vec<String>> {
            unimplemented!()
        }
        async fn run_workers<L: crate::sink::Loader>(
            &self,
            _p: &TablePlan,
            _l: &Lane,
            _s: Vec<String>,
            _ld: crate::pipe::Pipes<L>,
            _c: usize,
        ) -> Result<u64> {
            unimplemented!()
        }
    }

    fn names(src: Vec<(&'static str, i64)>) -> FakeCatalog {
        FakeCatalog(src)
    }

    #[test]
    fn scheme_aliases_normalize_and_unknowns_pass_through() {
        assert_eq!(norm("postgresql"), "postgres");
        assert_eq!(norm("clickhouse+https"), "clickhouse");
        assert_eq!(norm("gsheets"), "gsheets");
        assert_eq!(norm("sqlite"), "sqlite");
    }

    #[test]
    fn every_source_reaches_every_destination_or_says_why_not() {
        const SOURCES: &[&str] = &[
            "postgres",
            "mysql",
            "gsheets",
            "github",
            "github+api",
            "clickhouse",
            "apitap-sql",
        ];
        const DESTS: &[&str] = &[
            "postgres",
            "clickhouse",
            "mysql",
            "bigquery",
            "gcs",
            "s3",
            "iceberg",
        ];
        // The declared sets must EQUAL what the table mentions — a new adapter
        // wired with a single route line would otherwise silently escape the
        // matrix walk below.
        let seen_src: std::collections::BTreeSet<&str> = ROUTES
            .iter()
            .map(|(s, _)| *s)
            .chain(NOT_YET.iter().map(|(s, _, _)| *s))
            .collect();
        let seen_dst: std::collections::BTreeSet<&str> = ROUTES
            .iter()
            .map(|(_, d)| *d)
            .chain(NOT_YET.iter().map(|(_, d, _)| *d))
            .collect();
        assert_eq!(
            seen_src,
            SOURCES.iter().copied().collect(),
            "a scheme appears in the route table that the matrix test doesn't \
             cover (or vice versa) — update SOURCES here"
        );
        assert_eq!(
            seen_dst,
            DESTS.iter().copied().collect(),
            "a scheme appears in the route table that the matrix test doesn't \
             cover (or vice versa) — update DESTS here"
        );
        for s in SOURCES {
            for d in DESTS {
                let wired = ROUTES.contains(&(*s, *d));
                let deferred = NOT_YET.iter().any(|(ns, nd, _)| ns == s && nd == d);
                assert!(
                    wired || deferred,
                    "route {s} → {d} is neither wired nor consciously deferred \
                     (add the table line, or a NOT_YET entry with a reason)"
                );
                assert!(
                    !(wired && deferred),
                    "route {s} → {d} is both wired and in NOT_YET — remove the exemption"
                );
            }
        }
    }

    #[test]
    fn route_table_entries_are_norm_fixed_points_and_unique() {
        // An alias spelling ("postgresql") would compile fine yet be silently
        // unreachable (norm() runs before the match); a duplicate pair would
        // silently lose to the first line. Both are caught here.
        let mut seen = std::collections::HashSet::new();
        for (s, d) in ROUTES {
            assert_eq!(
                norm(s),
                *s,
                "route source '{s}' is not the canonical spelling"
            );
            assert_eq!(
                norm(d),
                *d,
                "route dest '{d}' is not the canonical spelling"
            );
            assert!(seen.insert((s, d)), "duplicate route line {s}→{d}");
        }
    }

    #[test]
    fn unsupported_error_lists_the_route_table() {
        let msg = unsupported("sqlite", "postgres").to_string();
        assert!(msg.contains("sqlite:// → postgres://"));
        // Generated from the SAME table as the match — spot-check both ends.
        assert!(msg.contains("postgres→postgres"));
        assert!(msg.contains("gsheets→clickhouse"));
    }

    #[tokio::test]
    async fn jobs_for_passes_names_and_estimates_through() {
        let src = names(vec![("public.big", 1_000_000), ("public.small", -1)]);
        let jobs = jobs_for(&src, &TableSel::Schema(Some("public")), false)
            .await
            .unwrap();
        assert_eq!(jobs.len(), 2);
        assert_eq!(jobs[0].table, "public.big");
        assert_eq!(jobs[0].est_rows, 1_000_000);
        assert_eq!(jobs[1].est_rows, -1);
    }

    #[tokio::test]
    async fn jobs_for_rejects_empty_list_before_touching_the_source() {
        let src = names(vec![]);
        let err = jobs_for(&src, &TableSel::List(&[]), false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("empty"));
    }

    #[tokio::test]
    async fn bare_dest_collision_is_caught_up_front() {
        // ClickHouse/MySQL/BigQuery sinks drop the qualifier — a.events and
        // b.events would silently overwrite each other.
        let src = names(vec![("a.events", 10), ("b.events", 10)]);
        let err = jobs_for(&src, &TableSel::Schema(Some("x")), true)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("events"));
    }

    #[tokio::test]
    async fn pg_alias_of_one_relation_is_caught() {
        // 'events' and 'public.events' are ONE Postgres relation under the
        // default search_path — racing two loads into one staging table.
        let src = names(vec![("events", 10), ("public.events", 10)]);
        let err = jobs_for(&src, &TableSel::Schema(Some("public")), false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("public.events"));
        // Distinct schemas stay distinct on PG dests (qualifiers are kept).
        let src = names(vec![("a.events", 10), ("b.events", 10)]);
        assert!(jobs_for(&src, &TableSel::Schema(Some("x")), false)
            .await
            .is_ok());
    }

    #[tokio::test]
    async fn apitap_staging_namespace_is_reserved() {
        // A sibling named like another table's staging artifact would get
        // DROPped by that table's prepare mid-run.
        let src = names(vec![("foo", 10), ("foo__apitap_staging", 10)]);
        let err = jobs_for(&src, &TableSel::Schema(Some("public")), true)
            .await
            .unwrap_err();
        // The message changed when the artifact guard moved ahead of the
        // sibling-collision check: naming one of apitap's own working tables
        // is refused outright now, whether or not its base table is in the
        // same run. Assert on the property, not on the older wording.
        let msg = err.to_string();
        assert!(
            msg.contains("working tables") || msg.contains("staging artifacts"),
            "unexpected refusal: {msg}"
        );
    }
}
