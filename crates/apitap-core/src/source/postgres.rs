//! Postgres connector: [`PgSource`] (raw `COPY … TO STDOUT` byte streams) and
//! [`PgSink`] (`COPY … FROM STDIN (FORMAT binary)` with staging + atomic swap).
//!
//! The source never decodes rows. It produces four wire formats:
//!
//! - **PgCopyBinary** — the raw binary COPY stream relayed byte-for-byte (exactly what
//!   `psql src | psql dst` would move, minus the shell). Per-span framing (header /
//!   trailer) is stripped so many spans concatenate into ONE destination COPY, which
//!   lets the work-stealing span queue balance straggler tails.
//! - **RowBinary** — the binary COPY stream transcoded in-flight by
//!   [`crate::wire::rowbinary::Transcoder`] (byte-swaps, epoch rebasing, exact NUMERIC
//!   scaling) — Postgres skips text formatting, ClickHouse skips text parsing.
//! - **TabSeparated** — text COPY relayed untouched (Postgres `text` COPY and
//!   ClickHouse TabSeparated share the tab delimiter, `\N` NULLs and `\t\n\r\\`
//!   escapes; corner case: a literal vertical tab escapes as `\v`, which ClickHouse
//!   doesn't unescape — checksum validation would catch it). This is the fallback for
//!   tables with a column the binary transcoder doesn't cover.
//! - **MyTsv** — the binary COPY stream rendered in-flight into MySQL's
//!   `LOAD DATA` text dialect by [`crate::wire::pgmytsv::PgToMyTsv`] (offset-free
//!   UTC datetimes, `1`/`0` booleans, HEX bytea) — relaying Postgres TEXT COPY
//!   would be wrong here, the escape dialects differ (`\v`, `\b`, `\f`).

use super::{span_range, spans};
use crate::dialect::postgres::{quote_ident, quote_ident_path};
use crate::error::{Error, Result};
use crate::pipe::{Pipe, PipeBody, Pipes, Rows, Spans};
use crate::plan::{ColumnPlan, Delivered, Delta, Lane, LaneCol, TablePlan, WireFormat};
use crate::sink::Loader;
use crate::source::Source;
use crate::wire::pgcopy::SpanStrip;
use crate::wire::pgmytsv::{my_tsv_type, MyType, PgToMyTsv};
use crate::wire::rowbinary::{rb_type, RbType, Transcoder};
use futures::TryStreamExt;
use sqlx::postgres::{PgPoolCopyExt, PgPoolOptions};
use sqlx::{PgPool, Row};
// ---------------------------------------------------------------------------------
// Source
// ---------------------------------------------------------------------------------

/// The words a connect that found no free connection fails with (the
/// key-range probe waits on them: `sql::key_range_of`).
pub(crate) const NO_CONNECTION: &str = "no connection within 30 s";

/// Human-readable wait reason exposed via [`crate::progress::live_wait_reason_after`]
/// while a transfer waits for a free PostgreSQL connection (B268).
pub(crate) const PG_CONN_WAIT_REASON: &str =
    "Waiting for a PostgreSQL source connection (role CONNECTION LIMIT or max_connections is full)";

fn build_pg_pool_options(max: u32, acquire_timeout_secs: Option<u64>) -> PgPoolOptions {
    let mut opts = PgPoolOptions::new()
        .max_connections(max)
        .idle_timeout(std::time::Duration::from_secs(30));
    if let Some(secs) = acquire_timeout_secs {
        opts = opts.acquire_timeout(std::time::Duration::from_secs(secs));
    }
    opts.after_connect(|conn, _meta| {
        Box::pin(async move {
            // timestamptz then serializes with a "+00" offset in text mode, which
            // ClickHouse's best_effort parser reads — saves an AT TIME ZONE cast on
            // every row. Binary streams are timezone-independent, so this is safe
            // for every lane.
            sqlx::Executor::execute(
                &mut *conn,
                "SET timezone = 'UTC'; SET bytea_output = 'hex'; SET intervalstyle = 'postgres'; SET datestyle = 'ISO'; SET extra_float_digits = 3",
            )
            .await?;
            // Best-effort: avoid ~200ms PG LLVM JIT compile on cold MIN/MAX & fallback scans.
            let _ = sqlx::Executor::execute(&mut *conn, "SET jit = off").await;
            Ok(())
        })
    })
}

async fn connect_pool(url: &str, max: u32) -> Result<PgPool> {
    connect_pool_with_wait(url, max, false).await
}

async fn connect_pool_with_wait(url: &str, max: u32, report_wait: bool) -> Result<PgPool> {
    // TLS by default off-loopback (review P0-3); explicit modes honoured.
    let user_url = url;
    let url = crate::dialect::postgres::secure_url(url);
    let had_idle = PgSource::has_idle_for_url(user_url);
    let first = build_pg_pool_options(max, had_idle.then_some(5))
        .connect(&url)
        .await;
    let res = match first {
        Ok(pool) => Ok(pool),
        Err(e) if matches!(e, sqlx::Error::PoolTimedOut) || too_many_connections(&e) => {
            let evicted = PgSource::evict_idle_for_url(user_url).await;
            if evicted > 0 || had_idle {
                let confirmed_53300 = if report_wait {
                    match url.parse::<sqlx::postgres::PgConnectOptions>() {
                        Ok(opts) => confirm_pg_53300_for_wait(&e, &opts).await,
                        Err(_) => too_many_connections(&e),
                    }
                } else {
                    false
                };
                let _wait_guard = confirmed_53300
                    .then(|| crate::progress::WaitReasonGuard::enter(PG_CONN_WAIT_REASON));
                build_pg_pool_options(max, None).connect(&url).await
            } else {
                Err(e)
            }
        }
        Err(e) => Err(e),
    };
    res.map_err(|e| match e {
        // sqlx retries "too many clients" until its acquire wait ends and
        // then says only "pool timed out" (W1 round P, L4): name it.
        sqlx::Error::PoolTimedOut => crate::error::Error::Connect(format!(
            "postgres source: {NO_CONNECTION}: the server kept refusing new connections (its \
             max_connections, or the role's CONNECTION LIMIT, in use) or did not answer; run fewer statements \
             at once or raise the server's limit"
        )),
        e => crate::dialect::postgres::connect_error("postgres source", user_url, e),
    })
}

/// A planning query's connection, put back in the pool before the next
/// planning query asks for one (W1 round P, p8). sqlx returns a dropped
/// connection from a spawned task: a query right after the last one found the
/// pool with no idle connection yet and dialled a second, which a role with
/// one connection free refused until sqlx's 30 s acquire wait ended
/// ("probing primary key of …: pool timed out", e2e_sql_pool_low).
async fn planning_conn(pool: &PgPool) -> std::result::Result<Settled, sqlx::Error> {
    Ok(Settled(Some(pool.acquire().await?)))
}

/// [`planning_conn`]'s connection; [`Settled::done`] puts it back and waits.
struct Settled(Option<sqlx::pool::PoolConnection<sqlx::Postgres>>);

impl Settled {
    fn c(&mut self) -> &mut sqlx::PgConnection {
        self.0.as_mut().expect("a settled connection used after done")
    }

    async fn done(mut self) {
        if let Some(mut c) = self.0.take() {
            c.return_to_pool().await;
        }
    }
}

/// `fetch_one` on a [`planning_conn`], the connection back in the pool
/// before the answer returns.
trait FetchOneSettled<O> {
    async fn fetch_one_settled(self, pool: &PgPool) -> std::result::Result<O, sqlx::Error>;
}

impl<'q, O, A> FetchOneSettled<O> for sqlx::query::QueryAs<'q, sqlx::Postgres, O, A>
where
    O: Send + Unpin + for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow>,
    A: 'q + Send + sqlx::IntoArguments<'q, sqlx::Postgres>,
{
    async fn fetch_one_settled(self, pool: &PgPool) -> std::result::Result<O, sqlx::Error> {
        let mut c = planning_conn(pool).await?;
        let r = self.fetch_one(c.c()).await;
        c.done().await;
        r
    }
}

/// Whether an int cursor's value ranges split the read (else ctid pages):
/// only for a delta, where the min/max probe under the cursor predicate
/// bounds the scan. Round I (B): without a delta an int-PK range span was
/// planned as a FULL seq scan with a filter on a large table (ice_src, 6 GB:
/// 12 spans = 12 heap scans, 81k rows/s per backend against a TID Range
/// Scan's 300k), so replace, bootstrap and read() split by ctid pages.
fn int_range_spans(has_delta: bool) -> bool {
    has_delta
}

/// One span of a delta split by cursor VALUE (S1): `[lo, hi)`, the first
/// span without a lower bound, the last without an upper bound and carrying
/// the NULL cursors when the column is nullable.
#[derive(Debug, Clone, PartialEq)]
struct ValueSpan<'a> {
    lo: Option<&'a str>,
    hi: Option<&'a str>,
    nulls: bool,
}

/// The spans for the server-computed interior cut points `cuts` (monotone,
/// possibly equal when the delta holds one distinct value): `cuts.len() + 1`
/// half-open spans that cover every non-NULL value exactly once, whatever
/// the rounding, a value equal to a cut belongs to the span starting there.
/// Open at both ends, so a row committed between the probe and the workers'
/// snapshot is read whatever its value.
fn value_spans(cuts: &[String], nullable: bool) -> Vec<ValueSpan<'_>> {
    (0..=cuts.len())
        .map(|k| ValueSpan {
            lo: k.checked_sub(1).map(|i| cuts[i].as_str()),
            hi: cuts.get(k).map(|c| c.as_str()),
            nulls: nullable && k == cuts.len(),
        })
        .collect()
}

/// The WHERE condition of one value span over `qcol`, values cast to `ty`.
fn value_span_sql(qcol: &str, ty: &str, s: &ValueSpan) -> String {
    let lit = |v: &str| format!("'{}'::{ty}", v.replace('\'', "''"));
    let mut parts = Vec::new();
    if let Some(lo) = s.lo {
        parts.push(format!("{qcol} >= {}", lit(lo)));
    }
    if let Some(hi) = s.hi {
        parts.push(format!("{qcol} < {}", lit(hi)));
    }
    let range = if parts.is_empty() { "true".to_string() } else { parts.join(" AND ") };
    if s.nulls {
        format!("(({range}) OR {qcol} IS NULL)")
    } else {
        range
    }
}

pub(crate) struct PgSource {
    pool: PgPool,
    /// Clean URL (internal params stripped) — the raw COPY plane dials its
    /// own plain-TCP connections from it.
    url: std::sync::Arc<str>,
    /// log_based bootstrap: exported snapshot every COPY span pins itself to
    /// (each span runs in REPEATABLE READ + SET TRANSACTION SNAPSHOT).
    snapshot: Option<std::sync::Arc<str>>,
    /// B236: Set ONLY by CDC initial copy (`__apitap_cdc_truncate=0|1`), never by
    /// Full load, Append, or `apitap.sql()`. Carries `pg_publication.pubtruncate`.
    cdc_bootstrap_pubtruncate: Option<bool>,
    /// B225: Optional SQL Studio execution deadline enforced via transaction-local
    /// `set_config('statement_timeout', ..., true)` inside a `BEGIN READ ONLY` tx.
    /// `None` for all bulk transfers, CDC, and Resync.
    source_deadline: Option<std::time::Instant>,
    /// B277: True ONLY for transfer-owned sources (`connect_for_transfer`), never
    /// for SQL Studio (`connect` / `connect_shared`), so Studio waits never stain
    /// healthy pipelines.
    report_wait: bool,
}

/// B225: Transaction-local Postgres `statement_timeout` SQL that clamps the
/// timeout to at most `rem_ms` milliseconds while preserving any shorter
/// customer-configured database/role timeout (`s > 0 AND s < rem_ms`).
/// Uses `is_local = true` (`SET LOCAL` semantics) so it automatically reverts
/// at `COMMIT`/`ROLLBACK` and never leaks across PgBouncer transaction pooling.
pub(crate) fn pg_local_timeout_sql(rem_ms: u64) -> String {
    let ms = rem_ms.clamp(1, i32::MAX as u64);
    format!(
        "SELECT set_config(\
            'statement_timeout', \
            (CASE WHEN s > 0 AND s < {ms} THEN s ELSE {ms} END)::text || 'ms', \
            true\
         ) FROM (SELECT setting::bigint AS s FROM pg_catalog.pg_settings WHERE name = 'statement_timeout') t"
    )
}

impl PgSource {
    #[cfg(test)]
    pub(crate) fn mock_for_test() -> Self {
        let url = "postgres://u@127.0.0.1:1/db";
        Self {
            pool: PgPoolOptions::new().connect_lazy(url).unwrap(),
            url: std::sync::Arc::from(url),
            snapshot: None,
            cdc_bootstrap_pubtruncate: None,
            source_deadline: None,
            report_wait: false,
        }
    }
    /// Attach a SQL Studio source execution deadline (B225).
    pub(crate) fn with_source_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.source_deadline = deadline;
        self
    }

    /// The pool, for apitap.sql()'s key-range probe.
    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub(crate) async fn connect(url: &str, max_conns: usize) -> Result<Self> {
        Self::connect_with_wait(url, max_conns, false).await
    }

    /// Connect for a transfer (Full load / CDC bootstrap), enabling B268/B277
    /// transfer wait-reason reporting across this source and its spawned workers.
    pub(crate) async fn connect_for_transfer(url: &str, max_conns: usize) -> Result<Self> {
        Self::connect_with_wait(url, max_conns, true).await
    }

    async fn connect_with_wait(url: &str, max_conns: usize, report_wait: bool) -> Result<Self> {
        // Internal params ride the URL across the scheme-dispatch boundary
        // without widening every trait; they are stripped before sqlx sees the URL.
        let (url, snapshot, cdc_bootstrap_pubtruncate) = split_pg_internal_params(url);
        Ok(Self {
            pool: connect_pool_with_wait(&url, max_conns as u32, report_wait).await?,
            url: std::sync::Arc::from(url.as_str()),
            snapshot,
            cdc_bootstrap_pubtruncate,
            source_deadline: None,
            report_wait,
        })
    }

    fn shared_pools() -> &'static std::sync::Mutex<std::collections::HashMap<(u64, String), PgPool>> {
        static POOLS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<(u64, String), PgPool>>> =
            std::sync::OnceLock::new();
        POOLS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    fn shared_pools_last_used() -> &'static std::sync::Mutex<std::collections::HashMap<(u64, String), std::time::Instant>> {
        static LAST: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<(u64, String), std::time::Instant>>,
        > = std::sync::OnceLock::new();
        LAST.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    fn touch_shared_pool_used(scope: u64, clean: &str) {
        if let Ok(mut g) = Self::shared_pools_last_used().lock() {
            g.insert((scope, clean.to_string()), std::time::Instant::now());
        }
        ensure_pg_idle_reaper();
    }

    /// Reap idle connections from `shared_pools` that have not been touched for
    /// `>= 30 s` and have no active checked-out connections, without closing the
    /// `PgPool` itself. Closes the gap where sqlx's built-in reaper only checks
    /// every `idle_timeout` period (up to 60 s worst case).
    fn reap_shared_pools_expired() -> usize {
        let now = std::time::Instant::now();
        let stale_keys: Vec<(u64, String)> = Self::shared_pools_last_used()
            .lock()
            .ok()
            .map(|g| {
                g.iter()
                    .filter(|(_, ts)| now.duration_since(**ts).as_secs() >= 30)
                    .map(|(k, _)| k.clone())
                    .collect()
            })
            .unwrap_or_default();
        if stale_keys.is_empty() {
            return 0;
        }
        let pools: Vec<PgPool> = Self::shared_pools()
            .lock()
            .ok()
            .map(|g| {
                stale_keys
                    .iter()
                    .filter_map(|k| g.get(k).filter(|p| !p.is_closed()).cloned())
                    .collect()
            })
            .unwrap_or_default();
        let mut reaped = 0usize;
        for pool in pools {
            if pool.num_idle() > 0 && pool.size() as usize == pool.num_idle() {
                while let Some(conn) = pool.try_acquire() {
                    drop(conn.detach());
                    reaped += 1;
                }
            }
        }
        reaped
    }

    /// Reuse a scope-local lazy `PgPool` (`max_connections = 8`, opening 1
    /// connection on demand for planning/metadata and supporting fallback
    /// readers) keyed by `(runtime_pool_scope, snapshot-stripped URL)`.
    /// Eliminates repeated SCRAM-SHA-256 handshakes across planning, key-range
    /// probes, and reads while isolating per-slot-group runtimes (B393).
    pub(crate) async fn connect_shared(url: &str) -> Result<Self> {
        let (clean, snapshot, cdc_bootstrap_pubtruncate) = split_pg_internal_params(url);
        let scope = crate::pool_scope::current_runtime_pool_scope();
        let key = (scope, clean.clone());
        Self::touch_shared_pool_used(scope, &clean);
        if let Some(pool) = Self::shared_pools()
            .lock()
            .ok()
            .and_then(|g| g.get(&key).filter(|p| !p.is_closed()).cloned())
        {
            return Ok(Self {
                pool,
                url: std::sync::Arc::from(clean.as_str()),
                snapshot,
                cdc_bootstrap_pubtruncate,
                source_deadline: None,
                report_wait: false,
            });
        }
        let pool = connect_pool(&clean, 8).await?;
        if let Ok(mut g) = Self::shared_pools().lock() {
            g.insert(key, pool.clone());
        }
        Self::touch_shared_pool_used(scope, &clean);
        Ok(Self {
            pool,
            url: std::sync::Arc::from(clean.as_str()),
            snapshot,
            cdc_bootstrap_pubtruncate,
            source_deadline: None,
            report_wait: false,
        })
    }

    fn tight_pg_urls() -> &'static std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>> {
        static TIGHT: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<String, std::time::Instant>>,
        > = std::sync::OnceLock::new();
        TIGHT.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    /// Record that `url` recently reported tight connection headroom (`< 16`)
    /// so SQL Studio drops read/snapshot/planning connections instead of caching them.
    pub(crate) fn mark_tight_pg_url(url: &str) {
        let (clean, _, _) = split_pg_internal_params(url);
        if let Ok(mut g) = Self::tight_pg_urls().lock() {
            g.insert(clean, std::time::Instant::now());
        }
    }

    /// Clear the tight-headroom marker once `headroom(url) >= 16`.
    pub(crate) fn clear_tight_pg_url(url: &str) {
        let (clean, _, _) = split_pg_internal_params(url);
        if let Ok(mut g) = Self::tight_pg_urls().lock() {
            g.remove(&clean);
        }
    }

    /// Whether `url` was marked tight (`headroom < 16`) within the last 60 s.
    pub(crate) fn is_tight_pg_url(url: &str) -> bool {
        let (clean, _, _) = split_pg_internal_params(url);
        Self::tight_pg_urls()
            .lock()
            .ok()
            .and_then(|g| g.get(&clean).copied())
            .is_some_and(|ts| ts.elapsed().as_secs() < 60)
    }

    /// Whether any of the three SQL Studio idle pools currently hold an idle
    /// connection for `url`.
    pub(crate) fn has_idle_for_url(url: &str) -> bool {
        let (clean, _, _) = split_pg_internal_params(url);
        let has_shared_idle = Self::shared_pools()
            .lock()
            .ok()
            .is_some_and(|g| {
                g.iter()
                    .any(|((_, u), p)| u == &clean && !p.is_closed() && p.num_idle() > 0)
            });
        has_shared_idle
            || crate::wire::walsender::Walsender::has_read_pooled(&clean)
            || has_warm_snapshot(&clean)
    }

    /// Evict ONLY idle connections for `url` across `shared_pools` (via
    /// `try_acquire()` + close/detach, leaving the `PgPool` open so concurrent
    /// Studio queries never hit `PoolClosed`), `read_idle_pool`, and
    /// `warm_snap_pool`. Returns the number of idle connections closed/dropped.
    pub(crate) fn evict_idle_for_url<'a>(
        url: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = usize> + Send + 'a>> {
        Box::pin(async move {
            let (clean, _, _) = split_pg_internal_params(url);
            let cur_scope = crate::pool_scope::current_runtime_pool_scope();
            let mut evicted = 0usize;
            let pools: Vec<(u64, PgPool)> = Self::shared_pools()
                .lock()
                .ok()
                .map(|g| {
                    g.iter()
                        .filter(|((_, u), p)| u == &clean && !p.is_closed())
                        .map(|((s, _), p)| (*s, p.clone()))
                        .collect()
                })
                .unwrap_or_default();
            for (scope, pool) in pools {
                while let Some(conn) = pool.try_acquire() {
                    if scope == cur_scope {
                        let _ = conn.close().await;
                    } else {
                        // Avoid polling a socket owned by a different runtime.
                        drop(conn.detach());
                    }
                    evicted += 1;
                }
            }
            evicted += crate::wire::walsender::Walsender::evict_read_pooled(&clean);
            evicted += evict_warm_snapshot(&clean);
            evicted
        })
    }

    /// Evict idle connections for `url` safely without closing shared pools.
    pub(crate) async fn evict_shared(url: &str) {
        let _ = Self::evict_idle_for_url(url).await;
    }
}

fn strip_pg_param(url: &str, key: &str) -> (String, Option<String>) {
    let needle = format!("{key}=");
    match url.split_once(&needle) {
        Some((head, tail)) => {
            let (val, rest) = tail.split_once('&').map_or((tail, ""), |(a, b)| (a, b));
            let mut clean = head.trim_end_matches(['?', '&']).to_string();
            if !rest.is_empty() {
                clean.push(if clean.contains('?') { '&' } else { '?' });
                clean.push_str(rest);
            }
            (clean, Some(val.to_string()))
        }
        None => (url.to_string(), None),
    }
}

fn split_pg_internal_params(url: &str) -> (String, Option<std::sync::Arc<str>>, Option<bool>) {
    let (u1, snap) = strip_pg_param(url, "__apitap_snapshot");
    let (u2, cdc_trunc) = strip_pg_param(&u1, "__apitap_cdc_truncate");
    let pub_trunc = cdc_trunc.map(|v| v == "1" || v.eq_ignore_ascii_case("true"));
    (u2, snap.map(std::sync::Arc::<str>::from), pub_trunc)
}

impl Source for PgSource {
    async fn catalog(
        &self,
        schema: Option<&str>,
        tables: Option<&[String]>,
    ) -> Result<Vec<(String, i64)>> {
        if let Some(ts) = tables {
            // Resolve through quote_ident_path + ::regclass — the SAME spelling
            // probe and COPY will use, so a mixed-case "public.MyTable" resolves
            // here exactly as it will read (raw regclass input would case-fold it
            // to a different relation). A missing table fails the whole query with
            // its name in the error — loud, and before any table has moved.
            // reltuples: -1 = never analyzed (unknown). Names echo back by
            // ordinality so the caller keeps its own spelling.
            let quoted: Vec<String> = ts.iter().map(|t| quote_ident_path(t)).collect();
            let rows = sqlx::query(
                "SELECT g.ord AS ord, \
                        (SELECT CASE WHEN c.reltuples < 0 THEN -1 \
                                     ELSE c.reltuples::bigint END \
                         FROM pg_class c WHERE c.oid = g.t::regclass) AS est \
                 FROM unnest($1::text[]) WITH ORDINALITY AS g(t, ord) \
                 ORDER BY g.ord",
            )
            .bind(&quoted)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::InvalidInput(format!("resolving tables: {e}")))?;
            return Ok(rows
                .iter()
                .map(|r| {
                    let ord = r.get::<i64, _>("ord") as usize;
                    (
                        ts[ord - 1].clone(),
                        r.get::<Option<i64>, _>("est").unwrap_or(-1),
                    )
                })
                .collect());
        }
        let schema = schema.ok_or_else(|| {
            Error::InvalidInput(
                "postgres sources need schema='…' (there is no default schema for a \
                 whole-schema transfer)"
                    .into(),
            )
        })?;
        // Base tables, partitioned parents and matviews. CHILDREN — declarative
        // partitions AND old-style INHERITS tables — are skipped when their direct
        // parent lives in this same schema: the parent's scan reads them, so
        // listing both would move every row twice. A child whose parent lives in
        // ANOTHER schema stays listed (its parent isn't in this run — dropping it
        // would silently omit its rows). apitap's own artifacts never travel.
        // The artifact exclusion is GENERATED from `naming::Artifact::ALL`, not
        // written here: the hand-written version listed three of the eight
        // artifacts, so a schema= transfer picked up apitap's own scratch
        // objects as if a user had made them.
        let rows = sqlx::query(&format!(
            "SELECT n.nspname || '.' || c.relname AS name, \
                    CASE WHEN c.reltuples < 0 THEN -1 ELSE c.reltuples::bigint END AS est \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 \
               AND c.relkind IN ('r', 'p', 'm') \
               AND NOT EXISTS (SELECT 1 FROM pg_inherits i \
                               JOIN pg_class p ON p.oid = i.inhparent \
                               JOIN pg_namespace pn ON pn.oid = p.relnamespace \
                               WHERE i.inhrelid = c.oid AND pn.nspname = $1){} \
             ORDER BY c.reltuples DESC",
            crate::naming::sql_exclusion("c.relname", crate::naming::Dialect::Postgres),
        ))
        .bind(schema)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::InvalidInput(format!("listing schema {schema}: {e}")))?;
        Ok(rows
            .iter()
            .map(|r| (r.get::<String, _>("name"), r.get::<i64, _>("est")))
            .collect())
    }

    fn cursor_quoted(&self, udt: &str) -> Result<bool> {
        crate::dialect::postgres::cursor_quoted(udt)
    }

    async fn probe_append_max_cursor(
        &self,
        table: &str,
        cursor_col: &ColumnPlan,
        lower_literal: Option<&str>,
    ) -> Result<crate::plan::AppendMaxProbe> {
        let quoted = self.cursor_quoted(&cursor_col.udt)?;
        let src_t = quote_ident_path(table);
        let qcol = quote_ident(&cursor_col.name);
        let where_clause = match lower_literal {
            Some(lo) => format!(" WHERE {qcol} > {lo}"),
            None => String::new(),
        };
        let (max_val,): (Option<String>,) = sqlx::query_as(&format!(
            "SELECT max({qcol})::text FROM {src_t}{where_clause}"
        ))
        .fetch_one_settled(&self.pool)
        .await
        .map_err(|e| Error::InvalidInput(format!("probing max({}): {e}", cursor_col.name)))?;
        match max_val {
            None => Ok(crate::plan::AppendMaxProbe::Empty),
            Some(raw) => Ok(crate::plan::format_append_upper_literal(
                "postgres",
                &cursor_col.udt,
                quoted,
                &raw,
                |s| self.cursor_literal(s),
            )),
        }
    }

    async fn probe(&self, table: &str) -> Result<TablePlan> {
        // One catalog probe keyed on `$1::regclass`, so name resolution (search_path,
        // quoting) matches the COPY statements exactly — information_schema would
        // hard-default unqualified names to `public` and never lists materialized
        // views at all, even though COPY (SELECT …) reads them fine. `format_type`
        // gives the exact native spelling (`character varying(20)`, `numeric(18,4)`)
        // so a Postgres sink can mirror the schema byte-faithfully; NUMERIC
        // precision/scale unpack from atttypmod.
        let t = quote_ident_path(table);
        // Both catalog queries on ONE connection (W1 round P, p8): on a pool
        // of 2+, the second query's acquire ran before sqlx's spawned task had
        // put the first connection back, so the pool dialled a second one; on
        // a role with one connection free the server refused it and sqlx
        // retried until its 30 s acquire wait ended ("probing primary key of
        // …: pool timed out", e2e_sql_pool_low).
        let mut conn = planning_conn(&self.pool)
            .await
            .map_err(|e| Error::InvalidInput(format!("probing {table}: {e}")))?;
        static PG_PROBE_CACHE: std::sync::OnceLock<
            std::sync::Mutex<
                std::collections::HashMap<
                    (String, String),
                    ((i64, String, String, String, i16, String, String), TablePlan),
                >,
            >,
        > = std::sync::OnceLock::new();
        let probe_cache = PG_PROBE_CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()));
        // B220: Include `pg_attribute` (names, types, typmods, nullability, dropped flags,
        // `a.xmin`, and `pg_type.xmin`) plus primary-key `pg_index` metadata in the cache key.
        // `RENAME COLUMN`, `DROP COLUMN`, `ALTER COLUMN TYPE`, `SET/DROP NOT NULL`, and PK
        // changes modify `pg_attribute`/`pg_index` without changing `pg_class.xmin`/`relnatts`.
        // B236: Also capture `(n.nspname, c.relname)` so `run_workers` can guard `relfilenode`
        // inside the copy snapshot via pure SQL MVCC queries without `::regclass`.
        let sig: Option<(i64, String, String, String, i16, String, String)> = sqlx::query_as(
            "SELECT c.oid::int8, \
                    n.nspname, \
                    c.relname, \
                    c.xmin::text, \
                    c.relnatts, \
                    COALESCE( \
                      (SELECT string_agg( \
                                a.attnum::text || ':' || length(a.attname)::text || '=' || a.attname || ':' || \
                                a.atttypid::text || ':' || a.atttypmod::text || ':' || \
                                a.attnotnull::text || ':' || a.attisdropped::text || ':' || \
                                a.xmin::text || ':' || COALESCE(t.xmin::text, ''), \
                                ',' ORDER BY a.attnum) \
                       FROM pg_attribute a \
                       LEFT JOIN pg_type t ON t.oid = a.atttypid \
                       WHERE a.attrelid = c.oid AND a.attnum > 0), \
                      '' \
                    ), \
                    COALESCE( \
                      (SELECT string_agg( \
                                i.indexrelid::text || ':' || i.indkey::text, \
                                ',' ORDER BY i.indexrelid) \
                       FROM pg_index i \
                       WHERE i.indrelid = c.oid AND i.indisprimary), \
                      '' \
                    ) \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.oid = $1::regclass",
        )
        .bind(&t)
        .fetch_optional(conn.c())
        .await
        .ok()
        .flatten();
        if let Some(ref s) = sig {
            if let Some(cached) = probe_cache.lock().ok().and_then(|g| {
                g.get(&(self.url.to_string(), t.clone()))
                    .filter(|(cs, _)| cs == s)
                    .map(|(_, tp)| tp.clone())
            }) {
                conn.done().await;
                return Ok(cached);
            }
        }
        let rows = sqlx::query(
            "SELECT a.attname AS name, t.typname AS udt, \
                    format_type(a.atttypid, a.atttypmod) AS native, \
                    (NOT a.attnotnull) AS nullable, \
                    CASE WHEN t.typname = 'numeric' AND a.atttypmod >= 4 \
                         THEN (((a.atttypmod - 4) >> 16) & 65535) END AS p, \
                    CASE WHEN t.typname = 'numeric' AND a.atttypmod >= 4 \
                         THEN ((((a.atttypmod - 4) & 2047) # 1024) - 1024) END AS s, \
                    b.udt AS b_udt, b.typtype AS b_typtype, b.cat AS b_cat, \
                    CASE WHEN EXISTS (SELECT 1 FROM pg_cast pc WHERE pc.castsource = b.toid \
                                      AND pc.casttarget = 'text'::regtype AND pc.castmethod = 'f') \
                         THEN (SELECT bt2.typoutput::text FROM pg_type bt2 WHERE bt2.oid = b.toid) END AS b_out, \
                    CASE WHEN b.udt = 'numeric' AND b.tm >= 4 THEN (((b.tm - 4) >> 16) & 65535) END AS b_p, \
                    CASE WHEN b.udt = 'numeric' AND b.tm >= 4 THEN ((((b.tm - 4) & 2047) # 1024) - 1024) END AS b_s \
             FROM pg_attribute a \
             JOIN pg_type t ON t.oid = a.atttypid \
             LEFT JOIN LATERAL ( \
               WITH RECURSIVE d(toid, typtype, typbasetype, typname, typcategory, tm, lvl) AS ( \
                 SELECT t.oid, t.typtype, t.typbasetype, t.typname, t.typcategory, \
                        CASE WHEN a.atttypmod >= 0 THEN a.atttypmod ELSE t.typtypmod END, 0 \
                 UNION ALL \
                 SELECT bt.oid, bt.typtype, bt.typbasetype, bt.typname, bt.typcategory, \
                        CASE WHEN d.tm >= 0 THEN d.tm ELSE bt.typtypmod END, d.lvl + 1 \
                 FROM pg_type bt JOIN d ON bt.oid = d.typbasetype WHERE d.typtype = 'd' AND d.lvl < 32) \
               SELECT toid, typname AS udt, typtype::text AS typtype, typcategory::text AS cat, tm \
               FROM d ORDER BY lvl DESC LIMIT 1) b ON true \
             WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
        )
        .bind(&t)
        .fetch_all(conn.c())
        .await
        .map_err(|e| Error::InvalidInput(format!("probing {table}: {e}")))?;
        if rows.is_empty() {
            return Err(Error::InvalidInput(format!(
                "source table {table} not found"
            )));
        }

        // Single-column integer PK → the auto cursor.
        let pk = sqlx::query(
            "SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS ty \
             FROM pg_index i \
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
             WHERE i.indrelid = $1::regclass AND i.indisprimary \
               AND array_position(i.indkey, a.attnum) < i.indnkeyatts \
             ORDER BY array_position(i.indkey, a.attnum)",
        )
        .bind(&t)
        .fetch_all(conn.c())
        .await
        .map_err(|e| Error::InvalidInput(format!("probing primary key of {table}: {e}")))?;
        conn.done().await;
        let pk_cols: Vec<String> = pk.iter().map(|r| r.get::<String, _>("name")).collect();
        let int_pk_name: Option<String> = if pk.len() == 1 {
            let name: String = pk[0].get("name");
            let ty: String = pk[0].get("ty");
            matches!(ty.as_str(), "smallint" | "integer" | "bigint").then_some(name)
        } else {
            None
        };

        let cols = rows
            .iter()
            .map(|r| {
                let name: String = r.get("name");
                ColumnPlan {
                    int_pk: Some(&name) == int_pk_name.as_ref(),
                    native_ddl: Some(r.get::<String, _>("native")),
                    udt: r.get("udt"),
                    precision: r.get("p"),
                    scale: r.get("s"),
                    nullable: r.get("nullable"),
                    name,
                    // Past every domain (p20): what a read decodes and
                    // apitap.sql() classifies.
                    base: r.get::<Option<String>, _>("b_udt").map(|udt| {
                        Box::new(crate::plan::BaseType {
                            udt,
                            typtype: r.get::<Option<String>, _>("b_typtype").unwrap_or_default(),
                            category: r.get::<Option<String>, _>("b_cat").unwrap_or_default(),
                            precision: r.get("b_p"),
                            scale: r.get("b_s"),
                            text_out: r.get("b_out"),
                        })
                    }),
                }
            })
            .collect();
        let pg_rel = sig.as_ref().map(|s| (s.1.clone(), s.2.clone()));
        let plan = TablePlan {
            engine: "postgres",
            cols,
            cursor: None,
            pk_cols,
            cursor_col: None,
            pg_rel,
        };
        if let Some(s) = sig {
            if let Ok(mut g) = probe_cache.lock() {
                if g.len() > 256 {
                    g.clear();
                }
                g.insert((self.url.to_string(), t), (s, plan.clone()));
            }
        }
        Ok(plan)
    }

    fn can_produce(&self, plan: &TablePlan, format: WireFormat) -> bool {
        match format {
            // Raw passthrough and text relay carry ANY column type.
            WireFormat::PgCopyBinary | WireFormat::TabSeparated => true,
            // Rendered from the binary stream; needs every column covered
            // (arrays, interval, NUMERIC past MySQL's DECIMAL(65) can't ride).
            WireFormat::MyTsv => plan
                .cols
                .iter()
                .all(|c| my_tsv_type(&c.udt, c.precision, c.scale).is_some()),
            // Binary transcoding needs every column covered (e.g. NUMERIC p>38 would
            // be Decimal256, which the transcoder doesn't emit → text fallback).
            WireFormat::RowBinary => plan
                .cols
                .iter()
                .all(|c| rb_type(&c.udt, c.precision, c.scale).is_some()),
        }
    }

    fn uncovered_cols(
        &self,
        plan: &TablePlan,
        format: WireFormat,
    ) -> Vec<crate::plan::RejectedCol> {
        let reject = |covered: bool, c: &ColumnPlan, limit: String| {
            (!covered).then(|| {
                crate::plan::RejectedCol::cast(c.name.clone(), c.source_type_display(), limit)
            })
        };
        plan.cols
            .iter()
            .filter_map(|c| match format {
                WireFormat::MyTsv => {
                    let limit = if c.udt == "numeric" {
                        "MySQL DECIMAL precision is up to 65 digits with scale 0..=30 and scale <= precision".to_string()
                    } else {
                        format!("{} is not supported by the MySQL text lane", c.udt)
                    };
                    reject(my_tsv_type(&c.udt, c.precision, c.scale).is_some(), c, limit)
                }
                WireFormat::RowBinary => {
                    let limit = if c.udt == "numeric" {
                        "RowBinary Decimal128 precision is up to 38 digits".to_string()
                    } else {
                        format!("{} is not supported by the RowBinary lane", c.udt)
                    };
                    reject(rb_type(&c.udt, c.precision, c.scale).is_some(), c, limit)
                }
                _ => None,
            })
            .collect()
    }

    fn plan_lane(&self, plan: &TablePlan, format: WireFormat) -> Lane {
        let cols = plan
            .cols
            .iter()
            .map(|c| {
                let pq = quote_ident(&c.name);
                match format {
                    // Passthrough: delivery is nominal (a same-engine sink mirrors
                    // `native_ddl` instead), select is the raw column.
                    WireFormat::PgCopyBinary => LaneCol {
                        delivered: delivered_of_udt(c),
                        select: pq,
                    },
                    WireFormat::RowBinary => LaneCol {
                        delivered: delivered_of_udt(c),
                        select: pq,
                    },
                    // Rendered from the binary stream — raw columns, no casts; the
                    // delivery drives the MySQL sink's DDL (my_type_of).
                    WireFormat::MyTsv => LaneCol {
                        delivered: delivered_of_udt(c),
                        select: pq,
                    },
                    // Text casts anything whose CSV/TSV form the destination wouldn't
                    // parse natively; the rule is "let each database do what it's good
                    // at" — Postgres casts, this process never touches a row.
                    WireFormat::TabSeparated => match c.udt.as_str() {
                        // Postgres text booleans are t/f — cast to 0/1.
                        "bool" => LaneCol {
                            delivered: Delivered::Int {
                                bytes: 1,
                                unsigned: true,
                            },
                            select: format!("{pq}::int"),
                        },
                        "json" | "jsonb" => LaneCol {
                            delivered: Delivered::Json,
                            select: format!("{pq}::text"),
                        },
                        "int2" | "int4" | "int8" | "float4" | "float8" | "numeric" | "date"
                        | "timestamp" | "timestamptz" | "uuid" | "varchar" | "bpchar" | "text"
                        | "name" => LaneCol {
                            delivered: delivered_of_udt(c),
                            select: pq,
                        },
                        // Anything else rides as text — lossless, if not the tightest type.
                        _ => LaneCol {
                            delivered: Delivered::Text,
                            select: pg_text_expr(&pq, c),
                        },
                    },
                }
            })
            .collect();
        Lane {
            format,
            cols,
            raw_frames: false,
            push_where: None,
        }
    }

    async fn span_stmts(
        &self,
        table: &str,
        plan: &TablePlan,
        lane: &Lane,
        want: usize,
        delta: Option<&Delta>,
    ) -> Result<Vec<String>> {
        let src_t = quote_ident_path(table);
        let select_list = lane
            .cols
            .iter()
            .map(|c| c.select.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let copy_opts = match lane.format {
            WireFormat::TabSeparated => "FORMAT text",
            WireFormat::PgCopyBinary | WireFormat::RowBinary | WireFormat::MyTsv => "FORMAT binary",
        };
        // Incremental predicate — appended to EVERY statement in this fn, including
        // the min/max probe and the ctid fallback. The pushed-down query
        // predicate (lazy filter) joins it on the SPAN statements only: in
        // the min/max probe it would kill the index min/max shortcut and
        // cost a full scan before the first row flows (measured: +10s on a
        // 10M MySQL leg). The unfiltered range is a superset — the spans
        // themselves still filter, so correctness is untouched.
        let dprobe = delta
            .map(|d| d.sql_and_predicate(&quote_ident(&d.col), |lit| lit.to_string()))
            .unwrap_or_default();
        let mut dpred = dprobe.clone();
        if let Some(w) = &lane.push_where {
            dpred.push_str(&format!(" AND ({w})"));
        }

        // Span strategy, in measured order of preference: integer-cursor ranges (index
        // scan on a correlated PK beat TID ranges by ~4% at 16 pipes), then CTID page
        // ranges (TID Range Scan, PG 14+ — no index needed, so PK-LESS tables and
        // timestamp-cursor deltas still get full parallelism), then a single stream.
        // Round I (B): see `int_range_spans`.
        // A no-delta run splits by ctid pages only where they exist: PG 14+ and a
        // relation with pages. On an older server or a partitioned parent
        // (pg_relation_size = 0) the integer ranges stay — 0.68.0's split — instead of
        // serialising to one stream.
        let ctid_pages: Option<i64> = if delta.is_none() {
            let (ver, npages): (i32, i64) = sqlx::query_as(
                "SELECT current_setting('server_version_num')::int4, \
                        (pg_relation_size($1::regclass) / current_setting('block_size')::int8)::int8",
            )
            .bind(&src_t)
            .fetch_one_settled(&self.pool)
            .await
            .map_err(|e| Error::InvalidInput(format!("sizing {table}: {e}")))?;
            (ver >= 140_000 && npages > 0).then_some(npages)
        } else {
            None
        };
        let int_cursor = plan
            .cursor
            .as_deref()
            .filter(|_| int_range_spans(delta.is_some() || ctid_pages.is_none()))
            .and_then(|c| {
                plan.cursor_plan()
                    .filter(|pc| matches!(pc.udt.as_str(), "int2" | "int4" | "int8"))
                    .map(|_| c.to_string())
            });
        let mut stmts: Vec<String> = Vec::new();
        if want > 1 {
            if let Some(col) = &int_cursor {
                let qcol = quote_ident(col);
                let (lo, hi): (Option<i64>, Option<i64>) = sqlx::query_as(&format!(
                    "SELECT min({qcol})::int8, max({qcol})::int8 FROM {src_t} \
                     WHERE true{dprobe}"
                ))
                .fetch_one_settled(&self.pool)
                .await
                .map_err(|e| {
                    Error::InvalidInput(format!(
                        "min/max of cursor {col} (must be a numeric column): {e}"
                    ))
                })?;
                if let (Some(lo), Some(hi)) = (lo, hi) {
                    // The probe runs before the workers' snapshot: the edge
                    // spans stay open, so a row committed in between with a
                    // cursor past min/max is still read, and NULL cursors
                    // (no span matched them) ride the last one (P2).
                    let ranges = spans(lo, hi, want);
                    let last = ranges.len() - 1;
                    let nullable = plan.source_cursor_nullable();
                    for (k, (rlo, rhi)) in ranges.into_iter().enumerate() {
                        let range = span_range(&qcol, k == 0, k == last, rlo, rhi, nullable);
                        stmts.push(format!(
                            "COPY (SELECT {select_list} FROM {src_t} \
                             WHERE {range}{dpred}) \
                             TO STDOUT ({copy_opts})"
                        ));
                    }
                } else if delta.is_some_and(Delta::has_lower) || lane.push_where.is_some() {
                    // Empty delta or a pushed predicate matching nothing: the
                    // min/max probe already proved zero surviving rows, so one
                    // statement that reads nothing keeps the pipeline uniform
                    // (instead of a full scan that returns nothing).
                    stmts.push(format!(
                        "COPY (SELECT {select_list} FROM {src_t} WHERE false) \
                         TO STDOUT ({copy_opts})"
                    ));
                }
            }
            // S1 (round I, adopted: at 2 pipes merge 24.3 -> 9.4 s, append
            // 9.1 -> 8.2 s at the same CPU, exact on every cell): a delta on a
            // non-integer cursor that leads a valid btree index is split by
            // cursor VALUE, so each span is an index range over the delta;
            // ctid page spans filter the whole heap every run and pile the
            // delta into the few spans that hold its pages (Phase A A8:
            // merge 1M = 56 s of pg time, slowest span 16.5 s).
            if stmts.is_empty() && delta.is_some() {
                if let Some(pc) = plan.cursor_plan().filter(|pc| {
                    // Timestamp/date only (ruling 1): a numeric cursor is
                    // refused for append/merge upstream.
                    matches!(pc.udt.as_str(), "timestamp" | "timestamptz" | "date")
                }) {
                    let col = pc.name.clone();
                    let qcol = quote_ident(&col);
                    let (leads,): (bool,) = sqlx::query_as(
                        "SELECT EXISTS (SELECT 1 FROM pg_index i \
                           JOIN pg_class c ON c.oid = i.indexrelid \
                           JOIN pg_am am ON am.oid = c.relam \
                           JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] \
                          WHERE i.indrelid = $1::regclass AND a.attname = $2 \
                            AND am.amname = 'btree' AND i.indisvalid AND i.indpred IS NULL)",
                    )
                    .bind(&src_t)
                    .bind(&col)
                    .fetch_one_settled(&self.pool)
                    .await
                    .map_err(|e| Error::InvalidInput(format!("index probe on {col}: {e}")))?;
                    if leads {
                        // Interior cut points, computed by the server in the
                        // cursor's own type (interval/numeric arithmetic):
                        // monotone, so the half-open spans below cover every
                        // non-NULL value exactly once whatever the rounding.
                        let n = want as i64;
                        let (cuts,): (Option<Vec<String>>,) = sqlx::query_as(&format!(
                            "SELECT array_agg(b::text ORDER BY k) FROM \
                               (SELECT min({qcol}) lo, max({qcol}) hi FROM {src_t} WHERE true{dprobe}) m, \
                               generate_series(1, {n} - 1) k, \
                               LATERAL (SELECT lo + (hi - lo) * k / {n} AS b) x \
                             WHERE lo IS NOT NULL"
                        ))
                        .fetch_one_settled(&self.pool)
                        .await
                        .map_err(|e| Error::InvalidInput(format!("cut points of {col}: {e}")))?;
                        let ty = pc.udt.as_str();
                        let nullable = plan.source_cursor_nullable();
                        match cuts {
                            Some(cuts) if !cuts.is_empty() => {
                                for vs in value_spans(&cuts, nullable) {
                                    let range = value_span_sql(&qcol, ty, &vs);
                                    stmts.push(format!(
                                        "COPY (SELECT {select_list} FROM {src_t} \
                                         WHERE {range}{dpred}) \
                                         TO STDOUT ({copy_opts})"
                                    ));
                                }
                            }
                            // No delta row (min is NULL): one statement that
                            // reads nothing when a lower bound or pushed filter
                            // is active; first-copy open-lower `OR col IS NULL`
                            // falls through so NULL-cursor rows still land.
                            _ if delta.is_some_and(Delta::has_lower)
                                || lane.push_where.is_some() =>
                            {
                                stmts.push(format!(
                                    "COPY (SELECT {select_list} FROM {src_t} WHERE false) \
                                     TO STDOUT ({copy_opts})"
                                ));
                            }
                            _ => {}
                        }
                    }
                }
            }
            if stmts.is_empty() {
                let npages = match ctid_pages {
                    Some(n) => Some(n),
                    None => {
                        let (ver, npages): (i32, i64) = sqlx::query_as(
                            "SELECT current_setting('server_version_num')::int4, \
                                    (pg_relation_size($1::regclass) / current_setting('block_size')::int8)::int8",
                        )
                        .bind(&src_t)
                        .fetch_one_settled(&self.pool)
                        .await
                        .map_err(|e| Error::InvalidInput(format!("sizing {table}: {e}")))?;
                        (ver >= 140_000 && npages > 0).then_some(npages)
                    }
                };
                if let Some(npages) = npages {
                    // The last span is open: pages added between this sizing
                    // and the workers' snapshot hold visible rows (P2).
                    let ranges = spans(0, npages - 1, want);
                    let last = ranges.len() - 1;
                    for (k, (plo, phi)) in ranges.into_iter().enumerate() {
                        let upper = if k == last {
                            String::new()
                        } else {
                            format!(" AND ctid < '({},0)'::tid", phi + 1)
                        };
                        stmts.push(format!(
                            "COPY (SELECT {select_list} FROM {src_t} \
                             WHERE ctid >= '({plo},0)'::tid{upper}{dpred}) \
                             TO STDOUT ({copy_opts})"
                        ));
                    }
                }
            }
        }
        if stmts.is_empty() {
            stmts.push(format!(
                "COPY (SELECT {select_list} FROM {src_t} WHERE true{dpred}) \
                 TO STDOUT ({copy_opts})"
            ));
        }
        Ok(stmts)
    }

    async fn run_workers<L: Loader>(
        &self,
        plan: &TablePlan,
        lane: &Lane,
        stmts: Vec<String>,
        pipes: Pipes<L>,
        chunk: usize,
    ) -> Result<u64> {
        // One plan for the whole crew, not one per pipe: `mode` is derived
        // from the lane, which every worker shares.
        let mode = match lane.format {
            WireFormat::PgCopyBinary => {
                if lane.raw_frames {
                    PgReadMode::FrameRaw
                } else {
                    PgReadMode::FrameStrip
                }
            }
            WireFormat::RowBinary => PgReadMode::Transcode(
                plan.cols
                    .iter()
                    .map(|c| {
                        // can_produce(RowBinary) already proved coverage.
                        (rb_type(&c.udt, c.precision, c.scale).unwrap(), c.nullable)
                    })
                    .collect(),
            ),
            WireFormat::TabSeparated => PgReadMode::Text,
            WireFormat::MyTsv => PgReadMode::MyTsv(
                plan.cols
                    .iter()
                    .map(|c| {
                        // can_produce(MyTsv) already proved coverage.
                        (
                            my_tsv_type(&c.udt, c.precision, c.scale).unwrap(),
                            c.name.clone(),
                        )
                    })
                    .collect(),
            ),
        };
        // Several spans must read ONE table state. Each span is its own
        // statement, so without a shared snapshot a non-HOT UPDATE committing
        // mid-read moved its tuple from a span not yet read into one already
        // read (lost) or the other way (twice), and a replace published that
        // (MASTER M-18). The CDC bootstrap already pins its spans to the
        // slot's snapshot; every other multi-span read exports one here, from
        // a connection of its own held open until the last span is done.
        let (snapshot, mut holder) = match &self.snapshot {
            Some(s) => (Some(s.clone()), None),
            None if stmts.len() > 1 => {
                let (snap, conn) = crate::shutdown::race_exit(export_snapshot_for(&self.pool, Some(&self.url), self.report_wait))
                    .await
                    .map_err(|()| crate::pipeline::bootstrap_exit_error())??;
                (Some(snap), Some(conn))
            }
            None => (None, None),
        };
        // B236: Snapshot the physical `(oid, relfilenode, structure)` of this table
        // (and every leaf partition) inside the SAME snapshot transaction used for COPY
        // (or before the first statement when no shared snapshot is exported). Pure SQL
        // queries on `pg_namespace`/`pg_class`/`pg_inherits`/`pg_attribute` respect the
        // transaction's MVCC snapshot and take no table locks on the source relation.
        // Verification runs inside EACH worker's COPY transaction BEFORE COMMIT while
        // COPY's AccessShareLock is still held (preventing false refusals from queued
        // REFRESH / TRUNCATE / DROP PARTITION).
        let rel_guard: Option<std::sync::Arc<PgCopyRelGuard>> =
            if let Some((ref nsp, ref rel)) = plan.pg_rel {
                let res = match crate::shutdown::race_exit(async {
                    if let Some(ref mut conn) = holder { fetch_pg_relfilenodes(&mut *conn, nsp, rel).await }
                    else if let Some(ref snap) = snapshot { fetch_pg_relfilenodes_in_snapshot(&self.pool, snap, nsp, rel).await }
                    else { fetch_pg_relfilenodes(&self.pool, nsp, rel).await }
                }).await { Ok(r) => r, Err(()) => { drop(holder); return Err(crate::pipeline::bootstrap_exit_error()); } };
                match res {
                    Ok(before) => {
                        let table_label = format!("{nsp}.{rel}");
                        if before.root.is_none() {
                            if let Some(conn) = holder { close_holder(conn).await; }
                            return Err(Error::Transfer(format!(
                                "postgres source table {table_label}: table did not exist when \
                                 the copy snapshot started. {B236_RETRY_TAIL}"
                            )));
                        }
                        Some(std::sync::Arc::new(PgCopyRelGuard {
                            pool: self.pool.clone(),
                            schema: nsp.clone(),
                            table: rel.clone(),
                            table_label,
                            before,
                            cdc_bootstrap_pubtruncate: self.cdc_bootstrap_pubtruncate,
                        }))
                    }
                    Err(e) => {
                        if let Some(conn) = holder { close_holder(conn).await; }
                        return Err(e);
                    }
                }
            } else {
                None
            };
        // The read's sockets planned once, before any opens (their room in
        // the receive buffers' share: W1 review R8).
        // Framed transfer sinks (Iceberg/S3) open up to 8 fan-in reader sockets
        // at 256 MiB just like the read lane, so size their SO_RCVBUF by the same law.
        let framed_transfer = matches!(mode, PgReadMode::FrameStrip) && pipes.any_framed_capable();
        let sockets = if matches!(mode, PgReadMode::FrameRaw) || framed_transfer {
            crate::rcvbuf::Sockets::plan(pipes.len())
        } else {
            crate::rcvbuf::Sockets::unplanned(pipes.len())
        };
        let source_deadline = self.source_deadline;
        let report_wait = self.report_wait;
        let rows = pipes
            .run(stmts, move |_| PgBody {
                pool: self.pool.clone(),
                url: self.url.clone(),
                mode: mode.clone(),
                chunk,
                snapshot: snapshot.clone(),
                sockets: sockets.clone(),
                source_deadline,
                rel_guard: rel_guard.clone(),
                report_wait,
            })
            .await;
        if let Some(conn) = holder { close_holder(conn).await; }
        rows
    }
}

const B236_RETRY_TAIL: &str =
    "The destination table was not changed. The next run copies it again.";

/// Physical Postgres relation identity + structural signature for B236 rewrite detection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgRelFilenode {
    pub(crate) oid: i64,
    pub(crate) relfilenode: i64,
    pub(crate) qualified: String,
    pub(crate) relpersistence: String,
    pub(crate) relam: i64,
    pub(crate) partbound: Option<String>,
    /// Canonical signature over ALL `pg_attribute` rows (`attnum > 0`, INCLUDING
    /// `attisdropped` and `a.xmin`) so `ALTER COLUMN TYPE ... USING` and
    /// `ADD COLUMN ... DEFAULT random(); DROP COLUMN` are always detected.
    pub(crate) attr_sig: String,
}

/// Snapshot of a Postgres table's root identity `(oid, relkind)` plus all physical leaf
/// relations (`relkind IN ('r', 'm')`) reachable from it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgRelSnapshot {
    pub(crate) root: Option<(i64, String)>,
    pub(crate) leaves: Vec<PgRelFilenode>,
    /// Postgres `server_version_num` (e.g. 110022 for PG 11, 160004 for PG 16),
    /// read in the same catalog query so PG < 12 avoids `pg_partition_ancestors` (B255).
    pub(crate) server_version_num: i32,
}

/// Pre-COMMIT rewrite guard carried by each COPY worker in `PgSource::run_workers`.
#[derive(Clone)]
struct PgCopyRelGuard {
    pool: PgPool,
    schema: String,
    table: String,
    table_label: String,
    before: PgRelSnapshot,
    cdc_bootstrap_pubtruncate: Option<bool>,
}

/// Read root `(oid, relkind)` and physical leaf `(oid, relfilenode, relpersistence, relam,
/// partbound, attr_sig)` entries (`relkind IN ('r', 'm')`) using pure SQL MVCC catalog scans.
async fn fetch_pg_relfilenodes<'e, E>(
    exec: E,
    schema: &str,
    table: &str,
) -> Result<PgRelSnapshot>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let rows: Vec<(i64, i64, String, String, bool, String, i64, Option<String>, String, i32)> = sqlx::query_as(
        "WITH RECURSIVE tree(oid, relfilenode, relkind, nspname, relname, is_root, relpersistence, relam, bound_path) AS ( \
             SELECT c.oid, c.relfilenode, c.relkind::text, n.nspname, c.relname, true, \
                    c.relpersistence::text, c.relam::int8, ''::text COLLATE \"C\" \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 \
             UNION ALL \
             SELECT child.oid, child.relfilenode, child.relkind::text, cn.nspname, child.relname, false, \
                    child.relpersistence::text, child.relam::int8, \
                    (CASE WHEN t.bound_path = '' THEN coalesce(pg_get_expr(child.relpartbound, 0), '') \
                          ELSE t.bound_path || ' / ' || coalesce(pg_get_expr(child.relpartbound, 0), '') END) COLLATE \"C\" \
             FROM tree t \
             JOIN pg_inherits i ON i.inhparent = t.oid \
             JOIN pg_class child ON child.oid = i.inhrelid \
             JOIN pg_namespace cn ON cn.oid = child.relnamespace \
         ) \
         SELECT t.oid::int8, \
                t.relfilenode::int8, \
                t.relkind, \
                t.nspname || '.' || t.relname, \
                t.is_root, \
                t.relpersistence, \
                t.relam, \
                NULLIF(t.bound_path, ''), \
                CASE WHEN t.relkind IN ('r', 'm') THEN ( \
                    SELECT coalesce(string_agg( \
                        a.attnum::text || ':' || a.attname || ':' || a.atttypid::text || ':' || \
                        a.atttypmod::text || ':' || a.attnotnull::text || ':' || \
                        a.attisdropped::text || ':' || a.xmin::text, \
                        '|' ORDER BY a.attnum \
                    ), '') \
                    FROM pg_attribute a \
                    WHERE a.attrelid = t.oid AND a.attnum > 0 \
                ) ELSE '' END, \
                current_setting('server_version_num')::int4 \
         FROM tree t \
         WHERE t.is_root OR t.relkind IN ('r', 'm') \
         ORDER BY t.is_root DESC, t.oid",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(exec)
    .await
    .map_err(|e| Error::Transfer(format!("reading relfilenode for {schema}.{table}: {e}")))?;
    let mut root: Option<(i64, String)> = None;
    let mut leaves: Vec<PgRelFilenode> = Vec::new();
    let mut server_version_num: i32 = 120_000;
    for (oid, relfilenode, relkind, qualified, is_root, relpersistence, relam, partbound, attr_sig, ver) in rows {
        server_version_num = ver;
        if is_root {
            root = Some((oid, relkind.clone()));
        }
        if relkind == "r" || relkind == "m" {
            leaves.push(PgRelFilenode {
                oid,
                relfilenode,
                qualified,
                relpersistence,
                relam,
                partbound,
                attr_sig,
            });
        }
    }
    Ok(PgRelSnapshot {
        root,
        leaves,
        server_version_num,
    })
}

/// B252: Guard a pooled `sqlx::PgConnection` across a read-only transaction.
/// On normal completion `commit()` returns the clean connection to the pool
/// with 0 extra round-trips; on explicit SQL errors `rollback()` rolls back
/// and returns it if clean; if the future is cancelled/dropped (between
/// `BEGIN` and the first query, mid-query, mid-`COPY OUT`, or mid-`COMMIT`/
/// `ROLLBACK`) or if `COMMIT`/`ROLLBACK` fails, `Drop` marks `close_on_drop()`
/// so sqlx sends `Terminate` and closes the socket immediately instead of
/// returning an idle-in-transaction connection to the pool or blocking on a
/// cancelled server query.
struct PgPooledTx {
    conn: Option<sqlx::pool::PoolConnection<sqlx::Postgres>>,
}

impl PgPooledTx {
    fn new(conn: sqlx::pool::PoolConnection<sqlx::Postgres>) -> Self {
        Self { conn: Some(conn) }
    }

    fn conn_mut(&mut self) -> &mut sqlx::PgConnection {
        self.conn.as_mut().expect("PgPooledTx active")
    }

    async fn commit(mut self) -> std::result::Result<(), sqlx::Error> {
        use sqlx::Executor as _;
        if let Some(c) = self.conn.as_mut() {
            c.execute("COMMIT").await?;
            // Only release back to pool once COMMIT succeeded cleanly.
            let _ = self.conn.take();
        }
        Ok(())
    }

    async fn rollback(mut self) {
        use sqlx::Executor as _;
        if let Some(c) = self.conn.as_mut() {
            if c.execute("ROLLBACK").await.is_ok() {
                // Cleanly rolled back: return connection to pool for reuse.
                let _ = self.conn.take();
            }
        }
        // Otherwise Drop marks `close_on_drop()`.
    }
}

impl Drop for PgPooledTx {
    fn drop(&mut self) {
        if let Some(mut c) = self.conn.take() {
            c.close_on_drop();
        }
    }
}

/// Read root + leaf snapshot inside an existing exported snapshot (`SET TRANSACTION SNAPSHOT`).
async fn fetch_pg_relfilenodes_in_snapshot(
    pool: &PgPool,
    snapshot: &str,
    schema: &str,
    table: &str,
) -> Result<PgRelSnapshot> {
    use sqlx::Executor as _;
    let c = pool
        .acquire()
        .await
        .map_err(|e| Error::Transfer(format!("acquire connection for relfilenode snapshot of {schema}.{table}: {e}")))?;
    let mut tx = PgPooledTx::new(c);
    tx.conn_mut()
        .execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(|e| Error::Transfer(format!("BEGIN snapshot tx for {schema}.{table}: {e}")))?;
    let res = async {
        tx.conn_mut()
            .execute(format!("SET TRANSACTION SNAPSHOT '{}'", snapshot.replace('\'', "''")).as_str())
            .await
            .map_err(|e| {
                Error::Transfer(format!(
                    "SET TRANSACTION SNAPSHOT for relfilenode check of {schema}.{table}: {e}"
                ))
            })?;
        fetch_pg_relfilenodes(tx.conn_mut(), schema, table).await
    }
    .await;
    if res.is_ok() {
        let _ = tx.commit().await;
    } else {
        tx.rollback().await;
    }
    res
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgLeafFastObservation {
    pub(crate) oid: i64,
    pub(crate) cur_rfn: Option<i64>,
    /// For partitioned roots (`relkind == 'p'`), true iff `copied_root_oid` is in
    /// `pg_partition_ancestors(leaf.oid)` (works for both top-level partitioned
    /// tables and sub-partitioned tables like `orders_2024` under `orders`).
    pub(crate) attached_to_root: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PgFastCheck {
    Clean,
    RootChanged(Option<i64>),
    LeafDiffs(Vec<PgLeafFastObservation>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PgDiffVerdict {
    Allow,
    Refuse(String),
    /// CDC initial copy with `pubtruncate = true` where leaf `relfilenode` changed
    /// but structure (`pg_attribute` incl. `attisdropped`/`xmin`, `relpersistence`,
    /// `relam`) stayed identical: worker must probe each listed leaf in its snapshot
    /// tx (`SELECT 1 ... LIMIT 1`) to distinguish TRUNCATE (empty -> allow) from
    /// VACUUM FULL / CLUSTER (non-empty -> refuse).
    NeedTruncateEmptyProbe(Vec<(i64, String, i64, i64)>),
}

fn pg_sql_str_lit(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

fn pg_sql_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// Build the single lightweight pre-COMMIT SQL query executed on the worker's own
/// COPY connection while `AccessShareLock` is still held.
/// Calls `to_regclass(format('%I.%I', schema, table))` ONLY for the copied root table
/// (never child partitions), and `pg_relation_filenode(oid)` +
/// `EXISTS (SELECT 1 FROM pg_partition_ancestors(oid) a WHERE a = root_oid)` (for
/// partitioned tables, handling both top-level and sub-partitioned tables like
/// `orders_2024`) without needing direct privileges on child partitions.
fn build_pg_fast_guard_sql(schema: &str, table: &str, before: &PgRelSnapshot) -> String {
    let reg_expr = format!(
        "to_regclass(format('%I.%I', {}, {}))::oid::int8",
        pg_sql_str_lit(schema),
        pg_sql_str_lit(table)
    );
    if before.leaves.is_empty() {
        return format!("SELECT {reg_expr}, NULL::int8, NULL::int8, NULL::int8");
    }
    let part_attached_expr = match before.root.as_ref() {
        Some((b_oid, k)) if k == "p" && before.server_version_num >= 120_000 => format!(
            "CASE WHEN EXISTS (SELECT 1 FROM pg_partition_ancestors(v.oid) a WHERE a = {b_oid}::oid) THEN 1::int8 ELSE 0::int8 END"
        ),
        // B255 (Postgres < 12): `pg_partition_ancestors` was added in PG 12. Skip only the
        // attached-to-parent check while preserving `pg_relation_filenode` and structure checks.
        _ => "1::int8".to_string(),
    };
    let vals: Vec<String> = before
        .leaves
        .iter()
        .map(|l| format!("({}::oid)", l.oid))
        .collect();
    format!(
        "SELECT {reg_expr}, v.oid::int8, pg_relation_filenode(v.oid)::int8, {part_attached_expr} \
         FROM (VALUES {}) AS v(oid)",
        vals.join(", ")
    )
}

/// Build the in-snapshot `SELECT 1 ... LIMIT 1` probe to distinguish TRUNCATE (0 rows)
/// from VACUUM FULL / CLUSTER (>= 1 row). Uses `ONLY` strictly when the leaf IS the
/// copied root table itself (`leaf_oid == root_oid`); for ANY child (partitioned OR
/// classic `INHERITS`), queries through the copied parent with `WHERE tableoid = <oid>::oid`.
fn build_pg_truncate_probe_sql(
    schema: &str,
    table: &str,
    root_oid: i64,
    leaf_oid: i64,
) -> String {
    let fq = format!("{}.{}", pg_sql_ident(schema), pg_sql_ident(table));
    if leaf_oid == root_oid {
        format!("SELECT 1 FROM ONLY {fq} LIMIT 1")
    } else {
        format!("SELECT 1 FROM {fq} WHERE tableoid = {leaf_oid}::oid LIMIT 1")
    }
}

pub(crate) fn detect_pg_fast_diff(
    before: &PgRelSnapshot,
    cur_root: Option<i64>,
    obs: &[PgLeafFastObservation],
) -> PgFastCheck {
    let Some((b_oid, ref b_kind)) = before.root else {
        return PgFastCheck::RootChanged(cur_root);
    };
    if cur_root != Some(b_oid) {
        return PgFastCheck::RootChanged(cur_root);
    }
    if b_kind == "v" || before.leaves.is_empty() {
        return PgFastCheck::Clean;
    }
    let is_partitioned = b_kind == "p";
    let obs_by_oid: std::collections::HashMap<i64, &PgLeafFastObservation> =
        obs.iter().map(|o| (o.oid, o)).collect();
    let mut diffs = Vec::new();
    for leaf in &before.leaves {
        match obs_by_oid.get(&leaf.oid) {
            None => diffs.push(PgLeafFastObservation {
                oid: leaf.oid,
                cur_rfn: None,
                attached_to_root: false,
            }),
            Some(o) => {
                let detached = is_partitioned && !o.attached_to_root;
                let rfn_changed = o.cur_rfn != Some(leaf.relfilenode);
                if detached || rfn_changed {
                    diffs.push((*o).clone());
                }
            }
        }
    }
    if diffs.is_empty() {
        PgFastCheck::Clean
    } else {
        PgFastCheck::LeafDiffs(diffs)
    }
}

/// Pure B236 decision table evaluated ONLY when the fast pre-COMMIT check sees a
/// difference, using the live catalog fetched from a separate connection.
pub(crate) fn evaluate_pg_copy_diff(
    table_label: &str,
    before: &PgRelSnapshot,
    live_after: &PgRelSnapshot,
    diffs: &[PgLeafFastObservation],
    cdc_bootstrap_pubtruncate: Option<bool>,
) -> PgDiffVerdict {
    let Some((b_oid, ref b_kind)) = before.root else {
        return PgDiffVerdict::Refuse(format!(
            "postgres source table {table_label}: table did not exist when the copy snapshot started. {B236_RETRY_TAIL}"
        ));
    };
    match &live_after.root {
        None => {
            return PgDiffVerdict::Refuse(format!(
                "postgres source table {table_label}: table was dropped or replaced while being copied (oid {b_oid} -> missing). {B236_RETRY_TAIL}"
            ));
        }
        Some((a_oid, _)) if *a_oid != b_oid => {
            return PgDiffVerdict::Refuse(format!(
                "postgres source table {table_label}: table was dropped or replaced while being copied (oid {b_oid} -> {a_oid}). {B236_RETRY_TAIL}"
            ));
        }
        _ => {}
    }
    if b_kind == "v" {
        return PgDiffVerdict::Allow;
    }

    let before_by_oid: std::collections::HashMap<i64, &PgRelFilenode> =
        before.leaves.iter().map(|l| (l.oid, l)).collect();
    let live_by_oid: std::collections::HashMap<i64, &PgRelFilenode> =
        live_after.leaves.iter().map(|l| (l.oid, l)).collect();
    let new_live_bounds: std::collections::HashSet<&str> = live_after
        .leaves
        .iter()
        .filter(|l| !before_by_oid.contains_key(&l.oid))
        .filter_map(|l| l.partbound.as_deref())
        .collect();

    let mut need_probes: Vec<(i64, String, i64, i64)> = Vec::new();
    for d in diffs {
        let Some(b_leaf) = before_by_oid.get(&d.oid) else {
            continue;
        };
        let detached_or_dropped =
            d.cur_rfn.is_none() || (b_kind == "p" && !d.attached_to_root) || !live_by_oid.contains_key(&d.oid);
        if detached_or_dropped {
            if b_kind != "p" {
                return PgDiffVerdict::Refuse(format!(
                    "postgres source table {table_label}: table was dropped or replaced while being copied (relation {}, oid={}). {B236_RETRY_TAIL}",
                    b_leaf.qualified, b_leaf.oid
                ));
            }
            if let Some(ref bound) = b_leaf.partbound {
                if new_live_bounds.contains(bound.as_str()) {
                    return PgDiffVerdict::Refuse(format!(
                        "postgres source table {table_label}: partition {} was replaced by another partition with the same bounds while being copied. {B236_RETRY_TAIL}",
                        b_leaf.qualified
                    ));
                }
            }
            // Partition dropped or detached with no replacement sharing the same bound:
            // source no longer has those rows either -> safe to continue.
            continue;
        }

        let live_leaf = live_by_oid[&d.oid];
        let new_rfn = d.cur_rfn.unwrap_or(live_leaf.relfilenode);
        let structure_changed = live_leaf.attr_sig != b_leaf.attr_sig
            || live_leaf.relpersistence != b_leaf.relpersistence
            || live_leaf.relam != b_leaf.relam;
        if structure_changed {
            return PgDiffVerdict::Refuse(format!(
                "postgres source table {table_label}: table structure or storage changed while being copied (relation {}, relfilenode {} -> {}). {B236_RETRY_TAIL}",
                b_leaf.qualified, b_leaf.relfilenode, new_rfn
            ));
        }

        // relfilenode changed, columns/xmin/relpersistence/relam unchanged (TRUNCATE, VACUUM FULL, CLUSTER).
        match cdc_bootstrap_pubtruncate {
            None => {
                // Full load / Append / apitap.sql: always refuse.
                return PgDiffVerdict::Refuse(format!(
                    "postgres source table {table_label}: table was rewritten while being copied (relation {}, relfilenode {} -> {}). {B236_RETRY_TAIL}",
                    b_leaf.qualified, b_leaf.relfilenode, new_rfn
                ));
            }
            Some(false) => {
                // CDC initial copy whose publication does NOT publish TRUNCATE: always refuse.
                return PgDiffVerdict::Refuse(format!(
                    "postgres source table {table_label}: table was rewritten while being copied and publication does not publish TRUNCATE (relation {}, relfilenode {} -> {}). {B236_RETRY_TAIL}",
                    b_leaf.qualified, b_leaf.relfilenode, new_rfn
                ));
            }
            Some(true) => {
                need_probes.push((b_leaf.oid, b_leaf.qualified.clone(), b_leaf.relfilenode, new_rfn));
            }
        }
    }

    if need_probes.is_empty() {
        PgDiffVerdict::Allow
    } else {
        PgDiffVerdict::NeedTruncateEmptyProbe(need_probes)
    }
}

async fn resolve_pg_leaf_diffs(
    guard: &PgCopyRelGuard,
    diffs: &[PgLeafFastObservation],
) -> Result<PgDiffVerdict> {
    let live_res = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut live_conn = guard.pool.acquire().await.map_err(|e| {
            Error::Transfer(format!("live catalog connection acquire failed: {e}"))
        })?;
        fetch_pg_relfilenodes(&mut *live_conn, &guard.schema, &guard.table).await
    })
    .await;
    let live_after = match live_res {
        Ok(Ok(v)) => v,
        Ok(Err(e)) => {
            return Err(Error::Transfer(format!(
                "postgres source table {}: table changed while being copied and live catalog could not be checked ({e}). {B236_RETRY_TAIL}",
                guard.table_label
            )));
        }
        Err(_) => {
            return Err(Error::Transfer(format!(
                "postgres source table {}: table changed while being copied and live catalog check timed out waiting for a connection. {B236_RETRY_TAIL}",
                guard.table_label
            )));
        }
    };
    Ok(evaluate_pg_copy_diff(
        &guard.table_label,
        &guard.before,
        &live_after,
        diffs,
        guard.cdc_bootstrap_pubtruncate,
    ))
}

fn format_root_changed_err(guard: &PgCopyRelGuard, cur_root: Option<i64>) -> Error {
    let b_oid = guard.before.root.as_ref().map(|(o, _)| *o);
    let cur_desc = cur_root
        .map(|o| o.to_string())
        .unwrap_or_else(|| "missing".to_string());
    match b_oid {
        Some(old) => Error::Transfer(format!(
            "postgres source table {}: table was dropped or replaced while being copied (oid {old} -> {cur_desc}). {B236_RETRY_TAIL}",
            guard.table_label
        )),
        None => Error::Transfer(format!(
            "postgres source table {}: table did not exist when the copy snapshot started. {B236_RETRY_TAIL}",
            guard.table_label
        )),
    }
}

async fn verify_pg_copy_guard_ws(
    ws: &mut crate::wire::walsender::Walsender,
    guard: &PgCopyRelGuard,
) -> Result<()> {
    let q = build_pg_fast_guard_sql(&guard.schema, &guard.table, &guard.before);
    let raw_rows = ws.simple_query(&q).await.map_err(|e| {
        Error::Transfer(format!(
            "postgres source table {}: pre-commit catalog verification failed ({e}). {B236_RETRY_TAIL}",
            guard.table_label
        ))
    })?;
    let parse_opt_i64 = |r: &Vec<Option<String>>, idx: usize| -> Option<i64> {
        r.get(idx).and_then(|o| o.as_deref()).and_then(|s| s.parse::<i64>().ok())
    };
    let cur_root = raw_rows.first().and_then(|r| parse_opt_i64(r, 0));
    let mut obs = Vec::with_capacity(raw_rows.len());
    for r in &raw_rows {
        if let Some(oid) = parse_opt_i64(r, 1) {
            obs.push(PgLeafFastObservation {
                oid,
                cur_rfn: parse_opt_i64(r, 2),
                attached_to_root: parse_opt_i64(r, 3) == Some(1),
            });
        }
    }
    match detect_pg_fast_diff(&guard.before, cur_root, &obs) {
        PgFastCheck::Clean => Ok(()),
        PgFastCheck::RootChanged(cr) => Err(format_root_changed_err(guard, cr)),
        PgFastCheck::LeafDiffs(diffs) => {
            match resolve_pg_leaf_diffs(guard, &diffs).await? {
                PgDiffVerdict::Allow => Ok(()),
                PgDiffVerdict::Refuse(msg) => Err(Error::Transfer(msg)),
                PgDiffVerdict::NeedTruncateEmptyProbe(probes) => {
                    let root_oid = guard.before.root.as_ref().map_or(0, |(o, _)| *o);
                    for (oid, qualified, old_rfn, new_rfn) in probes {
                        let pq = build_pg_truncate_probe_sql(&guard.schema, &guard.table, root_oid, oid);
                        let rows = ws.simple_query(&pq).await.map_err(|e| {
                            Error::Transfer(format!(
                                "postgres source table {}: could not verify rewrite kind for relation {qualified} ({e}). {B236_RETRY_TAIL}",
                                guard.table_label
                            ))
                        })?;
                        if !rows.is_empty() {
                            return Err(Error::Transfer(format!(
                                "postgres source table {}: table was rewritten by VACUUM FULL or CLUSTER while being copied (relation {qualified}, relfilenode {old_rfn} -> {new_rfn}). {B236_RETRY_TAIL}",
                                guard.table_label
                            )));
                        }
                    }
                    Ok(())
                }
            }
        }
    }
}

async fn verify_pg_copy_guard_sqlx(
    conn: &mut sqlx::PgConnection,
    guard: &PgCopyRelGuard,
) -> Result<()> {
    let q = build_pg_fast_guard_sql(&guard.schema, &guard.table, &guard.before);
    let raw_rows: Vec<(Option<i64>, Option<i64>, Option<i64>, Option<i64>)> =
        sqlx::query_as(&q)
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| {
                Error::Transfer(format!(
                    "postgres source table {}: pre-commit catalog verification failed ({e}). {B236_RETRY_TAIL}",
                    guard.table_label
                ))
            })?;
    let cur_root = raw_rows.first().and_then(|r| r.0);
    let mut obs = Vec::with_capacity(raw_rows.len());
    for (_, oid_opt, rfn_opt, attached_opt) in raw_rows {
        if let Some(oid) = oid_opt {
            obs.push(PgLeafFastObservation {
                oid,
                cur_rfn: rfn_opt,
                attached_to_root: attached_opt == Some(1),
            });
        }
    }
    match detect_pg_fast_diff(&guard.before, cur_root, &obs) {
        PgFastCheck::Clean => Ok(()),
        PgFastCheck::RootChanged(cr) => Err(format_root_changed_err(guard, cr)),
        PgFastCheck::LeafDiffs(diffs) => {
            match resolve_pg_leaf_diffs(guard, &diffs).await? {
                PgDiffVerdict::Allow => Ok(()),
                PgDiffVerdict::Refuse(msg) => Err(Error::Transfer(msg)),
                PgDiffVerdict::NeedTruncateEmptyProbe(probes) => {
                    let root_oid = guard.before.root.as_ref().map_or(0, |(o, _)| *o);
                    for (oid, qualified, old_rfn, new_rfn) in probes {
                        let pq = build_pg_truncate_probe_sql(&guard.schema, &guard.table, root_oid, oid);
                        let row: Option<(i32,)> = sqlx::query_as(&pq)
                            .fetch_optional(&mut *conn)
                            .await
                            .map_err(|e| {
                                Error::Transfer(format!(
                                    "postgres source table {}: could not verify rewrite kind for relation {qualified} ({e}). {B236_RETRY_TAIL}",
                                    guard.table_label
                                ))
                            })?;
                        if row.is_some() {
                            return Err(Error::Transfer(format!(
                                "postgres source table {}: table was rewritten by VACUUM FULL or CLUSTER while being copied (relation {qualified}, relfilenode {old_rfn} -> {new_rfn}). {B236_RETRY_TAIL}",
                                guard.table_label
                            )));
                        }
                    }
                    Ok(())
                }
            }
        }
    }
}

/// One snapshot held open across several reads of one server (apitap.sql's
/// passes): readers pin themselves to `id` through the URL's
/// `__apitap_snapshot=` param, and the snapshot lives until `close`.
pub(crate) struct HeldSnapshot {
    pub(crate) id: std::sync::Arc<str>,
    conn: sqlx::PgConnection,
    url: String,
    allow_cache: bool,
}

fn warm_snap_pool() -> &'static std::sync::Mutex<std::collections::HashMap<(u64, String), (std::time::Instant, sqlx::PgConnection)>> {
    static POOL: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(u64, String), (std::time::Instant, sqlx::PgConnection)>>,
    > = std::sync::OnceLock::new();
    POOL.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

pub(crate) fn ensure_pg_idle_reaper() {
    static STARTED: std::sync::Once = std::sync::Once::new();
    STARTED.call_once(|| {
        let _ = std::thread::Builder::new()
            .name("apitap-pg-idle-reaper".into())
            .spawn(|| loop {
                std::thread::sleep(std::time::Duration::from_secs(5));
                let _ = crate::wire::walsender::Walsender::reap_read_pooled_expired();
                let _ = reap_warm_snapshots_expired();
                let _ = PgSource::reap_shared_pools_expired();
            });
    });
}

fn reap_warm_snapshots_expired() -> usize {
    let mut expired: Vec<sqlx::PgConnection> = Vec::new();
    if let Ok(mut guard) = warm_snap_pool().lock() {
        let now = std::time::Instant::now();
        let keys: Vec<(u64, String)> = guard
            .iter()
            .filter(|(_, (ts, _))| now.duration_since(*ts).as_secs() >= 30)
            .map(|(k, _)| k.clone())
            .collect();
        for k in keys {
            if let Some((_, c)) = guard.remove(&k) {
                expired.push(c);
            }
        }
    }
    let n = expired.len();
    drop(expired);
    n
}

fn has_warm_snapshot(url: &str) -> bool {
    let (clean, _, _) = split_pg_internal_params(url);
    warm_snap_pool()
        .lock()
        .ok()
        .is_some_and(|g| g.keys().any(|(_, u)| u == &clean))
}

pub(crate) fn evict_warm_snapshot(url: &str) -> usize {
    let (clean, _, _) = split_pg_internal_params(url);
    let mut removed: Vec<sqlx::PgConnection> = Vec::new();
    if let Ok(mut guard) = warm_snap_pool().lock() {
        let keys: Vec<(u64, String)> = guard
            .keys()
            .filter(|(_, u)| u == &clean)
            .cloned()
            .collect();
        for k in keys {
            if let Some((_, c)) = guard.remove(&k) {
                removed.push(c);
            }
        }
    }
    let n = removed.len();
    drop(removed);
    n
}

/// Total wall-clock budget for closing all `shared_pools` (`PgPool`) and
/// `warm_snap_pool` (`PgConnection`) entries owned by a finished `run_sloted`
/// scope before dropping its runtime (B393). Prevents a still-borrowed
/// `PgPool` connection or stalled network close from wedging a finished group
/// and burning the SIGTERM shutdown budget.
pub(crate) const SCOPE_PG_CLOSE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// Remove and cleanly close all `shared_pools` (`PgPool::close().await`) and
/// `warm_snap_pool` (`PgConnection::close().await`) entries owned by `scope_id`
/// inside that scope's live runtime (B393 pre-shutdown teardown), bounded by
/// [`SCOPE_PG_CLOSE_TIMEOUT`] total across all entries.
#[allow(dead_code)]
pub(crate) async fn close_scope(scope_id: u64) {
    close_scope_with_timeout(scope_id, SCOPE_PG_CLOSE_TIMEOUT).await;
}

/// Implementation of [`close_scope`] with a single total timeout across all
/// `PgPool` and `PgConnection` closes for `scope_id`.
///
/// Every entry for `scope_id` is removed synchronously from `shared_pools`,
/// `shared_pools_last_used`, and `warm_snap_pool` BEFORE awaiting any close,
/// so even if the timeout fires zero entries remain in the global maps and any
/// remaining unclosed handles are dropped cleanly when the timed future drops.
pub(crate) async fn close_scope_with_timeout(scope_id: u64, timeout: std::time::Duration) {
    use sqlx::Connection as _;
    let mut pools: Vec<PgPool> = Vec::new();
    if let Ok(mut g) = PgSource::shared_pools().lock() {
        let keys: Vec<(u64, String)> = g
            .keys()
            .filter(|(s, _)| *s == scope_id)
            .cloned()
            .collect();
        for k in keys {
            if let Some(p) = g.remove(&k) {
                pools.push(p);
            }
        }
    }
    if let Ok(mut g) = PgSource::shared_pools_last_used().lock() {
        g.retain(|(s, _), _| *s != scope_id);
    }
    let mut snaps: Vec<sqlx::PgConnection> = Vec::new();
    if let Ok(mut g) = warm_snap_pool().lock() {
        let keys: Vec<(u64, String)> = g
            .keys()
            .filter(|(s, _)| *s == scope_id)
            .cloned()
            .collect();
        for k in keys {
            if let Some((_, c)) = g.remove(&k) {
                snaps.push(c);
            }
        }
    }
    if pools.is_empty() && snaps.is_empty() {
        return;
    }
    let _ = tokio::time::timeout(timeout, async move {
        for pool in pools {
            pool.close().await;
        }
        for conn in snaps {
            let _ = conn.close().await;
        }
    })
    .await;
}

/// Synchronous fallback eviction for `scope_id` (used only if a group panicked
/// before awaiting `close_scope`).
pub(crate) fn evict_scope_sync(scope_id: u64) {
    let mut pools: Vec<PgPool> = Vec::new();
    if let Ok(mut g) = PgSource::shared_pools().lock() {
        let keys: Vec<(u64, String)> = g
            .keys()
            .filter(|(s, _)| *s == scope_id)
            .cloned()
            .collect();
        for k in keys {
            if let Some(p) = g.remove(&k) {
                pools.push(p);
            }
        }
    }
    if let Ok(mut g) = PgSource::shared_pools_last_used().lock() {
        g.retain(|(s, _), _| *s != scope_id);
    }
    let mut snaps: Vec<sqlx::PgConnection> = Vec::new();
    if let Ok(mut g) = warm_snap_pool().lock() {
        let keys: Vec<(u64, String)> = g
            .keys()
            .filter(|(s, _)| *s == scope_id)
            .cloned()
            .collect();
        for k in keys {
            if let Some((_, c)) = g.remove(&k) {
                snaps.push(c);
            }
        }
    }
    for pool in &pools {
        while let Some(conn) = pool.try_acquire() {
            drop(conn.detach());
        }
    }
    drop(pools);
    drop(snaps);
}

#[cfg(test)]
pub(crate) fn insert_shared_pool_for_test(url: &str, pool: PgPool) {
    let (clean, _, _) = split_pg_internal_params(url);
    let scope = crate::pool_scope::current_runtime_pool_scope();
    if let Ok(mut g) = PgSource::shared_pools().lock() {
        g.insert((scope, clean.clone()), pool);
    }
    if let Ok(mut g) = PgSource::shared_pools_last_used().lock() {
        g.insert((scope, clean), std::time::Instant::now());
    }
}

#[cfg(test)]
pub(crate) fn remove_shared_pool_for_test(url: &str) -> Option<PgPool> {
    let (clean, _, _) = split_pg_internal_params(url);
    let scope = crate::pool_scope::current_runtime_pool_scope();
    let key = (scope, clean);
    if let Ok(mut g) = PgSource::shared_pools_last_used().lock() {
        g.remove(&key);
    }
    PgSource::shared_pools()
        .lock()
        .ok()
        .and_then(|mut g| g.remove(&key))
}

#[cfg(test)]
pub(crate) fn shared_pool_count_for_scope_for_test(scope_id: u64) -> usize {
    PgSource::shared_pools()
        .lock()
        .ok()
        .map(|g| g.keys().filter(|(s, _)| *s == scope_id).count())
        .unwrap_or(0)
}

impl HeldSnapshot {
    pub(crate) async fn open(url: &str) -> Result<Self> {
        Self::open_with_cache(url, true).await
    }

    pub(crate) async fn open_with_cache(url: &str, allow_cache: bool) -> Result<Self> {
        use sqlx::Executor as _;
        let (clean, _, _) = split_pg_internal_params(url);
        let scope = crate::pool_scope::current_runtime_pool_scope();
        let eff_cache = allow_cache && !PgSource::is_tight_pg_url(&clean);
        if eff_cache {
            let cached = warm_snap_pool().lock().ok().and_then(|mut g| {
                g.remove(&(scope, clean.clone()))
                    .filter(|(ts, _)| ts.elapsed().as_secs() < 30)
                    .map(|(_, c)| c)
            });
            if let Some(mut conn) = cached {
                if conn
                    .execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                    .await
                    .is_ok()
                {
                    if let Ok(snap) = sqlx::query_scalar::<_, String>("SELECT pg_export_snapshot()")
                        .fetch_one(&mut conn)
                        .await
                    {
                        return Ok(Self {
                            id: std::sync::Arc::from(snap.as_str()),
                            conn,
                            url: clean,
                            allow_cache: eff_cache,
                        });
                    }
                }
            }
        }
        let sec = crate::dialect::postgres::secure_url(&clean);
        let opts: sqlx::postgres::PgConnectOptions = sec
            .parse()
            .map_err(|e| crate::dialect::postgres::connect_error("postgres source", url, e))?;
        let (id, conn) = export_snapshot_with(&opts, Some(&clean), false).await?;
        Ok(Self {
            id,
            conn,
            url: clean,
            allow_cache: eff_cache,
        })
    }

    pub(crate) async fn close(mut self) {
        use sqlx::{Connection as _, Executor as _};
        if self.allow_cache && !PgSource::is_tight_pg_url(&self.url) {
            if self.conn.execute("ROLLBACK").await.is_ok() {
                ensure_pg_idle_reaper();
                let scope = crate::pool_scope::current_runtime_pool_scope();
                let prev = warm_snap_pool()
                    .lock()
                    .ok()
                    .and_then(|mut guard| {
                        guard.insert(
                            (scope, self.url.clone()),
                            (std::time::Instant::now(), self.conn),
                        )
                    });
                drop(prev);
                return;
            }
        }
        let _ = self.conn.close().await;
    }
}

impl PgSource {
    /// One row of `q`, read in the pinned snapshot when the URL carried one,
    /// and guarded by transaction-local `statement_timeout` when `source_deadline` is set.
    pub(crate) async fn fetch_one_pinned<T>(&self, q: &str) -> std::result::Result<T, sqlx::Error>
    where
        T: for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow> + Send + Unpin,
    {
        use sqlx::Executor as _;
        if self.snapshot.is_none() && self.source_deadline.is_none() {
            return sqlx::query_as::<_, T>(q).fetch_one(&self.pool).await;
        }
        let c = self.pool.acquire().await?;
        let mut tx = PgPooledTx::new(c);
        if self.snapshot.is_some() {
            tx.conn_mut()
                .execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                .await?;
        } else {
            tx.conn_mut().execute("BEGIN READ ONLY").await?;
        }
        let r = async {
            if let Some(snap) = &self.snapshot {
                tx.conn_mut()
                    .execute(format!("SET TRANSACTION SNAPSHOT '{}'", snap.replace('\'', "''")).as_str())
                    .await?;
            }
            if let Some(dl) = self.source_deadline {
                let rem_ms = dl
                    .saturating_duration_since(std::time::Instant::now())
                    .as_millis()
                    .clamp(1, i32::MAX as u128) as u64;
                tx.conn_mut().execute(pg_local_timeout_sql(rem_ms).as_str()).await?;
            }
            sqlx::query_as::<_, T>(q).fetch_one(tx.conn_mut()).await
        }
        .await;
        if r.is_ok() {
            tx.commit().await?;
        } else {
            tx.rollback().await;
        }
        r
    }
}

/// "too many connections" / "too many clients" (SQLSTATE 53300): the server
/// is full for now, not refusing the role.
fn too_many_connections(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(d) if d.code().as_deref() == Some("53300"))
}

/// B277: Confirm that a pool error actually stems from PostgreSQL SQLSTATE `53300`
/// (`too_many_connections`) before surfacing `PG_CONN_WAIT_REASON`.
/// - Direct `53300` returns `true` immediately without probing.
/// - `PoolTimedOut` performs one 5 s direct `PgConnection::connect_with` probe:
///   - `53300` -> `true`
///   - Connects cleanly (local pool full while server still accepts connections) -> closes and returns `false`
///   - Timeout (dropped packets / silent host) or any other error -> `false`
pub(crate) async fn confirm_pg_53300_for_wait(
    err: &sqlx::Error,
    opts: &sqlx::postgres::PgConnectOptions,
) -> bool {
    if too_many_connections(err) {
        return true;
    }
    if !matches!(err, sqlx::Error::PoolTimedOut) {
        return false;
    }
    use sqlx::Connection as _;
    match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        sqlx::PgConnection::connect_with(opts),
    )
    .await
    {
        Ok(Ok(conn)) => {
            let _ = conn.close().await;
            false
        }
        Ok(Err(e)) => too_many_connections(&e),
        Err(_) => false,
    }
}

/// A snapshot every span of one read can pin itself to, and the connection
/// that keeps it alive: an exported snapshot lives only as long as the
/// transaction that exported it.
async fn export_snapshot(pool: &PgPool) -> Result<(std::sync::Arc<str>, sqlx::PgConnection)> {
    export_snapshot_with(&pool.connect_options(), None, false).await
}

async fn export_snapshot_for(
    pool: &PgPool,
    evict_url: Option<&str>,
    report_wait: bool,
) -> Result<(std::sync::Arc<str>, sqlx::PgConnection)> {
    export_snapshot_with(&pool.connect_options(), evict_url, report_wait).await
}

async fn export_snapshot_with(
    opts: &sqlx::postgres::PgConnectOptions,
    evict_url: Option<&str>,
    report_wait: bool,
) -> Result<(std::sync::Arc<str>, sqlx::PgConnection)> {
    use sqlx::{Connection as _, Executor as _};
    let err = |e: sqlx::Error| {
        Error::Transfer(format!(
            "export a read snapshot for the parallel spans: {e}"
        ))
    };
    // A server (or role) full for now is waited for, within the bound the
    // read's own connections wait (W1 round P, L4: "too many connections"
    // failed the statement at once). On first 53300, evict this process's own
    // idle Studio connections for `evict_url` and retry immediately (B268).
    let t0 = std::time::Instant::now();
    let mut evicted_once = false;
    let mut _wait_guard: Option<crate::progress::WaitReasonGuard> = None;
    let mut conn = loop {
        match sqlx::PgConnection::connect_with(opts).await {
            Ok(c) => break c,
            Err(e) if too_many_connections(&e) && t0.elapsed() < crate::source::ACQUIRE_WAIT => {
                if !evicted_once {
                    evicted_once = true;
                    if let Some(u) = evict_url {
                        if PgSource::evict_idle_for_url(u).await > 0 {
                            continue;
                        }
                    }
                }
                if report_wait && _wait_guard.is_none() {
                    _wait_guard = Some(crate::progress::WaitReasonGuard::enter(PG_CONN_WAIT_REASON));
                }
                let jitter = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos()) % 1000;
                tokio::time::sleep(std::time::Duration::from_millis(500 + u64::from(jitter))).await;
            }
            Err(e) if too_many_connections(&e) => {
                return Err(Error::Transfer(format!(
                    "export a read snapshot for the parallel spans: {NO_CONNECTION} (waited {} s): the server kept refusing \
                     new connections (its max_connections, or the role's CONNECTION LIMIT, in use); run fewer statements \
                     at once or raise the server's limit",
                    t0.elapsed().as_secs()
                )))
            }
            Err(e) => return Err(err(e)),
        }
    };
    drop(_wait_guard);
    // The holder sends nothing until the last span is done, so on the server
    // it sits idle in transaction for the whole read. A role or database
    // idle_in_transaction_session_timeout (common on managed servers) killed
    // it, the exported snapshot went with it, and every later span failed
    // "invalid snapshot identifier", late and on every retry (deep review
    // D31). PG 17's transaction_timeout ends it the same way. Both are
    // session settings any role may change.
    conn.execute("SET idle_in_transaction_session_timeout = 0")
        .await
        .map_err(err)?;
    let ver: String = sqlx::query_scalar("SHOW server_version_num")
        .fetch_one(&mut conn)
        .await
        .map_err(err)?;
    if ver.trim().parse::<u32>().is_ok_and(|v| v >= 170000) {
        conn.execute("SET transaction_timeout = 0")
            .await
            .map_err(err)?;
    }
    conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(err)?;
    let snap: String = sqlx::query_scalar("SELECT pg_export_snapshot()")
        .fetch_one(&mut conn)
        .await
        .map_err(err)?;
    Ok((std::sync::Arc::from(snap.as_str()), conn))
}

struct PgBody {
    pool: PgPool,
    url: std::sync::Arc<str>,
    mode: PgReadMode,
    chunk: usize,
    snapshot: Option<std::sync::Arc<str>>,
    /// The read's sockets: a read-lane socket's receive buffer is sized for
    /// its share of the round trip and of the room ([`crate::rcvbuf`]).
    sockets: crate::rcvbuf::Sockets,
    source_deadline: Option<std::time::Instant>,
    rel_guard: Option<std::sync::Arc<PgCopyRelGuard>>,
    report_wait: bool,
}

impl<L: Loader> PipeBody<L> for PgBody {
    async fn run(self, pipe: &mut Pipe<L>, spans: Spans) -> Result<Rows> {
        copy_out_worker(
            self.pool,
            self.url,
            spans,
            self.mode,
            pipe,
            self.chunk,
            self.snapshot,
            self.sockets,
            self.source_deadline,
            self.rel_guard,
            self.report_wait,
        )
        .await
    }
}

/// Nominal delivery for a Postgres type (what a NON-Postgres sink would declare when
/// the value arrives through a binary lane).
/// A column as text the way the type's OUTPUT function spells it — what
/// pgoutput sends — where `::text` is a cast function of its own (p22:
/// inet's `text(inet)` keeps the /32 that `inet_out` drops, so a log_based
/// bootstrap and its stream spelled one key two ways). Every other type
/// keeps `::text` byte for byte (its cast IS the I/O conversion).
pub(crate) fn pg_text_expr(pq: &str, c: &ColumnPlan) -> String {
    match c.base.as_deref().and_then(|b| b.text_out.as_deref()) {
        Some(out) if out.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') => format!("(pg_catalog.{out}({pq}))::text"),
        _ => format!("{pq}::text"),
    }
}

fn delivered_of_udt(c: &ColumnPlan) -> Delivered {
    match c.udt.as_str() {
        "int2" => Delivered::Int {
            bytes: 2,
            unsigned: false,
        },
        "int4" => Delivered::Int {
            bytes: 4,
            unsigned: false,
        },
        "int8" => Delivered::Int {
            bytes: 8,
            unsigned: false,
        },
        "float4" => Delivered::Float32,
        "float8" => Delivered::Float64,
        // NUMERIC with a declared precision is exact; unconstrained NUMERIC has no
        // scale to declare, so it rides as Float64 (documented lossy). p ≤ 76 is what
        // a Decimal256-capable text parser accepts; the binary lane's own p ≤ 38 gate
        // lives in `rb_type`.
        "numeric" => match (c.precision, c.scale) {
            (Some(p), Some(s)) if crate::plan::decimal_shape(p, s).0 <= 76 => {
                let (p, s) = crate::plan::decimal_shape(p, s);
                Delivered::Decimal {
                    p: p as u16,
                    s: s as u16,
                }
            }
            _ => Delivered::Float64,
        },
        "bool" => Delivered::Bool,
        "date" => Delivered::Date,
        "timestamp" => Delivered::DateTime { utc: false },
        "timestamptz" => Delivered::DateTime { utc: true },
        "uuid" => Delivered::Uuid,
        "bytea" => Delivered::Bytes,
        "json" | "jsonb" => Delivered::Json,
        "varchar" | "bpchar" | "text" | "name" => Delivered::Text,
        _ => Delivered::Text,
    }
}

// ---------------------------------------------------------------------------------
// Byte-stream worker
// ---------------------------------------------------------------------------------

#[derive(Clone)]
enum PgReadMode {
    /// Raw binary passthrough with per-span framing stripped (see [`SpanStrip`]).
    FrameStrip,
    /// Span payloads verbatim — every span keeps its own COPY header/trailer
    /// and pieces go to the loader as they fill, with NO intermediate `out`
    /// accumulation. The Arrow builder walks spans natively; stripping for it
    /// measured as a full extra memcpy of the stream.
    FrameRaw,
    /// Binary → RowBinary, fresh [`Transcoder`] per span (it consumes the framing).
    Transcode(Vec<(RbType, bool)>),
    /// Binary → MySQL `LOAD DATA` TSV, fresh [`PgToMyTsv`] per span.
    MyTsv(Vec<(MyType, String)>),
    /// Text relay — rows of one text format concatenate cleanly.
    Text,
}

/// Per-span stream state for one COPY statement.
enum SpanState {
    Strip(SpanStrip),
    Rb(Transcoder),
    My(PgToMyTsv),
    Raw,
}

impl SpanState {
    fn push(&mut self, piece: &[u8], out: &mut Vec<u8>) -> Result<()> {
        match self {
            // Strip and Raw relay bytes without decoding a tuple — that is
            // exactly what makes them the fastest lanes, so they report no
            // rows and the readout shows bytes instead of a false zero.
            SpanState::Strip(s) => s.push(piece, out),
            SpanState::Rb(t) => {
                let r = t.push(piece, out);
                crate::progress::add_rows(t.take_rows());
                r
            }
            SpanState::My(t) => t.push(piece, out),
            SpanState::Raw => {
                out.extend_from_slice(piece);
                Ok(())
            }
        }
    }
    fn finished(&self) -> bool {
        match self {
            SpanState::Strip(s) => s.finished(),
            SpanState::Rb(t) => t.finished(),
            SpanState::My(t) => t.finished(),
            SpanState::Raw => true,
        }
    }
}

/// One worker: keeps ONE sink stream open and feeds it the byte streams of successive
/// `COPY` statements pulled from the set's [`Spans`] queue. Output is coalesced to
/// ~`chunk` bytes — sqlx yields one piece per COPY message (≈ one row), and per-row
/// sends are pure protocol overhead.
#[cfg_attr(feature = "hotpath", hotpath::measure)]
// The read lane's receive-buffer plan (`sockets`) rides beside the six the
// worker took before it; bundling them would only rename them.
#[allow(clippy::too_many_arguments)]
/// A connection of the read's pool for a worker that holds a span: on a
/// server (or role) with no connection free it waits, up to
/// `source::ACQUIRE_WAIT`, then fails by name (W1 round P, L4: the pinned
/// read failed with sqlx's "pool timed out" after 30 s). It cannot hold a
/// statement up for good: a worker of the same read that has a connection
/// finishes its span and its connection returns to this pool for the next,
/// and a read with none waits for other statements to end theirs.
async fn acquire_waiting(
    pool: &PgPool,
    evict_url: &str,
    what: &str,
    report_wait: bool,
) -> Result<sqlx::pool::PoolConnection<sqlx::Postgres>> {
    let t0 = std::time::Instant::now();
    let mut evicted_once = false;
    let mut _wait_guard: Option<crate::progress::WaitReasonGuard> = None;
    loop {
        match pool.acquire().await {
            Ok(c) => return Ok(c),
            Err(e)
                if (matches!(e, sqlx::Error::PoolTimedOut) || too_many_connections(&e))
                    && t0.elapsed() < crate::source::ACQUIRE_WAIT =>
            {
                if !evicted_once {
                    evicted_once = true;
                    if PgSource::evict_idle_for_url(evict_url).await > 0 {
                        continue;
                    }
                }
                if report_wait
                    && _wait_guard.is_none()
                    && confirm_pg_53300_for_wait(&e, pool.connect_options().as_ref()).await
                {
                    _wait_guard = Some(crate::progress::WaitReasonGuard::enter(PG_CONN_WAIT_REASON));
                }
                let jitter = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos()) % 1000;
                tokio::time::sleep(std::time::Duration::from_millis(200 + u64::from(jitter))).await;
            }
            Err(e) if matches!(e, sqlx::Error::PoolTimedOut) || too_many_connections(&e) => {
                return Err(Error::Transfer(format!(
                    "{what}: {NO_CONNECTION} (waited {} s): the server kept refusing new connections (its \
                     max_connections, or the role's CONNECTION LIMIT, in use); run fewer statements at once or raise \
                     the server's limit",
                    t0.elapsed().as_secs()
                )))
            }
            Err(e) => return Err(Error::Transfer(format!("{what}: {e}"))),
        }
    }
}

async fn close_holder(conn: sqlx::PgConnection) {
    if !crate::shutdown::process_exit_requested() {
        use sqlx::Connection as _;
        let _ = conn.close().await;
    }
}

async fn race_spans<T>(spans: &Spans, fut: impl std::future::Future<Output = T>) -> Result<T> {
    if spans.is_cancelled() { return Err(spans.cancel_error()); }
    tokio::select! {
        biased;
        v = fut => Ok(v),
        _ = spans.wait_cancelled() => Err(spans.cancel_error()),
    }
}

async fn race_ws<T>(spans: &Spans, cancel: Option<&(String, u16, i32, i32)>, fut: impl std::future::Future<Output = T>) -> Result<T> {
    race_spans(spans, fut).await.inspect_err(|_| if let Some((h, p, pid, s)) = cancel { crate::wire::walsender::spawn_cancel_request(h.clone(), *p, *pid, *s); })
}

#[allow(clippy::too_many_arguments)]
async fn copy_out_worker<L: Loader>(
    pool: PgPool,
    url: std::sync::Arc<str>,
    spans: Spans,
    mode: PgReadMode,
    pipe: &mut Pipe<L>,
    chunk: usize,
    snapshot: Option<std::sync::Arc<str>>,
    sockets: crate::rcvbuf::Sockets,
    source_deadline: Option<std::time::Instant>,
    rel_guard: Option<std::sync::Arc<PgCopyRelGuard>>,
    report_wait: bool,
) -> Result<Rows> {
    let framed_ok =
        matches!(mode, PgReadMode::FrameRaw | PgReadMode::FrameStrip) && pipe.framed_capable();
    let mut out: Vec<u8> = if framed_ok {
        Vec::new()
    } else {
        Vec::with_capacity(chunk + 64 * 1024)
    };
    let mut strip_started = false;
    if matches!(mode, PgReadMode::FrameStrip) && !framed_ok {
        // One synthetic stream header for the whole worker; each span's own header and
        // trailer are stripped so the spans concatenate into one valid COPY stream.
        crate::wire::pgcopy::header(&mut out);
        strip_started = true;
    }
    // Raw COPY plane (FrameStrip only — binary COPY is timezone-proof, and
    // it is the lane read() and pg→pg bulk ride). sqlx's copy_out_raw hands
    // over one refcounted Bytes per CopyData message ≈ per ROW, through
    // TryAsyncStream+Fuse+Instrumented+PgStream — a 10M-row read is a
    // 10M-poll storm that profiled at ~30% of a 0.5-core budget. The raw
    // plane coalesces frames out of a 1 MiB read buffer into one reused Vec.
    // Dial failure (TLS URL, refused options) falls back to the sqlx plane;
    // APITAP_RAW_COPY=0 forces the old plane for A/B runs.
    // Default: FrameRaw (the read lane) and Transcode (pg→ch: no sink
    // backpressure, and the raw plane measured 24.8s → 20.0s median @0.5cpu
    // ×5 interleaved, checksum-exact; 14.4s → 13.2s at 16cpu). FrameStrip
    // stays sqlx — the 256 KiB piece → 4 MiB accumulator flush pattern paced
    // the dest-bound pg→pg COPY-in ~1s slower (24.1 vs 23.0, measured twice).
    // MyTsv stays sqlx for the same dest-bound reason (12.1s → 12.9s and
    // +200 MB peak under =1). APITAP_RAW_COPY=1 forces raw on everywhere,
    // =0 disables all.
    let raw_wanted = match std::env::var("APITAP_RAW_COPY").ok().as_deref() {
        Some("0") => false,
        Some("1") => !matches!(mode, PgReadMode::Text),
        _ => matches!(mode, PgReadMode::FrameRaw | PgReadMode::Transcode(_)) || framed_ok,
    };
    // The read lane (FrameRaw: read(), sql()) and framed Parquet fan-in readers
    // size their receive buffer by the law once the connection's round trip is
    // known, and hold it in the memory account while the worker lives; the
    // other transfer planes keep the fixed 4 MiB `connect_sql` asks for.
    let read_lane = matches!(mode, PgReadMode::FrameRaw) || framed_ok;
    let mut _rcv = crate::rcvbuf::Reservation::default();
    let mut from_pool = false;
    let mut raw = if raw_wanted {
        let c = if read_lane {
            match race_spans(&spans, crate::wire::walsender::Walsender::connect_read_pooled(&url)).await? {
                Ok((ws, fp)) => {
                    from_pool = fp;
                    Ok(ws)
                }
                Err(e) => Err(e),
            }
        } else {
            race_spans(&spans, crate::wire::walsender::Walsender::connect_sql(&url)).await?
        };
        c.ok().inspect(|ws| {
            if read_lane && ws.raw_fd() >= 0 {
                _rcv = crate::rcvbuf::apply(ws.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url));
            }
        })
    } else {
        None
    };
    let mut ws_cancel = raw.as_ref().and_then(|ws| ws.cancel_target());
    // The read lane on sqlx (no raw plane, or its connect failed): the pipe
    // is in the account all the same, at its unsized price.
    if read_lane && raw.as_ref().is_none_or(|ws| ws.raw_fd() < 0) {
        _rcv = crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::Pg);
    }
    let mut piece: Vec<u8> = Vec::new();
    let mut first_span = true;
    while let Some(sql) = spans.next()? {
        let rem_timeout_ms = match source_deadline {
            Some(dl) => Some(crate::read::remaining_timeout_ms(dl)?),
            None => None,
        };
        let need_tx = snapshot.is_some() || rem_timeout_ms.is_some() || rel_guard.is_some();
        if let Some(ws) = raw.as_mut() {
            if need_tx {
                let mut begin_sql = match &snapshot {
                    Some(snap) => format!(
                        "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; \
                         SET TRANSACTION SNAPSHOT '{}'",
                        snap.replace('\'', "''")
                    ),
                    None => "BEGIN READ ONLY".to_string(),
                };
                if let Some(ms) = rem_timeout_ms {
                    begin_sql.push_str("; ");
                    begin_sql.push_str(&pg_local_timeout_sql(ms));
                }
                if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.simple_query(&begin_sql)).await? {
                    if first_span && from_pool {
                        // Pooled idle socket went stale; redial once seamlessly.
                        let mut fresh = race_spans(&spans, crate::wire::walsender::Walsender::connect_read(&url)).await??;
                        let fresh_cancel = fresh.cancel_target();
                        let _ = race_ws(&spans, fresh_cancel.as_ref(), fresh.simple_query("SET jit = off")).await?;
                        if fresh.raw_fd() >= 0 {
                            _rcv = crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url));
                        }
                        *ws = fresh;
                        ws_cancel = fresh_cancel;
                        from_pool = false;
                        if let Err(e2) = race_ws(&spans, ws_cancel.as_ref(), ws.simple_query(&begin_sql)).await? {
                            if snapshot.is_some() {
                                return Err(Error::Transfer(format!(
                                    "SET TRANSACTION SNAPSHOT: {e2} — the session that exported it \
                                     (a CDC slot's walsender, or a parallel read's snapshot holder) \
                                     has ended; a server timeout or a terminated backend ends it"
                                )));
                            }
                            return Err(crate::read::map_source_timeout_err(
                                Error::Transfer(format!("pg begin read tx: {e2}")),
                                source_deadline,
                            ));
                        }
                    } else if snapshot.is_some() {
                        return Err(Error::Transfer(format!(
                            "SET TRANSACTION SNAPSHOT: {e} — the session that exported it \
                             (a CDC slot's walsender, or a parallel read's snapshot holder) \
                             has ended; a server timeout or a terminated backend ends it"
                        )));
                    } else {
                        return Err(crate::read::map_source_timeout_err(
                            Error::Transfer(format!("pg begin read tx: {e}")),
                            source_deadline,
                        ));
                    }
                }
            }
            if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.copy_out_start(&sql)).await? {
                if first_span && from_pool && !need_tx {
                    let mut fresh = race_spans(&spans, crate::wire::walsender::Walsender::connect_read(&url)).await??;
                    let fresh_cancel = fresh.cancel_target();
                    let _ = race_ws(&spans, fresh_cancel.as_ref(), fresh.simple_query("SET jit = off")).await?;
                    if fresh.raw_fd() >= 0 {
                        _rcv = crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url));
                    }
                    *ws = fresh;
                    ws_cancel = fresh_cancel;
                    from_pool = false;
                    race_ws(&spans, ws_cancel.as_ref(), ws.copy_out_start(&sql))
                        .await?
                        .map_err(|e2| {
                            crate::read::map_source_timeout_err(
                                Error::Transfer(format!("COPY OUT: {e2}")),
                                source_deadline,
                            )
                        })?;
                } else {
                    return Err(crate::read::map_source_timeout_err(
                        Error::Transfer(format!("COPY OUT: {e}")),
                        source_deadline,
                    ));
                }
            }
            first_span = false;
            if framed_ok {
                // Framed OWNED window: the builder walks the raw wire bytes
                // in place (CopyData headers included) — the per-piece
                // memcpy (13% of a 0.5-core read) is gone. The window
                // compacts + APPENDS on refill, so an element bigger than
                // one fill can always make progress (the fill_buf lease
                // version of this deadlocked exactly there).
                use crate::wire::arrowcol::FramedPush;
                'copy: loop {
                    if ws.co_window().is_empty() {
                        if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.co_refill()).await? {
                            return Err(crate::read::map_source_timeout_err(
                                Error::Transfer(format!("pg read: {e}")),
                                source_deadline,
                            ));
                        }
                    }
                    let step = pipe.send_framed(ws.co_window()).await?;
                    ws.co_advance(step.0);
                    match step.1 {
                        FramedPush::NeedMore => {
                            if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.co_refill()).await? {
                                return Err(crate::read::map_source_timeout_err(
                                    Error::Transfer(format!("pg read: {e}")),
                                    source_deadline,
                                ));
                            }
                        }
                        FramedPush::Control => match race_ws(&spans, ws_cancel.as_ref(), ws.co_control()).await? {
                            Ok(true) => break 'copy,
                            Ok(false) => {}
                            Err(e) => {
                                return Err(crate::read::map_source_timeout_err(
                                    Error::Transfer(format!("pg read: {e}")),
                                    source_deadline,
                                ));
                            }
                        },
                        FramedPush::Straddle(mut left) => {
                            // Cross-message element (legal, never observed
                            // from Postgres): ship the rest of this stream's
                            // payload bytes through the plain buffered path.
                            let mut straddle_strip = if matches!(mode, PgReadMode::FrameStrip) {
                                if !strip_started {
                                    out.reserve(chunk + 64 * 1024);
                                    crate::wire::pgcopy::header(&mut out);
                                    strip_started = true;
                                }
                                let mut s = SpanStrip::new();
                                // The span's PGCOPY header was already consumed by send_framed!
                                s.skip_header_for_straddle();
                                Some(s)
                            } else {
                                None
                            };
                            loop {
                                while left > 0 {
                                    if ws.co_window().is_empty() {
                                        if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.co_refill()).await? {
                                            return Err(Error::Transfer(format!("pg read: {e}")));
                                        }
                                    }
                                    let take = ws.co_window().len().min(left);
                                    if let Some(st) = straddle_strip.as_mut() {
                                        st.push(&ws.co_window()[..take], &mut out)?;
                                        ws.co_advance(take);
                                        left -= take;
                                        if out.len() >= chunk {
                                            let fresh = pipe
                                                .reclaim()
                                                .unwrap_or_else(|| Vec::with_capacity(chunk + 64 * 1024));
                                            let full = std::mem::replace(&mut out, fresh);
                                            pipe.send(full).await?;
                                        }
                                    } else {
                                        piece.clear();
                                        piece.extend_from_slice(&ws.co_window()[..take]);
                                        ws.co_advance(take);
                                        left -= take;
                                        let fresh = pipe.reclaim().unwrap_or_default();
                                        let full = std::mem::replace(&mut piece, fresh);
                                        pipe.send(full).await?;
                                    }
                                }
                                while ws.co_window().len() < 5 {
                                    if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.co_refill()).await? {
                                        return Err(Error::Transfer(format!("pg read: {e}")));
                                    }
                                }
                                let w = ws.co_window();
                                if w[0] != b'd' {
                                    match race_ws(&spans, ws_cancel.as_ref(), ws.co_control()).await? {
                                        Ok(true) => break 'copy,
                                        Ok(false) => continue,
                                        Err(e) => {
                                            return Err(Error::Transfer(format!("pg read: {e}")))
                                        }
                                    }
                                }
                                let len = u32::from_be_bytes(w[1..5].try_into().unwrap()) as usize;
                                if len < 4 {
                                    return Err(Error::Transfer(
                                        "copy_out: bad message length".into(),
                                    ));
                                }
                                ws.co_advance(5);
                                left = len - 4;
                            }
                        }
                    }
                }
            } else if matches!(mode, PgReadMode::FrameRaw) {
                // Verbatim spans: each filled piece ships as-is (the Arrow
                // builder walks the framing itself); truncation is caught by
                // the builder's finish(). No strip, no `out` — zero recopy.
                loop {
                    match race_ws(&spans, ws_cancel.as_ref(), ws.copy_out_next(&mut piece, 256 << 10)).await? {
                        Ok(true) => {}
                        Ok(false) => break,
                        Err(e) => return Err(Error::Transfer(format!("pg read: {e}"))),
                    }
                    let fresh = pipe.reclaim().unwrap_or_default();
                    let full = std::mem::replace(&mut piece, fresh);
                    pipe.send(full).await?;
                }
            } else {
                if matches!(mode, PgReadMode::FrameStrip) && !strip_started {
            out.reserve(chunk + 64 * 1024);
            crate::wire::pgcopy::header(&mut out);
            strip_started = true;
        }
        let mut state = match &mode {
                    PgReadMode::Transcode(cols) => SpanState::Rb(Transcoder::new(cols.clone())),
                    PgReadMode::MyTsv(cols) => SpanState::My(PgToMyTsv::new(cols.clone())),
                    _ => SpanState::Strip(SpanStrip::new()),
                };
                loop {
                    match race_ws(&spans, ws_cancel.as_ref(), ws.copy_out_next(&mut piece, 256 << 10)).await? {
                        Ok(true) => {}
                        Ok(false) => break,
                        Err(e) => return Err(Error::Transfer(format!("pg read: {e}"))),
                    }
                    state.push(&piece, &mut out)?;
                    if out.len() >= chunk {
                        let fresh = pipe
                            .reclaim()
                            .unwrap_or_else(|| Vec::with_capacity(chunk + 64 * 1024));
                        let full = std::mem::replace(&mut out, fresh);
                        pipe.send(full).await?;
                    }
                }
                if !state.finished() {
                    return Err(Error::Transfer("pg binary COPY ended mid-stream".into()));
                }
            }
            if let Some(ref guard) = rel_guard {
                if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), verify_pg_copy_guard_ws(ws, guard)).await? {
                    let _ = ws.simple_query("ROLLBACK").await;
                    return Err(e);
                }
            }
            if need_tx {
                if let Err(e) = race_ws(&spans, ws_cancel.as_ref(), ws.simple_query("COMMIT")).await? {
                    return Err(crate::read::map_source_timeout_err(
                        Error::Transfer(format!("COMMIT: {e}")),
                        source_deadline,
                    ));
                }
            }
            continue;
        }
        // With a pinned snapshot (or a B225 source deadline) each span runs on a
        // dedicated connection inside a read-only transaction (with optional
        // SET TRANSACTION SNAPSHOT and transaction-local statement_timeout).
        let mut pinned_conn = if need_tx {
            let conn = race_spans(&spans, acquire_waiting(&pool, &url, "pin acquire", report_wait)).await??;
            let mut tx = PgPooledTx::new(conn);
            let pin = async {
                use sqlx::Executor as _;
                if let Some(snap) = &snapshot {
                    tx.conn_mut()
                        .execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                        .await?;
                    tx.conn_mut()
                        .execute(
                            format!("SET TRANSACTION SNAPSHOT '{}'", snap.replace('\'', "''")).as_str(),
                        )
                        .await?;
                } else {
                    tx.conn_mut().execute("BEGIN READ ONLY").await?;
                }
                if let Some(ms) = rem_timeout_ms {
                    tx.conn_mut().execute(pg_local_timeout_sql(ms).as_str()).await?;
                }
                Ok::<_, sqlx::Error>(())
            };
            if let Err(e) = race_spans(&spans, pin).await? {
                tx.rollback().await;
                if snapshot.is_some() {
                    return Err(Error::Transfer(format!(
                        "SET TRANSACTION SNAPSHOT: {e} — the session that exported it \
                             (a CDC slot's walsender, or a parallel read's snapshot holder) \
                             has ended; a server timeout or a terminated backend ends it"
                    )));
                }
                return Err(crate::read::map_source_timeout_err(
                    Error::Transfer(format!("pg begin read tx: {e}")),
                    source_deadline,
                ));
            }
            Some(tx)
        } else {
            None
        };
        let mut plain_conn = match &pinned_conn {
            Some(_) => None,
            None => Some(race_spans(&spans, acquire_waiting(&pool, &url, "read", report_wait)).await??),
        };
        let copy_res: Result<()> = 'copy_sqlx: {
            let pg_conn: &mut sqlx::PgConnection = match (&mut pinned_conn, &mut plain_conn) {
                (Some(tx), _) => tx.conn_mut(),
                (None, Some(conn)) => &mut **conn,
                (None, None) => unreachable!("one connection is held"),
            };
            let mut stream = match race_spans(&spans, pg_conn.copy_out_raw(&sql)).await {
                Ok(Ok(s)) => s,
                Err(e) => break 'copy_sqlx Err(e),
                Ok(Err(e)) => {
                    break 'copy_sqlx Err(crate::read::map_source_timeout_err(
                        Error::Transfer(format!("COPY OUT: {e}")),
                        source_deadline,
                    ));
                }
            };
            if matches!(mode, PgReadMode::FrameStrip) && !strip_started {
                out.reserve(chunk + 64 * 1024);
                crate::wire::pgcopy::header(&mut out);
                strip_started = true;
            }
            let mut state = match &mode {
                PgReadMode::Transcode(cols) => SpanState::Rb(Transcoder::new(cols.clone())),
                PgReadMode::MyTsv(cols) => SpanState::My(PgToMyTsv::new(cols.clone())),
                PgReadMode::FrameStrip => SpanState::Strip(SpanStrip::new()),
                // Verbatim passthrough keeps each span's framing — exactly what
                // the multi-span Arrow builder wants from the fallback plane too.
                PgReadMode::FrameRaw => SpanState::Raw,
                PgReadMode::Text => SpanState::Raw,
            };
            loop {
                let piece = match race_spans(&spans, stream.try_next()).await {
                    Ok(Ok(Some(b))) => b,
                    Ok(Ok(None)) => break,
                    Err(e) => break 'copy_sqlx Err(e),
                    Ok(Err(e)) => {
                        break 'copy_sqlx Err(crate::read::map_source_timeout_err(
                            Error::Transfer(format!("pg read: {e}")),
                            source_deadline,
                        ));
                    }
                };
                if let Err(e) = state.push(&piece, &mut out) {
                    break 'copy_sqlx Err(e);
                }
                // mem::replace (not take): take leaves capacity 0 and the next chunk pays
                // ~1 extra full copy in geometric regrowth. A loader that finishes with
                // its buffers hands them back — at steady state this loop allocates
                // nothing (the fresh 4 MiB Vec per chunk was 99.9% of allocator traffic).
                if out.len() >= chunk {
                    let fresh = pipe
                        .reclaim()
                        .unwrap_or_else(|| Vec::with_capacity(chunk + 64 * 1024));
                    let full = std::mem::replace(&mut out, fresh);
                    if let Err(e) = pipe.send(full).await {
                        break 'copy_sqlx Err(e);
                    }
                }
            }
            if !state.finished() {
                break 'copy_sqlx Err(Error::Transfer("pg binary COPY ended mid-stream".into()));
            }
            Ok(())
        };
        if let Err(e) = copy_res {
            if spans.is_cancelled() {
                if let Some(mut c) = plain_conn { c.close_on_drop(); }
                drop(pinned_conn);
                return Err(e);
            }
            if let Some(tx) = pinned_conn { tx.rollback().await; }
            return Err(e);
        }
        if let Some(mut tx) = pinned_conn {
            if let Some(ref guard) = rel_guard {
                if let Err(e) = race_spans(&spans, verify_pg_copy_guard_sqlx(tx.conn_mut(), guard)).await? {
                    tx.rollback().await;
                    return Err(e);
                }
            }
            let _ = race_spans(&spans, tx.commit()).await?;
        }
    }
    if spans.is_cancelled() {
        return Err(spans.cancel_error());
    }
    if strip_started {
        crate::wire::pgcopy::trailer(&mut out);
    }
    if !out.is_empty() {
        pipe.send(out).await?;
    }
    if read_lane {
        if let Some(ws) = raw {
            ws.return_read_pooled(&url);
        }
    }
    Ok(Rows::FromLoader)
}

#[cfg(test)]
mod tests {
    /// Round I (B): a read without a delta (replace, bootstrap, read())
    /// never splits by int-PK ranges (each such span was a full-heap seq
    /// scan on a large table); a delta still does. RED on 0.68.0: the int
    /// branch ran whenever the cursor was an int.
    /// The span (index) holding cursor value `v` (`None` = NULL), by the
    /// spans' own bounds; ISO dates/timestamps of one format compare as text.
    fn holders(spans: &[super::ValueSpan], v: Option<&str>) -> Vec<usize> {
        spans
            .iter()
            .enumerate()
            .filter(|(_, s)| match v {
                None => s.nulls,
                Some(v) => s.lo.is_none_or(|lo| v >= lo) && s.hi.is_none_or(|hi| v < hi),
            })
            .map(|(k, _)| k)
            .collect()
    }

    /// S1: every value, a value equal to a cut point included, lands in
    /// exactly one span; a NULL cursor only in the last (nullable column);
    /// one distinct value (min == max, all cuts equal) is read once.
    #[test]
    fn value_spans_cover_each_value_once_ties_nulls_and_one_value() {
        let c = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let cuts = c(&["2020-01-02", "2020-01-03", "2020-01-04"]);
        let sp = super::value_spans(&cuts, true);
        assert_eq!(sp.len(), 4);
        for v in ["2019-12-31", "2020-01-02", "2020-01-02 00:00:01", "2020-01-03", "2020-01-04", "2030-01-01"] {
            assert_eq!(holders(&sp, Some(v)).len(), 1, "value {v} must be in exactly one span");
        }
        assert_eq!(holders(&sp, Some("2020-01-03")), vec![2], "a tie on a cut starts the next span");
        assert_eq!(holders(&sp, None), vec![3], "NULL rides the last span");
        assert!(holders(&super::value_spans(&cuts, false), None).is_empty());
        // min == max: every cut is that value; it is read once, by the last span.
        let one = c(&["2020-01-05", "2020-01-05", "2020-01-05"]);
        let sp = super::value_spans(&one, false);
        assert_eq!(holders(&sp, Some("2020-01-05")), vec![3]);
        assert_eq!(holders(&sp, Some("2020-01-04")), vec![0]);
        // The rendered SQL keeps the same half-open bounds.
        let sql = |s: &super::ValueSpan| super::value_span_sql("\"ts\"", "date", s);
        let sp = super::value_spans(&cuts, true);
        assert_eq!(sql(&sp[0]), "\"ts\" < '2020-01-02'::date");
        assert_eq!(sql(&sp[1]), "\"ts\" >= '2020-01-02'::date AND \"ts\" < '2020-01-03'::date");
        assert_eq!(sql(&sp[3]), "((\"ts\" >= '2020-01-04'::date) OR \"ts\" IS NULL)");
        assert_eq!(super::value_span_sql("x", "date", &super::ValueSpan { lo: Some("it's"), hi: None, nulls: false }),
            "x >= 'it''s'::date");
    }

    #[test]
    fn a_full_transfer_splits_by_ctid_not_by_int_ranges() {
        assert!(!super::int_range_spans(false), "replace, bootstrap and read() take ctid spans");
        assert!(super::int_range_spans(true), "a delta keeps int ranges");
    }

    use super::*;
    /// Build one binary-COPY stream: header (+ext), tuples, trailer.
    fn copy_stream(ext: &[u8], tuples: &[u8]) -> Vec<u8> {
        let mut v = b"PGCOPY\n\xff\r\n\0".to_vec();
        v.extend(0u32.to_be_bytes());
        v.extend((ext.len() as u32).to_be_bytes());
        v.extend_from_slice(ext);
        v.extend_from_slice(tuples);
        v.extend((-1i16).to_be_bytes());
        v
    }

    #[test]
    fn span_strip_removes_framing_at_any_chunking() {
        // Two spans (the second with a header extension area), pathological chunk
        // sizes — the stripped output must be exactly the concatenated tuple bytes.
        let t1 = [0u8, 1, 0xFF, 0xFF, 7, 8]; // tuple bytes may contain FF FF
        let t2 = [9u8, 10, 11];
        for chunk_size in 1..=7 {
            let mut out = Vec::new();
            for (ext, tuples) in [(&b""[..], &t1[..]), (&b"xtra"[..], &t2[..])] {
                let stream = copy_stream(ext, tuples);
                let mut strip = SpanStrip::new();
                for c in stream.chunks(chunk_size) {
                    strip.push(c, &mut out).unwrap();
                }
                assert!(strip.finished(), "chunk_size={chunk_size}");
            }
            assert_eq!(out, [&t1[..], &t2[..]].concat(), "chunk_size={chunk_size}");
        }
        // Truncated stream (no trailer) must NOT report finished.
        let mut strip = SpanStrip::new();
        let mut out = Vec::new();
        let full = copy_stream(b"", &t1);
        strip.push(&full[..full.len() - 1], &mut out).unwrap();
        assert!(!strip.finished());
        // Bad signature is rejected.
        let mut strip = SpanStrip::new();
        assert!(strip
            .push(b"NOTPGCOPY\0\0\0\0\0\0\0\0\0\0", &mut Vec::new())
            .is_err());
    }

    /// B220: Verify `PG_PROBE_CACHE` invalidates immediately (without process restart) on
    /// `RENAME COLUMN`, `DROP COLUMN`, `ALTER COLUMN TYPE` (INT->BIGINT with 5000000000,
    /// VARCHAR widening), `SET/DROP NOT NULL`, and `ADD/DROP PRIMARY KEY`, AND verify
    /// Full load (`Mode::Replace`) to Postgres, ClickHouse, and MySQL plus single-table
    /// Resync (`Mode::LogBased`) to ClickHouse and MySQL succeed without restarting!
    #[tokio::test]
    #[ignore]
    async fn real_db_b220_pg_probe_cache_invalidates_on_rename_drop_widen_and_full_load() {
        use crate::{Mode, TransferOptions};
        use sqlx::Row;

        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let ch_dsn_base = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");

        let tag = std::process::id();
        let tbl = format!("b220_src_{tag}");
        let dst_pg_tbl = format!("b220_dst_pg_{tag}");
        let dst_ch_db = format!("b220_ch_{tag}");
        let ch_dsn = format!("{}/{dst_ch_db}", ch_dsn_base.rsplit_once('/').unwrap().0);

        let ch_http_base = ch_dsn_base
            .replace("clickhouse://", "http://")
            .rsplit_once('/')
            .unwrap()
            .0
            .to_string();
        let (ch_user, ch_pass, ch_hp) = {
            let s = ch_http_base.strip_prefix("http://").unwrap();
            if let Some((creds, hp)) = s.split_once('@') {
                let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
                (u.to_string(), p.to_string(), hp.to_string())
            } else {
                ("default".to_string(), String::new(), s.to_string())
            }
        };
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .unwrap();
        let ch_q = |db: &str, sql: &str| {
            let http = http.clone();
            let url = format!("http://{ch_hp}/?database={db}");
            let u = ch_user.clone();
            let p = ch_pass.clone();
            let sql = sql.to_string();
            async move {
                let mut req = http.post(&url).body(sql);
                if !u.is_empty() {
                    req = req.basic_auth(u, Some(p));
                }
                let resp = req.send().await.expect("CH HTTP");
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                assert!(st.is_success(), "CH HTTP {st}: {body}");
                body
            }
        };

        let pg_pool = sqlx::PgPool::connect(&pg_dsn).await.expect("connect PG");
        let my_pool = sqlx::MySqlPool::connect(&my_dsn).await.expect("connect MySQL");
        ch_q("default", &format!("DROP DATABASE IF EXISTS `{dst_ch_db}`")).await;
        ch_q("default", &format!("CREATE DATABASE `{dst_ch_db}`")).await;

        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{dst_pg_tbl}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{tbl}\" (id INT PRIMARY KEY, nama VARCHAR(8) NOT NULL, amt INT, note TEXT)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO public.\"{tbl}\" VALUES (1, 'alice', 100, 'n1'), (2, 'bob', 200, 'n2')"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();

        let src = PgSource::connect(&pg_dsn, 2).await.unwrap();
        let p0 = src.probe(&format!("public.{tbl}")).await.unwrap();
        assert_eq!(
            p0.cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "nama", "amt", "note"]
        );
        assert!(!p0.cols[1].nullable);
        assert_eq!(p0.cols[2].udt, "int4");

        // Initial Full load (`Mode::Replace`) to PG, CH, MySQL (primes `PG_PROBE_CACHE`!)
        let mut opt_pg = TransferOptions::default();
        opt_pg.mode = Mode::Replace;
        opt_pg.dest_table = Some(format!("public.{dst_pg_tbl}"));
        Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{tbl}"), &opt_pg))
            .await
            .unwrap();

        let mut opt_ch = TransferOptions::default();
        opt_ch.mode = Mode::Replace;
        opt_ch.dest_table = Some(tbl.clone());
        Box::pin(crate::transfer(&pg_dsn, &ch_dsn, &format!("public.{tbl}"), &opt_ch))
            .await
            .unwrap();

        let mut opt_my = TransferOptions::default();
        opt_my.mode = Mode::Replace;
        opt_my.dest_table = Some(tbl.clone());
        Box::pin(crate::transfer(&pg_dsn, &my_dsn, &format!("public.{tbl}"), &opt_my))
            .await
            .unwrap();

        // 1) RENAME COLUMN `nama` -> `full_name` (NO restart!)
        sqlx::query(&format!("ALTER TABLE public.\"{tbl}\" RENAME COLUMN nama TO full_name"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let p1 = src.probe(&format!("public.{tbl}")).await.unwrap();
        assert_eq!(
            p1.cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "full_name", "amt", "note"],
            "PG_PROBE_CACHE missed RENAME COLUMN!"
        );
        for (dst, opt, tag_d) in [(&pg_dsn, &opt_pg, "pg"), (&ch_dsn, &opt_ch, "ch"), (&my_dsn, &opt_my, "my")] {
            Box::pin(crate::transfer(&pg_dsn, dst, &format!("public.{tbl}"), opt))
                .await
                .unwrap_or_else(|e| panic!("Full load to {tag_d} failed after RENAME COLUMN: {e}"));
        }
        let ch_r1 = ch_q(&dst_ch_db, &format!("SELECT id, full_name FROM `{dst_ch_db}`.`{tbl}` ORDER BY id FORMAT TabSeparatedRaw")).await;
        assert_eq!(ch_r1.trim(), "1\talice\n2\tbob", "CH missing values under renamed col: {ch_r1:?}");
        let my_r1: Vec<(i32, String)> = sqlx::query_as(&format!("SELECT id, full_name FROM `{tbl}` ORDER BY id"))
            .fetch_all(&my_pool)
            .await
            .unwrap();
        assert_eq!(my_r1, vec![(1, "alice".into()), (2, "bob".into())]);

        // 2) DROP COLUMN `note` (NO restart!)
        sqlx::query(&format!("ALTER TABLE public.\"{tbl}\" DROP COLUMN note"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let p2 = src.probe(&format!("public.{tbl}")).await.unwrap();
        assert_eq!(
            p2.cols.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
            vec!["id", "full_name", "amt"],
            "PG_PROBE_CACHE missed DROP COLUMN!"
        );
        for (dst, opt, tag_d) in [(&pg_dsn, &opt_pg, "pg"), (&ch_dsn, &opt_ch, "ch"), (&my_dsn, &opt_my, "my")] {
            Box::pin(crate::transfer(&pg_dsn, dst, &format!("public.{tbl}"), opt))
                .await
                .unwrap_or_else(|e| panic!("Full load to {tag_d} failed after DROP COLUMN: {e}"));
        }

        // 3) Widen types: `amt INT -> BIGINT` (5000000000) & `full_name VARCHAR(8) -> VARCHAR(40)` + DROP NOT NULL (NO restart!)
        sqlx::query(&format!("ALTER TABLE public.\"{tbl}\" ALTER COLUMN amt TYPE BIGINT, ALTER COLUMN full_name TYPE VARCHAR(40), ALTER COLUMN full_name DROP NOT NULL"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{tbl}\" VALUES (3, 'much_longer_full_name_value', 5000000000)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let p3 = src.probe(&format!("public.{tbl}")).await.unwrap();
        assert_eq!(p3.cols[2].udt, "int8", "PG_PROBE_CACHE missed INT->BIGINT!");
        assert!(p3.cols[1].nullable, "PG_PROBE_CACHE missed DROP NOT NULL!");
        for (dst, opt, tag_d) in [(&pg_dsn, &opt_pg, "pg"), (&ch_dsn, &opt_ch, "ch"), (&my_dsn, &opt_my, "my")] {
            Box::pin(crate::transfer(&pg_dsn, dst, &format!("public.{tbl}"), opt))
                .await
                .unwrap_or_else(|e| panic!("Full load to {tag_d} failed after type widening: {e}"));
        }
        let pg_r3: (i64, String) = sqlx::query_as(&format!("SELECT amt, full_name FROM public.\"{dst_pg_tbl}\" WHERE id = 3"))
            .fetch_one(&pg_pool)
            .await
            .unwrap();
        assert_eq!(pg_r3, (5_000_000_000, "much_longer_full_name_value".into()));
        let my_r3: (i64, String) = sqlx::query_as(&format!("SELECT amt, full_name FROM `{tbl}` WHERE id = 3"))
            .fetch_one(&my_pool)
            .await
            .unwrap();
        assert_eq!(my_r3, (5_000_000_000, "much_longer_full_name_value".into()));
        let ch_r3 = ch_q(&dst_ch_db, &format!("SELECT amt, full_name FROM `{dst_ch_db}`.`{tbl}` WHERE id = 3 FORMAT TabSeparatedRaw")).await;
        assert_eq!(ch_r3.trim(), "5000000000\tmuch_longer_full_name_value");

        // 4) CDC Resync after RENAME COLUMN (NO restart!): ClickHouse & MySQL both recover ALL rows!
        let cdc_tbl = format!("b220_cdc_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{cdc_tbl}\"")).execute(&pg_pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{cdc_tbl}\" (id INT PRIMARY KEY, nama TEXT)")).execute(&pg_pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{cdc_tbl}\" VALUES (1, 'one'), (2, 'two')")).execute(&pg_pool).await.unwrap();
        let mut opt_cdc_ch = TransferOptions::default();
        opt_cdc_ch.mode = Mode::LogBased;
        opt_cdc_ch.dest_table = Some(cdc_tbl.clone());
        let mut opt_cdc_my = TransferOptions::default();
        opt_cdc_my.mode = Mode::LogBased;
        opt_cdc_my.dest_table = Some(cdc_tbl.clone());

        Box::pin(crate::transfer(&pg_dsn, &ch_dsn, &format!("public.{cdc_tbl}"), &opt_cdc_ch)).await.unwrap();
        Box::pin(crate::transfer(&pg_dsn, &my_dsn, &format!("public.{cdc_tbl}"), &opt_cdc_my)).await.unwrap();

        // Rename `nama` -> `display_name` in PG, then single-table Resync (drop dest table + clear state) WITHOUT restart!
        sqlx::query(&format!("ALTER TABLE public.\"{cdc_tbl}\" RENAME COLUMN nama TO display_name")).execute(&pg_pool).await.unwrap();
        ch_q(&dst_ch_db, &format!("DROP TABLE IF EXISTS `{dst_ch_db}`.`{cdc_tbl}`")).await;
        ch_q(&dst_ch_db, &format!("ALTER TABLE `{dst_ch_db}`.`_apitap_state` DELETE WHERE dest_table = '{cdc_tbl}' SETTINGS mutations_sync = 1")).await;
        sqlx::query(&format!("DROP TABLE IF EXISTS `{cdc_tbl}`")).execute(&my_pool).await.unwrap();
        sqlx::query("DELETE FROM `_apitap_state` WHERE dest_table = ?").bind(&cdc_tbl).execute(&my_pool).await.unwrap();

        Box::pin(crate::transfer(&pg_dsn, &ch_dsn, &format!("public.{cdc_tbl}"), &opt_cdc_ch))
            .await
            .expect("CH CDC Resync after RENAME COLUMN must succeed without restart");
        Box::pin(crate::transfer(&pg_dsn, &my_dsn, &format!("public.{cdc_tbl}"), &opt_cdc_my))
            .await
            .expect("MySQL CDC Resync after RENAME COLUMN must succeed without restart");

        let ch_cdc = ch_q(&dst_ch_db, &format!("SELECT id, display_name FROM `{dst_ch_db}`.`{cdc_tbl}` ORDER BY id FORMAT TabSeparatedRaw")).await;
        assert_eq!(ch_cdc.trim(), "1\tone\n2\ttwo", "CH CDC Resync left NULLs under display_name: {ch_cdc:?}");
        let my_cdc: Vec<(i32, String)> = sqlx::query_as(&format!("SELECT id, display_name FROM `{cdc_tbl}` ORDER BY id"))
            .fetch_all(&my_pool)
            .await
            .unwrap();
        assert_eq!(my_cdc, vec![(1, "one".into()), (2, "two".into())]);

        // Cleanup
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\", public.\"{dst_pg_tbl}\", public.\"{cdc_tbl}\"")).execute(&pg_pool).await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`, `{cdc_tbl}`")).execute(&my_pool).await;
        let _ = ch_q("default", &format!("DROP DATABASE IF EXISTS `{dst_ch_db}`")).await;
        eprintln!("[b220] PASS: RENAME + DROP + WIDEN + NOT NULL + Full load (PG/CH/MySQL) + CDC Resync (CH/MySQL) without restart!");
    }

    #[test]
    fn b236_unit_decision_table_and_sql_builders() {
        let leaf = |oid, rfn, q: &str, bound: Option<&str>, attr: &str| PgRelFilenode {
            oid,
            relfilenode: rfn,
            qualified: q.to_string(),
            relpersistence: "p".to_string(),
            relam: 2,
            partbound: bound.map(str::to_string),
            attr_sig: attr.to_string(),
        };
        let snap = |root: Option<(i64, &str)>, leaves: Vec<PgRelFilenode>| PgRelSnapshot {
            root: root.map(|(o, k)| (o, k.to_string())),
            leaves,
            server_version_num: 160_000,
        };

        // URL param stripping keeps CDC bootstrap marker strictly separate from apitap.sql() snapshots.
        let (clean_sql, snap_sql, cdc_sql) =
            split_pg_internal_params("postgres://u:p@h/db?__apitap_snapshot=abc-1");
        assert_eq!(clean_sql, "postgres://u:p@h/db");
        assert_eq!(snap_sql.as_deref(), Some("abc-1"));
        assert_eq!(cdc_sql, None);
        let (clean_cdc, snap_cdc, cdc_true) = split_pg_internal_params(
            "postgres://u:p@h/db?sslmode=disable&__apitap_snapshot=abc-2&__apitap_cdc_truncate=1",
        );
        assert_eq!(clean_cdc, "postgres://u:p@h/db?sslmode=disable");
        assert_eq!(snap_cdc.as_deref(), Some("abc-2"));
        assert_eq!(cdc_true, Some(true));
        let (_, _, cdc_false) = split_pg_internal_params(
            "postgres://u:p@h/db?__apitap_snapshot=abc-3&__apitap_cdc_truncate=0",
        );
        assert_eq!(cdc_false, Some(false));

        // SQL builders quote mixed-case/special names via format('%I.%I', ...) and query partitions via parent.
        let before_part = snap(
            Some((100, "p")),
            vec![
                leaf(101, 101, "public.t_p1", Some("FOR VALUES FROM (1) TO (100)"), "1:id:23:-1:t:f:500"),
                leaf(102, 102, "public.t_p2", Some("FOR VALUES FROM (100) TO (200)"), "1:id:23:-1:t:f:500"),
            ],
        );
        // B255: PG < 12 skips `pg_partition_ancestors` (uses 1::int8) while preserving relfilenode + structure checks.
        let mut before_part_pg11 = before_part.clone();
        before_part_pg11.server_version_num = 110_022;
        let fast_pg11 = build_pg_fast_guard_sql("public", "t_part", &before_part_pg11);
        assert!(
            fast_pg11.contains("pg_relation_filenode(v.oid)::int8, 1::int8")
                && !fast_pg11.contains("pg_partition_ancestors")
                && !fast_pg11.contains("pg_get_partition_constraintdef"),
            "PG 11 guard SQL must skip pg_partition_ancestors and use 1::int8: {fast_pg11}"
        );
        let fast_pg12 = build_pg_fast_guard_sql("public", "t_part", &before_part);
        assert!(
            fast_pg12.contains("pg_partition_ancestors(v.oid)"),
            "PG 12+ guard SQL must keep pg_partition_ancestors: {fast_pg12}"
        );
        let fast_q = build_pg_fast_guard_sql("My.Schema", "Weird \"Table\"", &before_part);
        assert!(fast_q.contains("to_regclass(format('%I.%I', 'My.Schema', 'Weird \"Table\"'))"));
        assert!(fast_q.contains("pg_partition_ancestors(v.oid) a WHERE a = 100::oid"));
        assert!(!fast_q.contains("t_p1")); // to_regclass NEVER called on child partitions
        assert_eq!(
            build_pg_truncate_probe_sql("My.Schema", "Weird \"Table\"", 100, 102),
            "SELECT 1 FROM \"My.Schema\".\"Weird \"\"Table\"\"\" WHERE tableoid = 102::oid LIMIT 1"
        );
        // Classic INHERITS child (root_oid != leaf_oid) also uses WHERE tableoid, never ONLY!
        assert_eq!(
            build_pg_truncate_probe_sql("public", "parent_tbl", 200, 201),
            "SELECT 1 FROM \"public\".\"parent_tbl\" WHERE tableoid = 201::oid LIMIT 1"
        );
        // ONLY is used strictly when leaf_oid == root_oid.
        assert_eq!(
            build_pg_truncate_probe_sql("public", "orders", 200, 200),
            "SELECT 1 FROM ONLY \"public\".\"orders\" LIMIT 1"
        );

        // Fast check: unchanged -> Clean; root changed -> RootChanged; detached -> LeafDiffs.
        let obs_ok = vec![
            PgLeafFastObservation { oid: 101, cur_rfn: Some(101), attached_to_root: true },
            PgLeafFastObservation { oid: 102, cur_rfn: Some(102), attached_to_root: true },
        ];
        assert_eq!(detect_pg_fast_diff(&before_part, Some(100), &obs_ok), PgFastCheck::Clean);
        assert_eq!(
            detect_pg_fast_diff(&before_part, Some(999), &obs_ok),
            PgFastCheck::RootChanged(Some(999))
        );
        let obs_detached = vec![
            PgLeafFastObservation { oid: 101, cur_rfn: Some(101), attached_to_root: false },
            PgLeafFastObservation { oid: 102, cur_rfn: Some(102), attached_to_root: true },
        ];
        let diffs_det = match detect_pg_fast_diff(&before_part, Some(100), &obs_detached) {
            PgFastCheck::LeafDiffs(d) => d,
            other => panic!("expected LeafDiffs for detached partition, got {other:?}"),
        };

        // Row 4: Partition dropped/detached WITHOUT replacement sharing the same bound -> Allow (both Full load & CDC).
        let live_dropped = snap(
            Some((100, "p")),
            vec![leaf(102, 102, "public.t_p2", Some("FOR VALUES FROM (100) TO (200)"), "1:id:23:-1:t:f:500")],
        );
        assert_eq!(
            evaluate_pg_copy_diff("public.t", &before_part, &live_dropped, &diffs_det, None),
            PgDiffVerdict::Allow
        );
        assert_eq!(
            evaluate_pg_copy_diff("public.t", &before_part, &live_dropped, &diffs_det, Some(true)),
            PgDiffVerdict::Allow
        );

        // Row 5: Partition dropped/detached AND new partition has SAME relpartbound -> Refuse (both Full load & CDC).
        let live_swapped = snap(
            Some((100, "p")),
            vec![
                leaf(102, 102, "public.t_p2", Some("FOR VALUES FROM (100) TO (200)"), "1:id:23:-1:t:f:500"),
                leaf(199, 199, "public.t_p1_new", Some("FOR VALUES FROM (1) TO (100)"), "1:id:23:-1:t:f:500"),
            ],
        );
        for mode in [None, Some(true)] {
            match evaluate_pg_copy_diff("public.t", &before_part, &live_swapped, &diffs_det, mode) {
                PgDiffVerdict::Refuse(m) => {
                    assert!(m.contains("same bounds") && m.contains(B236_RETRY_TAIL), "msg={m}");
                    assert!(!m.contains("partial copy") && !m.contains("re-run to retry"), "msg={m}");
                }
                other => panic!("expected Refuse for same-bound partition swap, got {other:?}"),
            }
        }

        // Row 2: relfilenode changed + structure/xmin/dropped-col/relpersistence/relam changed -> Refuse (Full load & CDC).
        let before_reg = snap(
            Some((200, "r")),
            vec![leaf(200, 200, "public.orders", None, "1:id:23:-1:t:f:500|2:v:23:-1:f:f:500")],
        );
        let diff_rfn = vec![PgLeafFastObservation { oid: 200, cur_rfn: Some(250), attached_to_root: true }];
        // (a) ALTER COLUMN TYPE USING (same type, different pg_attribute.xmin)
        let live_xmin = snap(
            Some((200, "r")),
            vec![leaf(200, 250, "public.orders", None, "1:id:23:-1:t:f:500|2:v:23:-1:f:f:501")],
        );
        // (b) Celah a: ADD COLUMN ... DEFAULT random(); DROP COLUMN (extra attisdropped=t row)
        let live_dropped_col = snap(
            Some((200, "r")),
            vec![leaf(200, 250, "public.orders", None, "1:id:23:-1:t:f:500|2:v:23:-1:f:f:500|3:..pg.dropped.3..:0:-1:f:t:502")],
        );
        // (c) relpersistence changed
        let mut live_unlogged = before_reg.clone();
        live_unlogged.leaves[0].relfilenode = 250;
        live_unlogged.leaves[0].relpersistence = "u".to_string();
        for live_case in [&live_xmin, &live_dropped_col, &live_unlogged] {
            for mode in [None, Some(true)] {
                match evaluate_pg_copy_diff("public.orders", &before_reg, live_case, &diff_rfn, mode) {
                    PgDiffVerdict::Refuse(m) => {
                        assert!(m.contains("structure or storage changed") && m.contains(B236_RETRY_TAIL), "msg={m}");
                    }
                    other => panic!("expected Refuse for structure/storage change, got {other:?}"),
                }
            }
        }

        // Row 3: relfilenode changed, structure unchanged ->
        //   Full load/Append (None): Refuse
        //   CDC pubtruncate=false (Some(false)): Refuse
        //   CDC pubtruncate=true (Some(true)): NeedTruncateEmptyProbe
        let live_same_struct = snap(
            Some((200, "r")),
            vec![leaf(200, 250, "public.orders", None, "1:id:23:-1:t:f:500|2:v:23:-1:f:f:500")],
        );
        assert!(matches!(
            evaluate_pg_copy_diff("public.orders", &before_reg, &live_same_struct, &diff_rfn, None),
            PgDiffVerdict::Refuse(_)
        ));
        assert!(matches!(
            evaluate_pg_copy_diff("public.orders", &before_reg, &live_same_struct, &diff_rfn, Some(false)),
            PgDiffVerdict::Refuse(_)
        ));
        assert_eq!(
            evaluate_pg_copy_diff("public.orders", &before_reg, &live_same_struct, &diff_rfn, Some(true)),
            PgDiffVerdict::NeedTruncateEmptyProbe(vec![(200, "public.orders".to_string(), 200, 250)])
        );

        // View with same OID -> Clean.
        let view = snap(Some((300, "v")), vec![]);
        assert_eq!(detect_pg_fast_diff(&view, Some(300), &[]), PgFastCheck::Clean);
    }

    #[tokio::test]
    #[ignore = "requires live Postgres 16 (TEST_PG_DSN)"]
    async fn b236_real_db_relfilenode_guard() {
        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let pg_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(8)
            .connect(&pg_dsn)
            .await
            .unwrap();
        let tag = format!(
            "{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
                % 100_000
        );
        let t_src = format!("b236_src_{tag}");
        let t_dst = format!("b236_dst_{tag}");
        let t_part = format!("b236_part_{tag}");
        let t_part_dst = format!("b236_part_dst_{tag}");
        let v_src = format!("b236_view_{tag}");
        let v_dst = format!("b236_view_dst_{tag}");
        let mv_src = format!("b236_mv_{tag}");
        let mv_dst = format!("b236_mv_dst_{tag}");
        let weird_tbl = format!("Weird Table {tag}");
        let weird_dst = format!("b236_weird_dst_{tag}");

        let setup_table = |name: String| {
            let pool = pg_pool.clone();
            async move {
                sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{name}\""))
                    .execute(&pool)
                    .await
                    .unwrap();
                sqlx::query(&format!(
                    "CREATE TABLE public.\"{name}\" (id INT PRIMARY KEY, v INT)"
                ))
                .execute(&pool)
                .await
                .unwrap();
                sqlx::query(&format!(
                    "INSERT INTO public.\"{name}\" SELECT g, g * 10 FROM generate_series(1, 500) g"
                ))
                .execute(&pool)
                .await
                .unwrap();
            }
        };

        // 1) Pre-populate destination with 500 rows; verify ALTER TYPE, ALTER TYPE USING,
        //    ADD COLUMN DEFAULT random() + DROP COLUMN (celah a), VACUUM FULL, CLUSTER,
        //    and TRUNCATE on Full load ALL fail loudly with B236_RETRY_TAIL and leave
        //    destination intact.
        setup_table(t_src.clone()).await;
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_dst}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        let mut opt = crate::TransferOptions::default();
        opt.mode = crate::Mode::Replace;
        opt.dest_table = Some(t_dst.clone());
        Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{t_src}"), &opt))
            .await
            .expect("initial clean full load must succeed");

        let sep = if pg_dsn.contains('?') { '&' } else { '?' };
        for (label, ddl) in [
            (
                "ALTER COLUMN TYPE",
                format!("ALTER TABLE public.\"{t_src}\" ALTER COLUMN v TYPE BIGINT"),
            ),
            (
                "ALTER COLUMN TYPE USING (same type)",
                format!("ALTER TABLE public.\"{t_src}\" ALTER COLUMN v TYPE BIGINT USING v + 1"),
            ),
            (
                "ADD DEFAULT random() + DROP (celah a)",
                format!("ALTER TABLE public.\"{t_src}\" ADD COLUMN z float8 DEFAULT random(); ALTER TABLE public.\"{t_src}\" DROP COLUMN z"),
            ),
            ("VACUUM FULL", format!("VACUUM FULL public.\"{t_src}\"")),
            ("CLUSTER", format!("CLUSTER public.\"{t_src}\" USING \"{t_src}_pkey\"")),
            ("TRUNCATE (Full load)", format!("TRUNCATE TABLE public.\"{t_src}\"")),
        ] {
            let (snap, holder) = export_snapshot(&pg_pool).await.unwrap();
            for stmt in ddl.split(';') {
                let s = stmt.trim();
                if !s.is_empty() {
                    sqlx::query(s).execute(&pg_pool).await.unwrap();
                }
            }
            let pinned = format!("{pg_dsn}{sep}__apitap_snapshot={snap}");
            let res = Box::pin(crate::transfer(
                &pinned,
                &pg_dsn,
                &format!("public.{t_src}"),
                &opt,
            ))
            .await;
            {
                use sqlx::Connection as _;
                let _ = holder.close().await;
            }
            let err = res
                .expect_err(&format!("{label} between snapshot and copy MUST be refused"))
                .to_string();
            assert!(err.contains(B236_RETRY_TAIL), "{label}: missing retry tail: {err}");
            assert!(
                !err.contains("partial copy") && !err.contains("re-run to retry"),
                "{label}: forbidden legacy wording in err: {err}"
            );
            let dst_cnt: (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM public.\"{t_dst}\""))
                .fetch_one(&pg_pool)
                .await
                .unwrap();
            assert_eq!(dst_cnt.0, 500, "{label}: old destination table must stay intact");
            eprintln!("[b236] PASS 1 ({label}): refused cleanly, destination intact (500 rows)");
        }

        // 2) CDC initial copy rules (__apitap_cdc_truncate=1 vs 0):
        //    - TRUNCATE + re-insert with pubtruncate=1 -> MUST PASS!
        //    - TRUNCATE with pubtruncate=0 -> MUST REFUSE!
        //    - VACUUM FULL with pubtruncate=1 -> MUST REFUSE (probe sees rows)!
        //    - CLUSTER with pubtruncate=1 -> MUST REFUSE (probe sees rows)!
        //    - ADD COLUMN DEFAULT random() + DROP COLUMN with pubtruncate=1 -> MUST REFUSE (celah a)!
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_src}\" SELECT g, g * 10 FROM generate_series(1, 600) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        // 2a: CDC pubtruncate=1 + TRUNCATE + re-insert -> PASS
        {
            let (snap, holder) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("TRUNCATE TABLE public.\"{t_src}\"")).execute(&pg_pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO public.\"{t_src}\" SELECT g, g FROM generate_series(1, 50) g"))
                .execute(&pg_pool)
                .await
                .unwrap();
            let pinned = format!("{pg_dsn}{sep}__apitap_snapshot={snap}&__apitap_cdc_truncate=1");
            Box::pin(crate::transfer(&pinned, &pg_dsn, &format!("public.{t_src}"), &opt))
                .await
                .expect("CDC initial copy with pubtruncate=1 must allow TRUNCATE");
            {
                use sqlx::Connection as _;
                let _ = holder.close().await;
            }
            eprintln!("[b236] PASS 2a: CDC initial copy (pubtruncate=1) allowed TRUNCATE cleanly");
        }
        // 2b: CDC pubtruncate=0 + TRUNCATE -> REFUSE
        {
            let (snap, holder) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("TRUNCATE TABLE public.\"{t_src}\"")).execute(&pg_pool).await.unwrap();
            let pinned = format!("{pg_dsn}{sep}__apitap_snapshot={snap}&__apitap_cdc_truncate=0");
            let err = Box::pin(crate::transfer(&pinned, &pg_dsn, &format!("public.{t_src}"), &opt))
                .await
                .expect_err("CDC initial copy with pubtruncate=0 must refuse TRUNCATE")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder.close().await;
            }
            assert!(err.contains("does not publish TRUNCATE") && err.contains(B236_RETRY_TAIL), "err={err}");
            eprintln!("[b236] PASS 2b: CDC initial copy (pubtruncate=0) refused TRUNCATE");
        }
        // Repopulate for 2c/2d/2e
        sqlx::query(&format!("INSERT INTO public.\"{t_src}\" SELECT g, g FROM generate_series(1, 300) g"))
            .execute(&pg_pool)
            .await
            .unwrap();
        for (label, ddl) in [
            ("CDC VACUUM FULL", format!("VACUUM FULL public.\"{t_src}\"")),
            ("CDC CLUSTER", format!("CLUSTER public.\"{t_src}\" USING \"{t_src}_pkey\"")),
            (
                "CDC celah a (ADD DEFAULT random + DROP)",
                format!("ALTER TABLE public.\"{t_src}\" ADD COLUMN r2 float8 DEFAULT random(); ALTER TABLE public.\"{t_src}\" DROP COLUMN r2"),
            ),
        ] {
            let (snap, holder) = export_snapshot(&pg_pool).await.unwrap();
            for stmt in ddl.split(';') {
                let s = stmt.trim();
                if !s.is_empty() {
                    sqlx::query(s).execute(&pg_pool).await.unwrap();
                }
            }
            let pinned = format!("{pg_dsn}{sep}__apitap_snapshot={snap}&__apitap_cdc_truncate=1");
            let err = Box::pin(crate::transfer(&pinned, &pg_dsn, &format!("public.{t_src}"), &opt))
                .await
                .expect_err(&format!("{label} MUST be refused even with pubtruncate=1"))
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder.close().await;
            }
            assert!(err.contains(B236_RETRY_TAIL), "{label}: err={err}");
            eprintln!("[b236] PASS 2c ({label}): refused cleanly even with pubtruncate=1");
        }

        // 3) Partitioned table:
        //    (a) New partition added mid-copy -> PASS
        //    (b) Leaf partition VACUUM FULL -> REFUSE
        //    (c) Leaf partition detached WITHOUT replacement -> PASS (Lead Row 4)
        //    (d) Leaf partition detached WITH same-bound replacement -> REFUSE (Lead Row 5)
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_part}\", public.\"{t_part_dst}\" CASCADE"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{t_part}\" (id INT NOT NULL, v INT) PARTITION BY RANGE (id)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let p1 = format!("{t_part}_p1");
        let p2 = format!("{t_part}_p2");
        let p2_new = format!("{t_part}_p2_new");
        let p3 = format!("{t_part}_p3");
        sqlx::query(&format!(
            "CREATE TABLE public.\"{p1}\" PARTITION OF public.\"{t_part}\" FOR VALUES FROM (1) TO (100)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{p2}\" PARTITION OF public.\"{t_part}\" FOR VALUES FROM (100) TO (200)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_part}\" SELECT g, g FROM generate_series(1, 150) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let mut opt_p = crate::TransferOptions::default();
        opt_p.mode = crate::Mode::Replace;
        opt_p.dest_table = Some(t_part_dst.clone());

        // (3a) New partition p3 added -> PASS
        {
            let (snap_a, holder_a) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!(
                "CREATE TABLE public.\"{p3}\" PARTITION OF public.\"{t_part}\" FOR VALUES FROM (200) TO (300)"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();
            let pinned_a = format!("{pg_dsn}{sep}__apitap_snapshot={snap_a}");
            Box::pin(crate::transfer(&pinned_a, &pg_dsn, &format!("public.{t_part}"), &opt_p))
                .await
                .expect("adding a new partition mid-copy must NOT fail");
            {
                use sqlx::Connection as _;
                let _ = holder_a.close().await;
            }
            eprintln!("[b236] PASS 3a: new partition created mid-copy passed");
        }
        // (3b) Leaf partition VACUUM FULL -> REFUSE
        {
            let (snap_b, holder_b) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("VACUUM FULL public.\"{p2}\"")).execute(&pg_pool).await.unwrap();
            let pinned_b = format!("{pg_dsn}{sep}__apitap_snapshot={snap_b}");
            let err_b = Box::pin(crate::transfer(&pinned_b, &pg_dsn, &format!("public.{t_part}"), &opt_p))
                .await
                .expect_err("rewriting one leaf partition must be refused")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder_b.close().await;
            }
            assert!(err_b.contains(&p2) && err_b.contains(B236_RETRY_TAIL), "err={err_b}");
            eprintln!("[b236] PASS 3b: leaf partition VACUUM FULL refused cleanly");
        }
        // (3c) Leaf partition p1 detached WITHOUT same-bound replacement -> PASS
        {
            let (snap_c, holder_c) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE public.\"{t_part}\" DETACH PARTITION public.\"{p1}\""))
                .execute(&pg_pool)
                .await
                .unwrap();
            let pinned_c = format!("{pg_dsn}{sep}__apitap_snapshot={snap_c}");
            Box::pin(crate::transfer(&pinned_c, &pg_dsn, &format!("public.{t_part}"), &opt_p))
                .await
                .expect("detaching a partition without same-bound replacement must pass");
            {
                use sqlx::Connection as _;
                let _ = holder_c.close().await;
            }
            eprintln!("[b236] PASS 3c: partition detached without replacement passed");
        }
        // (3d) Leaf partition p2 detached AND replaced with same bound -> REFUSE
        {
            let (snap_d, holder_d) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE public.\"{t_part}\" DETACH PARTITION public.\"{p2}\""))
                .execute(&pg_pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE public.\"{p2_new}\" PARTITION OF public.\"{t_part}\" FOR VALUES FROM (100) TO (200)"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();
            let pinned_d = format!("{pg_dsn}{sep}__apitap_snapshot={snap_d}");
            let err_d = Box::pin(crate::transfer(&pinned_d, &pg_dsn, &format!("public.{t_part}"), &opt_p))
                .await
                .expect_err("swapping a partition with same bounds must be refused")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder_d.close().await;
            }
            assert!(err_d.contains(&p2) && err_d.contains("same bounds") && err_d.contains(B236_RETRY_TAIL), "err={err_d}");
            eprintln!("[b236] PASS 3d: same-bound partition swap refused cleanly");
        }

        // 4) Queued REFRESH MATERIALIZED VIEW while COPY holds AccessShareLock -> MUST PASS!
        //    (Proves pre-COMMIT check fixes QA's Tingkat 1 regression!)
        sqlx::query(&format!("DROP MATERIALIZED VIEW IF EXISTS public.\"{mv_src}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{mv_dst}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE MATERIALIZED VIEW public.\"{mv_src}\" AS SELECT g AS id, repeat('m', 100) AS txt FROM generate_series(1, 50000) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let pool_mv = pg_pool.clone();
        let mv_name = mv_src.clone();
        let refresh_task = tokio::spawn(async move {
            for _ in 0..3 {
                let _ = sqlx::query(&format!("REFRESH MATERIALIZED VIEW public.\"{mv_name}\""))
                    .execute(&pool_mv)
                    .await;
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        });
        let mut opt_mv = crate::TransferOptions::default();
        opt_mv.mode = crate::Mode::Replace;
        opt_mv.dest_table = Some(mv_dst.clone());
        // Give refresh_task a chance to queue behind COPY; a single-statement copy where
        // REFRESH queues behind COPY's AccessShareLock MUST pass pre-COMMIT verification!
        let mut mv_passed = false;
        for _ in 0..3 {
            if Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{mv_src}"), &opt_mv))
                .await
                .is_ok()
            {
                mv_passed = true;
                break;
            }
        }
        let _ = refresh_task.await;
        assert!(mv_passed, "REFRESH MATERIALIZED VIEW queued behind COPY must pass");
        eprintln!("[b236] PASS 4: REFRESH MATERIALIZED VIEW concurrent with COPY passed");

        // 5) Mixed-case / dot / space table name ("Weird.Table ...") + View + Absent-root + Empty-partitioned
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{weird_tbl}\", public.\"{weird_dst}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{weird_tbl}\" (id INT PRIMARY KEY, v INT)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{weird_tbl}\" VALUES (1, 10), (2, 20)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let mut opt_w = crate::TransferOptions::default();
        opt_w.mode = crate::Mode::Replace;
        opt_w.dest_table = Some(weird_dst.clone());
        Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{weird_tbl}"), &opt_w))
            .await
            .expect("table with uppercase and space must pass to_regclass(format('%I.%I'))");
        eprintln!("[b236] PASS 5: mixed-case / space table name passed");

        // RENAME swap before COPY -> MUST REFUSE!
        let weird_old = format!("b236_old_{tag}");
        {
            let (snap_r, holder_r) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE public.\"{weird_tbl}\" RENAME TO \"{weird_old}\""))
                .execute(&pg_pool)
                .await
                .unwrap();
            sqlx::query(&format!("CREATE TABLE public.\"{weird_tbl}\" (id INT PRIMARY KEY, v INT)"))
                .execute(&pg_pool)
                .await
                .unwrap();
            let pinned_r = format!("{pg_dsn}{sep}__apitap_snapshot={snap_r}");
            let err_r = Box::pin(crate::transfer(
                &pinned_r,
                &pg_dsn,
                &format!("public.{weird_tbl}"),
                &opt_w,
            ))
            .await
            .expect_err("RENAME swap between snapshot and COPY must be refused")
            .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder_r.close().await;
            }
            assert!(err_r.contains("dropped or replaced") && err_r.contains(B236_RETRY_TAIL), "err={err_r}");
            eprintln!("[b236] PASS 6: RENAME table swap refused cleanly");
        }

        // View copy -> PASS
        sqlx::query(&format!("DROP VIEW IF EXISTS public.\"{v_src}\"")).execute(&pg_pool).await.unwrap();
        sqlx::query(&format!("CREATE VIEW public.\"{v_src}\" AS SELECT id, v FROM public.\"{t_src}\" WHERE id <= 10"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let mut opt_v = crate::TransferOptions::default();
        opt_v.mode = crate::Mode::Replace;
        opt_v.dest_table = Some(v_dst.clone());
        Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{v_src}"), &opt_v))
            .await
            .expect("view copy must pass");

        // Absent at snapshot -> REFUSE
        let t_absent = format!("b236_absent_{tag}");
        let t_absent_dst = format!("b236_absent_dst_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_absent}\", public.\"{t_absent_dst}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        let (snap_abs, holder_abs) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_absent}\" (id INT PRIMARY KEY, v INT)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_absent}\" VALUES (1, 100)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let pinned_abs = format!("{pg_dsn}{sep}__apitap_snapshot={snap_abs}");
        let mut opt_abs = crate::TransferOptions::default();
        opt_abs.mode = crate::Mode::Replace;
        opt_abs.dest_table = Some(t_absent_dst.clone());
        let err_abs = Box::pin(crate::transfer(&pinned_abs, &pg_dsn, &format!("public.{t_absent}"), &opt_abs))
            .await
            .expect_err("table created after snapshot must be refused")
            .to_string();
        {
            use sqlx::Connection as _;
            let _ = holder_abs.close().await;
        }
        assert!(err_abs.contains("did not exist") && err_abs.contains(B236_RETRY_TAIL), "err={err_abs}");

        // Tight connection pool (max_conns = 1 held by COPY worker, live catalog check cannot acquire):
        // must time out cleanly in ~3s (NEVER deadlock!) and refuse with B236_RETRY_TAIL.
        {
            let tight_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&pg_dsn)
                .await
                .unwrap();
            let _hold_only_conn = tight_pool.acquire().await.unwrap();
            let before_snap = fetch_pg_relfilenodes(&pg_pool, "public", &t_src).await.unwrap();
            let guard = PgCopyRelGuard {
                pool: tight_pool,
                schema: "public".to_string(),
                table: t_src.clone(),
                table_label: format!("public.{t_src}"),
                before: before_snap.clone(),
                cdc_bootstrap_pubtruncate: None,
            };
            let fake_diff = vec![PgLeafFastObservation {
                oid: before_snap.leaves[0].oid,
                cur_rfn: Some(before_snap.leaves[0].relfilenode + 1),
                attached_to_root: true,
            }];
            let t0 = std::time::Instant::now();
            let err_tight = resolve_pg_leaf_diffs(&guard, &fake_diff)
                .await
                .expect_err("exhausted pool during live catalog check must time out and refuse")
                .to_string();
            let elapsed = t0.elapsed().as_secs_f64();
            assert!(elapsed < 6.0, "tight pool timeout took too long: {elapsed:.2}s");
            assert!(err_tight.contains(B236_RETRY_TAIL), "err={err_tight}");
            eprintln!("[b236] PASS 7: tight connection pool timed out cleanly in {elapsed:.2}s without deadlocking");
        }

        // PASS 8: DROP partition + ATTACH replacement with same bound BEFORE table's turn
        // (proves pg_get_expr(child.relpartbound, 0) decodes dropped partition bounds in snapshot!)
        let t_dp = format!("b236_dp_{tag}");
        let t_dp_c1 = format!("{t_dp}_c1");
        let t_dp_c2 = format!("{t_dp}_c2");
        let t_dp_c1_new = format!("{t_dp}_c1_new");
        let t_dp_dst = format!("{t_dp}_dst");
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_dp}\", public.\"{t_dp_c1_new}\", public.\"{t_dp_dst}\" CASCADE"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_dp}\" (id INT NOT NULL, v INT) PARTITION BY RANGE (id)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_dp_c1}\" PARTITION OF public.\"{t_dp}\" FOR VALUES FROM (1) TO (50)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_dp_c2}\" PARTITION OF public.\"{t_dp}\" FOR VALUES FROM (50) TO (100)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_dp}\" VALUES (10, 100), (60, 600)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        {
            let (snap_dp, holder_dp) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("DROP TABLE public.\"{t_dp_c1}\"")).execute(&pg_pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE public.\"{t_dp_c1_new}\" (id INT NOT NULL, v INT)"))
                .execute(&pg_pool)
                .await
                .unwrap();
            sqlx::query(&format!("INSERT INTO public.\"{t_dp_c1_new}\" VALUES (11, 111)"))
                .execute(&pg_pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "ALTER TABLE public.\"{t_dp}\" ATTACH PARTITION public.\"{t_dp_c1_new}\" FOR VALUES FROM (1) TO (50)"
            ))
            .execute(&pg_pool)
            .await
            .unwrap();
            let pinned_dp = format!("{pg_dsn}{sep}__apitap_snapshot={snap_dp}");
            let mut opt_dp = crate::TransferOptions::default();
            opt_dp.mode = crate::Mode::Replace;
            opt_dp.dest_table = Some(t_dp_dst.clone());
            let err_dp = Box::pin(crate::transfer(&pinned_dp, &pg_dsn, &format!("public.{t_dp}"), &opt_dp))
                .await
                .expect_err("DROP + ATTACH partition with same bound before table's turn MUST be refused")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder_dp.close().await;
            }
            assert!(err_dp.contains("same bounds") && err_dp.contains(B236_RETRY_TAIL), "err={err_dp}");
            eprintln!("[b236] PASS 8: DROP + ATTACH same-bound partition refused cleanly");
        }

        // PASS 9: Copying a sub-partitioned table (orders_2024, child of orders):
        //   (9a) unchanged copy succeeds with tight connection pool (0 extra catalog conns!)
        //   (9b) VACUUM FULL on its leaf partition (orders_2024_q1) MUST be refused!
        let t_top = format!("b236_orders_{tag}");
        let t_sub = format!("{t_top}_2024");
        let t_q1 = format!("{t_sub}_q1");
        let t_q2 = format!("{t_sub}_q2");
        let t_sub_dst = format!("{t_sub}_dst");
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_top}\", public.\"{t_sub_dst}\" CASCADE"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_top}\" (yr INT NOT NULL, q INT NOT NULL, v INT) PARTITION BY LIST (yr)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_sub}\" PARTITION OF public.\"{t_top}\" FOR VALUES IN (2024) PARTITION BY LIST (q)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_q1}\" PARTITION OF public.\"{t_sub}\" FOR VALUES IN (1)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_q2}\" PARTITION OF public.\"{t_sub}\" FOR VALUES IN (2)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_sub}\" VALUES (2024, 1, 10), (2024, 2, 20)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        let mut opt_sub = crate::TransferOptions::default();
        opt_sub.mode = crate::Mode::Replace;
        opt_sub.dest_table = Some(t_sub_dst.clone());
        // (9a) Verify clean fast-path with max_connections=1 pool (if fast-path falsely saw a diff
        //      because pg_partition_root != orders_2024, it would try to acquire a 2nd connection and fail!).
        {
            let before_sub = fetch_pg_relfilenodes(&pg_pool, "public", &t_sub).await.unwrap();
            let tight_sub_pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect(&pg_dsn)
                .await
                .unwrap();
            let mut single_conn = tight_sub_pool.acquire().await.unwrap();
            let guard_sub = PgCopyRelGuard {
                pool: tight_sub_pool.clone(),
                schema: "public".to_string(),
                table: t_sub.clone(),
                table_label: format!("public.{t_sub}"),
                before: before_sub,
                cdc_bootstrap_pubtruncate: None,
            };
            verify_pg_copy_guard_sqlx(&mut single_conn, &guard_sub)
                .await
                .expect("sub-partitioned table unchanged MUST pass fast-path with 0 extra connections");
            drop(single_conn);
            Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{t_sub}"), &opt_sub))
                .await
                .expect("copying sub-partitioned orders_2024 unchanged must succeed");
            eprintln!("[b236] PASS 9a: sub-partitioned orders_2024 unchanged passed with 0 extra catalog connections");
        }
        // (9b) VACUUM FULL on leaf of sub-partitioned orders_2024 -> REFUSED!
        {
            let (snap_s, holder_s) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("VACUUM FULL public.\"{t_q1}\"")).execute(&pg_pool).await.unwrap();
            let pinned_s = format!("{pg_dsn}{sep}__apitap_snapshot={snap_s}");
            let err_s = Box::pin(crate::transfer(&pinned_s, &pg_dsn, &format!("public.{t_sub}"), &opt_sub))
                .await
                .expect_err("VACUUM FULL on leaf of sub-partitioned orders_2024 MUST be refused")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder_s.close().await;
            }
            assert!(err_s.contains(&t_q1) && err_s.contains(B236_RETRY_TAIL), "err={err_s}");
            eprintln!("[b236] PASS 9b: VACUUM FULL on sub-partition leaf refused cleanly");
        }

        // PASS 10: Classic INHERITS with EMPTY parent + child hitting VACUUM FULL in CDC
        // (pubtruncate=1): probe MUST query WHERE tableoid = <child_oid>, NOT ONLY <parent>,
        // so it sees the child's rows and REFUSES VACUUM FULL!
        let t_inh_p = format!("b236_inh_p_{tag}");
        let t_inh_c = format!("b236_inh_c_{tag}");
        let t_inh_dst = format!("b236_inh_dst_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_inh_p}\", public.\"{t_inh_c}\", public.\"{t_inh_dst}\" CASCADE"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_inh_p}\" (id INT, v INT)"))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_inh_c}\" () INHERITS (public.\"{t_inh_p}\")"))
            .execute(&pg_pool)
            .await
            .unwrap();
        // Parent has 0 live rows but STILL has heap pages (rows moved to child via DELETE
        // without VACUUM), forcing ctid-range splitting so a broken ONLY probe would silently
        // allow VACUUM FULL on the child!
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_inh_p}\" SELECT g, g * 10 FROM generate_series(1, 500) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!("DELETE FROM ONLY public.\"{t_inh_p}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        let parent_bytes: (i64,) = sqlx::query_as(&format!(
            "SELECT pg_relation_size('public.\"{t_inh_p}\"'::regclass)"
        ))
        .fetch_one(&pg_pool)
        .await
        .unwrap();
        assert!(
            parent_bytes.0 > 0,
            "INHERITS parent must retain heap pages after DELETE without VACUUM (got {} bytes)",
            parent_bytes.0
        );
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_inh_c}\" SELECT g, g * 100 FROM generate_series(1, 200) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        {
            let (snap_inh, holder_inh) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&format!("VACUUM FULL public.\"{t_inh_c}\"")).execute(&pg_pool).await.unwrap();
            let pinned_inh = format!("{pg_dsn}{sep}__apitap_snapshot={snap_inh}&__apitap_cdc_truncate=1");
            let mut opt_inh = crate::TransferOptions::default();
            opt_inh.mode = crate::Mode::Replace;
            opt_inh.dest_table = Some(t_inh_dst.clone());
            let err_inh = Box::pin(crate::transfer(&pinned_inh, &pg_dsn, &format!("public.{t_inh_p}"), &opt_inh))
                .await
                .expect_err("classic INHERITS empty parent + child VACUUM FULL in CDC MUST be refused")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder_inh.close().await;
            }
            assert!(err_inh.contains("VACUUM FULL or CLUSTER") && err_inh.contains(B236_RETRY_TAIL), "err={err_inh}");
            eprintln!("[b236] PASS 10: classic INHERITS empty parent + child VACUUM FULL refused cleanly");
        }

        // Cleanup
        let _ = sqlx::query(&format!("DROP VIEW IF EXISTS public.\"{v_src}\"")).execute(&pg_pool).await;
        let _ = sqlx::query(&format!("DROP MATERIALIZED VIEW IF EXISTS public.\"{mv_src}\"")).execute(&pg_pool).await;
        let _ = sqlx::query(&format!(
            "DROP TABLE IF EXISTS public.\"{t_src}\", public.\"{t_dst}\", public.\"{t_part}\", \
             public.\"{p1}\", public.\"{p2}\", public.\"{t_part_dst}\", public.\"{v_dst}\", \
             public.\"{mv_dst}\", public.\"{weird_tbl}\", public.\"{weird_old}\", public.\"{weird_dst}\", \
             public.\"{t_absent}\", public.\"{t_absent_dst}\", public.\"{t_dp}\", public.\"{t_dp_dst}\", \
             public.\"{t_top}\", public.\"{t_sub_dst}\", public.\"{t_inh_p}\", public.\"{t_inh_dst}\" CASCADE"
        ))
        .execute(&pg_pool)
        .await;
    }

    /// B252 real-Postgres integration test: verifies all 3 pooled transaction sites
    /// (`fetch_one_pinned`, `fetch_pg_relfilenodes_in_snapshot`, and `copy_out_worker` sqlx path)
    /// under BOTH mid-query cancellation and between-BEGIN-and-first-query cancellation on a
    /// 1-connection pool (`max_connections(1)`):
    ///   (a) subsequent queries (including `SET TRANSACTION SNAPSHOT`) succeed,
    ///   (b) subsequent queries see rows committed AFTER the cancellation (no stale RR snapshot),
    ///   (c) `pg_stat_activity` has 0 `idle in transaction` sessions for the pool after cleanup.
    #[tokio::test]
    #[ignore = "requires live Postgres (TEST_PG_DSN)"]
    async fn b252_real_db_cancelled_tx_pool_hygiene() {
        use std::str::FromStr;
        use std::time::{Duration, Instant};
        use sqlx::{Connection as _, Executor as _};

        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let tag = format!("{}_{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() % 100000);
        let app_name = format!("apitap_b252_pool_{tag}");
        let t_vis = format!("b252_vis_{tag}");
        let t_lock = format!("b252_lock_{tag}");
        let t_big = format!("b252_big_{tag}");

        let admin_pool = connect_pool(&pg_dsn, 4).await.unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_vis}\", public.\"{t_lock}\", public.\"{t_big}\"")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_vis}\" (id INT PRIMARY KEY, v INT NOT NULL)")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_vis}\" VALUES (1, 100)")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_lock}\" (id INT PRIMARY KEY)")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_lock}\" VALUES (1)")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_big}\" (id INT PRIMARY KEY, pad TEXT)")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_big}\" SELECT g, repeat('x', 200) FROM generate_series(1, 20000) g")).execute(&admin_pool).await.unwrap();

        let opts = sqlx::postgres::PgConnectOptions::from_str(&pg_dsn)
            .unwrap()
            .application_name(&app_name);
        let one_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(Duration::from_secs(10))
            .connect_with(opts)
            .await
            .unwrap();

        let assert_pool_clean = |case: &'static str, next_val: i32| {
            let admin = admin_pool.clone();
            let pool = one_pool.clone();
            let app = app_name.clone();
            let tv = t_vis.clone();
            let dsn = pg_dsn.clone();
            async move {
                // (c) Wait briefly for sqlx's async close-on-drop task, then assert 0 idle-in-tx.
                let mut idle_in_tx: i64 = -1;
                for _ in 0..40 {
                    let row: (i64,) = sqlx::query_as(
                        "SELECT count(*)::bigint FROM pg_stat_activity \
                         WHERE application_name = $1 AND state LIKE 'idle in transaction%'"
                    )
                    .bind(&app)
                    .fetch_one(&admin)
                    .await
                    .unwrap();
                    idle_in_tx = row.0;
                    if idle_in_tx == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                assert_eq!(idle_in_tx, 0, "{case}: leaked idle-in-transaction session in pg_stat_activity");

                // Commit a new row AFTER the cancellation.
                sqlx::query(&format!("INSERT INTO public.\"{tv}\" VALUES ({next_val}, {next_val})"))
                    .execute(&admin)
                    .await
                    .unwrap();

                // (a) Next `SET TRANSACTION SNAPSHOT` via `fetch_pg_relfilenodes_in_snapshot` MUST succeed.
                let (snap, holder) = export_snapshot(&admin).await.unwrap();
                let rfn = fetch_pg_relfilenodes_in_snapshot(&pool, &snap, "public", &tv)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: subsequent SET TRANSACTION SNAPSHOT failed: {e}"));
                let _ = holder.close().await;
                assert!(rfn.root.is_some(), "{case}: expected root relfilenode");

                // (b) Next `fetch_one_pinned` (BEGIN READ ONLY) AND plain query MUST see `next_val`.
                let src_ro = PgSource {
                    pool: pool.clone(),
                    url: std::sync::Arc::from(dsn.as_str()),
                    snapshot: None,
                    cdc_bootstrap_pubtruncate: None,
                    source_deadline: Some(Instant::now() + Duration::from_secs(10)),
                    report_wait: false,
                };
                let (max_ro,): (i32,) = src_ro
                    .fetch_one_pinned(&format!("SELECT max(v) FROM public.\"{tv}\""))
                    .await
                    .unwrap_or_else(|e| panic!("{case}: subsequent fetch_one_pinned failed: {e}"));
                assert_eq!(max_ro, next_val, "{case}: fetch_one_pinned saw stale snapshot");

                let (max_plain,): (i32,) = sqlx::query_as(&format!("SELECT max(v) FROM public.\"{tv}\""))
                    .fetch_one(&pool)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: subsequent plain query failed: {e}"));
                assert_eq!(max_plain, next_val, "{case}: plain query saw stale snapshot");

                // Re-check (c) after follow-up queries too.
                let (idle_after,): (i64,) = sqlx::query_as(
                    "SELECT count(*)::bigint FROM pg_stat_activity \
                     WHERE application_name = $1 AND state LIKE 'idle in transaction%'"
                )
                .bind(&app)
                .fetch_one(&admin)
                .await
                .unwrap();
                assert_eq!(idle_after, 0, "{case}: idle-in-tx leaked after follow-up queries");
                eprintln!("[b252] PASS: {case}");
            }
        };

        // 0. Direct PgPooledTx drop strictly between BEGIN and first query (verified idle-in-tx on PG).
        {
            let c = one_pool.acquire().await.unwrap();
            let mut tx = PgPooledTx::new(c);
            tx.conn_mut().execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await.unwrap();
            let (in_tx,): (i64,) = sqlx::query_as(
                "SELECT count(*)::bigint FROM pg_stat_activity \
                 WHERE application_name = $1 AND state = 'idle in transaction'"
            )
            .bind(&app_name)
            .fetch_one(&admin_pool)
            .await
            .unwrap();
            assert_eq!(in_tx, 1, "expected 1 active idle-in-tx session before dropping PgPooledTx");
            drop(tx);
            assert_pool_clean("0_pg_pooled_tx_drop_after_begin", 200).await;
        }

        // 1a. Place 1 (`fetch_one_pinned`): cancel MID-QUERY (`pg_sleep(10)`).
        {
            let (snap, holder) = export_snapshot(&admin_pool).await.unwrap();
            let src = PgSource {
                pool: one_pool.clone(),
                url: std::sync::Arc::from(pg_dsn.as_str()),
                snapshot: Some(snap),
                cdc_bootstrap_pubtruncate: None,
                source_deadline: Some(Instant::now() + Duration::from_secs(30)),
                report_wait: false,
            };
            let res = tokio::time::timeout(
                Duration::from_millis(80),
                src.fetch_one_pinned::<(String,)>("SELECT pg_sleep(10)::text"),
            )
            .await;
            assert!(res.is_err(), "1a: expected timeout cancellation mid-query");
            let _ = holder.close().await;
            assert_pool_clean("1a_fetch_one_pinned_mid_query", 201).await;
        }

        // 1b. Place 1 (`fetch_one_pinned`): cancel right after BEGIN + SET TRANSACTION SNAPSHOT
        //     (blocked on ACCESS EXCLUSIVE lock before first table read executes).
        {
            let mut lock_con = admin_pool.acquire().await.unwrap();
            lock_con.execute("BEGIN").await.unwrap();
            lock_con.execute(format!("LOCK TABLE public.\"{t_lock}\" IN ACCESS EXCLUSIVE MODE").as_str()).await.unwrap();
            let (snap, holder) = export_snapshot(&admin_pool).await.unwrap();
            let src = PgSource {
                pool: one_pool.clone(),
                url: std::sync::Arc::from(pg_dsn.as_str()),
                snapshot: Some(snap),
                cdc_bootstrap_pubtruncate: None,
                source_deadline: None,
                report_wait: false,
            };
            let res = tokio::time::timeout(
                Duration::from_millis(80),
                src.fetch_one_pinned::<(i64,)>(&format!("SELECT count(*) FROM public.\"{t_lock}\"")),
            )
            .await;
            assert!(res.is_err(), "1b: expected timeout cancellation after BEGIN");
            lock_con.execute("ROLLBACK").await.unwrap();
            drop(lock_con);
            let _ = holder.close().await;
            assert_pool_clean("1b_fetch_one_pinned_after_begin", 202).await;
        }

        // 2a & 2b. Place 2 (`fetch_pg_relfilenodes_in_snapshot`): repeated sub-millisecond & short
        //          cancellations across BEGIN / SET TRANSACTION SNAPSHOT / catalog query.
        {
            let (snap, holder) = export_snapshot(&admin_pool).await.unwrap();
            for ms in [1u64, 2, 4, 8, 15, 1, 2, 5] {
                let _ = tokio::time::timeout(
                    Duration::from_millis(ms),
                    fetch_pg_relfilenodes_in_snapshot(&one_pool, &snap, "public", &t_vis),
                )
                .await;
            }
            let _ = holder.close().await;
            assert_pool_clean("2_fetch_pg_relfilenodes_in_snapshot_cancel_sweep", 203).await;
        }

        // Helper dummy loader for Place 3 (`copy_out_worker` sqlx `pinned_conn` path).
        struct SlowLoader {
            delay_ms: u64,
            got_chunk: std::sync::Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::sink::Loader for SlowLoader {
            async fn send(&mut self, _buf: Vec<u8>) -> Result<()> {
                self.got_chunk.store(true, std::sync::atomic::Ordering::SeqCst);
                if self.delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(self.delay_ms)).await;
                }
                Ok(())
            }
            async fn finish(self) -> Result<u64> {
                Ok(0)
            }
            async fn abort(self, err: Error) -> Error {
                err
            }
        }

        // 3a. Place 3 (`copy_out_worker` sqlx `pinned_conn`): cancel MID-`COPY OUT` stream.
        {
            let (snap, holder) = export_snapshot(&admin_pool).await.unwrap();
            let got = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sql = format!("COPY (SELECT id, pad FROM public.\"{t_big}\") TO STDOUT");
            let pipes = crate::pipe::Pipes::for_read(vec![SlowLoader {
                delay_ms: 500,
                got_chunk: got.clone(),
            }]);
            let body = PgBody {
                pool: one_pool.clone(),
                url: std::sync::Arc::from(pg_dsn.as_str()),
                mode: PgReadMode::Text,
                chunk: 4096,
                snapshot: Some(snap),
                sockets: crate::rcvbuf::Sockets::unplanned(1),
                source_deadline: Some(Instant::now() + Duration::from_secs(30)),
                rel_guard: None,
                report_wait: false,
            };
            let res = tokio::time::timeout(
                Duration::from_millis(120),
                pipes.run_inline(vec![sql], body),
            )
            .await;
            assert!(res.is_err(), "3a: expected timeout cancellation mid-COPY OUT");
            assert!(got.load(std::sync::atomic::Ordering::SeqCst), "3a: COPY OUT must have started streaming before cancel");
            let _ = holder.close().await;
            assert_pool_clean("3a_copy_out_worker_sqlx_mid_copy", 204).await;
        }

        // 3b. Place 3 (`copy_out_worker` sqlx `pinned_conn`): cancel right after BEGIN +
        //     SET TRANSACTION SNAPSHOT (COPY blocked on ACCESS EXCLUSIVE lock before first row).
        {
            let mut lock_con = admin_pool.acquire().await.unwrap();
            lock_con.execute("BEGIN").await.unwrap();
            lock_con.execute(format!("LOCK TABLE public.\"{t_lock}\" IN ACCESS EXCLUSIVE MODE").as_str()).await.unwrap();
            let (snap, holder) = export_snapshot(&admin_pool).await.unwrap();
            let got = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let sql = format!("COPY (SELECT id FROM public.\"{t_lock}\") TO STDOUT");
            let pipes = crate::pipe::Pipes::for_read(vec![SlowLoader {
                delay_ms: 0,
                got_chunk: got,
            }]);
            let body = PgBody {
                pool: one_pool.clone(),
                url: std::sync::Arc::from(pg_dsn.as_str()),
                mode: PgReadMode::Text,
                chunk: 4096,
                snapshot: Some(snap),
                sockets: crate::rcvbuf::Sockets::unplanned(1),
                source_deadline: None,
                rel_guard: None,
                report_wait: false,
            };
            let res = tokio::time::timeout(
                Duration::from_millis(80),
                pipes.run_inline(vec![sql], body),
            )
            .await;
            assert!(res.is_err(), "3b: expected timeout cancellation after BEGIN before COPY");
            lock_con.execute("ROLLBACK").await.unwrap();
            drop(lock_con);
            let _ = holder.close().await;
            assert_pool_clean("3b_copy_out_worker_sqlx_after_begin", 205).await;
        }

        // Cleanup
        one_pool.close().await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_vis}\", public.\"{t_lock}\", public.\"{t_big}\""))
            .execute(&admin_pool)
            .await;
        admin_pool.close().await;
    }

    /// B255 real Postgres 11 integration test (`TEST_PG11_DSN`):
    /// Verifies ALL B236 SQL works on Postgres 11 for plain table, partitioned table (including
    /// a DEFAULT partition), sub-partitioned table, and classic INHERITS, across BOTH Full load
    /// (Mode::Replace) and Append (Mode::Append), plus mid-copy rewrite detection on PG 11.
    #[tokio::test]
    #[ignore = "requires live Postgres 11 (TEST_PG11_DSN)"]
    async fn b255_real_pg11_all_b236_sql_full_load_and_append() {
        let pg11_dsn = std::env::var("TEST_PG11_DSN").expect("TEST_PG11_DSN required");
        let pool = connect_pool(&pg11_dsn, 8).await.unwrap();
        let ver: (i32,) = sqlx::query_as("SELECT current_setting('server_version_num')::int4")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(ver.0 < 120_000, "expected Postgres < 12 for TEST_PG11_DSN, got {}", ver.0);

        let tag = format!("{}_{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() % 100000);
        let t_plain = format!("b255_plain_{tag}");
        let t_part = format!("b255_part_{tag}");
        let t_sub = format!("b255_sub_{tag}");
        let t_inh = format!("b255_inh_{tag}");
        let dst_plain = format!("b255_dst_plain_{tag}");
        let dst_part = format!("b255_dst_part_{tag}");
        let dst_sub = format!("b255_dst_sub_{tag}");
        let dst_inh = format!("b255_dst_inh_{tag}");

        // 1. Plain table
        sqlx::query(&format!("CREATE TABLE public.\"{t_plain}\" (id INT PRIMARY KEY, v TEXT)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_plain}\" VALUES (1, 'a'), (2, 'b')")).execute(&pool).await.unwrap();

        // 2. Partitioned table WITH range partition + DEFAULT partition
        sqlx::query(&format!("CREATE TABLE public.\"{t_part}\" (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_part}_p1\" PARTITION OF public.\"{t_part}\" FOR VALUES FROM (1) TO (100)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_part}_def\" PARTITION OF public.\"{t_part}\" DEFAULT")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_part}\" VALUES (10, 'r1'), (500, 'def1')")).execute(&pool).await.unwrap();

        // 3. Sub-partitioned table
        sqlx::query(&format!("CREATE TABLE public.\"{t_sub}\" (id INT NOT NULL, yr INT NOT NULL, v TEXT) PARTITION BY LIST (yr)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_sub}_2024\" PARTITION OF public.\"{t_sub}\" FOR VALUES IN (2024) PARTITION BY RANGE (id)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_sub}_2024_q1\" PARTITION OF public.\"{t_sub}_2024\" FOR VALUES FROM (1) TO (1000)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_sub}\" VALUES (1, 2024, 's1'), (2, 2024, 's2')")).execute(&pool).await.unwrap();

        // 4. Classic INHERITS table
        sqlx::query(&format!("CREATE TABLE public.\"{t_inh}\" (id INT NOT NULL, v TEXT)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE public.\"{t_inh}_c1\" () INHERITS (public.\"{t_inh}\")")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_inh}\" VALUES (1, 'p1')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO public.\"{t_inh}_c1\" VALUES (2, 'c1')")).execute(&pool).await.unwrap();

        // Full load (Mode::Replace) + Append (Mode::Append) for all 4 table kinds!
        for (src_t, dst_t, label) in [
            (&t_plain, &dst_plain, "plain"),
            (&t_part, &dst_part, "partitioned+default"),
            (&t_sub, &dst_sub, "sub-partitioned"),
            (&t_inh, &dst_inh, "inherits"),
        ] {
            let mut opt_r = crate::TransferOptions::default();
            opt_r.mode = crate::Mode::Replace;
            opt_r.dest_table = Some(dst_t.clone());
            let rep_r = Box::pin(crate::transfer(&pg11_dsn, &pg11_dsn, &format!("public.{src_t}"), &opt_r))
                .await
                .unwrap_or_else(|e| panic!("PG11 Full load failed for {label}: {e}"));
            assert_eq!(rep_r.rows, 2, "PG11 Full load {label} row count");

            let mut opt_a = crate::TransferOptions::default();
            opt_a.mode = crate::Mode::Append;
            opt_a.cursor = Some("id".into());
            opt_a.dest_table = Some(dst_t.clone());
            let rep_a = Box::pin(crate::transfer(&pg11_dsn, &pg11_dsn, &format!("public.{src_t}"), &opt_a))
                .await
                .unwrap_or_else(|e| panic!("PG11 Append failed for {label}: {e}"));
            assert_eq!(rep_a.rows, 0, "PG11 Append {label} incremental 0 new rows");
            eprintln!("[b255-pg11] PASS Full load + Append: {label}");
        }

        // Also verify mid-copy relfilenode rewrite detection STILL catches VACUUM FULL on a PG 11 partition!
        {
            let (snap, holder) = export_snapshot(&pool).await.unwrap();
            sqlx::query(&format!("VACUUM FULL public.\"{t_part}_def\"")).execute(&pool).await.unwrap();
            let sep = if pg11_dsn.contains('?') { '&' } else { '?' };
            let pinned = format!("{pg11_dsn}{sep}__apitap_snapshot={snap}");
            let mut opt = crate::TransferOptions::default();
            opt.mode = crate::Mode::Replace;
            opt.dest_table = Some(dst_part.clone());
            let err = Box::pin(crate::transfer(&pinned, &pg11_dsn, &format!("public.{t_part}"), &opt))
                .await
                .expect_err("PG11 VACUUM FULL on DEFAULT partition during copy MUST be refused")
                .to_string();
            {
                use sqlx::Connection as _;
                let _ = holder.close().await;
            }
            assert!(err.contains(B236_RETRY_TAIL), "PG11 rewrite error: {err}");
            eprintln!("[b255-pg11] PASS rewrite detection on DEFAULT partition");
        }

        // Cleanup
        let _ = sqlx::query(&format!(
            "DROP TABLE IF EXISTS public.\"{t_plain}\", public.\"{t_part}\", public.\"{t_sub}\", \
             public.\"{t_inh}\", public.\"{dst_plain}\", public.\"{dst_part}\", \
             public.\"{dst_sub}\", public.\"{dst_inh}\" CASCADE"
        ))
        .execute(&pool)
        .await;
        pool.close().await;
    }

    /// B268 real-DB integration tests (Lead mandatory matrix a, b, c, d, e).
    /// Requires `TEST_PG_DSN` (Postgres 16 superuser/admin with logical replication) and
    /// `TEST_CH_DSN` (ClickHouse HTTP URL, e.g. `http://default:@127.0.0.1:18123`).
    #[tokio::test]
    #[ignore = "requires live Postgres + ClickHouse (TEST_PG_DSN, TEST_CH_DSN)"]
    async fn b268_real_pg_full_matrix_a_through_e() {
        use std::collections::HashMap;
        use std::future::Future;
        use std::pin::Pin;
        use std::time::{Duration, Instant};

        fn b268_sql<'a>(
            q: &'a str,
            srcs: &'a HashMap<String, String>,
        ) -> Pin<Box<dyn Future<Output = crate::Result<crate::sql::SqlResult>> + 'a>> {
            Box::pin(crate::sql::run(q, srcs))
        }
        fn b268_xfer<'a>(
            src: &'a str,
            dst: &'a str,
            tbl: &'a str,
            opt: &'a crate::TransferOptions,
        ) -> Pin<Box<dyn Future<Output = crate::Result<crate::TransferReport>> + 'a>> {
            Box::pin(crate::transfer(src, dst, tbl, opt))
        }

        let admin_pg = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let tag = format!(
            "{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis()
                % 100_000
        );
        let role_lim = format!("b268_lim_{tag}");
        let role_unlim = format!("b268_unlim_{tag}");
        let tbl_lim = format!("b268_lim_tbl_{tag}");
        let tbl_unlim = format!("b268_unlim_tbl_{tag}");
        let ch_db = format!("b268_ch_{tag}");
        let ch_db_e = format!("b268_che_{tag}");

        let admin_pool = connect_pool(&admin_pg, 4).await.unwrap();
        let parsed = reqwest::Url::parse(&admin_pg).unwrap();
        let host = parsed.host_str().unwrap_or("127.0.0.1");
        let port = parsed.port().unwrap_or(5432);
        let db = parsed.path().trim_start_matches('/');
        let lim_dsn = format!("postgres://{role_lim}:b268pass@{host}:{port}/{db}");
        let unlim_dsn = format!("postgres://{role_unlim}:b268pass@{host}:{port}/{db}");

        // Setup PG roles (NOSUPERUSER REPLICATION: one with CONNECTION LIMIT 10, one unlimited)
        // and 100k-row tables owned by each role so `ensure_publication` works naturally.
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl_lim}\", public.\"{tbl_unlim}\" CASCADE")).execute(&admin_pool).await;
        let _ = sqlx::query(&format!("DROP ROLE IF EXISTS \"{role_lim}\", \"{role_unlim}\"")).execute(&admin_pool).await;
        sqlx::query(&format!(
            "CREATE ROLE \"{role_lim}\" NOSUPERUSER LOGIN PASSWORD 'b268pass' REPLICATION CONNECTION LIMIT 10"
        ))
        .execute(&admin_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "CREATE ROLE \"{role_unlim}\" NOSUPERUSER LOGIN PASSWORD 'b268pass' REPLICATION"
        ))
        .execute(&admin_pool)
        .await
        .unwrap();
        sqlx::query(&format!("GRANT CREATE ON DATABASE \"{db}\" TO \"{role_lim}\", \"{role_unlim}\"")).execute(&admin_pool).await.unwrap();
        sqlx::query(&format!("GRANT USAGE ON SCHEMA public TO \"{role_lim}\", \"{role_unlim}\"")).execute(&admin_pool).await.unwrap();
        for (tname, owner) in [(&tbl_lim, &role_lim), (&tbl_unlim, &role_unlim)] {
            sqlx::query(&format!(
                "CREATE TABLE public.\"{tname}\" (id INT PRIMARY KEY, v BIGINT NOT NULL, pad TEXT NOT NULL)"
            ))
            .execute(&admin_pool)
            .await
            .unwrap();
            sqlx::query(&format!(
                "INSERT INTO public.\"{tname}\" SELECT g, g * 3, repeat('x', 40) FROM generate_series(1, 100000) g"
            ))
            .execute(&admin_pool)
            .await
            .unwrap();
            sqlx::query(&format!("ALTER TABLE public.\"{tname}\" OWNER TO \"{owner}\"")).execute(&admin_pool).await.unwrap();
        }

        // Setup isolated ClickHouse databases.
        let http = reqwest::Client::new();
        let ch_parsed = reqwest::Url::parse(&ch_dsn).expect("valid TEST_CH_DSN");
        let ch_user = ch_parsed.username().to_string();
        let ch_pass = ch_parsed.password().unwrap_or("").to_string();
        let ch_host = ch_parsed.host_str().unwrap_or("127.0.0.1").to_string();
        let ch_port = ch_parsed.port().unwrap_or(8123);
        let ch_http_base = format!("http://{ch_host}:{ch_port}");
        let ch_auth = if ch_pass.is_empty() {
            format!("{ch_user}:")
        } else {
            format!("{ch_user}:{ch_pass}")
        };
        let ch_post = |sql: String| {
            let http = http.clone();
            let ch_http_base = ch_http_base.clone();
            let ch_user = ch_user.clone();
            let ch_pass = ch_pass.clone();
            async move {
                let mut req = http.post(format!("{ch_http_base}/")).body(sql.clone());
                if !ch_user.is_empty() {
                    req = req.basic_auth(ch_user, Some(ch_pass));
                }
                let resp = req.send().await.unwrap();
                let status = resp.status();
                let text = resp.text().await.unwrap();
                assert!(status.is_success(), "ClickHouse HTTP {status} for `{sql}`: {text}");
                text
            }
        };
        for cdb in [&ch_db, &ch_db_e] {
            let _ = ch_post(format!("CREATE DATABASE IF NOT EXISTS `{cdb}`")).await;
        }
        let ch_target = format!("clickhouse://{ch_auth}@{ch_host}:{ch_port}/{ch_db}");
        let ch_target_e = format!("clickhouse://{ch_auth}@{ch_host}:{ch_port}/{ch_db_e}");

        let pg_idle_count = |role: String, apool: PgPool| async move {
            let (cnt,): (i64,) = sqlx::query_as(
                "SELECT COUNT(*) FROM pg_stat_activity WHERE usename = $1 AND pid <> pg_backend_pid()",
            )
            .bind(&role)
            .fetch_one(&apool)
            .await
            .unwrap();
            cnt
        };

        // ------------------------------------------------------------------
        // TEST (b): Long multi-acquire Studio query finishes cleanly while
        // `evict_idle_for_url` runs mid-query (ZERO PoolClosed errors).
        // ------------------------------------------------------------------
        {
            let mut srcs = HashMap::new();
            srcs.insert("pg".to_string(), unlim_dsn.clone());
            // Warm the shared pool first so it holds idle connections.
            let _ = b268_sql(&format!("SELECT COUNT(*) FROM pg.{tbl_unlim}"), &srcs).await.unwrap();
            let ev_url = unlim_dsn.clone();
            let evictor = tokio::spawn(async move {
                let mut total_ev = 0usize;
                for _ in 0..8 {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    total_ev += PgSource::evict_idle_for_url(&ev_url).await;
                }
                total_ev
            });
            let qres = b268_sql(
                &format!("SELECT COUNT(*) AS c, SUM(v) AS s FROM pg.{tbl_unlim} WHERE id > 0"),
                &srcs,
            )
            .await
            .expect("B268 (b): Studio query must NOT fail with PoolClosed during mid-query eviction");
            let _ = evictor.await.unwrap();
            assert_eq!(qres.batch.rows, 1);
            eprintln!("[b268-b] PASS mid-query eviction with 0 PoolClosed");
        }

        // ------------------------------------------------------------------
        // TEST (c): Sequential Studio queries with NO connection limit
        // (benchmark report for comparison against e830a59).
        // ------------------------------------------------------------------
        {
            let mut srcs = HashMap::new();
            srcs.insert("pg".to_string(), unlim_dsn.clone());
            let mut times_ms = Vec::new();
            for i in 0..10 {
                let t0 = Instant::now();
                let res = b268_sql(
                    &format!("SELECT COUNT(*) AS c, SUM(v) AS s FROM pg.{tbl_unlim} WHERE id > {}", i * 100),
                    &srcs,
                )
                .await
                .unwrap();
                assert_eq!(res.batch.rows, 1);
                times_ms.push(t0.elapsed().as_millis() as u64);
            }
            times_ms.sort_unstable();
            let med = times_ms[times_ms.len() / 2];
            let p95 = times_ms[times_ms.len() - 1];
            eprintln!("[b268-c] PASS 10 sequential Studio queries (unlimited): median={med}ms max={p95}ms all={times_ms:?}");
        }

        // ------------------------------------------------------------------
        // TEST (a): CONNECTION LIMIT 10: Studio COUNT(*) + SUM(v), idle ->
        // 5/5 CDC-only, 5/5 Full-load-only, 5/5 CDC + Full load together,
        // each advancing within 60s.
        // ------------------------------------------------------------------
        {
            let mut srcs = HashMap::new();
            srcs.insert("pg".to_string(), lim_dsn.clone());
            let mut next_id = 100_001i32;

            // a1) 5/5 Full load only after Studio queries
            for round in 1..=5 {
                let _ = b268_sql(&format!("SELECT COUNT(*) FROM pg.{tbl_lim}"), &srcs).await.unwrap();
                let _ = b268_sql(&format!("SELECT SUM(v) FROM pg.{tbl_lim}"), &srcs).await.unwrap();
                let t0 = Instant::now();
                let mut opt = crate::TransferOptions::default();
                opt.mode = crate::Mode::Replace;
                opt.parallel = Some(4);
                opt.dest_table = Some(format!("{tbl_lim}_fl"));
                let tbl_q = format!("public.{tbl_lim}");
                let rep = tokio::time::timeout(
                    Duration::from_secs(60),
                    b268_xfer(&lim_dsn, &ch_target, &tbl_q, &opt),
                )
                .await
                .unwrap_or_else(|_| panic!("B268 (a1) Full load round {round} timed out (>60s)"))
                .unwrap_or_else(|e| panic!("B268 (a1) Full load round {round} failed: {e}"));
                assert_eq!(rep.rows, 100_000);
                eprintln!("[b268-a1] PASS Full-load-only round {round}/5 in {}ms", t0.elapsed().as_millis());
            }

            // a2) 5/5 CDC only after Studio queries (bootstrap + 4 incremental advances)
            for round in 1..=5 {
                if round > 1 {
                    sqlx::query(&format!(
                        "INSERT INTO public.\"{tbl_lim}\" VALUES ($1, $2, 'cdc_r')"
                    ))
                    .bind(next_id)
                    .bind(i64::from(next_id) * 3)
                    .execute(&admin_pool)
                    .await
                    .unwrap();
                    next_id += 1;
                }
                let _ = b268_sql(&format!("SELECT COUNT(*) FROM pg.{tbl_lim}"), &srcs).await.unwrap();
                let _ = b268_sql(&format!("SELECT SUM(v) FROM pg.{tbl_lim}"), &srcs).await.unwrap();
                let t0 = Instant::now();
                let mut opt = crate::TransferOptions::default();
                opt.mode = crate::Mode::LogBased;
                opt.parallel = Some(4);
                opt.dest_table = Some(format!("{tbl_lim}_cdc"));
                let tbl_q = format!("public.{tbl_lim}");
                let rep = tokio::time::timeout(
                    Duration::from_secs(60),
                    b268_xfer(&lim_dsn, &ch_target, &tbl_q, &opt),
                )
                .await
                .unwrap_or_else(|_| panic!("B268 (a2) CDC round {round} timed out (>60s)"))
                .unwrap_or_else(|e| panic!("B268 (a2) CDC round {round} failed: {e}"));
                if round == 1 {
                    assert_eq!(rep.rows, 100_000);
                } else {
                    assert!(rep.rows >= 1, "B268 (a2) CDC round {round} expected >=1 change, got {}", rep.rows);
                }
                eprintln!("[b268-a2] PASS CDC-only round {round}/5 rows={} in {}ms", rep.rows, t0.elapsed().as_millis());
            }

            // a3) 5/5 CDC + Full load concurrently after Studio queries
            for round in 1..=5 {
                sqlx::query(&format!(
                    "INSERT INTO public.\"{tbl_lim}\" VALUES ($1, $2, 'both_r')"
                ))
                .bind(next_id)
                .bind(i64::from(next_id) * 3)
                .execute(&admin_pool)
                .await
                .unwrap();
                let expected_total = next_id as u64;
                next_id += 1;
                let _ = b268_sql(&format!("SELECT COUNT(*) FROM pg.{tbl_lim}"), &srcs).await.unwrap();
                let _ = b268_sql(&format!("SELECT SUM(v) FROM pg.{tbl_lim}"), &srcs).await.unwrap();
                let t0 = Instant::now();
                let mut opt_fl = crate::TransferOptions::default();
                opt_fl.mode = crate::Mode::Replace;
                opt_fl.parallel = Some(4);
                opt_fl.dest_table = Some(format!("{tbl_lim}_fl"));
                let mut opt_cdc = crate::TransferOptions::default();
                opt_cdc.mode = crate::Mode::LogBased;
                opt_cdc.parallel = Some(4);
                opt_cdc.dest_table = Some(format!("{tbl_lim}_cdc"));
                let tbl_lim_q = format!("public.{tbl_lim}");
                let (r_fl, r_cdc) = tokio::time::timeout(
                    Duration::from_secs(60),
                    async {
                        tokio::join!(
                            b268_xfer(&lim_dsn, &ch_target, &tbl_lim_q, &opt_fl),
                            b268_xfer(&lim_dsn, &ch_target, &tbl_lim_q, &opt_cdc),
                        )
                    },
                )
                .await
                .unwrap_or_else(|_| panic!("B268 (a3) CDC+Full load round {round} timed out (>60s)"));
                let fl_rep = r_fl.unwrap_or_else(|e| panic!("B268 (a3) Full load round {round} failed: {e}"));
                let cdc_rep = r_cdc.unwrap_or_else(|e| panic!("B268 (a3) CDC round {round} failed: {e}"));
                assert_eq!(fl_rep.rows, expected_total);
                assert!(cdc_rep.rows >= 1);
                eprintln!("[b268-a3] PASS CDC+Full-load round {round}/5 fl_rows={} cdc_rows={} in {}ms", fl_rep.rows, cdc_rep.rows, t0.elapsed().as_millis());
            }
        }

        // ------------------------------------------------------------------
        // TEST (e): Unlimited role CDC initial copy, Resync, and Full load
        // exact row counts & content match.
        // ------------------------------------------------------------------
        {
            let mut opt_cdc = crate::TransferOptions::default();
            opt_cdc.mode = crate::Mode::LogBased;
            opt_cdc.engine = Some("ReplacingMergeTree(_apitap_ver, _apitap_deleted)".into());
            opt_cdc.parallel = Some(4);
            opt_cdc.dest_table = Some(format!("{tbl_unlim}_e_cdc"));
            let tbl_unlim_q = format!("public.{tbl_unlim}");
            let r1 = b268_xfer(&unlim_dsn, &ch_target_e, &tbl_unlim_q, &opt_cdc)
                .await
                .unwrap();
            let (src_cnt, src_sum): (i64, i64) = sqlx::query_as(&format!(
                "SELECT COUNT(*)::bigint, SUM(v)::bigint FROM public.\"{tbl_unlim}\""
            ))
            .fetch_one(&admin_pool)
            .await
            .unwrap();
            assert_eq!(r1.rows, src_cnt as u64);

            // Drop destination table + _apitap_state and resync fresh
            let _ = ch_post(format!("DROP TABLE IF EXISTS `{ch_db_e}`.`{tbl_unlim}_e_cdc`")).await;
            let _ = ch_post(format!("DROP TABLE IF EXISTS `{ch_db_e}`.`_apitap_state`")).await;
            let r_resync = b268_xfer(&unlim_dsn, &ch_target_e, &tbl_unlim_q, &opt_cdc)
                .await
                .unwrap();
            assert_eq!(r_resync.rows, src_cnt as u64);

            let ch_check = ch_post(format!(
                "SELECT count(), sum(v) FROM `{ch_db_e}`.`{tbl_unlim}_e_cdc` FINAL FORMAT TabSeparatedRaw"
            ))
            .await;
            assert_eq!(ch_check.trim(), format!("{src_cnt}\t{src_sum}"), "B268 (e) CDC resync parity mismatch");

            let mut opt_fl = crate::TransferOptions::default();
            opt_fl.mode = crate::Mode::Replace;
            opt_fl.parallel = Some(4);
            opt_fl.dest_table = Some(format!("{tbl_unlim}_e_fl"));
            let r_fl = b268_xfer(&unlim_dsn, &ch_target_e, &tbl_unlim_q, &opt_fl)
                .await
                .unwrap();
            assert_eq!(r_fl.rows, src_cnt as u64);
            let ch_fl_check = ch_post(format!(
                "SELECT count(), sum(v) FROM `{ch_db_e}`.`{tbl_unlim}_e_fl` FORMAT TabSeparatedRaw"
            ))
            .await;
            assert_eq!(ch_fl_check.trim(), format!("{src_cnt}\t{src_sum}"), "B268 (e) Full load parity mismatch");
            eprintln!("[b268-e] PASS CDC + Resync + Full load exact parity ({src_cnt} rows, sum={src_sum})");
        }

        // ------------------------------------------------------------------
        // TEST (d): After 40s idle with ZERO new queries, pg_stat_activity
        // has 0 idle Studio connections for both roles.
        // ------------------------------------------------------------------
        {
            let mut srcs = HashMap::new();
            srcs.insert("pg".to_string(), unlim_dsn.clone());
            let _ = b268_sql(&format!("SELECT COUNT(*) FROM pg.{tbl_unlim}"), &srcs).await.unwrap();
            let _ = b268_sql(&format!("SELECT SUM(v) FROM pg.{tbl_unlim}"), &srcs).await.unwrap();
            let before_idle = pg_idle_count(role_unlim.clone(), admin_pool.clone()).await;
            eprintln!("[b268-d] idle connections right after Studio queries (unlimited): {before_idle}; sleeping 40s...");
            tokio::time::sleep(Duration::from_secs(40)).await;
            let after_unlim = pg_idle_count(role_unlim.clone(), admin_pool.clone()).await;
            let after_lim = pg_idle_count(role_lim.clone(), admin_pool.clone()).await;
            assert_eq!(after_unlim, 0, "B268 (d): expected 0 idle Studio connections after 40s for unlimited role, got {after_unlim}");
            assert_eq!(after_lim, 0, "B268 (d): expected 0 idle Studio connections after 40s for limited role, got {after_lim}");
            eprintln!("[b268-d] PASS after 40s idle: unlimited={after_unlim}, limited={after_lim}");
        }

        // ------------------------------------------------------------------
        // TEST (b277): SQL Studio waiting on 53300 must NEVER populate
        // `live_wait_reason()` / `live_wait_reason_after(...)`, while a
        // stalled transfer (`connect_for_transfer`) DOES and clears on drop.
        // ------------------------------------------------------------------
        {
            use sqlx::Connection as _;
            let mut held_conns = Vec::new();
            for _ in 0..10 {
                let c = sqlx::PgConnection::connect(&lim_dsn).await.unwrap();
                held_conns.push(c);
            }
            let lim_dsn_studio = lim_dsn.clone();
            let studio_task = tokio::spawn(async move {
                let _ = PgSource::connect(&lim_dsn_studio, 1).await;
            });
            tokio::time::sleep(Duration::from_secs(2)).await;
            assert_eq!(
                crate::progress::live_wait_reason(),
                None,
                "B277: SQL Studio waiting on 53300 must never set live_wait_reason()"
            );
            studio_task.abort();
            let _ = studio_task.await;
            for c in held_conns {
                let _ = c.close().await;
            }
            eprintln!("[b268-b277] PASS Studio 53300 wait leaves live_wait_reason() == None");

            // B277 confirm_pg_53300_for_wait:
            // (1) Dropped packets / silent TCP peer -> PoolTimedOut must NOT set wait reason (returns false).
            let silent_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let silent_port = silent_listener.local_addr().unwrap().port();
            let silent_srv = tokio::spawn(async move {
                let mut kept = Vec::new();
                while let Ok((sock, _)) = silent_listener.accept().await {
                    kept.push(sock);
                }
            });
            let silent_dsn = format!("postgres://postgres:b268pass@127.0.0.1:{silent_port}/postgres?sslmode=disable");
            let silent_opts: sqlx::postgres::PgConnectOptions = silent_dsn.parse().unwrap();
            assert!(
                !confirm_pg_53300_for_wait(&sqlx::Error::PoolTimedOut, &silent_opts).await,
                "B277: silent/dropped TCP host must NOT be treated as 53300"
            );
            assert_eq!(crate::progress::live_wait_reason(), None);
            silent_srv.abort();

            // (2) Role saturated (10/10 held) -> PoolTimedOut confirmed as 53300 (returns true) AND
            //     acquire_waiting(report_wait=true) sets PG_CONN_WAIT_REASON and clears on drop.
            let mut full_conns = Vec::new();
            for _ in 0..10 {
                full_conns.push(sqlx::PgConnection::connect(&lim_dsn).await.unwrap());
            }
            let lim_opts: sqlx::postgres::PgConnectOptions = lim_dsn.parse().unwrap();
            assert!(
                confirm_pg_53300_for_wait(&sqlx::Error::PoolTimedOut, &lim_opts).await,
                "B277: saturated role must confirm 53300"
            );
            let tiny_lim_pool = PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_millis(200))
                .connect_lazy(&lim_dsn)
                .unwrap();
            let acq_task = tokio::spawn({
                let p = tiny_lim_pool.clone();
                let u = lim_dsn.clone();
                async move {
                    let _ = acquire_waiting(&p, &u, "b277_full_role", true).await;
                }
            });
            tokio::time::sleep(Duration::from_millis(800)).await;
            assert_eq!(
                crate::progress::live_wait_reason().as_deref(),
                Some(PG_CONN_WAIT_REASON),
                "B277: saturated role must surface PG_CONN_WAIT_REASON in transfer acquire_waiting"
            );
            acq_task.abort();
            let _ = acq_task.await;
            assert_eq!(crate::progress::live_wait_reason(), None);
            for c in full_conns {
                let _ = c.close().await;
            }
            tiny_lim_pool.close().await;

            // (3) Local pool full (1/1 checked out) while PG server still accepts connections ->
            //     PoolTimedOut probe connects & closes, returns false, live_wait_reason() stays None,
            //     and probe connection does NOT leak in pg_stat_activity!
            let busy_local_pool = PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(Duration::from_millis(200))
                .connect(&unlim_dsn)
                .await
                .unwrap();
            let _held_local = busy_local_pool.acquire().await.unwrap();
            let local_task = tokio::spawn({
                let p = busy_local_pool.clone();
                let u = unlim_dsn.clone();
                async move {
                    let _ = acquire_waiting(&p, &u, "b277_local_pool_busy", true).await;
                }
            });
            tokio::time::sleep(Duration::from_millis(800)).await;
            assert_eq!(
                crate::progress::live_wait_reason(),
                None,
                "B277: local pool busy while PG server accepts connections must NOT set wait reason"
            );
            local_task.abort();
            let _ = local_task.await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            let active_after_probe = pg_idle_count(role_unlim.clone(), admin_pool.clone()).await;
            assert_eq!(
                active_after_probe, 1,
                "B277: 5s probe connection must close cleanly (expected only 1 held pool conn, got {active_after_probe})"
            );
            drop(_held_local);
            busy_local_pool.close().await;
            eprintln!("[b268-b277-probe] PASS silent-drop=false, full-role=true, local-pool-busy=false (probe closed, active={active_after_probe})");
        }

        // Cleanup PG slots/publications/tables/roles & ClickHouse databases
        if let Ok(slots) = sqlx::query_scalar::<_, String>(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'apitap_%'",
        )
        .fetch_all(&admin_pool)
        .await
        {
            for s in slots {
                if s.contains(&tag) || s.contains("b268_") {
                    let _ = sqlx::query("SELECT pg_drop_replication_slot($1)").bind(&s).execute(&admin_pool).await;
                }
            }
        }
        if let Ok(pubs) = sqlx::query_scalar::<_, String>(
            "SELECT pubname FROM pg_publication WHERE pubname LIKE 'apitap_%'",
        )
        .fetch_all(&admin_pool)
        .await
        {
            for p in pubs {
                let _ = sqlx::query(&format!("DROP PUBLICATION IF EXISTS \"{p}\"")).execute(&admin_pool).await;
            }
        }
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl_lim}\", public.\"{tbl_unlim}\" CASCADE")).execute(&admin_pool).await;
        let _ = sqlx::query(&format!("REVOKE ALL ON DATABASE \"{db}\" FROM \"{role_lim}\", \"{role_unlim}\"")).execute(&admin_pool).await;
        let _ = sqlx::query(&format!("REVOKE ALL ON SCHEMA public FROM \"{role_lim}\", \"{role_unlim}\"")).execute(&admin_pool).await;
        let _ = sqlx::query(&format!("DROP ROLE IF EXISTS \"{role_lim}\", \"{role_unlim}\"")).execute(&admin_pool).await;
        for cdb in [&ch_db, &ch_db_e] {
            let _ = ch_post(format!("DROP DATABASE IF EXISTS `{cdb}`")).await;
        }
        admin_pool.close().await;
    }

    #[test]
    fn race_spans_and_race_ws_return_err_on_cancel() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        struct Body {
            pre_armed: bool,
        }
        impl crate::pipe::SpanBody for Body {
            async fn run(self, spans: crate::pipe::Spans) -> crate::error::Result<u64> {
                if self.pre_armed {
                    crate::shutdown::request_process_exit();
                } else {
                    tokio::spawn(async {
                        tokio::task::yield_now().await;
                        crate::shutdown::request_process_exit();
                    });
                }
                let r = super::race_ws(&spans, None, std::future::pending::<bool>()).await;
                assert!(r.is_err(), "cancelled wait must return Err, never Ok(false)");
                r.map(|b| u64::from(b))
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for pre_armed in [true, false] {
            crate::shutdown::reset_process_exit_for_test();
            let err = rt.block_on(crate::pipe::run_tasks(vec!["s".into()], vec![Body { pre_armed }]))
                .expect_err("race_ws must propagate cancel error");
            assert_eq!(err.to_string(), format!("transfer: {}", crate::pipeline::BOOTSTRAP_EXIT_ERR));
        }
    }
}
