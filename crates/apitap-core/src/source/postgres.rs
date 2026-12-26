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

async fn connect_pool(url: &str, max: u32) -> Result<PgPool> {
    // TLS by default off-loopback (review P0-3); explicit modes honoured.
    let user_url = url;
    let url = crate::dialect::postgres::secure_url(url);
    PgPoolOptions::new()
        .max_connections(max)
        .after_connect(|conn, _meta| {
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
        .connect(&url)
        .await
        .map_err(|e| match e {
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
    /// Clean URL (snapshot param stripped) — the raw COPY plane dials its
    /// own plain-TCP connections from it.
    url: std::sync::Arc<str>,
    /// log_based bootstrap: exported snapshot every COPY span pins itself to
    /// (each span runs in REPEATABLE READ + SET TRANSACTION SNAPSHOT).
    snapshot: Option<std::sync::Arc<str>>,
    /// B225: Optional SQL Studio execution deadline enforced via transaction-local
    /// `set_config('statement_timeout', ..., true)` inside a `BEGIN READ ONLY` tx.
    /// `None` for all bulk transfers, CDC, and Resync.
    source_deadline: Option<std::time::Instant>,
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
        // The snapshot rides an internal URL param so it can cross the
        // scheme-dispatch boundary without widening every trait; it is
        // stripped before sqlx sees the URL.
        let (url, snapshot) = split_pg_snapshot(url);
        Ok(Self {
            pool: connect_pool(&url, max_conns as u32).await?,
            url: std::sync::Arc::from(url.as_str()),
            snapshot,
            source_deadline: None,
        })
    }

    fn shared_pools() -> &'static std::sync::Mutex<std::collections::HashMap<String, PgPool>> {
        static POOLS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, PgPool>>> =
            std::sync::OnceLock::new();
        POOLS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    /// Reuse a process-wide lazy `PgPool` (`max_connections = 8`, opening 1
    /// connection on demand for planning/metadata and supporting fallback
    /// readers) keyed by the snapshot-stripped URL. Eliminates repeated
    /// SCRAM-SHA-256 handshakes across planning, key-range probes, and reads.
    pub(crate) async fn connect_shared(url: &str) -> Result<Self> {
        let (clean, snapshot) = split_pg_snapshot(url);
        if let Some(pool) = Self::shared_pools()
            .lock()
            .ok()
            .and_then(|g| g.get(&clean).filter(|p| !p.is_closed()).cloned())
        {
            return Ok(Self {
                pool,
                url: std::sync::Arc::from(clean.as_str()),
                snapshot,
                source_deadline: None,
            });
        }
        let pool = connect_pool(&clean, 8).await?;
        if let Ok(mut g) = Self::shared_pools().lock() {
            g.insert(clean.clone(), pool.clone());
        }
        Ok(Self {
            pool,
            url: std::sync::Arc::from(clean.as_str()),
            snapshot,
            source_deadline: None,
        })
    }

    /// Evict and close any shared pool for `url` (used under tight role caps).
    pub(crate) async fn evict_shared(url: &str) {
        let (clean, _) = split_pg_snapshot(url);
        let old = Self::shared_pools().lock().ok().and_then(|mut g| g.remove(&clean));
        if let Some(p) = old {
            p.close().await;
        }
        crate::wire::walsender::Walsender::evict_read_pooled(&clean);
        evict_warm_snapshot(&clean);
    }
}

fn split_pg_snapshot(url: &str) -> (String, Option<std::sync::Arc<str>>) {
    match url.split_once("__apitap_snapshot=") {
        Some((head, tail)) => {
            let (snap, rest) = tail.split_once('&').map_or((tail, ""), |(a, b)| (a, b));
            let mut clean = head.trim_end_matches(['?', '&']).to_string();
            if !rest.is_empty() {
                clean.push(if clean.contains('?') { '&' } else { '?' });
                clean.push_str(rest);
            }
            (clean, Some(std::sync::Arc::<str>::from(snap)))
        }
        None => (url.to_string(), None),
    }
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

    fn uncovered_cols(&self, plan: &TablePlan, format: WireFormat) -> Vec<(String, String)> {
        let miss =
            |covered: bool, c: &ColumnPlan| (!covered).then(|| (c.name.clone(), c.udt.clone()));
        plan.cols
            .iter()
            .filter_map(|c| match format {
                WireFormat::MyTsv => miss(my_tsv_type(&c.udt, c.precision, c.scale).is_some(), c),
                WireFormat::RowBinary => miss(rb_type(&c.udt, c.precision, c.scale).is_some(), c),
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
            .map(|d| format!(" AND {} {} {}", quote_ident(&d.col), d.op, d.literal))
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
                } else if delta.is_some() || lane.push_where.is_some() {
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
                            // reads nothing, like the int-cursor path.
                            _ => stmts.push(format!(
                                "COPY (SELECT {select_list} FROM {src_t} WHERE false) \
                                 TO STDOUT ({copy_opts})"
                            )),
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
                let (snap, conn) = export_snapshot(&self.pool).await?;
                (Some(snap), Some(conn))
            }
            None => (None, None),
        };
        // B236: Snapshot the physical `(oid, relfilenode)` of this table (and every
        // leaf partition) inside the SAME snapshot transaction used for COPY (or
        // before the first statement when no shared snapshot is exported). Pure SQL
        // queries on `pg_namespace`/`pg_class`/`pg_inherits` respect the transaction's
        // MVCC snapshot (unlike `::regclass` / `pg_partition_tree`) and take no table
        // locks on the source relation.
        let before_rfns: Option<PgRelSnapshot> = if let Some((ref nsp, ref rel)) = plan.pg_rel {
            let res = if let Some(ref mut conn) = holder {
                fetch_pg_relfilenodes(&mut *conn, nsp, rel).await
            } else if let Some(ref snap) = snapshot {
                fetch_pg_relfilenodes_in_snapshot(&self.pool, snap, nsp, rel).await
            } else {
                fetch_pg_relfilenodes(&self.pool, nsp, rel).await
            };
            match res {
                Ok(v) => Some(v),
                Err(e) => {
                    if let Some(conn) = holder {
                        use sqlx::Connection as _;
                        let _ = conn.close().await;
                    }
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
        let rows = pipes
            .run(stmts, move |_| PgBody {
                pool: self.pool.clone(),
                url: self.url.clone(),
                mode: mode.clone(),
                chunk,
                snapshot: snapshot.clone(),
                sockets: sockets.clone(),
                source_deadline,
            })
            .await;
        if let Some(conn) = holder {
            use sqlx::Connection as _;
            let _ = conn.close().await;
        }
        let rows = rows?;
        if let (Some((ref nsp, ref rel)), Some(ref before)) = (&plan.pg_rel, &before_rfns) {
            let after = fetch_pg_relfilenodes(&self.pool, nsp, rel).await?;
            let table_label = format!("{nsp}.{rel}");
            check_pg_relfilenodes_unchanged(&table_label, before, &after)?;
        }
        Ok(rows)
    }
}

/// Physical Postgres relation identity `(oid, relfilenode)` for B236 rewrite detection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgRelFilenode {
    pub(crate) oid: i64,
    pub(crate) relfilenode: i64,
    pub(crate) qualified: String,
}

/// Snapshot of a Postgres table's root identity `(oid, relkind)` plus all physical leaf
/// relations (`relkind IN ('r', 'm')`) reachable from it. Distinguishes "relation did not
/// exist in the snapshot" (`root: None`) from views (`root: Some((_, "v"))`) and empty
/// partitioned tables (`root: Some((_, "p")), leaves: []`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgRelSnapshot {
    pub(crate) root: Option<(i64, String)>,
    pub(crate) leaves: Vec<PgRelFilenode>,
}

/// Read root `(oid, relkind)` and physical leaf `(oid, relfilenode)` entries (`relkind IN ('r', 'm')`)
/// using pure SQL MVCC catalog scans (`pg_namespace`, `pg_class`, recursive `pg_inherits`).
/// Never uses `::regclass` or `pg_partition_tree()` so the query honors `REPEATABLE READ` +
/// `SET TRANSACTION SNAPSHOT`, and takes no lock on the user table.
async fn fetch_pg_relfilenodes<'e, E>(
    exec: E,
    schema: &str,
    table: &str,
) -> Result<PgRelSnapshot>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let rows: Vec<(i64, i64, String, String, bool)> = sqlx::query_as(
        "WITH RECURSIVE tree(oid, relfilenode, relkind, nspname, relname, is_root) AS ( \
             SELECT c.oid, c.relfilenode, c.relkind::text, n.nspname, c.relname, true \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 \
             UNION ALL \
             SELECT child.oid, child.relfilenode, child.relkind::text, cn.nspname, child.relname, false \
             FROM tree t \
             JOIN pg_inherits i ON i.inhparent = t.oid \
             JOIN pg_class child ON child.oid = i.inhrelid \
             JOIN pg_namespace cn ON cn.oid = child.relnamespace \
         ) \
         SELECT oid::int8, relfilenode::int8, relkind, nspname || '.' || relname, is_root \
         FROM tree \
         WHERE is_root OR relkind IN ('r', 'm') \
         ORDER BY is_root DESC, oid",
    )
    .bind(schema)
    .bind(table)
    .fetch_all(exec)
    .await
    .map_err(|e| Error::Transfer(format!("reading relfilenode for {schema}.{table}: {e}")))?;
    let mut root: Option<(i64, String)> = None;
    let mut leaves: Vec<PgRelFilenode> = Vec::new();
    for (oid, relfilenode, relkind, qualified, is_root) in rows {
        if is_root {
            root = Some((oid, relkind.clone()));
        }
        if relkind == "r" || relkind == "m" {
            leaves.push(PgRelFilenode {
                oid,
                relfilenode,
                qualified,
            });
        }
    }
    Ok(PgRelSnapshot { root, leaves })
}

/// Read root + leaf `(oid, relfilenode)` inside an existing exported snapshot (`SET TRANSACTION SNAPSHOT`).
async fn fetch_pg_relfilenodes_in_snapshot(
    pool: &PgPool,
    snapshot: &str,
    schema: &str,
    table: &str,
) -> Result<PgRelSnapshot> {
    use sqlx::Executor as _;
    let mut c = pool
        .acquire()
        .await
        .map_err(|e| Error::Transfer(format!("acquire connection for relfilenode snapshot of {schema}.{table}: {e}")))?;
    c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await
        .map_err(|e| Error::Transfer(format!("BEGIN snapshot tx for {schema}.{table}: {e}")))?;
    let res = async {
        c.execute(format!("SET TRANSACTION SNAPSHOT '{}'", snapshot.replace('\'', "''")).as_str())
            .await
            .map_err(|e| {
                Error::Transfer(format!(
                    "SET TRANSACTION SNAPSHOT for relfilenode check of {schema}.{table}: {e}"
                ))
            })?;
        fetch_pg_relfilenodes(&mut *c, schema, table).await
    }
    .await;
    let _ = c.execute("COMMIT").await;
    res
}

/// Verify that the root relation existed in the snapshot (`before.root.is_some()`), still has
/// the same `oid` in `after`, and every physical leaf `(oid, relfilenode)` present at snapshot
/// time still exists in the live catalog (`after`) with the exact same `relfilenode`.
/// - Missing in snapshot (`before.root == None`): REFUSED (table created/renamed into place
///   after the snapshot was taken, so COPY saw 0 rows).
/// - Views (`relkind == "v"`): allowed while root OID is unchanged.
/// - Empty partitioned tables (`relkind == "p"`, `leaves == []`) or existing partitioned tables
///   that gain new partitions mid-copy (`pg_partman`): allowed while root OID and snapshot leaves
///   stay unchanged.
pub(crate) fn check_pg_relfilenodes_unchanged(
    table_label: &str,
    before: &PgRelSnapshot,
    after: &PgRelSnapshot,
) -> Result<()> {
    let Some((b_oid, ref b_kind)) = before.root else {
        return Err(Error::Transfer(format!(
            "postgres source table {table_label}: relation did not exist in the copy snapshot \
             (was dropped, detached, or replaced during copy); refusing to commit empty/partial \
             copy — re-run to retry"
        )));
    };
    let Some((a_oid, _)) = after.root else {
        return Err(Error::Transfer(format!(
            "postgres source table {table_label}: relation (oid={b_oid}) was dropped, detached, \
             or replaced during copy; refusing to commit partial copy — re-run to retry"
        )));
    };
    if a_oid != b_oid {
        return Err(Error::Transfer(format!(
            "postgres source table {table_label}: relation was dropped, detached, or replaced \
             during copy (oid {b_oid} -> {a_oid}); refusing to commit partial copy — re-run to retry"
        )));
    }
    if b_kind == "v" {
        return Ok(());
    }
    let after_by_oid: std::collections::HashMap<i64, &PgRelFilenode> =
        after.leaves.iter().map(|r| (r.oid, r)).collect();
    for b in &before.leaves {
        match after_by_oid.get(&b.oid) {
            None => {
                return Err(Error::Transfer(format!(
                    "postgres source table {table_label}: relation {} (oid={}) was dropped, \
                     detached, or replaced during copy; refusing to commit partial copy — \
                     re-run to retry",
                    b.qualified, b.oid
                )));
            }
            Some(a) if a.relfilenode != b.relfilenode => {
                return Err(Error::Transfer(format!(
                    "postgres source table {table_label}: relation {} (oid={}) was rewritten \
                     during copy (relfilenode {} -> {}); refusing to commit partial copy — \
                     re-run to retry",
                    b.qualified, b.oid, b.relfilenode, a.relfilenode
                )));
            }
            Some(_) => {}
        }
    }
    Ok(())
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

fn warm_snap_pool() -> &'static std::sync::Mutex<std::collections::HashMap<String, (std::time::Instant, sqlx::PgConnection)>> {
    static POOL: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<String, (std::time::Instant, sqlx::PgConnection)>>,
    > = std::sync::OnceLock::new();
    POOL.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

pub(crate) fn evict_warm_snapshot(url: &str) {
    if let Ok(mut guard) = warm_snap_pool().lock() {
        guard.remove(url);
    }
}

impl HeldSnapshot {
    pub(crate) async fn open(url: &str) -> Result<Self> {
        Self::open_with_cache(url, true).await
    }

    pub(crate) async fn open_with_cache(url: &str, allow_cache: bool) -> Result<Self> {
        use sqlx::Executor as _;
        if allow_cache {
            let cached = warm_snap_pool().lock().ok().and_then(|mut g| {
                g.remove(url)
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
                            url: url.to_string(),
                            allow_cache,
                        });
                    }
                }
            }
        }
        let sec = crate::dialect::postgres::secure_url(url);
        let opts: sqlx::postgres::PgConnectOptions = sec
            .parse()
            .map_err(|e| crate::dialect::postgres::connect_error("postgres source", url, e))?;
        let (id, conn) = export_snapshot_with(&opts).await?;
        Ok(Self {
            id,
            conn,
            url: url.to_string(),
            allow_cache,
        })
    }

    pub(crate) async fn close(mut self) {
        use sqlx::{Connection as _, Executor as _};
        if self.allow_cache {
            if self.conn.execute("ROLLBACK").await.is_ok() {
                if let Ok(mut guard) = warm_snap_pool().lock() {
                    guard.insert(self.url, (std::time::Instant::now(), self.conn));
                    return;
                }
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
        let mut c = self.pool.acquire().await?;
        if self.snapshot.is_some() {
            c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY").await?;
        } else {
            c.execute("BEGIN READ ONLY").await?;
        }
        let r = async {
            if let Some(snap) = &self.snapshot {
                c.execute(format!("SET TRANSACTION SNAPSHOT '{}'", snap.replace('\'', "''")).as_str()).await?;
            }
            if let Some(dl) = self.source_deadline {
                let rem_ms = dl
                    .saturating_duration_since(std::time::Instant::now())
                    .as_millis()
                    .clamp(1, i32::MAX as u128) as u64;
                c.execute(pg_local_timeout_sql(rem_ms).as_str()).await?;
            }
            sqlx::query_as::<_, T>(q).fetch_one(&mut *c).await
        }
        .await;
        if r.is_ok() {
            c.execute("COMMIT").await?;
        } else {
            let _ = c.execute("ROLLBACK").await;
        }
        r
    }
}

/// "too many connections" / "too many clients" (SQLSTATE 53300): the server
/// is full for now, not refusing the role.
fn too_many_connections(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::Database(d) if d.code().as_deref() == Some("53300"))
}

/// A snapshot every span of one read can pin itself to, and the connection
/// that keeps it alive: an exported snapshot lives only as long as the
/// transaction that exported it.
async fn export_snapshot(pool: &PgPool) -> Result<(std::sync::Arc<str>, sqlx::PgConnection)> {
    export_snapshot_with(&pool.connect_options()).await
}

async fn export_snapshot_with(opts: &sqlx::postgres::PgConnectOptions) -> Result<(std::sync::Arc<str>, sqlx::PgConnection)> {
    use sqlx::{Connection as _, Executor as _};
    let err = |e: sqlx::Error| {
        Error::Transfer(format!(
            "export a read snapshot for the parallel spans: {e}"
        ))
    };
    // A server (or role) full for now is waited for, within the bound the
    // read's own connections wait (W1 round P, L4: "too many connections"
    // failed the statement at once).
    let t0 = std::time::Instant::now();
    let mut conn = loop {
        match sqlx::PgConnection::connect_with(opts).await {
            Ok(c) => break c,
            Err(e) if too_many_connections(&e) && t0.elapsed() < crate::source::ACQUIRE_WAIT => {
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
async fn acquire_waiting(pool: &PgPool, what: &str) -> Result<sqlx::pool::PoolConnection<sqlx::Postgres>> {
    let t0 = std::time::Instant::now();
    loop {
        match pool.acquire().await {
            Ok(c) => return Ok(c),
            Err(sqlx::Error::PoolTimedOut) if t0.elapsed() < crate::source::ACQUIRE_WAIT => {
                let jitter = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.subsec_nanos()) % 1000;
                tokio::time::sleep(std::time::Duration::from_millis(200 + u64::from(jitter))).await;
            }
            Err(sqlx::Error::PoolTimedOut) => {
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
            match crate::wire::walsender::Walsender::connect_read_pooled(&url).await {
                Ok((ws, fp)) => {
                    from_pool = fp;
                    Ok(ws)
                }
                Err(e) => Err(e),
            }
        } else {
            crate::wire::walsender::Walsender::connect_sql(&url).await
        };
        c.ok().inspect(|ws| {
            if read_lane && ws.raw_fd() >= 0 {
                _rcv = crate::rcvbuf::apply(ws.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url));
            }
        })
    } else {
        None
    };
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
        let need_tx = snapshot.is_some() || rem_timeout_ms.is_some();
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
                if let Err(e) = ws.simple_query(&begin_sql).await {
                    if first_span && from_pool {
                        // Pooled idle socket went stale; redial once seamlessly.
                        let mut fresh = crate::wire::walsender::Walsender::connect_read(&url).await?;
                        let _ = fresh.simple_query("SET jit = off").await;
                        if fresh.raw_fd() >= 0 {
                            _rcv = crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url));
                        }
                        *ws = fresh;
                        from_pool = false;
                        if let Err(e2) = ws.simple_query(&begin_sql).await {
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
            if let Err(e) = ws.copy_out_start(&sql).await {
                if first_span && from_pool && !need_tx {
                    let mut fresh = crate::wire::walsender::Walsender::connect_read(&url).await?;
                    let _ = fresh.simple_query("SET jit = off").await;
                    if fresh.raw_fd() >= 0 {
                        _rcv = crate::rcvbuf::apply(fresh.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::Pg, &crate::rcvbuf::endpoint_of(&url));
                    }
                    *ws = fresh;
                    from_pool = false;
                    ws.copy_out_start(&sql)
                        .await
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
                        if let Err(e) = ws.co_refill().await {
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
                            if let Err(e) = ws.co_refill().await {
                                return Err(crate::read::map_source_timeout_err(
                                    Error::Transfer(format!("pg read: {e}")),
                                    source_deadline,
                                ));
                            }
                        }
                        FramedPush::Control => match ws.co_control().await {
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
                                        if let Err(e) = ws.co_refill().await {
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
                                    if let Err(e) = ws.co_refill().await {
                                        return Err(Error::Transfer(format!("pg read: {e}")));
                                    }
                                }
                                let w = ws.co_window();
                                if w[0] != b'd' {
                                    match ws.co_control().await {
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
                    match ws.copy_out_next(&mut piece, 256 << 10).await {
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
                    match ws.copy_out_next(&mut piece, 256 << 10).await {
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
            if need_tx {
                if let Err(e) = ws.simple_query("COMMIT").await {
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
            let mut conn = acquire_waiting(&pool, "pin acquire").await?;
            let pin = async {
                use sqlx::Executor as _;
                if let Some(snap) = &snapshot {
                    conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
                        .await?;
                    conn.execute(
                        format!("SET TRANSACTION SNAPSHOT '{}'", snap.replace('\'', "''")).as_str(),
                    )
                    .await?;
                } else {
                    conn.execute("BEGIN READ ONLY").await?;
                }
                if let Some(ms) = rem_timeout_ms {
                    conn.execute(pg_local_timeout_sql(ms).as_str()).await?;
                }
                Ok::<_, sqlx::Error>(())
            }
            .await;
            if let Err(e) = pin {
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
            Some(conn)
        } else {
            None
        };
        let mut plain_conn = match &pinned_conn {
            Some(_) => None,
            None => Some(acquire_waiting(&pool, "read").await?),
        };
        let mut stream = match match (&mut pinned_conn, &mut plain_conn) {
            (Some(conn), _) | (None, Some(conn)) => conn.copy_out_raw(&sql).await,
            (None, None) => unreachable!("one connection is held"),
        } {
            Ok(s) => s,
            Err(e) => {
                return Err(crate::read::map_source_timeout_err(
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
            let piece = match stream.try_next().await {
                Ok(Some(b)) => b,
                Ok(None) => break,
                Err(e) => {
                    return Err(crate::read::map_source_timeout_err(
                        Error::Transfer(format!("pg read: {e}")),
                        source_deadline,
                    ));
                }
            };
            state.push(&piece, &mut out)?;
            // mem::replace (not take): take leaves capacity 0 and the next chunk pays
            // ~1 extra full copy in geometric regrowth. A loader that finishes with
            // its buffers hands them back — at steady state this loop allocates
            // nothing (the fresh 4 MiB Vec per chunk was 99.9% of allocator traffic).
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
        drop(stream);
        if let Some(mut conn) = pinned_conn {
            use sqlx::Executor as _;
            let _ = conn.execute("COMMIT").await;
        }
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
    fn b236_unit_check_pg_relfilenodes_unchanged() {
        let r = |oid, rfn, q: &str| PgRelFilenode {
            oid,
            relfilenode: rfn,
            qualified: q.to_string(),
        };
        let snap = |root: Option<(i64, &str)>, leaves: Vec<PgRelFilenode>| PgRelSnapshot {
            root: root.map(|(o, k)| (o, k.to_string())),
            leaves,
        };

        // Unchanged partitioned table: OK
        let before = snap(
            Some((100, "p")),
            vec![r(101, 101, "public.t_p1"), r(102, 102, "public.t_p2")],
        );
        assert!(check_pg_relfilenodes_unchanged("public.t", &before, &before).is_ok());

        // New partition created mid-copy (pg_partman): OK
        let with_new = snap(
            Some((100, "p")),
            vec![
                r(101, 101, "public.t_p1"),
                r(102, 102, "public.t_p2"),
                r(103, 103, "public.t_p3"),
            ],
        );
        assert!(check_pg_relfilenodes_unchanged("public.t", &before, &with_new).is_ok());

        // Empty partitioned table at snapshot whose first partition is created mid-copy: OK
        let empty_part_before = snap(Some((100, "p")), vec![]);
        let empty_part_after = snap(Some((100, "p")), vec![r(101, 101, "public.t_p1")]);
        assert!(
            check_pg_relfilenodes_unchanged("public.t", &empty_part_before, &empty_part_after)
                .is_ok()
        );

        // Table absent in snapshot (dropped/renamed before snapshot, created/renamed into place
        // after snapshot): MUST BE REFUSED!
        let absent_before = snap(None, vec![]);
        let created_after = snap(Some((200, "r")), vec![r(200, 200, "public.t")]);
        let err = check_pg_relfilenodes_unchanged("public.t", &absent_before, &created_after)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("did not exist in the copy snapshot"),
            "unexpected error for absent root: {err}"
        );

        // Root OID replaced (e.g. DROP + CREATE empty partitioned table): MUST BE REFUSED!
        let replaced_root = snap(Some((999, "p")), vec![]);
        let err = check_pg_relfilenodes_unchanged("public.t", &empty_part_before, &replaced_root)
            .unwrap_err()
            .to_string();
        assert!(err.contains("oid 100 -> 999"), "unexpected error: {err}");

        // One leaf partition rewritten (relfilenode changed): ERR
        let rewritten = snap(
            Some((100, "p")),
            vec![r(101, 101, "public.t_p1"), r(102, 999, "public.t_p2")],
        );
        let err = check_pg_relfilenodes_unchanged("public.t", &before, &rewritten)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("public.t_p2") && err.contains("102 -> 999") && err.contains("rewritten"),
            "unexpected error: {err}"
        );

        // One leaf partition detached or dropped: ERR
        let detached = snap(Some((100, "p")), vec![r(101, 101, "public.t_p1")]);
        let err = check_pg_relfilenodes_unchanged("public.t", &before, &detached)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("public.t_p2") && err.contains("dropped, detached, or replaced"),
            "unexpected error: {err}"
        );

        // View (existed in snapshot with same OID, no physical leaves): OK
        let view = snap(Some((300, "v")), vec![]);
        assert!(check_pg_relfilenodes_unchanged("public.v", &view, &view).is_ok());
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

        // Helper: run a transfer pinned to an exported snapshot, rewriting the source
        // AFTER snapshot export and BEFORE the copy starts (simulates table rewrite
        // between EXPORT_SNAPSHOT and copy start, e.g. table #2 in CDC bootstrap or
        // between spans in Full load).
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

        // 1) Pre-populate destination with known-good 500 rows, then verify ALTER TYPE,
        //    VACUUM FULL, CLUSTER, and TRUNCATE between snapshot and copy ALL fail loudly
        //    and leave the existing destination table untouched, then retry succeeds.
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

        for (label, ddl) in [
            (
                "ALTER COLUMN TYPE",
                format!("ALTER TABLE public.\"{t_src}\" ALTER COLUMN v TYPE BIGINT"),
            ),
            (
                "VACUUM FULL",
                format!("VACUUM FULL public.\"{t_src}\""),
            ),
            (
                "CLUSTER",
                format!("CLUSTER public.\"{t_src}\" USING \"{t_src}_pkey\""),
            ),
            (
                "TRUNCATE",
                format!("TRUNCATE TABLE public.\"{t_src}\""),
            ),
        ] {
            let (snap, holder) = export_snapshot(&pg_pool).await.unwrap();
            sqlx::query(&ddl).execute(&pg_pool).await.unwrap();
            let sep = if pg_dsn.contains('?') { '&' } else { '?' };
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
            assert!(
                err.contains("rewritten during copy"),
                "{label}: unexpected error: {err}"
            );
            // Old destination table must still have all 500 intact rows!
            let dst_cnt: (i64,) = sqlx::query_as(&format!(
                "SELECT count(*) FROM public.\"{t_dst}\""
            ))
            .fetch_one(&pg_pool)
            .await
            .unwrap();
            assert_eq!(
                dst_cnt.0, 500,
                "{label}: old destination table must stay intact after refused copy"
            );
            eprintln!("[b236] PASS 1 ({label}): refused cleanly, destination intact (500 rows)");
        }

        // Re-populate after TRUNCATE and verify retry (fresh snapshot, no rewrite) succeeds.
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_src}\" SELECT g, g * 10 FROM generate_series(1, 600) g"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{t_src}"), &opt))
            .await
            .expect("retry full load after rewrite must succeed");
        let dst_cnt: (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM public.\"{t_dst}\""))
            .fetch_one(&pg_pool)
            .await
            .unwrap();
        assert_eq!(dst_cnt.0, 600);
        eprintln!("[b236] PASS 2: retry full load succeeded with all 600 rows");

        // 2) Partitioned table:
        //    (a) New partition added after snapshot -> MUST PASS (pg_partman case)
        //    (b) One leaf partition rewritten (VACUUM FULL) -> MUST FAIL
        //    (c) One leaf partition detached -> MUST FAIL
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

        // (a) New partition p3 added between snapshot and copy -> MUST PASS!
        let (snap_a, holder_a) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{p3}\" PARTITION OF public.\"{t_part}\" FOR VALUES FROM (200) TO (300)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let sep = if pg_dsn.contains('?') { '&' } else { '?' };
        let pinned_a = format!("{pg_dsn}{sep}__apitap_snapshot={snap_a}");
        Box::pin(crate::transfer(
            &pinned_a,
            &pg_dsn,
            &format!("public.{t_part}"),
            &opt_p,
        ))
        .await
        .expect("adding a new partition mid-copy must NOT fail");
        {
            use sqlx::Connection as _;
            let _ = holder_a.close().await;
        }
        let p_cnt: (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM public.\"{t_part_dst}\""))
            .fetch_one(&pg_pool)
            .await
            .unwrap();
        assert_eq!(p_cnt.0, 150);
        eprintln!("[b236] PASS 3a: new partition created mid-copy passed (150 rows)");

        // (b) One leaf partition rewritten (VACUUM FULL p2) -> MUST FAIL!
        let (snap_b, holder_b) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!("VACUUM FULL public.\"{p2}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        let pinned_b = format!("{pg_dsn}{sep}__apitap_snapshot={snap_b}");
        let err_b = Box::pin(crate::transfer(
            &pinned_b,
            &pg_dsn,
            &format!("public.{t_part}"),
            &opt_p,
        ))
        .await
        .expect_err("rewriting one leaf partition must be refused")
        .to_string();
        {
            use sqlx::Connection as _;
            let _ = holder_b.close().await;
        }
        assert!(err_b.contains(&p2) && err_b.contains("rewritten during copy"), "err={err_b}");
        eprintln!("[b236] PASS 3b: leaf partition VACUUM FULL refused cleanly");

        // (c) One leaf partition detached -> MUST FAIL!
        let (snap_c, holder_c) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE public.\"{t_part}\" DETACH PARTITION public.\"{p1}\""
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let pinned_c = format!("{pg_dsn}{sep}__apitap_snapshot={snap_c}");
        let err_c = Box::pin(crate::transfer(
            &pinned_c,
            &pg_dsn,
            &format!("public.{t_part}"),
            &opt_p,
        ))
        .await
        .expect_err("detaching a partition present in snapshot must be refused")
        .to_string();
        {
            use sqlx::Connection as _;
            let _ = holder_c.close().await;
        }
        assert!(err_c.contains(&p1) && err_c.contains("dropped, detached, or replaced"), "err={err_c}");
        eprintln!("[b236] PASS 3c: detached partition refused cleanly");

        // 3) Ordinary VACUUM + concurrent INSERT/UPDATE + View copy -> MUST PASS!
        let (snap_v, holder_v) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!("VACUUM public.\"{t_src}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_src}\" VALUES (9999, 99990)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let pinned_v = format!("{pg_dsn}{sep}__apitap_snapshot={snap_v}");
        Box::pin(crate::transfer(
            &pinned_v,
            &pg_dsn,
            &format!("public.{t_src}"),
            &opt,
        ))
        .await
        .expect("ordinary VACUUM and INSERT must NOT trigger false refusal");
        {
            use sqlx::Connection as _;
            let _ = holder_v.close().await;
        }

        sqlx::query(&format!("DROP VIEW IF EXISTS public.\"{v_src}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE VIEW public.\"{v_src}\" AS SELECT id, v FROM public.\"{t_src}\" WHERE id <= 10"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let mut opt_v = crate::TransferOptions::default();
        opt_v.mode = crate::Mode::Replace;
        opt_v.dest_table = Some(v_dst.clone());
        Box::pin(crate::transfer(&pg_dsn, &pg_dsn, &format!("public.{v_src}"), &opt_v))
            .await
            .expect("view copy must still pass");
        eprintln!("[b236] PASS 4: ordinary VACUUM + INSERT + view copy all passed");

        // 4) Relation absent at snapshot, then created/renamed into place before copy -> MUST FAIL!
        let t_absent = format!("b236_absent_{tag}");
        let t_absent_dst = format!("b236_absent_dst_{tag}");
        sqlx::query(&format!(
            "DROP TABLE IF EXISTS public.\"{t_absent}\", public.\"{t_absent_dst}\""
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let (snap_abs, holder_abs) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{t_absent}\" (id INT PRIMARY KEY, v INT)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO public.\"{t_absent}\" VALUES (1, 100), (2, 200)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let pinned_abs = format!("{pg_dsn}{sep}__apitap_snapshot={snap_abs}");
        let mut opt_abs = crate::TransferOptions::default();
        opt_abs.mode = crate::Mode::Replace;
        opt_abs.dest_table = Some(t_absent_dst.clone());
        let err_abs = Box::pin(crate::transfer(
            &pinned_abs,
            &pg_dsn,
            &format!("public.{t_absent}"),
            &opt_abs,
        ))
        .await
        .expect_err("table created after snapshot must be refused, not silently copied as 0 rows")
        .to_string();
        {
            use sqlx::Connection as _;
            let _ = holder_abs.close().await;
        }
        assert!(
            err_abs.contains("did not exist in the copy snapshot"),
            "unexpected absent-root error: {err_abs}"
        );
        eprintln!("[b236] PASS 5: relation absent in snapshot then created after snapshot refused cleanly");

        // 5) Partitioned table with 0 partitions at snapshot, then first partition created mid-copy -> MUST PASS!
        let t_ep = format!("b236_epart_{tag}");
        let t_ep_p1 = format!("{t_ep}_p1");
        let t_ep_dst = format!("b236_epart_dst_{tag}");
        sqlx::query(&format!(
            "DROP TABLE IF EXISTS public.\"{t_ep}\", public.\"{t_ep_dst}\" CASCADE"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{t_ep}\" (id INT NOT NULL, v INT) PARTITION BY RANGE (id)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let (snap_ep, holder_ep) = export_snapshot(&pg_pool).await.unwrap();
        sqlx::query(&format!(
            "CREATE TABLE public.\"{t_ep_p1}\" PARTITION OF public.\"{t_ep}\" FOR VALUES FROM (1) TO (100)"
        ))
        .execute(&pg_pool)
        .await
        .unwrap();
        let pinned_ep = format!("{pg_dsn}{sep}__apitap_snapshot={snap_ep}");
        let mut opt_ep = crate::TransferOptions::default();
        opt_ep.mode = crate::Mode::Replace;
        opt_ep.dest_table = Some(t_ep_dst.clone());
        Box::pin(crate::transfer(
            &pinned_ep,
            &pg_dsn,
            &format!("public.{t_ep}"),
            &opt_ep,
        ))
        .await
        .expect("empty partitioned table gaining its first partition mid-copy must pass");
        {
            use sqlx::Connection as _;
            let _ = holder_ep.close().await;
        }
        eprintln!("[b236] PASS 6: empty partitioned table gaining first partition mid-copy passed");

        // Cleanup
        let _ = sqlx::query(&format!("DROP VIEW IF EXISTS public.\"{v_src}\""))
            .execute(&pg_pool)
            .await;
        let _ = sqlx::query(&format!(
            "DROP TABLE IF EXISTS public.\"{t_src}\", public.\"{t_dst}\", public.\"{t_part}\", \
             public.\"{p1}\", public.\"{t_part_dst}\", public.\"{v_dst}\", \
             public.\"{t_absent}\", public.\"{t_absent_dst}\", \
             public.\"{t_ep}\", public.\"{t_ep_dst}\" CASCADE"
        ))
        .execute(&pg_pool)
        .await;
    }
}
