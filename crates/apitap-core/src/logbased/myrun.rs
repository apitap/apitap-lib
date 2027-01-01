//! `mode="log_based"` with a **MySQL** source: bootstrap from a consistent
//! read, then drain the binlog in windows — the same shape the Postgres
//! orchestration has, reusing its collapse, appliers and state contract.
//!
//! Bootstrap ordering (the correctness argument): the binlog coordinate is
//! captured BEFORE the full load, so the replayed window overlaps the
//! snapshot instead of skipping past it. Every apply path is idempotent by
//! primary key (last-write-wins upserts, key-set deletes), so re-applying
//! events the load already contains converges to the same rows — the same
//! at-least-once property the Postgres path relies on after a restart.
//!
//! v1 destinations: postgres, clickhouse, mysql. Iceberg needs a source
//! pool the MySQL path does not carry and is refused loudly.

use crate::error::{Error, Result};
use crate::logbased::mysource::{
    self, drain_binlog, fetch_schema, master_position, pack_pos, MySession,
};
use crate::logbased::window::DrainOutcome;
use crate::wire::mywire::MyWire;
use crate::{Mode, TransferOptions};
use sqlx::mysql::{MySqlPool, MySqlPoolOptions};
use std::collections::HashMap;

/// One member of a MySQL CDC group.
pub(crate) struct MyCtx {
    pub table_arg: String,
    /// "db.table" — matches what TABLE_MAP announces.
    pub qualified: String,
    pub dest_table: String,
    pub pk_cols: Vec<String>,
    pub source_id: String,
    /// Catalog schema already fetched in `resolve()` so `drain_binlog` avoids a
    /// duplicate `information_schema.columns` round-trip on the first TABLE_MAP.
    pub schema: crate::wire::mybinlog::TableSchema,
}

/// A replica id derived from the group identity: stable across runs (so a
/// restart reclaims its own stream) and unlikely to collide with a real
/// replica or another apitap group.
/// The `server_id` this run registers as a replica.
///
/// It used to be a pure function of the group, which read as a virtue — the
/// same pipeline always showed up as the same replica — and was in fact a way
/// for a pipeline to strangle itself. MySQL evicts an existing replica the
/// moment a new one registers the SAME id, so two overlapping apitap runs (a
/// schedule that overran, a manual backfill beside the cron, two pipelines off
/// one source) knock each other off the socket in a loop, each dying with a
/// connection reset it cannot explain.
///
/// So the id is now unique per CONNECTION, while keeping the two properties
/// that were load-bearing: it stays out of the low range operators hand out by
/// convention, and it is never 0 (a 0 replica is disconnected at end-of-log).
/// The group's hash still occupies the high bits, so `SHOW REPLICAS` on the
/// source still tells an operator WHICH pipeline a connection belongs to —
/// which was the real value of stability — while the low 16 bits carry a
/// per-connection nonce so two of them can coexist.
pub(crate) fn replica_id(seed: &str) -> u32 {
    let mut h: u32 = 2_166_136_261;
    for b in seed.as_bytes() {
        h ^= *b as u32;
        h = h.wrapping_mul(16_777_619);
    }
    // No RNG dependency for what is a collision-avoidance nonce, not a secret:
    // the clock gives entropy across processes, the pid across siblings started
    // in the same nanosecond, and the counter across connections inside one
    // process.
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0)
        ^ std::process::id()
        ^ NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    0x4000_0000 | (h & 0x3FFF_0000) | (nonce & 0x0000_FFFF)
}

/// Resolve db/table + PK for each member off information_schema.
pub(crate) async fn resolve(
    pool: &MySqlPool,
    default_db: &str,
    tables: &[String],
    single: bool,
    opts: &TransferOptions,
) -> Result<Vec<MyCtx>> {
    let mut out = Vec::with_capacity(tables.len());
    for t in tables {
        let (db, bare) = match t.split_once('.') {
            Some((d, b)) => (d.to_string(), b.to_string()),
            None => (default_db.to_string(), t.clone()),
        };
        // The binlog's TABLE_MAP names a table as the SERVER spells it, and
        // with lower_case_table_names=1 that is lower case: tracked as the
        // user typed it (`bench.Orders`), the table never matched and the
        // drain applied zero changes, forever (MASTER M-44). The catalog's
        // own spelling is the one the binlog uses. The state identity
        // (`source_id`) keeps the user's spelling, so nothing moves on disk.
        let allow_fk = std::env::var("APITAP_MY_ALLOW_FK_CASCADE").is_ok_and(|v| v == "1");
        let schema_fut = fetch_schema(pool, &db, &bare);
        let meta_fut = async {
            if allow_fk {
                let c = sqlx::query_as::<_, (String, String)>(
                    "SELECT CAST(table_schema AS CHAR), CAST(table_name AS CHAR) \
                     FROM information_schema.tables \
                     WHERE table_schema = ? AND table_name = ?",
                )
                .bind(&db)
                .bind(&bare)
                .fetch_optional(pool)
                .await
                .map_err(|e| Error::Transfer(format!("log_based: resolve {db}.{bare}: {e}")))?;
                Ok::<(Option<(String, String)>, Option<(String, String, String, String)>), Error>((
                    c, None,
                ))
            } else {
                let row = sqlx::query_as::<
                    _,
                    (
                        Option<String>,
                        Option<String>,
                        Option<String>,
                        Option<String>,
                        Option<String>,
                        Option<String>,
                    ),
                >(
                    "SELECT \
                       CAST(t.table_schema AS CHAR), \
                       CAST(t.table_name AS CHAR), \
                       CAST(fk.constraint_name AS CHAR), \
                       CAST(fk.referenced_table_name AS CHAR), \
                       CAST(fk.delete_rule AS CHAR), \
                       CAST(fk.update_rule AS CHAR) \
                     FROM (SELECT 1) AS d \
                     LEFT JOIN information_schema.tables AS t \
                       ON t.table_schema = ? AND t.table_name = ? \
                     LEFT JOIN information_schema.referential_constraints AS fk \
                       ON fk.constraint_schema = ? AND fk.table_name = ? \
                      AND (fk.delete_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT') \
                        OR fk.update_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT')) \
                     LIMIT 1",
                )
                .bind(&db)
                .bind(&bare)
                .bind(&db)
                .bind(&bare)
                .fetch_one(pool)
                .await
                .map_err(|e| Error::Transfer(format!("log_based: resolve {db}.{bare}: {e}")))?;
                let canon = match (row.0, row.1) {
                    (Some(s), Some(n)) => Some((s, n)),
                    _ => None,
                };
                let fk = match (row.2, row.3, row.4, row.5) {
                    (Some(cn), Some(rt), Some(dr), Some(ur)) => Some((cn, rt, dr, ur)),
                    _ => None,
                };
                Ok((canon, fk))
            }
        };
        let (schema_res, meta_res) = tokio::join!(schema_fut, meta_fut);
        let (canonical, first_fk) = meta_res?;
        let qualified = match &canonical {
            Some((d, b)) => format!("{d}.{b}"),
            None => format!("{db}.{bare}"),
        };
        let sc = schema_res?;
        let pk_cols: Vec<String> = sc
            .names
            .iter()
            .zip(&sc.key)
            .filter(|(_, k)| **k)
            .map(|(n, _)| n.clone())
            .collect();
        if pk_cols.is_empty() {
            return Err(Error::InvalidInput(format!(
                "log_based: {qualified} has no primary key — updates/deletes \
                 need an identity. Add a PK first."
            )));
        }
        if let Some((name, parent, del, upd)) = first_fk {
            return Err(Error::InvalidInput(format!(
                "log_based: {qualified} is the child of foreign key {name} (ON DELETE {del}, \
                 ON UPDATE {upd}) on {parent}: InnoDB applies those actions to {qualified} without \
                 writing them to the binlog, so its destination would keep rows the source \
                 removed. Use ON DELETE/UPDATE RESTRICT (or NO ACTION) and delete children \
                 explicitly, or set APITAP_MY_ALLOW_FK_CASCADE=1 if {parent}'s rows are never \
                 deleted or re-keyed. And if the key was ADDED while a drain was already \
                 running, the rows it cascaded away in the meantime are missing at the \
                 destination and a plain re-run resumes past them: clear {qualified}'s \
                 _apitap_state row to re-bootstrap it (the admission check cannot see a \
                 key that appears mid-run; the binlog DDL arm is where that closes)"
            )));
        }
        let dest_table = if single {
            opts.dest_table.clone().unwrap_or_else(|| bare.clone())
        } else {
            bare.clone()
        };
        out.push(MyCtx {
            table_arg: t.clone(),
            qualified,
            dest_table,
            pk_cols,
            source_id: format!("mysql:{db}.{bare}"),
            schema: sc,
        });
    }
    Ok(out)
}

/// A tracked table that is the CHILD of a foreign key whose parent's delete
/// or key update cascades, nulls or defaults it. InnoDB applies those inside
/// the storage engine, and the binlog carries only the parent's row events:
/// a parent delete left every cascaded-away child row at the destination,
/// silently (deep review 2, N17). Refused, naming the constraint;
/// `APITAP_MY_ALLOW_FK_CASCADE=1` is for a deployment that knows those
/// parent changes never happen.
#[allow(dead_code)]
async fn refuse_fk_cascade(pool: &MySqlPool, db: &str, bare: &str, qualified: &str) -> Result<()> {
    if std::env::var("APITAP_MY_ALLOW_FK_CASCADE").is_ok_and(|v| v == "1") {
        return Ok(());
    }
    let fks: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT CAST(constraint_name AS CHAR), CAST(referenced_table_name AS CHAR), \
                CAST(delete_rule AS CHAR), CAST(update_rule AS CHAR) \
         FROM information_schema.referential_constraints \
         WHERE constraint_schema = ? AND table_name = ? \
           AND (delete_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT') \
             OR update_rule IN ('CASCADE', 'SET NULL', 'SET DEFAULT'))",
    )
    .bind(db)
    .bind(bare)
    .fetch_all(pool)
    .await
    .map_err(|e| Error::Transfer(format!("log_based: foreign keys of {qualified}: {e}")))?;
    let Some((name, parent, del, upd)) = fks.first() else {
        return Ok(());
    };
    Err(Error::InvalidInput(format!(
        "log_based: {qualified} is the child of foreign key {name} (ON DELETE {del}, \
         ON UPDATE {upd}) on {parent}: InnoDB applies those actions to {qualified} without \
         writing them to the binlog, so its destination would keep rows the source \
         removed. Use ON DELETE/UPDATE RESTRICT (or NO ACTION) and delete children \
         explicitly, or set APITAP_MY_ALLOW_FK_CASCADE=1 if {parent}'s rows are never \
         deleted or re-keyed. And if the key was ADDED while a drain was already \
         running, the rows it cascaded away in the meantime are missing at the \
         destination and a plain re-run resumes past them: clear {qualified}'s \
         _apitap_state row to re-bootstrap it (the admission check cannot see a \
         key that appears mid-run; the binlog DDL arm is where that closes)"
    )))
}

/// Open the control pool a MySQL CDC run needs (coordinates, schemas,
/// prechecks) — separate from the terminal binlog connection.
pub(crate) async fn control_pool(src_url: &str) -> Result<MySqlPool> {
    // Same reason as the read path: the binlog connection is the raw plane,
    // and it must not be the last thing to discover the URL asks for a mode
    // it cannot speak.
    crate::wire::mywire::check_ssl_mode(src_url)?;
    // Same TLS default as the bulk lanes (review P0-4): sqlx's PREFERRED
    // silently falls back to plaintext, which an on-path attacker arranges
    // by declining on the server's behalf.
    let url = crate::dialect::mysql::secure_url(src_url);
    MySqlPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        // Diagnosed against the user's URL, like the bulk lane's connect: the
        // reserved-character and auth-plugin hints apply here too (M-42).
        .map_err(|e| {
            with_tls_hint(
                crate::urlerr::connect_err("log_based: mysql source connect", src_url, e),
                src_url,
            )
        })
}

/// The TLS-default hint the bulk lanes give, when apitap chose the TLS mode
/// itself: the log_based connects said only "server offers none", without
/// naming the ssl-mode=disabled opt-out (P2, R3-16).
fn with_tls_hint(e: Error, src_url: &str) -> Error {
    if crate::dialect::mysql::secure_url(src_url) == src_url {
        return e;
    }
    let hint = crate::dialect::mysql::tls_required_hint(src_url);
    match e {
        Error::Connect(m) => Error::Connect(format!("{m} — {hint}")),
        Error::Transfer(m) => Error::Transfer(format!("{m} — {hint}")),
        other => other,
    }
}

const B388_BASE_INITIAL_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
const B388_MAX_SYNC_DELAY_US: u64 = 1_000_000;
const B388_SEMI_SYNC_MAX_WAIT_TIMEOUT_MS: u64 = 30_000;
const B388_SEMI_SYNC_BUDGET_MARGIN_MS: u64 = 2_000;
const B388_SEMI_SYNC_LONG_BUDGET: std::time::Duration = std::time::Duration::from_secs(30);
const B388_POST_ZERO_SETTLE: std::time::Duration = std::time::Duration::from_millis(250);
const B388_SLEEP_SLICE: std::time::Duration = std::time::Duration::from_millis(50);
const B388_POLL_MAX_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

/// Probe and clock abstraction for the B388 post-`master_position` bootstrap
/// visibility wait so unit tests can drive every timing branch deterministically.
#[async_trait::async_trait]
pub(crate) trait MysqlB388ProbeBackend: Send + Sync {
    async fn query_settings(&self) -> Result<mysource::MysqlB388Settings>;
    async fn query_wait_sessions(&self) -> Result<u64>;
    fn elapsed(&self) -> std::time::Duration;
    fn is_cancelled(&self) -> bool;
    fn cancel_error(&self) -> Error;
    async fn sleep(&self, dur: std::time::Duration);
}

struct PoolB388Backend<'a> {
    pool: &'a MySqlPool,
    ctrl: &'a crate::pipeline::BootstrapCtrl,
    pos_captured_at: std::time::Instant,
}

#[async_trait::async_trait]
impl MysqlB388ProbeBackend for PoolB388Backend<'_> {
    async fn query_settings(&self) -> Result<mysource::MysqlB388Settings> {
        mysource::query_b388_settings(self.pool).await
    }

    async fn query_wait_sessions(&self) -> Result<u64> {
        mysource::query_b388_wait_sessions(self.pool).await
    }

    fn elapsed(&self) -> std::time::Duration {
        self.pos_captured_at.elapsed()
    }

    fn is_cancelled(&self) -> bool {
        self.ctrl.is_cancelled() || crate::shutdown::process_exit_requested()
    }

    fn cancel_error(&self) -> Error {
        self.ctrl.cancel_error()
    }

    async fn sleep(&self, dur: std::time::Duration) {
        tokio::time::sleep(dur).await;
    }
}

async fn b388_sleep_cancellable<B: MysqlB388ProbeBackend + ?Sized>(
    backend: &B,
    mut remaining: std::time::Duration,
) -> Result<()> {
    while !remaining.is_zero() {
        if backend.is_cancelled() {
            return Err(backend.cancel_error());
        }
        let step = remaining.min(B388_SLEEP_SLICE);
        backend.sleep(step).await;
        remaining = remaining.saturating_sub(step);
    }
    if backend.is_cancelled() {
        return Err(backend.cancel_error());
    }
    Ok(())
}

/// Wait after `master_position()` and before copying bootstrap rows so
/// transactions already flushed to the binlog finish committing in InnoDB.
///
/// This narrows the B388 post-flush / pre-commit visibility window without
/// requiring extra server privileges, rather than providing an unconditional
/// mathematical guarantee.
pub(crate) async fn wait_for_mysql_bootstrap_visibility<B: MysqlB388ProbeBackend + ?Sized>(
    backend: &B,
) -> Result<()> {
    if backend.is_cancelled() {
        return Err(backend.cancel_error());
    }
    let settings = backend.query_settings().await?;
    let sync_delay_us = settings.sync_delay_us.min(B388_MAX_SYNC_DELAY_US);
    let initial_delay = B388_BASE_INITIAL_DELAY + std::time::Duration::from_micros(sync_delay_us);
    while let Some(rem) = initial_delay.checked_sub(backend.elapsed()) {
        if rem.is_zero() {
            break;
        }
        if backend.is_cancelled() {
            return Err(backend.cancel_error());
        }
        backend.sleep(rem.min(B388_SLEEP_SLICE)).await;
    }
    if backend.is_cancelled() {
        return Err(backend.cancel_error());
    }
    if !settings.semi_sync_active {
        return Ok(());
    }

    let budget = if settings.semi_sync_timeout_ms <= B388_SEMI_SYNC_MAX_WAIT_TIMEOUT_MS {
        // MySQL `ordered_commit` (binlog.cc) holds `LOCK_commit` during `AFTER_SYNC`, so a
        // second already-flushed group-commit batch can queue behind `LOCK_commit` and start
        // a fresh full `rpl_semi_sync_*_timeout` wait once the first batch finishes.
        std::time::Duration::from_millis(
            settings
                .semi_sync_timeout_ms
                .saturating_mul(2)
                .saturating_add(B388_SEMI_SYNC_BUDGET_MARGIN_MS),
        )
    } else {
        B388_SEMI_SYNC_LONG_BUDGET
    };

    let mut poll_interval = B388_SLEEP_SLICE;
    loop {
        if backend.is_cancelled() {
            return Err(backend.cancel_error());
        }
        let mut wait_sessions = backend.query_wait_sessions().await?;
        if wait_sessions == 0 {
            // Brief settle pause so ha_commit_low() finishes after semi-sync ACK, then
            // re-read once to catch a queued second group-commit batch entering AFTER_SYNC.
            b388_sleep_cancellable(backend, B388_POST_ZERO_SETTLE).await?;
            if backend.is_cancelled() {
                return Err(backend.cancel_error());
            }
            wait_sessions = backend.query_wait_sessions().await?;
            if wait_sessions == 0 {
                return Ok(());
            }
            poll_interval = B388_SLEEP_SLICE;
        }
        let elapsed = backend.elapsed();
        if elapsed >= budget {
            if settings.semi_sync_timeout_ms <= B388_SEMI_SYNC_MAX_WAIT_TIMEOUT_MS {
                // Any transaction already in AFTER_SYNC (or queued behind LOCK_commit) at
                // master_position has either received ACK or timed out and committed locally.
                return Ok(());
            }
            return Err(Error::Transfer(format!(
                "log_based: mysql semi-sync replication still has {wait_sessions} waiting \
                 session(s) after {}s (rpl_semi_sync timeout={}ms) following bootstrap \
                 binlog coordinate capture; aborting before modifying destination so the \
                 next run retries once replicas catch up",
                budget.as_secs(),
                settings.semi_sync_timeout_ms,
            )));
        }
        let sleep_for = poll_interval.min(budget.saturating_sub(elapsed));
        b388_sleep_cancellable(backend, sleep_for).await?;
        poll_interval = (poll_interval * 2).min(B388_POLL_MAX_INTERVAL);
    }
}

/// First run: read each member's ordered source column list BEFORE capturing
/// the binlog coordinate, then full-load every member. Returns
/// `(watermark, bootstrap_cols, per-table (rows, parallel))` — the caller
/// writes the state rows atomically, so no destination handle needs to cross
/// into here.
pub(crate) async fn bootstrap<F, Fut>(
    pool: &MySqlPool,
    ctxs: &[MyCtx],
    opts: &TransferOptions,
    ctrl: &crate::pipeline::BootstrapCtrl,
    mut full_load: F,
) -> Result<(
    u64,
    Vec<(Vec<String>, Vec<crate::wire::mybinlog::ColCharset>)>,
    Vec<(u64, usize)>,
)>
where
    F: FnMut(String, TransferOptions) -> Fut,
    Fut: std::future::Future<Output = Result<(u64, usize)>>,
{
    if ctrl.is_cancelled() {
        return Err(ctrl.cancel_error());
    }
    mysource::precheck(pool).await?;
    // Capture each member's ordered source column list and charset signature
    // BEFORE and AFTER reading the binlog position (up to 3 attempts) so the
    // persisted state is guaranteed to match the stored bootstrap watermark.
    let mut stable: Option<(
        u64,
        Vec<(Vec<String>, Vec<crate::wire::mybinlog::ColCharset>)>,
        std::time::Instant,
    )> = None;
    for _ in 0..3 {
        if ctrl.is_cancelled() {
            return Err(ctrl.cancel_error());
        }
        let mut before_cols = Vec::with_capacity(ctxs.len());
        for c in ctxs {
            let (db, bare) = c.qualified.split_once('.').ok_or_else(|| {
                Error::Transfer(format!("log_based: invalid qualified table '{}'", c.qualified))
            })?;
            let sc = fetch_schema(pool, db, bare).await?;
            before_cols.push((sc.names, sc.charsets));
        }
        // BEFORE the load — see the module docs on why overlap beats a gap.
        let (file, pos) = master_position(pool).await?;
        let pos_captured_at = std::time::Instant::now();
        let mut after_cols = Vec::with_capacity(ctxs.len());
        for c in ctxs {
            let (db, bare) = c.qualified.split_once('.').ok_or_else(|| {
                Error::Transfer(format!("log_based: invalid qualified table '{}'", c.qualified))
            })?;
            let sc = fetch_schema(pool, db, bare).await?;
            after_cols.push((sc.names, sc.charsets));
        }
        if before_cols == after_cols {
            stable = Some((pack_pos(&file, pos), before_cols, pos_captured_at));
            break;
        }
    }
    let (mark, bootstrap_cols, pos_captured_at) = stable.ok_or_else(|| {
        Error::Transfer(
            "log_based: source table columns changed repeatedly while capturing bootstrap \
             binlog position — retry once DDL finishes"
                .into(),
        )
    })?;

    // Wait strictly AFTER the stable master_position() and strictly BEFORE any
    // bootstrap SELECT copies rows.
    let b388_backend = PoolB388Backend {
        pool,
        ctrl,
        pos_captured_at,
    };
    wait_for_mysql_bootstrap_visibility(&b388_backend).await?;

    match crate::logbased::run::run_bounded_bootstrap(
        ctxs,
        1,
        |_idx, c| {
            let mut o2 = opts.clone();
            o2.mode = Mode::Replace;
            o2.dest_table = Some(c.dest_table.clone());
            // `slots` belongs to the CDC group, never to the bulk full-load leg
            // (which rejects it loudly if it leaks through).
            o2.slots = None;
            // The changelog's clauses belong to the rebuild, not to the bulk load's
            // table, and the per-table dicts are resolved by the caller — see
            // `run::strip_changelog_ddl`.
            o2.order_by_per_table.clear();
            o2.partition_by_per_table.clear();
            if o2.changelog {
                o2.order_by = None;
                o2.partition_by = None;
            }
            crate::progress::set_label(&c.table_arg);
            let qualified = c.qualified.clone();
            let fut = full_load(c.table_arg.clone(), o2);
            async move {
                let r = fut.await.map_err(|e| {
                    if matches!(&e, Error::Fenced(_)) {
                        e
                    } else {
                        Error::Transfer(format!(
                            "log_based: bootstrap of {qualified} failed (no state written; re-run \
                             re-bootstraps the group): {e}"
                        ))
                    }
                })?;
                crate::progress::table_done();
                Ok(r)
            }
        },
        || ctrl.is_cancelled(),
        || ctrl.cancel(),
        crate::pipeline::is_bootstrap_sibling_cancel,
    )
    .await
    {
        crate::logbased::run::BoundedOutcome::Done(out) => Ok((mark, bootstrap_cols, out)),
        crate::logbased::run::BoundedOutcome::Failed(_, e) => {
            if matches!(&e, Error::Fenced(_)) || ctrl.is_fenced() {
                return Err(Error::Fenced(
                    ctrl.fenced_reason().unwrap_or_else(|| e.to_string()),
                ));
            }
            if let Some((first_tbl, first_msg)) = ctrl.first_err() {
                let qualified = ctxs
                    .iter()
                    .find(|c| c.table_arg == first_tbl || c.qualified == first_tbl)
                    .map(|c| c.qualified.as_str())
                    .unwrap_or(first_tbl.as_str());
                return Err(Error::Transfer(format!(
                    "log_based: bootstrap of {qualified} failed (no state written; re-run \
                     re-bootstraps the group): {first_msg}"
                )));
            }
            Err(e)
        }
        crate::logbased::run::BoundedOutcome::Stopped => Err(ctrl.cancel_error()),
    }
}

/// Later runs: drain windows from `start` to the live stop-line, handing
/// each window to `apply_window` (which lands it and returns once every
/// destination committed) before the next window is drained.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn drain_windows(
    src_url: &str,
    pool: &MySqlPool,
    ctxs: &[MyCtx],
    start: u64,
    // Stop no later than this (the next member position above `start`,
    // MASTER review M-55): no window straddles a member's position. A capped
    // pass does not follow.
    cap: Option<u64>,
    group_seed: &str,
    max_secs: u64,
    max_buf_bytes: usize,
    changelog: bool,
    win_tx: tokio::sync::mpsc::Sender<DrainOutcome>,
    // Incremental views: keep each update's old image (`Changes::olds`).
    keep_old: bool,
    // ClickHouse replica mode: scan full single-int-PK binlog rows zero-copy
    // as `TupleCells::BinlogRaw` and transcode directly to ClickHouse RowBinary.
    raw_binlog: bool,
    // Case-sensitive destination column names (ClickHouse, Postgres): treat
    // case-only renames (`Email` -> `email`) as column renames on CDC.
    dest_case_sensitive: bool,
    // Optional in-flight apply RAM backpressure (live-RAM 1-window collapse on
    // raw-binlog ClickHouse cages).
    inflight: Option<(
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        std::sync::Arc<tokio::sync::Notify>,
    )>,
    col_states: HashMap<String, mysource::MyColState>,
    dest_user_cols: HashMap<String, Vec<String>>,
    member_floors: HashMap<String, u64>,
    refused_tables: Option<std::sync::Arc<std::sync::Mutex<Vec<(String, Option<(String, String)>)>>>>,
) -> Result<(u64, HashMap<String, String>)> {
    let (pre_res, pos_res) = tokio::join!(mysource::precheck(pool), master_position(pool));
    pre_res?;
    let (live_file, live_pos) = pos_res?;
    let live = pack_pos(&live_file, live_pos);
    let mut stop_line = cap.map_or(live, |c| c.min(live));
    let at_live = cap.is_none_or(|c| c >= live);
    // Follow mode (the MySQL twin of the Postgres lane's APITAP_FOLLOW_SECS):
    // the binlog drain kept a pass loop of its own — measured 196 passes in
    // 91 s at 20k/s — so the session/setup cost dominated exactly as it did on
    // the PG side before follow. One session, a rolling stop line.
    let follow = crate::logbased::run::follow_secs()
        .filter(|_| cap.is_none())
        .map(|secs| std::time::Instant::now() + std::time::Duration::from_secs(secs));
    // A watermark AHEAD of the server's own position is not "up to date" — it
    // is impossible on a log that only grows. Either the binlog was reset or
    // rebuilt (RESET MASTER, a restored dump, a rebuilt replica), or this URL
    // now points at a DIFFERENT server whose numbering is its own. Both mean
    // the changes between the two positions are unreachable, and both used to
    // exit through the "nothing to do" path below: a silent hole, reported as
    // success with zero changes. Found by a release smoke doing exactly that.
    if start > live {
        let (want_idx, want_pos) = mysource::unpack(start);
        return Err(Error::InvalidInput(format!(
            "log_based: the stored position ({}, {want_pos}) is AHEAD of the \
             server's current one ({live_file}, {live_pos}). A binlog only \
             grows, so this server's log was reset or rebuilt (RESET MASTER, a \
             restored backup, a re-created replica), or this URL now points at \
             a different server. Either way the changes in between are not on \
             this server and cannot be drained — resuming would report success \
             while skipping them. Recovery is a fresh bootstrap: clear this \
             table's apitap state on the destination and re-run.",
            mysource::file_name(&prefix_of(&live_file), want_idx)
        )));
    }
    if start >= stop_line {
        let mut final_col_updates = HashMap::new();
        // When caught up to the live position captured AFTER resolve(),
        // every member's resolve() catalog is proved (never when capped by `cap`).
        if at_live {
            for c in ctxs {
                let prev = col_states.get(&c.qualified);
                let dcols = dest_user_cols.get(&c.qualified).map(Vec::as_slice);
                let next_opt = mysource::next_mysql_col_state(
                    prev,
                    Some(&c.schema.names),
                    Some(&c.schema.names),
                    dcols,
                    None,
                    false,
                    false,
                    true,
                );
                let upgraded = match (next_opt, prev) {
                    (Some(next), _) => {
                        let n = next.col_count();
                        if n > 0 && c.schema.charsets.len() >= n {
                            let with_cs = next.with_charsets(&c.schema.charsets[..n]);
                            (prev != Some(&with_cs)).then_some(with_cs)
                        } else {
                            (prev != Some(&next)).then_some(next)
                        }
                    }
                    (None, Some(p)) if !p.refused && p.cs.is_none() => {
                        let n = p.col_count();
                        if n > 0 && c.schema.charsets.len() >= n {
                            let with_cs = p.with_charsets(&c.schema.charsets[..n]);
                            (p != &with_cs).then_some(with_cs)
                        } else {
                            None
                        }
                    }
                    (None, _) => None,
                };
                if let Some(next) = upgraded {
                    final_col_updates.insert(c.qualified.clone(), next.to_json());
                }
            }
        }
        return Ok((start, final_col_updates));
    }

    let (idx, pos) = mysource::unpack(start);
    let prefix = live_file
        .rsplit_once('.')
        .map(|(p, _)| p.to_string())
        .unwrap_or_else(|| "binlog".into());
    let start_file = mysource::file_name(&prefix, idx.max(1));
    // Position 4 is the first event after a file's magic header.
    let start_pos = pos.max(4);

    // Resuming into a purged binlog is a HOLE, not a hiccup: check AND emit
    // the retention gauge in ONE `SHOW BINARY LOGS` round-trip before opening
    // the binlog stream, so the user gets the reason and the remedy instead of
    // MySQL's error 1236.
    if !mysource::check_and_report_binlog(pool, &start_file, start > 0).await? {
        return Err(Error::InvalidInput(format!(
            "log_based: the binlog this run must resume from ({start_file}, position {start_pos}) is no longer on the server — it was purged by the server's own retention (binlog_expire_logs_seconds / expire_logs_days / PURGE BINARY LOGS) while this table was not being drained. Every change between that position and now is gone from the log, so resuming would skip them silently. Recovery is a fresh bootstrap: clear this table's apitap state on the destination and re-run. To prevent it, keep binlog retention longer than the longest gap between runs."
        )));
    }

    // The raw binlog plane gets the same default (review P0-4): mywire's
    // own default is PREFERRED{explicit:false}, a silent downgrade.
    // Overlap `MyWire::connect` with the pool's `(WHO, @@global.binlog_checksum)`
    // probe in one round-trip.
    const WHO: &str = "SELECT CONCAT(@@hostname, ':', @@port, ':', @@server_id)";
    let wire_url = crate::dialect::mysql::secure_url(src_url);
    let (w_res, pool_probe) = tokio::join!(
        MyWire::connect(&wire_url),
        sqlx::query_as::<_, (String, String, String)>(
            "SELECT CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR), \
                    CAST(@@global.binlog_checksum AS CHAR), \
                    CAST(VERSION() AS CHAR)",
        )
        .fetch_one(pool),
    );
    let mut w = w_res.map_err(|e| with_tls_hint(e, src_url))?;
    let (pool_side, global_checksum, server_version) =
        pool_probe.map_err(|e| Error::Transfer(format!("probe server identity: {e}")))?;
    // The binlog connection must be on the server the pool read the schema,
    // the positions and the bootstrap from. Behind a load balancer or a
    // Galera VIP each connection may land on a different node, whose binlog
    // has other files at other positions: the dump would stream another
    // server's history against this one's watermark (MASTER M-43).
    let wire_side = w.query_text(WHO).await?.unwrap_or_default();
    if wire_side != pool_side {
        return Err(Error::InvalidInput(format!(
            "log_based: the binlog connection reached a different server ({wire_side}) than \
             the rest of this run ({pool_side}) — the source URL points at a load balancer or \
             a VIP that spreads connections over several nodes. A binlog position means \
             nothing on another node. Point log_based at one server directly"
        )));
    }
    w.binlog_dump(
        replica_id(group_seed),
        &start_file,
        start_pos,
        crate::logbased::mysource::HEARTBEAT_SECS,
    )
    .await?;

    let mut sess = MySession {
        no_checksum: global_checksum.eq_ignore_ascii_case("NONE"),
        file: start_file,
        tracked: ctxs
            .iter()
            .map(|c| (c.qualified.clone(), c.pk_cols.clone()))
            .collect::<HashMap<_, _>>(),
        keep_old,
        raw_binlog,
        dest_case_sensitive,
        col_states,
        dest_user_cols,
        member_floors,
        refused_tables,
        is_mariadb: mysource::is_mariadb_version(&server_version),
        ..Default::default()
    };
    for c in ctxs {
        let l = std::sync::Arc::new(crate::logbased::window::Layout::from_mysql(
            &c.qualified,
            &c.schema,
            &c.pk_cols,
        )?);
        sess.st.schemas.insert(c.qualified.clone(), c.schema.clone());
        // `c.schema` was read in `resolve()` strictly BEFORE `master_position`
        // captured `live`. Record proof ONLY when not capped below `live`
        // (`at_live == true`).
        if at_live {
            sess.col_proofs
                .insert(c.qualified.clone(), c.schema.names.clone());
        }
        let init_live = match sess.col_states.get(&c.qualified) {
            Some(st) => st.initial_live_cols(&c.schema.names),
            None => mysource::LiveColState::LegacyFallback,
        };
        sess.live_cols.insert(c.qualified.clone(), init_live);
        sess.layouts.insert(c.qualified.clone(), l);
    }

    let cage = crate::pipeline::mem_limit_bytes();
    let cage_dyn_cap: Option<usize> = if raw_binlog
        && !changelog
        && !keep_old
        && std::env::var("APITAP_CDC_WINDOW_BYTES").is_err()
    {
        let held = crate::logbased::drain::anon_now_bytes().unwrap_or(40 << 20);
        mysource::mysql_live_ram_cap(cage, held)
    } else {
        None
    };

    let mut watermark = start;
    let mut verify_rounds: u8 = 0;
    let mut stalled_windows: u8 = 0;
    let mut final_col_updates: HashMap<String, String> = HashMap::new();
    loop {
        if let (Some((ref inflight_bytes, ref notify)), Some(cap)) = (&inflight, cage_dyn_cap) {
            let reserve = mysource::mysql_inflight_reserve(cap, cage);
            let should_wait = || {
                let cur = inflight_bytes.load(std::sync::atomic::Ordering::Acquire);
                cur.saturating_add(reserve) > cap
                    || (cur > 0
                        && mysource::mysql_anon_rss_over_limit(
                            cage,
                            crate::logbased::drain::anon_now_bytes(),
                        ))
            };
            while should_wait() {
                let notified = notify.notified();
                if !should_wait() {
                    break;
                }
                notified.await;
            }
        }
        let o = drain_binlog(
            &mut w,
            pool,
            &mut sess,
            watermark,
            stop_line,
            max_secs,
            max_buf_bytes,
            changelog,
            inflight.as_ref().map(|(b, _)| b.as_ref()),
        )
        .await?;
        let hit_budget = o.hit_budget;
        let end = o.id.end();
        let nothing_sent = end == watermark && o.is_empty() && o.mysql_col_updates.is_empty();
        // Guard against an infinite loop of empty deadline-only windows (e.g.
        // heartbeat-only stream that never advances past `stop_line`). Only
        // count when nothing was sent and no spilled transaction is replaying
        // chunks (`sess.replay.is_none()`); any row or position progress resets.
        if !nothing_sent || end > watermark {
            stalled_windows = 0;
        } else if hit_budget && sess.replay.is_none() {
            stalled_windows = stalled_windows.saturating_add(1);
            if stalled_windows >= 3 {
                let msg = format!(
                    "mysql binlog: 3 consecutive windows without position progress \
                     (watermark={watermark}, target={stop_line}); ending cycle early \
                     without advancing column state"
                );
                crate::progress::note(&msg);
                eprintln!("[log_based] {msg}");
                break;
            }
        }
        if !nothing_sent {
            let est = o.ram_bytes_est();
            if let Some((ref inflight_bytes, _)) = inflight {
                inflight_bytes.fetch_add(est, std::sync::atomic::Ordering::AcqRel);
            }
            if win_tx.send(o).await.is_err() {
                if let Some((ref inflight_bytes, ref notify)) = inflight {
                    inflight_bytes.fetch_sub(est, std::sync::atomic::Ordering::AcqRel);
                    notify.notify_waiters();
                }
                // Apply task died — its JoinHandle carries the real error.
                break;
            }
            watermark = end;
            // A long catch-up drains window after window; the number says which
            // one is running, so a stalled run is distinguishable from a slow one.
            crate::progress::next_window();
        }
        if !hit_budget {
            // If any tracked table lost its proof during this cycle (and we
            // are not capped by `cap`), run up to 3 verification rounds: read
            // fresh R', then read fresh P'; if P' == watermark, R' is proved
            // immediately; if P' > watermark, drain to P'.
            if at_live && watermark >= stop_line && verify_rounds < 3 {
                let unproved: Vec<String> = ctxs
                    .iter()
                    .filter(|c| {
                        !sess.col_proofs.contains_key(&c.qualified)
                            && !sess
                                .member_floors
                                .get(&c.qualified)
                                .is_some_and(|&fl| watermark <= fl)
                            && !sess
                                .col_states
                                .get(&c.qualified)
                                .is_some_and(|st| st.refused)
                    })
                    .map(|c| c.qualified.clone())
                    .collect();
                if !unproved.is_empty() {
                    verify_rounds += 1;
                    for q in &unproved {
                        if let Some((db, bare)) = q.split_once('.') {
                            let sc = fetch_schema(pool, db, bare).await?;
                            // Keep `col_proofs` strictly separate from `st.schemas`
                            // and `layouts`: populate `st.schemas` only when absent
                            // (never overwrite an active schema or drop `layouts`).
                            sess.col_proofs.insert(q.clone(), sc.names.clone());
                            sess.st.schemas.entry(q.clone()).or_insert(sc);
                        }
                    }
                    let (lf, lp) = master_position(pool).await?;
                    let p_new = pack_pos(&lf, lp);
                    if p_new > watermark {
                        stop_line = p_new;
                        continue;
                    }
                    // P' == watermark: zero new binlog events -> R' is proved!
                    for q in &unproved {
                        let prev = sess.col_states.get(q);
                        let proof = sess.col_proofs.get(q).map(Vec::as_slice);
                        let dcols = sess.dest_user_cols.get(q).map(Vec::as_slice);
                        if let Some(p) = proof {
                            sess.live_cols
                                .insert(q.clone(), mysource::LiveColState::Exact(p.to_vec()));
                        }
                        if let Some(next) = mysource::next_mysql_col_state(
                            prev,
                            proof,
                            proof,
                            dcols,
                            None,
                            false,
                            sess.ddl_seen_in_stream.contains(q),
                            true,
                        ) {
                            let json = next.to_json();
                            sess.col_states.insert(q.clone(), next);
                            final_col_updates.insert(q.clone(), json);
                        }
                    }
                }
            }
            let Some(deadline) = follow else {
                if nothing_sent || watermark >= stop_line || end < stop_line {
                    break;
                }
                continue;
            };
            if crate::shutdown::requested() || std::time::Instant::now() >= deadline {
                break;
            }
            let (lf, lp) = master_position(pool).await?;
            let probe = pack_pos(&lf, lp);
            if probe > stop_line {
                // Follow mode: re-read every tracked table's catalog strictly
                // BEFORE capturing the new stop_line so proof stays exact.
                // Keep `col_proofs` strictly separate from `st.schemas` and
                // `layouts` so cached TABLE_MAP entries never outlive layouts.
                for c in ctxs {
                    if let Some((db, bare)) = c.qualified.split_once('.') {
                        let sc = fetch_schema(pool, db, bare).await?;
                        sess.col_proofs.insert(c.qualified.clone(), sc.names.clone());
                        sess.st.schemas.entry(c.qualified.clone()).or_insert(sc);
                    }
                }
                let (lf2, lp2) = master_position(pool).await?;
                let p2 = pack_pos(&lf2, lp2);
                stop_line = p2.max(probe);
                verify_rounds = 0;
            } else if nothing_sent || watermark >= stop_line {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            continue;
        }
    }
    Ok((watermark, final_col_updates))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P2/R3-16: a defaulted TLS mode's failure names the opt-out; an
    /// explicit mode's does not get the hint.
    #[test]
    fn a_defaulted_tls_failure_names_the_opt_out() {
        let e = || {
            Error::Connect("mysql wire: ssl-mode requires TLS but the server offers none".into())
        };
        let m = with_tls_hint(e(), "mysql://u:p@db.example/x").to_string();
        assert!(m.contains("ssl-mode=disabled"), "{m}");
        let m = with_tls_hint(e(), "mysql://u:p@db.example/x?ssl-mode=required").to_string();
        assert!(!m.contains("ssl-mode=disabled"), "{m}");
    }

    #[test]
    fn replica_ids_are_unique_grouped_and_high() {
        let a = replica_id("apitap_g_abc");
        let b = replica_id("apitap_g_abd");
        // The property that changed, and the reason: two connections of the
        // SAME pipeline must not collide, because MySQL evicts the previous
        // replica holding that id.
        assert_ne!(a, replica_id("apitap_g_abc"), "unique per connection");
        // The property that survived: the group is still legible in the id, so
        // SHOW REPLICAS still says which pipeline a connection belongs to.
        assert_eq!(a & 0x3FFF_0000, replica_id("apitap_g_abc") & 0x3FFF_0000);
        assert_ne!(a & 0x3FFF_0000, b & 0x3FFF_0000, "different groups differ");
        for id in [a, b, replica_id("x")] {
            assert!(id >= 0x4000_0000, "stays out of the hand-assigned range");
            assert_ne!(id, 0, "0 gets disconnected at end-of-log");
        }
    }

    struct MockB388Backend {
        settings: mysource::MysqlB388Settings,
        wait_seq: std::sync::Mutex<std::collections::VecDeque<u64>>,
        poll_calls: std::sync::atomic::AtomicUsize,
        elapsed_us: std::sync::atomic::AtomicU64,
        cancel_after_ms: Option<u64>,
    }

    impl MockB388Backend {
        fn new(
            settings: mysource::MysqlB388Settings,
            wait_seq: &[u64],
            cancel_after_ms: Option<u64>,
        ) -> Self {
            Self {
                settings,
                wait_seq: std::sync::Mutex::new(wait_seq.iter().copied().collect()),
                poll_calls: std::sync::atomic::AtomicUsize::new(0),
                elapsed_us: std::sync::atomic::AtomicU64::new(0),
                cancel_after_ms,
            }
        }

        fn polls(&self) -> usize {
            self.poll_calls.load(std::sync::atomic::Ordering::Relaxed)
        }
    }

    #[async_trait::async_trait]
    impl MysqlB388ProbeBackend for MockB388Backend {
        async fn query_settings(&self) -> Result<mysource::MysqlB388Settings> {
            Ok(self.settings.clone())
        }

        async fn query_wait_sessions(&self) -> Result<u64> {
            self.poll_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let mut q = self.wait_seq.lock().unwrap();
            if q.len() > 1 {
                Ok(q.pop_front().unwrap())
            } else {
                Ok(q.front().copied().unwrap_or(0))
            }
        }

        fn elapsed(&self) -> std::time::Duration {
            std::time::Duration::from_micros(
                self.elapsed_us.load(std::sync::atomic::Ordering::Relaxed),
            )
        }

        fn is_cancelled(&self) -> bool {
            self.cancel_after_ms
                .is_some_and(|ms| self.elapsed() >= std::time::Duration::from_millis(ms))
        }

        fn cancel_error(&self) -> Error {
            Error::Transfer("bootstrap cancelled".into())
        }

        async fn sleep(&self, dur: std::time::Duration) {
            self.elapsed_us
                .fetch_add(dur.as_micros() as u64, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn b388_semi_sync_off_zero_sync_delay_waits_1s() {
        let mock = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: false,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 0,
            },
            &[],
            None,
        );
        wait_for_mysql_bootstrap_visibility(&mock).await.unwrap();
        assert_eq!(mock.elapsed(), std::time::Duration::from_secs(1));
        assert_eq!(mock.polls(), 0);
    }

    #[tokio::test]
    async fn b388_semi_sync_off_1s_sync_delay_waits_2s() {
        let mock = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: false,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 1_000_000,
            },
            &[],
            None,
        );
        wait_for_mysql_bootstrap_visibility(&mock).await.unwrap();
        assert_eq!(mock.elapsed(), std::time::Duration::from_secs(2));
        assert_eq!(mock.polls(), 0);
    }

    #[tokio::test]
    async fn b388_semi_sync_on_polls_until_zero_then_settles_250ms() {
        let mock = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: true,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 0,
            },
            &[2, 1, 0, 0],
            None,
        );
        wait_for_mysql_bootstrap_visibility(&mock).await.unwrap();
        // 1000ms initial + 50ms poll1 + 100ms poll2 + 250ms post-zero settle + confirm-zero poll = 1400ms.
        assert_eq!(mock.polls(), 4);
        assert_eq!(mock.elapsed(), std::time::Duration::from_millis(1_400));
    }

    #[tokio::test]
    async fn b388_semi_sync_on_two_consecutive_batches_rechecks_after_250ms() {
        // First group clears (0), 250ms later a queued second group enters AFTER_SYNC (1),
        // then clears (0) and confirms 0 after another 250ms settle.
        let mock = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: true,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 0,
            },
            &[1, 0, 1, 0, 0],
            None,
        );
        wait_for_mysql_bootstrap_visibility(&mock).await.unwrap();
        assert_eq!(mock.polls(), 5);
        // 1000ms initial + 50ms (1->0) + 250ms settle (re-read sees 1) + 50ms (1->0) + 250ms settle (re-read sees 0) = 1600ms.
        assert_eq!(mock.elapsed(), std::time::Duration::from_millis(1_600));
    }

    #[tokio::test]
    async fn b388_semi_sync_on_10s_timeout_waits_full_22s_then_proceeds() {
        let mock = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: true,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 0,
            },
            &[2],
            None,
        );
        wait_for_mysql_bootstrap_visibility(&mock).await.unwrap();
        assert_eq!(mock.elapsed(), std::time::Duration::from_secs(22));
        assert!(mock.polls() > 1);
    }

    #[tokio::test]
    async fn b388_semi_sync_on_60s_timeout_fails_closed_at_30s() {
        let mock = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: true,
                semi_sync_timeout_ms: 60_000,
                sync_delay_us: 0,
            },
            &[3],
            None,
        );
        let err = wait_for_mysql_bootstrap_visibility(&mock)
            .await
            .expect_err("long semi-sync timeout with active waiters must fail closed");
        let msg = err.to_string();
        assert_eq!(mock.elapsed(), std::time::Duration::from_secs(30));
        assert!(
            !msg.to_ascii_uppercase().contains("PROCESS"),
            "error must not mention PROCESS: {msg}"
        );
        assert!(
            !msg.to_ascii_uppercase().contains("GRANT"),
            "error must not mention GRANT: {msg}"
        );
    }

    #[test]
    fn b388_parses_source_and_legacy_master_names() {
        let kv = |pairs: &[(&str, &str)]| -> Vec<(String, String)> {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect()
        };

        // MySQL 8.0.26+ source_* names preferred over master_* names.
        let s = mysource::parse_b388_settings(
            &kv(&[
                ("rpl_semi_sync_master_enabled", "OFF"),
                ("rpl_semi_sync_source_enabled", "ON"),
                ("rpl_semi_sync_master_timeout", "60000"),
                ("rpl_semi_sync_source_timeout", "15000"),
                ("binlog_group_commit_sync_delay", "2500000"),
            ]),
            &kv(&[
                ("Rpl_semi_sync_master_status", "OFF"),
                ("Rpl_semi_sync_source_status", "true"),
            ]),
        );
        assert!(s.semi_sync_active);
        assert_eq!(s.semi_sync_timeout_ms, 15_000);
        assert_eq!(s.sync_delay_us, 1_000_000);

        // Legacy MySQL / MariaDB master_* names and default 10s timeout when missing.
        let legacy = mysource::parse_b388_settings(
            &kv(&[("rpl_semi_sync_master_enabled", "1")]),
            &kv(&[("Rpl_semi_sync_master_status", "ON")]),
        );
        assert!(legacy.semi_sync_active);
        assert_eq!(legacy.semi_sync_timeout_ms, 10_000);
        assert_eq!(legacy.sync_delay_us, 0);

        // Enabled ON + status OFF => not active.
        let inactive = mysource::parse_b388_settings(
            &kv(&[("rpl_semi_sync_source_enabled", "ON")]),
            &kv(&[("Rpl_semi_sync_source_status", "OFF")]),
        );
        assert!(!inactive.semi_sync_active);

        // wait_sessions prefers source_wait_sessions over master_wait_sessions.
        assert_eq!(
            mysource::parse_b388_wait_sessions(&kv(&[
                ("Rpl_semi_sync_master_wait_sessions", "9"),
                ("Rpl_semi_sync_source_wait_sessions", "2"),
            ])),
            2
        );
        assert_eq!(
            mysource::parse_b388_wait_sessions(&kv(&[(
                "Rpl_semi_sync_master_wait_sessions",
                "4",
            )])),
            4
        );
    }

    #[tokio::test]
    async fn b388_graceful_stop_aborts_cleanly_during_initial_and_poll_wait() {
        // Cancel during initial 1s pause.
        let mock_initial = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: false,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 0,
            },
            &[],
            Some(150),
        );
        let err = wait_for_mysql_bootstrap_visibility(&mock_initial)
            .await
            .expect_err("must abort on cancel during initial pause");
        assert!(err.to_string().contains("cancelled"));
        assert_eq!(mock_initial.elapsed(), std::time::Duration::from_millis(150));

        // Cancel during semi-sync wait_sessions polling.
        let mock_poll = MockB388Backend::new(
            mysource::MysqlB388Settings {
                semi_sync_active: true,
                semi_sync_timeout_ms: 10_000,
                sync_delay_us: 0,
            },
            &[2],
            Some(1_150),
        );
        let err = wait_for_mysql_bootstrap_visibility(&mock_poll)
            .await
            .expect_err("must abort on cancel during semi-sync polling");
        assert!(err.to_string().contains("cancelled"));
        assert_eq!(mock_poll.elapsed(), std::time::Duration::from_millis(1_150));
    }
}

/// The `binlog`/`mariadb-bin` part of a binlog file name.
fn prefix_of(file: &str) -> String {
    file.rsplit_once('.')
        .map(|(p, _)| p.to_string())
        .unwrap_or_else(|| "binlog".into())
}
