//! MySQL 8.0 consistent-snapshot 4-way binary `MyWire` → ClickHouse `RowBinary`
//! delta + 1-column PK anti-diff catch-up accelerator for single-table ClickHouse
//! `ReplacingMergeTree(_apitap_ver, _apitap_deleted)` replica drains.
//!
//! On high-churn catch-up backlogs where the binlog holds many times more dead
//! overwritten row versions than the live table (`backlog >= 32 MiB`,
//! `table_rows <= 600_000`, `backlog >= data_length.max(16 MiB)`), reading 700+ MiB
//! of binlog row images over TCP burns > 1.3 CPU-s inside a 0.5-core cage.
//! Instead, this module:
//! 1. Verifies binlog continuity (`check_and_report_binlog` — preserving purged-binlog
//!    refusal), InnoDB `TABLE_ID` continuity (detecting `TRUNCATE` / `DROP+CREATE` /
//!    `OPTIMIZE` / rebuild DDL), exact 1-to-1 MySQL→ClickHouse column/type match,
//!    and server identity (VIP safety).
//! 2. Verifies zero active read-write InnoDB transactions (`innodb_trx WHERE
//!    trx_is_read_only = 0`) and captures `(file_a, pos_a)`, opens 5 `MyWire`
//!    connections pinned with `START TRANSACTION READ ONLY, WITH CONSISTENT SNAPSHOT`
//!    (materializing all 5 InnoDB `ReadView`s immediately), and re-verifies
//!    `rw_trx == 0` AND `(file_b, pos_b) == (file_a, pos_a)`. If any concurrent RW
//!    transaction runs during that ~2 ms window, it falls back seamlessly to
//!    `mypar` (`M = 4` parallel `COM_BINLOG_DUMP`).
//! 3. Streams 4 disjoint PK-range `COM_STMT_EXECUTE` binary resultsets straight
//!    through `source::mysql::RbPlan` (`encode_row_fast_no_nulls` /
//!    `encode_raw_rowbinary_general` + 9-byte `(_apitap_ver, _apitap_deleted=0)`
//!    suffix) into 4 concurrent ClickHouse `ChOwnedRbStream`s (`512 KiB` buffers)
//!    while concurrently running a 1-column PK anti-diff (`SELECT CAST(pk AS SIGNED)`
//!    vs ClickHouse `SELECT toInt64(pk) FINAL WHERE _apitap_deleted = 0 FORMAT
//!    RowBinary`) and uploading tombstones.
//! 4. Commits all 4 streams and atomically updates `_apitap_state` with both
//!    `source_id` (`end_mark`) and `server-identity:mysnap-meta:{source_id}` in
//!    one batched `_apitap_state` INSERT.

use crate::dialect::mysql::{is_binary_udt, my_ident};
use crate::error::{Error, Result};
use crate::lease::{Tenure, Watermark};
use crate::logbased::dest_ch::{
    encode_i64_pk_rb, insert_only_cols, insert_only_suffix_rb, text_rb_types_for, ChUnit,
};
use crate::logbased::dest_ice::IceDest;
use crate::logbased::myrun::MyCtx;
use crate::logbased::mysource::{file_name, master_position, pack_pos, precheck, unpack};
use crate::logbased::run::{Dest, Unit};
use crate::plan::ColumnPlan;
use crate::sink::clickhouse::{ch_ident, ch_str};
use crate::source::mysql::{
    cdc_my_rb_for, decode_raw_mysql_parquet_row, encode_raw_rowbinary_general,
    encode_row_fast_no_nulls, my_ar, stage_my_packet_batch, MyAr, MyColCache, MyPqPlan, RbPlan,
};
use crate::wire::bqparquet::{MyParquetStager, ParquetEncoder, ParquetLane, RowGroup};
use crate::wire::mywire::{self, MyWire};
use sqlx::{MySqlPool, Row};
use std::sync::Arc;

const DEFAULT_MIN_SNAP_BYTES: u64 = 32 << 20;
const MAX_SNAP_TABLE_ROWS: u64 = 600_000;
const MAX_PK_ANTIDIFF_ROWS: usize = 2_500_000;
const SNAP_LANES: usize = 4;
const STREAM_CHUNK_BYTES: usize = 512 << 10;

/// Always use `SNAP_LANES` (`4`) concurrent `MyWire` → `ParquetEncoder(RowGroup::Mib8)`
/// lanes so MySQL scans 4 InnoDB PK ranges in parallel and S3 PUTs overlap cleanly.
/// On single/sub-core containers (`<= 1.25` vCPU, `current_thread` Tokio runtime),
/// drive the 4 futures directly via `futures::future::join_all` (zero spawn overhead);
/// on multi-core hosts (`> 1.25` vCPU), `tokio::spawn` them across worker threads.
#[inline]
pub(crate) fn ice_snap_lanes_for_cores(cores: f64) -> (usize, bool) {
    (SNAP_LANES, cores > 1.25)
}

#[inline]
pub(crate) fn ice_snap_rollover_bytes(cores: f64) -> usize {
    if cores <= 1.25 {
        3584 << 10
    } else {
        0
    }
}

fn min_snap_bytes() -> u64 {
    std::env::var("APITAP_MY_SNAP_MIN_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MIN_SNAP_BYTES)
}

#[inline]
fn explicit_override_active() -> bool {
    crate::logbased::drain::env_tx_override().is_some()
        || std::env::var("APITAP_CDC_WINDOW_BYTES").is_ok()
        || std::env::var("APITAP_WINDOW_MAX_SECS").is_ok()
}

/// Compute exact byte backlog between `(start_file, start_pos)` and
/// `(live_file, live_pos)` across zero or more `SHOW BINARY LOGS` file rotations.
/// Returns `None` if `logs` is non-empty and `start_file` is missing (purged),
/// `live_file` is missing, or `start_file` sorts after `live_file`.
pub(crate) fn compute_binlog_backlog(
    logs: &[(String, u64)],
    start_file: &str,
    start_pos: u64,
    live_file: &str,
    live_pos: u64,
) -> Option<u64> {
    if logs.is_empty() {
        return (start_file == live_file).then(|| live_pos.saturating_sub(start_pos));
    }
    let s_idx = logs.iter().position(|(n, _)| n == start_file)?;
    let e_idx = logs.iter().position(|(n, _)| n == live_file)?;
    if s_idx > e_idx {
        return None;
    }
    if s_idx == e_idx {
        return Some(live_pos.saturating_sub(start_pos));
    }
    let mut total = logs[s_idx].1.saturating_sub(start_pos);
    for (_, sz) in &logs[(s_idx + 1)..e_idx] {
        total = total.saturating_add(*sz);
    }
    Some(total.saturating_add(live_pos))
}

fn measure_binlog_rows(
    rows: &[sqlx::mysql::MySqlRow],
    start_file: &str,
    start_pos: u64,
    live_file: &str,
    live_pos: u64,
) -> Option<u64> {
    if rows.is_empty() {
        return compute_binlog_backlog(&[], start_file, start_pos, live_file, live_pos);
    }
    let mut logs: Vec<(String, u64)> = Vec::with_capacity(rows.len());
    for r in rows {
        let Ok(name) = r.try_get::<String, _>(0) else {
            continue;
        };
        let sz = r
            .try_get::<u64, _>(1)
            .ok()
            .or_else(|| r.try_get::<i64, _>(1).ok().map(|v| v.max(0) as u64))
            .unwrap_or(0);
        logs.push((name, sz));
    }
    if logs.is_empty() {
        return compute_binlog_backlog(&[], start_file, start_pos, live_file, live_pos);
    }
    let idx = logs.iter().position(|(n, _)| n == start_file)?;
    let total: u64 = logs.iter().map(|(_, sz)| *sz).sum();
    crate::progress::gauge(
        "binlog.retention",
        &[
            ("resume_file", start_file.to_string()),
            ("files_retained", logs.len().to_string()),
            ("files_before_ours", idx.to_string()),
            ("retained_bytes", total.to_string()),
            ("at_purge_edge", (idx == 0).to_string()),
        ],
    );
    if idx == 0 && logs.len() > 1 {
        crate::progress::warn(&format!(
            "binlog retention: this pipeline resumes from {start_file}, which is \
             the OLDEST binlog the server still has ({} retained). The next \
             rotation plus purge takes the position out from under it, and the \
             recovery from that is a full re-bootstrap, not a retry. Either \
             drain more often or raise the server's retention \
             (binlog_expire_logs_seconds) above the longest gap between runs.",
            logs.len(),
        ));
    }
    compute_binlog_backlog(&logs, start_file, start_pos, live_file, live_pos)
}

async fn check_and_measure_binlog(
    pool: &MySqlPool,
    start_file: &str,
    start_pos: u64,
    live_file: &str,
    live_pos: u64,
) -> Result<Option<u64>> {
    let rows = sqlx::query("SHOW BINARY LOGS")
        .fetch_all(pool)
        .await
        .map_err(|e| Error::Transfer(format!("SHOW BINARY LOGS: {e}")))?;
    Ok(measure_binlog_rows(
        &rows, start_file, start_pos, live_file, live_pos,
    ))
}

/// Companion `_apitap_state` `source_id` prefixed with `server-identity:` so
/// every existing e2e/tooling query filtering `source_id NOT LIKE 'server-identity:%'`
/// sees only the table's real position row, while `dest_table` snapshots/clears
/// include it automatically.
fn meta_marker_id(source_id: &str) -> String {
    format!("server-identity:mysnap-meta:{source_id}")
}

#[inline]
fn wm_tag32(wm: u64) -> u32 {
    let mut h = wm.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    h ^= h >> 32;
    (h as u32).max(1)
}

/// Pack full-64-bit watermark tag (`wm_tag32`) + InnoDB `TABLE_ID` into one `u64`.
pub(crate) fn pack_mysnap_meta(wm: u64, table_id: u32) -> u64 {
    ((wm_tag32(wm) as u64) << 32) | (table_id as u64)
}

/// Validate that `meta_lsn` matches `current_wm` (invalidating stale metadata on
/// either binlog file rotation or byte offset advance via another drain path),
/// returning the stored InnoDB `TABLE_ID`.
pub(crate) fn unpack_mysnap_meta(meta_lsn: u64, current_wm: u64) -> Option<u32> {
    if ((meta_lsn >> 32) as u32) == wm_tag32(current_wm) {
        Some((meta_lsn & 0xFFFF_FFFF) as u32)
    } else {
        None
    }
}

/// Capture `(TABLE_ID, COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE)` at MySQL
/// bootstrap so subsequent large catch-ups can validate InnoDB table continuity
/// (`TRUNCATE` / `DROP+CREATE` / rebuild detection) and report accurate total
/// change counts.
pub(crate) async fn capture_bootstrap_marker(
    pool: &MySqlPool,
    qualified: &str,
    dest_table: &str,
    source_id: &str,
    mark: u64,
) -> Option<Watermark> {
    let (db, bare) = qualified.split_once('.')?;
    let innodb_name = format!("{db}/{bare}");
    let row: (i64, i64) = sqlx::query_as(
        "SELECT \
           CAST(COALESCE((SELECT TABLE_ID FROM information_schema.innodb_tables WHERE NAME = ? LIMIT 1), 0) AS SIGNED), \
           CAST(COALESCE((SELECT COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE \
                          FROM performance_schema.table_io_waits_summary_by_table \
                          WHERE OBJECT_TYPE = 'TABLE' AND OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
    )
    .bind(&innodb_name)
    .bind(db)
    .bind(bare)
    .fetch_one(pool)
    .await
    .ok()?;
    let (tid_i64, io_i64) = row;
    if tid_i64 <= 0 {
        return None;
    }
    let tid = u32::try_from(tid_i64).ok()?;
    let io_stat = u64::try_from(io_i64.max(0)).unwrap_or(0);
    Some(Watermark::Set {
        table: dest_table.to_string(),
        source_id: meta_marker_id(source_id),
        lsn: pack_mysnap_meta(mark, tid),
        rows: io_stat,
    })
}

const B399_SENTINEL_MAX_ATTEMPTS: usize = 8;
const B399_SENTINEL_RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(120);
const B399_SENTINEL_MIN_SQL_BYTES: usize = 1024;

static B399_SENTINEL_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

fn next_b399_sentinel_nonce() -> String {
    let seq = B399_SENTINEL_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let pid = std::process::id();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    format!("b399_{pid}_{nanos}_{seq}_")
}

/// Build the padded `information_schema.INNODB_TRX` sentinel query.
///
/// The unique `nonce` sits at the front of the string literal so it is always
/// preserved inside `trx_query`, while padding brings the total SQL length to
/// at least `1024` bytes (`TRX_I_S_TRX_QUERY_MAX_LEN`) to close MySQL 8.0/8.4's
/// `is_truncated = false` tail-fragmentation corner case.
pub(crate) fn build_b399_sentinel_sql(nonce: &str) -> String {
    const PREFIX: &str = "SELECT '";
    const SUFFIX: &str = "' AS _sentinel, \
        CAST(COALESCE(trx_mysql_thread_id, 0) AS UNSIGNED), \
        CAST(COALESCE(trx_is_read_only, 0) AS SIGNED), \
        trx_query \
        FROM information_schema.INNODB_TRX";
    let base_len = PREFIX.len() + nonce.len() + SUFFIX.len();
    let pad_len = B399_SENTINEL_MIN_SQL_BYTES.saturating_sub(base_len);
    let mut sql = String::with_capacity(base_len + pad_len);
    sql.push_str(PREFIX);
    sql.push_str(nonce);
    for _ in 0..pad_len {
        sql.push('x');
    }
    sql.push_str(SUFFIX);
    sql
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct B399InnodbTrxRow {
    pub thread_id: u64,
    pub is_read_only: i64,
    pub query: Option<String>,
}

/// Session backend for [`query_fresh_rw_trx_count_with`], enabling fast offline
/// unit tests of stale-cache rejection, retry backoff, and truncation handling.
#[async_trait::async_trait]
pub(crate) trait B399SentinelBackend: Send {
    async fn start_sentinel_tx(&mut self) -> std::result::Result<u64, String>;
    async fn query_innodb_trx(
        &mut self,
        sql: &str,
    ) -> std::result::Result<Vec<B399InnodbTrxRow>, String>;
    async fn show_warnings(&mut self) -> std::result::Result<Vec<String>, String>;
    async fn finish_sentinel_tx(&mut self);
    async fn sleep(&mut self, dur: std::time::Duration);
}

struct PoolSentinelBackend {
    conn: Option<sqlx::pool::PoolConnection<sqlx::MySql>>,
}

impl Drop for PoolSentinelBackend {
    fn drop(&mut self) {
        if let Some(mut c) = self.conn.take() {
            // Cancelled or failed without clean ROLLBACK: close instead of
            // returning a connection with an open read-only transaction to the pool.
            c.close_on_drop();
        }
    }
}

#[async_trait::async_trait]
impl B399SentinelBackend for PoolSentinelBackend {
    async fn start_sentinel_tx(&mut self) -> std::result::Result<u64, String> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| "no sentinel conn".to_string())?;
        sqlx::Executor::execute(
            &mut **conn,
            sqlx::raw_sql("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
        )
        .await
        .map_err(|e| e.to_string())?;
        sqlx::Executor::execute(
            &mut **conn,
            sqlx::raw_sql("START TRANSACTION READ ONLY, WITH CONSISTENT SNAPSHOT"),
        )
        .await
        .map_err(|e| e.to_string())?;
        let row = sqlx::Executor::fetch_one(
            &mut **conn,
            sqlx::raw_sql("SELECT CAST(CONNECTION_ID() AS UNSIGNED)"),
        )
        .await
        .map_err(|e| e.to_string())?;
        row.try_get::<u64, _>(0)
            .ok()
            .or_else(|| {
                row.try_get::<i64, _>(0)
                    .ok()
                    .and_then(|v| u64::try_from(v).ok())
            })
            .ok_or_else(|| "decode CONNECTION_ID()".to_string())
    }

    async fn query_innodb_trx(
        &mut self,
        sql: &str,
    ) -> std::result::Result<Vec<B399InnodbTrxRow>, String> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| "no sentinel conn".to_string())?;
        let rows = sqlx::Executor::fetch_all(&mut **conn, sqlx::raw_sql(sql))
            .await
            .map_err(|e| e.to_string())?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let thread_id = r
                .try_get::<u64, _>(1)
                .ok()
                .or_else(|| {
                    r.try_get::<i64, _>(1)
                        .ok()
                        .and_then(|v| u64::try_from(v).ok())
                })
                .ok_or_else(|| "decode trx_mysql_thread_id".to_string())?;
            let is_read_only = r
                .try_get::<i64, _>(2)
                .ok()
                .or_else(|| r.try_get::<i32, _>(2).ok().map(i64::from))
                .or_else(|| r.try_get::<u64, _>(2).ok().map(|v| v as i64))
                .ok_or_else(|| "decode trx_is_read_only".to_string())?;
            let query = r.try_get::<Option<String>, _>(3).ok().flatten();
            out.push(B399InnodbTrxRow {
                thread_id,
                is_read_only,
                query,
            });
        }
        Ok(out)
    }

    async fn show_warnings(&mut self) -> std::result::Result<Vec<String>, String> {
        let conn = self
            .conn
            .as_mut()
            .ok_or_else(|| "no sentinel conn".to_string())?;
        let rows = sqlx::Executor::fetch_all(&mut **conn, sqlx::raw_sql("SHOW WARNINGS"))
            .await
            .map_err(|e| e.to_string())?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            if let Some(msg) = r.try_get::<Option<String>, _>(2).ok().flatten() {
                out.push(msg);
            }
        }
        Ok(out)
    }

    async fn finish_sentinel_tx(&mut self) {
        if let Some(conn) = self.conn.as_mut() {
            if sqlx::Executor::execute(&mut **conn, sqlx::raw_sql("ROLLBACK"))
                .await
                .is_ok()
            {
                // Cleanly rolled back: drop PoolConnection without close_on_drop
                // so it returns to the pool for reuse.
                let _ = self.conn.take();
            }
        }
    }

    async fn sleep(&mut self, dur: std::time::Duration) {
        tokio::time::sleep(dur).await;
    }
}

/// Probe `information_schema.INNODB_TRX` with an active read-only consistent
/// snapshot sentinel on the same session so InnoDB's `100ms` cache cannot serve
/// a stale result (B399). Returns `None` if `INNODB_TRX` is inaccessible, the
/// sentinel never appears within `B399_SENTINEL_MAX_ATTEMPTS`, or `SHOW WARNINGS`
/// reports cache truncation — causing `mysnap` to fall back cleanly to normal
/// binlog drain.
pub(crate) async fn query_fresh_rw_trx_count_with<B: B399SentinelBackend + ?Sized>(
    backend: &mut B,
) -> Option<u64> {
    let Ok(my_conn_id) = backend.start_sentinel_tx().await else {
        backend.finish_sentinel_tx().await;
        return None;
    };
    let mut result: Option<u64> = None;
    for attempt in 0..B399_SENTINEL_MAX_ATTEMPTS {
        let nonce = next_b399_sentinel_nonce();
        let sql = build_b399_sentinel_sql(&nonce);
        let Ok(rows) = backend.query_innodb_trx(&sql).await else {
            break;
        };
        let mut sentinel_seen = false;
        let mut rw_count: u64 = 0;
        for row in &rows {
            if row.thread_id == my_conn_id
                && row.query.as_deref().is_some_and(|q| q.contains(&nonce))
            {
                sentinel_seen = true;
            } else if row.is_read_only == 0 && row.thread_id != my_conn_id {
                rw_count = rw_count.saturating_add(1);
            }
        }
        if sentinel_seen {
            let Ok(warnings) = backend.show_warnings().await else {
                break;
            };
            let truncated = warnings
                .iter()
                .any(|msg| msg.to_ascii_lowercase().contains("truncated"));
            if !truncated {
                result = Some(rw_count);
            }
            break;
        }
        if attempt + 1 < B399_SENTINEL_MAX_ATTEMPTS {
            backend.sleep(B399_SENTINEL_RETRY_DELAY).await;
        }
    }
    backend.finish_sentinel_tx().await;
    result
}

async fn query_fresh_rw_trx_count(pool: &MySqlPool) -> Option<u64> {
    let Ok(conn) = pool.acquire().await else {
        return None;
    };
    let mut backend = PoolSentinelBackend { conn: Some(conn) };
    query_fresh_rw_trx_count_with(&mut backend).await
}

async fn quit_wires(wires: Vec<MyWire>) {
    for mut w in wires {
        w.quit().await;
    }
}

async fn pin_connected_wire(
    mut w: MyWire,
    pool_side: &str,
    qtable: &str,
    pk_q: Option<&str>,
) -> Result<Option<(MyWire, Option<(Option<i64>, Option<i64>)>)>> {
    if let Err(e) = w
        .exec("START TRANSACTION READ ONLY, WITH CONSISTENT SNAPSHOT")
        .await
    {
        w.quit().await;
        return Err(e);
    }
    if let Some(pk) = pk_q {
        let sql = format!(
            "SELECT CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR), \
                    CAST(MIN({pk}) AS CHAR), CAST(MAX({pk}) AS CHAR) \
             FROM {qtable}"
        );
        let Some(cols) = w.query_one_text_row(&sql).await? else {
            w.quit().await;
            return Ok(None);
        };
        if cols.first().and_then(|c| c.as_deref()) != Some(pool_side) {
            w.quit().await;
            return Ok(None);
        }
        let min_pk = cols
            .get(1)
            .and_then(|c| c.as_deref())
            .and_then(|s| s.parse::<i64>().ok());
        let max_pk = cols
            .get(2)
            .and_then(|c| c.as_deref())
            .and_then(|s| s.parse::<i64>().ok());
        Ok(Some((w, Some((min_pk, max_pk)))))
    } else {
        // Verify server identity and touch the table in ONE 1-RTT COM_QUERY so
        // the InnoDB ReadView is guaranteed materialized before the post-open
        // `(file_b, pos_b) == (file_a, pos_a)` & `rw_trx == 0` check.
        let sql = format!(
            "SELECT CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR), \
                    CAST(COALESCE((SELECT 1 FROM {qtable} LIMIT 1), 0) AS CHAR)"
        );
        let Some(cols) = w.query_one_text_row(&sql).await? else {
            w.quit().await;
            return Ok(None);
        };
        if cols.first().and_then(|c| c.as_deref()) != Some(pool_side) {
            w.quit().await;
            return Ok(None);
        }
        Ok(Some((w, None)))
    }
}

async fn open_pinned_wire(
    wire_url: &str,
    pool_side: &str,
    qtable: &str,
    pk_q: Option<&str>,
) -> Result<Option<(MyWire, Option<(Option<i64>, Option<i64>)>)>> {
    let w = MyWire::connect(wire_url).await?;
    pin_connected_wire(w, pool_side, qtable, pk_q).await
}

/// Attempt MySQL 8.0 consistent-snapshot 4-way binary `MyWire` → ClickHouse
/// `RowBinary` delta + 1-col PK anti-diff catch-up. Returns `Ok(None)` cleanly
/// before touching ClickHouse on any ineligibility, concurrent RW tx, or
/// fallback condition.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_mysql_snapshot_catchup(
    src_url: &str,
    pool: &MySqlPool,
    tenure: &Arc<Tenure<Dest>>,
    ctxs: &[MyCtx],
    wm: u64,
    cap: Option<u64>,
    changelog: bool,
) -> Result<Option<Vec<(u64, usize)>>> {
    if std::env::var("APITAP_MY_SNAP_CDC").as_deref() == Ok("0") {
        return Ok(None);
    }
    if changelog
        || cap.is_some()
        || ctxs.len() != 1
        || crate::logbased::run::follow_secs().is_some()
        || explicit_override_active()
    {
        return Ok(None);
    }
    let ch_dest = match tenure.dest() {
        Dest::Ch(ch_dest) => ch_dest,
        Dest::Ice(ice_dest) => {
            return try_mysql_snapshot_catchup_ice(src_url, pool, tenure, ice_dest, &ctxs[0], wm)
                .await;
        }
        _ => return Ok(None),
    };
    let ctx = &ctxs[0];
    if ctx.pk_cols.len() != 1 {
        return Ok(None);
    }
    let Some((db, bare)) = ctx.qualified.split_once('.') else {
        return Ok(None);
    };
    if !ch_dest
        .store()
        .insert_only_for(&ctx.dest_table, &ctx.pk_cols)
        .await
    {
        return Ok(None);
    }

    let (pre_res, pos_res) = tokio::join!(precheck(pool), master_position(pool));
    pre_res?;
    let (live_file, live_pos) = pos_res?;
    let live = pack_pos(&live_file, live_pos);
    if wm >= live {
        return Ok(None);
    }

    let (start_idx, start_pos_raw) = unpack(wm);
    let prefix = live_file
        .rsplit_once('.')
        .map(|(p, _)| p.to_string())
        .unwrap_or_else(|| "binlog".into());
    let start_file = file_name(&prefix, start_idx.max(1));
    let start_pos = start_pos_raw.max(4) as u64;
    let Some(backlog) =
        check_and_measure_binlog(pool, &start_file, start_pos, &live_file, live_pos as u64).await?
    else {
        return Ok(None);
    };
    if backlog < min_snap_bytes() {
        return Ok(None);
    }

    // Open fenced ClickHouse unit, validate companion marker + read ClickHouse column types.
    let mut h = tenure.open(&[ctx.dest_table.as_str()]).await?;
    let meta_sid = meta_marker_id(&ctx.source_id);
    let (stored_tid, io_stat_wm, col_types) = {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };
        u.refuse_clustered(&ctx.dest_table).await?;
        let state_body = u
            .read(&format!(
                "SELECT argMax(watermark, synced_at), toString(argMax(last_rows, synced_at)) \
                 FROM `_apitap_state` \
                 WHERE dest_table = '{}' AND source_id = '{}' \
                 GROUP BY source_id FORMAT TabSeparatedRaw",
                ch_str(&ctx.dest_table),
                ch_str(&meta_sid),
            ))
            .await?;
        let Some(line) = state_body.lines().find(|l| !l.is_empty()) else {
            return Ok(None);
        };
        let mut it = line.splitn(2, '\t');
        let (Some(wm_s), Some(rows_s)) = (it.next(), it.next()) else {
            return Ok(None);
        };
        let (Ok(meta_lsn), Ok(io_wm)) = (wm_s.trim().parse::<u64>(), rows_s.trim().parse::<u64>())
        else {
            return Ok(None);
        };
        let Some(tid) = unpack_mysnap_meta(meta_lsn, wm).filter(|&t| t > 0) else {
            return Ok(None);
        };
        let col_types = u.column_types(&ctx.dest_table).await?;
        (tid, io_wm, col_types)
    };

    // Probe live table metadata (TABLE_ID, TABLE_ROWS, DATA_LENGTH, server id)
    // and live column schema concurrently on the control pool.
    let innodb_name = format!("{db}/{bare}");
    let meta_fut = sqlx::query_as::<_, (i64, i64, i64, String)>(
        "SELECT \
           CAST(COALESCE((SELECT TABLE_ID FROM information_schema.innodb_tables WHERE NAME = ? LIMIT 1), 0) AS SIGNED), \
           CAST(COALESCE(t.TABLE_ROWS, -1) AS SIGNED), \
           CAST(COALESCE(t.DATA_LENGTH, 0) AS SIGNED), \
           CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR) \
         FROM (SELECT 1) AS d \
         LEFT JOIN information_schema.tables AS t \
           ON t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ? \
         LIMIT 1",
    )
    .bind(&innodb_name)
    .bind(db)
    .bind(bare)
    .fetch_one(pool);

    let cols_fut = sqlx::query(
        "SELECT CAST(COLUMN_NAME AS CHAR) AS name, CAST(DATA_TYPE AS CHAR) AS dt, \
                CAST(COLUMN_TYPE AS CHAR) AS ct, NUMERIC_PRECISION AS p, NUMERIC_SCALE AS s, \
                CAST(IS_NULLABLE AS CHAR) AS nullable, CAST(CHARACTER_SET_NAME AS CHAR) AS cs \
         FROM information_schema.columns \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
         ORDER BY ORDINAL_POSITION",
    )
    .bind(db)
    .bind(bare)
    .fetch_all(pool);

    let (meta_res, cols_res) = tokio::join!(meta_fut, cols_fut);
    let Ok((cur_tid, est_rows, data_len, pool_side)) = meta_res else {
        return Ok(None);
    };
    let Ok(col_rows) = cols_res else {
        return Ok(None);
    };

    if cur_tid <= 0
        || (cur_tid as u64) != (stored_tid as u64)
        || est_rows < 0
        || (est_rows as u64) > MAX_SNAP_TABLE_ROWS
        || backlog < (data_len.max(0) as u64).max(16 << 20)
        || col_rows.is_empty()
    {
        return Ok(None);
    }

    let Some(rw_trx_0) = query_fresh_rw_trx_count(pool).await else {
        return Ok(None);
    };
    if rw_trx_0 != 0 {
        return Ok(None);
    }

    let ch_data_col_cnt = col_types
        .keys()
        .filter(|k| k.as_str() != "_apitap_ver" && k.as_str() != "_apitap_deleted")
        .count();
    if ch_data_col_cnt != col_rows.len() {
        return Ok(None);
    }

    let pk_col = &ctx.pk_cols[0];
    let Some(pk_text_rb_vec) = text_rb_types_for(&ctx.pk_cols, &col_types) else {
        return Ok(None);
    };
    let pk_rb = pk_text_rb_vec[0];
    if pk_rb.1 {
        return Ok(None);
    }

    let mut my_col_names = Vec::with_capacity(col_rows.len());
    let mut rb_cols = Vec::with_capacity(col_rows.len());
    let mut pk_ok = false;
    for r in &col_rows {
        let name: String = r.get("name");
        let dt: String = r.get("dt");
        let ct: String = r.get("ct");
        let prec: Option<i32> = r
            .try_get::<Option<u64>, _>("p")
            .unwrap_or(None)
            .map(|v| v as i32);
        let scale: Option<i32> = r
            .try_get::<Option<u64>, _>("s")
            .unwrap_or(None)
            .map(|v| v as i32);
        let nullable: String = r.get("nullable");
        let cs: Option<String> = r.try_get("cs").unwrap_or(None);
        let unsigned = ct.to_ascii_lowercase().contains("unsigned");
        let is_bin = is_binary_udt(&dt) || cs.as_deref() == Some("binary");
        if name == *pk_col {
            if nullable != "NO" {
                return Ok(None);
            }
            if !matches!(
                dt.as_str(),
                "tinyint" | "smallint" | "mediumint" | "int" | "bigint"
            ) {
                return Ok(None);
            }
            if dt == "bigint" && unsigned {
                return Ok(None);
            }
            pk_ok = true;
        }
        let Some(ch_ty) = col_types.get(&name) else {
            return Ok(None);
        };
        let Some(pair) = cdc_my_rb_for(&dt, unsigned, is_bin, prec, scale, ch_ty) else {
            return Ok(None);
        };
        my_col_names.push(name);
        rb_cols.push(pair);
    }
    if !pk_ok || my_col_names != ctx.schema.names {
        return Ok(None);
    }

    let rb_plan = Arc::new(RbPlan::compile(rb_cols));
    let qtable = format!("{}.{}", my_ident(db), my_ident(bare));
    let pk_q = my_ident(pk_col);
    let wire_url = crate::dialect::mysql::secure_url(src_url);

    // Pin 5 consistent InnoDB ReadViews between two quiescence + binlog position checks.
    // Capture (file_a, pos_a) strictly FIRST, then verify fresh rw_a == 0 strictly
    // AFTER master_position() completes (B399).
    let (file_a, pos_a) = master_position(pool).await?;
    if pack_pos(&file_a, pos_a) < live {
        return Ok(None);
    }
    let Some(rw_a) = query_fresh_rw_trx_count(pool).await else {
        return Ok(None);
    };
    if rw_a != 0 {
        return Ok(None);
    }

    let open_futs = (0..(SNAP_LANES + 1)).map(|idx| {
        let pk_arg = (idx == SNAP_LANES).then_some(pk_q.as_str());
        open_pinned_wire(&wire_url, &pool_side, &qtable, pk_arg)
    });
    let opened = match futures::future::try_join_all(open_futs).await {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    if opened.iter().any(Option::is_none) {
        return Ok(None);
    }
    let mut conns: Vec<MyWire> = Vec::with_capacity(SNAP_LANES);
    let mut conn_pk_opt: Option<MyWire> = None;
    let mut min_max_pk: (Option<i64>, Option<i64>) = (None, None);
    for (idx, item) in opened.into_iter().flatten().enumerate() {
        if idx == SNAP_LANES {
            conn_pk_opt = Some(item.0);
            if let Some(mm) = item.1 {
                min_max_pk = mm;
            }
        } else {
            conns.push(item.0);
        }
    }
    let mut conn_pk = conn_pk_opt.unwrap();

    // Post-open quiescence, coordinate stability, AND catalog column-order
    // stability proof: rw_a == 0 && rw_b == 0 &&
    // (file_b, pos_b) == (file_a, pos_a) && post_cols == my_col_names proves
    // zero RW transactions or ALTERs changed the table between schema read
    // and end_mark. If columns changed, leave the fast path cleanly.
    let Some(rw_b) = query_fresh_rw_trx_count(pool).await else {
        return Ok(None);
    };
    if rw_b != 0 {
        return Ok(None);
    }
    let (io_res, pos_b_res, post_cols_res) = tokio::join!(
        sqlx::query_scalar::<_, i64>(
            "SELECT CAST(COALESCE((SELECT COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE \
                           FROM performance_schema.table_io_waits_summary_by_table \
                           WHERE OBJECT_TYPE = 'TABLE' AND OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
        )
        .bind(db)
        .bind(bare)
        .fetch_one(pool),
        master_position(pool),
        sqlx::query_scalar::<_, String>(
            "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
        )
        .bind(db)
        .bind(bare)
        .fetch_all(pool),
    );
    let Ok(io_stat_now_i64) = io_res else {
        return Ok(None);
    };
    let (file_b, pos_b) = pos_b_res?;
    let Ok(post_cols) = post_cols_res else {
        return Ok(None);
    };
    if !mysnap_post_quiescence_ok(
        i64::try_from(rw_b).unwrap_or(i64::MAX),
        &file_a,
        pos_a,
        &file_b,
        pos_b,
        &my_col_names,
        &post_cols,
    ) {
        return Ok(None);
    }

    let end_mark = pack_pos(&file_a, pos_a);
    let ver = crate::logbased::replay::WindowId::new(wm, end_mark).ver();
    let ver_le = ver.to_le_bytes();
    let up_cols = insert_only_cols(&my_col_names);
    let del_cols = insert_only_cols(&ctx.pk_cols);
    let col_csv = my_col_names
        .iter()
        .map(|c| my_ident(c))
        .collect::<Vec<_>>()
        .join(", ");

    let (ranges, n_lanes) = match min_max_pk {
        (Some(lo), Some(hi)) if lo <= hi => {
            let span = (hi as i128) - (lo as i128) + 1;
            let nl = (span.min(SNAP_LANES as i128) as usize).max(1);
            let mut r = Vec::with_capacity(nl);
            for k in 0..nl {
                let k_lo = (lo as i128) + (span * (k as i128)) / (nl as i128);
                let k_hi = if k + 1 == nl {
                    hi as i128
                } else {
                    (lo as i128) + (span * ((k + 1) as i128)) / (nl as i128) - 1
                };
                r.push((k_lo as i64, k_hi as i64));
            }
            (r, nl)
        }
        (None, None) => (Vec::new(), 0),
        _ => return Ok(None),
    };

    let expected_ncols = my_col_names.len();
    let (upserted_rows, deleted_rows) = {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };
        let (up_sql, up_st) = u.prepare_owned_rb(&ctx.dest_table, &up_cols).await?;
        let (del_sql, del_st) = u.prepare_owned_rb(&ctx.dest_table, &del_cols).await?;
        let up_st_ref: Vec<(&str, &str)> = up_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let del_st_ref: Vec<(&str, &str)> = del_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let u_ref: &ChUnit<'_> = &*u;

        conns.truncate(n_lanes);
        let up_futs = ranges.into_iter().zip(conns.into_iter()).map(|((lo, hi), mut w)| {
            let sql = format!(
                "SELECT {col_csv} FROM {qtable} WHERE {pk_q} >= {lo} AND {pk_q} <= {hi}"
            );
            let rb_plan = rb_plan.clone();
            let up_sql = &up_sql;
            let up_st_ref = &up_st_ref;
            async move {
                let (sid, ncols) = w.prepare(&sql).await?;
                if ncols != expected_ncols {
                    let _ = w.stmt_close(sid).await;
                    return Ok(None);
                }
                w.execute(sid).await?;
                let mut stream = u_ref.open_prepared_rb_stream(up_sql, up_st_ref).await?;
                let mut slice_out = vec![0u8; STREAM_CHUNK_BYTES + (128 << 10)];
                let mut out_len = 0usize;
                let mut row_vec: Vec<u8> = Vec::new();
                let mut rows = 0u64;
                let mut sent_any = false;
                let mut aborted = false;
                let bm_end = 1 + rb_plan.bm_len;

                loop {
                    let more = w
                        .rows_buffered_until(|p| {
                            if crate::shutdown::requested() {
                                aborted = true;
                                return Ok(false);
                            }
                            let need = p.len() + rb_plan.max_row_expansion + 9;
                            if p.len() >= bm_end && slice_out.len() - out_len >= need {
                                let no_nulls = match rb_plan.bm_len {
                                    1 => p[1] == 0,
                                    2 => (p[1] | p[2]) == 0,
                                    3 => (p[1] | p[2] | p[3]) == 0,
                                    _ => p[1..bm_end].iter().all(|&b| b == 0),
                                };
                                if no_nulls {
                                    let nw = encode_row_fast_no_nulls(
                                        p,
                                        &rb_plan,
                                        &mut slice_out[out_len..],
                                    )?;
                                    slice_out[out_len + nw..out_len + nw + 8]
                                        .copy_from_slice(&ver_le);
                                    slice_out[out_len + nw + 8] = 0;
                                    out_len += nw + 9;
                                    rows += 1;
                                    return Ok(out_len < STREAM_CHUNK_BYTES);
                                }
                            }
                            row_vec.clear();
                            encode_raw_rowbinary_general(p, &rb_plan.cols, &mut row_vec)?;
                            row_vec.extend_from_slice(&ver_le);
                            row_vec.push(0);
                            rows += 1;
                            if row_vec.len() <= slice_out.len() - out_len {
                                slice_out[out_len..out_len + row_vec.len()]
                                    .copy_from_slice(&row_vec);
                                out_len += row_vec.len();
                                row_vec.clear();
                                Ok(out_len < STREAM_CHUNK_BYTES)
                            } else {
                                Ok(false)
                            }
                        })
                        .await?;

                    if aborted {
                        stream.abort();
                        return Ok(None);
                    }
                    if out_len >= STREAM_CHUNK_BYTES || (!row_vec.is_empty() && out_len > 0) {
                        stream.send_slice(&slice_out[..out_len]).await?;
                        out_len = 0;
                        sent_any = true;
                    }
                    if !row_vec.is_empty() {
                        stream.send_slice(&row_vec).await?;
                        row_vec.clear();
                        sent_any = true;
                    }
                    if !more {
                        break;
                    }
                }

                if out_len > 0 {
                    stream.send_slice(&slice_out[..out_len]).await?;
                    sent_any = true;
                }
                let _ = w.stmt_close(sid).await;
                let _ = w.exec("ROLLBACK").await;
                if sent_any {
                    Ok(Some((Some(stream), rows)))
                } else {
                    stream.abort();
                    Ok(Some((None, 0)))
                }
            }
        });

        let ch_pk_sql = format!(
            "SELECT toInt64({}) FROM {} FINAL WHERE `_apitap_deleted` = 0 FORMAT RowBinary",
            ch_ident(pk_col),
            ch_ident(&ctx.dest_table),
        );
        let my_pk_sql = format!("SELECT CAST({pk_q} AS SIGNED) FROM {qtable}");
        let antidiff_fut = async {
            let my_pks_fut = async {
                let mut my_pks: Vec<i64> = Vec::with_capacity(
                    (est_rows.max(0) as usize).clamp(4096, MAX_PK_ANTIDIFF_ROWS),
                );
                if n_lanes > 0 {
                    let (sid, ncols) = conn_pk.prepare(&my_pk_sql).await?;
                    if ncols != 1 {
                        let _ = conn_pk.stmt_close(sid).await;
                        return Ok(None);
                    }
                    conn_pk.execute(sid).await?;
                    let mut cap_hit = false;
                    loop {
                        let more = conn_pk
                            .rows_buffered_until(|p| {
                                if crate::shutdown::requested()
                                    || p.len() != 10
                                    || (p[1] & 0x04) != 0
                                    || my_pks.len() >= MAX_PK_ANTIDIFF_ROWS
                                {
                                    cap_hit = true;
                                    return Ok(false);
                                }
                                my_pks.push(i64::from_le_bytes(p[2..10].try_into().unwrap()));
                                Ok(true)
                            })
                            .await?;
                        if cap_hit {
                            return Ok(None);
                        }
                        if !more {
                            break;
                        }
                    }
                    let _ = conn_pk.stmt_close(sid).await;
                }
                let _ = conn_pk.exec("ROLLBACK").await;
                my_pks.sort_unstable();
                Ok::<Option<Vec<i64>>, Error>(Some(my_pks))
            };
            let ch_pks_fut = u_ref.read_raw_bytes(&ch_pk_sql);
            let (my_pks_opt, ch_bytes) = tokio::try_join!(my_pks_fut, ch_pks_fut)?;
            let Some(my_pks) = my_pks_opt else {
                return Ok::<Option<u64>, Error>(None);
            };
            if ch_bytes.len() % 8 != 0 {
                return Ok(None);
            }
            let mut deleted_pks: Vec<i64> = Vec::new();
            for chunk in ch_bytes.chunks_exact(8) {
                let pk = i64::from_le_bytes(chunk.try_into().unwrap());
                if my_pks.binary_search(&pk).is_err() {
                    deleted_pks.push(pk);
                }
            }
            if deleted_pks.is_empty() {
                return Ok(Some(0));
            }
            deleted_pks.sort_unstable();
            deleted_pks.dedup();
            let n_del = deleted_pks.len() as u64;
            let mut del_buf = Vec::with_capacity(deleted_pks.len().saturating_mul(20));
            for pk in deleted_pks {
                if !encode_i64_pk_rb(pk, pk_rb.0, false, &mut del_buf) {
                    return Ok(None);
                }
                insert_only_suffix_rb(&mut del_buf, ver, true);
            }
            u_ref
                .insert_prepared_rb(&del_sql, &del_st_ref, del_buf)
                .await?;
            Ok(Some(n_del))
        };

        let (lanes_res, del_res) = tokio::try_join!(
            futures::future::try_join_all(up_futs),
            antidiff_fut,
        )?;

        let Some(deleted_rows) = del_res else {
            for item in lanes_res.into_iter().flatten() {
                if let Some(s) = item.0 {
                    s.abort();
                }
            }
            return Ok(None);
        };
        if lanes_res.iter().any(Option::is_none) {
            for item in lanes_res.into_iter().flatten() {
                if let Some(s) = item.0 {
                    s.abort();
                }
            }
            return Ok(None);
        }

        let mut streams = Vec::with_capacity(n_lanes);
        let mut upserted_rows = 0u64;
        for (s_opt, rows) in lanes_res.into_iter().flatten() {
            upserted_rows += rows;
            if let Some(s) = s_opt {
                streams.push(s);
            }
        }
        futures::future::try_join_all(streams.into_iter().map(|s| s.finish())).await?;
        (upserted_rows, deleted_rows)
    };

    let io_stat_now = u64::try_from(io_stat_now_i64.max(0)).unwrap_or(0);
    let stat_delta = io_stat_now.saturating_sub(io_stat_wm);
    let reported_rows = stat_delta.max(upserted_rows + deleted_rows);

    let marks = vec![
        Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: ctx.source_id.clone(),
            lsn: end_mark,
            rows: reported_rows,
        },
        Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: meta_sid,
            lsn: pack_mysnap_meta(end_mark, cur_tid as u32),
            rows: io_stat_now,
        },
    ];
    tenure.close(h, marks).await?;
    crate::progress::add_rows(reported_rows);

    if std::env::var("APITAP_DEBUG").is_ok() {
        eprintln!(
            "[log_based] my_snap_delta: lanes={n_lanes} backlog={} MiB upserted={upserted_rows} deleted={deleted_rows} reported={reported_rows} pos={start_file}:{start_pos}..{file_a}:{pos_a}",
            backlog >> 20,
        );
    }
    Ok(Some(vec![(reported_rows, n_lanes.max(1))]))
}

/// Consistent-snapshot 4-way binary `MyWire` → local `ParquetEncoder` →
/// concurrent unsigned S3 PUT → atomic `Operation::Overwrite` Iceberg v2
/// snapshot catch-up (zero PK anti-diff, zero equality-delete files, 0 extra
/// catalog GETs via `IceStore`'s cached `TableMetadata`, 1 catalog POST).
async fn try_mysql_snapshot_catchup_ice(
    src_url: &str,
    pool: &MySqlPool,
    tenure: &Arc<Tenure<Dest>>,
    ice_dest: &IceDest,
    ctx: &MyCtx,
    wm: u64,
) -> Result<Option<Vec<(u64, usize)>>> {
    if ctx.pk_cols.len() != 1 {
        return Ok(None);
    }
    let Some((db, bare)) = ctx.qualified.split_once('.') else {
        return Ok(None);
    };
    let meta_sid = meta_marker_id(&ctx.source_id);
    // Read companion marker off `IceStore`'s cached TableMetadata (0 HTTP GETs).
    let Some((meta_lsn, io_stat_wm)) = ice_dest
        .store()
        .read_watermark_and_rows(&ctx.dest_table, &meta_sid)
        .await?
    else {
        return Ok(None);
    };
    let Some(stored_tid) = unpack_mysnap_meta(meta_lsn, wm).filter(|&t| t > 0) else {
        return Ok(None);
    };
    if ctx.schema.cols.is_empty() {
        return Ok(None);
    }

    // Pure in-memory column & PK eligibility validation BEFORE opening any MyWire sockets.
    let pk_col = &ctx.pk_cols[0];
    let mut my_col_names = Vec::with_capacity(ctx.schema.cols.len());
    let mut select_exprs = Vec::with_capacity(ctx.schema.cols.len());
    let mut wire_encs = Vec::with_capacity(ctx.schema.cols.len());
    let mut my_delivered = Vec::with_capacity(ctx.schema.cols.len());
    let mut pk_ok = false;

    for col in &ctx.schema.cols {
        let dt = col.udt.as_str();
        let unsigned = col
            .native_ddl
            .as_deref()
            .is_some_and(|ct| ct.to_ascii_lowercase().contains("unsigned"));
        if col.name == *pk_col {
            if col.nullable {
                return Ok(None);
            }
            if !matches!(
                dt,
                "tinyint" | "smallint" | "mediumint" | "int" | "bigint"
            ) {
                return Ok(None);
            }
            if dt == "bigint" && unsigned {
                return Ok(None);
            }
            pk_ok = true;
        }
        // Unconstrained decimal (no p/s) falls back to the general binlog lane.
        if dt == "decimal" && (col.precision.is_none() || col.scale.is_none()) {
            return Ok(None);
        }
        let cp = ColumnPlan {
            name: col.name.clone(),
            nullable: col.nullable,
            int_pk: col.name == *pk_col,
            native_ddl: col.native_ddl.clone(),
            udt: col.udt.clone(),
            precision: col.precision,
            scale: col.scale,
            base: None,
        };
        let Ok((mut ar, deliv)) = my_ar(&cp) else {
            return Ok(None);
        };
        if let MyAr::Dec { .. } = ar {
            let p_u16 = col.precision.unwrap_or(0).max(0) as u16;
            let s_u16 = col.scale.unwrap_or(0).max(0) as u16;
            ar = MyAr::Dec {
                scale: crate::wire::bqparquet::decimal_ps(p_u16, s_u16).1,
            };
        }
        let q = my_ident(&col.name);
        let sel = if dt == "time" {
            format!("CAST({q} AS CHAR)")
        } else {
            q
        };
        my_col_names.push(col.name.clone());
        select_exprs.push(sel);
        wire_encs.push(ar);
        my_delivered.push(deliv);
    }
    if !pk_ok || my_col_names != ctx.schema.names {
        return Ok(None);
    }

    let qtable = format!("{}.{}", my_ident(db), my_ident(bare));
    let pk_q = my_ident(pk_col);
    let wire_url = crate::dialect::mysql::secure_url(src_url);
    let cores = crate::pipeline::cpu_limit_cores().unwrap_or_else(|| {
        std::thread::available_parallelism().map_or(1.0, |n| n.get() as f64)
    });
    let (ice_lanes, spawn_lanes) = ice_snap_lanes_for_cores(cores);

    // Single concurrent Wave 1: run control-pool precheck, binlog status/logs, and
    // InnoDB TABLE_ID/TABLE_ROWS/DATA_LENGTH IN PARALLEL with TCP/TLS+auth
    // `MyWire::connect` for all `ice_lanes` sockets (NO transaction started yet on
    // `MyWire`, preserving the exact quiescence & ReadView consistency invariant).
    let innodb_name = format!("{db}/{bare}");
    let logs_fut = sqlx::query("SHOW BINARY LOGS").fetch_all(pool);
    let meta_fut = sqlx::query_as::<_, (i64, i64, i64, String)>(
        "SELECT \
           CAST(COALESCE((SELECT TABLE_ID FROM information_schema.innodb_tables WHERE NAME = ? LIMIT 1), 0) AS SIGNED), \
           CAST(COALESCE(t.TABLE_ROWS, -1) AS SIGNED), \
           CAST(COALESCE(t.DATA_LENGTH, 0) AS SIGNED), \
           CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR) \
         FROM (SELECT 1) AS d \
         LEFT JOIN information_schema.tables AS t \
           ON t.TABLE_SCHEMA = ? AND t.TABLE_NAME = ? \
         LIMIT 1",
    )
    .bind(&innodb_name)
    .bind(db)
    .bind(bare)
    .fetch_one(pool);
    let connect_futs = futures::future::try_join_all(
        (0..ice_lanes).map(|_| MyWire::connect(&wire_url)),
    );

    let (pre_res, pos_res, logs_res, meta_res, raw_conns_res) = tokio::join!(
        precheck(pool),
        master_position(pool),
        logs_fut,
        meta_fut,
        connect_futs,
    );
    let raw_conns = match raw_conns_res {
        Ok(v) => v,
        Err(_) => {
            pre_res?;
            let _ = pos_res?;
            return Ok(None);
        }
    };
    if let Err(e) = pre_res {
        quit_wires(raw_conns).await;
        return Err(e);
    }
    let (live_file, live_pos) = match pos_res {
        Ok(p) => p,
        Err(e) => {
            quit_wires(raw_conns).await;
            return Err(e);
        }
    };
    let live = pack_pos(&live_file, live_pos);
    if wm >= live {
        quit_wires(raw_conns).await;
        return Ok(None);
    }
    let log_rows = match logs_res {
        Ok(r) => r,
        Err(e) => {
            quit_wires(raw_conns).await;
            return Err(Error::Transfer(format!("SHOW BINARY LOGS: {e}")));
        }
    };
    let (start_idx, start_pos_raw) = unpack(wm);
    let prefix = live_file
        .rsplit_once('.')
        .map(|(p, _)| p.to_string())
        .unwrap_or_else(|| "binlog".into());
    let start_file = file_name(&prefix, start_idx.max(1));
    let start_pos = start_pos_raw.max(4) as u64;
    let Some(backlog) =
        measure_binlog_rows(&log_rows, &start_file, start_pos, &live_file, live_pos as u64)
    else {
        quit_wires(raw_conns).await;
        return Ok(None);
    };
    if backlog < min_snap_bytes() {
        quit_wires(raw_conns).await;
        return Ok(None);
    }
    let Ok((cur_tid, est_rows, data_len, pool_side)) = meta_res else {
        quit_wires(raw_conns).await;
        return Ok(None);
    };
    if cur_tid <= 0
        || (cur_tid as u64) != (stored_tid as u64)
        || est_rows < 0
        || (est_rows as u64) > MAX_SNAP_TABLE_ROWS
        || backlog < (data_len.max(0) as u64).max(16 << 20)
    {
        quit_wires(raw_conns).await;
        return Ok(None);
    }

    // Verify fresh rw_trx == 0 strictly AFTER Wave 1's master_position()
    // completed (B399), before opening tenure or pinning ReadViews.
    let Some(rw_trx_0) = query_fresh_rw_trx_count(pool).await else {
        quit_wires(raw_conns).await;
        return Ok(None);
    };
    if rw_trx_0 != 0 {
        quit_wires(raw_conns).await;
        return Ok(None);
    }

    let h = match tenure.open(&[ctx.dest_table.as_str()]).await {
        Ok(h) => h,
        Err(e) => {
            quit_wires(raw_conns).await;
            return Err(e);
        }
    };
    let bound = {
        let Unit::Ice(ref u) = h.unit else {
            quit_wires(raw_conns).await;
            return Ok(None);
        };
        match u
            .raw_bind_delivered(&ctx.dest_table, &my_col_names, my_delivered)
            .await
        {
            Ok(b) => b,
            Err(_) => {
                quit_wires(raw_conns).await;
                return Ok(None);
            }
        }
    };

    // Pre-open quiescence & coordinate (`rw_trx_0 == 0` and `(live_file, live_pos)`)
    // were just captured before pinning; pin all already-connected `MyWire` sockets
    // into consistent InnoDB ReadViews, then verify `rw_b == 0 && (file_b, pos_b) == (file_a, pos_a)`.
    let (file_a, pos_a) = (live_file, live_pos);

    let pin_futs = raw_conns.into_iter().enumerate().map(|(idx, w)| {
        let pk_arg = (idx == 0).then_some(pk_q.as_str());
        pin_connected_wire(w, &pool_side, &qtable, pk_arg)
    });
    let opened = match futures::future::try_join_all(pin_futs).await {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    if opened.iter().any(Option::is_none) {
        quit_wires(opened.into_iter().flatten().map(|(w, _)| w).collect()).await;
        return Ok(None);
    }
    let mut conns: Vec<MyWire> = Vec::with_capacity(ice_lanes);
    let mut min_max_pk: (Option<i64>, Option<i64>) = (None, None);
    for (idx, item) in opened.into_iter().flatten().enumerate() {
        if idx == 0 {
            if let Some(mm) = item.1 {
                min_max_pk = mm;
            }
        }
        conns.push(item.0);
    }

    let end_mark = pack_pos(&file_a, pos_a);
    let col_csv = select_exprs.join(", ");
    let (ranges, n_lanes) = match min_max_pk {
        (Some(lo), Some(hi)) if lo <= hi => {
            let span = (hi as i128) - (lo as i128) + 1;
            let nl = (span.min(ice_lanes as i128) as usize).max(1);
            let mut r = Vec::with_capacity(nl);
            for k in 0..nl {
                let k_lo = (lo as i128) + (span * (k as i128)) / (nl as i128);
                let k_hi = if k + 1 == nl {
                    hi as i128
                } else {
                    (lo as i128) + (span * ((k + 1) as i128)) / (nl as i128) - 1
                };
                r.push((k_lo as i64, k_hi as i64));
            }
            (r, nl)
        }
        (None, None) => (Vec::new(), 0),
        _ => {
            quit_wires(conns).await;
            return Ok(None);
        }
    };

    let expected_ncols = my_col_names.len();
    let pq_plan = Arc::new(MyPqPlan::compile(&wire_encs));
    let wire_encs = Arc::new(wire_encs);
    let int_delta = bound.int_delta();
    let run_id = uuid::Uuid::new_v4().simple().to_string();
    let s3 = bound.storage();
    let key_prefix = bound.key_prefix();
    let location = bound.location();
    let est_total_out = ((est_rows.max(0) as usize).saturating_mul(expected_ncols * 10))
        .clamp(2 << 20, 24 << 20);

    if conns.len() > n_lanes {
        let extra: Vec<MyWire> = conns.drain(n_lanes..).collect();
        quit_wires(extra).await;
    }
    let mut uploaded_keys = Vec::with_capacity(n_lanes.max(4));
    let mut data_specs = Vec::with_capacity(n_lanes.max(4));
    let mut upserted_rows = 0u64;

    let io_stat_now_i64: i64 = if !spawn_lanes {
        // Single/sub-core path (`<= 1.25` vCPU, `current_thread`): overlap post-open
        // quiescence verification with `4× (PREPARE + EXECUTE)`, multiplex all 4
        // MySQL PK-range streams into ONE shared `ParquetEncoder(RowGroup::Mib8)`,
        // roll files at `>= 4 MiB` exact row-group boundaries, and recycle uploaded
        // `Vec<u8>` buffers via `put_object_unsigned_recycle` (zero rollover mmap/minflt).
        use futures::stream::{FuturesUnordered, StreamExt};
        use futures::FutureExt as _;

        if n_lanes > 0 {
            // Spawn post-open quiescence & binlog-coordinate stability check right after
            // pinning the 4 ReadViews and yield once so sqlx transmits queries while
            // we immediately prepare, execute, and stream rows into local memory.
            // We ALWAYS await and validate `rw_b == 0 && (file_b, pos_b) == (file_a, pos_a)`
            // BEFORE issuing the first S3 PUT or committing to Iceberg.
            type PostCheckJoin = tokio::task::JoinHandle<(
                Option<u64>,
                std::result::Result<i64, sqlx::Error>,
                Result<(String, u32)>,
                std::result::Result<Vec<String>, sqlx::Error>,
            )>;
            let pool_cl = pool.clone();
            let db_owned = db.to_string();
            let bare_owned = bare.to_string();
            let expected_cols = my_col_names.clone();
            let mut post_check_opt: Option<PostCheckJoin> = Some(tokio::spawn(async move {
                let rw_b = query_fresh_rw_trx_count(&pool_cl).await;
                if rw_b != Some(0) {
                    return (rw_b, Ok(0), Ok((String::new(), 0)), Ok(Vec::new()));
                }
                let io_fut = sqlx::query_scalar::<_, i64>(
                    "SELECT CAST(COALESCE((SELECT COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE \
                                   FROM performance_schema.table_io_waits_summary_by_table \
                                   WHERE OBJECT_TYPE = 'TABLE' AND OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
                )
                .bind(&db_owned)
                .bind(&bare_owned)
                .fetch_one(&pool_cl);
                let cf = sqlx::query_scalar::<_, String>(
                    "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
                )
                .bind(&db_owned)
                .bind(&bare_owned)
                .fetch_all(&pool_cl);
                let (io_res, pos_res, cols_res) =
                    tokio::join!(io_fut, master_position(&pool_cl), cf);
                (rw_b, io_res, pos_res, cols_res)
            }));
            tokio::task::yield_now().await;

            async fn await_post_quiescence(
                opt: &mut Option<PostCheckJoin>,
                verified: &mut Option<i64>,
                file_a: &str,
                pos_a: u32,
                expected_cols: &[String],
            ) -> Result<bool> {
                if verified.is_some() {
                    return Ok(true);
                }
                let Some(jh) = opt.take() else {
                    return Ok(false);
                };
                let (rw_b_opt, io_res, pos_b_res, cols_res) = jh
                    .await
                    .map_err(|e| Error::Transfer(format!("mysnap post check join: {e}")))?;
                let Some(rw_b) = rw_b_opt else {
                    return Ok(false);
                };
                if rw_b != 0 {
                    return Ok(false);
                }
                let Ok(io_now) = io_res else {
                    return Ok(false);
                };
                let (file_b, pos_b) = pos_b_res?;
                let Ok(post_cols) = cols_res else {
                    return Ok(false);
                };
                if !mysnap_post_quiescence_ok(
                    i64::try_from(rw_b).unwrap_or(i64::MAX),
                    file_a,
                    pos_a,
                    &file_b,
                    pos_b,
                    expected_cols,
                    &post_cols,
                ) {
                    return Ok(false);
                }
                *verified = Some(io_now);
                Ok(true)
            }

            let prep_futs = ranges
                .into_iter()
                .zip(conns.into_iter())
                .map(|((lo, hi), mut w)| {
                    let sql = format!(
                        "SELECT {col_csv} FROM {qtable} WHERE {pk_q} >= {lo} AND {pk_q} <= {hi}"
                    );
                    async move {
                        let (sid, ncols) = w.prepare(&sql).await?;
                        if ncols != expected_ncols {
                            w.quit().await;
                            return Ok::<Option<MyWire>, Error>(None);
                        }
                        w.execute(sid).await?;
                        Ok(Some(w))
                    }
                });
            let prepared = match futures::future::try_join_all(prep_futs).await {
                Ok(p) => p,
                Err(e) => {
                    if let Some(jh) = post_check_opt.take() {
                        jh.abort();
                    }
                    return Err(e);
                }
            };
            if prepared.iter().any(Option::is_none) {
                if let Some(jh) = post_check_opt.take() {
                    jh.abort();
                }
                quit_wires(prepared.into_iter().flatten().collect()).await;
                return Ok(None);
            }

            let rollover_bytes = ice_snap_rollover_bytes(cores);
            let est_file_out = if rollover_bytes > 0 {
                (6 << 20).min(est_total_out)
            } else {
                est_total_out
            };

            let mut enc = ParquetEncoder::new_ext(
                my_col_names,
                bound.delivered.clone(),
                None,
                Some(bound.field_ids.clone()),
                None,
                RowGroup::Mib8,
                ParquetLane::Iceberg,
            )?;
            enc.require(&bound.field_required);
            enc.int_delta(int_delta);
            enc.out.set_crc32_enabled(false);
            enc.out.with_vec(|v| v.reserve(est_file_out));

            let mut stager = MyParquetStager::new(expected_ncols);
            let mut caches = vec![MyColCache::default(); expected_ncols];
            let mut rg_budget = enc.rg_budget_rem();
            let mut file_rows = 0u64;
            let mut next_file_idx = 0usize;
            let mut aborted = false;
            let mut first_err: Option<Error> = None;
            let mut verified_io_stat: Option<i64> = None;

            type SnapDataSpec = (String, u64, u64, Vec<crate::wire::bqparquet::FileColStats>);
            type SnapUploadJoin =
                tokio::task::JoinHandle<Result<(SnapDataSpec, Vec<u8>)>>;
            let mut readers: FuturesUnordered<_> = FuturesUnordered::new();
            let mut uploads: FuturesUnordered<SnapUploadJoin> = FuturesUnordered::new();
            let mut free_bufs: Vec<Vec<u8>> = Vec::with_capacity(2);
            let mut batches_since_yield = 0u32;

            #[allow(clippy::too_many_arguments)]
            async fn drain_one_wire(
                w: &mut MyWire,
                pq_plan: &MyPqPlan,
                wire_encs: &[MyAr],
                enc: &mut ParquetEncoder,
                stager: &mut MyParquetStager,
                caches: &mut [MyColCache],
                rg_budget: &mut usize,
                file_rows: &mut u64,
                upserted_rows: &mut u64,
                rollover_bytes: usize,
                can_rollover: bool,
                aborted: &mut bool,
            ) -> Result<(mywire::RawDrain, bool)> {
                loop {
                    let mut rollover_hit = false;
                    let drain = w.drain_raw_buffered(|view| match view {
                        mywire::FrameView::Batch {
                            buf,
                            deprecate_eof,
                            mut seq,
                        } => {
                            let mut at = 0usize;
                            let mut end = false;
                            while !end && !*aborted && buf.len() - at >= 4 {
                                if crate::shutdown::requested() {
                                    *aborted = true;
                                    break;
                                }
                                stager.reset();
                                let step = stage_my_packet_batch(
                                    buf,
                                    at,
                                    deprecate_eof,
                                    seq,
                                    *rg_budget,
                                    pq_plan,
                                    stager,
                                    caches,
                                )?;
                                seq = step.seq;
                                end = step.end;
                                if step.consumed == 0 {
                                    break;
                                }
                                at += step.consumed;
                                if stager.st_rows > 0 {
                                    let added = stager.st_rows as u64;
                                    *file_rows += added;
                                    *upserted_rows += added;
                                    enc.push_my_staged(stager, buf)?;
                                    *rg_budget = enc.rg_budget_rem();
                                    stager.reset();
                                    if can_rollover
                                        && rollover_bytes > 0
                                        && enc.nrows_buffered() == 0
                                        && enc.out.len() >= rollover_bytes
                                    {
                                        rollover_hit = true;
                                        break;
                                    }
                                }
                            }
                            Ok(mywire::FrameStep {
                                consumed: at,
                                seq,
                                end,
                                paused: *aborted || rollover_hit,
                            })
                        }
                        mywire::FrameView::Giant(_) => unreachable!(),
                    })?;
                    match drain {
                        mywire::RawDrain::Giant => {
                            if crate::shutdown::requested() {
                                *aborted = true;
                                return Ok((mywire::RawDrain::Paused, false));
                            }
                            match w.next_row().await? {
                                Some(giant) => {
                                    decode_raw_mysql_parquet_row(giant, wire_encs, enc)?;
                                    *rg_budget = enc.rg_budget_rem();
                                    *file_rows += 1;
                                    *upserted_rows += 1;
                                    if can_rollover
                                        && rollover_bytes > 0
                                        && enc.nrows_buffered() == 0
                                        && enc.out.len() >= rollover_bytes
                                    {
                                        return Ok((mywire::RawDrain::Paused, true));
                                    }
                                    continue;
                                }
                                None => return Ok((mywire::RawDrain::End, false)),
                            }
                        }
                        other => return Ok((other, rollover_hit)),
                    }
                }
            }

            async fn read_next_wire(mut w: MyWire) -> (MyWire, Result<()>) {
                let r = w.fill_raw_once().await;
                (w, r)
            }

            fn spawn_snap_upload(
                s3: crate::sink::iceberg::IceStorage,
                dkey: String,
                bytes: Vec<u8>,
                dpath: String,
                frows: u64,
                dsize: u64,
                fstats: Vec<crate::wire::bqparquet::FileColStats>,
            ) -> SnapUploadJoin {
                tokio::spawn(async move {
                    let recycled = s3.put_object_unsigned_recycle(&dkey, bytes).await?;
                    Ok(((dpath, frows, dsize, fstats), recycled))
                })
            }

            fn unpack_upload_join(
                jr: std::result::Result<
                    Result<(SnapDataSpec, Vec<u8>)>,
                    tokio::task::JoinError,
                >,
            ) -> Result<(SnapDataSpec, Vec<u8>)> {
                match jr {
                    Ok(r) => r,
                    Err(je) => Err(Error::Transfer(format!("mysnap s3 upload join: {je}"))),
                }
            }

            // Drain any bytes already buffered during `execute()` (handles small tables
            // whose entire resultset arrived with column defs), then queue active sockets.
            for mut w in prepared.into_iter().flatten() {
                if aborted || first_err.is_some() {
                    w.quit().await;
                    continue;
                }
                loop {
                    let can_roll = uploads.len() < 2;
                    match drain_one_wire(
                        &mut w,
                        &pq_plan,
                        &wire_encs,
                        &mut enc,
                        &mut stager,
                        &mut caches,
                        &mut rg_budget,
                        &mut file_rows,
                        &mut upserted_rows,
                        rollover_bytes,
                        can_roll,
                        &mut aborted,
                    )
                    .await
                    {
                        Ok((mywire::RawDrain::End, _)) => {
                            w.quit().await;
                            break;
                        }
                        Ok((mywire::RawDrain::NeedMore, _)) => {
                            readers.push(read_next_wire(w));
                            break;
                        }
                        Ok((mywire::RawDrain::Paused, true)) => {
                            match await_post_quiescence(
                                &mut post_check_opt,
                                &mut verified_io_stat,
                                &file_a,
                                pos_a,
                                &expected_cols,
                            )
                            .await
                            {
                                Ok(true) => {}
                                Ok(false) => {
                                    aborted = true;
                                    w.quit().await;
                                    break;
                                }
                                Err(e) => {
                                    if first_err.is_none() {
                                        first_err = Some(e);
                                    }
                                    w.quit().await;
                                    break;
                                }
                            }
                            if let Err(e) = enc.finish_file() {
                                first_err = Some(e);
                                w.quit().await;
                                break;
                            }
                            while !uploads.is_empty() {
                                match uploads.next().now_or_never() {
                                    Some(Some(jr)) => match unpack_upload_join(jr) {
                                        Ok((spec, buf)) => {
                                            data_specs.push(spec);
                                            if free_bufs.len() < 2
                                                && buf.capacity() >= rollover_bytes
                                            {
                                                free_bufs.push(buf);
                                            }
                                        }
                                        Err(e) => {
                                            if first_err.is_none() {
                                                first_err = Some(e);
                                            }
                                        }
                                    },
                                    Some(None) | None => break,
                                }
                            }
                            let next_buf = free_bufs
                                .pop()
                                .unwrap_or_else(|| Vec::with_capacity(est_file_out));
                            let fstats = enc.take_file_stats();
                            let bytes = enc.out.take_file_recycled(next_buf);
                            let dsize = bytes.len() as u64;
                            let fidx = next_file_idx;
                            next_file_idx += 1;
                            let frows = file_rows;
                            file_rows = 0;
                            rg_budget = enc.rg_budget_rem();
                            let dkey = format!("{key_prefix}data/{run_id}-snap-{fidx}.parquet");
                            let dpath = format!("{location}/data/{run_id}-snap-{fidx}.parquet");
                            uploaded_keys.push(dkey.clone());
                            uploads.push(spawn_snap_upload(
                                s3.clone(),
                                dkey,
                                bytes,
                                dpath,
                                frows,
                                dsize,
                                fstats,
                            ));
                            for _ in 0..3 {
                                tokio::task::yield_now().await;
                            }
                            continue;
                        }
                        Ok((mywire::RawDrain::Paused, false)) | Ok((mywire::RawDrain::Giant, _)) => {
                            w.quit().await;
                            aborted = true;
                            break;
                        }
                        Err(e) => {
                            w.quit().await;
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                            break;
                        }
                    }
                }
            }

            while !readers.is_empty() {
                tokio::select! {
                    Some(jr) = uploads.next(), if !uploads.is_empty() => {
                        match unpack_upload_join(jr) {
                            Ok((spec, buf)) => {
                                data_specs.push(spec);
                                if free_bufs.len() < 2 && buf.capacity() >= rollover_bytes {
                                    free_bufs.push(buf);
                                }
                            }
                            Err(e) => {
                                if first_err.is_none() {
                                    first_err = Some(e);
                                }
                            }
                        }
                    }
                    Some((mut w, read_res)) = readers.next() => {
                        if aborted || first_err.is_some() {
                            w.quit().await;
                            continue;
                        }
                        if let Err(e) = read_res {
                            w.quit().await;
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                            continue;
                        }
                        loop {
                            let can_roll = uploads.len() < 2;
                            match drain_one_wire(
                                &mut w,
                                &pq_plan,
                                &wire_encs,
                                &mut enc,
                                &mut stager,
                                &mut caches,
                                &mut rg_budget,
                                &mut file_rows,
                                &mut upserted_rows,
                                rollover_bytes,
                                can_roll,
                                &mut aborted,
                            )
                            .await
                            {
                                Ok((mywire::RawDrain::End, _)) => {
                                    w.quit().await;
                                    break;
                                }
                                Ok((mywire::RawDrain::NeedMore, _)) => {
                                    readers.push(read_next_wire(w));
                                    break;
                                }
                                Ok((mywire::RawDrain::Paused, true)) => {
                                    match await_post_quiescence(
                                        &mut post_check_opt,
                                        &mut verified_io_stat,
                                        &file_a,
                                        pos_a,
                                        &expected_cols,
                                    )
                                    .await
                                    {
                                        Ok(true) => {}
                                        Ok(false) => {
                                            aborted = true;
                                            w.quit().await;
                                            break;
                                        }
                                        Err(e) => {
                                            if first_err.is_none() {
                                                first_err = Some(e);
                                            }
                                            w.quit().await;
                                            break;
                                        }
                                    }
                                    if let Err(e) = enc.finish_file() {
                                        if first_err.is_none() {
                                            first_err = Some(e);
                                        }
                                        w.quit().await;
                                        break;
                                    }
                                    while !uploads.is_empty() {
                                        match uploads.next().now_or_never() {
                                            Some(Some(jr)) => match unpack_upload_join(jr) {
                                                Ok((spec, buf)) => {
                                                    data_specs.push(spec);
                                                    if free_bufs.len() < 2
                                                        && buf.capacity() >= rollover_bytes
                                                    {
                                                        free_bufs.push(buf);
                                                    }
                                                }
                                                Err(e) => {
                                                    if first_err.is_none() {
                                                        first_err = Some(e);
                                                    }
                                                }
                                            },
                                            Some(None) | None => break,
                                        }
                                    }
                                    let next_buf = free_bufs
                                        .pop()
                                        .unwrap_or_else(|| Vec::with_capacity(est_file_out));
                                    let fstats = enc.take_file_stats();
                                    let bytes = enc.out.take_file_recycled(next_buf);
                                    let dsize = bytes.len() as u64;
                                    let fidx = next_file_idx;
                                    next_file_idx += 1;
                                    let frows = file_rows;
                                    file_rows = 0;
                                    rg_budget = enc.rg_budget_rem();
                                    let dkey =
                                        format!("{key_prefix}data/{run_id}-snap-{fidx}.parquet");
                                    let dpath =
                                        format!("{location}/data/{run_id}-snap-{fidx}.parquet");
                                    uploaded_keys.push(dkey.clone());
                                    uploads.push(spawn_snap_upload(
                                        s3.clone(),
                                        dkey,
                                        bytes,
                                        dpath,
                                        frows,
                                        dsize,
                                        fstats,
                                    ));
                                    for _ in 0..3 {
                                        tokio::task::yield_now().await;
                                    }
                                    continue;
                                }
                                Ok((mywire::RawDrain::Paused, false))
                                | Ok((mywire::RawDrain::Giant, _)) => {
                                    w.quit().await;
                                    aborted = true;
                                    break;
                                }
                                Err(e) => {
                                    w.quit().await;
                                    if first_err.is_none() {
                                        first_err = Some(e);
                                    }
                                    break;
                                }
                            }
                        }
                        if !uploads.is_empty() {
                            batches_since_yield += 1;
                            if batches_since_yield >= 2 {
                                batches_since_yield = 0;
                                tokio::task::yield_now().await;
                                while !uploads.is_empty() {
                                    match uploads.next().now_or_never() {
                                        Some(Some(jr)) => match unpack_upload_join(jr) {
                                            Ok((spec, buf)) => {
                                                data_specs.push(spec);
                                                if free_bufs.len() < 2
                                                    && buf.capacity() >= rollover_bytes
                                                {
                                                    free_bufs.push(buf);
                                                }
                                            }
                                            Err(e) => {
                                                if first_err.is_none() {
                                                    first_err = Some(e);
                                                }
                                            }
                                        },
                                        Some(None) | None => break,
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if !aborted && first_err.is_none() {
                match await_post_quiescence(
                    &mut post_check_opt,
                    &mut verified_io_stat,
                    &file_a,
                    pos_a,
                    &expected_cols,
                )
                .await
                {
                    Ok(true) => {}
                    Ok(false) => aborted = true,
                    Err(e) => first_err = Some(e),
                }
            }
            if let Some(jh) = post_check_opt.take() {
                jh.abort();
            }

            drop(free_bufs);
            if !aborted && first_err.is_none() && file_rows > 0 {
                if let Err(e) = enc.finish_file() {
                    first_err = Some(e);
                } else {
                    let fstats = enc.take_file_stats();
                    let bytes = enc.out.take_all();
                    // Free the shared encoder arenas before awaiting final S3 PUTs.
                    drop(enc);
                    drop(stager);
                    drop(caches);
                    let dsize = bytes.len() as u64;
                    let fidx = next_file_idx;
                    let frows = file_rows;
                    let dkey = format!("{key_prefix}data/{run_id}-snap-{fidx}.parquet");
                    let dpath = format!("{location}/data/{run_id}-snap-{fidx}.parquet");
                    uploaded_keys.push(dkey.clone());
                    uploads.push(spawn_snap_upload(
                        s3.clone(),
                        dkey,
                        bytes,
                        dpath,
                        frows,
                        dsize,
                        fstats,
                    ));
                }
            } else {
                drop(enc);
                drop(stager);
                drop(caches);
            }

            while let Some(jr) = uploads.next().await {
                match unpack_upload_join(jr) {
                    Ok((spec, _buf)) => data_specs.push(spec),
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }
            if aborted || first_err.is_some() {
                for k in &uploaded_keys {
                    let _ = s3.delete(k).await;
                }
                if let Some(e) = first_err {
                    return Err(e);
                }
                return Ok(None);
            }
            verified_io_stat.unwrap_or(0)
        } else {
            let Some(rw_b) = query_fresh_rw_trx_count(pool).await else {
                return Ok(None);
            };
            if rw_b != 0 {
                return Ok(None);
            }
            let (io_res, pos_b_res, post_cols_res) = tokio::join!(
                sqlx::query_scalar::<_, i64>(
                    "SELECT CAST(COALESCE((SELECT COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE \
                                   FROM performance_schema.table_io_waits_summary_by_table \
                                   WHERE OBJECT_TYPE = 'TABLE' AND OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
                )
                .bind(db)
                .bind(bare)
                .fetch_one(pool),
                master_position(pool),
                sqlx::query_scalar::<_, String>(
                    "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
                )
                .bind(db)
                .bind(bare)
                .fetch_all(pool),
            );
            let Ok(io_stat_now_i64) = io_res else {
                return Ok(None);
            };
            let (file_b, pos_b) = pos_b_res?;
            let Ok(post_cols) = post_cols_res else {
                return Ok(None);
            };
            if !mysnap_post_quiescence_ok(
                i64::try_from(rw_b).unwrap_or(i64::MAX),
                &file_a,
                pos_a,
                &file_b,
                pos_b,
                &my_col_names,
                &post_cols,
            ) {
                return Ok(None);
            }
            io_stat_now_i64
        }
    } else {
        // Post-open quiescence, coordinate stability, AND catalog column-order
        // stability proof.
        let Some(rw_b) = query_fresh_rw_trx_count(pool).await else {
            quit_wires(conns).await;
            return Ok(None);
        };
        if rw_b != 0 {
            quit_wires(conns).await;
            return Ok(None);
        }
        let (io_res, pos_b_res, post_cols_res) = tokio::join!(
            sqlx::query_scalar::<_, i64>(
                "SELECT CAST(COALESCE((SELECT COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE \
                               FROM performance_schema.table_io_waits_summary_by_table \
                               WHERE OBJECT_TYPE = 'TABLE' AND OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
            )
            .bind(db)
            .bind(bare)
            .fetch_one(pool),
            master_position(pool),
            sqlx::query_scalar::<_, String>(
                "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns \
                 WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            )
            .bind(db)
            .bind(bare)
            .fetch_all(pool),
        );
        let Ok(io_stat_now_i64) = io_res else {
            quit_wires(conns).await;
            return Ok(None);
        };
        let (file_b, pos_b) = match pos_b_res {
            Ok(p) => p,
            Err(e) => {
                quit_wires(conns).await;
                return Err(e);
            }
        };
        let Ok(post_cols) = post_cols_res else {
            quit_wires(conns).await;
            return Ok(None);
        };
        if !mysnap_post_quiescence_ok(
            i64::try_from(rw_b).unwrap_or(i64::MAX),
            &file_a,
            pos_a,
            &file_b,
            pos_b,
            &my_col_names,
            &post_cols,
        ) {
            quit_wires(conns).await;
            return Ok(None);
        }

        // Multi-core path (`> 1.25` vCPU): spawn `n_lanes` independent worker tasks
        // across Tokio's worker pool so Parquet encoding & Snappy run in parallel.
        let names_arc = Arc::new(my_col_names);
        let delivered_arc = Arc::new(bound.delivered.clone());
        let field_ids_arc = Arc::new(bound.field_ids.clone());
        let field_req_arc = Arc::new(bound.field_required.clone());
        let est_lane_out = (est_total_out / n_lanes.max(1)).clamp(2 << 20, 12 << 20);

        let handles: Vec<_> = ranges
            .into_iter()
            .zip(conns.into_iter())
            .enumerate()
            .map(|(lane_idx, ((lo, hi), mut w))| {
                let sql = format!(
                    "SELECT {col_csv} FROM {qtable} WHERE {pk_q} >= {lo} AND {pk_q} <= {hi}"
                );
                let pq_plan = pq_plan.clone();
                let wire_encs = wire_encs.clone();
                let names_arc = names_arc.clone();
                let delivered_arc = delivered_arc.clone();
                let field_ids_arc = field_ids_arc.clone();
                let field_req_arc = field_req_arc.clone();
                let s3_cl = s3.clone();
                let run_id_cl = run_id.clone();
                let key_prefix_cl = key_prefix.to_string();
                let location_cl = location.to_string();
                tokio::spawn(async move {
                    let (sid, ncols) = w.prepare(&sql).await?;
                    if ncols != expected_ncols {
                        w.quit().await;
                        return Ok::<
                            Option<
                                Option<(
                                    String,
                                    String,
                                    u64,
                                    u64,
                                    Vec<crate::wire::bqparquet::FileColStats>,
                                )>,
                            >,
                            Error,
                        >(None);
                    }
                    w.execute(sid).await?;

                    let mut enc = ParquetEncoder::new_ext(
                        (*names_arc).clone(),
                        (*delivered_arc).clone(),
                        None,
                        Some((*field_ids_arc).clone()),
                        None,
                        RowGroup::Mib8,
                        ParquetLane::Iceberg,
                    )?;
                    enc.require(&field_req_arc);
                    enc.int_delta(int_delta);
                    enc.out.set_crc32_enabled(false);
                    enc.out.with_vec(|v| v.reserve(est_lane_out));

                    let mut stager = MyParquetStager::new(expected_ncols);
                    let mut caches = vec![MyColCache::default(); expected_ncols];
                    let mut rg_budget = enc.rg_budget_rem();
                    let mut lane_rows = 0u64;
                    let mut aborted = false;

                    loop {
                        let more = w
                            .raw_frames_until(|view| match view {
                                mywire::FrameView::Batch {
                                    buf,
                                    deprecate_eof,
                                    mut seq,
                                } => {
                                    let mut at = 0usize;
                                    let mut end = false;
                                    while !end && !aborted && buf.len() - at >= 4 {
                                        if crate::shutdown::requested() {
                                            aborted = true;
                                            break;
                                        }
                                        stager.reset();
                                        let step = stage_my_packet_batch(
                                            buf,
                                            at,
                                            deprecate_eof,
                                            seq,
                                            rg_budget,
                                            &pq_plan,
                                            &mut stager,
                                            &mut caches,
                                        )?;
                                        seq = step.seq;
                                        end = step.end;
                                        if step.consumed == 0 {
                                            break;
                                        }
                                        at += step.consumed;
                                        if stager.st_rows > 0 {
                                            lane_rows += stager.st_rows as u64;
                                            enc.push_my_staged(&stager, buf)?;
                                            rg_budget = enc.rg_budget_rem();
                                            stager.reset();
                                        }
                                    }
                                    Ok(mywire::FrameStep {
                                        consumed: at,
                                        seq,
                                        end,
                                        paused: aborted,
                                    })
                                }
                                mywire::FrameView::Giant(giant) => {
                                    if crate::shutdown::requested() {
                                        aborted = true;
                                        return Ok(mywire::FrameStep {
                                            consumed: 0,
                                            seq: 0,
                                            end: false,
                                            paused: true,
                                        });
                                    }
                                    decode_raw_mysql_parquet_row(giant, &wire_encs, &mut enc)?;
                                    rg_budget = enc.rg_budget_rem();
                                    lane_rows += 1;
                                    Ok(mywire::FrameStep {
                                        consumed: 0,
                                        seq: 0,
                                        end: false,
                                        paused: false,
                                    })
                                }
                            })
                            .await?;
                        if aborted || !more {
                            break;
                        }
                    }
                    if aborted {
                        w.quit().await;
                        return Ok(None);
                    }
                    if lane_rows == 0 {
                        w.quit().await;
                        return Ok(Some(None));
                    }
                    enc.finish_file()?;
                    let fstats = enc.take_file_stats();
                    let bytes = enc.out.take_all();
                    drop(enc);
                    drop(stager);
                    drop(caches);
                    w.quit().await;
                    let dsize = bytes.len() as u64;
                    let dkey = format!("{key_prefix_cl}data/{run_id_cl}-snap-{lane_idx}.parquet");
                    let dpath = format!("{location_cl}/data/{run_id_cl}-snap-{lane_idx}.parquet");
                    s3_cl.put_object_unsigned(&dkey, bytes).await?;
                    Ok(Some(Some((dkey, dpath, lane_rows, dsize, fstats))))
                })
            })
            .collect();

        // Wait for every lane so we can sweep all uploaded objects on any failure/fallback.
        let results = futures::future::join_all(handles).await;
        let mut first_err: Option<Error> = None;
        let mut fallback = false;

        for jr in results {
            match jr {
                Ok(Ok(Some(Some((dkey, dpath, rows, size, fstats))))) => {
                    uploaded_keys.push(dkey);
                    data_specs.push((dpath, rows, size, fstats));
                    upserted_rows += rows;
                }
                Ok(Ok(Some(None))) => {}
                Ok(Ok(None)) => fallback = true,
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(je) => {
                    if first_err.is_none() {
                        first_err = Some(Error::Transfer(format!("mysnap ice lane join: {je}")));
                    }
                }
            }
        }
        if fallback || first_err.is_some() {
            for k in &uploaded_keys {
                let _ = s3.delete(k).await;
            }
            if let Some(e) = first_err {
                return Err(e);
            }
            return Ok(None);
        }
        io_stat_now_i64
    };

    let io_stat_now = u64::try_from(io_stat_now_i64.max(0)).unwrap_or(0);
    let stat_delta = io_stat_now.saturating_sub(io_stat_wm);
    let reported_rows = stat_delta.max(upserted_rows);

    let commit_marks = [
        (ctx.source_id.clone(), end_mark, reported_rows),
        (
            meta_sid,
            pack_mysnap_meta(end_mark, cur_tid as u32),
            io_stat_now,
        ),
    ];
    ice_dest.store().invalidate_table(&ctx.dest_table);
    bound
        .cdc_commit_preuploaded_overwrite(&run_id, &uploaded_keys, data_specs, &commit_marks)
        .await?;
    tenure.close(h, Vec::new()).await?;
    crate::progress::add_rows(reported_rows);

    if std::env::var("APITAP_DEBUG").is_ok() {
        eprintln!(
            "[log_based] my_snap_ice: lanes={n_lanes} files={} backlog={} MiB upserted={upserted_rows} reported={reported_rows} pos={start_file}:{start_pos}..{file_a}:{pos_a}",
            uploaded_keys.len(),
            backlog >> 20,
        );
    }
    Ok(Some(vec![(reported_rows, n_lanes.max(1))]))
}

/// Pure post-quiescence and schema-stability check shared by ClickHouse and
/// Iceberg snapshot catch-up paths. Rejects any concurrent write, binlog
/// advance, or column-order change (`ADD FIRST`/`AFTER`, `MODIFY`, `DROP`)
/// between the pre-snapshot schema read and `pos_b`.
pub(crate) fn mysnap_post_quiescence_ok(
    rw_b: i64,
    file_a: &str,
    pos_a: u32,
    file_b: &str,
    pos_b: u32,
    expected_cols: &[String],
    post_cols: &[String],
) -> bool {
    rw_b == 0 && file_b == file_a && pos_b == pos_a && post_cols == expected_cols
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysnap_post_quiescence_rejects_concurrent_column_order_or_count_changes() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let orig = s(&["id", "email", "note"]);
        assert!(mysnap_post_quiescence_ok(0, "binlog.000001", 1200, "binlog.000001", 1200, &orig, &orig));
        // ADD FIRST between schema read and pos_b -> must leave fast path!
        assert!(!mysnap_post_quiescence_ok(
            0,
            "binlog.000001",
            1200,
            "binlog.000001",
            1200,
            &orig,
            &s(&["s0", "id", "email", "note"]),
        ));
        // MODIFY reorder between schema read and pos_b -> must leave fast path!
        assert!(!mysnap_post_quiescence_ok(
            0,
            "binlog.000001",
            1200,
            "binlog.000001",
            1200,
            &orig,
            &s(&["id", "note", "email"]),
        ));
        // Active RW tx or moved binlog position -> must leave fast path!
        assert!(!mysnap_post_quiescence_ok(1, "binlog.000001", 1200, "binlog.000001", 1200, &orig, &orig));
        assert!(!mysnap_post_quiescence_ok(0, "binlog.000001", 1200, "binlog.000001", 1250, &orig, &orig));
    }

    #[test]
    fn mysnap_meta_roundtrip_and_file_or_pos_change_invalidation() {
        let wm = (1u64 << 32) | 123_456u64;
        let tid = 1216u32;
        let packed = pack_mysnap_meta(wm, tid);
        assert_eq!(unpack_mysnap_meta(packed, wm), Some(tid));
        // Byte offset advanced -> invalidated.
        assert_eq!(unpack_mysnap_meta(packed, wm + 1), None);
        // Binlog file rotated with identical byte offset -> MUST ALSO invalidate!
        let rotated = (2u64 << 32) | 123_456u64;
        assert_eq!(unpack_mysnap_meta(packed, rotated), None);
    }

    #[test]
    fn compute_binlog_backlog_handles_same_file_rotations_and_purged_refusal() {
        let logs = vec![
            ("binlog.000002".to_string(), 1_000_000_000u64),
            ("binlog.000003".to_string(), 500_000_000u64),
            ("binlog.000004".to_string(), 300_000_000u64),
        ];
        // Same-file backlog.
        assert_eq!(
            compute_binlog_backlog(&logs, "binlog.000002", 100, "binlog.000002", 500),
            Some(400)
        );
        // 2-file rotation (e.g. crossing 1 GiB max_binlog_size).
        assert_eq!(
            compute_binlog_backlog(
                &logs,
                "binlog.000002",
                600_000_000,
                "binlog.000003",
                300_000_000
            ),
            Some(700_000_000)
        );
        // 3-file rotation summing middle file size.
        assert_eq!(
            compute_binlog_backlog(
                &logs,
                "binlog.000002",
                600_000_000,
                "binlog.000004",
                250_000_000
            ),
            Some(1_150_000_000)
        );
        // Purged/missing start_file MUST return None.
        assert_eq!(
            compute_binlog_backlog(&logs, "binlog.000001", 100, "binlog.000002", 500),
            None
        );
        // Reverse file order MUST return None.
        assert_eq!(
            compute_binlog_backlog(&logs, "binlog.000003", 100, "binlog.000002", 500),
            None
        );
    }

    #[test]
    fn mysnap_ice_lanes_for_cores_picks_2_on_subcore_and_4_on_multicore() {
        assert_eq!(ice_snap_lanes_for_cores(0.5), (4, false));
        assert_eq!(ice_snap_lanes_for_cores(1.0), (4, false));
        assert_eq!(ice_snap_lanes_for_cores(1.25), (4, false));
        assert_eq!(ice_snap_lanes_for_cores(2.0), (4, true));
        assert_eq!(ice_snap_lanes_for_cores(4.0), (4, true));
    }

    #[test]
    fn mysnap_ice_rollover_bytes_is_3584kib_on_subcore_and_0_on_multicore() {
        assert_eq!(ice_snap_rollover_bytes(0.5), 3584 << 10);
        assert_eq!(ice_snap_rollover_bytes(1.25), 3584 << 10);
        assert_eq!(ice_snap_rollover_bytes(2.0), 0);
        assert_eq!(ice_snap_rollover_bytes(4.0), 0);
    }

    enum MockSentinelResponse {
        /// Return stale rows that do NOT echo the current attempt's SQL.
        Raw(Vec<B399InnodbTrxRow>),
        /// Echo the current attempt's SQL on `my_conn_id` alongside extra rows.
        Fresh(Vec<B399InnodbTrxRow>),
        /// Simulate query failure (e.g. Access denied).
        Err(String),
    }

    struct MockSentinelBackend {
        my_conn_id: u64,
        responses: std::collections::VecDeque<MockSentinelResponse>,
        warnings: Vec<String>,
        seen_sqls: Vec<String>,
        sleeps: Vec<std::time::Duration>,
        finished: bool,
    }

    impl MockSentinelBackend {
        fn new(
            my_conn_id: u64,
            responses: Vec<MockSentinelResponse>,
            warnings: Vec<String>,
        ) -> Self {
            Self {
                my_conn_id,
                responses: responses.into_iter().collect(),
                warnings,
                seen_sqls: Vec::new(),
                sleeps: Vec::new(),
                finished: false,
            }
        }
    }

    #[async_trait::async_trait]
    impl B399SentinelBackend for MockSentinelBackend {
        async fn start_sentinel_tx(&mut self) -> std::result::Result<u64, String> {
            Ok(self.my_conn_id)
        }

        async fn query_innodb_trx(
            &mut self,
            sql: &str,
        ) -> std::result::Result<Vec<B399InnodbTrxRow>, String> {
            self.seen_sqls.push(sql.to_string());
            match self.responses.pop_front() {
                Some(MockSentinelResponse::Raw(rows)) => Ok(rows),
                Some(MockSentinelResponse::Fresh(mut extra)) => {
                    extra.push(B399InnodbTrxRow {
                        thread_id: self.my_conn_id,
                        is_read_only: 1,
                        query: Some(sql.to_string()),
                    });
                    Ok(extra)
                }
                Some(MockSentinelResponse::Err(msg)) => Err(msg),
                None => Ok(Vec::new()),
            }
        }

        async fn show_warnings(&mut self) -> std::result::Result<Vec<String>, String> {
            Ok(self.warnings.clone())
        }

        async fn finish_sentinel_tx(&mut self) {
            self.finished = true;
        }

        async fn sleep(&mut self, dur: std::time::Duration) {
            self.sleeps.push(dur);
        }
    }

    #[test]
    fn b399_sentinel_sql_is_at_least_1024_bytes_and_contains_unique_nonce() {
        let n1 = next_b399_sentinel_nonce();
        let n2 = next_b399_sentinel_nonce();
        assert_ne!(n1, n2);
        assert!(n1.starts_with("b399_"));
        let sql = build_b399_sentinel_sql(&n1);
        assert!(
            sql.len() >= 1024,
            "sentinel query must be >= 1024 bytes, got {}",
            sql.len()
        );
        assert!(sql.contains(&n1));
        assert!(sql.contains("information_schema.INNODB_TRX"));
    }

    #[tokio::test]
    async fn b399_sentinel_rejects_stale_cache_and_old_nonce_until_fresh_matches() {
        let mut mock = MockSentinelBackend::new(
            42,
            vec![
                // Attempt 1: empty cache (sentinel missing).
                MockSentinelResponse::Raw(vec![]),
                // Attempt 2: stale cache echoing an older nonce on the same connection id.
                MockSentinelResponse::Raw(vec![B399InnodbTrxRow {
                    thread_id: 42,
                    is_read_only: 1,
                    query: Some("SELECT 'b399_stale_old_nonce_xxxx'".to_string()),
                }]),
                // Attempt 3: fresh cache echoing the current attempt's nonce with 0 RW txs.
                MockSentinelResponse::Fresh(vec![]),
            ],
            vec![],
        );
        let res = query_fresh_rw_trx_count_with(&mut mock).await;
        assert_eq!(res, Some(0));
        assert_eq!(mock.seen_sqls.len(), 3);
        assert_ne!(mock.seen_sqls[0], mock.seen_sqls[1]);
        assert_ne!(mock.seen_sqls[1], mock.seen_sqls[2]);
        assert_eq!(mock.sleeps, vec![B399_SENTINEL_RETRY_DELAY; 2]);
        assert!(mock.finished);
    }

    #[tokio::test]
    async fn b399_sentinel_continuous_stale_cache_returns_none() {
        let responses = (0..B399_SENTINEL_MAX_ATTEMPTS)
            .map(|_| MockSentinelResponse::Raw(vec![]))
            .collect();
        let mut mock = MockSentinelBackend::new(77, responses, vec![]);
        let res = query_fresh_rw_trx_count_with(&mut mock).await;
        assert_eq!(res, None);
        assert_eq!(mock.seen_sqls.len(), B399_SENTINEL_MAX_ATTEMPTS);
        assert_eq!(
            mock.sleeps.len(),
            B399_SENTINEL_MAX_ATTEMPTS - 1
        );
        assert!(mock.finished);
    }

    #[tokio::test]
    async fn b399_sentinel_mariadb_truncation_warning_returns_none() {
        let mut mock = MockSentinelBackend::new(
            88,
            vec![MockSentinelResponse::Fresh(vec![])],
            vec![
                "InnoDB: The maximum size of the INNODB_TRX cache was reached; the results may be truncated"
                    .to_string(),
            ],
        );
        let res = query_fresh_rw_trx_count_with(&mut mock).await;
        assert_eq!(res, None);
        assert_eq!(mock.seen_sqls.len(), 1);
        assert!(mock.sleeps.is_empty());
        assert!(mock.finished);
    }

    #[tokio::test]
    async fn b399_sentinel_fresh_counts_zero_and_two_rw_transactions() {
        let mut mock_zero = MockSentinelBackend::new(
            99,
            vec![MockSentinelResponse::Fresh(vec![B399InnodbTrxRow {
                thread_id: 100,
                is_read_only: 1,
                query: Some("SELECT 1".to_string()),
            }])],
            vec![],
        );
        assert_eq!(query_fresh_rw_trx_count_with(&mut mock_zero).await, Some(0));
        assert!(mock_zero.finished);

        let mut mock_two = MockSentinelBackend::new(
            99,
            vec![MockSentinelResponse::Fresh(vec![
                B399InnodbTrxRow {
                    thread_id: 101,
                    is_read_only: 0,
                    query: Some("UPDATE t SET v = 1".to_string()),
                },
                B399InnodbTrxRow {
                    thread_id: 102,
                    is_read_only: 1,
                    query: Some("SELECT * FROM t".to_string()),
                },
                B399InnodbTrxRow {
                    thread_id: 103,
                    is_read_only: 0,
                    query: None,
                },
            ])],
            vec![],
        );
        assert_eq!(query_fresh_rw_trx_count_with(&mut mock_two).await, Some(2));
        assert!(mock_two.finished);
    }

    #[tokio::test]
    async fn b399_sentinel_access_denied_falls_back_without_retrying() {
        let mut mock = MockSentinelBackend::new(
            55,
            vec![MockSentinelResponse::Err("Access denied".to_string())],
            vec![],
        );
        assert_eq!(query_fresh_rw_trx_count_with(&mut mock).await, None);
        assert_eq!(mock.seen_sqls.len(), 1);
        assert!(mock.sleeps.is_empty());
        assert!(mock.finished);
    }
}
