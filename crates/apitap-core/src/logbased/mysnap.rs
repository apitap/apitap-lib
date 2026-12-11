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
use crate::logbased::myrun::MyCtx;
use crate::logbased::mysource::{self, file_name, master_position, pack_pos, precheck, unpack};
use crate::logbased::run::{Dest, Unit};
use crate::sink::clickhouse::{ch_ident, ch_str};
use crate::source::mysql::{
    cdc_my_rb_for, encode_raw_rowbinary_general, encode_row_fast_no_nulls, RbPlan,
};
use crate::wire::mywire::MyWire;
use sqlx::{MySqlPool, Row};
use std::sync::Arc;

const DEFAULT_MIN_SNAP_BYTES: u64 = 32 << 20;
const MAX_SNAP_TABLE_ROWS: u64 = 600_000;
const MAX_PK_ANTIDIFF_ROWS: usize = 2_500_000;
const SNAP_LANES: usize = 4;
const STREAM_CHUNK_BYTES: usize = 512 << 10;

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
    if rows.is_empty() {
        return Ok(compute_binlog_backlog(
            &[],
            start_file,
            start_pos,
            live_file,
            live_pos,
        ));
    }
    let mut logs: Vec<(String, u64)> = Vec::with_capacity(rows.len());
    for r in &rows {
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
        return Ok(compute_binlog_backlog(
            &[],
            start_file,
            start_pos,
            live_file,
            live_pos,
        ));
    }
    let Some(idx) = logs.iter().position(|(n, _)| n == start_file) else {
        return Ok(None);
    };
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
    Ok(compute_binlog_backlog(
        &logs,
        start_file,
        start_pos,
        live_file,
        live_pos,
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
                          WHERE OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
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

async fn open_pinned_wire(
    wire_url: &str,
    pool_side: &str,
    qtable: &str,
    pk_q: Option<&str>,
) -> Result<Option<(MyWire, Option<(Option<i64>, Option<i64>)>)>> {
    const WHO: &str = "SELECT CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR)";
    let mut w = MyWire::connect(wire_url).await?;
    let side = w.query_text(WHO).await?.unwrap_or_default();
    if side != pool_side {
        return Ok(None);
    }
    w.exec("START TRANSACTION READ ONLY, WITH CONSISTENT SNAPSHOT")
        .await?;
    if let Some(pk) = pk_q {
        let mm_sql = format!(
            "SELECT CAST(CONCAT(COALESCE(MIN({pk}), ''), '\\t', COALESCE(MAX({pk}), '')) AS CHAR) FROM {qtable}"
        );
        let mm_s = w.query_text(&mm_sql).await?.unwrap_or_default();
        let mut it = mm_s.split('\t');
        let min_pk = it
            .next()
            .filter(|s| !s.is_empty())
            .and_then(|s| s.parse::<i64>().ok());
        let max_pk = it
            .next()
            .filter(|s| !s.is_empty())
            .and_then(|s| s.parse::<i64>().ok());
        Ok(Some((w, Some((min_pk, max_pk)))))
    } else {
        // Touch the table once so the InnoDB ReadView is guaranteed materialized
        // before the post-open `(file_b, pos_b) == (file_a, pos_a)` & `rw_trx == 0` check.
        let _ = w
            .query_text(&format!(
                "SELECT CAST(COALESCE((SELECT 1 FROM {qtable} LIMIT 1), 0) AS CHAR)"
            ))
            .await?;
        Ok(Some((w, None)))
    }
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
    let Dest::Ch(ch_dest) = tenure.dest() else {
        return Ok(None);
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

    // Probe live table metadata (TABLE_ID, TABLE_ROWS, DATA_LENGTH, rw_trx, server id)
    // and live column schema concurrently on the control pool.
    let innodb_name = format!("{db}/{bare}");
    let meta_fut = sqlx::query_as::<_, (i64, i64, i64, i64, String)>(
        "SELECT \
           CAST(COALESCE((SELECT TABLE_ID FROM information_schema.innodb_tables WHERE NAME = ? LIMIT 1), 0) AS SIGNED), \
           CAST(COALESCE((SELECT TABLE_ROWS FROM information_schema.tables WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? LIMIT 1), -1) AS SIGNED), \
           CAST(COALESCE((SELECT DATA_LENGTH FROM information_schema.tables WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? LIMIT 1), 0) AS SIGNED), \
           CAST((SELECT COUNT(*) FROM information_schema.innodb_trx WHERE trx_is_read_only = 0) AS SIGNED), \
           CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR)",
    )
    .bind(&innodb_name)
    .bind(db)
    .bind(bare)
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
    let Ok((cur_tid, est_rows, data_len, rw_trx_0, pool_side)) = meta_res else {
        return Ok(None);
    };
    let Ok(col_rows) = cols_res else {
        return Ok(None);
    };

    if cur_tid <= 0
        || (cur_tid as u64) != (stored_tid as u64)
        || est_rows < 0
        || (est_rows as u64) > MAX_SNAP_TABLE_ROWS
        || rw_trx_0 != 0
        || backlog < (data_len.max(0) as u64).max(16 << 20)
        || col_rows.is_empty()
    {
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
    if !pk_ok {
        return Ok(None);
    }

    let rb_plan = Arc::new(RbPlan::compile(rb_cols));
    let qtable = format!("{}.{}", my_ident(db), my_ident(bare));
    let pk_q = my_ident(pk_col);
    let wire_url = crate::dialect::mysql::secure_url(src_url);

    // Pin 5 consistent InnoDB ReadViews between two quiescence + binlog position checks.
    let (rw_a_res, pos_a_res) = tokio::join!(
        sqlx::query_scalar::<_, i64>(
            "SELECT CAST(COUNT(*) AS SIGNED) FROM information_schema.innodb_trx WHERE trx_is_read_only = 0",
        )
        .fetch_one(pool),
        master_position(pool),
    );
    let Ok(rw_a) = rw_a_res else {
        return Ok(None);
    };
    let (file_a, pos_a) = pos_a_res?;
    if rw_a != 0 || pack_pos(&file_a, pos_a) < live {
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

    // Post-open quiescence & coordinate stability proof:
    // rw_a == 0 && rw_b == 0 && (file_b, pos_b) == (file_a, pos_a) proves zero
    // RW transactions committed or were in ordered_commit Stage 1..3 during the
    // snapshot window, so all 5 ReadViews see the exact DB state at (file_a, pos_a).
    let (post_res, pos_b_res) = tokio::join!(
        sqlx::query_as::<_, (i64, i64)>(
            "SELECT \
               CAST((SELECT COUNT(*) FROM information_schema.innodb_trx WHERE trx_is_read_only = 0) AS SIGNED), \
               CAST(COALESCE((SELECT COUNT_INSERT + COUNT_UPDATE + COUNT_DELETE \
                              FROM performance_schema.table_io_waits_summary_by_table \
                              WHERE OBJECT_SCHEMA = ? AND OBJECT_NAME = ? LIMIT 1), 0) AS SIGNED)",
        )
        .bind(db)
        .bind(bare)
        .fetch_one(pool),
        master_position(pool),
    );
    let Ok((rw_b, io_stat_now_i64)) = post_res else {
        return Ok(None);
    };
    let (file_b, pos_b) = pos_b_res?;
    if rw_b != 0 || file_b != file_a || pos_b != pos_a {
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
