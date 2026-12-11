//! PostgreSQL 15+ snapshot-pinned MVCC delta + 1-column PK anti-diff catch-up
//! accelerator for single-table ClickHouse `ReplacingMergeTree(_apitap_ver, _apitap_deleted)`
//! replica drains.
//!
//! When a large WAL backlog accumulates (`>= 16 MiB`), PostgreSQL's single-threaded
//! `ReorderBuffer` decoding hits an irreducible server floor (~3.3 s for 677 MiB /
//! 1M wide changes even with a DELETE-only publication). Instead of asking the
//! server to decode every intermediate WAL record, this module:
//! 1. Exports a fresh consistent logical snapshot `(L_new, snap_name)` via
//!    `CREATE_REPLICATION_SLOT "apitap_sn_..." TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT`
//!    (bounded by a 500 ms timeout so a long-running concurrent write tx falls
//!    back immediately to standard WAL draining).
//! 2. Pins 5 read-only `REPEATABLE READ` connections to `SET TRANSACTION SNAPSHOT`,
//!    then drops the temporary slot immediately.
//! 3. Validates strict MVCC + schema + filenode safety inside `snap_name`:
//!    - PG >= 15, `relkind = 'r'`, matching `c.oid`, matching `relfilenode`
//!      (any `TRUNCATE`, `VACUUM FULL`, or `CLUSTER` changes `relfilenode` and
//!      falls back cleanly to WAL drain!), `reltuples <= 2_000_000`, `0` generated
//!      columns, single NOT NULL INT2/INT4/INT8 PK, non-nullable ClickHouse PK,
//!      no wraparound (`age(relfrozenxid) > age(xid32_wm)`, `age(xid32_wm) >= 0`,
//!      `(xmax_new - xmin_wm) < 1_000_000_000`), and exact 1-to-1 PG/CH column
//!      and RowBinary type match.
//! 4. Streams up to 4 disjoint PK-range MVCC-filtered `COPY BINARY` lanes
//!    (`WHERE pk >= lo AND pk <= hi AND age(xmin) >= 0 AND age(xmin) <= age(xid32_wm)`)
//!    directly through `Transcoder::with_ver_suffix` into 4 concurrent ClickHouse
//!    `ChOwnedRbStream`s (`512 KiB` buffers) while concurrently running a 1-column
//!    PK anti-diff (`COPY (SELECT pk::bigint)` vs ClickHouse `SELECT toInt64(pk)
//!    FINAL WHERE _apitap_deleted = 0 FORMAT RowBinary`) and uploading tombstones.
//! 5. Commits all 4 streams, updates `_apitap_state` atomically with 3 marks
//!    (`source_id`, `server-identity:pgsnap-xid:{source_id}`,
//!    `server-identity:pgsnap-meta:{source_id}`), and confirms the anchor slot to
//!    exact `L_new` in ~2 ms O(1) via `Walsender::standby_status`.

use crate::error::{Error, Result};
use crate::lease::{Tenure, Watermark};
use crate::logbased::dest_ch::{
    encode_i64_pk_rb, insert_only_cols, insert_only_suffix_rb, rb_types_for, text_rb_types_for,
    ChUnit,
};
use crate::logbased::run::{Dest, TableCtx, Unit};
use crate::sink::clickhouse::{ch_ident, ch_str};
use crate::wire::pgoutput::{lsn_from_string, lsn_to_string};
use crate::wire::rowbinary::Transcoder;
use crate::wire::walsender::Walsender;
use sqlx::PgPool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const DEFAULT_MIN_SNAP_WAL_BYTES: u64 = 16 << 20;
const SNAP_LANES: usize = 4;
const STREAM_CHUNK_BYTES: usize = 512 << 10;
const MAX_SNAPSHOT_RELTUPLES: f64 = 2_000_000.0;
const MAX_PK_ANTIDIFF_ROWS: usize = 2_500_000;
const MAX_XID_SPAN: u64 = 1_000_000_000;
const PGCOPY_SIG: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

static SNAP_TAG_SEQ: AtomicU64 = AtomicU64::new(1);

fn pg_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn pg_str(s: &str) -> String {
    s.replace('\'', "''")
}

fn pg_pk_type_name(oid: u32) -> &'static str {
    match oid {
        21 => "smallint",
        23 => "integer",
        20 => "bigint",
        _ => "bigint",
    }
}

fn min_snap_wal_bytes() -> u64 {
    std::env::var("APITAP_PG_SNAP_MIN_WAL_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MIN_SNAP_WAL_BYTES)
}

fn mint_tag() -> String {
    let pid = std::process::id() as u64;
    let seq = SNAP_TAG_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u64, |d| d.as_nanos() as u64);
    let mut x = (pid << 32) ^ nanos ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    format!("{:08x}", (x as u32))
}

/// Companion `_apitap_state` `source_id` keys. Prefixed with `server-identity:`
/// so every existing e2e/tooling query filtering
/// `source_id NOT LIKE 'server-identity:%'` sees only the table's real LSN row,
/// while `dest_table` snapshots/clears include them automatically.
fn xid_marker_id(source_id: &str) -> String {
    format!("server-identity:pgsnap-xid:{source_id}")
}

fn meta_marker_id(source_id: &str) -> String {
    format!("server-identity:pgsnap-meta:{source_id}")
}

/// Pack `(wm_low32, relfilenode)` into one `u64` stored in `pgsnap-meta.watermark`.
pub(crate) fn pack_pgsnap_meta(wm: u64, filenode: u32) -> u64 {
    ((wm & 0xFFFF_FFFF) << 32) | (filenode as u64)
}

/// Validate that `meta_lsn` belongs to `current_wm` (invalidating stale markers
/// if a standard WAL drain advanced `wm` without updating `pgsnap-meta`),
/// returning the stored `relfilenode`.
pub(crate) fn unpack_pgsnap_meta(meta_lsn: u64, current_wm: u64) -> Option<u32> {
    if (meta_lsn >> 32) == (current_wm & 0xFFFF_FFFF) {
        Some((meta_lsn & 0xFFFF_FFFF) as u32)
    } else {
        None
    }
}

/// Capture `(xmin_wm, xmax_wm, relfilenode, tup_stat_wm)` inside the bootstrap's
/// exported `REPEATABLE READ` snapshot BEFORE the bootstrap walsender closes.
pub(crate) async fn capture_bootstrap_marker(
    src_url: &str,
    snapshot: &str,
    relid: u32,
    dest_table: &str,
    source_id: &str,
    lsn: u64,
) -> Option<[Watermark; 2]> {
    let mut ws = Walsender::connect_read(src_url).await.ok()?;
    let sql = format!(
        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; \
         SET TRANSACTION SNAPSHOT '{}'; \
         SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint, \
                pg_snapshot_xmax(pg_current_snapshot())::text::bigint, \
                COALESCE(pg_relation_filenode({relid}::oid)::bigint, 0), \
                (COALESCE(pg_stat_get_tuples_inserted({relid}::oid), 0) \
                 + COALESCE(pg_stat_get_tuples_updated({relid}::oid), 0) \
                 + COALESCE(pg_stat_get_tuples_deleted({relid}::oid), 0))::bigint; \
         ROLLBACK",
        pg_str(snapshot),
    );
    let rows = ws.simple_query(&sql).await.ok()?;
    let r = rows.first()?;
    let xmin_wm: u64 = r.first()?.as_deref()?.parse().ok()?;
    let xmax_wm: u64 = r.get(1)?.as_deref()?.parse().ok()?;
    let filenode_u64: u64 = r.get(2)?.as_deref()?.parse().ok()?;
    let filenode = u32::try_from(filenode_u64).ok().filter(|&f| f > 0)?;
    let tup_stat: u64 = r.get(3)?.as_deref()?.parse().ok()?;
    if xmin_wm == 0 {
        return None;
    }
    Some([
        Watermark::Set {
            table: dest_table.to_string(),
            source_id: xid_marker_id(source_id),
            lsn: xmin_wm,
            rows: xmax_wm,
        },
        Watermark::Set {
            table: dest_table.to_string(),
            source_id: meta_marker_id(source_id),
            lsn: pack_pgsnap_meta(lsn, filenode),
            rows: tup_stat,
        },
    ])
}

/// Streaming parser for 1-column `COPY (SELECT (pk)::bigint ...) TO STDOUT (FORMAT binary)`.
struct PgCopyI64Parser {
    buf: Vec<u8>,
    pos: usize,
    header_done: bool,
    trailer_seen: bool,
}

impl PgCopyI64Parser {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(64 << 10),
            pos: 0,
            header_done: false,
            trailer_seen: false,
        }
    }

    fn feed(&mut self, chunk: &[u8], out: &mut Vec<i64>, cap: usize) -> Result<bool> {
        if self.trailer_seen || chunk.is_empty() {
            return Ok(true);
        }
        if self.pos > 0 && self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
        self.buf.extend_from_slice(chunk);

        if !self.header_done {
            let avail = self.buf.len() - self.pos;
            if avail < 19 {
                return Ok(true);
            }
            let h = &self.buf[self.pos..self.pos + 19];
            if &h[..11] != PGCOPY_SIG {
                return Err(Error::Transfer(
                    "pgsnap: bad COPY binary header on PK stream".into(),
                ));
            }
            let ext = u32::from_be_bytes([h[15], h[16], h[17], h[18]]) as usize;
            if avail < 19 + ext {
                return Ok(true);
            }
            self.pos += 19 + ext;
            self.header_done = true;
        }

        loop {
            let avail = self.buf.len() - self.pos;
            if avail < 2 {
                break;
            }
            let ncols = i16::from_be_bytes([self.buf[self.pos], self.buf[self.pos + 1]]);
            if ncols == -1 {
                self.pos += 2;
                self.trailer_seen = true;
                break;
            }
            if ncols != 1 {
                return Err(Error::Transfer(format!(
                    "pgsnap: expected 1 PK column, got {ncols}"
                )));
            }
            if avail < 14 {
                break;
            }
            let len = i32::from_be_bytes([
                self.buf[self.pos + 2],
                self.buf[self.pos + 3],
                self.buf[self.pos + 4],
                self.buf[self.pos + 5],
            ]);
            if len != 8 {
                return Ok(false);
            }
            let pk = i64::from_be_bytes([
                self.buf[self.pos + 6],
                self.buf[self.pos + 7],
                self.buf[self.pos + 8],
                self.buf[self.pos + 9],
                self.buf[self.pos + 10],
                self.buf[self.pos + 11],
                self.buf[self.pos + 12],
                self.buf[self.pos + 13],
            ]);
            self.pos += 14;
            if out.len() >= cap {
                return Ok(false);
            }
            out.push(pk);
        }

        if self.pos > 0 {
            let rem = self.buf.len() - self.pos;
            if rem == 0 {
                self.buf.clear();
            } else {
                self.buf.copy_within(self.pos.., 0);
                self.buf.truncate(rem);
            }
            self.pos = 0;
        }
        Ok(true)
    }
}

async fn connect_pinned_reader(src_url: &str, snap_name: &str) -> Result<Walsender> {
    let mut ws = Walsender::connect_read(src_url).await?;
    let sql = format!(
        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; \
         SET TRANSACTION SNAPSHOT '{}'",
        pg_str(snap_name),
    );
    ws.simple_query(&sql).await?;
    Ok(ws)
}

/// Attempt snapshot-pinned 4-way MVCC `COPY BINARY` delta + 1-col PK anti-diff
/// catch-up into ClickHouse `ReplacingMergeTree(_apitap_ver, _apitap_deleted)`.
/// Returns `Ok(None)` cleanly before touching ClickHouse or the anchor slot on
/// any ineligibility or fallback condition.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_snapshot_delta_drain(
    src_url: &str,
    src: &PgPool,
    tenure: &std::sync::Arc<Tenure<Dest>>,
    slot: &str,
    publication: &str,
    ctxs: &[TableCtx],
    wm: u64,
    confirmed_lsn: Option<u64>,
    stop_line: u64,
    changelog: bool,
    budget_denom: usize,
    text_only: bool,
    has_member_cap: bool,
) -> Result<Option<Vec<(u64, usize)>>> {
    if std::env::var("APITAP_PG_SNAP_CDC").as_deref() == Ok("0") {
        return Ok(None);
    }
    if changelog
        || text_only
        || crate::logbased::run::follow_secs().is_some()
        || has_member_cap
        || budget_denom != 1
        || ctxs.len() != 1
        || confirmed_lsn != Some(wm)
        || wm >= stop_line
        || crate::logbased::pgpeek::explicit_window_or_tx_override()
        || crate::wire::walsender::pg_binary_setting() == Some(false)
    {
        return Ok(None);
    }
    let Dest::Ch(ch_dest) = tenure.dest() else {
        return Ok(None);
    };
    let wal_bytes = stop_line.saturating_sub(wm);
    if wal_bytes < min_snap_wal_bytes() {
        return Ok(None);
    }
    let ctx = &ctxs[0];
    if ctx.pk_cols.len() != 1 {
        return Ok(None);
    }
    let Some((schema, table)) = ctx.qualified.split_once('.') else {
        return Ok(None);
    };
    if !ch_dest
        .store()
        .insert_only_for(&ctx.dest_table, &ctx.pk_cols)
        .await
    {
        return Ok(None);
    }

    // Open fenced ClickHouse unit and verify companion markers + column types.
    let mut h = tenure.open(&[ctx.dest_table.as_str()]).await?;
    let xid_sid = xid_marker_id(&ctx.source_id);
    let meta_sid = meta_marker_id(&ctx.source_id);
    let (xmin_wm, stored_filenode, tup_stat_wm, col_types) = {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };
        u.refuse_clustered(&ctx.dest_table).await?;
        let state_body = u
            .read(&format!(
                "SELECT source_id, argMax(watermark, synced_at), toString(argMax(last_rows, synced_at)) \
                 FROM `_apitap_state` \
                 WHERE dest_table = '{}' AND source_id IN ('{}', '{}') \
                 GROUP BY source_id FORMAT TabSeparatedRaw",
                ch_str(&ctx.dest_table),
                ch_str(&xid_sid),
                ch_str(&meta_sid),
            ))
            .await?;
        let mut got_xid: Option<(u64, u64)> = None;
        let mut got_meta: Option<(u64, u64)> = None;
        for line in state_body.lines().filter(|l| !l.is_empty()) {
            let mut it = line.splitn(3, '\t');
            let (Some(sid), Some(wm_s), Some(rows_s)) = (it.next(), it.next(), it.next()) else {
                continue;
            };
            let (Ok(w), Ok(r)) = (wm_s.trim().parse::<u64>(), rows_s.trim().parse::<u64>()) else {
                continue;
            };
            if sid == xid_sid {
                got_xid = Some((w, r));
            } else if sid == meta_sid {
                got_meta = Some((w, r));
            }
        }
        let (Some((xmin_wm, _xmax_wm)), Some((meta_lsn, tup_stat_wm))) = (got_xid, got_meta) else {
            return Ok(None);
        };
        if xmin_wm == 0 {
            return Ok(None);
        }
        let Some(stored_filenode) = unpack_pgsnap_meta(meta_lsn, wm) else {
            return Ok(None);
        };
        let col_types = u.column_types(&ctx.dest_table).await?;
        (xmin_wm, stored_filenode, tup_stat_wm, col_types)
    };

    // Quick PG version & free slot check before taking a temporary slot.
    let pg_ver_slots: Option<(i32, i32)> = sqlx::query_as(
        "SELECT current_setting('server_version_num')::int, \
         (current_setting('max_replication_slots')::int - (SELECT count(*)::int FROM pg_replication_slots))",
    )
    .fetch_optional(src)
    .await
    .ok()
    .flatten();
    let Some((pg_ver, free_slots)) = pg_ver_slots else {
        return Ok(None);
    };
    if pg_ver < 150_000 || free_slots < 1 {
        return Ok(None);
    }

    // Export a fresh consistent logical snapshot (L_new, snap_name) under a tight
    // 500 ms timeout so any long-running open write tx falls back immediately.
    let mut ws_hold = match Walsender::connect(src_url).await {
        Ok(w) => w,
        Err(_) => return Ok(None),
    };
    if pg_ver >= 170_000 {
        if ws_hold.simple_query("SET transaction_timeout = 0").await.is_err() {
            return Ok(None);
        }
    }
    let tmp_slot = format!("apitap_sn_{}", mint_tag());
    let create_sql = format!(
        "CREATE_REPLICATION_SLOT \"{tmp_slot}\" TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"
    );
    let slot_rows = match tokio::time::timeout(
        Duration::from_millis(500),
        ws_hold.simple_query(&create_sql),
    )
    .await
    {
        Ok(Ok(rows)) => rows,
        _ => {
            drop(ws_hold);
            return Ok(None);
        }
    };
    let Some(consistent_point) = slot_rows
        .first()
        .and_then(|r| r.get(1).cloned().flatten())
    else {
        drop(ws_hold);
        return Ok(None);
    };
    let Some(snap_name) = slot_rows
        .first()
        .and_then(|r| r.get(2).cloned().flatten())
    else {
        drop(ws_hold);
        return Ok(None);
    };
    let Ok(l_new) = lsn_from_string(&consistent_point) else {
        drop(ws_hold);
        return Ok(None);
    };
    if l_new < stop_line || l_new <= wm {
        drop(ws_hold);
        return Ok(None);
    }

    // Open 5 read-only REPEATABLE READ connections concurrently and pin all 5 to snap_name.
    let conn_futs = (0..(SNAP_LANES + 1)).map(|_| connect_pinned_reader(src_url, &snap_name));
    let conns_res = futures::future::try_join_all(conn_futs).await;
    // Immediately drop the temporary replication slot holder now that the 5
    // reader transactions hold the snapshot.
    drop(ws_hold);
    let mut conns = match conns_res {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let mut conn_pk = conns.pop().unwrap();

    // Validate catalog, relfilenode (catches TRUNCATE/CLUSTER/VACUUM FULL), MVCC
    // wraparound safety, PK range, and live columns inside the pinned snapshot.
    let pk_col = &ctx.pk_cols[0];
    let pk_ident = pg_ident(pk_col);
    let qtable = format!("{}.{}", pg_ident(schema), pg_ident(table));
    let xid32_wm = xmin_wm as u32;

    let meta_sql = format!(
        "SELECT \
           c.oid::bigint, \
           c.relkind::text, \
           COALESCE(pg_relation_filenode(c.oid)::bigint, c.relfilenode::bigint), \
           c.reltuples::float8, \
           age(c.relfrozenxid)::bigint, \
           age('{xid32_wm}'::xid)::bigint, \
           pg_snapshot_xmin(pg_current_snapshot())::text::bigint, \
           pg_snapshot_xmax(pg_current_snapshot())::text::bigint, \
           (SELECT count(*) FROM pg_attribute ga \
            WHERE ga.attrelid = c.oid AND ga.attnum > 0 AND NOT ga.attisdropped AND ga.attgenerated <> ''), \
           a.atttypid::bigint, \
           a.attnotnull, \
           (COALESCE(pg_stat_get_tuples_inserted(c.oid), 0) \
            + COALESCE(pg_stat_get_tuples_updated(c.oid), 0) \
            + COALESCE(pg_stat_get_tuples_deleted(c.oid), 0))::bigint, \
           (SELECT ({pk_ident})::bigint FROM ONLY {qtable} ORDER BY {pk_ident} ASC LIMIT 1), \
           (SELECT ({pk_ident})::bigint FROM ONLY {qtable} ORDER BY {pk_ident} DESC LIMIT 1) \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = '{}' \
              AND a.attnum > 0 AND NOT a.attisdropped \
         WHERE n.nspname = '{}' AND c.relname = '{}'",
        pg_str(pk_col),
        pg_str(schema),
        pg_str(table),
    );
    let Ok(meta_rows) = conn_pk.simple_query(&meta_sql).await else {
        return Ok(None);
    };
    let Some(mr) = meta_rows.first() else {
        return Ok(None);
    };
    let parse_opt_u64 = |idx: usize| -> Option<u64> { mr.get(idx)?.as_deref()?.parse().ok() };
    let parse_opt_i64 = |idx: usize| -> Option<i64> { mr.get(idx)?.as_deref()?.parse().ok() };
    let Some(oid_u64) = parse_opt_u64(0) else {
        return Ok(None);
    };
    let relkind = mr.get(1).and_then(|v| v.as_deref()).unwrap_or("");
    let Some(cur_filenode) = parse_opt_u64(2) else {
        return Ok(None);
    };
    let reltuples: f64 = mr
        .get(3)
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse().ok())
        .unwrap_or(f64::MAX);
    let Some(age_relfrozen) = parse_opt_i64(4) else {
        return Ok(None);
    };
    let Some(age_xid_wm) = parse_opt_i64(5) else {
        return Ok(None);
    };
    let Some(xmin_new) = parse_opt_u64(6) else {
        return Ok(None);
    };
    let Some(xmax_new) = parse_opt_u64(7) else {
        return Ok(None);
    };
    let gen_cnt = parse_opt_i64(8).unwrap_or(1);
    let Some(pk_oid_u64) = parse_opt_u64(9) else {
        return Ok(None);
    };
    let pk_notnull = mr.get(10).and_then(|v| v.as_deref()) == Some("t");
    let Some(tup_stat_now) = parse_opt_u64(11) else {
        return Ok(None);
    };
    let min_pk: Option<i64> = mr
        .get(12)
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse().ok());
    let max_pk: Option<i64> = mr
        .get(13)
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse().ok());

    let pk_oid = match u32::try_from(pk_oid_u64) {
        Ok(o) if matches!(o, 21 | 23 | 20) => o,
        _ => return Ok(None),
    };
    if oid_u64 != ctx.relid as u64
        || relkind != "r"
        || cur_filenode != stored_filenode as u64
        || reltuples > MAX_SNAPSHOT_RELTUPLES
        || gen_cnt != 0
        || !pk_notnull
        || age_xid_wm < 0
        || age_relfrozen <= age_xid_wm
        || xmax_new < xmin_wm
        || xmax_new.saturating_sub(xmin_wm) >= MAX_XID_SPAN
    {
        return Ok(None);
    }

    let cols_sql = format!(
        "SELECT attname, atttypid::bigint FROM pg_attribute \
         WHERE attrelid = {}::oid AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
        ctx.relid
    );
    let Ok(col_rows) = conn_pk.simple_query(&cols_sql).await else {
        return Ok(None);
    };
    if col_rows.is_empty() {
        return Ok(None);
    }
    let mut pg_col_names = Vec::with_capacity(col_rows.len());
    let mut pg_col_oids = Vec::with_capacity(col_rows.len());
    for cr in &col_rows {
        let Some(name) = cr.first().and_then(|v| v.as_deref()) else {
            return Ok(None);
        };
        let Some(oid_v) = cr
            .get(1)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u32>().ok())
        else {
            return Ok(None);
        };
        pg_col_names.push(name.to_string());
        pg_col_oids.push(oid_v);
    }
    let ch_data_col_cnt = col_types
        .keys()
        .filter(|k| k.as_str() != "_apitap_ver" && k.as_str() != "_apitap_deleted")
        .count();
    if ch_data_col_cnt != pg_col_names.len() {
        return Ok(None);
    }
    let Some(rb_types) = rb_types_for(&pg_col_names, &col_types, &pg_col_oids) else {
        return Ok(None);
    };
    let Some(pk_text_rb_vec) = text_rb_types_for(&ctx.pk_cols, &col_types) else {
        return Ok(None);
    };
    let pk_rb = pk_text_rb_vec[0];
    if pk_rb.1 {
        // Non-nullable PK required for packed 8-byte RowBinary `toInt64(pk)`.
        return Ok(None);
    }

    let ver = crate::logbased::replay::WindowId::new(wm, l_new).ver();
    let up_cols = insert_only_cols(&pg_col_names);
    let del_cols = insert_only_cols(&ctx.pk_cols);
    let col_select_csv = pg_col_names
        .iter()
        .map(|c| pg_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let pg_pk_ty = pg_pk_type_name(pk_oid);

    let (ranges, n_lanes) = match (min_pk, max_pk) {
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

    let (upserted_rows, deleted_rows) = {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };
        let (up_sql, up_st) = u.prepare_owned_rb(&ctx.dest_table, &up_cols).await?;
        let (del_sql, del_st) = u.prepare_owned_rb(&ctx.dest_table, &del_cols).await?;
        let up_st_ref: Vec<(&str, &str)> = up_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let del_st_ref: Vec<(&str, &str)> = del_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let u_ref: &ChUnit<'_> = &*u;

        // Upsert lanes: stream MVCC-filtered PG COPY BINARY -> Transcoder -> ChOwnedRbStream.
        let mut lane_conns = conns;
        lane_conns.truncate(n_lanes);
        let up_futs = ranges.into_iter().zip(lane_conns.into_iter()).map(|((lo, hi), mut ws)| {
            let copy_sql = format!(
                "COPY (SELECT {col_select_csv} FROM ONLY {qtable} \
                 WHERE {pk_ident} >= {lo}::{pg_pk_ty} AND {pk_ident} <= {hi}::{pg_pk_ty} \
                 AND age(xmin) >= 0 AND age(xmin) <= age('{xid32_wm}'::xid)) \
                 TO STDOUT (FORMAT binary)"
            );
            let rb_types = rb_types.clone();
            let up_sql = &up_sql;
            let up_st_ref = &up_st_ref;
            async move {
                ws.copy_out_start(&copy_sql).await?;
                let mut stream = u_ref.open_prepared_rb_stream(up_sql, up_st_ref).await?;
                let mut tc = Transcoder::with_ver_suffix(rb_types, ver, false);
                let mut raw_buf = Vec::with_capacity(STREAM_CHUNK_BYTES);
                let mut out_buf = Vec::with_capacity(STREAM_CHUNK_BYTES + (64 << 10));
                let mut rows = 0u64;
                let mut sent_any = false;
                while ws.copy_out_next(&mut raw_buf, STREAM_CHUNK_BYTES).await? {
                    if crate::shutdown::requested() {
                        stream.abort();
                        return Ok(None);
                    }
                    if tc.push(&raw_buf, &mut out_buf).is_err() {
                        stream.abort();
                        return Ok(None);
                    }
                    rows += tc.take_rows();
                    if out_buf.len() >= STREAM_CHUNK_BYTES {
                        stream.send_slice(&out_buf).await?;
                        out_buf.clear();
                        sent_any = true;
                    }
                }
                if !tc.finished() {
                    stream.abort();
                    return Ok(None);
                }
                rows += tc.take_rows();
                if !out_buf.is_empty() {
                    stream.send_slice(&out_buf).await?;
                    sent_any = true;
                }
                let _ = ws.simple_query("ROLLBACK").await;
                if sent_any {
                    Ok(Some((Some(stream), rows)))
                } else {
                    stream.abort();
                    Ok(Some((None, 0)))
                }
            }
        });

        // Concurrent 1-column PK anti-diff: PG live PKs vs CH live PKs -> tombstones.
        let ch_pk_sql = format!(
            "SELECT toInt64({}) FROM {} FINAL WHERE `_apitap_deleted` = 0 FORMAT RowBinary",
            ch_ident(pk_col),
            ch_ident(&ctx.dest_table),
        );
        let pg_pk_sql = format!(
            "COPY (SELECT ({pk_ident})::bigint FROM ONLY {qtable}) TO STDOUT (FORMAT binary)"
        );
        let antidiff_fut = async {
            let pg_pks_fut = async {
                let mut pg_pks: Vec<i64> = Vec::with_capacity(
                    (reltuples.max(0.0) as usize).clamp(4096, MAX_PK_ANTIDIFF_ROWS),
                );
                if n_lanes > 0 {
                    conn_pk.copy_out_start(&pg_pk_sql).await?;
                    let mut parser = PgCopyI64Parser::new();
                    let mut raw_buf = Vec::with_capacity(STREAM_CHUNK_BYTES);
                    while conn_pk.copy_out_next(&mut raw_buf, STREAM_CHUNK_BYTES).await? {
                        if crate::shutdown::requested() {
                            return Ok(None);
                        }
                        if !parser.feed(&raw_buf, &mut pg_pks, MAX_PK_ANTIDIFF_ROWS)? {
                            return Ok(None);
                        }
                    }
                    if !parser.trailer_seen {
                        return Ok(None);
                    }
                }
                let _ = conn_pk.simple_query("ROLLBACK").await;
                pg_pks.sort_unstable();
                Ok::<Option<Vec<i64>>, Error>(Some(pg_pks))
            };
            let ch_pks_fut = u_ref.read_raw_bytes(&ch_pk_sql);
            let (pg_pks_opt, ch_bytes) = tokio::try_join!(pg_pks_fut, ch_pks_fut)?;
            let Some(pg_pks) = pg_pks_opt else {
                return Ok::<Option<u64>, Error>(None);
            };
            if ch_bytes.len() % 8 != 0 {
                return Ok(None);
            }
            let mut deleted_pks: Vec<i64> = Vec::new();
            for chunk in ch_bytes.chunks_exact(8) {
                let pk = i64::from_le_bytes(chunk.try_into().unwrap());
                if pg_pks.binary_search(&pk).is_err() {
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

    let stat_delta = tup_stat_now.saturating_sub(tup_stat_wm);
    let reported_rows = stat_delta.max(upserted_rows + deleted_rows);

    let marks = vec![
        Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: ctx.source_id.clone(),
            lsn: l_new,
            rows: reported_rows,
        },
        Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: xid_sid,
            lsn: xmin_new,
            rows: xmax_new,
        },
        Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: meta_sid,
            lsn: pack_pgsnap_meta(l_new, cur_filenode as u32),
            rows: tup_stat_now,
        },
    ];
    tenure.close(h, marks).await?;
    crate::progress::add_rows(reported_rows);

    // O(1) ~2 ms anchor slot confirmation via Walsender standby status.
    let mut ws_ack = Walsender::connect(src_url).await?;
    ws_ack.start_replication(slot, wm, publication, false).await?;
    ws_ack.standby_status(l_new, false).await?;
    ws_ack.stop_replication().await.ok();

    if std::env::var("APITAP_DEBUG").is_ok() {
        eprintln!(
            "[log_based] pg_snap_delta: lanes={n_lanes} wal={} MiB upserted={upserted_rows} deleted={deleted_rows} reported={reported_rows} lsn={}..{}",
            wal_bytes >> 20,
            lsn_to_string(wm),
            lsn_to_string(l_new),
        );
    }
    Ok(Some(vec![(reported_rows, n_lanes.max(1))]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pgsnap_meta_roundtrip_and_wm_mismatch_invalidation() {
        let wm = 0x0000_0012_3456_789Au64;
        let filenode = 16385u32;
        let packed = pack_pgsnap_meta(wm, filenode);
        assert_eq!(unpack_pgsnap_meta(packed, wm), Some(filenode));
        // If a standard WAL drain advanced `wm` without updating `pgsnap-meta`,
        // the mismatch MUST invalidate the stale marker (`None`).
        assert_eq!(unpack_pgsnap_meta(packed, wm + 1), None);
        assert_eq!(unpack_pgsnap_meta(packed, wm.wrapping_sub(1)), None);
    }
}
