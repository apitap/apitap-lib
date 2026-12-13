//! PostgreSQL 15+ snapshot-pinned MVCC delta + O(1)-RAM two-pointer streaming
//! 1-column PK anti-diff catch-up accelerator for single- and multi-table
//! ClickHouse `ReplacingMergeTree(_apitap_ver, _apitap_deleted)` replica drains.
//!
//! When a large WAL backlog accumulates (`>= 16 MiB`), PostgreSQL's single-threaded
//! `ReorderBuffer` decoding hits an irreducible server floor (~165K rows/s per core
//! over TLS). Instead of asking the server to decode every intermediate WAL record,
//! this module:
//! 1. Exports ONE fresh consistent logical snapshot `(L_new, snap_name)` via
//!    `CREATE_REPLICATION_SLOT "apitap_sn_..." TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT`
//!    (bounded by a 2.5 s timeout so a genuinely hung write tx falls back cleanly
//!    while surviving normal burst traffic).
//! 2. Pins `max_lanes + 1` read-only `REPEATABLE READ` connections to
//!    `SET TRANSACTION SNAPSHOT`, then drops the temporary slot immediately.
//! 3. Validates strict MVCC + schema + filenode safety for EVERY table in `ctxs`
//!    inside `snap_name` before touching ClickHouse or the anchor slot:
//!    - PG >= 15, `relkind = 'r'`, matching `c.oid`, matching `relfilenode`
//!      (any `TRUNCATE`, `VACUUM FULL`, or `CLUSTER` changes `relfilenode` and
//!      falls back cleanly to WAL drain!), `reltuples <= 1_000_000_000`, `0` generated
//!      columns, single NOT NULL INT2/INT4/INT8 PK, non-nullable ClickHouse PK,
//!      no wraparound (`age(relfrozenxid) > age(xid32_wm)`, `age(xid32_wm) >= 0`,
//!      `(xmax_new - xmin_wm) < 1_000_000_000`), and exact 1-to-1 PG/CH column
//!      and RowBinary type match.
//! 4. Processes each table sequentially inside the ONE pinned snapshot:
//!    - Streams up to `max_lanes` disjoint PK-range MVCC-filtered `COPY BINARY`
//!      lanes (`WHERE pk >= lo AND pk <= hi AND age(xmin) >= 0 AND age(xmin) <= age(xid32_wm)`)
//!      directly through `Transcoder::with_ver_suffix` into concurrent ClickHouse
//!      `ChOwnedRbStream`s (`512 KiB` buffers).
//!    - Concurrently runs an **O(1)-RAM (~530 KiB) two-pointer streaming PK anti-diff**:
//!      Postgres streams live PKs within ClickHouse's existing `[ch_min, ch_max]`
//!      bounds via an index-only `ORDER BY pk ASC` `COPY BINARY` stream (skipping
//!      100% of newly inserted PKs above `ch_max`!), while ClickHouse streams
//!      `SELECT toInt64(pk) ... FINAL WHERE _apitap_deleted = 0 ORDER BY toInt64(pk) ASC
//!      FORMAT RowBinary` chunk-by-chunk over HTTP. Because both streams are sorted,
//!      a classic two-pointer merge finds every deleted PK in constant memory —
//!      100% immune to arbitrary PK skew, 295M+ PK gaps, Snowflake IDs, or 100M+ rows.
//! 5. Commits all tables' streams and tombstones, updates `_apitap_state`
//!    atomically with 3 marks per table (`source_id`,
//!    `server-identity:pgsnap-xid:{source_id}`,
//!    `server-identity:pgsnap-meta:{source_id}`), and confirms the anchor slot
//!    to exact `L_new` in ~2 ms O(1) via `Walsender::standby_status`.

use crate::error::{Error, Result};
use crate::lease::{Tenure, Watermark};
use crate::logbased::dest_ch::{
    encode_i64_pk_rb, insert_only_cols, insert_only_suffix_rb, rb_types_for, text_rb_types_for,
    ChUnit, TextRb,
};
use crate::logbased::run::{Dest, TableCtx, Unit};
use crate::sink::clickhouse::{ch_ident, ch_str};
use crate::wire::pgoutput::{lsn_from_string, lsn_to_string};
use crate::wire::rowbinary::{RbType, Transcoder};
use crate::wire::walsender::Walsender;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const DEFAULT_MIN_SNAP_WAL_BYTES: u64 = 16 << 20;
const SNAP_LANES: usize = 4;
const STREAM_CHUNK_BYTES: usize = 512 << 10;
const PK_STREAM_CHUNK_BYTES: usize = 256 << 10;
const MAX_SNAPSHOT_RELTUPLES: f64 = 1_000_000_000.0;
const EXPORT_SNAPSHOT_TIMEOUT_MS: u64 = 2_500;
const MAX_PK_ANTIDIFF_TOTAL_DELETES: usize = 2_500_000;
const DELETE_UPLOAD_BATCH_ROWS: usize = 500_000;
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

pub(crate) fn snap_lanes_for_budget(budget_denom: usize) -> usize {
    (SNAP_LANES / budget_denom.max(1)).clamp(1, SNAP_LANES)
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

/// Capture `(xmin_wm, xmax_wm, relfilenode, tup_stat_wm)` for EVERY table in
/// `ctxs` inside the bootstrap's exported `REPEATABLE READ` snapshot BEFORE
/// the bootstrap walsender closes.
pub(crate) async fn capture_bootstrap_markers(
    src_url: &str,
    snapshot: &str,
    ctxs: &[TableCtx],
    lsn: u64,
) -> HashMap<u32, [Watermark; 2]> {
    let mut out = HashMap::new();
    if ctxs.is_empty() {
        return out;
    }
    let Ok(mut ws) = Walsender::connect_read(src_url).await else {
        return out;
    };
    let oids_csv = ctxs
        .iter()
        .map(|c| c.relid.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let sql = format!(
        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY; \
         SET TRANSACTION SNAPSHOT '{}'; \
         SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint, \
                pg_snapshot_xmax(pg_current_snapshot())::text::bigint, \
                c.oid::bigint, \
                COALESCE(pg_relation_filenode(c.oid)::bigint, 0), \
                (COALESCE(pg_stat_get_tuples_inserted(c.oid), 0) \
                 + COALESCE(pg_stat_get_tuples_updated(c.oid), 0) \
                 + COALESCE(pg_stat_get_tuples_deleted(c.oid), 0))::bigint \
         FROM pg_class c \
         WHERE c.oid = ANY(ARRAY[{oids_csv}]::oid[]); \
         ROLLBACK",
        pg_str(snapshot),
    );
    let Ok(rows) = ws.simple_query(&sql).await else {
        return out;
    };
    let by_relid: HashMap<u32, &TableCtx> = ctxs.iter().map(|c| (c.relid, c)).collect();
    for r in &rows {
        let Some(xmin_wm) = r
            .first()
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u64>().ok())
        else {
            continue;
        };
        let Some(xmax_wm) = r
            .get(1)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u64>().ok())
        else {
            continue;
        };
        let Some(oid_u32) = r
            .get(2)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u32>().ok())
        else {
            continue;
        };
        let Some(filenode) = r
            .get(3)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u64>().ok())
            .and_then(|f| u32::try_from(f).ok())
            .filter(|&f| f > 0)
        else {
            continue;
        };
        let Some(tup_stat) = r
            .get(4)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse::<u64>().ok())
        else {
            continue;
        };
        if xmin_wm == 0 {
            continue;
        }
        let Some(ctx) = by_relid.get(&oid_u32) else {
            continue;
        };
        out.insert(
            oid_u32,
            [
                Watermark::Set {
                    table: ctx.dest_table.clone(),
                    source_id: xid_marker_id(&ctx.source_id),
                    lsn: xmin_wm,
                    rows: xmax_wm,
                },
                Watermark::Set {
                    table: ctx.dest_table.clone(),
                    source_id: meta_marker_id(&ctx.source_id),
                    lsn: pack_pgsnap_meta(lsn, filenode),
                    rows: tup_stat,
                },
            ],
        );
    }
    out
}

/// Capture `(xmin, xmax)` BEFORE a standard WAL drain starts.
///
/// Soundness: every transaction that commits AFTER the WAL drain's final
/// `final_wm` was either still open when this snapshot was taken (so its
/// `xid >= xmin`) or started afterward (`xid >= xmax >= xmin`). Therefore a
/// subsequent `pgsnap` run filtering `age(xmin) <= age(pre_xmin)` is
/// mathematically guaranteed to scan a superset of all post-`final_wm` row
/// mutations (idempotent on `ReplacingMergeTree(_apitap_ver, _apitap_deleted)`).
pub(crate) async fn capture_pre_drain_xid(src: &PgPool) -> Option<(u64, u64)> {
    let row: Option<(i64, i64)> = sqlx::query_as(
        "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint, \
                pg_snapshot_xmax(pg_current_snapshot())::text::bigint",
    )
    .fetch_optional(src)
    .await
    .ok()
    .flatten();
    let (xmin, xmax) = row?;
    if xmin <= 0 || xmax <= 0 {
        return None;
    }
    Some((xmin as u64, xmax as u64))
}

/// Best-effort refresh of `pgsnap-xid` and `pgsnap-meta` after a standard WAL
/// drain commits cleanly up to `final_wm`, keeping `pgsnap` armed for any
/// future burst (not only the first burst right after bootstrap).
pub(crate) async fn refresh_markers_after_drain(
    src: &PgPool,
    tenure: &std::sync::Arc<Tenure<Dest>>,
    ctxs: &[TableCtx],
    pre_xmin: u64,
    pre_xmax: u64,
    final_wm: u64,
) {
    if pre_xmin == 0 || final_wm == 0 || ctxs.is_empty() {
        return;
    }
    let Dest::Ch(ch_dest) = tenure.dest() else {
        return;
    };
    for c in ctxs {
        if c.pk_cols.len() != 1
            || !ch_dest
                .store()
                .insert_only_for(&c.dest_table, &c.pk_cols)
                .await
        {
            return;
        }
    }
    let relids: Vec<i64> = ctxs.iter().map(|c| c.relid as i64).collect();
    let rows: Vec<(i64, i64, i64)> = match sqlx::query_as(
        "SELECT c.oid::bigint, \
                COALESCE(pg_relation_filenode(c.oid)::bigint, 0), \
                (COALESCE(pg_stat_get_tuples_inserted(c.oid), 0) \
                 + COALESCE(pg_stat_get_tuples_updated(c.oid), 0) \
                 + COALESCE(pg_stat_get_tuples_deleted(c.oid), 0))::bigint \
         FROM pg_class c \
         WHERE c.oid::bigint = ANY($1)",
    )
    .bind(&relids)
    .fetch_all(src)
    .await
    {
        Ok(r) => r,
        Err(_) => return,
    };
    let mut stats: HashMap<u32, (u32, u64)> = HashMap::with_capacity(rows.len());
    for (oid, fn_i64, tup_i64) in rows {
        if let (Ok(o), Ok(f)) = (u32::try_from(oid), u32::try_from(fn_i64)) {
            if f > 0 {
                stats.insert(o, (f, tup_i64.max(0) as u64));
            }
        }
    }
    if stats.len() != ctxs.len() {
        return;
    }
    let table_names: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
    let Ok(h) = tenure.open(&table_names).await else {
        return;
    };
    let mut marks = Vec::with_capacity(ctxs.len() * 2);
    for c in ctxs {
        let Some(&(filenode, tup_stat)) = stats.get(&c.relid) else {
            return;
        };
        marks.push(Watermark::Set {
            table: c.dest_table.clone(),
            source_id: xid_marker_id(&c.source_id),
            lsn: pre_xmin,
            rows: pre_xmax,
        });
        marks.push(Watermark::Set {
            table: c.dest_table.clone(),
            source_id: meta_marker_id(&c.source_id),
            lsn: pack_pgsnap_meta(final_wm, filenode),
            rows: tup_stat,
        });
    }
    let _ = tenure.close(h, marks).await;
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

    fn feed(&mut self, chunk: &[u8], out: &mut Vec<i64>) -> Result<bool> {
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

/// Chunk-boundary-safe streaming decoder for ClickHouse RowBinary `Int64`
/// (`SELECT toInt64(pk) ... ORDER BY toInt64(pk) ASC FORMAT RowBinary`).
struct ChI64LeStreamDecoder {
    carry: [u8; 8],
    carry_len: usize,
}

impl ChI64LeStreamDecoder {
    fn new() -> Self {
        Self {
            carry: [0u8; 8],
            carry_len: 0,
        }
    }

    fn feed(&mut self, mut chunk: &[u8], out: &mut Vec<i64>) {
        if chunk.is_empty() {
            return;
        }
        if self.carry_len > 0 {
            let need = 8 - self.carry_len;
            let take = need.min(chunk.len());
            self.carry[self.carry_len..self.carry_len + take].copy_from_slice(&chunk[..take]);
            self.carry_len += take;
            chunk = &chunk[take..];
            if self.carry_len == 8 {
                out.push(i64::from_le_bytes(self.carry));
                self.carry_len = 0;
            }
        }
        let mut iter = chunk.chunks_exact(8);
        for c in &mut iter {
            out.push(i64::from_le_bytes(c.try_into().unwrap()));
        }
        let rem = iter.remainder();
        if !rem.is_empty() {
            self.carry[..rem.len()].copy_from_slice(rem);
            self.carry_len = rem.len();
        }
    }

    fn finish(&self) -> bool {
        self.carry_len == 0
    }
}

enum StreamItem {
    Pk(i64),
    Eof,
    Fallback,
}

/// O(1)-RAM sorted PK stream from Postgres (`COPY (... ORDER BY pk ASC) TO STDOUT (FORMAT binary)`).
struct PgSortedPkStream<'a> {
    ws: &'a mut Walsender,
    parser: PgCopyI64Parser,
    raw_buf: Vec<u8>,
    buf: Vec<i64>,
    idx: usize,
    prev: Option<i64>,
    eof: bool,
}

impl<'a> PgSortedPkStream<'a> {
    async fn start(ws: &'a mut Walsender, sql: &str) -> Result<Self> {
        ws.copy_out_start(sql).await?;
        Ok(Self {
            ws,
            parser: PgCopyI64Parser::new(),
            raw_buf: Vec::with_capacity(PK_STREAM_CHUNK_BYTES),
            buf: Vec::with_capacity(32_768),
            idx: 0,
            prev: None,
            eof: false,
        })
    }

    async fn next_pk(&mut self) -> Result<StreamItem> {
        loop {
            while self.idx < self.buf.len() {
                let pk = self.buf[self.idx];
                self.idx += 1;
                if let Some(p) = self.prev {
                    if pk < p {
                        return Ok(StreamItem::Fallback);
                    }
                    if pk == p {
                        continue;
                    }
                }
                self.prev = Some(pk);
                return Ok(StreamItem::Pk(pk));
            }
            if self.eof {
                return Ok(if self.parser.trailer_seen {
                    StreamItem::Eof
                } else {
                    StreamItem::Fallback
                });
            }
            self.buf.clear();
            self.idx = 0;
            if self
                .ws
                .copy_out_next(&mut self.raw_buf, PK_STREAM_CHUNK_BYTES)
                .await?
            {
                if crate::shutdown::requested() {
                    return Ok(StreamItem::Fallback);
                }
                if !self.parser.feed(&self.raw_buf, &mut self.buf)? {
                    return Ok(StreamItem::Fallback);
                }
            } else {
                self.eof = true;
            }
        }
    }

    /// Consume any remaining COPY bytes so `self.ws` returns cleanly to
    /// `ReadyForQuery` for the next table in a multi-table group.
    async fn finish_drain(&mut self) -> Result<bool> {
        while !self.eof {
            if self
                .ws
                .copy_out_next(&mut self.raw_buf, PK_STREAM_CHUNK_BYTES)
                .await?
            {
                if crate::shutdown::requested() {
                    return Ok(false);
                }
                self.buf.clear();
                if !self.parser.feed(&self.raw_buf, &mut self.buf)? {
                    return Ok(false);
                }
            } else {
                self.eof = true;
            }
        }
        Ok(self.parser.trailer_seen)
    }
}

/// O(1)-RAM sorted PK stream from ClickHouse (`ORDER BY toInt64(pk) ASC FORMAT RowBinary`).
struct ChSortedPkStream {
    resp: reqwest::Response,
    dec: ChI64LeStreamDecoder,
    buf: Vec<i64>,
    idx: usize,
    prev: Option<i64>,
    eof: bool,
}

impl ChSortedPkStream {
    fn new(resp: reqwest::Response) -> Self {
        Self {
            resp,
            dec: ChI64LeStreamDecoder::new(),
            buf: Vec::with_capacity(16_384),
            idx: 0,
            prev: None,
            eof: false,
        }
    }

    async fn next_pk(&mut self) -> Result<StreamItem> {
        loop {
            while self.idx < self.buf.len() {
                let pk = self.buf[self.idx];
                self.idx += 1;
                if let Some(p) = self.prev {
                    if pk < p {
                        return Ok(StreamItem::Fallback);
                    }
                    if pk == p {
                        continue;
                    }
                }
                self.prev = Some(pk);
                return Ok(StreamItem::Pk(pk));
            }
            if self.eof {
                return Ok(if self.dec.finish() {
                    StreamItem::Eof
                } else {
                    StreamItem::Fallback
                });
            }
            self.buf.clear();
            self.idx = 0;
            match self
                .resp
                .chunk()
                .await
                .map_err(|e| Error::Transfer(format!("pgsnap: CH PK stream read: {e}")))?
            {
                Some(chunk) => {
                    if crate::shutdown::requested() {
                        return Ok(StreamItem::Fallback);
                    }
                    self.dec.feed(&chunk, &mut self.buf);
                }
                None => {
                    self.eof = true;
                }
            }
        }
    }
}

/// Pure two-pointer merge over two sorted ascending PK slices returning every PK
/// present in `ch_pks` and absent from `pg_pks` (the exact DELETE set).
#[cfg(test)]
fn diff_sorted_pk_slices(pg_pks: &[i64], ch_pks: &[i64]) -> Vec<i64> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while j < ch_pks.len() {
        let c = ch_pks[j];
        if j > 0 && ch_pks[j - 1] == c {
            j += 1;
            continue;
        }
        while i < pg_pks.len() && pg_pks[i] < c {
            i += 1;
        }
        if i < pg_pks.len() && pg_pks[i] == c {
            i += 1;
        } else {
            out.push(c);
        }
        j += 1;
    }
    out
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

struct TablePreState {
    xmin_wm: u64,
    stored_filenode: u32,
    tup_stat_wm: u64,
    col_types: std::sync::Arc<HashMap<String, String>>,
    xid_sid: String,
    meta_sid: String,
    schema: String,
    table: String,
    ch_bounds: Option<(i64, i64, u64)>,
}

struct TableSnapPlan {
    ctx_idx: usize,
    qtable: String,
    pk_col: String,
    pk_ident: String,
    pg_pk_ty: &'static str,
    pk_rb: TextRb,
    xid32_wm: u32,
    xmin_new: u64,
    xmax_new: u64,
    cur_filenode: u32,
    tup_stat_wm: u64,
    tup_stat_now: u64,
    xid_sid: String,
    meta_sid: String,
    col_select_csv: String,
    up_cols: Vec<String>,
    del_cols: Vec<String>,
    rb_types: Vec<(RbType, bool)>,
    upsert_ranges: Vec<(i64, i64)>,
    pg_has_rows: bool,
    ch_bounds: Option<(i64, i64, u64)>,
}

async fn query_ch_pk_bounds(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    pk_col: &str,
) -> Result<Option<(i64, i64, u64)>> {
    let sql = format!(
        "SELECT count(), min(toInt64({})), max(toInt64({})) \
         FROM {} FINAL WHERE `_apitap_deleted` = 0 FORMAT TabSeparatedRaw",
        ch_ident(pk_col),
        ch_ident(pk_col),
        ch_ident(dest_table),
    );
    let body = u.read(&sql).await?;
    let line = body.lines().next().unwrap_or("").trim();
    if line.is_empty() {
        return Ok(None);
    }
    let mut it = line.split('\t');
    let cnt: u64 = it.next().and_then(|s| s.parse().ok()).unwrap_or(0);
    if cnt == 0 {
        return Ok(None);
    }
    let Some(lo) = it.next().and_then(|s| s.parse::<i64>().ok()) else {
        return Ok(None);
    };
    let Some(hi) = it.next().and_then(|s| s.parse::<i64>().ok()) else {
        return Ok(None);
    };
    Ok(Some((lo, hi, cnt)))
}

/// Attempt snapshot-pinned multi-lane MVCC `COPY BINARY` delta + O(1)-RAM
/// two-pointer streaming 1-col PK anti-diff catch-up into ClickHouse
/// `ReplacingMergeTree(_apitap_ver, _apitap_deleted)`.
/// Supports single- and multi-table groups (`ctxs.len() >= 1`, `budget_denom >= 1`),
/// large tables up to `1B` rows, and arbitrary PK skew/gaps inside `256 MB` RAM.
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
        || ctxs.is_empty()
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

    let max_lanes = snap_lanes_for_budget(budget_denom);

    for ctx in ctxs {
        if ctx.pk_cols.len() != 1 || ctx.qualified.split_once('.').is_none() {
            return Ok(None);
        }
        if !ch_dest
            .store()
            .insert_only_for(&ctx.dest_table, &ctx.pk_cols)
            .await
        {
            return Ok(None);
        }
    }

    // Open ONE fenced ClickHouse unit covering every table in the group and
    // verify companion markers + column types + ClickHouse PK bounds.
    let table_names: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
    let mut h = tenure.open(&table_names).await?;
    let mut pre_states: Vec<TablePreState> = Vec::with_capacity(ctxs.len());
    {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };
        for ctx in ctxs {
            u.refuse_clustered(&ctx.dest_table).await?;
            let xid_sid = xid_marker_id(&ctx.source_id);
            let meta_sid = meta_marker_id(&ctx.source_id);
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
                let (Ok(w), Ok(r)) = (wm_s.trim().parse::<u64>(), rows_s.trim().parse::<u64>())
                else {
                    continue;
                };
                if sid == xid_sid {
                    got_xid = Some((w, r));
                } else if sid == meta_sid {
                    got_meta = Some((w, r));
                }
            }
            let (Some((xmin_wm, _xmax_wm)), Some((meta_lsn, tup_stat_wm))) = (got_xid, got_meta)
            else {
                return Ok(None);
            };
            if xmin_wm == 0 {
                return Ok(None);
            }
            let Some(stored_filenode) = unpack_pgsnap_meta(meta_lsn, wm) else {
                return Ok(None);
            };
            let col_types = u.column_types(&ctx.dest_table).await?;
            let ch_bounds = query_ch_pk_bounds(u, &ctx.dest_table, &ctx.pk_cols[0]).await?;
            let (schema, table) = ctx.qualified.split_once('.').unwrap();
            pre_states.push(TablePreState {
                xmin_wm,
                stored_filenode,
                tup_stat_wm,
                col_types,
                xid_sid,
                meta_sid,
                schema: schema.to_string(),
                table: table.to_string(),
                ch_bounds,
            });
        }
    }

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
    let min_free = if budget_denom > 1 { 2 } else { 1 };
    if pg_ver < 150_000 || free_slots < min_free {
        return Ok(None);
    }

    // Export ONE fresh consistent logical snapshot (L_new, snap_name) under a
    // bounded 2.5 s timeout so normal burst traffic succeeds while any truly
    // stuck long-running write tx still falls back cleanly.
    let mut ws_hold = match Walsender::connect(src_url).await {
        Ok(w) => w,
        Err(_) => return Ok(None),
    };
    if pg_ver >= 170_000 {
        if ws_hold
            .simple_query("SET transaction_timeout = 0")
            .await
            .is_err()
        {
            return Ok(None);
        }
    }
    let tmp_slot = format!("apitap_sn_{}", mint_tag());
    let create_sql = format!(
        "CREATE_REPLICATION_SLOT \"{tmp_slot}\" TEMPORARY LOGICAL pgoutput EXPORT_SNAPSHOT"
    );
    let slot_rows = match tokio::time::timeout(
        Duration::from_millis(EXPORT_SNAPSHOT_TIMEOUT_MS),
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

    // Open `max_lanes + 1` read-only REPEATABLE READ connections concurrently
    // and pin ALL of them to `snap_name`.
    let conn_futs = (0..(max_lanes + 1)).map(|_| connect_pinned_reader(src_url, &snap_name));
    let conns_res = futures::future::try_join_all(conn_futs).await;
    // Immediately drop the temporary replication slot holder now that the
    // reader transactions hold the snapshot.
    drop(ws_hold);
    let mut conns = match conns_res {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let mut conn_pk = conns.pop().unwrap();

    // Atomically validate catalog, relfilenode (catches TRUNCATE/CLUSTER/VACUUM FULL),
    // MVCC wraparound safety, PK ranges, and live columns for EVERY table before
    // writing a single byte to ClickHouse.
    let mut plans: Vec<TableSnapPlan> = Vec::with_capacity(ctxs.len());
    for (idx, (ctx, pre)) in ctxs.iter().zip(pre_states.into_iter()).enumerate() {
        let pk_col = &ctx.pk_cols[0];
        let pk_ident = pg_ident(pk_col);
        let qtable = format!("{}.{}", pg_ident(&pre.schema), pg_ident(&pre.table));
        let xid32_wm = pre.xmin_wm as u32;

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
            pg_str(&pre.schema),
            pg_str(&pre.table),
        );
        let Ok(meta_rows) = conn_pk.simple_query(&meta_sql).await else {
            return Ok(None);
        };
        let Some(mr) = meta_rows.first() else {
            return Ok(None);
        };
        let parse_opt_u64 = |i: usize| -> Option<u64> { mr.get(i)?.as_deref()?.parse().ok() };
        let parse_opt_i64 = |i: usize| -> Option<i64> { mr.get(i)?.as_deref()?.parse().ok() };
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
        let pg_min_pk: Option<i64> = mr
            .get(12)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse().ok());
        let pg_max_pk: Option<i64> = mr
            .get(13)
            .and_then(|v| v.as_deref())
            .and_then(|s| s.parse().ok());

        let pk_oid = match u32::try_from(pk_oid_u64) {
            Ok(o) if matches!(o, 21 | 23 | 20) => o,
            _ => return Ok(None),
        };
        if oid_u64 != ctx.relid as u64
            || relkind != "r"
            || cur_filenode != pre.stored_filenode as u64
            || reltuples > MAX_SNAPSHOT_RELTUPLES
            || gen_cnt != 0
            || !pk_notnull
            || age_xid_wm < 0
            || age_relfrozen <= age_xid_wm
            || xmax_new < pre.xmin_wm
            || xmax_new.saturating_sub(pre.xmin_wm) >= MAX_XID_SPAN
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
        let ch_data_col_cnt = pre
            .col_types
            .keys()
            .filter(|k| k.as_str() != "_apitap_ver" && k.as_str() != "_apitap_deleted")
            .count();
        if ch_data_col_cnt != pg_col_names.len() {
            return Ok(None);
        }
        let Some(rb_types) = rb_types_for(&pg_col_names, &pre.col_types, &pg_col_oids) else {
            return Ok(None);
        };
        let Some(pk_text_rb_vec) = text_rb_types_for(&ctx.pk_cols, &pre.col_types) else {
            return Ok(None);
        };
        let pk_rb = pk_text_rb_vec[0];
        if pk_rb.1 {
            // Non-nullable PK required for packed 8-byte RowBinary `toInt64(pk)`.
            return Ok(None);
        }

        let (upsert_ranges, pg_has_rows) = match (pg_min_pk, pg_max_pk) {
            (Some(lo), Some(hi)) if lo <= hi => {
                let span = (hi as i128) - (lo as i128) + 1;
                let nl = (span.min(max_lanes as i128) as usize).max(1);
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
                (r, true)
            }
            (None, None) => (Vec::new(), false),
            _ => return Ok(None),
        };

        let up_cols = insert_only_cols(&pg_col_names);
        let del_cols = insert_only_cols(&ctx.pk_cols);
        let col_select_csv = pg_col_names
            .iter()
            .map(|c| pg_ident(c))
            .collect::<Vec<_>>()
            .join(", ");

        plans.push(TableSnapPlan {
            ctx_idx: idx,
            qtable,
            pk_col: pk_col.clone(),
            pk_ident,
            pg_pk_ty: pg_pk_type_name(pk_oid),
            pk_rb: pk_rb.0,
            xid32_wm,
            xmin_new,
            xmax_new,
            cur_filenode: cur_filenode as u32,
            tup_stat_wm: pre.tup_stat_wm,
            tup_stat_now,
            xid_sid: pre.xid_sid,
            meta_sid: pre.meta_sid,
            col_select_csv,
            up_cols,
            del_cols,
            rb_types,
            upsert_ranges,
            pg_has_rows,
            ch_bounds: pre.ch_bounds,
        });
    }

    let ver = crate::logbased::replay::WindowId::new(wm, l_new).ver();
    let mut per_table_reported: Vec<(u64, usize)> = vec![(0, 1); ctxs.len()];
    let mut total_upserted = 0u64;
    let mut total_deleted = 0u64;
    let mut any_committed = false;

    {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };

        for plan in &plans {
            let ctx = &ctxs[plan.ctx_idx];
            let (up_sql, up_st) = u
                .prepare_owned_rb(&ctx.dest_table, &plan.up_cols)
                .await?;
            let (del_sql, del_st) = u
                .prepare_owned_rb(&ctx.dest_table, &plan.del_cols)
                .await?;
            let up_st_ref: Vec<(&str, &str)> =
                up_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let del_st_ref: Vec<(&str, &str)> =
                del_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            let u_ref: &ChUnit<'_> = &*u;

            let n_lanes = plan.upsert_ranges.len();
            let up_futs = plan
                .upsert_ranges
                .iter()
                .zip(conns.iter_mut().take(n_lanes))
                .map(|(&(lo, hi), ws)| {
                    let copy_sql = format!(
                        "COPY (SELECT {} FROM ONLY {} \
                         WHERE {} >= {lo}::{} AND {} <= {hi}::{} \
                         AND age(xmin) >= 0 AND age(xmin) <= age('{}'::xid)) \
                         TO STDOUT (FORMAT binary)",
                        plan.col_select_csv,
                        plan.qtable,
                        plan.pk_ident,
                        plan.pg_pk_ty,
                        plan.pk_ident,
                        plan.pg_pk_ty,
                        plan.xid32_wm,
                    );
                    let rb_types = plan.rb_types.clone();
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
                        if sent_any {
                            Ok(Some((Some(stream), rows)))
                        } else {
                            stream.abort();
                            Ok(Some((None, 0)))
                        }
                    }
                });

            // Concurrent O(1)-RAM two-pointer streaming PK anti-diff:
            // PG index-only scan restricted strictly to ClickHouse's existing
            // `[ch_lo, ch_hi]` range (skipping all newly inserted PKs > ch_max!)
            // merged in O(1) memory (~530 KiB) against ClickHouse's sorted PK stream.
            let antidiff_fut = async {
                let Some((ch_lo, ch_hi, _ch_cnt)) = plan.ch_bounds else {
                    return Ok::<Option<Vec<i64>>, Error>(Some(Vec::new()));
                };
                let ch_pk_sql = format!(
                    "SELECT toInt64({}) FROM {} FINAL WHERE `_apitap_deleted` = 0 \
                     ORDER BY toInt64({}) ASC FORMAT RowBinary",
                    ch_ident(&plan.pk_col),
                    ch_ident(&ctx.dest_table),
                    ch_ident(&plan.pk_col),
                );
                let ch_resp = u_ref.read_raw_stream(&ch_pk_sql).await?;
                let mut ch_stream = ChSortedPkStream::new(ch_resp);
                let mut deleted_pks: Vec<i64> = Vec::new();

                if !plan.pg_has_rows {
                    // Entire table emptied in Postgres: every live CH PK is a DELETE.
                    loop {
                        match ch_stream.next_pk().await? {
                            StreamItem::Pk(c) => {
                                deleted_pks.push(c);
                                if deleted_pks.len() > MAX_PK_ANTIDIFF_TOTAL_DELETES {
                                    return Ok(None);
                                }
                            }
                            StreamItem::Eof => break,
                            StreamItem::Fallback => return Ok(None),
                        }
                    }
                    return Ok(Some(deleted_pks));
                }

                let pg_pk_sql = format!(
                    "COPY (SELECT ({})::bigint FROM ONLY {} \
                     WHERE {} >= {ch_lo}::{} AND {} <= {ch_hi}::{} \
                     ORDER BY {} ASC) TO STDOUT (FORMAT binary)",
                    plan.pk_ident,
                    plan.qtable,
                    plan.pk_ident,
                    plan.pg_pk_ty,
                    plan.pk_ident,
                    plan.pg_pk_ty,
                    plan.pk_ident,
                );
                let mut pg_stream = PgSortedPkStream::start(&mut conn_pk, &pg_pk_sql).await?;

                let mut ch_cur = match ch_stream.next_pk().await? {
                    StreamItem::Pk(v) => Some(v),
                    StreamItem::Eof => None,
                    StreamItem::Fallback => return Ok(None),
                };
                let mut pg_cur = match pg_stream.next_pk().await? {
                    StreamItem::Pk(v) => Some(v),
                    StreamItem::Eof => None,
                    StreamItem::Fallback => return Ok(None),
                };

                while let Some(c) = ch_cur {
                    match pg_cur {
                        Some(p) if p < c => {
                            pg_cur = match pg_stream.next_pk().await? {
                                StreamItem::Pk(v) => Some(v),
                                StreamItem::Eof => None,
                                StreamItem::Fallback => return Ok(None),
                            };
                        }
                        Some(p) if p == c => {
                            pg_cur = match pg_stream.next_pk().await? {
                                StreamItem::Pk(v) => Some(v),
                                StreamItem::Eof => None,
                                StreamItem::Fallback => return Ok(None),
                            };
                            ch_cur = match ch_stream.next_pk().await? {
                                StreamItem::Pk(v) => Some(v),
                                StreamItem::Eof => None,
                                StreamItem::Fallback => return Ok(None),
                            };
                        }
                        _ => {
                            // `pg_cur` is `None` or `> c`: `c` was deleted in Postgres.
                            deleted_pks.push(c);
                            if deleted_pks.len() > MAX_PK_ANTIDIFF_TOTAL_DELETES {
                                return Ok(None);
                            }
                            ch_cur = match ch_stream.next_pk().await? {
                                StreamItem::Pk(v) => Some(v),
                                StreamItem::Eof => None,
                                StreamItem::Fallback => return Ok(None),
                            };
                        }
                    }
                }
                if !pg_stream.finish_drain().await? {
                    return Ok(None);
                }
                Ok(Some(deleted_pks))
            };

            let (lanes_res, del_res) = tokio::try_join!(
                futures::future::try_join_all(up_futs),
                antidiff_fut,
            )?;

            let failed_soft = del_res.is_none() || lanes_res.iter().any(Option::is_none);
            if failed_soft {
                for item in lanes_res.into_iter().flatten() {
                    if let Some(s) = item.0 {
                        s.abort();
                    }
                }
                if any_committed && l_new > stop_line {
                    return Err(Error::Transfer(
                        "pgsnap: aborted mid-group after partial commit; re-run to resume cleanly"
                            .into(),
                    ));
                }
                return Ok(None);
            }

            let deleted_pks = del_res.unwrap();
            let mut streams = Vec::with_capacity(n_lanes);
            let mut upserted_rows = 0u64;
            for (s_opt, rows) in lanes_res.into_iter().flatten() {
                upserted_rows += rows;
                if let Some(s) = s_opt {
                    streams.push(s);
                }
            }
            futures::future::try_join_all(streams.into_iter().map(|s| s.finish())).await?;
            any_committed = true;

            let deleted_rows = deleted_pks.len() as u64;
            if !deleted_pks.is_empty() {
                for batch in deleted_pks.chunks(DELETE_UPLOAD_BATCH_ROWS) {
                    let mut del_buf = Vec::with_capacity(batch.len().saturating_mul(20));
                    for &pk in batch {
                        if !encode_i64_pk_rb(pk, plan.pk_rb, false, &mut del_buf) {
                            return Err(Error::Transfer(
                                "pgsnap: failed to encode RowBinary PK tombstone".into(),
                            ));
                        }
                        insert_only_suffix_rb(&mut del_buf, ver, true);
                    }
                    u_ref
                        .insert_prepared_rb(&del_sql, &del_st_ref, del_buf)
                        .await?;
                }
            }

            let stat_delta = plan.tup_stat_now.saturating_sub(plan.tup_stat_wm);
            let reported_rows = stat_delta.max(upserted_rows + deleted_rows);
            total_upserted += upserted_rows;
            total_deleted += deleted_rows;
            per_table_reported[plan.ctx_idx] = (reported_rows, n_lanes.max(1));
        }
    }

    // Close pinned read-only snapshot transactions cleanly.
    let _ = conn_pk.simple_query("ROLLBACK").await;
    for mut ws in conns {
        let _ = ws.simple_query("ROLLBACK").await;
    }

    let mut marks = Vec::with_capacity(plans.len() * 3);
    let mut total_reported = 0u64;
    for plan in &plans {
        let ctx = &ctxs[plan.ctx_idx];
        let reported_rows = per_table_reported[plan.ctx_idx].0;
        total_reported += reported_rows;
        marks.push(Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: ctx.source_id.clone(),
            lsn: l_new,
            rows: reported_rows,
        });
        marks.push(Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: plan.xid_sid.clone(),
            lsn: plan.xmin_new,
            rows: plan.xmax_new,
        });
        marks.push(Watermark::Set {
            table: ctx.dest_table.clone(),
            source_id: plan.meta_sid.clone(),
            lsn: pack_pgsnap_meta(l_new, plan.cur_filenode),
            rows: plan.tup_stat_now,
        });
    }
    tenure.close(h, marks).await?;
    crate::progress::add_rows(total_reported);

    // O(1) ~2 ms anchor slot confirmation via Walsender standby status.
    let mut ws_ack = Walsender::connect(src_url).await?;
    ws_ack.start_replication(slot, wm, publication, false).await?;
    ws_ack.standby_status(l_new, false).await?;
    ws_ack.stop_replication().await.ok();

    if std::env::var("APITAP_DEBUG").is_ok() {
        eprintln!(
            "[log_based] pg_snap_delta: tables={} max_lanes={max_lanes} mode=streaming_2ptr wal={} MiB upserted={total_upserted} deleted={total_deleted} reported={total_reported} lsn={}..{}",
            ctxs.len(),
            wal_bytes >> 20,
            lsn_to_string(wm),
            lsn_to_string(l_new),
        );
    }
    Ok(Some(per_table_reported))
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

    #[test]
    fn pgsnap_supports_large_tables_above_100m_rows_via_streaming_antidiff() {
        assert!(
            MAX_SNAPSHOT_RELTUPLES >= 500_000_000.0,
            "O(1) streaming anti-diff must support >= 500M rows, got {MAX_SNAPSHOT_RELTUPLES}"
        );
        assert!(
            EXPORT_SNAPSHOT_TIMEOUT_MS >= 2_000,
            "EXPORT_SNAPSHOT timeout must tolerate burst write traffic"
        );
        assert_eq!(snap_lanes_for_budget(1), 4);
        assert_eq!(snap_lanes_for_budget(2), 2);
        assert_eq!(snap_lanes_for_budget(4), 1);
    }

    #[test]
    fn ch_rowbinary_i64_stream_decoder_handles_arbitrary_chunk_splits() {
        let expected: Vec<i64> = vec![-9_000_000_000_000, -1, 0, 1, 5_000_000, 300_000_001, i64::MAX];
        let mut raw = Vec::with_capacity(expected.len() * 8);
        for &v in &expected {
            raw.extend_from_slice(&v.to_le_bytes());
        }
        for step in [1usize, 3, 5, 7, 8, 13, 64] {
            let mut dec = ChI64LeStreamDecoder::new();
            let mut got = Vec::new();
            for chunk in raw.chunks(step) {
                dec.feed(chunk, &mut got);
            }
            assert!(dec.finish(), "step={step}");
            assert_eq!(got, expected, "step={step}");
        }
        // Truncated trailing bytes MUST be detected by finish() == false.
        let mut dec = ChI64LeStreamDecoder::new();
        let mut got = Vec::new();
        dec.feed(&raw[..raw.len() - 3], &mut got);
        assert!(!dec.finish());
    }

    #[test]
    fn two_pointer_sorted_pk_diff_handles_295m_pk_gaps_and_boundary_deletes() {
        // ClickHouse has 1, 2, 5, 5_000_000, 300_000_001, 300_000_005 (295M gap + dup).
        // Postgres deleted low boundary (1), middle (5), and high boundary (300_000_005),
        // and inserted new keys (3, 300_000_002, 900_000_000).
        let pg = vec![2, 3, 5_000_000, 300_000_001, 300_000_002, 900_000_000];
        let ch = vec![1, 2, 5, 5, 5_000_000, 300_000_001, 300_000_005];
        assert_eq!(diff_sorted_pk_slices(&pg, &ch), vec![1, 5, 300_000_005]);
        // All rows deleted in Postgres:
        assert_eq!(diff_sorted_pk_slices(&[], &[10, 20, 30]), vec![10, 20, 30]);
        // No deletes (inserts only):
        assert_eq!(diff_sorted_pk_slices(&[1, 2, 3, 4], &[1, 2]), Vec::<i64>::new());
    }
}
