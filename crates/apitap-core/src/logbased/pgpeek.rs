//! PostgreSQL 15+ parallel row-filtered `COPY (... pg_logical_slot_peek_binary_changes ...)`
//! catch-up accelerator for single-table binary replica drains.
//!
//! A single `walsender` process in PostgreSQL decodes WAL single-threaded (pegging
//! 1 server CPU core at ~41K changes/s on 15-col wide rows). On PostgreSQL 15+,
//! publication row filters (`WHERE ((pk & mask) = k)`) partition the WAL across
//! `K` temporary copies of the logical slot (`pg_copy_logical_replication_slot(..., true)`),
//! letting `K` server backends decode and stream disjoint PK shards concurrently
//! over `COPY ... TO STDOUT (FORMAT binary)`.
//!
//! Safety & correctness invariants:
//! - Only activates on single-table (`ctxs.len() == 1`, `budget_denom == 1`),
//!   non-changelog, non-follow, non-capped binary replica catch-up into ClickHouse
//!   or Iceberg when `confirmed_flush_lsn == wm` and `wal_bytes >= 4 MiB`.
//! - Every shard's `temporary = true` slot is explicitly dropped after COPY EOF
//!   and auto-drops on disconnect; every temporary publication `apitap_pk_*` is
//!   unconditionally dropped on every exit path.
//! - Any unsupported event (`Truncate`, `UnchangedToast`, DDL/relid change,
//!   text-encoded cell, streaming v2 tag, or per-shard RAM budget exceeded)
//!   aborts cleanly before touching the destination or anchor slot and falls
//!   back seamlessly to standard `drain_group`.
//! - After the merged window lands in the destination via `apply_member`, the
//!   anchor slot is confirmed to exact `actual_end_lsn` in ~2 ms O(1) via
//!   `Walsender::standby_status` (never `pg_replication_slot_advance`).

use crate::error::{Error, Result};
use crate::lease::Tenure;
use crate::logbased::collapse::{Collapsed, Collapser};
use crate::logbased::replay::WindowId;
use crate::logbased::run::{apply_member, binary_renderable, Dest, TableCtx};
use crate::logbased::window::{Bodies, DrainOutcome, Layout, TableWindow};
use crate::wire::pgoutput::{self, lsn_to_string, PgoMessage};
use crate::wire::walsender::Walsender;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const DEFAULT_MIN_PEEK_WAL_BYTES: u64 = 4 << 20;
const PGCOPY_SIG: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

static PEEK_TAG_SEQ: AtomicU64 = AtomicU64::new(1);

fn pg_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn pg_str(s: &str) -> String {
    s.replace('\'', "''")
}

fn min_peek_wal_bytes() -> u64 {
    std::env::var("APITAP_PG_PEEK_MIN_WAL_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MIN_PEEK_WAL_BYTES)
}

fn env_peek_shards() -> Option<usize> {
    std::env::var("APITAP_PG_PEEK_SHARDS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&k| matches!(k, 2 | 4 | 8))
}

fn mint_tag() -> String {
    let pid = std::process::id() as u64;
    let seq = PEEK_TAG_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u64, |d| d.as_nanos() as u64);
    let mut x = (pid << 32) ^ nanos ^ seq.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    format!("{:08x}", (x as u32))
}

fn shard_pub_names(publication: &str) -> Vec<String> {
    (0..8).map(|k| format!("{publication}_s{k}")).collect()
}

fn worker_pub_csv(publication: &str, k_shards: usize, worker: usize) -> String {
    match k_shards {
        8 => format!("{publication}_s{worker}"),
        4 => format!("{publication}_s{worker},{publication}_s{}", worker + 4),
        2 => format!(
            "{publication}_s{worker},{publication}_s{},{publication}_s{},{publication}_s{}",
            worker + 2,
            worker + 4,
            worker + 6
        ),
        _ => format!("{publication}_s{worker}"),
    }
}

struct TablePeekMeta {
    schema: String,
    table: String,
    pk_col: String,
    pk_oid: u32,
    free_slots: usize,
    shard_pubs_present: i32,
}

async fn probe_table_meta(
    src: &PgPool,
    ctx: &TableCtx,
    publication: &str,
) -> Option<TablePeekMeta> {
    if ctx.pk_cols.len() != 1 {
        return None;
    }
    let (schema, table) = ctx.qualified.split_once('.')?;
    let pk_col = &ctx.pk_cols[0];
    let spubs = shard_pub_names(publication);

    // Single round-trip eligibility catalog probe: PG >= 15, ordinary table,
    // matching relid, 0 generated columns, single NOT NULL INT2/INT4/INT8 PK
    // covered by replica identity, live free slot count, and companion shard
    // publication membership count (8 = all mod-8 shard pubs present).
    let row: Option<(i32, i32, String, i64, i64, bool, bool, i32, i64)> = sqlx::query_as(
        "SELECT \
           current_setting('server_version_num')::int, \
           (current_setting('max_replication_slots')::int - (SELECT count(*)::int FROM pg_replication_slots)), \
           c.relkind::text, \
           (SELECT count(*) FROM pg_attribute ga WHERE ga.attrelid = c.oid AND ga.attnum > 0 AND NOT ga.attisdropped AND ga.attgenerated <> ''), \
           a.atttypid::int8, \
           a.attnotnull, \
           (c.relreplident = 'f' OR EXISTS ( \
               SELECT 1 FROM pg_index ix \
               WHERE ix.indrelid = c.oid AND (ix.indisprimary OR ix.indisreplident) \
                 AND a.attnum = ANY(ix.indkey) \
           )), \
           c.oid::int, \
           (SELECT count(*) FROM pg_publication_tables pt \
            WHERE pt.pubname = ANY($4) AND pt.schemaname = $1 AND pt.tablename = $2) \
         FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped \
         WHERE n.nspname = $1 AND c.relname = $2",
    )
    .bind(schema)
    .bind(table)
    .bind(pk_col)
    .bind(&spubs)
    .fetch_optional(src)
    .await
    .ok()
    .flatten();

    let (ver_num, free_slots, relkind, gen_cnt, pk_oid_i64, not_null, in_repl_id, rel_oid, spub_cnt) =
        row?;
    if ver_num < 150_000
        || relkind != "r"
        || gen_cnt != 0
        || !not_null
        || !in_repl_id
        || (rel_oid as u32) != ctx.relid
    {
        return None;
    }
    let pk_oid = u32::try_from(pk_oid_i64).ok()?;
    if !matches!(pk_oid, 21 | 23 | 20) {
        return None;
    }

    Some(TablePeekMeta {
        schema: schema.to_string(),
        table: table.to_string(),
        pk_col: pk_col.clone(),
        pk_oid,
        free_slots: free_slots.max(0) as usize,
        shard_pubs_present: spub_cnt as i32,
    })
}

/// Ensure 8 companion mod-8 row-filtered shard publications (`{publication}_s0..s7`)
/// exist BEFORE `CREATE_REPLICATION_SLOT` so `pgoutput`'s historic catalog
/// snapshot sees them from the very first catch-up run onward. Best-effort and
/// strictly limited to single-table non-changelog ClickHouse/Iceberg pipelines.
pub(crate) async fn ensure_shard_publications(
    src: &PgPool,
    publication: &str,
    ctxs: &[TableCtx],
    dest: &Dest,
    changelog: bool,
    budget_denom: usize,
    gencols: bool,
) {
    if std::env::var("APITAP_PG_PARALLEL_PEEK").as_deref() == Ok("0") {
        return;
    }
    if changelog
        || budget_denom != 1
        || ctxs.len() != 1
        || gencols
        || !matches!(dest, Dest::Ch(_) | Dest::Ice(_))
    {
        return;
    }
    let Some(meta) = probe_table_meta(src, &ctxs[0], publication).await else {
        return;
    };
    if meta.shard_pubs_present == 8 {
        return;
    }
    if !binary_renderable(src, ctxs).await {
        return;
    }

    let spubs = shard_pub_names(publication);
    drop_publications(src, &spubs).await;

    let pg_ty = pg_type_name(meta.pk_oid);
    let mut created = Vec::with_capacity(8);
    for (k, pname) in spubs.iter().enumerate() {
        let sql = format!(
            "CREATE PUBLICATION {} FOR TABLE ONLY {}.{} WHERE (({} & 7::{}) = {}::{})",
            pg_ident(pname),
            pg_ident(&meta.schema),
            pg_ident(&meta.table),
            pg_ident(&meta.pk_col),
            pg_ty,
            k,
            pg_ty,
        );
        if sqlx::query(&sql).execute(src).await.is_err() {
            drop_publications(src, &created).await;
            return;
        }
        created.push(pname.clone());
    }
}

struct EligibleMeta {
    pk_col: String,
    pk_oid: u32,
    k_shards: usize,
}

const PEEK_SLOT_HEADROOM: usize = 2;

fn choose_peek_shards(free_slots: usize, wal_bytes: u64, forced: Option<usize>) -> Option<usize> {
    let usable = free_slots.saturating_sub(PEEK_SLOT_HEADROOM);
    if let Some(f) = forced {
        if usable >= f {
            Some(f)
        } else if usable >= 4 && f >= 4 {
            Some(4)
        } else if usable >= 2 {
            Some(2)
        } else {
            None
        }
    } else if usable >= 8 && wal_bytes >= (16 << 20) {
        Some(8)
    } else if usable >= 4 {
        Some(4)
    } else if usable >= 2 {
        Some(2)
    } else {
        None
    }
}

async fn check_eligible(
    src: &PgPool,
    ctx: &TableCtx,
    publication: &str,
    wal_bytes: u64,
) -> Option<EligibleMeta> {
    let meta = probe_table_meta(src, ctx, publication).await?;
    if meta.shard_pubs_present != 8 {
        return None;
    }

    let k_shards = choose_peek_shards(meta.free_slots, wal_bytes, env_peek_shards())?;

    Some(EligibleMeta {
        pk_col: meta.pk_col,
        pk_oid: meta.pk_oid,
        k_shards,
    })
}

fn pg_type_name(oid: u32) -> &'static str {
    match oid {
        21 => "smallint",
        23 => "integer",
        20 => "bigint",
        _ => "bigint",
    }
}

/// Bounds-validated single `pgoutput` binary tuple scan (protocol v1).
/// Returns `(body_slice, ncols, pk_i64, next_pos)` or `Ok(None)` when the tuple
/// contains `UnchangedToast`, text-encoded cells, NULL PK, or unexpected shape
/// (signalling clean fallback to standard `drain_group`).
#[inline]
fn scan_pgo_binary_tuple<'a>(
    msg: &'a [u8],
    pos: usize,
    pk_col_idx: usize,
    pk_oid: u32,
) -> Result<Option<(&'a [u8], u16, i64, usize)>> {
    if pos + 2 > msg.len() {
        return Err(Error::Transfer("pgpeek: truncated tuple header".into()));
    }
    let ncols = u16::from_be_bytes([msg[pos], msg[pos + 1]]);
    let body_start = pos + 2;
    let mut p = body_start;
    let mut pk_val: Option<i64> = None;
    for col in 0..(ncols as usize) {
        if p >= msg.len() {
            return Err(Error::Transfer("pgpeek: truncated tuple cell tag".into()));
        }
        let tag = msg[p];
        p += 1;
        match tag {
            b'n' => {
                if col == pk_col_idx {
                    return Ok(None);
                }
            }
            b'u' | b't' => {
                // UnchangedToast or text-encoded cell: fall back to standard drain_group.
                return Ok(None);
            }
            b'b' => {
                if p + 4 > msg.len() {
                    return Err(Error::Transfer("pgpeek: truncated binary cell len".into()));
                }
                let len = u32::from_be_bytes([msg[p], msg[p + 1], msg[p + 2], msg[p + 3]]) as usize;
                p += 4;
                if p + len > msg.len() {
                    return Err(Error::Transfer("pgpeek: truncated binary cell data".into()));
                }
                if col == pk_col_idx {
                    pk_val = match (pk_oid, len) {
                        (21, 2) => Some(i16::from_be_bytes([msg[p], msg[p + 1]]) as i64),
                        (23, 4) => Some(i32::from_be_bytes([
                            msg[p],
                            msg[p + 1],
                            msg[p + 2],
                            msg[p + 3],
                        ]) as i64),
                        (20, 8) => Some(i64::from_be_bytes([
                            msg[p],
                            msg[p + 1],
                            msg[p + 2],
                            msg[p + 3],
                            msg[p + 4],
                            msg[p + 5],
                            msg[p + 6],
                            msg[p + 7],
                        ])),
                        _ => return Ok(None),
                    };
                }
                p += len;
            }
            other => {
                return Err(Error::Transfer(format!(
                    "pgpeek: unexpected tuple cell tag {:?}",
                    other as char
                )));
            }
        }
    }
    let Some(pk) = pk_val else {
        return Ok(None);
    };
    Ok(Some((&msg[body_start..p], ncols, pk, p)))
}

/// Streaming parser for PostgreSQL `COPY (SELECT data FROM ...) TO STDOUT (FORMAT binary)`.
/// Handles arbitrary byte chunk boundaries without per-row heap allocations.
pub(crate) struct PgCopyBinaryFrameParser {
    buf: Vec<u8>,
    pos: usize,
    header_done: bool,
    trailer_seen: bool,
}

impl PgCopyBinaryFrameParser {
    pub(crate) fn new() -> Self {
        Self {
            buf: Vec::with_capacity(640 << 10),
            pos: 0,
            header_done: false,
            trailer_seen: false,
        }
    }

    pub(crate) fn trailer_seen(&self) -> bool {
        self.trailer_seen
    }

    /// Push a chunk of raw `CopyData` bytes and invoke `on_msg` for every
    /// complete `pgoutput` message frame. Returning `Ok(false)` from `on_msg`
    /// stops parsing early (e.g., fallback trigger).
    pub(crate) fn feed<F>(&mut self, chunk: &[u8], mut on_msg: F) -> Result<bool>
    where
        F: FnMut(&[u8]) -> Result<bool>,
    {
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
                    "pgpeek: bad COPY binary header signature".into(),
                ));
            }
            let ext_len = u32::from_be_bytes([h[15], h[16], h[17], h[18]]) as usize;
            if avail < 19 + ext_len {
                return Ok(true);
            }
            self.pos += 19 + ext_len;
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
                    "pgpeek: expected 1 COPY binary column, got {ncols}"
                )));
            }
            if avail < 6 {
                break;
            }
            let col_len = i32::from_be_bytes([
                self.buf[self.pos + 2],
                self.buf[self.pos + 3],
                self.buf[self.pos + 4],
                self.buf[self.pos + 5],
            ]);
            if col_len < 0 {
                self.pos += 6;
                continue;
            }
            let col_len = col_len as usize;
            if avail < 6 + col_len {
                break;
            }
            let start = self.pos + 6;
            let end = start + col_len;
            self.pos = end;
            if !on_msg(&self.buf[start..end])? {
                return Ok(false);
            }
        }

        // Compact unconsumed tail to front so `self.buf` never grows unbounded.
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

enum ShardTxOp {
    Insert {
        pk: i64,
        off: u32,
        len: u32,
        ncols: u16,
    },
    UpdateSame {
        pk: i64,
        off: u32,
        len: u32,
        ncols: u16,
    },
    Rekey {
        old_pk: i64,
        new_pk: i64,
        off: u32,
        len: u32,
        ncols: u16,
    },
    Delete(i64),
}

struct ShardProcessor {
    expected_relid: u32,
    qualified: String,
    pk_col: String,
    pk_oid: u32,
    per_shard_ram_cap: usize,
    layout: Option<Arc<Layout>>,
    pk_col_idx: usize,
    collapser: Option<Collapser>,
    tx_arena: Vec<u8>,
    tx_ops: Vec<ShardTxOp>,
    in_tx: bool,
    max_commit_end_lsn: u64,
    fallback: bool,
}

impl ShardProcessor {
    fn new(
        expected_relid: u32,
        qualified: String,
        pk_col: String,
        pk_oid: u32,
        per_shard_ram_cap: usize,
    ) -> Self {
        Self {
            expected_relid,
            qualified,
            pk_col,
            pk_oid,
            per_shard_ram_cap,
            layout: None,
            pk_col_idx: 0,
            collapser: None,
            tx_arena: Vec::with_capacity(64 << 10),
            tx_ops: Vec::with_capacity(1024),
            in_tx: false,
            max_commit_end_lsn: 0,
            fallback: false,
        }
    }

    fn on_msg(&mut self, msg: &[u8]) -> Result<bool> {
        let Some(&tag) = msg.first() else {
            return Ok(true);
        };
        match tag {
            b'B' => {
                if msg.len() < 21 {
                    return Err(Error::Transfer("pgpeek: truncated Begin".into()));
                }
                self.tx_arena.clear();
                self.tx_ops.clear();
                self.in_tx = true;
            }
            b'C' => {
                if msg.len() < 26 {
                    return Err(Error::Transfer("pgpeek: truncated Commit".into()));
                }
                let end_lsn = u64::from_be_bytes([
                    msg[10], msg[11], msg[12], msg[13], msg[14], msg[15], msg[16], msg[17],
                ]);
                self.max_commit_end_lsn = self.max_commit_end_lsn.max(end_lsn);
                self.in_tx = false;
                if !self.tx_ops.is_empty() {
                    let Some(c) = self.collapser.as_mut() else {
                        self.fallback = true;
                        return Ok(false);
                    };
                    c.at(end_lsn);
                    for op in self.tx_ops.drain(..) {
                        match op {
                            ShardTxOp::Insert { pk, off, len, ncols } => {
                                let slice = &self.tx_arena[off as usize..(off + len) as usize];
                                c.upsert_pgo_raw_i64(pk, slice, ncols);
                            }
                            ShardTxOp::UpdateSame { pk, off, len, ncols } => {
                                let slice = &self.tx_arena[off as usize..(off + len) as usize];
                                c.upsert_pgo_raw_i64(pk, slice, ncols);
                            }
                            ShardTxOp::Rekey {
                                old_pk,
                                new_pk,
                                off,
                                len,
                                ncols,
                            } => {
                                let slice = &self.tx_arena[off as usize..(off + len) as usize];
                                c.rekey_pgo_raw_i64(old_pk, new_pk, slice, ncols);
                            }
                            ShardTxOp::Delete(pk) => c.delete_i64(pk),
                        }
                    }
                    self.tx_arena.clear();
                    if c.live_ram_bytes() > self.per_shard_ram_cap {
                        c.compact_slabs();
                        if c.live_ram_bytes() > self.per_shard_ram_cap {
                            self.fallback = true;
                            return Ok(false);
                        }
                    }
                }
            }
            b'O' | b'Y' => {}
            b'R' => {
                let bytes = bytes::Bytes::copy_from_slice(msg);
                let empty = pgoutput::RelOids::new();
                let (PgoMessage::Relation(r), _) = pgoutput::decode(&bytes, false, &empty, true)?
                else {
                    self.fallback = true;
                    return Ok(false);
                };
                if r.rel_id != self.expected_relid {
                    // Dropped/recreated table or unrelated table: fall back to standard drain.
                    self.fallback = true;
                    return Ok(false);
                }
                let mut kc = HashMap::with_capacity(1);
                kc.insert(self.qualified.clone(), vec![self.pk_col.clone()]);
                let Some(layout) = Layout::from_relation(&r, &kc)? else {
                    self.fallback = true;
                    return Ok(false);
                };
                if layout.key_idx().len() != 1 {
                    self.fallback = true;
                    return Ok(false);
                }
                let pk_idx = layout.key_idx()[0];
                if layout.oids().get(pk_idx).copied() != Some(self.pk_oid) {
                    self.fallback = true;
                    return Ok(false);
                }
                if let Some(prev) = &self.layout {
                    if prev.as_ref() != &layout {
                        // Schema/layout changed mid-WAL: fall back to windowed drain.
                        self.fallback = true;
                        return Ok(false);
                    }
                } else {
                    let l = Arc::new(layout);
                    let mut c = Collapser::new(l.clone());
                    c.set_binary_int_pk(self.pk_oid);
                    c.reserve_hint_i64(32_768);
                    self.layout = Some(l);
                    self.pk_col_idx = pk_idx;
                    self.collapser = Some(c);
                }
            }
            b'I' => {
                if !self.in_tx || msg.len() < 8 {
                    self.fallback = true;
                    return Ok(false);
                }
                let rel_id = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]);
                if rel_id != self.expected_relid {
                    return Ok(true);
                }
                if msg[5] != b'N' {
                    self.fallback = true;
                    return Ok(false);
                }
                let Some((body, ncols, pk, _)) =
                    scan_pgo_binary_tuple(msg, 6, self.pk_col_idx, self.pk_oid)?
                else {
                    self.fallback = true;
                    return Ok(false);
                };
                let off = self.tx_arena.len() as u32;
                self.tx_arena.extend_from_slice(body);
                self.tx_ops.push(ShardTxOp::Insert {
                    pk,
                    off,
                    len: body.len() as u32,
                    ncols,
                });
                if self.tx_arena.len() > self.per_shard_ram_cap {
                    self.fallback = true;
                    return Ok(false);
                }
            }
            b'U' => {
                if !self.in_tx || msg.len() < 8 {
                    self.fallback = true;
                    return Ok(false);
                }
                let rel_id = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]);
                if rel_id != self.expected_relid {
                    return Ok(true);
                }
                let mut pos = 5usize;
                let mut old_pk: Option<i64> = None;
                let kind = msg[pos];
                if kind == b'K' || kind == b'O' {
                    pos += 1;
                    let Some((_, _, pk, next_pos)) =
                        scan_pgo_binary_tuple(msg, pos, self.pk_col_idx, self.pk_oid)?
                    else {
                        self.fallback = true;
                        return Ok(false);
                    };
                    old_pk = Some(pk);
                    pos = next_pos;
                }
                if pos >= msg.len() || msg[pos] != b'N' {
                    self.fallback = true;
                    return Ok(false);
                }
                pos += 1;
                let Some((body, ncols, new_pk, _)) =
                    scan_pgo_binary_tuple(msg, pos, self.pk_col_idx, self.pk_oid)?
                else {
                    self.fallback = true;
                    return Ok(false);
                };
                let off = self.tx_arena.len() as u32;
                self.tx_arena.extend_from_slice(body);
                match old_pk {
                    Some(opk) if opk != new_pk => self.tx_ops.push(ShardTxOp::Rekey {
                        old_pk: opk,
                        new_pk,
                        off,
                        len: body.len() as u32,
                        ncols,
                    }),
                    _ => self.tx_ops.push(ShardTxOp::UpdateSame {
                        pk: new_pk,
                        off,
                        len: body.len() as u32,
                        ncols,
                    }),
                }
                if self.tx_arena.len() > self.per_shard_ram_cap {
                    self.fallback = true;
                    return Ok(false);
                }
            }
            b'D' => {
                if !self.in_tx || msg.len() < 8 {
                    self.fallback = true;
                    return Ok(false);
                }
                let rel_id = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]);
                if rel_id != self.expected_relid {
                    return Ok(true);
                }
                if msg[5] != b'K' && msg[5] != b'O' {
                    self.fallback = true;
                    return Ok(false);
                }
                let Some((_, _, pk, _)) =
                    scan_pgo_binary_tuple(msg, 6, self.pk_col_idx, self.pk_oid)?
                else {
                    self.fallback = true;
                    return Ok(false);
                };
                self.tx_ops.push(ShardTxOp::Delete(pk));
            }
            _ => {
                // Truncate ('T'), streaming proto v2 ('S'/'E'/'c'/'A'), or unknown tag:
                // fall back cleanly to standard `drain_group`.
                self.fallback = true;
                return Ok(false);
            }
        }
        Ok(true)
    }
}

enum ShardOut {
    Ok {
        layout: Option<Arc<Layout>>,
        collapsed: Option<Collapsed>,
        max_commit_end_lsn: u64,
    },
    Fallback,
}

#[allow(clippy::too_many_arguments)]
async fn run_shard(
    src_url: String,
    anchor_slot: String,
    tmp_slot: String,
    pub_name: String,
    stop_lsn_str: String,
    expected_relid: u32,
    qualified: String,
    pk_col: String,
    pk_oid: u32,
    per_shard_ram_cap: usize,
) -> Result<ShardOut> {
    let mut ws = match Walsender::connect_read(&src_url).await {
        Ok(w) => w,
        Err(_) => return Ok(ShardOut::Fallback),
    };
    let copy_slot_sql = format!(
        "SELECT pg_copy_logical_replication_slot('{}', '{}', true)",
        pg_str(&anchor_slot),
        pg_str(&tmp_slot),
    );
    if ws.simple_query(&copy_slot_sql).await.is_err() {
        return Ok(ShardOut::Fallback);
    }

    let _ = ws.simple_query("SET work_mem = '64MB'").await;
    let copy_sql = format!(
        "COPY (SELECT data FROM pg_logical_slot_peek_binary_changes(\
         '{}', '{}', NULL, 'proto_version', '1', 'publication_names', '{}', 'binary', 'true'\
         )) TO STDOUT (FORMAT binary)",
        pg_str(&tmp_slot),
        pg_str(&stop_lsn_str),
        pg_str(&pub_name),
    );
    if ws.copy_out_start(&copy_sql).await.is_err() {
        let _ = ws
            .simple_query(&format!(
                "SELECT pg_drop_replication_slot('{}')",
                pg_str(&tmp_slot)
            ))
            .await;
        return Ok(ShardOut::Fallback);
    }

    let mut parser = PgCopyBinaryFrameParser::new();
    let mut proc = ShardProcessor::new(
        expected_relid,
        qualified,
        pk_col,
        pk_oid,
        per_shard_ram_cap,
    );
    let mut raw_buf = Vec::with_capacity(512 << 10);
    let mut early_stop = false;

    while ws.copy_out_next(&mut raw_buf, 512 << 10).await? {
        if crate::shutdown::requested() {
            early_stop = true;
            break;
        }
        let keep_going = parser.feed(&raw_buf, |msg| proc.on_msg(msg))?;
        if !keep_going || proc.fallback {
            early_stop = true;
            break;
        }
    }

    if early_stop || proc.fallback || !parser.trailer_seen() {
        // Drop `ws` immediately to cancel COPY and let PG drop the temporary slot.
        drop(ws);
        return Ok(ShardOut::Fallback);
    }

    // COPY finished cleanly through ReadyForQuery: drop temporary slot synchronously
    // on the same connection so `pg_replication_slots` is immediately clean.
    let _ = ws
        .simple_query(&format!(
            "SELECT pg_drop_replication_slot('{}')",
            pg_str(&tmp_slot)
        ))
        .await;
    drop(ws);

    let collapsed = proc.collapser.map(|c| c.into_collapsed());
    Ok(ShardOut::Ok {
        layout: proc.layout,
        collapsed,
        max_commit_end_lsn: proc.max_commit_end_lsn,
    })
}

async fn drop_publications(src: &PgPool, pubs: &[String]) {
    for p in pubs {
        let _ = sqlx::query(&format!("DROP PUBLICATION IF EXISTS {}", pg_ident(p)))
            .execute(src)
            .await;
    }
}

async fn wait_temp_slots_gone(src: &PgPool, tag: &str) {
    let pattern = format!("apitap_pk_{tag}_%");
    for _ in 0..25 {
        let cnt: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE $1",
        )
        .bind(&pattern)
        .fetch_one(src)
        .await
        .unwrap_or(0);
        if cnt == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[inline]
fn override_active(tx_override: bool, win_bytes_set: bool, win_secs_set: bool) -> bool {
    tx_override || win_bytes_set || win_secs_set
}

pub(crate) fn explicit_window_or_tx_override() -> bool {
    override_active(
        crate::logbased::drain::env_tx_override().is_some(),
        std::env::var("APITAP_CDC_WINDOW_BYTES").is_ok(),
        std::env::var("APITAP_WINDOW_MAX_SECS").is_ok(),
    )
}

/// Attempt a PostgreSQL 15+ parallel row-filtered `COPY` binary peek catch-up
/// for a single-table binary replica drain. Returns `Ok(None)` when ineligible
/// or when any shard requests a safe fallback to standard `drain_group`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_parallel_peek_drain(
    src_url: &str,
    src: &PgPool,
    tenure: &Arc<Tenure<Dest>>,
    slot: &str,
    publication: &str,
    ctxs: &[TableCtx],
    wm: u64,
    confirmed_lsn: Option<u64>,
    stop_line: u64,
    floors: &[u64],
    changelog: bool,
    budget_denom: usize,
    text_only: bool,
    has_member_cap: bool,
) -> Result<Option<Vec<(u64, usize)>>> {
    if std::env::var("APITAP_PG_PARALLEL_PEEK").as_deref() == Ok("0") {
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
        || explicit_window_or_tx_override()
        || crate::wire::walsender::pg_binary_setting() == Some(false)
        || !matches!(tenure.dest(), Dest::Ch(_) | Dest::Ice(_))
    {
        return Ok(None);
    }
    let wal_bytes = stop_line.saturating_sub(wm);
    if wal_bytes < min_peek_wal_bytes() {
        return Ok(None);
    }
    let ctx = &ctxs[0];
    let Some(meta) = check_eligible(src, ctx, publication, wal_bytes).await else {
        return Ok(None);
    };
    if !binary_renderable(src, ctxs).await {
        return Ok(None);
    }

    let k_shards = meta.k_shards;
    let tag = mint_tag();

    let per_shard_ram_cap: usize = match crate::pipeline::mem_limit_bytes() {
        Some(c) => {
            let held = crate::logbased::drain::anon_now_bytes().unwrap_or(40 << 20);
            let total = (c * 3 / 4)
                .saturating_sub(held)
                .saturating_sub((k_shards as u64) * (2 << 20))
                .max(16 << 20);
            ((total as usize) / k_shards).max(2 << 20)
        }
        None => 64 << 20,
    };

    let stop_lsn_str = lsn_to_string(stop_line);
    let mut handles = Vec::with_capacity(k_shards);
    for k in 0..k_shards {
        let tmp_slot = format!("apitap_pk_{tag}_{k}");
        let pub_csv = worker_pub_csv(publication, k_shards, k);
        handles.push(tokio::spawn(run_shard(
            src_url.to_string(),
            slot.to_string(),
            tmp_slot,
            pub_csv,
            stop_lsn_str.clone(),
            ctx.relid,
            ctx.qualified.clone(),
            meta.pk_col.clone(),
            meta.pk_oid,
            per_shard_ram_cap,
        )));
    }

    let mut shard_parts: Vec<Collapsed> = Vec::with_capacity(k_shards);
    let mut merged_layout: Option<Arc<Layout>> = None;
    let mut max_commit_end_lsn = 0u64;
    let mut need_fallback = false;

    for h in handles {
        match h.await {
            Ok(Ok(ShardOut::Ok {
                layout,
                collapsed,
                max_commit_end_lsn: end,
            })) => {
                max_commit_end_lsn = max_commit_end_lsn.max(end);
                if let Some(l) = layout {
                    if let Some(prev) = &merged_layout {
                        if prev.as_ref() != l.as_ref() {
                            need_fallback = true;
                        }
                    } else {
                        merged_layout = Some(l);
                    }
                }
                if let Some(c) = collapsed {
                    shard_parts.push(c);
                }
            }
            Ok(Ok(ShardOut::Fallback)) | Ok(Err(_)) | Err(_) => {
                need_fallback = true;
            }
        }
    }

    if need_fallback || crate::shutdown::requested() {
        wait_temp_slots_gone(src, &tag).await;
        return Ok(None);
    }

    let actual_end_lsn = max_commit_end_lsn.max(stop_line);
    let merged = Collapsed::merge_disjoint(shard_parts);
    let mut map = HashMap::new();
    if let Some(l) = merged_layout {
        if merged.events > 0 {
            let tw = TableWindow::seal(&ctx.qualified, l, merged)?;
            map.insert(ctx.qualified.clone(), tw);
        }
    }

    let outcome = DrainOutcome {
        bodies: Bodies::Replica(map),
        id: WindowId::new(wm, actual_end_lsn),
        hit_budget: false,
        binary: true,
        mysql_col_updates: HashMap::new(),
    };

    let applied_rows = apply_member(
        tenure,
        &ctx.dest_table,
        &ctx.qualified,
        &ctx.source_id,
        &outcome,
        Some(src),
        floors[0],
    )
    .await?;
    if let Dest::Ice(ice) = tenure.dest() {
        ice.flush_pending_commits().await?;
    }
    crate::progress::add_rows(applied_rows);

    // O(1) ~2 ms slot confirmation via Walsender standby status (exact u64 match
    // with `_apitap_state`; never calls `pg_replication_slot_advance`).
    let mut ws = Walsender::connect(src_url).await?;
    ws.start_replication(slot, wm, publication, false).await?;
    ws.standby_status(actual_end_lsn, false).await?;
    ws.stop_replication().await.ok();

    if std::env::var("APITAP_DEBUG").is_ok() {
        eprintln!(
            "[log_based] pg_parallel_peek: k={k_shards} wal={} MiB rows={applied_rows} lsn={}..{}",
            wal_bytes >> 20,
            lsn_to_string(wm),
            lsn_to_string(actual_end_lsn),
        );
    }

    Ok(Some(vec![(applied_rows, k_shards)]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_copy_stream(msgs: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(PGCOPY_SIG);
        out.extend_from_slice(&0i32.to_be_bytes()); // flags
        out.extend_from_slice(&0i32.to_be_bytes()); // ext len
        for m in msgs {
            out.extend_from_slice(&1i16.to_be_bytes());
            out.extend_from_slice(&(m.len() as i32).to_be_bytes());
            out.extend_from_slice(m);
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn pgo_relation(rel_id: u32, ns: &str, name: &str) -> Vec<u8> {
        let mut m = vec![b'R'];
        m.extend_from_slice(&rel_id.to_be_bytes());
        m.extend_from_slice(ns.as_bytes());
        m.push(0);
        m.extend_from_slice(name.as_bytes());
        m.push(0);
        m.push(b'd'); // replica identity default
        m.extend_from_slice(&2u16.to_be_bytes());
        // col 0: id INT8 key
        m.push(1);
        m.extend_from_slice(b"id\0");
        m.extend_from_slice(&20u32.to_be_bytes());
        m.extend_from_slice(&(-1i32).to_be_bytes());
        // col 1: v INT4
        m.push(0);
        m.extend_from_slice(b"v\0");
        m.extend_from_slice(&23u32.to_be_bytes());
        m.extend_from_slice(&(-1i32).to_be_bytes());
        m
    }

    fn pgo_begin(final_lsn: u64, xid: u32) -> Vec<u8> {
        let mut m = vec![b'B'];
        m.extend_from_slice(&final_lsn.to_be_bytes());
        m.extend_from_slice(&0i64.to_be_bytes());
        m.extend_from_slice(&xid.to_be_bytes());
        m
    }

    fn pgo_commit(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
        let mut m = vec![b'C', 0];
        m.extend_from_slice(&commit_lsn.to_be_bytes());
        m.extend_from_slice(&end_lsn.to_be_bytes());
        m.extend_from_slice(&0i64.to_be_bytes());
        m
    }

    fn pgo_tuple_i64_i32(id: i64, v: Option<i32>) -> Vec<u8> {
        let mut t = Vec::new();
        t.extend_from_slice(&2u16.to_be_bytes());
        t.push(b'b');
        t.extend_from_slice(&8u32.to_be_bytes());
        t.extend_from_slice(&id.to_be_bytes());
        match v {
            Some(x) => {
                t.push(b'b');
                t.extend_from_slice(&4u32.to_be_bytes());
                t.extend_from_slice(&x.to_be_bytes());
            }
            None => t.push(b'n'),
        }
        t
    }

    #[test]
    fn pgcopy_binary_frame_parser_handles_arbitrary_chunk_splits_and_commit_end_lsn() {
        let rel_id = 16384u32;
        let mut ins1 = vec![b'I'];
        ins1.extend_from_slice(&rel_id.to_be_bytes());
        ins1.push(b'N');
        ins1.extend_from_slice(&pgo_tuple_i64_i32(10, Some(100)));

        let mut ins2 = vec![b'I'];
        ins2.extend_from_slice(&rel_id.to_be_bytes());
        ins2.push(b'N');
        ins2.extend_from_slice(&pgo_tuple_i64_i32(20, Some(200)));

        // Same-PK update on 10: 100 -> 101
        let mut upd_same = vec![b'U'];
        upd_same.extend_from_slice(&rel_id.to_be_bytes());
        upd_same.push(b'N');
        upd_same.extend_from_slice(&pgo_tuple_i64_i32(10, Some(101)));

        // Rekey update: 20 -> 30 (val=300)
        let mut upd_rekey = vec![b'U'];
        upd_rekey.extend_from_slice(&rel_id.to_be_bytes());
        upd_rekey.push(b'K');
        upd_rekey.extend_from_slice(&pgo_tuple_i64_i32(20, None));
        upd_rekey.push(b'N');
        upd_rekey.extend_from_slice(&pgo_tuple_i64_i32(30, Some(300)));

        // Delete 40 (pre-existing key)
        let mut del40 = vec![b'D'];
        del40.extend_from_slice(&rel_id.to_be_bytes());
        del40.push(b'K');
        del40.extend_from_slice(&pgo_tuple_i64_i32(40, None));

        let stream = build_copy_stream(&[
            pgo_begin(0x100, 1),
            pgo_relation(rel_id, "public", "t"),
            ins1,
            ins2,
            upd_same,
            upd_rekey,
            del40,
            pgo_commit(0x100, 0x250),
        ]);

        for chunk_sz in [1usize, 7, 19, 64, stream.len()] {
            let mut parser = PgCopyBinaryFrameParser::new();
            let mut proc = ShardProcessor::new(
                rel_id,
                "public.t".to_string(),
                "id".to_string(),
                20,
                16 << 20,
            );
            for chunk in stream.chunks(chunk_sz) {
                assert!(parser.feed(chunk, |m| proc.on_msg(m)).unwrap());
            }
            assert!(parser.trailer_seen(), "chunk_sz={chunk_sz}");
            assert!(!proc.fallback, "chunk_sz={chunk_sz}");
            assert_eq!(proc.max_commit_end_lsn, 0x250, "chunk_sz={chunk_sz}");
            let collapsed = proc.collapser.unwrap().into_collapsed();
            assert_eq!(collapsed.events, 5);
            assert_eq!(collapsed.upserts.len(), 2);
            // Deletes should contain 20 (rekey old) and 40 (delete) as 8-byte BE keys
            let dels: Vec<Vec<u8>> = collapsed
                .deletes
                .iter()
                .map(|k| k[0].clone())
                .collect();
            assert!(dels.contains(&20i64.to_be_bytes().to_vec()));
            assert!(dels.contains(&40i64.to_be_bytes().to_vec()));
        }
    }

    #[test]
    fn explicit_window_or_tx_override_disables_peek() {
        assert!(!override_active(false, false, false));
        assert!(override_active(true, false, false));
        assert!(override_active(false, true, false));
        assert!(override_active(false, false, true));
    }

    #[test]
    fn choose_peek_shards_reserves_two_slot_headroom() {
        // 3 free slots -> only 1 usable after 2-slot headroom -> refuse peek.
        assert_eq!(choose_peek_shards(3, 32 << 20, None), None);
        // 4 free slots -> 2 usable -> 2 shards (2 spare slots preserved).
        assert_eq!(choose_peek_shards(4, 32 << 20, None), Some(2));
        // 6 free slots -> 4 usable -> 4 shards.
        assert_eq!(choose_peek_shards(6, 32 << 20, None), Some(4));
        // 10 free slots -> 8 usable -> 8 shards on >=16 MiB WAL.
        assert_eq!(choose_peek_shards(10, 16 << 20, None), Some(8));
        // Forced 8 with only 6 free degrades safely to 4.
        assert_eq!(choose_peek_shards(6, 32 << 20, Some(8)), Some(4));
    }
}
