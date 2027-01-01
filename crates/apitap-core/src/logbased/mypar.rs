//! Parallel `M = 4` MySQL `COM_BINLOG_DUMP` catch-up accelerator for
//! single-table ClickHouse `ReplacingMergeTree(_apitap_ver, _apitap_deleted)`
//! replica drains.
//!
//! A single `mysqld` `Binlog_sender` thread streams `700 MiB` of 15-col wide
//! binlog events at ~272 MiB/s (`~2.57 s`, hard ceiling `~388K changes/s`).
//! On large single-file catch-up backlogs (`>= 32 MiB`), this module:
//! 1. Calibrates average event size via `SHOW BINLOG EVENTS ... LIMIT 256, 1`
//!    (`~3 ms`), then staggers 4 `MyWire` connections: Worker 0 starts
//!    `COM_BINLOG_DUMP` immediately at `start_pos` while Workers 1..3 resolve
//!    server-validated interior event offsets `cut_1..cut_3` via
//!    `SHOW BINLOG EVENTS ... LIMIT skip_j, 1` and immediately switch their own
//!    sockets into `COM_BINLOG_DUMP(cut_j, NON_BLOCK)`.
//! 2. Partitions transaction ownership uniquely by each transaction's
//!    `EV_QUERY("BEGIN")` start offset (`cut_j <= ev_start < cut_{j+1}`), so
//!    every transaction is owned by exactly one worker even across straddling
//!    or multi-shard transactions.
//! 3. Folds all 4 streams concurrently into ONE 8-stripe Fibonacci-hashed
//!    `VersionedRawCollapser` (`RawRowArena` in-place overwrites + exact
//!    `(ev_start, row_ord)` last-write-wins monoid that skips copying
//!    superseded `after_img` bytes when a higher-offset worker already landed
//!    a newer version of the same PK).
//! 4. Streams surviving upserts straight from the 8 stripes into 4 concurrent
//!    ClickHouse `ChOwnedRbStream` loaders + concurrent tombstone `RowBinary`
//!    upload with zero intermediate `Tuple` / `BytesMut` materialization.
//!
//! Any DDL, `TRUNCATE`, `ROLLBACK`, cross-file `ROTATE`, compressed payload,
//! partial present bitmap, NULL/overflow PK, schema mismatch, or RAM ceiling
//! abort triggers a clean `Ok(None)` fallback to sequential `drain_windows`
//! before touching ClickHouse.

use crate::error::Result;
use crate::lease::{Tenure, Watermark};
use crate::logbased::collapse::{RawArenaSlot, RawRowArena};
use crate::logbased::dest_ch::{
    compile_binlog_rb_ops, encode_i64_pk_rb, insert_only_cols, insert_only_suffix_rb,
    render_binlog_raw_ops_row, text_rb_types_for, BinlogRbOp, TextDateCache,
};
use crate::logbased::myrun::{replica_id, MyCtx};
use crate::logbased::mysource::{
    self, check_and_report_binlog, file_name, master_position, pack_pos, precheck, query_verb,
    unpack, QueryVerb,
};
use crate::logbased::run::{Dest, Unit};
use crate::logbased::window::Layout;
use crate::wire::mybinlog as bl;
use crate::wire::mywire::{FlatBinlogEvent, FlatBinlogReader, MyWire};
use sqlx::MySqlPool;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

const PAR_WORKERS: usize = 4;
const N_STRIPES: usize = 8;
const DEFAULT_MIN_PAR_BYTES: u64 = 32 << 20;
const CALIBRATE_SKIP: u64 = 256;
const MIN_EST_EVENTS: u64 = 1024;
const BINLOG_DUMP_NON_BLOCK: u16 = 0x01;
const STREAM_CHUNK_BYTES: usize = 512 << 10;

fn min_par_bytes() -> u64 {
    std::env::var("APITAP_MY_PAR_MIN_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MIN_PAR_BYTES)
}

#[inline]
fn explicit_override_active() -> bool {
    crate::logbased::drain::env_tx_override().is_some()
        || std::env::var("APITAP_CDC_WINDOW_BYTES").is_ok()
        || std::env::var("APITAP_WINDOW_MAX_SECS").is_ok()
}

#[inline]
pub(crate) fn make_stamp(ev_start: u64, row_ord: u32) -> Option<u64> {
    if row_ord >= (1u32 << 18) {
        return None;
    }
    Some((ev_start << 18) | (row_ord as u64))
}

#[inline]
fn stripe_of(pk: i64) -> usize {
    ((pk as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 61) as usize
}

#[derive(Clone, Copy, Debug)]
struct VerSlot {
    max_stamp: u64,
    slot: Option<RawArenaSlot>,
    is_del: bool,
}

#[derive(Default)]
struct RawStripe {
    map: HashMap<i64, VerSlot, foldhash::fast::RandomState>,
    arena: RawRowArena,
    live_bytes: usize,
}

impl RawStripe {
    #[inline]
    fn ensure_reserved(&mut self) {
        if self.map.is_empty() {
            self.map.reserve(32_768);
        }
    }

    #[inline]
    fn apply_upsert(
        &mut self,
        pk: i64,
        stamp: u64,
        row_bytes: &[u8],
        pk_rel: u16,
        plan: &Arc<bl::BinlogRawPlan>,
    ) -> usize {
        use std::collections::hash_map::Entry;
        self.ensure_reserved();
        let before_alloc = self.arena.allocated_bytes();
        match self.map.entry(pk) {
            Entry::Occupied(mut e) => {
                let v = e.get_mut();
                if stamp <= v.max_stamp {
                    return 0;
                }
                let plan_id = self.arena.intern_plan(plan);
                v.max_stamp = stamp;
                v.is_del = false;
                if let Some(ref mut s) = v.slot {
                    let (old_l, new_l) =
                        self.arena.overwrite_or_realloc(s, row_bytes, pk_rel, plan_id);
                    self.live_bytes = self.live_bytes.saturating_sub(old_l) + new_l;
                } else {
                    let s = self.arena.alloc_slot(row_bytes, pk_rel, plan_id);
                    self.live_bytes += row_bytes.len();
                    v.slot = Some(s);
                }
            }
            Entry::Vacant(e) => {
                let plan_id = self.arena.intern_plan(plan);
                let s = self.arena.alloc_slot(row_bytes, pk_rel, plan_id);
                self.live_bytes += row_bytes.len();
                e.insert(VerSlot {
                    max_stamp: stamp,
                    slot: Some(s),
                    is_del: false,
                });
            }
        }
        self.arena.allocated_bytes().saturating_sub(before_alloc)
    }

    #[inline]
    fn apply_delete(&mut self, pk: i64, stamp: u64) {
        use std::collections::hash_map::Entry;
        self.ensure_reserved();
        match self.map.entry(pk) {
            Entry::Occupied(mut e) => {
                let v = e.get_mut();
                if stamp <= v.max_stamp {
                    return;
                }
                if !v.is_del {
                    if let Some(s) = v.slot {
                        self.live_bytes = self.live_bytes.saturating_sub(s.len as usize);
                    }
                }
                v.max_stamp = stamp;
                v.is_del = true;
            }
            Entry::Vacant(e) => {
                e.insert(VerSlot {
                    max_stamp: stamp,
                    slot: None,
                    is_del: true,
                });
            }
        }
    }
}

struct VersionedRawCollapser {
    stripes: [Mutex<RawStripe>; N_STRIPES],
    total_alloc_bytes: AtomicUsize,
    ram_cap_bytes: usize,
    abort: AtomicBool,
}

impl VersionedRawCollapser {
    fn new(ram_cap_bytes: usize) -> Self {
        Self {
            stripes: std::array::from_fn(|_| Mutex::new(RawStripe::default())),
            total_alloc_bytes: AtomicUsize::new(0),
            ram_cap_bytes,
            abort: AtomicBool::new(false),
        }
    }

    #[inline]
    fn apply_upsert(
        &self,
        pk: i64,
        stamp: u64,
        row_bytes: &[u8],
        pk_rel: u16,
        plan: &Arc<bl::BinlogRawPlan>,
    ) {
        let idx = stripe_of(pk);
        let delta = {
            let mut st = self.stripes[idx].lock().unwrap();
            st.apply_upsert(pk, stamp, row_bytes, pk_rel, plan)
        };
        if delta > 0 {
            let tot = self.total_alloc_bytes.fetch_add(delta, Ordering::Relaxed) + delta;
            if tot > self.ram_cap_bytes {
                self.abort.store(true, Ordering::Release);
            }
        }
    }

    #[inline]
    fn apply_delete(&self, pk: i64, stamp: u64) {
        let idx = stripe_of(pk);
        let mut st = self.stripes[idx].lock().unwrap();
        st.apply_delete(pk, stamp);
    }

    #[inline]
    fn aborted(&self) -> bool {
        self.abort.load(Ordering::Acquire)
    }

    #[inline]
    fn set_abort(&self) {
        self.abort.store(true, Ordering::Release);
    }
}

struct StripeRowSink<'a> {
    coll: &'a VersionedRawCollapser,
    ev_start: u64,
    plan: &'a Arc<bl::BinlogRawPlan>,
    overflowed: bool,
}

impl bl::RawRowSink for StripeRowSink<'_> {
    #[inline]
    fn on_insert(&mut self, row_ord: u32, pk: i64, row_bytes: &[u8], pk_rel: u16) {
        let Some(stamp) = make_stamp(self.ev_start, row_ord) else {
            self.overflowed = true;
            return;
        };
        self.coll.apply_upsert(pk, stamp, row_bytes, pk_rel, self.plan);
    }

    #[inline]
    fn on_update_same(&mut self, row_ord: u32, pk: i64, row_bytes: &[u8], pk_rel: u16) {
        let Some(stamp) = make_stamp(self.ev_start, row_ord) else {
            self.overflowed = true;
            return;
        };
        self.coll.apply_upsert(pk, stamp, row_bytes, pk_rel, self.plan);
    }

    #[inline]
    fn on_rekey(
        &mut self,
        row_ord: u32,
        old_pk: i64,
        new_pk: i64,
        row_bytes: &[u8],
        pk_rel: u16,
    ) {
        let Some(stamp) = make_stamp(self.ev_start, row_ord) else {
            self.overflowed = true;
            return;
        };
        self.coll.apply_delete(old_pk, stamp);
        self.coll
            .apply_upsert(new_pk, stamp, row_bytes, pk_rel, self.plan);
    }

    #[inline]
    fn on_delete(&mut self, row_ord: u32, pk: i64) {
        let Some(stamp) = make_stamp(self.ev_start, row_ord) else {
            self.overflowed = true;
            return;
        };
        self.coll.apply_delete(pk, stamp);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TxState {
    SkippingPreCut,
    Idle,
    OwnedTx,
}

/// B405: Decide how `run_binlog_worker` must handle an event's `log_pos` after
/// the leading `TYPE_FDE` / `TYPE_HEARTBEAT*` / `TYPE_ROTATE` / `TYPE_TX_PAYLOAD`
/// checks.
///
/// MariaDB 11.4+ (`binlog_legacy_event_pos=OFF`, the default) writes `log_pos = 0`
/// on in-transaction events (`TABLE_MAP`, `ROWS`, `ANNOTATE_ROWS`). Skipping every
/// `log_pos == 0` event silently dropped all rows while still advancing `end_mark`.
/// Only `bl::skippable` events may be skipped at `log_pos == 0`; any other event
/// with `log_pos == 0` aborts `my_parallel_dump` before ClickHouse is touched so
/// sequential `drain_windows` (B214 `effective_event_pos`) drains the backlog.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ZeroLogPosAction {
    Proceed,
    Skip,
    Abort,
}

#[inline]
fn classify_log_pos_in_worker(event_type: u8, log_pos: u32) -> ZeroLogPosAction {
    if log_pos != 0 {
        ZeroLogPosAction::Proceed
    } else if bl::skippable(event_type) {
        ZeroLogPosAction::Skip
    } else {
        ZeroLogPosAction::Abort
    }
}

/// B405 second guard: on MariaDB, allow `my_parallel_dump` only when
/// `SHOW GLOBAL VARIABLES LIKE 'binlog_legacy_event_pos'` returns 0 rows (older
/// MariaDB versions where the variable does not exist and every event carries its
/// real `log_pos`) or explicitly reports `ON` / `1`. `OFF`, `0`, unexpected values,
/// or any query error fall back cleanly to sequential `drain_windows`.
fn mariadb_legacy_event_pos_allows_parallel(probe: Result<Vec<(String, String)>>) -> bool {
    match probe {
        Ok(rows) if rows.is_empty() => true,
        Ok(rows) => rows
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("binlog_legacy_event_pos"))
            .is_some_and(|(_, v)| {
                let t = v.trim();
                t.eq_ignore_ascii_case("ON") || t == "1"
            }),
        Err(_) => false,
    }
}

/// B335: Allow `PARTIAL_UPDATE_ROWS_EVENT` (39) in a parallel worker only when
/// skipping pre-cut events (the owning worker `j-1` validates its copy) or in
/// `OwnedTx` for a non-MariaDB v2 post-header whose `table_id` is recorded as
/// untracked in the current transaction.
fn allow_partial_update_rows_in_worker(
    state: TxState,
    is_mariadb: bool,
    fde_ev39_post_header_len: Option<u8>,
    body: &[u8],
    tx_table_maps: &HashMap<u64, bool>,
) -> bool {
    match state {
        TxState::SkippingPreCut => true,
        TxState::OwnedTx => {
            !is_mariadb
                && fde_ev39_post_header_len == Some(10)
                && bl::partial_update_rows_table_id(body)
                    .is_some_and(|tid| tx_table_maps.get(&tid) == Some(&true))
        }
        TxState::Idle => false,
    }
}

struct WorkerCachedMap {
    raw: Vec<u8>,
    plan: Option<Arc<bl::BinlogRawPlan>>,
}

struct WorkerOut {
    events: u64,
    max_end_pos: u64,
}

fn validate_and_plan_table_map(
    body: &[u8],
    tracked_qname: &str,
    schema: &bl::TableSchema,
    layout: &Layout,
    is_mariadb: bool,
    collation_cache: &HashMap<u32, String>,
) -> Option<Option<Arc<bl::BinlogRawPlan>>> {
    let mut map = bl::parse_table_map(body).ok()?;
    let q = format!("{}.{}", map.db, map.table);
    if q != tracked_qname {
        return Some(None);
    }
    if schema.charsets.iter().any(|&c| c == bl::ColCharset::Latin1) {
        return None;
    }
    if schema.names.len() != map.cols.len() {
        return None;
    }
    for (i, c) in map.cols.iter().enumerate() {
        if let Some((expected, real)) = schema.kinds.get(i).copied().flatten() {
            let got = bl::event_real_type(c);
            let real_ok = real.is_none_or(|r| got == r);
            if expected != c.kind || !real_ok {
                return None;
            }
        }
    }
    // Decode deferred TLV 2/3 only for this tracked non-latin1 table.
    // On TLV count mismatch, fall back to catalog charsets (safe because
    // catalog & persisted state are non-latin1 and any DDL aborts mypar).
    let decoded_colls = map
        .raw_charset_tlv
        .as_ref()
        .and_then(|tlv| bl::decode_table_map_charsets(&map.cols, tlv, is_mariadb).ok());
    for (i, c) in map.cols.iter_mut().enumerate() {
        c.unsigned = schema.unsigned.get(i).copied().unwrap_or(false);
        c.binary = schema.binaries.get(i).copied().unwrap_or(false);
        c.labels = schema.labels.get(i).cloned().flatten();
        if c.kind == bl::MT_GEOMETRY {
            c.charset = bl::ColCharset::RawBytes;
            continue;
        }
        c.charset = match decoded_colls
            .as_ref()
            .and_then(|v| v.get(i).copied().flatten())
        {
            Some(cid) => {
                if let Some(cs) = bl::collation_id_to_charset(cid) {
                    cs
                } else if let Some(cs_name) = collation_cache.get(&cid) {
                    bl::charset_from_name(cs_name)?
                } else {
                    // Unknown collation IDs fall back to sequential `drain_windows`
                    // where `information_schema.collations` is queried.
                    return None;
                }
            }
            None => schema
                .charsets
                .get(i)
                .copied()
                .unwrap_or(bl::ColCharset::RawBytes),
        };
    }
    let plan = bl::BinlogRawPlan::new(&map.cols, layout.key_idx())?;
    Some(Some(Arc::new(plan)))
}

#[inline]
fn rows_table_id_fast(body: &[u8]) -> Option<u64> {
    if body.len() < 6 {
        return None;
    }
    Some(u64::from_le_bytes([
        body[0], body[1], body[2], body[3], body[4], body[5], 0, 0,
    ]))
}

#[allow(clippy::too_many_arguments)]
async fn run_binlog_worker(
    worker_idx: usize,
    wire_url: String,
    pool_side: String,
    file: String,
    start_pos: u64,
    stop_pos: u64,
    no_checksum_init: bool,
    group_seed: String,
    tracked_qname: String,
    schema: Arc<bl::TableSchema>,
    layout: Arc<Layout>,
    coll: Arc<VersionedRawCollapser>,
    n_est_tx: Option<watch::Sender<Option<u64>>>,
    mut n_est_rx: watch::Receiver<Option<u64>>,
    my_cut_tx: Option<watch::Sender<Option<u64>>>,
    mut next_cut_rx: Option<watch::Receiver<Option<u64>>>,
    preconnected: Option<MyWire>,
    is_mariadb: bool,
    collation_cache: Arc<HashMap<u32, String>>,
) -> Option<WorkerOut> {
    const WHO: &str = "SELECT CONCAT(@@hostname, ':', @@port, ':', @@server_id)";
    let mut w = match preconnected {
        Some(conn) => conn,
        None => MyWire::connect(&wire_url).await.ok()?,
    };
    if worker_idx > 0 {
        let side = w.query_text(WHO).await.ok()?.unwrap_or_default();
        if side != pool_side {
            coll.set_abort();
            return None;
        }
    }

    let my_cut: u64 = if worker_idx == 0 {
        let pos_cal = w
            .show_binlog_event_pos(&file, start_pos as u32, CALIBRATE_SKIP)
            .await
            .ok()??;
        if pos_cal <= start_pos || pos_cal >= stop_pos {
            coll.set_abort();
            return None;
        }
        let avg_ev = ((pos_cal - start_pos) as f64 / (CALIBRATE_SKIP as f64)).max(32.0);
        let n_est = ((stop_pos - start_pos) as f64 / avg_ev) as u64;
        if n_est < MIN_EST_EVENTS {
            coll.set_abort();
            return None;
        }
        if let Some(tx) = n_est_tx {
            let _ = tx.send(Some(n_est));
        }
        start_pos
    } else {
        let n_est = loop {
            if coll.aborted() {
                return None;
            }
            if let Some(v) = *n_est_rx.borrow() {
                break v;
            }
            if n_est_rx.changed().await.is_err() {
                return None;
            }
        };
        let skip = (n_est.saturating_mul(worker_idx as u64)) / (PAR_WORKERS as u64);
        let cut = w
            .show_binlog_event_pos(&file, start_pos as u32, skip.max(1))
            .await
            .ok()??;
        if cut <= start_pos || cut >= stop_pos {
            coll.set_abort();
            return None;
        }
        if let Some(tx) = my_cut_tx {
            let _ = tx.send(Some(cut));
        }
        cut
    };

    if coll.aborted() {
        return None;
    }

    let sid = replica_id(&format!("{group_seed}:p{worker_idx}"));
    if w.binlog_dump_flags(
        sid,
        &file,
        my_cut as u32,
        BINLOG_DUMP_NON_BLOCK,
        mysource::HEARTBEAT_SECS,
    )
    .await
    .is_err()
    {
        coll.set_abort();
        return None;
    }

    let mut reader = FlatBinlogReader::new(512 << 10);
    let mut no_checksum = no_checksum_init;
    let mut state = if worker_idx == 0 {
        TxState::Idle
    } else {
        TxState::SkippingPreCut
    };
    let mut hi_cut: Option<u64> = if worker_idx + 1 == PAR_WORKERS {
        Some(stop_pos)
    } else {
        None
    };
    let wait_threshold = my_cut.saturating_add((stop_pos - start_pos) / 8);
    let mut map_cache: HashMap<u64, WorkerCachedMap> = HashMap::new();
    let mut tx_table_maps: HashMap<u64, bool> = HashMap::new();
    let mut fde_ev39_post_header_len: Option<u8> = None;
    let mut events = 0u64;
    let mut max_end_pos = my_cut;
    let silence = Duration::from_secs(30);

    loop {
        if coll.aborted() || crate::shutdown::requested() {
            coll.set_abort();
            return None;
        }
        if hi_cut.is_none() {
            if let Some(ref rx) = next_cut_rx {
                if let Some(v) = *rx.borrow() {
                    if v <= my_cut || v > stop_pos {
                        coll.set_abort();
                        return None;
                    }
                    hi_cut = Some(v);
                }
            }
        }
        let raw = match reader.next_event(&mut w, silence).await {
            Ok(FlatBinlogEvent::Event(ev)) => ev,
            Ok(FlatBinlogEvent::Eof) => {
                if state == TxState::OwnedTx {
                    coll.set_abort();
                    return None;
                }
                break;
            }
            Ok(FlatBinlogEvent::TimedOut) | Err(_) => {
                coll.set_abort();
                return None;
            }
        };

        let checksummed = if raw.get(4) == Some(&bl::TYPE_FDE) {
            no_checksum = raw.len() >= 5 && raw[raw.len() - 5] == 0;
            true
        } else {
            !no_checksum
        };
        let Ok((h, body)) = bl::split_event(raw, checksummed) else {
            coll.set_abort();
            return None;
        };

        match h.event_type {
            bl::TYPE_FDE => {
                fde_ev39_post_header_len =
                    bl::fde_post_header_len(body, bl::TYPE_PARTIAL_UPDATE_ROWS);
                tx_table_maps.clear();
                continue;
            }
            bl::TYPE_HEARTBEAT | bl::TYPE_HEARTBEAT_V2 => continue,
            bl::TYPE_ROTATE => {
                // Artificial rotate at dump start has timestamp == 0 or log_pos == 0.
                if h.timestamp != 0 && h.log_pos != 0 {
                    coll.set_abort();
                    return None;
                }
                continue;
            }
            bl::TYPE_TX_PAYLOAD => {
                coll.set_abort();
                return None;
            }
            _ => {}
        }

        match classify_log_pos_in_worker(h.event_type, h.log_pos) {
            ZeroLogPosAction::Proceed => {}
            ZeroLogPosAction::Skip => continue,
            ZeroLogPosAction::Abort => {
                if std::env::var("APITAP_DEBUG").is_ok() {
                    eprintln!(
                        "[log_based] my_parallel_dump: aborting to sequential drain (worker={worker_idx} event_type={} log_pos=0)",
                        h.event_type,
                    );
                }
                coll.set_abort();
                return None;
            }
        }
        let ev_end = h.log_pos as u64;
        let ev_start = ev_end.saturating_sub(h.event_size as u64);

        // Ensure hi_cut is resolved well before we can reach the next shard's cut.
        if hi_cut.is_none() && ev_start >= wait_threshold {
            if let Some(ref mut rx) = next_cut_rx {
                loop {
                    if coll.aborted() {
                        return None;
                    }
                    if let Some(v) = *rx.borrow() {
                        if v <= my_cut || v > stop_pos {
                            coll.set_abort();
                            return None;
                        }
                        hi_cut = Some(v);
                        break;
                    }
                    if rx.changed().await.is_err() {
                        coll.set_abort();
                        return None;
                    }
                }
            }
        }

        match h.event_type {
            bl::TYPE_QUERY => {
                let is_begin = if bl::is_begin_query(body) {
                    true
                } else {
                    let Ok((_, sql)) = bl::parse_query(body) else {
                        coll.set_abort();
                        return None;
                    };
                    let verb = query_verb(sql.trim_start());
                    match verb {
                        QueryVerb::Begin => true,
                        QueryVerb::Commit => {
                            if state == TxState::OwnedTx {
                                max_end_pos = max_end_pos.max(ev_end);
                                state = TxState::Idle;
                                tx_table_maps.clear();
                                if let Some(hi) = hi_cut {
                                    if ev_end >= hi {
                                        break;
                                    }
                                }
                            }
                            continue;
                        }
                        QueryVerb::Ddl
                        | QueryVerb::Rollback
                        | QueryVerb::RollbackTo
                        | QueryVerb::Dml => {
                            coll.set_abort();
                            return None;
                        }
                        QueryVerb::Other => continue,
                    }
                };
                if is_begin {
                    // Always resolve hi_cut before accepting a Begin near the boundary.
                    if hi_cut.is_none() {
                        if let Some(ref mut rx) = next_cut_rx {
                            if let Some(v) = *rx.borrow() {
                                if v <= my_cut || v > stop_pos {
                                    coll.set_abort();
                                    return None;
                                }
                                hi_cut = Some(v);
                            }
                        }
                    }
                    if let Some(hi) = hi_cut {
                        if ev_start >= hi {
                            break;
                        }
                    }
                    if ev_start < my_cut {
                        continue;
                    }
                    state = TxState::OwnedTx;
                    tx_table_maps.clear();
                }
            }
            bl::TYPE_XID => {
                if state == TxState::OwnedTx {
                    max_end_pos = max_end_pos.max(ev_end);
                    state = TxState::Idle;
                    tx_table_maps.clear();
                    if let Some(hi) = hi_cut {
                        if ev_end >= hi {
                            break;
                        }
                    }
                } else if state == TxState::SkippingPreCut {
                    if let Some(hi) = hi_cut {
                        if ev_end >= hi {
                            break;
                        }
                    }
                }
            }
            bl::TYPE_TABLE_MAP => {
                if state != TxState::OwnedTx {
                    continue;
                }
                let Some(tid) = rows_table_id_fast(body) else {
                    coll.set_abort();
                    return None;
                };
                if tid == 0x00ff_ffff {
                    tx_table_maps.clear();
                    continue;
                }
                if let Some(cached) = map_cache.get(&tid) {
                    if cached.raw.as_slice() == body {
                        tx_table_maps.insert(tid, cached.plan.is_none());
                        continue;
                    }
                }
                let Some(plan_opt) = validate_and_plan_table_map(
                    body,
                    &tracked_qname,
                    &schema,
                    &layout,
                    is_mariadb,
                    &collation_cache,
                ) else {
                    coll.set_abort();
                    return None;
                };
                tx_table_maps.insert(tid, plan_opt.is_none());
                map_cache.insert(
                    tid,
                    WorkerCachedMap {
                        raw: body.to_vec(),
                        plan: plan_opt,
                    },
                );
            }
            t if bl::is_rows(t) => {
                if state == TxState::SkippingPreCut {
                    continue;
                }
                if state != TxState::OwnedTx {
                    // DML outside BEGIN (e.g. MariaDB GTID-started tx or non-tx statement).
                    coll.set_abort();
                    return None;
                }
                let Some(tid) = rows_table_id_fast(body) else {
                    coll.set_abort();
                    return None;
                };
                let Some(cached) = map_cache.get(&tid) else {
                    coll.set_abort();
                    return None;
                };
                let Some(ref plan) = cached.plan else {
                    continue;
                };
                let mut sink = StripeRowSink {
                    coll: &coll,
                    ev_start,
                    plan,
                    overflowed: false,
                };
                match bl::fold_rows_raw_direct(body, t, plan, &mut sink) {
                    Ok(Some(n)) if !sink.overflowed => {
                        events += n as u64;
                    }
                    _ => {
                        coll.set_abort();
                        return None;
                    }
                }
            }
            bl::TYPE_PARTIAL_UPDATE_ROWS => {
                if allow_partial_update_rows_in_worker(
                    state,
                    is_mariadb,
                    fde_ev39_post_header_len,
                    body,
                    &tx_table_maps,
                ) {
                    continue;
                }
                coll.set_abort();
                return None;
            }
            t if bl::skippable(t) => {
                // GTID / ANONYMOUS_GTID / PREVIOUS_GTIDS / ROWS_QUERY / etc.
                if state != TxState::OwnedTx {
                    if let Some(hi) = hi_cut {
                        if ev_start >= hi {
                            break;
                        }
                    }
                }
            }
            // Any unhandled event — notably MySQL 8 `PARTIAL_UPDATE_ROWS_EVENT` (39),
            // INCIDENT (26), XA_PREPARE (38), or MariaDB compressed events — must abort
            // parallel catch-up so sequential `drain_windows` raises `bl::unhandled(t)`.
            _ => {
                coll.set_abort();
                return None;
            }
        }
    }

    if state == TxState::OwnedTx || coll.aborted() {
        coll.set_abort();
        return None;
    }
    Some(WorkerOut {
        events,
        max_end_pos,
    })
}

/// Convert the optional MariaDB collation-cache probe into `Ok(Some(cache))`
/// on success or `Ok(None)` on any error, so [`try_parallel_mysql_catchup`]
/// falls back cleanly to sequential `drain_windows` instead of failing the
/// cycle (matching every other probe in `try_parallel_mysql_catchup`).
fn collation_cache_or_fallback(
    probe: Result<HashMap<u32, String>>,
) -> Result<Option<Arc<HashMap<u32, String>>>> {
    match probe {
        Ok(cache) => Ok(Some(Arc::new(cache))),
        Err(_) => Ok(None),
    }
}

/// Attempt parallel `M = 4` staggered MySQL `COM_BINLOG_DUMP` catch-up into
/// ClickHouse `ReplacingMergeTree(_apitap_ver, _apitap_deleted)`. Returns
/// `Ok(None)` cleanly before touching ClickHouse if ineligible or if any worker
/// requests fallback.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_parallel_mysql_catchup(
    src_url: &str,
    pool: &MySqlPool,
    tenure: &Arc<Tenure<Dest>>,
    ctxs: &[MyCtx],
    col_states: &HashMap<String, crate::logbased::mysource::MyColState>,
    wm: u64,
    cap: Option<u64>,
    group_seed: &str,
    changelog: bool,
) -> Result<Option<Vec<(u64, usize)>>> {
    if std::env::var("APITAP_MY_PARALLEL_DUMP").as_deref() == Ok("0") {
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
    if ctx.schema.charsets.iter().any(|&c| c == bl::ColCharset::Latin1)
        || col_states
            .get(&ctx.qualified)
            .is_some_and(crate::logbased::mysource::MyColState::has_latin1)
    {
        return Ok(None);
    }
    if ctx.pk_cols.len() != 1 {
        return Ok(None);
    }
    if !ch_dest
        .store()
        .insert_only_for(&ctx.dest_table, &ctx.pk_cols)
        .await
    {
        return Ok(None);
    }

    let (pre_res, pos_res) = tokio::join!(precheck(pool), master_position(pool));
    pre_res?;
    let (mut live_file, mut live_pos) = pos_res?;
    // Verify the source catalog AFTER capturing `stop_pos` still matches
    // `ctx.schema.names` (up to 3 attempts); if it changed, leave the parallel
    // fast path cleanly so sequential `drain_windows` handles it.
    let Some((db, bare)) = ctx.qualified.split_once('.') else {
        return Ok(None);
    };
    let mut stable_pos = false;
    for attempt in 0..3 {
        if attempt > 0 {
            let (f, p) = master_position(pool).await?;
            live_file = f;
            live_pos = p;
        }
        let post_cols: std::result::Result<Vec<String>, sqlx::Error> = sqlx::query_scalar(
            "SELECT CAST(COLUMN_NAME AS CHAR) FROM information_schema.columns \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
        )
        .bind(db)
        .bind(bare)
        .fetch_all(pool)
        .await;
        if post_cols.ok().as_deref() == Some(ctx.schema.names.as_slice()) {
            stable_pos = true;
            break;
        }
    }
    if !stable_pos {
        return Ok(None);
    }
    let live = pack_pos(&live_file, live_pos);
    if wm >= live {
        // Let sequential drain_windows handle ahead-of-server error or empty catch-up.
        return Ok(None);
    }

    let (start_idx, start_pos_raw) = unpack(wm);
    let prefix = live_file
        .rsplit_once('.')
        .map(|(p, _)| p.to_string())
        .unwrap_or_else(|| "binlog".into());
    let start_file = file_name(&prefix, start_idx.max(1));
    if start_file != live_file {
        return Ok(None);
    }
    let start_pos = start_pos_raw.max(4) as u64;
    let stop_pos = live_pos as u64;
    let backlog = stop_pos.saturating_sub(start_pos);
    if backlog < min_par_bytes() {
        return Ok(None);
    }

    if !check_and_report_binlog(pool, &start_file, wm > 0).await? {
        // Let sequential drain_windows emit the standard purged-binlog error message.
        return Ok(None);
    }

    // Verify column types support direct RowBinary encoding before dumping.
    let layout = Arc::new(Layout::from_mysql(&ctx.qualified, &ctx.schema, &ctx.pk_cols)?);
    let h_check = tenure.open(&[ctx.dest_table.as_str()]).await?;
    let col_types = match &h_check.unit {
        Unit::Ch(u) => u.column_types(&ctx.dest_table).await?,
        _ => return Ok(None),
    };
    let Some(text_rb_types) = text_rb_types_for(layout.cols(), &col_types) else {
        drop(h_check);
        return Ok(None);
    };
    let Some(pk_rb_types) = text_rb_types_for(&ctx.pk_cols, &col_types) else {
        drop(h_check);
        return Ok(None);
    };
    let pk_rb = pk_rb_types[0];
    drop(h_check);

    // Probe server identity + checksum, overlapping with Worker 0's MyWire::connect.
    const WHO: &str = "SELECT CONCAT(@@hostname, ':', @@port, ':', @@server_id)";
    let wire_url = crate::dialect::mysql::secure_url(src_url);
    let (w0_res, pool_probe) = tokio::join!(
        MyWire::connect(&wire_url),
        sqlx::query_as::<_, (String, String, String)>(
            "SELECT CAST(CONCAT(@@hostname, ':', @@port, ':', @@server_id) AS CHAR), \
                    CAST(@@global.binlog_checksum AS CHAR), \
                    CAST(VERSION() AS CHAR)",
        )
        .fetch_one(pool),
    );
    let Ok(mut w0) = w0_res else {
        return Ok(None);
    };
    let Ok((pool_side, global_checksum, server_version)) = pool_probe else {
        return Ok(None);
    };
    let is_mariadb = crate::logbased::mysource::is_mariadb_version(&server_version);
    if is_mariadb {
        let legacy_ok = mariadb_legacy_event_pos_allows_parallel(
            crate::logbased::mysource::query_global_kv_rows(
                pool,
                "SHOW GLOBAL VARIABLES LIKE 'binlog_legacy_event_pos'",
            )
            .await,
        );
        if !legacy_ok {
            if std::env::var("APITAP_DEBUG").is_ok() {
                eprintln!(
                    "[log_based] my_parallel_dump: skipping fast path on MariaDB (binlog_legacy_event_pos is OFF or unreadable)"
                );
            }
            return Ok(None);
        }
    }
    let collation_cache = if is_mariadb {
        let Some(cache) = collation_cache_or_fallback(
            crate::logbased::mysource::load_collation_cache(pool).await,
        )?
        else {
            return Ok(None);
        };
        cache
    } else {
        Arc::new(HashMap::new())
    };
    let wire_side = w0.query_text(WHO).await?.unwrap_or_default();
    if wire_side != pool_side {
        // Let sequential drain_windows raise the exact VIP mismatch error.
        return Ok(None);
    }
    let no_checksum = global_checksum.eq_ignore_ascii_case("NONE");

    let ram_cap: usize = match crate::pipeline::mem_limit_bytes() {
        Some(c) => {
            let held = crate::logbased::drain::anon_now_bytes().unwrap_or(42 << 20);
            ((c * 3 / 4).saturating_sub(held) as usize).clamp(32 << 20, 145 << 20)
        }
        None => 512 << 20,
    };
    let coll = Arc::new(VersionedRawCollapser::new(ram_cap));
    let schema = Arc::new(ctx.schema.clone());

    let (n_est_tx, n_est_rx) = watch::channel::<Option<u64>>(None);
    let (cut1_tx, cut1_rx) = watch::channel::<Option<u64>>(None);
    let (cut2_tx, cut2_rx) = watch::channel::<Option<u64>>(None);
    let (cut3_tx, cut3_rx) = watch::channel::<Option<u64>>(None);

    let mut cut_txs: [Option<watch::Sender<Option<u64>>>; PAR_WORKERS] =
        [None, Some(cut1_tx), Some(cut2_tx), Some(cut3_tx)];
    let mut next_rxs: [Option<watch::Receiver<Option<u64>>>; PAR_WORKERS] =
        [Some(cut1_rx), Some(cut2_rx), Some(cut3_rx), None];

    let mut handles = Vec::with_capacity(PAR_WORKERS);
    let mut n_est_tx_opt = Some(n_est_tx);
    let mut w0_opt = Some(w0);
    for idx in 0..PAR_WORKERS {
        let h = tokio::spawn(run_binlog_worker(
            idx,
            wire_url.clone(),
            pool_side.clone(),
            start_file.clone(),
            start_pos,
            stop_pos,
            no_checksum,
            group_seed.to_string(),
            ctx.qualified.clone(),
            schema.clone(),
            layout.clone(),
            coll.clone(),
            n_est_tx_opt.take(),
            n_est_rx.clone(),
            cut_txs[idx].take(),
            next_rxs[idx].take(),
            w0_opt.take(),
            is_mariadb,
            collation_cache.clone(),
        ));
        handles.push(h);
    }

    let mut total_events = 0u64;
    let mut max_end_pos = start_pos;
    let mut ok_all = true;
    for h in handles {
        match h.await {
            Ok(Some(out)) => {
                total_events += out.events;
                max_end_pos = max_end_pos.max(out.max_end_pos);
            }
            _ => {
                ok_all = false;
            }
        }
    }

    if !ok_all || coll.aborted() || crate::shutdown::requested() {
        return Ok(None);
    }

    let end_pos_u32 = (max_end_pos.max(stop_pos)) as u32;
    let end_mark = pack_pos(&start_file, end_pos_u32);
    let ver = crate::logbased::replay::WindowId::new(wm, end_mark).ver();

    let mut h = tenure.open(&[ctx.dest_table.as_str()]).await?;
    {
        let Unit::Ch(ref mut u) = h.unit else {
            return Ok(None);
        };
        u.refuse_clustered(&ctx.dest_table).await?;

        if total_events > 0 {
            // Find the canonical BinlogRawPlan from any non-empty stripe to precompile
            // the flat `BinlogRbOp` table once.
            let mut sample_plan: Option<Arc<bl::BinlogRawPlan>> = None;
            let mut total_upserts = 0usize;
            let mut total_deletes = 0usize;
            for st_m in &coll.stripes {
                let st = st_m.lock().unwrap();
                for v in st.map.values() {
                    if v.is_del {
                        total_deletes += 1;
                    } else if let Some(s) = v.slot {
                        total_upserts += 1;
                        if sample_plan.is_none() {
                            sample_plan = Some(st.arena.plan(s.plan_id).clone());
                        }
                    }
                }
            }

            if let Some(ref plan0) = sample_plan {
                let Some(ops0) = compile_binlog_rb_ops(plan0, &text_rb_types) else {
                    drop(h);
                    return Ok(None);
                };
                let ops0_arc = Arc::new((Arc::as_ptr(plan0) as usize, ops0));
                let text_rb_arc = Arc::new(text_rb_types);

                let up_cols = insert_only_cols(layout.cols());
                let (up_sql, up_st) = u.prepare_owned_rb(&ctx.dest_table, &up_cols).await?;
                let del_prep = if total_deletes > 0 {
                    let del_cols = insert_only_cols(&ctx.pk_cols);
                    let mut del_buf = Vec::with_capacity(total_deletes.saturating_mul(20));
                    for st_m in &coll.stripes {
                        let st = st_m.lock().unwrap();
                        for (&pk, v) in &st.map {
                            if v.is_del {
                                if !encode_i64_pk_rb(pk, pk_rb.0, pk_rb.1, &mut del_buf) {
                                    drop(h);
                                    return Ok(None);
                                }
                                insert_only_suffix_rb(&mut del_buf, ver, true);
                            }
                        }
                    }
                    let (dsql, dst) = u.prepare_owned_rb(&ctx.dest_table, &del_cols).await?;
                    Some((dsql, dst, del_buf))
                } else {
                    None
                };

                // Stream the 8 stripes as 4 concurrent ClickHouse `ChOwnedRbStream`
                // pairs `(0,1), (2,3), (4,5), (6,7)`, committing (`finish()`) ONLY once
                // all 4 pairs have rendered cleanly without fallback.
                let up_st_ref: Vec<(&str, &str)> =
                    up_st.iter().map(|(k, v)| (*k, v.as_str())).collect();
                let u_ref: &crate::logbased::dest_ch::ChUnit<'_> = &*u;
                let lane_futs = (0..4usize).map(|lane| {
                    let coll = coll.clone();
                    let ops0_arc = ops0_arc.clone();
                    let text_rb_arc = text_rb_arc.clone();
                    let up_sql = &up_sql;
                    let up_st_ref = &up_st_ref;
                    async move {
                        let mut stream =
                            u_ref.open_prepared_rb_stream(up_sql, up_st_ref).await?;
                        let mut buf = Vec::with_capacity(STREAM_CHUNK_BYTES + (64 << 10));
                        let mut dc = TextDateCache::default();
                        let s_a = lane * 2;
                        let s_b = s_a + 1;
                        let mut cached_other: Option<(usize, Vec<(BinlogRbOp, bool)>)> = None;
                        for s_idx in [s_a, s_b] {
                            let mut cursor = 0usize;
                            let entries: Vec<RawArenaSlot> = {
                                let st = coll.stripes[s_idx].lock().unwrap();
                                st.map
                                    .values()
                                    .filter_map(|v| (!v.is_del).then_some(v.slot).flatten())
                                    .collect()
                            };
                            while cursor < entries.len() {
                                {
                                    let st = coll.stripes[s_idx].lock().unwrap();
                                    while cursor < entries.len() && buf.len() < STREAM_CHUNK_BYTES {
                                        let slot = entries[cursor];
                                        cursor += 1;
                                        let raw = st.arena.slice(slot);
                                        let plan = st.arena.plan(slot.plan_id);
                                        let ptr = Arc::as_ptr(plan) as usize;
                                        let ok = if ptr == ops0_arc.0 {
                                            render_binlog_raw_ops_row(
                                                raw,
                                                plan,
                                                &ops0_arc.1,
                                                &mut buf,
                                                &mut dc,
                                            )
                                        } else {
                                            if cached_other.as_ref().is_none_or(|(p, _)| *p != ptr)
                                            {
                                                let Some(o) =
                                                    compile_binlog_rb_ops(plan, &text_rb_arc)
                                                else {
                                                    stream.abort();
                                                    return Ok(None);
                                                };
                                                cached_other = Some((ptr, o));
                                            }
                                            let ops = &cached_other.as_ref().unwrap().1;
                                            render_binlog_raw_ops_row(
                                                raw, plan, ops, &mut buf, &mut dc,
                                            )
                                        };
                                        if !ok {
                                            stream.abort();
                                            return Ok(None);
                                        }
                                        insert_only_suffix_rb(&mut buf, ver, false);
                                    }
                                }
                                if buf.len() >= STREAM_CHUNK_BYTES {
                                    stream.send_slice(&buf).await?;
                                    buf.clear();
                                }
                            }
                        }
                        if !buf.is_empty() {
                            stream.send_slice(&buf).await?;
                        }
                        Ok(Some(stream))
                    }
                });

                let ready = if let Some((dsql, dst, dbuf)) = del_prep {
                    let dst_ref: Vec<(&str, &str)> =
                        dst.iter().map(|(k, v)| (*k, v.as_str())).collect();
                    let (lanes_res, ()) = tokio::try_join!(
                        futures::future::try_join_all(lane_futs),
                        u_ref.insert_prepared_rb(&dsql, &dst_ref, dbuf),
                    )?;
                    lanes_res
                } else {
                    futures::future::try_join_all(lane_futs).await?
                };

                if ready.iter().any(Option::is_none) {
                    for s in ready.into_iter().flatten() {
                        s.abort();
                    }
                    drop(h);
                    return Ok(None);
                }
                futures::future::try_join_all(ready.into_iter().flatten().map(|s| s.finish()))
                    .await?;
                let _ = total_upserts;
            } else if total_deletes > 0 {
                let del_cols = insert_only_cols(&ctx.pk_cols);
                let mut del_buf = Vec::with_capacity(total_deletes.saturating_mul(20));
                for st_m in &coll.stripes {
                    let st = st_m.lock().unwrap();
                    for (&pk, v) in &st.map {
                        if v.is_del {
                            if !encode_i64_pk_rb(pk, pk_rb.0, pk_rb.1, &mut del_buf) {
                                drop(h);
                                return Ok(None);
                            }
                            insert_only_suffix_rb(&mut del_buf, ver, true);
                        }
                    }
                }
                u.insert_owned_rb(&ctx.dest_table, &del_cols, del_buf)
                    .await?;
            }
        }
    }

    let mark = Watermark::Set {
        table: ctx.dest_table.clone(),
        source_id: ctx.source_id.clone(),
        lsn: end_mark,
        rows: total_events,
    };
    tenure.close(h, vec![mark]).await?;
    crate::progress::add_rows(total_events);
    if std::env::var("APITAP_DEBUG").is_ok() {
        eprintln!(
            "[log_based] my_parallel_dump: workers={PAR_WORKERS} backlog={} MiB events={total_events} pos={start_pos}..{end_pos_u32}",
            backlog >> 20,
        );
    }
    Ok(Some(vec![(total_events, PAR_WORKERS)]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logbased::collapse::Collapser;

    /// Build a synthetic 2-col (`id INT`, `val VARCHAR(32)`) packed MySQL row.
    fn pack_row_i32_v1(id: i32, val: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 4 + 1 + val.len());
        out.push(0u8); // null bitmap: no NULLs
        out.extend_from_slice(&id.to_le_bytes());
        out.push(val.len() as u8);
        out.extend_from_slice(val);
        out
    }

    fn test_plan() -> Arc<bl::BinlogRawPlan> {
        let cols = vec![
            bl::ColDef {
                kind: bl::MT_LONG,
                meta: 0,
                nullable: false,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
            bl::ColDef {
                kind: bl::MT_VARCHAR,
                meta: 32,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
        ];
        Arc::new(bl::BinlogRawPlan::new(&cols, &[0]).expect("plan"))
    }

    #[derive(Clone)]
    enum SynEv {
        Begin { start: u64, end: u64 },
        Insert { start: u64, end: u64, pk: i32, val: Vec<u8> },
        UpdateSame { start: u64, end: u64, pk: i32, val: Vec<u8> },
        Rekey { start: u64, end: u64, old_pk: i32, new_pk: i32, val: Vec<u8> },
        Delete { start: u64, end: u64, pk: i32 },
        Xid { start: u64, end: u64 },
    }

    impl SynEv {
        fn start(&self) -> u64 {
            match *self {
                SynEv::Begin { start, .. }
                | SynEv::Insert { start, .. }
                | SynEv::UpdateSame { start, .. }
                | SynEv::Rekey { start, .. }
                | SynEv::Delete { start, .. }
                | SynEv::Xid { start, .. } => start,
            }
        }
        fn end(&self) -> u64 {
            match *self {
                SynEv::Begin { end, .. }
                | SynEv::Insert { end, .. }
                | SynEv::UpdateSame { end, .. }
                | SynEv::Rekey { end, .. }
                | SynEv::Delete { end, .. }
                | SynEv::Xid { end, .. } => end,
            }
        }
    }

    #[test]
    fn parallel_binlog_monoid_matches_sequential_collapser_across_arbitrary_cuts_and_out_of_order_shards() {
        let plan = test_plan();
        let layout = Layout::for_test(&["id", "val"], &[], &["id"]);

        // Construct 6 transactions (including a multi-event giant tx spanning cuts)
        // across 50 keys with Insert, UpdateSame, Rekey, and Delete.
        let mut evs: Vec<SynEv> = Vec::new();
        let mut pos = 1000u64;
        let mut next_pos = |sz: u64| {
            let s = pos;
            pos += sz;
            (s, pos)
        };
        // Tx 0: insert keys 1..=30
        let (s, e) = next_pos(40);
        evs.push(SynEv::Begin { start: s, end: e });
        for pk in 1..=30i32 {
            let (s, e) = next_pos(50);
            evs.push(SynEv::Insert {
                start: s,
                end: e,
                pk,
                val: format!("ins_{pk}").into_bytes(),
            });
        }
        let (s, e) = next_pos(31);
        evs.push(SynEv::Xid { start: s, end: e });

        // Tx 1 (giant): update 1..=30 twice + rekey 5 -> 45, 6 -> 46
        let (s, e) = next_pos(40);
        evs.push(SynEv::Begin { start: s, end: e });
        for pass in 1..=2 {
            for pk in 1..=30i32 {
                let (s, e) = next_pos(50);
                evs.push(SynEv::UpdateSame {
                    start: s,
                    end: e,
                    pk,
                    val: format!("u{pass}_{pk}").into_bytes(),
                });
            }
        }
        let (s, e) = next_pos(50);
        evs.push(SynEv::Rekey {
            start: s,
            end: e,
            old_pk: 5,
            new_pk: 45,
            val: b"rekey_45".to_vec(),
        });
        let (s, e) = next_pos(50);
        evs.push(SynEv::Rekey {
            start: s,
            end: e,
            old_pk: 6,
            new_pk: 46,
            val: b"rekey_46".to_vec(),
        });
        let (s, e) = next_pos(31);
        evs.push(SynEv::Xid { start: s, end: e });

        // Tx 2: delete 1..=10 + re-insert 3 + update 45
        let (s, e) = next_pos(40);
        evs.push(SynEv::Begin { start: s, end: e });
        for pk in 1..=10i32 {
            let (s, e) = next_pos(40);
            evs.push(SynEv::Delete {
                start: s,
                end: e,
                pk,
            });
        }
        let (s, e) = next_pos(50);
        evs.push(SynEv::Insert {
            start: s,
            end: e,
            pk: 3,
            val: b"reins_3".to_vec(),
        });
        let (s, e) = next_pos(50);
        evs.push(SynEv::UpdateSame {
            start: s,
            end: e,
            pk: 45,
            val: b"upd_45_final".to_vec(),
        });
        let (s, e) = next_pos(31);
        evs.push(SynEv::Xid { start: s, end: e });

        // Sequential reference using Collapser.
        let mut seq = Collapser::new(layout.clone());
        let pid = seq.intern_binlog_plan(&plan);
        for ev in &evs {
            match ev {
                SynEv::Insert { pk, val, .. } | SynEv::UpdateSame { pk, val, .. } => {
                    let raw = pack_row_i32_v1(*pk, val);
                    seq.upsert_binlog_raw_i64(*pk as i64, &raw, 1, pid);
                }
                SynEv::Rekey {
                    old_pk,
                    new_pk,
                    val,
                    ..
                } => {
                    let raw = pack_row_i32_v1(*new_pk, val);
                    seq.rekey_binlog_raw_i64(*old_pk as i64, *new_pk as i64, &raw, 1, pid);
                }
                SynEv::Delete { pk, .. } => seq.delete_i64(*pk as i64),
                SynEv::Begin { .. } | SynEv::Xid { .. } => {}
            }
        }
        let ref_c = seq.into_collapsed();
        let mut ref_ups: Vec<(i64, Vec<u8>)> = ref_c
            .upserts
            .iter()
            .map(|t| {
                let (b, p) = t.binlog_raw().unwrap();
                (p.read_pk_i64(b, 1), b.to_vec())
            })
            .collect();
        ref_ups.sort_by_key(|(k, _)| *k);
        let mut ref_dels: Vec<i64> = ref_c
            .deletes
            .without_live_upserts()
            .map(|k| std::str::from_utf8(&k[0]).unwrap().parse::<i64>().unwrap())
            .collect();
        ref_dels.sort();

        // Test splitting at multiple cut combinations (including cuts right on
        // BEGIN, mid-tx, on XID, and two cuts inside the giant Tx 1) and
        // running workers in REVERSE order [3, 2, 1, 0]!
        let stop = pos;
        let cut_sets: Vec<[u64; 5]> = vec![
            [1000, evs[10].start(), evs[45].start(), evs[95].start(), stop],
            [1000, evs[32].start(), evs[50].start(), evs[70].start(), stop], // 2 cuts inside giant Tx 1
            [1000, evs[31].start(), evs[32].start(), evs[97].start(), stop], // on XID & on BEGIN
        ];

        for cuts in cut_sets {
            let coll = VersionedRawCollapser::new(64 << 20);
            let mut par_events = 0u64;
            // Execute workers in reverse order 3 -> 2 -> 1 -> 0 to torture out-of-order monoid!
            for w in (0..4usize).rev() {
                let lo = cuts[w];
                let hi = cuts[w + 1];
                let mut state = if w == 0 {
                    TxState::Idle
                } else {
                    TxState::SkippingPreCut
                };
                for ev in evs.iter().filter(|e| e.start() >= lo) {
                    match ev {
                        SynEv::Begin { start, .. } => {
                            if *start >= hi {
                                break;
                            }
                            state = TxState::OwnedTx;
                        }
                        SynEv::Xid { end, .. } => {
                            if state == TxState::OwnedTx {
                                state = TxState::Idle;
                                if *end >= hi {
                                    break;
                                }
                            } else if *end >= hi {
                                break;
                            }
                        }
                        SynEv::Insert { start, pk, val, .. }
                        | SynEv::UpdateSame { start, pk, val, .. } => {
                            if state == TxState::OwnedTx {
                                let raw = pack_row_i32_v1(*pk, val);
                                coll.apply_upsert(
                                    *pk as i64,
                                    make_stamp(*start, 0).unwrap(),
                                    &raw,
                                    1,
                                    &plan,
                                );
                                par_events += 1;
                            }
                        }
                        SynEv::Rekey {
                            start,
                            old_pk,
                            new_pk,
                            val,
                            ..
                        } => {
                            if state == TxState::OwnedTx {
                                let raw = pack_row_i32_v1(*new_pk, val);
                                let st = make_stamp(*start, 0).unwrap();
                                coll.apply_delete(*old_pk as i64, st);
                                coll.apply_upsert(*new_pk as i64, st, &raw, 1, &plan);
                                par_events += 1;
                            }
                        }
                        SynEv::Delete { start, pk, .. } => {
                            if state == TxState::OwnedTx {
                                coll.apply_delete(*pk as i64, make_stamp(*start, 0).unwrap());
                                par_events += 1;
                            }
                        }
                    }
                }
            }
            assert_eq!(par_events, ref_c.events, "cuts={cuts:?}");
            let mut par_ups = Vec::new();
            let mut par_dels = Vec::new();
            for st_m in &coll.stripes {
                let st = st_m.lock().unwrap();
                for (&pk, v) in &st.map {
                    if v.is_del {
                        par_dels.push(pk);
                    } else if let Some(s) = v.slot {
                        par_ups.push((pk, st.arena.slice(s).to_vec()));
                    }
                }
            }
            par_ups.sort_by_key(|(k, _)| *k);
            par_dels.sort();
            assert_eq!(par_ups, ref_ups, "upserts mismatch for cuts={cuts:?}");
            assert_eq!(par_dels, ref_dels, "deletes mismatch for cuts={cuts:?}");
        }
    }

    #[test]
    fn validate_and_plan_table_map_rejects_json_table() {
        // TABLE_MAP body: table_id=1 (6B LE), flags=0 (2B), db="app", table="docs",
        // ncols=2, kinds=[MT_LONG, MT_JSON], meta_len=1, meta=[4], null_bitmap=[0x02].
        let mut body = vec![1, 0, 0, 0, 0, 0, 0, 0];
        body.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            4, b'd', b'o', b'c', b's', 0,
            2,
            bl::MT_LONG, bl::MT_JSON,
            1, 4,
            0x02,
        ]);
        let schema = bl::TableSchema {
            names: vec!["id".into(), "doc".into()],
            kinds: vec![Some((bl::MT_LONG, None)), Some((bl::MT_JSON, None))],
            binaries: vec![false, false],
            key: vec![true, false],
            unsigned: vec![false, false],
            labels: vec![None, None],
            charsets: vec![bl::ColCharset::RawBytes, bl::ColCharset::RawBytes],
            cols: vec![],
        };
        let layout = Layout::for_test(&["id", "doc"], &[], &["id"]);
        let empty_cache = HashMap::new();
        assert!(
            validate_and_plan_table_map(&body, "app.docs", &schema, &layout, false, &empty_cache)
                .is_none(),
            "parallel binlog catch-up must refuse tables containing MT_JSON"
        );
    }

    #[test]
    fn validate_and_plan_table_map_refuses_latin1_and_keeps_ascii_fast_path() {
        let empty_cache = HashMap::new();
        // Table: app.notes (id INT, note VARCHAR(32))
        let mut body = vec![1, 0, 0, 0, 0, 0, 0, 0];
        body.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            5, b'n', b'o', b't', b'e', b's', 0,
            2,
            bl::MT_LONG, bl::MT_VARCHAR,
            2, 32, 0,
            0x02,
        ]);
        let layout = Layout::for_test(&["id", "note"], &[], &["id"]);

        // 1. Rejected via catalog `schema.charsets` (no TLV 2/3).
        let latin1_schema = bl::TableSchema {
            names: vec!["id".into(), "note".into()],
            kinds: vec![Some((bl::MT_LONG, None)), Some((bl::MT_VARCHAR, None))],
            binaries: vec![false, false],
            key: vec![true, false],
            unsigned: vec![false, false],
            labels: vec![None, None],
            charsets: vec![bl::ColCharset::RawBytes, bl::ColCharset::Latin1],
            cols: vec![],
        };
        assert!(
            validate_and_plan_table_map(
                &body,
                "app.notes",
                &latin1_schema,
                &layout,
                false,
                &empty_cache
            )
            .is_none(),
            "parallel binlog catch-up must refuse latin1 tables from catalog schema"
        );

        // 2. Rejected via TABLE_MAP TLV 2 (DEFAULT_CHARSET = 8, latin1_swedish_ci)
        //    even if catalog schema says Utf8.
        let mut body_tlv2 = body.clone();
        body_tlv2.extend_from_slice(&[2, 1, 8]); // ftype=2, flen=1, default_coll=8
        let utf8_schema = bl::TableSchema {
            charsets: vec![bl::ColCharset::RawBytes, bl::ColCharset::Utf8],
            ..latin1_schema.clone()
        };
        assert!(
            validate_and_plan_table_map(
                &body_tlv2,
                "app.notes",
                &utf8_schema,
                &layout,
                false,
                &empty_cache
            )
            .is_none(),
            "parallel binlog catch-up must refuse latin1 tables announced by TLV 2"
        );

        // 3. UTF-8 table stays on the parallel fast path (lenenc 255 = 0xFC 0xFF 0x00).
        let mut body_utf8 = body;
        body_utf8.extend_from_slice(&[2, 3, 0xFC, 255, 0]);
        assert!(
            matches!(
                validate_and_plan_table_map(
                    &body_utf8,
                    "app.notes",
                    &utf8_schema,
                    &layout,
                    false,
                    &empty_cache
                ),
                Some(Some(_))
            ),
            "utf8mb4 tables must remain eligible for parallel binlog catch-up"
        );

        // 4. `CHAR(36) CHARACTER SET ascii` stays on the parallel fast path
        //    (no TLV, and TLV 2 collation IDs 11 and 65).
        let mut ascii_body = vec![2, 0, 0, 0, 0, 0, 0, 0];
        ascii_body.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            5, b'u', b'u', b'i', b'd', b's', 0,
            2,
            bl::MT_LONG, bl::MT_STRING,
            2, bl::MT_STRING, 36,
            0x00,
        ]);
        let ascii_schema = bl::TableSchema {
            names: vec!["id".into(), "uid".into()],
            kinds: vec![Some((bl::MT_LONG, None)), Some((bl::MT_STRING, None))],
            binaries: vec![false, false],
            key: vec![true, false],
            unsigned: vec![false, false],
            labels: vec![None, None],
            charsets: vec![bl::ColCharset::RawBytes, bl::ColCharset::Ascii],
            cols: vec![],
        };
        let ascii_layout = Layout::for_test(&["id", "uid"], &[], &["id"]);
        assert!(
            matches!(
                validate_and_plan_table_map(
                    &ascii_body,
                    "app.uuids",
                    &ascii_schema,
                    &ascii_layout,
                    false,
                    &empty_cache
                ),
                Some(Some(_))
            ),
            "CHAR(36) ascii must remain eligible for parallel binlog catch-up"
        );
        for coll in [11u8, 65u8] {
            let mut body_ascii_tlv = ascii_body.clone();
            body_ascii_tlv.extend_from_slice(&[2, 1, coll]);
            assert!(
                matches!(
                    validate_and_plan_table_map(
                        &body_ascii_tlv,
                        "app.uuids",
                        &ascii_schema,
                        &ascii_layout,
                        false,
                        &empty_cache
                    ),
                    Some(Some(_))
                ),
                "CHAR(36) ascii (collation {coll}) must remain eligible for mypar"
            );
        }
    }

    #[test]
    fn validate_and_plan_table_map_mariadb_cache_and_untracked_geometry() {
        let mut cache = HashMap::new();
        cache.insert(2304u32, "utf8mb4".to_string());
        cache.insert(248u32, "gb18030".to_string());

        let layout = Layout::for_test(&["id", "note"], &[], &["id"]);
        let utf8_schema = bl::TableSchema {
            names: vec!["id".into(), "note".into()],
            kinds: vec![Some((bl::MT_LONG, None)), Some((bl::MT_VARCHAR, None))],
            binaries: vec![false, false],
            key: vec![true, false],
            unsigned: vec![false, false],
            labels: vec![None, None],
            charsets: vec![bl::ColCharset::RawBytes, bl::ColCharset::Utf8],
            cols: vec![],
        };

        // Untracked MariaDB GEOMETRY table with malformed TLV 2/3 returns Some(None),
        // never aborting `mypar`.
        for tlv in [&[2u8, 3, 8, 99, 63][..], &[3u8, 4, 63, 8, 8, 8][..]] {
            let mut untracked = vec![9, 0, 0, 0, 0, 0, 0, 0];
            untracked.extend_from_slice(&[
                5, b'o', b't', b'h', b'e', b'r', 0,
                4, b'g', b'e', b'o', b'm', 0,
                2,
                bl::MT_GEOMETRY, bl::MT_BLOB,
                2, 4, 2,
                0x03,
            ]);
            untracked.extend_from_slice(tlv);
            assert!(
                matches!(
                    validate_and_plan_table_map(
                        &untracked,
                        "app.notes",
                        &utf8_schema,
                        &layout,
                        true,
                        &cache
                    ),
                    Some(None)
                ),
                "untracked MariaDB GEOMETRY table must not abort mypar"
            );
        }

        // Tracked non-latin1 MariaDB 11.4 table with uca1400 collation ID 2304
        // (lenenc 0xFC 0x00 0x09) stays on `mypar` when cached as utf8mb4.
        let mut body_2304 = vec![10, 0, 0, 0, 0, 0, 0, 0];
        body_2304.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            5, b'n', b'o', b't', b'e', b's', 0,
            2,
            bl::MT_LONG, bl::MT_VARCHAR,
            2, 32, 0,
            0x02,
            2, 3, 0xFC, 0x00, 0x09,
        ]);
        assert!(matches!(
            validate_and_plan_table_map(
                &body_2304,
                "app.notes",
                &utf8_schema,
                &layout,
                true,
                &cache
            ),
            Some(Some(_))
        ));
        // Empty cache or unsupported cached charset (gb18030 = 248) falls back cleanly.
        assert!(validate_and_plan_table_map(
            &body_2304,
            "app.notes",
            &utf8_schema,
            &layout,
            true,
            &HashMap::new()
        )
        .is_none());
        let mut body_248 = body_2304.clone();
        body_248.truncate(body_248.len() - 5);
        body_248.extend_from_slice(&[2, 3, 0xFC, 248, 0]);
        assert!(validate_and_plan_table_map(
            &body_248,
            "app.notes",
            &utf8_schema,
            &layout,
            true,
            &cache
        )
        .is_none());

        // Tracked MariaDB table (id INT, g GEOMETRY, note VARCHAR(32)) with
        // MINIMAL TLV 2 (default=2304, slot 0 (GEOMETRY)=63) stays aligned on mypar.
        let mut geom_body = vec![11, 0, 0, 0, 0, 0, 0, 0];
        geom_body.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            5, b'g', b'n', b'o', b't', b'e', 0,
            3,
            bl::MT_LONG, bl::MT_GEOMETRY, bl::MT_VARCHAR,
            3, 4, 32, 0,
            0x06,
            2, 5, 0xFC, 0x00, 0x09, 0, 63,
        ]);
        let geom_schema = bl::TableSchema {
            names: vec!["id".into(), "g".into(), "note".into()],
            kinds: vec![
                Some((bl::MT_LONG, None)),
                Some((bl::MT_GEOMETRY, None)),
                Some((bl::MT_VARCHAR, None)),
            ],
            binaries: vec![false, false, false],
            key: vec![true, false, false],
            unsigned: vec![false, false, false],
            labels: vec![None, None, None],
            charsets: vec![
                bl::ColCharset::RawBytes,
                bl::ColCharset::RawBytes,
                bl::ColCharset::Utf8,
            ],
            cols: vec![],
        };
        let geom_layout = Layout::for_test(&["id", "g", "note"], &[], &["id"]);
        assert!(matches!(
            validate_and_plan_table_map(
                &geom_body,
                "app.gnote",
                &geom_schema,
                &geom_layout,
                true,
                &cache
            ),
            Some(Some(_))
        ));
    }

    #[test]
    fn partial_update_rows_event_39_is_not_skippable_in_mypar() {
        assert!(!bl::skippable(39));
        assert!(!bl::is_rows(39));
    }

    #[test]
    fn b335_mypar_partial_update_rows_worker_decisions() {
        let mk_ev39 = |tid: u64| -> Vec<u8> {
            let mut b = vec![0u8; 10];
            let tb = tid.to_le_bytes();
            b[..6].copy_from_slice(&tb[..6]);
            b[8..10].copy_from_slice(&2u16.to_le_bytes());
            b
        };
        let mut tx_maps = HashMap::new();
        tx_maps.insert(42u64, true); // untracked
        tx_maps.insert(99u64, false); // tracked

        // SkippingPreCut always skips (owner worker validates).
        assert!(allow_partial_update_rows_in_worker(
            TxState::SkippingPreCut,
            false,
            None,
            &mk_ev39(99),
            &tx_maps,
        ));
        // OwnedTx untracked with MySQL v2 post_header_len=10 skips.
        assert!(allow_partial_update_rows_in_worker(
            TxState::OwnedTx,
            false,
            Some(10),
            &mk_ev39(42),
            &tx_maps,
        ));
        // Fail-closed: Idle, tracked, unknown/stale, sentinel, wrong FDE len, MariaDB.
        assert!(!allow_partial_update_rows_in_worker(
            TxState::Idle,
            false,
            Some(10),
            &mk_ev39(42),
            &tx_maps,
        ));
        assert!(!allow_partial_update_rows_in_worker(
            TxState::OwnedTx,
            false,
            Some(10),
            &mk_ev39(99),
            &tx_maps,
        ));
        assert!(!allow_partial_update_rows_in_worker(
            TxState::OwnedTx,
            false,
            Some(10),
            &mk_ev39(777),
            &tx_maps,
        ));
        assert!(!allow_partial_update_rows_in_worker(
            TxState::OwnedTx,
            false,
            Some(10),
            &mk_ev39(0x00ff_ffff),
            &tx_maps,
        ));
        assert!(!allow_partial_update_rows_in_worker(
            TxState::OwnedTx,
            false,
            Some(8),
            &mk_ev39(42),
            &tx_maps,
        ));
        assert!(!allow_partial_update_rows_in_worker(
            TxState::OwnedTx,
            true,
            Some(10),
            &mk_ev39(42),
            &tx_maps,
        ));
    }

    #[test]
    fn collation_cache_failure_falls_back_to_ok_none() {
        let err_transfer = collation_cache_or_fallback(Err(
            crate::error::Error::Transfer("collation probe failed".into()),
        ));
        assert!(
            matches!(err_transfer, Ok(None)),
            "collation cache query failure in mypar must return Ok(None) fallback, not Err"
        );
        let err_input = collation_cache_or_fallback(Err(
            crate::error::Error::InvalidInput("access denied".into()),
        ));
        assert!(matches!(err_input, Ok(None)));

        let mut ok_map = HashMap::new();
        ok_map.insert(2304u32, "utf8mb4".to_string());
        let ok_res = collation_cache_or_fallback(Ok(ok_map))
            .unwrap()
            .expect("Ok probe must yield Some(cache)");
        assert_eq!(ok_res.get(&2304).map(String::as_str), Some("utf8mb4"));
    }

    #[test]
    fn b405_classify_log_pos_in_worker_aborts_non_skippable_zero_pos_and_preserves_nonzero() {
        // Non-skippable events with log_pos == 0 MUST abort my_parallel_dump:
        // TABLE_MAP (19), v1/v2 rows (23..=25, 30..=32), MariaDB compressed query/rows
        // (165..=171), QUERY (2), XID (16), MariaDB GTID (162), PARTIAL_UPDATE_ROWS (39),
        // INCIDENT (26), XA_PREPARE (38).
        let abort_on_zero: &[u8] = &[
            bl::TYPE_TABLE_MAP,
            23,
            24,
            25,
            30,
            31,
            32,
            165,
            166,
            167,
            168,
            169,
            170,
            171,
            bl::TYPE_QUERY,
            bl::TYPE_XID,
            162,
            bl::TYPE_PARTIAL_UPDATE_ROWS,
            26,
            38,
        ];
        for &ev_type in abort_on_zero {
            assert_eq!(
                classify_log_pos_in_worker(ev_type, 0),
                ZeroLogPosAction::Abort,
                "event_type={ev_type} with log_pos=0 must abort parallel dump"
            );
        }

        // Skippable MariaDB/MySQL informational/bookkeeping events with log_pos == 0 MUST skip:
        // ANNOTATE_ROWS (160), BINLOG_CHECKPOINT (161), GTID_LIST (163), START_ENCRYPTION (164).
        for &ev_type in &[160u8, 161, 163, 164] {
            assert_eq!(
                classify_log_pos_in_worker(ev_type, 0),
                ZeroLogPosAction::Skip,
                "skippable event_type={ev_type} with log_pos=0 must skip"
            );
        }

        // Any non-zero log_pos MUST Proceed unchanged (normal MySQL & legacy MariaDB fast path).
        for &ev_type in abort_on_zero.iter().chain(&[160u8, 161, 163, 164]) {
            for pos in [4u32, 1024, u32::MAX] {
                assert_eq!(
                    classify_log_pos_in_worker(ev_type, pos),
                    ZeroLogPosAction::Proceed,
                    "event_type={ev_type} with log_pos={pos} must proceed"
                );
            }
        }

        // Simulated MariaDB 11.4 transaction (ANNOTATE_ROWS=0, TABLE_MAP=0, WRITE_ROWS_V1=0, XID=2048):
        // aborts on TABLE_MAP=0 instead of silently skipping through to XID with events=0.
        let mariadb_tx = [(160u8, 0u32), (bl::TYPE_TABLE_MAP, 0), (23, 0), (bl::TYPE_XID, 2048)];
        let actions: Vec<ZeroLogPosAction> = mariadb_tx
            .iter()
            .map(|&(t, p)| classify_log_pos_in_worker(t, p))
            .collect();
        assert_eq!(
            actions,
            vec![
                ZeroLogPosAction::Skip,
                ZeroLogPosAction::Abort,
                ZeroLogPosAction::Abort,
                ZeroLogPosAction::Proceed,
            ]
        );

        // Simulated MySQL transaction (BEGIN=1000, TABLE_MAP=1060, WRITE_ROWS=1140, XID=1171):
        // every event proceeds on the fast path.
        let mysql_tx = [
            (bl::TYPE_QUERY, 1000u32),
            (bl::TYPE_TABLE_MAP, 1060),
            (30, 1140),
            (bl::TYPE_XID, 1171),
        ];
        assert!(mysql_tx
            .iter()
            .all(|&(t, p)| classify_log_pos_in_worker(t, p) == ZeroLogPosAction::Proceed));
    }

    #[test]
    fn b405_mariadb_legacy_event_pos_preflight_decisions() {
        // Older MariaDB (< 11.4): variable absent -> 0 rows -> safe to allow.
        assert!(mariadb_legacy_event_pos_allows_parallel(Ok(vec![])));
        // MariaDB 11.4+ with explicit ON / 1 -> safe to allow.
        assert!(mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "binlog_legacy_event_pos".into(),
            "ON".into(),
        )])));
        assert!(mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "BINLOG_LEGACY_EVENT_POS".into(),
            " on ".into(),
        )])));
        assert!(mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "binlog_legacy_event_pos".into(),
            "1".into(),
        )])));
        // MariaDB 11.4+ default OFF / 0 / empty / unexpected -> must fall back.
        assert!(!mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "binlog_legacy_event_pos".into(),
            "OFF".into(),
        )])));
        assert!(!mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "binlog_legacy_event_pos".into(),
            "0".into(),
        )])));
        assert!(!mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "binlog_legacy_event_pos".into(),
            "".into(),
        )])));
        assert!(!mariadb_legacy_event_pos_allows_parallel(Ok(vec![(
            "other_var".into(),
            "ON".into(),
        )])));
        // Any query / decode error -> fail closed to sequential drain.
        assert!(!mariadb_legacy_event_pos_allows_parallel(Err(
            crate::error::Error::Transfer("probe failed".into()),
        )));
    }
}
