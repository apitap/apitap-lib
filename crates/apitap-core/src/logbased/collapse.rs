//! Per-key collapse of one drained WAL window — ape-dts's RdbMerger shape,
//! adapted for one-shot set-based apply (docs/design/log_based.md).
//!
//! In: the window's row events for ONE table, in WAL order.
//! Out: `deletes` (replica-identity keys whose destination rows must go, each
//! once), `upserts` (final row images, last-write-wins), and `residue` (events that
//! cannot ride the set-based path, in original order — today that is
//! exactly the unchanged-TOAST updates, applied as column-masked UPDATEs).
//!
//! Rules that carry correctness:
//! - update = delete(old key) + upsert(new row): PK-changing updates come
//!   out right with no special case.
//! - insert-then-delete inside the window nets to DELETE (dropping it would
//!   leave a phantom row at the destination).
//! - a key seen as upsert then deleted leaves ONLY the delete; a key seen
//!   as delete then re-inserted keeps BOTH (delete phase runs first).
//! - TRUNCATE flushes everything collected so far for the table and sets
//!   the `truncate` flag — apply order is truncate → deletes → upserts.

use crate::error::{Error, Result};
use crate::logbased::window::{Layout, TableWindow};
use crate::wire::pgoutput::{Cell, Cellv, Tuple, TupleSlab};
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// A replica-identity key: the key columns' text values in key-column order.
/// NULLs are illegal in identity keys (Postgres enforces NOT NULL on them).
pub(crate) type Key = Vec<Vec<u8>>;

/// The map's key:
/// - `I64(i64)`: single-column canonical ASCII integer (or pre-extracted integer
///   PK from `BinlogRaw`), zero heap allocations.
/// - `Inline { len, buf }`: single-column key `<= 30` bytes that is not a
///   canonical ASCII integer (covers ALL binary PG PKs — `INT2`/`INT4`/`INT8`/
///   `UUID` — and short text keys with zero heap allocations, while keeping
///   `size_of::<K>() == 32`). Unused tail bytes `buf[len..30]` are always 0.
/// - `V(Key)`: multi-column keys or single-column keys `> 30` bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum K {
    I64(i64),
    Inline { len: u8, buf: [u8; 30] },
    V(Key),
}

impl K {
    #[inline]
    fn from_inline(t: &[u8]) -> Self {
        debug_assert!(t.len() <= 30);
        let mut buf = [0u8; 30];
        buf[..t.len()].copy_from_slice(t);
        K::Inline {
            len: t.len() as u8,
            buf,
        }
    }

    /// The owned column-texts form that residue ops and DeleteSet entries
    /// need; the i64/inline paths pay one small allocation, and only for a
    /// delete or a masked tail op.
    fn materialize(self) -> Key {
        match self {
            K::I64(v) => vec![itoa::Buffer::new().format(v).as_bytes().to_vec()],
            K::Inline { len, buf } => vec![buf[..len as usize].to_vec()],
            K::V(k) => k,
        }
    }
}

/// The single-int fast path's parser. Pure-byte canonical ASCII parser:
/// sound only when materialising the i64 reproduces `t` byte for byte, so
/// empty, `+7`, `007`, `-0`, whitespace, non-digits (including binary PG
/// send-format bytes), and overflow fall back immediately.
#[inline]
pub(crate) fn parse_i64_key(t: &[u8]) -> Option<i64> {
    let len = t.len();
    if len == 0 || len > 20 {
        return None;
    }
    let first = t[0];
    if first == b'0' {
        return (len == 1).then_some(0);
    }
    let (neg, digits) = if first == b'-' {
        if len == 1 || t[1] == b'0' {
            return None;
        }
        (true, &t[1..])
    } else {
        (false, t)
    };
    let mut acc: u64 = 0;
    if digits.len() <= 18 {
        for &c in digits {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            acc = acc * 10 + d as u64;
        }
    } else {
        for &c in digits {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            acc = acc.checked_mul(10)?.checked_add(d as u64)?;
        }
    }
    if neg {
        if acc == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Some(-(acc as i64))
        } else {
            None
        }
    } else if acc <= i64::MAX as u64 {
        Some(acc as i64)
    } else {
        None
    }
}

/// The keys whose destination rows must go, each once, in no particular
/// order. A set by construction: `Collapser::finish` reads it off the key map,
/// where a key can only be once. It used to be a Vec pushed at every delete, so
/// `delete 1; insert 1; delete 1` pushed key 1 twice — harmless to the SQL
/// engines, whose delete joins a key table, and fatal to BigQuery, whose MERGE
/// refuses a target row matched by two staging rows.
///
/// Keys with NO live upsert in this window (`Slot::Delete` / `Slot::Residue`)
/// are placed in the prefix `0..no_upsert_len` so insert-only ClickHouse apply
/// skips rebuilding a `HashSet` over all upserts just to exclude `Upsert{del:true}`.
#[derive(Debug, Default)]
pub(crate) struct DeleteSet {
    keys: Vec<Key>,
    no_upsert_len: usize,
}

impl DeleteSet {
    pub(crate) fn iter(&self) -> std::slice::Iter<'_, Key> {
        self.keys.iter()
    }

    /// Deletes whose key has NO live upsert in `Collapsed::upserts`.
    pub(crate) fn without_live_upserts(&self) -> std::slice::Iter<'_, Key> {
        self.keys[..self.no_upsert_len].iter()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub(crate) fn from_partitioned(keys: Vec<Key>, no_upsert_len: usize) -> Self {
        Self {
            keys,
            no_upsert_len,
        }
    }

    pub(crate) fn no_upsert_len(&self) -> usize {
        self.no_upsert_len
    }

    /// Merge disjoint key sets (e.g. from bitwise-sharded PG parallel peek),
    /// preserving the `0..no_upsert_len` prefix partition invariant.
    pub(crate) fn merge_disjoint(sets: Vec<DeleteSet>) -> DeleteSet {
        let total_no: usize = sets.iter().map(|s| s.no_upsert_len).sum();
        let total_all: usize = sets.iter().map(|s| s.keys.len()).sum();
        let mut keys = Vec::with_capacity(total_all);
        let mut tail = Vec::with_capacity(total_all.saturating_sub(total_no));
        for mut s in sets {
            let mut rest = s.keys.split_off(s.no_upsert_len);
            keys.append(&mut s.keys);
            tail.append(&mut rest);
        }
        let no_upsert_len = keys.len();
        keys.append(&mut tail);
        DeleteSet {
            keys,
            no_upsert_len,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_keys(mut keys: Vec<Key>) -> Self {
        keys.sort();
        keys.dedup();
        let n = keys.len();
        Self {
            keys,
            no_upsert_len: n,
        }
    }

    #[cfg(test)]
    pub(crate) fn sorted(&self) -> Vec<Key> {
        let mut keys = self.keys.clone();
        keys.sort();
        keys
    }
}

/// A new image's key cells that arrived unchanged-TOAST (an out-of-line key
/// the UPDATE left alone), filled from the old image: an unchanged key IS the
/// old key. Postgres logs the old key whenever an identity column is stored
/// externally, so the value is there. Both the replica collapse and the
/// changelog read a row's key through this; the changelog read `[""]` and
/// took the update for a move (deep review D7).
pub(crate) fn key_from_old(idx: &[usize], old: &Tuple, row: Tuple) -> Tuple {
    if !row.has_toast() {
        return row;
    }
    if !idx
        .iter()
        .any(|&i| matches!(row.get(i), Some(Cellv::UnchangedToast)))
    {
        return row;
    }
    let mut cells = row.to_cells();
    for &i in idx {
        if let (Some(Cell::UnchangedToast), Some(Cellv::Text(t))) = (cells.get(i), old.get(i)) {
            cells[i] = Cell::Text(bytes::Bytes::copy_from_slice(t));
        }
    }
    Tuple::from_cells(&cells)
}

/// One table's collapsed window.
#[derive(Debug, Default)]
pub(crate) struct Collapsed {
    /// Keys whose destination rows must go, each once. Order unspecified.
    /// Applied FIRST.
    pub deletes: DeleteSet,
    /// Final row images to land (one per surviving key). Applied second.
    pub upserts: Vec<Tuple>,
    /// Ordered tail for keys that touched an unchanged-TOAST update: once a
    /// key needs a masked UPDATE, every later event on that key stays in
    /// this ordered list (sticky per key — the set phases can no longer
    /// order correctly against it). Applied serially, last.
    pub residue: Vec<ResidueOp>,
    /// The source commit position of each residue op's transaction, parallel
    /// to `residue`. With the op's key it names the op whatever window it
    /// lands in, which is what the ClickHouse residue journal is keyed by.
    pub residue_at: Vec<u64>,
    /// A TRUNCATE was seen: destination truncates before applying the rest.
    pub truncate: bool,
    /// Row events consumed (for reporting).
    pub events: u64,
}

impl Collapsed {
    /// Estimated resident bytes held by this sealed collapsed window (used to
    /// track in-flight apply memory under a 256 MiB container cage).
    pub(crate) fn ram_bytes_est(&self) -> usize {
        let up: usize = self.upserts.iter().map(|t| t.frame.len() + 64).sum();
        let del = self.deletes.keys.len() * 48;
        up + del
    }

    /// Merge disjoint per-shard `Collapsed` windows (from bitwise PK sharding,
    /// where `residue` is empty and `truncate` is false) into one window.
    pub(crate) fn merge_disjoint(parts: Vec<Collapsed>) -> Collapsed {
        let total_up: usize = parts.iter().map(|p| p.upserts.len()).sum();
        let mut upserts = Vec::with_capacity(total_up);
        let mut del_sets = Vec::with_capacity(parts.len());
        let mut events = 0u64;
        for mut p in parts {
            debug_assert!(p.residue.is_empty() && !p.truncate);
            events += p.events;
            upserts.append(&mut p.upserts);
            del_sets.push(p.deletes);
        }
        Collapsed {
            deletes: DeleteSet::merge_disjoint(del_sets),
            upserts,
            residue: Vec::new(),
            residue_at: Vec::new(),
            truncate: false,
            events,
        }
    }
}

/// One serially-applied trailing operation (see `Collapsed::residue`).
#[derive(Debug, PartialEq)]
pub(crate) enum ResidueOp {
    /// Column-masked UPDATE: set only the non-`UnchangedToast` columns.
    MaskedUpdate { key: Key, row: Vec<Cell> },
    /// Full upsert of a row whose key previously went masked.
    Upsert { row: Vec<Cell> },
    /// Delete of a key that previously went masked.
    Delete { key: Key },
    /// A key-changing UPDATE whose new image is missing its TOASTed cells.
    ///
    /// This cannot be expressed as delete-old + write-new: the new image does
    /// not contain the TOASTed value, and the delete phase runs FIRST, so by
    /// the time anything could read the old row it is gone. The row is MOVED
    /// instead — one `UPDATE ... SET <pk = new>, <changed cols> WHERE <old
    /// key>` carries the untouched value across without anyone having to know
    /// what it is.
    ///
    /// Carrying both keys is what lets every destination do that: the OLTP
    /// appliers address the old key, ClickHouse reads its missing cells back
    /// from the old key before replacing the row, and `resolve.rs` folds the
    /// old key to `Gone` and the new key to the patched image.
    Rekey {
        old_key: Key,
        new_key: Key,
        row: Vec<Cell>,
    },
}

/// Where a key stands in the window. `del` says the key's PRE-window row is
/// removed in the delete phase: the first delete of the key (or of it as the
/// old identity of a key-changing update) sets it, and nothing but a TRUNCATE,
/// which empties the map, clears it again.
#[derive(Debug, Clone, Copy)]
enum Slot {
    /// Row pending upsert, at `seq` in insertion order (`u32` shrinks `Slot`
    /// from 16 B to 8 B so `(i64, Slot)` is 16 B, 3× smaller than `(K, Slot)`).
    Upsert { seq: u32, del: bool },
    /// Key pending delete only.
    Delete,
    /// Key lives in the residue tail now — all later events follow it there.
    Residue { del: bool },
}

impl Slot {
    fn del(&self) -> bool {
        match *self {
            Slot::Upsert { del, .. } | Slot::Residue { del } => del,
            Slot::Delete => true,
        }
    }
}

/// 4 MiB page size for the non-atomic `RawRowArena`. Oversized single rows
/// receive their own exact-sized page.
pub(crate) const ARENA_PAGE_BYTES: usize = 4 << 20;
/// Sentinel `plan_id` indicating a `PgoRaw` tuple body (`has_toast = false`).
pub(crate) const ARENA_PLAN_PGO: u16 = u16::MAX;

/// Compact 16-byte descriptor for a raw packed row image (`BinlogRaw` or
/// `PgoRaw`) inside `RawRowArena`. `cap >= len` allows same-key updates to
/// overwrite in place with zero heap allocation and zero atomic refcounts.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RawArenaSlot {
    pub page: u16,
    /// `pk_rel_off` for `BinlogRaw`, or `ncols` for `PgoRaw`.
    pub aux: u16,
    pub off: u32,
    pub len: u32,
    pub cap: u32,
    pub plan_id: u16,
}

/// Non-atomic paged byte arena for CDC raw row images (`BinlogRaw` and
/// `PgoRaw`). Eliminates `BytesMut::split_to` atomics, per-row `Arc::clone`,
/// and repeated `compact_slabs` full-table copies on update-heavy workloads.
#[derive(Default)]
pub(crate) struct RawRowArena {
    pages: Vec<Vec<u8>>,
    plans: Vec<Arc<crate::wire::mybinlog::BinlogRawPlan>>,
    last_plan: Option<(usize, u16)>,
    alloc_bytes: usize,
}

impl RawRowArena {
    #[inline]
    pub(crate) fn intern_plan(&mut self, plan: &Arc<crate::wire::mybinlog::BinlogRawPlan>) -> u16 {
        let ptr = Arc::as_ptr(plan) as usize;
        if let Some((lp, id)) = self.last_plan {
            if lp == ptr {
                return id;
            }
        }
        for (i, p) in self.plans.iter().enumerate() {
            if Arc::ptr_eq(p, plan) {
                let id = i as u16;
                self.last_plan = Some((ptr, id));
                return id;
            }
        }
        let id = self.plans.len();
        debug_assert!(id < ARENA_PLAN_PGO as usize);
        self.plans.push(plan.clone());
        let id = id as u16;
        self.last_plan = Some((ptr, id));
        id
    }

    #[inline]
    pub(crate) fn alloc_slot(&mut self, bytes: &[u8], aux: u16, plan_id: u16) -> RawArenaSlot {
        let len = bytes.len();
        let cap = if len >= ARENA_PAGE_BYTES {
            len
        } else {
            ((len + 31) & !15).min(ARENA_PAGE_BYTES)
        };
        let need_new_page = match self.pages.last() {
            Some(p) => p.len().saturating_add(cap) > p.capacity(),
            None => true,
        };
        if need_new_page {
            let page_cap = cap.max(ARENA_PAGE_BYTES);
            self.pages.push(Vec::with_capacity(page_cap));
        }
        let page_idx = (self.pages.len() - 1) as u16;
        let page = self.pages.last_mut().expect("page just ensured");
        let off = page.len() as u32;
        page.extend_from_slice(bytes);
        let pad = cap - len;
        if pad > 0 {
            page.resize(page.len() + pad, 0);
        }
        self.alloc_bytes += cap;
        RawArenaSlot {
            page: page_idx,
            aux,
            off,
            len: len as u32,
            cap: cap as u32,
            plan_id,
        }
    }

    /// Overwrite `slot` in place when `bytes.len() <= slot.cap`, or allocate a
    /// fresh slot with headroom when the row grew past its previous capacity.
    /// Returns `(old_len, new_len)` for `live_raw_bytes` accounting.
    #[inline]
    pub(crate) fn overwrite_or_realloc(
        &mut self,
        slot: &mut RawArenaSlot,
        bytes: &[u8],
        aux: u16,
        plan_id: u16,
    ) -> (usize, usize) {
        let old_len = slot.len as usize;
        let new_len = bytes.len();
        if new_len <= slot.cap as usize {
            let start = slot.off as usize;
            let page = &mut self.pages[slot.page as usize];
            page[start..start + new_len].copy_from_slice(bytes);
            slot.len = new_len as u32;
            slot.aux = aux;
            slot.plan_id = plan_id;
            return (old_len, new_len);
        }
        let grow_cap = if new_len >= ARENA_PAGE_BYTES {
            new_len
        } else {
            ((new_len + 63) & !31).min(ARENA_PAGE_BYTES)
        };
        let need_new_page = match self.pages.last() {
            Some(p) => p.len().saturating_add(grow_cap) > p.capacity(),
            None => true,
        };
        if need_new_page {
            let page_cap = grow_cap.max(ARENA_PAGE_BYTES);
            self.pages.push(Vec::with_capacity(page_cap));
        }
        let page_idx = (self.pages.len() - 1) as u16;
        let page = self.pages.last_mut().expect("page just ensured");
        let off = page.len() as u32;
        page.extend_from_slice(bytes);
        let pad = grow_cap - new_len;
        if pad > 0 {
            page.resize(page.len() + pad, 0);
        }
        self.alloc_bytes += grow_cap;
        *slot = RawArenaSlot {
            page: page_idx,
            aux,
            off,
            len: new_len as u32,
            cap: grow_cap as u32,
            plan_id,
        };
        (old_len, new_len)
    }

    #[inline]
    pub(crate) fn slice(&self, s: RawArenaSlot) -> &[u8] {
        let start = s.off as usize;
        &self.pages[s.page as usize][start..start + s.len as usize]
    }

    #[inline]
    pub(crate) fn plan(&self, plan_id: u16) -> &Arc<crate::wire::mybinlog::BinlogRawPlan> {
        &self.plans[plan_id as usize]
    }

    #[inline]
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.alloc_bytes
    }

    pub(crate) fn clear(&mut self) {
        self.pages.clear();
        self.plans.clear();
        self.last_plan = None;
        self.alloc_bytes = 0;
    }

    fn freeze_pages(self) -> (Vec<bytes::Bytes>, Vec<Arc<crate::wire::mybinlog::BinlogRawPlan>>) {
        let pages = self.pages.into_iter().map(bytes::Bytes::from).collect();
        (pages, self.plans)
    }
}

enum UpsertImg {
    Tuple(Tuple),
    Raw(RawArenaSlot),
}

impl UpsertImg {
    #[inline]
    fn raw_len(&self) -> usize {
        match self {
            UpsertImg::Tuple(t) => t.frame.len(),
            UpsertImg::Raw(s) => s.len as usize,
        }
    }
}

pub(crate) struct Collapser {
    /// The table's columns; its key positions are what a row is keyed by, and
    /// the sealed window carries it to the applies.
    layout: Arc<Layout>,
    /// Compact 16-byte-per-entry hash map for canonical `i64` single-integer
    /// primary keys (3× smaller than `HashMap<K, Slot>`, L3-cache resident).
    /// Disjoint from `map`: `K::I64(pk)` ALWAYS lives in `map_i64`, while
    /// `K::Inline` and `K::V` ALWAYS live in `map`.
    map_i64: HashMap<i64, Slot, foldhash::fast::RandomState>,
    /// foldhash: the keys are our own PK bytes from a database we connect
    /// to — hashDoS is not in the threat model, and SipHash was 6.5% of the
    /// capped my→ch drain's samples.
    map: HashMap<K, Slot, foldhash::fast::RandomState>,
    /// Row images by insertion order. The KEY is not stored here — an earlier
    /// version kept `(Key, Vec<Cell>)` and `finish()` threw the key away,
    /// which cost a clone per upsert for nothing.
    upserts: Vec<Option<UpsertImg>>,
    residue: Tail,
    truncate: bool,
    events: u64,
    /// Compact 256 KiB slab arena for surviving `Tuple` slices.
    slab: TupleSlab,
    /// Non-atomic 4 MiB paged byte arena for `BinlogRaw` and `PgoRaw` rows
    /// with in-place same-key overwrites.
    raw_arena: RawRowArena,
    /// Exact sum of live byte lengths across currently-live `Some(...)` entries
    /// in `self.upserts`.
    live_raw_bytes: usize,
    /// Total bytes allocated into `self.slab` since the last compaction.
    slab_alloc_bytes: usize,
    /// When `Some(2 | 4 | 8)`, `map_i64` keys represent PG binary-mode big-endian
    /// `INT2`/`INT4`/`INT8` primary keys and materialize back to big-endian bytes.
    bin_pk_width: Option<u8>,
}

/// The ordered tail and where each op came from. A field of its own so a push
/// borrows only it, inside an entry of `map`.
#[derive(Default)]
struct Tail {
    ops: Vec<ResidueOp>,
    at: Vec<u64>,
    /// The commit position of the transaction being landed (`Collapser::at`).
    pos: u64,
}

impl Tail {
    fn push(&mut self, op: ResidueOp) {
        self.ops.push(op);
        self.at.push(self.pos);
    }

    fn clear(&mut self) {
        self.ops.clear();
        self.at.clear();
    }
}

#[inline]
fn materialize_i64_key(pk: i64, bin_pk_width: Option<u8>) -> Key {
    match bin_pk_width {
        Some(2) => vec![(pk as i16).to_be_bytes().to_vec()],
        Some(4) => vec![(pk as i32).to_be_bytes().to_vec()],
        Some(8) => vec![pk.to_be_bytes().to_vec()],
        _ => K::I64(pk).materialize(),
    }
}

impl Collapser {
    pub(crate) fn new(layout: Arc<Layout>) -> Self {
        Self {
            layout,
            map_i64: HashMap::default(),
            map: HashMap::default(),
            upserts: Vec::new(),
            residue: Tail::default(),
            truncate: false,
            events: 0,
            slab: TupleSlab::default(),
            raw_arena: RawRowArena::default(),
            live_raw_bytes: 0,
            slab_alloc_bytes: 0,
            bin_pk_width: None,
        }
    }

    /// Enable the compact `map_i64` fast path for PG binary-mode single-column
    /// integer primary keys (`INT2=21`, `INT4=23`, `INT8=20`), preserving exact
    /// big-endian binary key materialization for `DeleteSet` and `ResidueOp`.
    pub(crate) fn set_binary_int_pk(&mut self, pk_oid: u32) {
        if self.layout.key_idx().len() == 1 {
            self.bin_pk_width = match pk_oid {
                21 => Some(2),
                23 => Some(4),
                20 => Some(8),
                _ => None,
            };
        }
    }

    /// Allocate a compact `BinlogRaw` tuple inside this collapser's 256 KiB slab
    /// (unpinning `MyWire` network buffers and dead `before_img` bytes).
    #[inline]
    pub(crate) fn alloc_binlog_raw(
        &mut self,
        row_bytes: &[u8],
        pk_rel_off: u16,
        plan: Arc<crate::wire::mybinlog::BinlogRawPlan>,
    ) -> Tuple {
        let frame = self.slab.alloc(row_bytes);
        self.slab_alloc_bytes += row_bytes.len();
        Tuple::from_binlog_raw(frame, 0, row_bytes.len() as u32, pk_rel_off, plan)
    }

    /// Allocate a compact `PgoRaw` tuple inside this collapser's 256 KiB slab.
    #[inline]
    pub(crate) fn alloc_pgo_raw(
        &mut self,
        body_bytes: &[u8],
        ncols: u16,
        has_toast: bool,
    ) -> Tuple {
        let frame = self.slab.alloc(body_bytes);
        self.slab_alloc_bytes += body_bytes.len();
        Tuple::from_pgo_raw(frame, 0, ncols, has_toast)
    }

    /// Intern a `BinlogRawPlan` once per table/schema into this collapser's
    /// non-atomic `RawRowArena`, returning its compact `u16` plan handle.
    #[inline]
    pub(crate) fn intern_binlog_plan(
        &mut self,
        plan: &Arc<crate::wire::mybinlog::BinlogRawPlan>,
    ) -> u16 {
        self.raw_arena.intern_plan(plan)
    }

    /// Direct non-atomic in-place raw upsert (`BinlogRaw` or `PgoRaw`) for a
    /// single-integer PK, bypassing `Tuple` and `BytesMut::split_to`.
    #[inline]
    fn upsert_raw_i64_inner(&mut self, pk: i64, bytes: &[u8], aux: u16, plan_id: u16) {
        match self.map_i64.entry(pk) {
            Entry::Occupied(mut e) => match *e.get() {
                Slot::Residue { .. } => {
                    let row = self.materialize_raw_cells(bytes, aux, plan_id);
                    self.residue.push(ResidueOp::Upsert { row });
                }
                Slot::Upsert { seq, .. } => match self.upserts[seq as usize].as_mut() {
                    Some(UpsertImg::Raw(slot)) => {
                        let (old_len, new_len) =
                            self.raw_arena.overwrite_or_realloc(slot, bytes, aux, plan_id);
                        self.live_raw_bytes =
                            self.live_raw_bytes.saturating_sub(old_len) + new_len;
                    }
                    other => {
                        let old_len = other.as_ref().map_or(0, |img| img.raw_len());
                        let slot = self.raw_arena.alloc_slot(bytes, aux, plan_id);
                        self.live_raw_bytes =
                            self.live_raw_bytes.saturating_sub(old_len) + bytes.len();
                        self.upserts[seq as usize] = Some(UpsertImg::Raw(slot));
                    }
                },
                Slot::Delete => {
                    let seq = self.upserts.len() as u32;
                    let slot = self.raw_arena.alloc_slot(bytes, aux, plan_id);
                    self.live_raw_bytes += bytes.len();
                    self.upserts.push(Some(UpsertImg::Raw(slot)));
                    e.insert(Slot::Upsert { seq, del: true });
                }
            },
            Entry::Vacant(e) => {
                let seq = self.upserts.len() as u32;
                let slot = self.raw_arena.alloc_slot(bytes, aux, plan_id);
                self.live_raw_bytes += bytes.len();
                self.upserts.push(Some(UpsertImg::Raw(slot)));
                e.insert(Slot::Upsert { seq, del: false });
            }
        }
        self.maybe_compact_slabs();
    }

    #[cold]
    fn materialize_raw_cells(&self, bytes: &[u8], aux: u16, plan_id: u16) -> Vec<Cell> {
        let frame = bytes::Bytes::copy_from_slice(bytes);
        let t = if plan_id == ARENA_PLAN_PGO {
            Tuple::from_pgo_raw(frame, 0, aux, false)
        } else {
            let plan = self.raw_arena.plan(plan_id).clone();
            Tuple::from_binlog_raw(frame, 0, bytes.len() as u32, aux, plan)
        };
        t.to_cells()
    }

    #[inline]
    pub(crate) fn upsert_binlog_raw_i64(
        &mut self,
        pk: i64,
        row_bytes: &[u8],
        pk_rel_off: u16,
        plan_id: u16,
    ) {
        self.events += 1;
        self.upsert_raw_i64_inner(pk, row_bytes, pk_rel_off, plan_id);
    }

    #[inline]
    pub(crate) fn rekey_binlog_raw_i64(
        &mut self,
        old_pk: i64,
        new_pk: i64,
        row_bytes: &[u8],
        pk_rel_off: u16,
        plan_id: u16,
    ) {
        self.events += 1;
        self.put_delete_i64(old_pk);
        self.upsert_raw_i64_inner(new_pk, row_bytes, pk_rel_off, plan_id);
    }

    #[inline]
    pub(crate) fn upsert_pgo_raw_i64(&mut self, pk: i64, body_bytes: &[u8], ncols: u16) {
        self.events += 1;
        self.upsert_raw_i64_inner(pk, body_bytes, ncols, ARENA_PLAN_PGO);
    }

    #[inline]
    pub(crate) fn rekey_pgo_raw_i64(
        &mut self,
        old_pk: i64,
        new_pk: i64,
        body_bytes: &[u8],
        ncols: u16,
    ) {
        self.events += 1;
        self.put_delete_i64(old_pk);
        self.upsert_raw_i64_inner(new_pk, body_bytes, ncols, ARENA_PLAN_PGO);
    }

    #[inline]
    pub(crate) fn raw_arena_allocated_bytes(&self) -> usize {
        self.raw_arena.allocated_bytes()
    }

    /// Compact all surviving `upserts` into fresh slabs/arena pages so dead
    /// overwritten or deleted bytes are freed immediately.
    pub(crate) fn compact_slabs(&mut self) {
        let mut fresh_slab = TupleSlab::default();
        let mut fresh_arena = RawRowArena {
            pages: Vec::new(),
            plans: self.raw_arena.plans.clone(),
            last_plan: None,
            alloc_bytes: 0,
        };
        let mut live = 0usize;
        let mut slab_live = 0usize;
        for slot in &mut self.upserts {
            match slot {
                Some(UpsertImg::Tuple(t)) => {
                    let n = t.repack_into(&mut fresh_slab);
                    live += n;
                    slab_live += n;
                }
                Some(UpsertImg::Raw(s)) => {
                    let bytes = self.raw_arena.slice(*s);
                    let repacked = fresh_arena.alloc_slot(bytes, s.aux, s.plan_id);
                    live += repacked.len as usize;
                    *s = repacked;
                }
                None => {}
            }
        }
        self.slab = fresh_slab;
        self.raw_arena = fresh_arena;
        self.live_raw_bytes = live;
        self.slab_alloc_bytes = slab_live;
    }

    #[inline]
    fn maybe_compact_slabs(&mut self) {
        const SLAB_SLACK_CAP: usize = 32 << 20;
        let total_alloc = self.slab_alloc_bytes + self.raw_arena.allocated_bytes();
        if total_alloc > self.live_raw_bytes.saturating_add(SLAB_SLACK_CAP) {
            self.compact_slabs();
        }
    }

    /// Estimated live resident bytes held by this collapser (slabs + raw arena
    /// + hash maps + upsert slot vector). Bounded under arbitrary overwrites.
    #[inline]
    pub(crate) fn live_ram_bytes(&self) -> usize {
        (self.slab_alloc_bytes + self.raw_arena.allocated_bytes()).max(self.live_raw_bytes)
            + self.map_i64.capacity() * 17
            + self.map.capacity() * 48
            + self.upserts.capacity() * std::mem::size_of::<Option<UpsertImg>>()
    }

    /// The commit position of the transaction whose ops come next. Both CDC
    /// lanes land a transaction only at its commit, so the position is known
    /// before its first op.
    pub(crate) fn at(&mut self, pos: u64) {
        self.residue.pos = pos;
    }

    /// Pre-size the general key map and upsert arena on the first non-trivial
    /// batch of a window to avoid repeated `reserve_rehash` passes.
    #[inline]
    pub(crate) fn reserve_hint(&mut self, n: usize) {
        if self.map.is_empty() && self.map_i64.is_empty() && n >= 64 {
            let cap = n.min(65_536);
            self.upserts.reserve(cap);
            if self.layout.key_idx().len() == 1 {
                self.map_i64.reserve(cap);
            } else {
                self.map.reserve(cap);
            }
        }
    }

    /// Pre-size the compact `i64` key map up to `262_144` entries (~4.2 MiB)
    /// for single-integer-PK MySQL binlog windows so 200K–300K key tables do
    /// zero rehashes.
    #[inline]
    pub(crate) fn reserve_hint_i64(&mut self, n: usize) {
        if self.map_i64.is_empty() && n >= 64 {
            let cap = n.min(262_144);
            self.map_i64.reserve(cap);
            self.upserts.reserve(cap);
        }
    }

    #[inline]
    fn slot_of(&self, k: &K) -> Option<Slot> {
        match k {
            K::I64(pk) => self.map_i64.get(pk).copied(),
            other => self.map.get(other).copied(),
        }
    }

    #[inline]
    fn set_slot(&mut self, k: K, s: Slot) {
        match k {
            K::I64(pk) => {
                self.map_i64.insert(pk, s);
            }
            other => {
                self.map.insert(other, s);
            }
        }
    }

    /// Direct non-TOAST single-integer-PK upsert (`Insert` or same-key `Update`)
    /// bypassing `key_of_row`, `fast_pk_i64`, and `has_toast`.
    #[inline]
    fn upsert_i64_inner(&mut self, pk: i64, row: Tuple) {
        match self.map_i64.entry(pk) {
            Entry::Occupied(mut e) => match *e.get() {
                Slot::Residue { .. } => self.residue.push(ResidueOp::Upsert {
                    row: row.to_cells(),
                }),
                Slot::Upsert { seq, .. } => {
                    let new_len = row.frame.len();
                    if let Some(old) = self.upserts[seq as usize].replace(UpsertImg::Tuple(row)) {
                        self.live_raw_bytes = self.live_raw_bytes.saturating_sub(old.raw_len());
                    }
                    self.live_raw_bytes += new_len;
                }
                Slot::Delete => {
                    let seq = self.upserts.len() as u32;
                    self.live_raw_bytes += row.frame.len();
                    self.upserts.push(Some(UpsertImg::Tuple(row)));
                    e.insert(Slot::Upsert { seq, del: true });
                }
            },
            Entry::Vacant(e) => {
                let seq = self.upserts.len() as u32;
                self.live_raw_bytes += row.frame.len();
                self.upserts.push(Some(UpsertImg::Tuple(row)));
                e.insert(Slot::Upsert { seq, del: false });
            }
        }
        self.maybe_compact_slabs();
    }

    #[inline]
    fn put_delete_i64(&mut self, pk: i64) {
        let bin_w = self.bin_pk_width;
        match self.map_i64.entry(pk) {
            Entry::Occupied(mut e) => match *e.get() {
                Slot::Residue { .. } => {
                    let key = materialize_i64_key(pk, bin_w);
                    self.residue.push(ResidueOp::Delete { key });
                }
                Slot::Upsert { seq, .. } => {
                    if let Some(old) = self.upserts[seq as usize].take() {
                        self.live_raw_bytes = self.live_raw_bytes.saturating_sub(old.raw_len());
                    }
                    e.insert(Slot::Delete);
                }
                Slot::Delete => {}
            },
            Entry::Vacant(e) => {
                e.insert(Slot::Delete);
            }
        }
        self.maybe_compact_slabs();
    }

    #[inline]
    pub(crate) fn insert_i64(&mut self, pk: i64, row: Tuple) {
        self.events += 1;
        self.upsert_i64_inner(pk, row);
    }

    #[inline]
    pub(crate) fn update_same_i64(&mut self, pk: i64, row: Tuple) {
        self.events += 1;
        self.upsert_i64_inner(pk, row);
    }

    #[inline]
    pub(crate) fn rekey_i64(&mut self, old_pk: i64, new_pk: i64, row: Tuple) {
        self.events += 1;
        self.put_delete_i64(old_pk);
        self.upsert_i64_inner(new_pk, row);
    }

    #[inline]
    pub(crate) fn delete_i64(&mut self, pk: i64) {
        self.events += 1;
        self.put_delete_i64(pk);
    }

    /// Key of a FULL row tuple (new image) — from the key column indices.
    /// Single-int identities take `K::I64`, and any other single-column key
    /// `<= 30` bytes (binary PG `INT2`/`INT4`/`INT8`/`UUID`, short text) takes
    /// `K::Inline` with zero heap allocations.
    fn key_of_row(&self, row: &Tuple) -> Result<K> {
        let idx = self.layout.key_idx();
        if idx.len() == 1 {
            if let Some(v) = row.fast_pk_i64() {
                return Ok(K::I64(v));
            }
            if let Some(Cellv::Text(t)) = row.get(idx[0]) {
                if let Some(w) = self.bin_pk_width {
                    match (w, t.len()) {
                        (2, 2) => {
                            return Ok(K::I64(i16::from_be_bytes([t[0], t[1]]) as i64));
                        }
                        (4, 4) => {
                            return Ok(K::I64(
                                i32::from_be_bytes([t[0], t[1], t[2], t[3]]) as i64
                            ));
                        }
                        (8, 8) => {
                            return Ok(K::I64(i64::from_be_bytes([
                                t[0], t[1], t[2], t[3], t[4], t[5], t[6], t[7],
                            ])));
                        }
                        _ => {}
                    }
                } else if let Some(v) = parse_i64_key(t) {
                    return Ok(K::I64(v));
                }
                if t.len() <= 30 {
                    return Ok(K::from_inline(t));
                }
            }
        }
        idx.iter()
            .map(|&i| match row.get(i) {
                // Key stays owned (`Vec<Vec<u8>>`) on purpose: a Bytes key
                // would pin the whole frame it was carved from, and a
                // delete-only key under REPLICA IDENTITY FULL would then hold
                // a full old row image alive for the window instead of ~8
                // bytes. Copying the key columns keeps window memory bounded
                // by what the 256 MB tier budgets for.
                Some(Cellv::Text(t)) => Ok(t.to_vec()),
                Some(Cellv::Null) | None => Err(Error::Transfer(
                    "log_based: NULL/missing replica-identity key column in row \
                     image — is REPLICA IDENTITY sane on the source table?"
                        .into(),
                )),
                Some(Cellv::UnchangedToast) => Err(Error::Transfer(
                    "log_based: replica-identity key column arrived as \
                     unchanged-TOAST — unsupported layout"
                        .into(),
                )),
            })
            .collect::<Result<Key>>()
            .map(K::V)
    }

    /// A new image whose key column arrived as unchanged-TOAST (a wide key
    /// stored out of line, left as it was) takes the key from the OLD image,
    /// which Postgres logs whenever the key is external. The key was refused
    /// as an "unsupported layout" on every rerun, wedging the lane (P2). The
    /// rare path rebuilds the tuple; the common one returns it untouched.
    fn key_from_old(&self, old: &Tuple, row: Tuple) -> Tuple {
        key_from_old(self.layout.key_idx(), old, row)
    }

    /// Key of an OLD image. `K` images carry ONLY key columns as Text, with
    /// non-key columns Null; `O` (FULL) images carry everything — either
    /// way the key columns are at the same indices.
    fn key_of_old(&self, old: &Tuple) -> Result<K> {
        self.key_of_row(old)
    }

    pub(crate) fn insert(&mut self, row: Tuple) -> Result<()> {
        self.events += 1;
        let key = self.key_of_row(&row)?;
        if let K::I64(pk) = key {
            self.upsert_i64_inner(pk, row);
            return Ok(());
        }
        // ONE map operation per event. The old shape did a residue pre-check
        // get, then put_upsert's own get, then an insert — three hash+probe
        // walks of a Vec<Vec<u8>> key for every change.
        match self.map.entry(key) {
            Entry::Occupied(mut e) => match *e.get() {
                Slot::Residue { .. } => self.residue.push(ResidueOp::Upsert {
                    row: row.to_cells(),
                }),
                Slot::Upsert { seq, .. } => {
                    // Last write wins in place.
                    let new_len = row.frame.len();
                    if let Some(old) = self.upserts[seq as usize].replace(UpsertImg::Tuple(row)) {
                        self.live_raw_bytes = self.live_raw_bytes.saturating_sub(old.raw_len());
                    }
                    self.live_raw_bytes += new_len;
                }
                Slot::Delete => {
                    // (delete then re-insert keeps both: delete phase first.)
                    let seq = self.upserts.len() as u32;
                    self.live_raw_bytes += row.frame.len();
                    self.upserts.push(Some(UpsertImg::Tuple(row)));
                    e.insert(Slot::Upsert { seq, del: true });
                }
            },
            Entry::Vacant(e) => {
                let seq = self.upserts.len() as u32;
                self.live_raw_bytes += row.frame.len();
                self.upserts.push(Some(UpsertImg::Tuple(row)));
                e.insert(Slot::Upsert { seq, del: false });
            }
        }
        Ok(())
    }

    pub(crate) fn update(&mut self, old: Option<&Tuple>, row: Tuple) -> Result<()> {
        self.update_image(old, false, row)
    }

    /// `old_full`: the old image is the whole row (REPLICA IDENTITY FULL),
    /// not the key alone — which lets a key-changing update tell WHICH row
    /// left its old key (see the deferred-duplicate case below).
    pub(crate) fn update_image(
        &mut self,
        old: Option<&Tuple>,
        old_full: bool,
        row: Tuple,
    ) -> Result<()> {
        self.events += 1;
        let row = match old {
            Some(o) => self.key_from_old(o, row),
            None => row,
        };
        let new_key = self.key_of_row(&row)?;
        let toast = row.has_toast();
        if let Some(old) = old {
            let old_key = self.key_of_old(old)?;
            if old_key != new_key {
                if toast {
                    // Identity changed AND the new image is masked. Deleting
                    // the old row and writing the new one loses the TOASTed
                    // value: the write has no value to carry, and the delete
                    // phase has already run by the time anything could read it
                    // back. Before this existed, the pair became
                    // delete(old) + MaskedUpdate(new) — an UPDATE against a key
                    // that had never existed at the destination, which matched
                    // zero rows on Postgres and MySQL and made the row vanish
                    // while the run reported success.
                    //
                    // Move the row instead. Both keys go sticky: the new one
                    // for the usual reason, and the OLD one so that a later
                    // INSERT reusing that key lands in the ordered tail AFTER
                    // this move rather than in the set phase before it — where
                    // this UPDATE would pick it up and move the wrong row.
                    let bin_w = self.bin_pk_width;
                    let mat = |k: K| match k {
                        K::I64(pk) => materialize_i64_key(pk, bin_w),
                        other => other.materialize(),
                    };
                    self.residue.push(ResidueOp::Rekey {
                        old_key: mat(old_key.clone()),
                        new_key: mat(new_key.clone()),
                        row: row.to_cells(),
                    });
                    // A set-phase upsert already queued for the old key stays
                    // queued: it lands first, and the move then carries it to
                    // the new key with its real TOAST value. That is the
                    // insert-then-rekey case, and it is correct.
                    //
                    // Each key keeps its pending delete: after `delete 9;
                    // insert 9`, a move onto 9 still has to clear 9's
                    // pre-window row before the tail runs.
                    let d_old = self.slot_of(&old_key).is_some_and(|s| s.del());
                    let d_new = self.slot_of(&new_key).is_some_and(|s| s.del());
                    self.set_slot(old_key, Slot::Residue { del: d_old });
                    self.set_slot(new_key, Slot::Residue { del: d_new });
                    return Ok(());
                }
                // Identity changed: the old row must die — but WHICH row?
                // Postgres checks a non-deferrable key per row, so the row at
                // the old key is the one this window last wrote there (a chain:
                // 1→2 then 2→3 nets to the upsert moving on). A DEFERRABLE key
                // allows two rows at one key until the statement ends:
                // `SET id = 3 - id` sends 1→2 then 2→1, and the second
                // "old key 2" is the PRE-window row 2, not the r1 just moved
                // there — nulling the upsert lost r1 (MASTER review M-56,
                // reproduced). A deferrable key cannot be a replica identity,
                // so such a table runs REPLICA IDENTITY FULL and its old image
                // is the whole row: when it differs from the upsert, the
                // upsert stays and the pre-window row is the one deleted.
                let other_row = old_full
                    && match self.slot_of(&old_key) {
                        Some(Slot::Upsert { seq, .. }) => match self.upserts[seq as usize].as_ref()
                        {
                            Some(UpsertImg::Tuple(up)) => !up.views().eq(old.views()),
                            Some(UpsertImg::Raw(s)) => {
                                let bytes = self.raw_arena.slice(*s);
                                let cells = self.materialize_raw_cells(bytes, s.aux, s.plan_id);
                                cells != old.to_cells()
                            }
                            None => false,
                        },
                        _ => false,
                    };
                if other_row {
                    if let Some(Slot::Upsert { seq, .. }) = self.slot_of(&old_key) {
                        self.set_slot(old_key, Slot::Upsert { seq, del: true });
                    }
                } else {
                    self.put_delete(old_key);
                }
            }
        }
        if let K::I64(pk) = new_key {
            if !toast {
                self.upsert_i64_inner(pk, row);
                return Ok(());
            }
            let bin_w = self.bin_pk_width;
            match self.map_i64.entry(pk) {
                Entry::Occupied(mut e) => match *e.get() {
                    Slot::Residue { .. } => {
                        let key = materialize_i64_key(pk, bin_w);
                        self.residue.push(ResidueOp::MaskedUpdate {
                            key,
                            row: row.to_cells(),
                        });
                    }
                    slot => {
                        let key = materialize_i64_key(pk, bin_w);
                        self.residue.push(ResidueOp::MaskedUpdate {
                            key,
                            row: row.to_cells(),
                        });
                        e.insert(Slot::Residue { del: slot.del() });
                    }
                },
                Entry::Vacant(e) => {
                    let key = materialize_i64_key(pk, bin_w);
                    self.residue.push(ResidueOp::MaskedUpdate {
                        key,
                        row: row.to_cells(),
                    });
                    e.insert(Slot::Residue { del: false });
                }
            }
            return Ok(());
        }
        match self.map.entry(new_key) {
            Entry::Occupied(mut e) => match *e.get() {
                Slot::Residue { .. } => {
                    // Sticky: later events on a residue key stay in the
                    // ordered tail. The key is only cloned on the masked
                    // path, where the op itself must carry it.
                    if toast {
                        let key = e.key().clone().materialize();
                        self.residue.push(ResidueOp::MaskedUpdate {
                            key,
                            row: row.to_cells(),
                        });
                    } else {
                        self.residue.push(ResidueOp::Upsert {
                            row: row.to_cells(),
                        });
                    }
                }
                Slot::Upsert { seq, .. } if !toast => {
                    let new_len = row.frame.len();
                    if let Some(old) = self.upserts[seq as usize].replace(UpsertImg::Tuple(row)) {
                        self.live_raw_bytes = self.live_raw_bytes.saturating_sub(old.raw_len());
                    }
                    self.live_raw_bytes += new_len;
                }
                Slot::Delete if !toast => {
                    let seq = self.upserts.len() as u32;
                    self.live_raw_bytes += row.frame.len();
                    self.upserts.push(Some(UpsertImg::Tuple(row)));
                    e.insert(Slot::Upsert { seq, del: true });
                }
                slot => {
                    // Masked TOAST update on a non-residue key: the missing
                    // values would overwrite real data on the fat path, so the
                    // key goes sticky. A pending SET-phase upsert stays where
                    // it is (phases run before the tail — correct order), and
                    // so does a pending delete.
                    let key = e.key().clone().materialize();
                    self.residue.push(ResidueOp::MaskedUpdate {
                        key,
                        row: row.to_cells(),
                    });
                    e.insert(Slot::Residue { del: slot.del() });
                }
            },
            Entry::Vacant(e) => {
                if toast {
                    let key = e.key().clone().materialize();
                    self.residue.push(ResidueOp::MaskedUpdate {
                        key,
                        row: row.to_cells(),
                    });
                    e.insert(Slot::Residue { del: false });
                } else {
                    let seq = self.upserts.len() as u32;
                    self.live_raw_bytes += row.frame.len();
                    self.upserts.push(Some(UpsertImg::Tuple(row)));
                    e.insert(Slot::Upsert { seq, del: false });
                }
            }
        }
        Ok(())
    }

    pub(crate) fn delete(&mut self, old: &Tuple) -> Result<()> {
        self.events += 1;
        let key = self.key_of_old(old)?;
        self.put_delete(key);
        Ok(())
    }

    pub(crate) fn truncate(&mut self) {
        self.events += 1;
        // Everything staged so far is moot — the destination table restarts
        // empty at this point in the sequence.
        self.map_i64.clear();
        self.map.clear();
        self.upserts.clear();
        self.residue.clear();
        self.slab = TupleSlab::default();
        self.raw_arena.clear();
        self.live_raw_bytes = 0;
        self.slab_alloc_bytes = 0;
        self.truncate = true;
    }

    /// A delete, and the old-identity kill on a PK-changing update.
    /// Entry-shaped like the rest; a residue-slotted key follows the ordered
    /// tail.
    fn put_delete(&mut self, key: K) {
        if let K::I64(pk) = key {
            self.put_delete_i64(pk);
            return;
        }
        match self.map.entry(key) {
            Entry::Occupied(mut e) => match *e.get() {
                Slot::Residue { .. } => {
                    let key = e.key().clone().materialize();
                    self.residue.push(ResidueOp::Delete { key });
                }
                Slot::Upsert { seq, .. } => {
                    // insert-then-delete nets to delete-only.
                    if let Some(old) = self.upserts[seq as usize].take() {
                        self.live_raw_bytes = self.live_raw_bytes.saturating_sub(old.raw_len());
                    }
                    e.insert(Slot::Delete);
                }
                Slot::Delete => {}
            },
            Entry::Vacant(e) => {
                e.insert(Slot::Delete);
            }
        }
    }

    /// The window this collapser accumulated, with the layout it was keyed by.
    pub(crate) fn seal(self, table: &str) -> Result<TableWindow<Collapsed>> {
        let layout = self.layout.clone();
        TableWindow::seal(table, layout, self.finish())
    }

    /// Consume this collapser and return the collapsed body (used by parallel
    /// shard merge before sealing the combined `TableWindow<Collapsed>`).
    pub(crate) fn into_collapsed(self) -> Collapsed {
        self.finish()
    }

    fn finish(self) -> Collapsed {
        // One pass over the key maps at the window's end: no per-event cost,
        // and each deleted key moves out instead of being cloned at its delete.
        // Partition deletes without a live upsert into the prefix so insert-only
        // ClickHouse applies them directly without building a HashSet over upserts.
        let bin_w = self.bin_pk_width;
        let mut no_upsert = Vec::new();
        let mut with_upsert = Vec::new();
        for (pk, s) in self.map_i64 {
            match s {
                Slot::Delete | Slot::Residue { del: true } => {
                    no_upsert.push(materialize_i64_key(pk, bin_w));
                }
                Slot::Upsert { del: true, .. } => {
                    with_upsert.push(materialize_i64_key(pk, bin_w));
                }
                _ => {}
            }
        }
        for (k, s) in self.map {
            match s {
                Slot::Delete | Slot::Residue { del: true } => no_upsert.push(k.materialize()),
                Slot::Upsert { del: true, .. } => with_upsert.push(k.materialize()),
                _ => {}
            }
        }
        let no_upsert_len = no_upsert.len();
        no_upsert.extend(with_upsert);
        let deletes = DeleteSet {
            keys: no_upsert,
            no_upsert_len,
        };
        let live = self.upserts.iter().filter(|u| u.is_some()).count();
        let (frozen_pages, plans) = self.raw_arena.freeze_pages();
        let mut upserts = Vec::with_capacity(live);
        for u in self.upserts.into_iter().flatten() {
            match u {
                UpsertImg::Tuple(t) => upserts.push(t),
                UpsertImg::Raw(s) => {
                    let frame = frozen_pages[s.page as usize]
                        .slice(s.off as usize..(s.off + s.len) as usize);
                    if s.plan_id == ARENA_PLAN_PGO {
                        upserts.push(Tuple::from_pgo_raw(frame, 0, s.aux, false));
                    } else {
                        upserts.push(Tuple::from_binlog_raw(
                            frame,
                            0,
                            s.len,
                            s.aux,
                            plans[s.plan_id as usize].clone(),
                        ));
                    }
                }
            }
        }
        Collapsed {
            deletes,
            upserts,
            residue: self.residue.ops,
            residue_at: self.residue.at,
            truncate: self.truncate,
            events: self.events,
        }
    }
}

/// M-56: a deferred-key swap (`SET id = 3 - id`) under REPLICA IDENTITY FULL
/// keeps both rows; the same key chain with key-only old images still nets
/// to the moved row alone.
#[test]
fn a_deferred_key_swap_keeps_both_rows_and_a_chain_still_moves() {
    let t = |s: &str| Cell::Text(bytes::Bytes::from(s.to_string()));
    let row = |id: &str, v: &str| Tuple::from_cells(&[t(id), t(v)]);
    let l = Layout::for_test(&["id", "v"], &[], &["id"]);

    // Swap: pre-window 1:r1, 2:r2. WAL: (old 1:r1) → 2:r1, (old 2:r2) → 1:r2.
    let mut c = Collapser::new(l.clone());
    c.update_image(Some(&row("1", "r1")), true, row("2", "r1"))
        .unwrap();
    c.update_image(Some(&row("2", "r2")), true, row("1", "r2"))
        .unwrap();
    let w = c.finish();
    let mut ups: Vec<String> = w
        .upserts
        .iter()
        .map(|r| {
            r.views()
                .map(|v| format!("{v:?}"))
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    ups.sort();
    assert_eq!(ups.len(), 2, "both rows survive the swap: {ups:?}");
    assert_eq!(
        w.deletes.iter().count(),
        2,
        "both pre-window rows are replaced"
    );

    // Chain with key-only old images (non-deferrable key): 1→2, 2→3 nets to
    // the row at 3 alone.
    let key_only = |id: &str| Tuple::from_cells(&[t(id), Cell::Null]);
    let mut c = Collapser::new(l);
    c.update_image(Some(&key_only("1")), false, row("2", "r1"))
        .unwrap();
    c.update_image(Some(&key_only("2")), false, row("3", "r1"))
        .unwrap();
    let w = c.finish();
    assert_eq!(w.upserts.len(), 1, "the chain lands one row");
}

/// The single-int fast path (L3): canonical integer text parses; anything
/// whose i64 round-trip differs — `+7`, leading zeros, whitespace, junk,
/// overflow — falls back, because materialising must be byte-exact.
#[test]
fn only_canonical_integer_text_takes_the_u64_path() {
    assert_eq!(parse_i64_key(b"42"), Some(42));
    assert_eq!(parse_i64_key(b"-7"), Some(-7));
    assert_eq!(parse_i64_key(b"0"), Some(0));
    assert_eq!(parse_i64_key(b"-0"), None);
    assert_eq!(parse_i64_key(b"-"), None);
    assert_eq!(parse_i64_key(b""), None);
    assert_eq!(parse_i64_key(b"+7"), None);
    assert_eq!(parse_i64_key(b"007"), None);
    assert_eq!(parse_i64_key(b"-07"), None);
    assert_eq!(parse_i64_key(b" 42"), None);
    assert_eq!(parse_i64_key(b"junk"), None);
    assert_eq!(parse_i64_key(b"9223372036854775807"), Some(i64::MAX));
    assert_eq!(parse_i64_key(b"-9223372036854775808"), Some(i64::MIN));
    assert_eq!(parse_i64_key(b"9223372036854775808"), None);
    assert_eq!(parse_i64_key(b"-9223372036854775809"), None);
    assert_eq!(parse_i64_key(b"99999999999999999999"), None);
    assert_eq!(parse_i64_key(&[0x00, 0x00, 0x00, 0x2A]), None);
    assert_eq!(parse_i64_key(&[0x80, 0xFF, 0x00, 0x01]), None);
    assert_eq!(K::I64(42).materialize(), vec![b"42".to_vec()]);
    assert_eq!(K::I64(-7).materialize(), vec![b"-7".to_vec()]);
    // Binary PG int4/int8/uuid keys ride K::Inline with zero heap allocation
    // and materialize byte-for-byte identically.
    assert_eq!(std::mem::size_of::<K>(), 32);
    let bin_pk = [0x00, 0x00, 0x01, 0x00, 0xFF, 0xFE, 0x00, 0x07];
    let k1 = K::from_inline(&bin_pk);
    let k2 = K::from_inline(&bin_pk);
    assert_eq!(k1, k2);
    assert_eq!(k1.materialize(), vec![bin_pk.to_vec()]);
}

/// Random windows for the property tests here and in `resolve.rs`: any mix of
/// these events on a handful of keys. Not source-consistent on purpose (an
/// insert may hit a live key): the collapser assumes nothing about its input,
/// so neither do its tests.
#[cfg(test)]
pub(crate) mod gen {
    use super::*;

    /// xorshift64*: deterministic, so a failing sequence reproduces.
    pub(crate) struct Rng(pub(crate) u64);

    impl Rng {
        pub(crate) fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 33) % n
        }
    }

    #[derive(Debug, Clone, Copy)]
    pub(crate) enum Ev {
        Insert(u8),
        /// A full new image, no old one (REPLICA IDENTITY DEFAULT, key kept).
        Update(u8),
        /// The same with the TOASTed column unchanged.
        Masked(u8),
        Delete(u8),
        /// A key-changing update (`from == to` is an update with an old image).
        Rekey {
            from: u8,
            to: u8,
            toast: bool,
        },
        Truncate,
    }

    pub(crate) fn events(rng: &mut Rng, keys: u64, len: usize) -> Vec<Ev> {
        (0..len)
            .map(|_| {
                let k = rng.below(keys) as u8;
                match rng.below(100) {
                    0..=19 => Ev::Insert(k),
                    20..=34 => Ev::Update(k),
                    35..=54 => Ev::Masked(k),
                    55..=74 => Ev::Delete(k),
                    75..=97 => Ev::Rekey {
                        from: k,
                        to: rng.below(keys) as u8,
                        toast: rng.below(2) == 0,
                    },
                    _ => Ev::Truncate,
                }
            })
            .collect()
    }

    fn text(s: &str) -> Cell {
        Cell::Text(bytes::Bytes::copy_from_slice(s.as_bytes()))
    }

    /// The `(id, v, big)` table `feed` writes, keyed on `id`.
    pub(crate) fn layout() -> Arc<Layout> {
        Layout::for_test(&["id", "v", "big"], &[], &["id"])
    }

    /// The key column's text for key `k`, as `Key` spells it.
    pub(crate) fn key(k: u8) -> Key {
        vec![k.to_string().into_bytes()]
    }

    /// Feed `evs` to a collapser keyed on column 0 of `(id, v, big)`; `v`
    /// carries the event's ordinal, so every image is distinguishable.
    pub(crate) fn feed(c: &mut Collapser, evs: &[Ev]) {
        for (i, ev) in evs.iter().enumerate() {
            let v = text(&format!("v{i}"));
            let full = |k: u8| Tuple::from_cells(&[text(&k.to_string()), v.clone(), text("big")]);
            let masked =
                |k: u8| Tuple::from_cells(&[text(&k.to_string()), v.clone(), Cell::UnchangedToast]);
            let old = |k: u8| Tuple::from_cells(&[text(&k.to_string()), Cell::Null, Cell::Null]);
            match *ev {
                Ev::Insert(k) => c.insert(full(k)),
                Ev::Update(k) => c.update(None, full(k)),
                Ev::Masked(k) => c.update(None, masked(k)),
                Ev::Delete(k) => c.delete(&old(k)),
                Ev::Rekey { from, to, toast } => {
                    c.update(Some(&old(from)), if toast { masked(to) } else { full(to) })
                }
                Ev::Truncate => {
                    c.truncate();
                    Ok(())
                }
            }
            .expect("a well-formed event");
        }
    }
}

/// For each residue op, whether a LATER op in the same window takes the row
/// away from the key it has to find (a masked update's key, a move's new
/// key): deletes it, or moves it on. Such an op finding no row has lost
/// nothing: the window removes that row from there anyway. The OLTP appliers
/// refuse a masked update that matches no row, and a re-applied part of a
/// window (a group straddling a member's floor) holding "masked update k,
/// then delete k" met a row already deleted and was refused on every rerun
/// (deep review D12). "Masked update k, move k -> j" and a chain "move k ->
/// j, move j -> m" were refused the same way (deep review 2, N3).
pub(crate) fn deleted_later(residue: &[ResidueOp]) -> Vec<bool> {
    let mut out = vec![false; residue.len()];
    let mut gone: HashSet<&Key> = HashSet::new();
    for (i, op) in residue.iter().enumerate().rev() {
        match op {
            ResidueOp::MaskedUpdate { key, .. } => out[i] = gone.contains(key),
            ResidueOp::Rekey {
                old_key, new_key, ..
            } => {
                out[i] = gone.contains(new_key);
                // The row leaves `old_key` here, for every op before this one.
                gone.insert(old_key);
            }
            ResidueOp::Delete { key } => {
                gone.insert(key);
            }
            ResidueOp::Upsert { .. } => {}
        }
    }
    out
}

#[cfg(test)]
mod deleted_later_tests {
    use super::{deleted_later, ResidueOp};

    #[test]
    fn only_an_op_whose_key_a_later_op_deletes_is_moot() {
        let k = |v: &str| vec![v.as_bytes().to_vec()];
        let ops = vec![
            ResidueOp::MaskedUpdate {
                key: k("a"),
                row: vec![],
            },
            ResidueOp::MaskedUpdate {
                key: k("b"),
                row: vec![],
            },
            ResidueOp::Delete { key: k("a") },
            ResidueOp::Rekey {
                old_key: k("c"),
                new_key: k("d"),
                row: vec![],
            },
            ResidueOp::Delete { key: k("d") },
            ResidueOp::MaskedUpdate {
                key: k("a"),
                row: vec![],
            },
        ];
        // a: deleted after op 0; the masked update AFTER the delete is not moot.
        assert_eq!(
            deleted_later(&ops),
            vec![true, false, false, true, false, false]
        );
    }

    /// N3: a later move away from a key takes the row from it too.
    #[test]
    fn a_later_move_away_makes_an_earlier_op_moot() {
        let k = |v: &str| vec![v.as_bytes().to_vec()];
        let mv = |a: &str, b: &str| ResidueOp::Rekey {
            old_key: k(a),
            new_key: k(b),
            row: vec![],
        };
        let ops = vec![
            ResidueOp::MaskedUpdate {
                key: k("k"),
                row: vec![],
            },
            mv("k", "j"),
            mv("x", "y"),
            mv("y", "z"),
        ];
        // masked k: k moves away. k -> j: nothing leaves j later. x -> y: y
        // moves on. y -> z: the last op.
        assert_eq!(deleted_later(&ops), vec![true, false, true, false]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> Cell {
        Cell::Text(bytes::Bytes::copy_from_slice(s.as_bytes()))
    }
    fn row(cells: &[Cell]) -> Tuple {
        Tuple::from_cells(cells)
    }
    fn cells_of(ups: &[Tuple]) -> Vec<Vec<Cell>> {
        ups.iter().map(|u| u.to_cells()).collect()
    }
    fn key(parts: &[&str]) -> Key {
        parts.iter().map(|p| p.as_bytes().to_vec()).collect()
    }

    fn c() -> Collapser {
        Collapser::new(Layout::for_test(&["id", "v"], &[], &["id"]))
    }

    #[test]
    fn last_write_wins_and_order_survives() {
        let mut cl = c();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.insert(row(&[t("2"), t("b")])).unwrap();
        cl.update(None, row(&[t("1"), t("a2")])).unwrap();
        let out = cl.finish();
        assert!(out.deletes.is_empty());
        assert_eq!(
            cells_of(&out.upserts),
            vec![vec![t("1"), t("a2")], vec![t("2"), t("b")]]
        );
        assert_eq!(out.events, 3);
    }

    #[test]
    fn insert_then_delete_nets_to_delete() {
        let mut cl = c();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        let out = cl.finish();
        assert_eq!(out.upserts.len(), 0);
        assert_eq!(out.deletes.sorted(), vec![key(&["1"])]);
    }

    #[test]
    fn delete_then_reinsert_keeps_both_phases() {
        let mut cl = c();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        cl.insert(row(&[t("1"), t("new")])).unwrap();
        let out = cl.finish();
        assert_eq!(out.deletes.sorted(), vec![key(&["1"])]);
        assert_eq!(cells_of(&out.upserts), vec![vec![t("1"), t("new")]]);
    }

    #[test]
    fn delete_insert_delete_yields_one_delete() {
        // The audit's BigQuery rejection (§3.11): one key deleted twice in a
        // window was pushed twice, and a MERGE refuses two staging rows for
        // one target row.
        let mut cl = c();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        let out = cl.finish();
        assert_eq!(out.deletes.sorted(), vec![key(&["1"])]);
        assert!(out.upserts.is_empty());

        // Two lives of one key in one window: still one delete.
        let mut cl = c();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        cl.insert(row(&[t("1"), t("b")])).unwrap();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        let out = cl.finish();
        assert_eq!(out.deletes.sorted(), vec![key(&["1"])]);
        assert!(out.upserts.is_empty());

        // A move onto a key the window deleted and re-inserted: both
        // identities go, each once, and the moved row lands.
        let mut cl = c();
        cl.delete(&row(&[t("9"), Cell::Null])).unwrap();
        cl.insert(row(&[t("9"), t("x")])).unwrap();
        cl.update(Some(&row(&[t("1"), Cell::Null])), row(&[t("9"), t("y")]))
            .unwrap();
        let out = cl.finish();
        assert_eq!(out.deletes.sorted(), vec![key(&["1"]), key(&["9"])]);
        assert_eq!(cells_of(&out.upserts), vec![vec![t("9"), t("y")]]);
    }

    /// 0.56.0's delete list, transcribed for keys alone: a push at every step
    /// INTO `Delete` (from a pending upsert or from nothing), none from the
    /// residue tail, all cleared by a TRUNCATE. Those were the right keys;
    /// only the count was wrong.
    fn pushes_0560(evs: &[gen::Ev]) -> Vec<Key> {
        #[derive(Clone, Copy, PartialEq)]
        enum S {
            Up,
            Del,
            Res,
        }
        fn kill(map: &mut HashMap<Key, S>, pushed: &mut Vec<Key>, k: Key) {
            if matches!(map.get(&k), None | Some(S::Up)) {
                pushed.push(k.clone());
                map.insert(k, S::Del);
            }
        }
        fn land(map: &mut HashMap<Key, S>, k: Key, toast: bool) {
            if toast {
                map.insert(k, S::Res);
            } else if map.get(&k) != Some(&S::Res) {
                map.insert(k, S::Up);
            }
        }
        let mut map = HashMap::new();
        let mut pushed = Vec::new();
        for ev in evs {
            match *ev {
                gen::Ev::Insert(k) | gen::Ev::Update(k) => land(&mut map, gen::key(k), false),
                gen::Ev::Masked(k) => land(&mut map, gen::key(k), true),
                gen::Ev::Delete(k) => kill(&mut map, &mut pushed, gen::key(k)),
                gen::Ev::Rekey { from, to, toast } => {
                    if from != to {
                        if toast {
                            map.insert(gen::key(from), S::Res);
                            map.insert(gen::key(to), S::Res);
                            continue;
                        }
                        kill(&mut map, &mut pushed, gen::key(from));
                    }
                    land(&mut map, gen::key(to), toast);
                }
                gen::Ev::Truncate => {
                    map.clear();
                    pushed.clear();
                }
            }
        }
        pushed
    }

    #[test]
    fn delete_set_is_every_old_push_once() {
        let mut rng = gen::Rng(0x9e37_79b9_7f4a_7c15);
        for _ in 0..5000 {
            let len = 1 + rng.below(12) as usize;
            let evs = gen::events(&mut rng, 6, len);
            let mut cl = Collapser::new(gen::layout());
            gen::feed(&mut cl, &evs);
            let got = cl.finish().deletes.sorted();
            let mut want = pushes_0560(&evs);
            want.sort();
            want.dedup();
            assert_eq!(got, want, "window {evs:?}");
        }
    }

    #[test]
    fn pk_change_update_deletes_the_old_identity() {
        let mut cl = c();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.update(Some(&row(&[t("1"), Cell::Null])), row(&[t("9"), t("a")]))
            .unwrap();
        let out = cl.finish();
        assert_eq!(out.deletes.sorted(), vec![key(&["1"])]);
        assert_eq!(cells_of(&out.upserts), vec![vec![t("9"), t("a")]]);
    }

    /// P2: a wide key left unchanged arrives as unchanged-TOAST in the new
    /// image; the old image (logged because the key is external) supplies it.
    #[test]
    fn an_unchanged_toast_key_is_taken_from_the_old_image() {
        let mut cl = c();
        cl.update(
            Some(&row(&[t("k"), Cell::Null])),
            row(&[Cell::UnchangedToast, t("a")]),
        )
        .unwrap();
        let out = cl.finish();
        assert_eq!(cells_of(&out.upserts), vec![vec![t("k"), t("a")]]);
        // No old image: still refused, there is nothing to take the key from.
        let mut cl = c();
        assert!(cl
            .update(None, row(&[Cell::UnchangedToast, t("a")]))
            .is_err());
    }

    #[test]
    fn unchanged_toast_routes_to_residue_not_upsert() {
        let mut cl = c();
        cl.update(
            Some(&row(&[t("1"), Cell::Null])),
            row(&[t("1"), Cell::UnchangedToast]),
        )
        .unwrap();
        let out = cl.finish();
        assert!(out.upserts.is_empty());
        assert_eq!(out.residue.len(), 1);
        let ResidueOp::MaskedUpdate { key: k, row } = &out.residue[0] else {
            panic!()
        };
        assert_eq!(k, &key(&["1"]));
        assert_eq!(row[1], Cell::UnchangedToast);
    }

    #[test]
    fn residue_is_sticky_and_ordered_per_key() {
        let mut cl = c();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.update(
            Some(&row(&[t("1"), Cell::Null])),
            row(&[t("1"), Cell::UnchangedToast]),
        )
        .unwrap();
        // Later full update on the same key must FOLLOW the masked update.
        cl.update(Some(&row(&[t("1"), Cell::Null])), row(&[t("1"), t("z")]))
            .unwrap();
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        let out = cl.finish();
        // The original insert stays in the set phase (applies first)…
        assert_eq!(cells_of(&out.upserts), vec![vec![t("1"), t("a")]]);
        // …and the tail replays in order: masked, full upsert, delete.
        assert!(matches!(out.residue[0], ResidueOp::MaskedUpdate { .. }));
        assert!(matches!(out.residue[1], ResidueOp::Upsert { .. }));
        assert!(matches!(out.residue[2], ResidueOp::Delete { .. }));
    }

    /// D10: every residue op carries its transaction's commit position, the
    /// half of its journal identity that does not depend on where the window
    /// started; a truncate drops positions with the ops they belonged to.
    #[test]
    fn residue_ops_carry_their_commit_position() {
        let masked = |cl: &mut Collapser| {
            cl.update(
                Some(&row(&[t("1"), Cell::Null])),
                row(&[t("1"), Cell::UnchangedToast]),
            )
            .unwrap()
        };
        let mut cl = c();
        cl.at(10);
        masked(&mut cl);
        cl.at(20);
        masked(&mut cl);
        cl.delete(&row(&[t("1"), Cell::Null])).unwrap();
        let out = cl.finish();
        assert_eq!(out.residue.len(), 3);
        assert_eq!(out.residue_at, vec![10, 20, 20]);

        let mut cl = c();
        cl.at(10);
        masked(&mut cl);
        cl.truncate();
        cl.at(30);
        masked(&mut cl);
        let out = cl.finish();
        assert_eq!(out.residue_at, vec![30]);
    }

    #[test]
    fn truncate_wipes_prior_window_and_flags() {
        let mut cl = c();
        cl.insert(row(&[t("1"), t("a")])).unwrap();
        cl.delete(&row(&[t("2"), Cell::Null])).unwrap();
        cl.truncate();
        cl.insert(row(&[t("3"), t("post")])).unwrap();
        let out = cl.finish();
        assert!(out.truncate);
        assert!(out.deletes.is_empty());
        assert_eq!(cells_of(&out.upserts), vec![vec![t("3"), t("post")]]);
    }

    #[test]
    fn null_key_fails_loudly() {
        let mut cl = c();
        assert!(cl.insert(row(&[Cell::Null, t("a")])).is_err());
    }

    #[test]
    fn map_i64_compact_slot_and_full_semantics_match_general_map() {
        assert_eq!(std::mem::size_of::<Slot>(), 8);
        assert_eq!(std::mem::size_of::<(i64, Slot)>(), 16);

        let mut cl = c();
        cl.reserve_hint_i64(128);
        // Same-key upsert + rekey + deferrable swap + delete + masked TOAST on i64 keys.
        cl.insert_i64(1, row(&[t("1"), t("a")]));
        cl.update_same_i64(1, row(&[t("1"), t("b")]));
        cl.rekey_i64(1, 2, row(&[t("2"), t("c")]));
        // Deferrable old_full swap on i64 key 2 (pre-window row differs from upserted "c").
        cl.update_image(
            Some(&row(&[t("2"), t("pre")])),
            true,
            row(&[t("3"), t("d")]),
        )
        .unwrap();
        // Masked TOAST transition on i64 key 3 -> sticky Residue.
        cl.at(77);
        cl.update(
            Some(&row(&[t("3"), Cell::Null])),
            row(&[t("3"), Cell::UnchangedToast]),
        )
        .unwrap();
        cl.delete_i64(3);
        cl.delete_i64(99);
        assert!(cl.map.is_empty(), "all canonical i64 keys stay in map_i64");

        let out = cl.finish();
        assert_eq!(
            cells_of(&out.upserts),
            vec![vec![t("2"), t("c")], vec![t("3"), t("d")]]
        );
        let mut del_all: Vec<Vec<u8>> = out.deletes.iter().map(|k| k[0].clone()).collect();
        del_all.sort();
        assert_eq!(del_all, vec![b"1".to_vec(), b"2".to_vec(), b"99".to_vec()]);
        let mut del_no_up: Vec<Vec<u8>> = out
            .deletes
            .without_live_upserts()
            .map(|k| k[0].clone())
            .collect();
        del_no_up.sort();
        assert_eq!(del_no_up, vec![b"1".to_vec(), b"99".to_vec()]);
        assert_eq!(out.residue.len(), 2);
        assert!(matches!(out.residue[0], ResidueOp::MaskedUpdate { .. }));
        assert!(matches!(out.residue[1], ResidueOp::Delete { .. }));
        assert_eq!(out.residue_at, vec![77, 77]);

        // Truncate clears map_i64 cleanly.
        let mut cl2 = c();
        cl2.insert_i64(10, row(&[t("10"), t("x")]));
        cl2.delete_i64(11);
        cl2.truncate();
        cl2.insert_i64(12, row(&[t("12"), t("y")]));
        let out2 = cl2.finish();
        assert!(out2.truncate);
        assert!(out2.deletes.is_empty());
        assert_eq!(cells_of(&out2.upserts), vec![vec![t("12"), t("y")]]);
    }

    #[test]
    fn tuple_slab_compacts_under_heavy_overwrites() {
        let l = Layout::for_test(&["id", "val"], &[23, 25], &["id"]);
        let mut cl = Collapser::new(l);
        cl.set_binary_int_pk(23);
        let mut body = Vec::with_capacity(460);
        // 300,000 updates over 2,000 wide (~450 B) rows = ~135 MB allocated total,
        // yet compaction must keep live_ram_bytes() strictly bounded (< 20 MiB).
        for pass in 0..150u32 {
            for pk in 1..=2_000i32 {
                body.clear();
                body.push(b'b');
                body.extend_from_slice(&4u32.to_be_bytes());
                body.extend_from_slice(&pk.to_be_bytes());
                body.push(b'b');
                body.extend_from_slice(&440u32.to_be_bytes());
                body.extend_from_slice(&pass.to_be_bytes());
                body.resize(body.len() + 436, (pass as u8) ^ (pk as u8));
                let tup = cl.alloc_pgo_raw(&body, 2, false);
                cl.update_same_i64(pk as i64, tup);
            }
        }
        assert!(
            cl.live_ram_bytes() < (20 << 20),
            "live_ram_bytes={} exceeded 20 MiB",
            cl.live_ram_bytes()
        );
        let out = cl.finish();
        assert_eq!(out.upserts.len(), 2_000);
        assert_eq!(out.events, 300_000);
        // Every surviving row carries pass == 149.
        for tup in &out.upserts {
            let Some(Cellv::Text(v)) = tup.get(1) else {
                panic!("expected text/bin col 1");
            };
            assert_eq!(&v[..4], &149u32.to_be_bytes());
        }
    }

    #[test]
    fn binary_int_pk_materializes_exact_big_endian_widths() {
        for (oid, width, pks) in [
            (21u32, 2usize, vec![-5i64, 0, 1234]),
            (23u32, 4usize, vec![-100_001i64, 0, 300_000]),
            (20u32, 8usize, vec![i64::MIN + 1, -42, i64::MAX]),
        ] {
            let l = Layout::for_test(&["id", "v"], &[oid, 25], &["id"]);
            let mut cl = Collapser::new(l);
            cl.set_binary_int_pk(oid);
            let make_bin = |pk: i64| -> Vec<u8> {
                match width {
                    2 => (pk as i16).to_be_bytes().to_vec(),
                    4 => (pk as i32).to_be_bytes().to_vec(),
                    8 => pk.to_be_bytes().to_vec(),
                    _ => unreachable!(),
                }
            };
            let make_tup = |pk: i64, v: &[u8]| -> Tuple {
                let mut body = Vec::new();
                let kb = make_bin(pk);
                body.push(b'b');
                body.extend_from_slice(&(kb.len() as u32).to_be_bytes());
                body.extend_from_slice(&kb);
                body.push(b'b');
                body.extend_from_slice(&(v.len() as u32).to_be_bytes());
                body.extend_from_slice(v);
                Tuple::from_pgo_raw(bytes::Bytes::from(body), 0, 2, false)
            };
            cl.insert(make_tup(pks[0], b"a")).unwrap();
            cl.update_image(Some(&make_tup(pks[0], b"a")), false, make_tup(pks[1], b"b"))
                .unwrap();
            cl.delete(&make_tup(pks[2], b"c")).unwrap();
            assert!(cl.map.is_empty(), "oid {oid} must route into map_i64");
            let out = cl.finish();
            assert_eq!(out.upserts.len(), 1);
            let mut dels: Vec<Vec<u8>> = out.deletes.without_live_upserts().map(|k| k[0].clone()).collect();
            dels.sort();
            let mut want = vec![make_bin(pks[0]), make_bin(pks[2])];
            want.sort();
            assert_eq!(dels, want, "oid {oid} big-endian delete keys mismatch");
        }
    }

    #[test]
    fn raw_row_arena_overwrites_in_place_without_growing_pages() {
        let l = Layout::for_test(&["id", "v"], &[23, 25], &["id"]);
        let mut cl = Collapser::new(l);
        cl.set_binary_int_pk(23);
        let make_body = |pk: i32, tag: u8| -> Vec<u8> {
            let mut body = Vec::with_capacity(64);
            body.push(b'b');
            body.extend_from_slice(&4u32.to_be_bytes());
            body.extend_from_slice(&pk.to_be_bytes());
            body.push(b'b');
            body.extend_from_slice(&40u32.to_be_bytes());
            body.extend(std::iter::repeat_n(tag, 40));
            body
        };
        for pk in 1..=1_000i32 {
            let b = make_body(pk, b'a');
            cl.upsert_pgo_raw_i64(pk as i64, &b, 2);
        }
        let alloc_after_inserts = cl.raw_arena_allocated_bytes();
        assert!(alloc_after_inserts > 0);
        for pass in 0..20u8 {
            let ch = b'b' + pass;
            for pk in 1..=1_000i32 {
                let b = make_body(pk, ch);
                cl.upsert_pgo_raw_i64(pk as i64, &b, 2);
            }
        }
        assert_eq!(
            cl.raw_arena_allocated_bytes(),
            alloc_after_inserts,
            "same-size overwrites must stay in place with zero extra arena growth"
        );
        let out = cl.finish();
        assert_eq!(out.events, 21_000);
        assert_eq!(out.upserts.len(), 1_000);
        let want_val = vec![b'b' + 19; 40];
        for row in &out.upserts {
            assert_eq!(row.view(1), crate::wire::pgoutput::Cellv::Text(&want_val));
        }
    }
}
