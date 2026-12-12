//! pgoutput logical-replication message decoding (protocol version 1).
//!
//! The walsender delivers XLogData payloads; each payload is ONE pgoutput
//! message. Text-mode tuples by default: every value arrives exactly as
//! `SELECT col::text` renders it under the session's UTC settings, which
//! feeds apitap's existing text→typed encoders unchanged.
//!
//! With `APITAP_PG_BINARY=1` the walsender ships `binary 'true'` tuples
//! (PG14+) and the `'b'` cells are rendered BACK to those exact text bytes
//! here (wire::pgbindec), at decode time, using the Relation's type OIDs.
//! Nothing downstream can tell the difference — the point is WHERE the text
//! rendering runs: the type output functions otherwise execute inside the
//! single pegged walsender process that is the per-slot ceiling
//! (benchmarks/gcp-cdc-100tables.md Part 7), while apitap's core idles.
//!
//! Correctness contracts baked in here (learned from ape-dts and
//! PipelineWise, see docs/design/log_based.md):
//! - `TupleData` keeps its THREE arms distinct — `Null`, `Text`, and
//!   `UnchangedToast`. Collapsing unchanged-TOAST into NULL silently
//!   destroys data on apply; collapsing empty-`Text` into NULL corrupts
//!   empty strings (a real bug in ape-dts's converter).
//! - Relation messages are the schema authority: tuple data is positional
//!   in WAL column order, which may differ from catalog order.
//! - Only `Commit.end_lsn` values are candidate watermarks; the drain
//!   layer stamps rows with the PREVIOUS transaction's end LSN so any
//!   restart replays whole transactions.

use crate::error::{Error, Result};
use crate::wire::pgbindec;
use std::collections::HashMap;
use std::sync::Arc;

/// Column type OIDs per relation id, harvested from Relation messages by the
/// drain layer — the schema needed to render `binary 'true'` tuples back to
/// text. Text-mode drains pass an empty map (nothing is ever looked up).
pub(crate) type RelOids = HashMap<u32, Arc<Vec<u32>>>;

/// One decoded pgoutput message.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum PgoMessage {
    Begin {
        final_lsn: u64,
        commit_ts_us: i64,
        xid: u32,
    },
    Commit {
        commit_lsn: u64,
        end_lsn: u64,
        commit_ts_us: i64,
    },
    /// Replication origin — cross-cluster forwarding metadata; ignored.
    Origin,
    Relation(Relation),
    /// Composite-type metadata; we resolve types via OIDs, ignored.
    Type,
    Insert {
        rel_id: u32,
        new: Tuple,
    },
    Update {
        rel_id: u32,
        /// `K` (key) or `O` (old, REPLICA IDENTITY FULL) image when present.
        old: Option<OldImage>,
        new: Tuple,
    },
    Delete {
        rel_id: u32,
        old: OldImage,
    },
    Truncate {
        rel_ids: Vec<u32>,
        cascade: bool,
        restart_identity: bool,
    },
    /// proto v2 streaming: an in-progress transaction's block opens. Until
    /// the matching StreamStop, every DML/Relation message carries a leading
    /// xid (the decoder strips it when `in_stream`).
    StreamStart {
        xid: u32,
    },
    StreamStop,
    /// The streamed transaction committed — its buffered ops are real now.
    StreamCommit {
        xid: u32,
        end_lsn: u64,
    },
    /// The streamed transaction rolled back — drop everything buffered.
    StreamAbort {
        xid: u32,
        sub_xid: u32,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OldImage {
    /// true = `O` (full old tuple); false = `K` (replica-identity key only).
    pub full: bool,
    pub tuple: Tuple,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Relation {
    pub rel_id: u32,
    pub namespace: String,
    pub name: String,
    /// 'd' default | 'n' nothing | 'f' full | 'i' index.
    pub replica_identity: u8,
    pub cols: Vec<RelationCol>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RelationCol {
    /// Part of the replica-identity key.
    pub key: bool,
    pub name: String,
    pub type_oid: u32,
    pub type_mod: i32,
}

/// One column of one tuple. The three arms are load-bearing — see module docs.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Cell {
    Null,
    /// Text-format value bytes (UTF-8 by construction on the wire).
    ///
    /// `Bytes`, not `Vec<u8>`: one XLogData frame is one pgoutput message is
    /// one row, so every cell is a refcounted slice of the frame the row
    /// arrived in — a pointer bump instead of a heap allocation. A 15-column
    /// row cost 15 mallocs and 15 frees before; it costs none now. At 1.35M
    /// changes that is 22.5M allocation pairs removed. Measured motivation:
    /// `perf` put ~40% of a capped drain's samples in the glibc malloc/free
    /// region, and swapping in tcmalloc/jemalloc — which makes those
    /// allocations cheap without removing them — won 6 rounds out of 6.
    /// Every glibc tuning knob we tried (M_MMAP_THRESHOLD, M_TRIM_THRESHOLD
    /// at two sizes, both together) was a wash or worse; see
    /// benchmarks/cdc-apply-profile.md.
    Text(bytes::Bytes),
    /// The column is TOASTed and UNCHANGED — its value was not shipped.
    /// Apply must not touch this column at the destination.
    UnchangedToast,
}

/// One cell as a RANGE into its row's frame — `Copy`, 12 bytes against the
/// 40 of `Cell`, and crucially: no refcount. The 0.28.0 Bytes cells removed
/// 22.5M mallocs but left 45M atomic ops plus one Arc-promotion alloc per
/// frame; ranges remove those too. `Cell` (owned) survives for the residue
/// tail, which is rare and materializes explicitly.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum CellR {
    Null,
    /// (offset, len) into `Tuple::frame`.
    Text(u32, u32),
    UnchangedToast,
}

/// A borrowed view of one cell — consumers pattern-match this exactly like
/// they matched `Cell`, with `&[u8]` where `Bytes` used to be.
#[derive(Debug, PartialEq)]
pub(crate) enum Cellv<'a> {
    Null,
    Text(&'a [u8]),
    UnchangedToast,
}

/// Backing storage for a `Tuple`'s cell index:
/// - `Owned`: standalone `Vec<CellR>` (tests, rendered tuples, spill reader).
/// - `Slab`: subslice `(slab, off, len)` of an event-wide `Arc<Vec<CellR>>`.
/// - `PgoRaw`: zero-alloc view straight into the validated pgoutput wire frame.
/// - `BinlogRaw`: zero-alloc view straight into a MySQL binlog packed binary
///   row slice with pre-extracted single integer PK.
#[derive(Debug, Clone)]
pub(crate) enum TupleCells {
    Owned(Box<[CellR]>),
    Slab(std::sync::Arc<Vec<CellR>>, u32, u16),
    PgoRaw {
        body_off: u32,
        ncols: u16,
        has_toast: bool,
    },
    BinlogRaw {
        plan: std::sync::Arc<crate::wire::mybinlog::BinlogRawPlan>,
        row_off: u32,
        row_len: u32,
        pk_rel_off: u16,
    },
}

/// Sequential zero-allocation iterator over a `Tuple`'s borrowed `Cellv<'_>`.
pub(crate) enum TupleViews<'a> {
    Slice {
        frame: &'a [u8],
        iter: std::slice::Iter<'a, CellR>,
    },
    PgoRaw {
        frame: &'a [u8],
        pos: usize,
        rem: usize,
    },
}

impl<'a> Iterator for TupleViews<'a> {
    type Item = Cellv<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            TupleViews::Slice { frame, iter } => iter.next().map(|c| match *c {
                CellR::Null => Cellv::Null,
                CellR::Text(o, l) => Cellv::Text(&frame[o as usize..(o + l) as usize]),
                CellR::UnchangedToast => Cellv::UnchangedToast,
            }),
            TupleViews::PgoRaw { frame, pos, rem } => {
                if *rem == 0 {
                    return None;
                }
                *rem -= 1;
                let tag = frame[*pos];
                *pos += 1;
                match tag {
                    b'n' => Some(Cellv::Null),
                    b'u' => Some(Cellv::UnchangedToast),
                    b't' | b'b' => {
                        let p = *pos;
                        let len =
                            u32::from_be_bytes([frame[p], frame[p + 1], frame[p + 2], frame[p + 3]])
                                as usize;
                        let start = p + 4;
                        *pos = start + len;
                        Some(Cellv::Text(&frame[start..start + len]))
                    }
                    _ => None,
                }
            }
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = match self {
            TupleViews::Slice { iter, .. } => iter.len(),
            TupleViews::PgoRaw { rem, .. } => *rem,
        };
        (n, Some(n))
    }
}

/// Chunked 256 KiB `BytesMut` slab allocator for compact surviving CDC row
/// images (`BinlogRaw` after-images and `PgoRaw` tuple bodies): unpins large
/// network receive buffers (`MyWire` 1 MiB windows / `before_img` slices) so
/// every surviving slice shares a dense 256 KiB `Bytes` allocation that frees
/// cleanly on overwrite or compaction.
pub(crate) struct TupleSlab {
    buf: bytes::BytesMut,
    chunk_cap: usize,
}

impl Default for TupleSlab {
    fn default() -> Self {
        Self::new(256 << 10)
    }
}

impl TupleSlab {
    pub(crate) fn new(chunk_cap: usize) -> Self {
        Self {
            buf: bytes::BytesMut::new(),
            chunk_cap: chunk_cap.max(4096),
        }
    }

    #[inline]
    pub(crate) fn alloc(&mut self, slice: &[u8]) -> bytes::Bytes {
        let len = slice.len();
        if len == 0 {
            return bytes::Bytes::new();
        }
        if len > self.chunk_cap {
            return bytes::Bytes::copy_from_slice(slice);
        }
        if self.buf.capacity() < len {
            self.buf = bytes::BytesMut::with_capacity(self.chunk_cap);
        }
        self.buf.extend_from_slice(slice);
        self.buf.split_to(len).freeze()
    }
}

/// One row: the frame it arrived in plus cell descriptors.
#[derive(Debug, Clone)]
pub(crate) struct Tuple {
    pub frame: bytes::Bytes,
    pub cells: TupleCells,
}

impl PartialEq for Tuple {
    fn eq(&self, other: &Self) -> bool {
        if self.len() != other.len() {
            return false;
        }
        if matches!(self.cells, TupleCells::BinlogRaw { .. })
            || matches!(other.cells, TupleCells::BinlogRaw { .. })
        {
            return self.to_cells() == other.to_cells();
        }
        self.views().eq(other.views())
    }
}

impl Tuple {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match &self.cells {
            TupleCells::Owned(v) => v.len(),
            TupleCells::Slab(_, _, l) => *l as usize,
            TupleCells::PgoRaw { ncols, .. } => *ncols as usize,
            TupleCells::BinlogRaw { plan, .. } => plan.cols.len(),
        }
    }

    #[inline]
    pub(crate) fn fast_pk_i64(&self) -> Option<i64> {
        match &self.cells {
            TupleCells::BinlogRaw {
                plan,
                row_off,
                row_len,
                pk_rel_off,
            } => Some(plan.read_pk_i64(
                &self.frame[*row_off as usize..(*row_off + *row_len) as usize],
                *pk_rel_off,
            )),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn binlog_raw(&self) -> Option<(&[u8], &crate::wire::mybinlog::BinlogRawPlan)> {
        match &self.cells {
            TupleCells::BinlogRaw {
                row_off,
                row_len,
                plan,
                ..
            } => Some((
                &self.frame[*row_off as usize..(*row_off + *row_len) as usize],
                plan,
            )),
            _ => None,
        }
    }

    /// Materialize a `BinlogRaw` tuple to a standard text-rendered `Tuple` (no-op
    /// clone for tuples already in text/pgoutput form).
    pub(crate) fn to_text_tuple(&self) -> Result<Tuple> {
        match &self.cells {
            TupleCells::BinlogRaw {
                row_off,
                row_len,
                plan,
                ..
            } => plan.decode_to_text(&self.frame[*row_off as usize..(*row_off + *row_len) as usize]),
            _ => Ok(self.clone()),
        }
    }

    /// Resident heap bytes attributable to this tuple's `cells` storage (0 for
    /// zero-alloc `PgoRaw`/`BinlogRaw`, exact slice size for shared `Slab`,
    /// capacity + malloc header for `Owned`).
    #[inline]
    pub(crate) fn cells_charge_bytes(&self) -> usize {
        match &self.cells {
            TupleCells::Owned(v) => v.len() * std::mem::size_of::<CellR>() + 16,
            TupleCells::Slab(_, _, l) => (*l as usize) * std::mem::size_of::<CellR>(),
            TupleCells::PgoRaw { .. } | TupleCells::BinlogRaw { .. } => 0,
        }
    }

    /// Per-tuple cell-metadata bytes for window budget accounting.
    #[inline]
    pub(crate) fn meta_bytes(&self) -> usize {
        match &self.cells {
            TupleCells::Owned(v) => v.len() * 12 + 48,
            TupleCells::Slab(_, _, l) => (*l as usize) * 12 + 48,
            TupleCells::PgoRaw { .. } | TupleCells::BinlogRaw { .. } => 64,
        }
    }

    #[inline]
    pub(crate) fn view(&self, i: usize) -> Cellv<'_> {
        match &self.cells {
            TupleCells::Owned(v) => match v[i] {
                CellR::Null => Cellv::Null,
                CellR::Text(o, l) => Cellv::Text(&self.frame[o as usize..(o + l) as usize]),
                CellR::UnchangedToast => Cellv::UnchangedToast,
            },
            TupleCells::Slab(s, off, _) => match s[*off as usize + i] {
                CellR::Null => Cellv::Null,
                CellR::Text(o, l) => Cellv::Text(&self.frame[o as usize..(o + l) as usize]),
                CellR::UnchangedToast => Cellv::UnchangedToast,
            },
            TupleCells::PgoRaw { body_off, .. } => {
                let frame = &self.frame[..];
                let mut pos = *body_off as usize;
                for _ in 0..i {
                    let tag = frame[pos];
                    pos += 1;
                    if tag == b't' || tag == b'b' {
                        let len = u32::from_be_bytes([
                            frame[pos],
                            frame[pos + 1],
                            frame[pos + 2],
                            frame[pos + 3],
                        ]) as usize;
                        pos += 4 + len;
                    }
                }
                let tag = frame[pos];
                pos += 1;
                match tag {
                    b'n' => Cellv::Null,
                    b'u' => Cellv::UnchangedToast,
                    b't' | b'b' => {
                        let len = u32::from_be_bytes([
                            frame[pos],
                            frame[pos + 1],
                            frame[pos + 2],
                            frame[pos + 3],
                        ]) as usize;
                        Cellv::Text(&frame[pos + 4..pos + 4 + len])
                    }
                    _ => unreachable!("validated pgoutput cell tag"),
                }
            }
            TupleCells::BinlogRaw { .. } => {
                unreachable!("view() called directly on BinlogRaw tuple — materialize via to_text_tuple()")
            }
        }
    }

    /// Borrow cell `i` along with its pgoutput wire format tag (`b'b'` for
    /// Postgres binary send-format cells, `b't'` for text). For `Owned`/`Slab`
    /// tuples (e.g. replayed from a transaction spill file), returns
    /// `default_tag` supplied by the window's `binary` flag.
    #[inline]
    pub(crate) fn view_tagged(&self, i: usize, default_tag: u8) -> (u8, Cellv<'_>) {
        match &self.cells {
            TupleCells::Owned(_) | TupleCells::Slab(_, _, _) => (default_tag, self.view(i)),
            TupleCells::PgoRaw { body_off, .. } => {
                let frame = &self.frame[..];
                let mut pos = *body_off as usize;
                for _ in 0..i {
                    let tag = frame[pos];
                    pos += 1;
                    if tag == b't' || tag == b'b' {
                        let b: [u8; 4] = frame[pos..pos + 4].try_into().unwrap();
                        let len = u32::from_be_bytes(b) as usize;
                        pos += 4 + len;
                    }
                }
                let tag = frame[pos];
                pos += 1;
                match tag {
                    b'n' => (default_tag, Cellv::Null),
                    b'u' => (default_tag, Cellv::UnchangedToast),
                    b't' | b'b' => {
                        let b: [u8; 4] = frame[pos..pos + 4].try_into().unwrap();
                        let len = u32::from_be_bytes(b) as usize;
                        (tag, Cellv::Text(&frame[pos + 4..pos + 4 + len]))
                    }
                    _ => unreachable!("validated pgoutput cell tag"),
                }
            }
            TupleCells::BinlogRaw { .. } => {
                unreachable!("view_tagged() called directly on BinlogRaw tuple — materialize via to_text_tuple()")
            }
        }
    }

    #[inline]
    pub(crate) fn get(&self, i: usize) -> Option<Cellv<'_>> {
        if i < self.len() {
            Some(self.view(i))
        } else {
            None
        }
    }

    #[inline]
    pub(crate) fn views(&self) -> TupleViews<'_> {
        match &self.cells {
            TupleCells::Owned(v) => TupleViews::Slice {
                frame: &self.frame[..],
                iter: v.iter(),
            },
            TupleCells::Slab(s, off, len) => TupleViews::Slice {
                frame: &self.frame[..],
                iter: s[*off as usize..*off as usize + *len as usize].iter(),
            },
            TupleCells::PgoRaw {
                body_off, ncols, ..
            } => TupleViews::PgoRaw {
                frame: &self.frame[..],
                pos: *body_off as usize,
                rem: *ncols as usize,
            },
            TupleCells::BinlogRaw { .. } => {
                unreachable!("views() called directly on BinlogRaw tuple — materialize via to_text_tuple()")
            }
        }
    }

    #[inline]
    pub(crate) fn has_toast(&self) -> bool {
        match &self.cells {
            TupleCells::Owned(v) => v.iter().any(|c| matches!(c, CellR::UnchangedToast)),
            TupleCells::Slab(s, off, len) => s[*off as usize..*off as usize + *len as usize]
                .iter()
                .any(|c| matches!(c, CellR::UnchangedToast)),
            TupleCells::PgoRaw { has_toast, .. } => *has_toast,
            TupleCells::BinlogRaw { .. } => false,
        }
    }

    /// Materialize owned cells — the residue tail's format. Rare by design.
    pub(crate) fn to_cells(&self) -> Vec<Cell> {
        match &self.cells {
            TupleCells::Owned(v) => v
                .iter()
                .map(|c| match *c {
                    CellR::Null => Cell::Null,
                    CellR::Text(o, l) => Cell::Text(self.frame.slice(o as usize..(o + l) as usize)),
                    CellR::UnchangedToast => Cell::UnchangedToast,
                })
                .collect(),
            TupleCells::Slab(s, off, len) => s[*off as usize..*off as usize + *len as usize]
                .iter()
                .map(|c| match *c {
                    CellR::Null => Cell::Null,
                    CellR::Text(o, l) => Cell::Text(self.frame.slice(o as usize..(o + l) as usize)),
                    CellR::UnchangedToast => Cell::UnchangedToast,
                })
                .collect(),
            TupleCells::PgoRaw {
                body_off, ncols, ..
            } => {
                let mut out = Vec::with_capacity(*ncols as usize);
                let frame = &self.frame[..];
                let mut pos = *body_off as usize;
                for _ in 0..*ncols {
                    let tag = frame[pos];
                    pos += 1;
                    match tag {
                        b'n' => out.push(Cell::Null),
                        b'u' => out.push(Cell::UnchangedToast),
                        b't' | b'b' => {
                            let len = u32::from_be_bytes([
                                frame[pos],
                                frame[pos + 1],
                                frame[pos + 2],
                                frame[pos + 3],
                            ]) as usize;
                            let start = pos + 4;
                            out.push(Cell::Text(self.frame.slice(start..start + len)));
                            pos = start + len;
                        }
                        _ => unreachable!("validated pgoutput cell tag"),
                    }
                }
                out
            }
            TupleCells::BinlogRaw {
                row_off,
                row_len,
                plan,
                ..
            } => plan
                .decode_to_text(&self.frame[*row_off as usize..(*row_off + *row_len) as usize])
                .expect("validated binlog raw row")
                .to_cells(),
        }
    }

    /// Build a Tuple that owns freshly rendered bytes.
    pub(crate) fn from_rendered(frame: Vec<u8>, cells: Vec<CellR>) -> Self {
        Self {
            frame: bytes::Bytes::from(frame),
            cells: TupleCells::Owned(cells.into_boxed_slice()),
        }
    }

    /// Build a Tuple referencing a shared event-level arena buffer.
    pub(crate) fn from_shared(frame: bytes::Bytes, cells: Vec<CellR>) -> Self {
        Self {
            frame,
            cells: TupleCells::Owned(cells.into_boxed_slice()),
        }
    }

    /// Build a Tuple referencing both a shared byte arena and a shared CellR slab.
    pub(crate) fn from_slab(
        frame: bytes::Bytes,
        slab: std::sync::Arc<Vec<CellR>>,
        off: u32,
        len: u16,
    ) -> Self {
        Self {
            frame,
            cells: TupleCells::Slab(slab, off, len),
        }
    }

    /// Build a zero-alloc Tuple pointing at a packed MySQL binlog binary row.
    pub(crate) fn from_binlog_raw(
        frame: bytes::Bytes,
        row_off: u32,
        row_len: u32,
        pk_rel_off: u16,
        plan: std::sync::Arc<crate::wire::mybinlog::BinlogRawPlan>,
    ) -> Self {
        Self {
            frame,
            cells: TupleCells::BinlogRaw {
                plan,
                row_off,
                row_len,
                pk_rel_off,
            },
        }
    }

    /// Build a zero-alloc Tuple pointing at a validated pgoutput wire tuple body.
    pub(crate) fn from_pgo_raw(
        frame: bytes::Bytes,
        body_off: u32,
        ncols: u16,
        has_toast: bool,
    ) -> Self {
        Self {
            frame,
            cells: TupleCells::PgoRaw {
                body_off,
                ncols,
                has_toast,
            },
        }
    }

    /// Repack a raw tuple's live payload into `slab` so fragmented old 256 KiB
    /// slabs drop cleanly on compaction. Returns the repacked live byte length.
    #[inline]
    pub(crate) fn repack_into(&mut self, slab: &mut TupleSlab) -> usize {
        match &mut self.cells {
            TupleCells::BinlogRaw {
                row_off, row_len, ..
            } => {
                let s = *row_off as usize;
                let l = *row_len as usize;
                let fresh = slab.alloc(&self.frame[s..s + l]);
                self.frame = fresh;
                *row_off = 0;
                l
            }
            TupleCells::PgoRaw { body_off, .. } => {
                let s = *body_off as usize;
                let l = self.frame.len().saturating_sub(s);
                let fresh = slab.alloc(&self.frame[s..]);
                self.frame = fresh;
                *body_off = 0;
                l
            }
            TupleCells::Owned(_) | TupleCells::Slab(_, _, _) => self.frame.len(),
        }
    }

    /// Build from owned cells by concatenation — test rigs and slow paths.
    pub(crate) fn from_cells(cells: &[Cell]) -> Self {
        let mut frame = Vec::new();
        let mut rs = Vec::with_capacity(cells.len());
        for c in cells {
            match c {
                Cell::Null => rs.push(CellR::Null),
                Cell::UnchangedToast => rs.push(CellR::UnchangedToast),
                Cell::Text(t) => {
                    let o = frame.len() as u32;
                    frame.extend_from_slice(t);
                    rs.push(CellR::Text(o, t.len() as u32));
                }
            }
        }
        Tuple::from_rendered(frame, rs)
    }
}

struct Reader<'a> {
    b: &'a [u8],
    /// The frame, kept so tuples can carry it out whole — cells are ranges
    /// into it, resolved lazily by `Tuple::view`.
    src: &'a bytes::Bytes,
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(src: &'a bytes::Bytes) -> Self {
        Self {
            b: &src[..],
            src,
            pos: 0,
        }
    }
    fn u8(&mut self) -> Result<u8> {
        let v = *self.b.get(self.pos).ok_or_else(short)?;
        self.pos += 1;
        Ok(v)
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    /// Bytes still unread — used to bound a wire-supplied count before it
    /// becomes an allocation.
    fn remaining(&self) -> usize {
        self.b.len().saturating_sub(self.pos)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(short)?;
        let s = self.b.get(self.pos..end).ok_or_else(short)?;
        self.pos = end;
        Ok(s)
    }
    fn cstr(&mut self) -> Result<String> {
        let rest = &self.b[self.pos..];
        let nul = rest
            .iter()
            .position(|&c| c == 0)
            .ok_or_else(|| Error::Transfer("pgoutput: unterminated string".into()))?;
        let s = std::str::from_utf8(&rest[..nul])
            .map_err(|_| Error::Transfer("pgoutput: non-UTF-8 identifier".into()))?
            .to_string();
        self.pos += nul + 1;
        Ok(s)
    }
    fn tuple(&mut self, oids: Option<&[u32]>, keep_binary: bool) -> Result<Tuple> {
        let n_u16 = self.u16()?;
        let n = n_u16 as usize;
        let body_off = self.pos as u32;
        let mut any_bin = false;
        let mut has_toast = false;
        for _ in 0..n {
            match self.u8()? {
                b'n' => {}
                b'u' => has_toast = true,
                b't' => {
                    let len = self.u32()? as usize;
                    self.take(len)?;
                }
                b'b' => {
                    let len = self.u32()? as usize;
                    self.take(len)?;
                    any_bin = true;
                }
                other => {
                    return Err(Error::Transfer(format!(
                        "pgoutput: unexpected tuple-cell kind {:?}",
                        other as char
                    )))
                }
            }
        }
        if !any_bin || keep_binary {
            // Zero-alloc `PgoRaw`: every cell tag and length was just bounds-
            // validated above, so `Tuple` points straight into the refcounted
            // `Bytes` frame with zero `Vec<CellR>` heap allocation.
            return Ok(Tuple {
                frame: self.src.clone(),
                cells: TupleCells::PgoRaw {
                    body_off,
                    ncols: n_u16,
                    has_toast,
                },
            });
        }
        // Binary tuple on a text-mode consumer: rebuild an OWNED frame with
        // every `'b'` cell rendered to its PG-text form and `'t'` copied through.
        let oids = oids.ok_or_else(|| {
            Error::Transfer(
                "pgoutput: binary tuple for a relation whose Relation message \
                 was never seen — protocol desync?"
                    .into(),
            )
        })?;
        if oids.len() != n {
            return Err(Error::Transfer(format!(
                "pgoutput: binary tuple has {n} cells but the relation \
                 declared {} columns",
                oids.len()
            )));
        }
        let mut frame = Vec::with_capacity(self.pos.saturating_sub(body_off as usize));
        let mut out_cells = Vec::with_capacity(n);
        let mut p = body_off as usize;
        for &oid in oids.iter() {
            let tag = self.b[p];
            p += 1;
            match tag {
                b'n' => out_cells.push(CellR::Null),
                b'u' => out_cells.push(CellR::UnchangedToast),
                b't' | b'b' => {
                    let len = u32::from_be_bytes([
                        self.b[p],
                        self.b[p + 1],
                        self.b[p + 2],
                        self.b[p + 3],
                    ]) as usize;
                    let raw = &self.b[p + 4..p + 4 + len];
                    p += 4 + len;
                    let start = frame.len() as u32;
                    if tag == b'b' {
                        pgbindec::render(oid, raw, &mut frame)?;
                    } else {
                        frame.extend_from_slice(raw);
                    }
                    out_cells.push(CellR::Text(start, frame.len() as u32 - start));
                }
                _ => unreachable!("validated pgoutput cell tag"),
            }
        }
        Ok(Tuple::from_rendered(frame, out_cells))
    }
}

fn short() -> Error {
    Error::Transfer("pgoutput: truncated message".into())
}

/// Decode one pgoutput message (one XLogData payload).
/// `in_stream`: between StreamStart and StreamStop, DML/Relation/Type
/// messages carry a leading Int32 xid (proto v2) — that is the xid of the
/// (SUB)transaction the change belongs to, and it is REPORTED rather than
/// discarded: it is the only thing that makes a `ROLLBACK TO SAVEPOINT`
/// inside a streamed transaction undoable, because the caller can then drop
/// exactly the aborted subtransaction's rows instead of all of them or none.
/// `rel_oids`: per-relation column type OIDs, consulted ONLY when a tuple
/// carries `'b'` (binary) cells — pass an empty map for text-mode streams.
pub(crate) fn decode(
    payload: &bytes::Bytes,
    in_stream: bool,
    rel_oids: &RelOids,
    keep_binary: bool,
) -> Result<(PgoMessage, Option<u32>)> {
    let mut r = Reader::new(payload);
    let tag = r.u8()?;
    let mut change_xid = None;
    if in_stream && matches!(tag, b'R' | b'Y' | b'I' | b'U' | b'D' | b'T') {
        change_xid = Some(r.u32()?);
    }
    let msg = match tag {
        b'S' => {
            let xid = r.u32()?;
            let _first_segment = r.u8()?;
            PgoMessage::StreamStart { xid }
        }
        b'E' => PgoMessage::StreamStop,
        b'c' => {
            let xid = r.u32()?;
            let _flags = r.u8()?;
            let _commit_lsn = r.u64()?;
            let end_lsn = r.u64()?;
            PgoMessage::StreamCommit { xid, end_lsn }
        }
        b'A' => {
            // Stream Abort carries TWO xids: the top-level transaction and the
            // SUBtransaction that aborted. Reading only the first and dropping
            // that buffer discards the whole transaction whenever a
            // `ROLLBACK TO SAVEPOINT` happens inside a streamed one — the
            // later Stream Commit then finds nothing, applies nothing, and
            // still advances the watermark. Silent, permanent loss.
            //
            // A subtransaction abort is not something this decoder can undo
            // selectively (the ops it buffered are not tagged by subxid), so
            // it is reported for what it is and the caller refuses. Rare and
            // loud beats common and silent.
            let xid = r.u32()?;
            // NOT `unwrap_or(xid)`. Defaulting the subtransaction to the
            // top-level one makes a truncated message look like a TOP-LEVEL
            // abort, and the drain then discards the whole transaction —
            // which is exactly the silent, permanent loss the two-xid decode
            // exists to prevent, re-opened for any relay or proxy that
            // truncates a frame. Streaming only exists in proto v2 and up,
            // and every version of it writes both xids, so a message without
            // the second one is malformed and says so.
            let sub_xid = r.u32()?;
            PgoMessage::StreamAbort { xid, sub_xid }
        }
        b'B' => PgoMessage::Begin {
            final_lsn: r.u64()?,
            commit_ts_us: r.i64()?,
            xid: r.u32()?,
        },
        b'C' => {
            let _flags = r.u8()?;
            PgoMessage::Commit {
                commit_lsn: r.u64()?,
                end_lsn: r.u64()?,
                commit_ts_us: r.i64()?,
            }
        }
        b'O' => PgoMessage::Origin,
        b'Y' => PgoMessage::Type,
        b'R' => {
            let rel_id = r.u32()?;
            let namespace = r.cstr()?;
            let name = r.cstr()?;
            let replica_identity = r.u8()?;
            let ncols = r.u16()? as usize;
            let mut cols = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                cols.push(RelationCol {
                    key: r.u8()? == 1,
                    name: r.cstr()?,
                    type_oid: r.u32()?,
                    type_mod: r.i32()?,
                });
            }
            PgoMessage::Relation(Relation {
                rel_id,
                namespace,
                name,
                replica_identity,
                cols,
            })
        }
        b'I' => {
            let rel_id = r.u32()?;
            let oids = rel_oids.get(&rel_id).map(|a| a.as_slice());
            match r.u8()? {
                b'N' => {}
                other => {
                    return Err(Error::Transfer(format!(
                        "pgoutput insert: expected N tuple, got {:?}",
                        other as char
                    )))
                }
            }
            PgoMessage::Insert {
                rel_id,
                new: r.tuple(oids, keep_binary)?,
            }
        }
        b'U' => {
            let rel_id = r.u32()?;
            let oids = rel_oids.get(&rel_id).map(|a| a.as_slice());
            let mut old = None;
            let mut kind = r.u8()?;
            if kind == b'K' || kind == b'O' {
                old = Some(OldImage {
                    full: kind == b'O',
                    tuple: r.tuple(oids, keep_binary)?,
                });
                kind = r.u8()?;
            }
            if kind != b'N' {
                return Err(Error::Transfer(format!(
                    "pgoutput update: expected N tuple, got {:?}",
                    kind as char
                )));
            }
            PgoMessage::Update {
                rel_id,
                old,
                new: r.tuple(oids, keep_binary)?,
            }
        }
        b'D' => {
            let rel_id = r.u32()?;
            let oids = rel_oids.get(&rel_id).map(|a| a.as_slice());
            let kind = r.u8()?;
            if kind != b'K' && kind != b'O' {
                return Err(Error::Transfer(format!(
                    "pgoutput delete: expected K/O tuple, got {:?}",
                    kind as char
                )));
            }
            PgoMessage::Delete {
                rel_id,
                old: OldImage {
                    full: kind == b'O',
                    tuple: r.tuple(oids, keep_binary)?,
                },
            }
        }
        b'T' => {
            let n = r.u32()? as usize;
            let opts = r.u8()?;
            // `n` is a wire u32, and reserving on it would let a truncated or
            // hostile frame ask for 16 GB before the first read fails. Four
            // bytes per id is the floor, so the remaining buffer bounds how
            // many there can actually be.
            let mut rel_ids = Vec::with_capacity(n.min(r.remaining() / 4 + 1));
            for _ in 0..n {
                rel_ids.push(r.u32()?);
            }
            PgoMessage::Truncate {
                rel_ids,
                cascade: opts & 1 != 0,
                restart_identity: opts & 2 != 0,
            }
        }
        other => {
            return Err(Error::Transfer(format!(
                "pgoutput: unknown message tag {:?} — is the publication using \
                 proto_version 1?",
                other as char
            )))
        }
    };
    Ok((msg, change_xid))
}

/// Render an LSN the way Postgres prints `pg_lsn` (`X/Y`).
pub(crate) fn lsn_to_string(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Parse Postgres's `X/Y` LSN text form.
pub(crate) fn lsn_from_string(s: &str) -> Result<u64> {
    let (hi, lo) = s
        .split_once('/')
        .ok_or_else(|| Error::Transfer(format!("bad LSN '{s}'")))?;
    let hi = u64::from_str_radix(hi, 16).map_err(|_| Error::Transfer(format!("bad LSN '{s}'")))?;
    let lo = u64::from_str_radix(lo, 16).map_err(|_| Error::Transfer(format!("bad LSN '{s}'")))?;
    Ok((hi << 32) | lo)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The message only. `decode` also reports which (sub)transaction a
    /// streamed change came from, which every test below predates and none of
    /// them are about.
    fn dec(payload: &bytes::Bytes, in_stream: bool, oids: &RelOids) -> Result<PgoMessage> {
        decode(payload, in_stream, oids, false).map(|(m, _)| m)
    }

    fn frame(parts: &[&[u8]]) -> bytes::Bytes {
        bytes::Bytes::from(parts.concat())
    }

    #[test]
    fn begin_commit_roundtrip() {
        let b = frame(&[
            b"B",
            &7u64.to_be_bytes(),
            &99i64.to_be_bytes(),
            &5u32.to_be_bytes(),
        ]);
        assert_eq!(
            dec(&b, false, &RelOids::new()).unwrap(),
            PgoMessage::Begin {
                final_lsn: 7,
                commit_ts_us: 99,
                xid: 5
            }
        );
        let c = frame(&[
            b"C",
            &[0u8],
            &7u64.to_be_bytes(),
            &8u64.to_be_bytes(),
            &99i64.to_be_bytes(),
        ]);
        assert_eq!(
            dec(&c, false, &RelOids::new()).unwrap(),
            PgoMessage::Commit {
                commit_lsn: 7,
                end_lsn: 8,
                commit_ts_us: 99
            }
        );
    }

    #[test]
    fn relation_and_insert_decode_positionally() {
        let rel = frame(&[
            b"R",
            &42u32.to_be_bytes(),
            b"public\0",
            b"t\0",
            b"d",
            &2u16.to_be_bytes(),
            &[1u8],
            b"id\0",
            &20u32.to_be_bytes(),
            &(-1i32).to_be_bytes(),
            &[0u8],
            b"v\0",
            &25u32.to_be_bytes(),
            &(-1i32).to_be_bytes(),
        ]);
        let PgoMessage::Relation(r) = dec(&rel, false, &RelOids::new()).unwrap() else {
            panic!()
        };
        assert_eq!(r.rel_id, 42);
        assert_eq!(r.replica_identity, b'd');
        assert!(r.cols[0].key && !r.cols[1].key);
        assert_eq!((r.cols[0].type_oid, r.cols[1].type_oid), (20, 25));

        let ins = frame(&[
            b"I",
            &42u32.to_be_bytes(),
            b"N",
            &2u16.to_be_bytes(),
            b"t",
            &1u32.to_be_bytes(),
            b"9",
            b"n",
        ]);
        let PgoMessage::Insert { rel_id, new } = dec(&ins, false, &RelOids::new()).unwrap() else {
            panic!()
        };
        assert_eq!(rel_id, 42);
        assert_eq!(
            new.to_cells(),
            vec![Cell::Text(bytes::Bytes::from_static(b"9")), Cell::Null]
        );
    }

    #[test]
    fn update_arms_and_unchanged_toast_survive() {
        // Update with key old-image; new tuple has an unchanged-toast column.
        let upd = frame(&[
            b"U",
            &42u32.to_be_bytes(),
            b"K",
            &1u16.to_be_bytes(),
            b"t",
            &1u32.to_be_bytes(),
            b"9",
            b"N",
            &2u16.to_be_bytes(),
            b"t",
            &1u32.to_be_bytes(),
            b"9",
            b"u",
        ]);
        let PgoMessage::Update { old, new, .. } = dec(&upd, false, &RelOids::new()).unwrap() else {
            panic!()
        };
        let old = old.unwrap();
        assert!(!old.full);
        assert_eq!(
            old.tuple.to_cells(),
            vec![Cell::Text(bytes::Bytes::from_static(b"9"))]
        );
        assert_eq!(new.view(1), Cellv::UnchangedToast);
        // The empty string stays a VALUE, never Null.
        let ins = frame(&[
            b"I",
            &42u32.to_be_bytes(),
            b"N",
            &1u16.to_be_bytes(),
            b"t",
            &0u32.to_be_bytes(),
        ]);
        let PgoMessage::Insert { new, .. } = dec(&ins, false, &RelOids::new()).unwrap() else {
            panic!()
        };
        assert_eq!(new.view(0), Cellv::Text(b""));
        assert_ne!(new.view(0), Cellv::Null);
    }

    #[test]
    fn truncate_carries_all_relations() {
        let t = frame(&[
            b"T",
            &2u32.to_be_bytes(),
            &[3u8],
            &42u32.to_be_bytes(),
            &43u32.to_be_bytes(),
        ]);
        assert_eq!(
            dec(&t, false, &RelOids::new()).unwrap(),
            PgoMessage::Truncate {
                rel_ids: vec![42, 43],
                cascade: true,
                restart_identity: true
            }
        );
    }

    #[test]
    fn binary_cells_render_to_the_exact_text_plane() {
        // Insert for rel 42 (int8, text, numeric): b(int8 7), t("x"), b(numeric 1234.50).
        let mut numeric = Vec::new();
        numeric.extend(2u16.to_be_bytes()); // ndigits
        numeric.extend(0i16.to_be_bytes()); // weight
        numeric.extend(0u16.to_be_bytes()); // sign +
        numeric.extend(2u16.to_be_bytes()); // dscale
        numeric.extend(1234u16.to_be_bytes());
        numeric.extend(5000u16.to_be_bytes());
        let ins = frame(&[
            b"I",
            &42u32.to_be_bytes(),
            b"N",
            &3u16.to_be_bytes(),
            b"b",
            &8u32.to_be_bytes(),
            &7i64.to_be_bytes(),
            b"t",
            &1u32.to_be_bytes(),
            b"x",
            b"b",
            &(numeric.len() as u32).to_be_bytes(),
            &numeric,
        ]);
        let mut oids = RelOids::new();
        oids.insert(42, Arc::new(vec![20, 25, 1700]));
        let PgoMessage::Insert { new, .. } = dec(&ins, false, &oids).unwrap() else {
            panic!()
        };
        assert_eq!(new.view(0), Cellv::Text(b"7"));
        assert_eq!(new.view(1), Cellv::Text(b"x"));
        assert_eq!(new.view(2), Cellv::Text(b"1234.50"));
        // Without the relation's OIDs the same payload fails loudly.
        assert!(dec(&ins, false, &RelOids::new()).is_err());
    }

    #[test]
    fn lsn_text_roundtrips() {
        assert_eq!(lsn_to_string(0x1_0000_002A), "1/2A");
        assert_eq!(lsn_from_string("1/2A").unwrap(), 0x1_0000_002A);
        assert_eq!(lsn_from_string("0/0").unwrap(), 0);
        assert!(lsn_from_string("nope").is_err());
    }
}
