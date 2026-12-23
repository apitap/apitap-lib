//! PG binary COPY → Arrow columnar batch builders (no arrow crate — the
//! buffers are laid out exactly as the Arrow C Data Interface wants them
//! and exported by py-apitap's hand-rolled FFI). Modeled 1:1 on
//! [`crate::wire::bqparquet`]'s bounds-first two-pass tuple walk; the
//! decode arms share `wire::pgcopy`'s helpers (PG epochs, NUMERIC→i128).

use crate::error::{Error, Result};
use crate::plan::Delivered;
use crate::wire::pgcopy::{numeric_to_scaled_i128, PG_EPOCH_DAYS, PG_EPOCH_MICROS};

/// The v1 Arrow type vocabulary. Everything [`arrow_kind`] can't place
/// falls back to `::text` in the SELECT (and lands here as `Utf8`).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ArrowKind {
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    /// Arrow decimal128 with the DECLARED precision/scale.
    Decimal {
        p: u8,
        s: i8,
    },
    Date32,
    /// timestamptz — micros since Unix epoch, tz "UTC" in the schema.
    TimestampUtc,
    /// timestamp — micros since Unix epoch, no tz.
    TimestampNaive,
    /// text/json/jsonb/uuid(hyphenated)/fallback ::text.
    Utf8,
    /// bytea.
    Binary,
}

/// Map a delivered wire type onto the v1 Arrow vocabulary. `None` means
/// the caller must rewrite the column's SELECT to `::text` (Utf8 lane).
pub fn arrow_kind(d: &Delivered) -> Option<ArrowKind> {
    Some(match d {
        Delivered::Int { bytes: 1 | 2, .. } => ArrowKind::Int16,
        Delivered::Int { bytes: 4, .. } => ArrowKind::Int32,
        Delivered::Int { .. } => ArrowKind::Int64,
        Delivered::Float32 => ArrowKind::Float32,
        Delivered::Float64 => ArrowKind::Float64,
        Delivered::Bool => ArrowKind::Bool,
        // Unconstrained NUMERIC has no exact width, >38 digits exceed i128.
        // A scale above the precision (Postgres `NUMERIC(3,5)`: |v| < 0.001,
        // five fractional digits) widens the precision instead of clamping
        // the scale — clamping truncated every value (MASTER review M-45).
        Delivered::Decimal { p, s } => {
            let p = (*p).max(*s);
            if p == 0 || p > 38 {
                return None;
            }
            ArrowKind::Decimal {
                p: p as u8,
                s: *s as i8,
            }
        }
        Delivered::Date => ArrowKind::Date32,
        Delivered::DateTime { utc: true } => ArrowKind::TimestampUtc,
        Delivered::DateTime { utc: false } => ArrowKind::TimestampNaive,
        Delivered::Text => ArrowKind::Utf8,
        // jsonb's 0x01 version byte and uuid's raw 16 bytes must not reach
        // the Utf8 passthrough — the planner rewrites both to ::text.
        Delivered::Json | Delivered::Uuid => return None,
        Delivered::Bytes => ArrowKind::Binary,
    })
}

/// One sealed column, buffers in Arrow C layout (validity bitmap LSB-first;
/// utf8/binary carry i32 offsets starting at 0).
#[derive(Debug, Clone, PartialEq)]
pub enum FinishedCol {
    I16 {
        validity: Option<Vec<u8>>,
        data: Vec<i16>,
    },
    I32 {
        validity: Option<Vec<u8>>,
        data: Vec<i32>,
    },
    I64 {
        validity: Option<Vec<u8>>,
        data: Vec<i64>,
    },
    F32 {
        validity: Option<Vec<u8>>,
        data: Vec<f32>,
    },
    F64 {
        validity: Option<Vec<u8>>,
        data: Vec<f64>,
    },
    /// Data is ALSO a bitmap for bool.
    Bool {
        validity: Option<Vec<u8>>,
        data: Vec<u8>,
    },
    Dec128 {
        validity: Option<Vec<u8>>,
        data: Vec<i128>,
    },
    Utf8 {
        validity: Option<Vec<u8>>,
        offsets: Vec<i32>,
        data: Vec<u8>,
    },
    Bin {
        validity: Option<Vec<u8>>,
        offsets: Vec<i32>,
        data: Vec<u8>,
    },
}

/// One sealed batch: `rows` rows across `cols` (parallel to the schema).
#[derive(Debug, Clone, PartialEq)]
pub struct ArrowBatch {
    pub rows: usize,
    pub cols: Vec<FinishedCol>,
    pub pre_gids: Option<Vec<u16>>,
}

impl ArrowBatch {
    /// The bytes its columns hold (their buffers' capacities).
    pub fn bytes(&self) -> usize {
        fn v<T>(x: &[T], cap: usize) -> usize {
            let _ = x;
            cap * std::mem::size_of::<T>()
        }
        let bm = |b: &Option<Vec<u8>>| b.as_ref().map_or(0, Vec::capacity);
        self.cols
            .iter()
            .map(|c| match c {
                FinishedCol::I16 { validity, data } => bm(validity) + v(data, data.capacity()),
                FinishedCol::I32 { validity, data } => bm(validity) + v(data, data.capacity()),
                FinishedCol::I64 { validity, data } => bm(validity) + v(data, data.capacity()),
                FinishedCol::F32 { validity, data } => bm(validity) + v(data, data.capacity()),
                FinishedCol::F64 { validity, data } => bm(validity) + v(data, data.capacity()),
                FinishedCol::Bool { validity, data } => bm(validity) + data.capacity(),
                FinishedCol::Dec128 { validity, data } => bm(validity) + v(data, data.capacity()),
                FinishedCol::Utf8 { validity, offsets, data } | FinishedCol::Bin { validity, offsets, data } => bm(validity) + 4 * offsets.capacity() + data.capacity(),
                #[allow(unreachable_patterns)]
                _ => 0,
            })
            .sum::<usize>()
            + self.pre_gids.as_ref().map_or(0, |v| v.capacity() * std::mem::size_of::<u16>())
    }
}

// ============================================================================
// Column builders
// ============================================================================

const POW10_I128: [i128; 23] = {
    let mut t = [1i128; 23];
    let mut i = 1;
    while i < 23 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};

/// Fast safe-Rust PG binary NUMERIC → scaled `i128` for the common `ndigits <= 4`,
/// `dscale == scale` shape (e.g. `NUMERIC(15,2)`, `NUMERIC(18,4)`). Accumulates up
/// to 4 base-10000 groups (`< 10^16`) in `u64` and scales once directly to `scale`
/// without `i128` division or double-shifting. Returns `None` for any exotic shape
/// (NaN/Inf, `ndigits > 4`, `dscale != scale`, corrupt digit `>= 10_000`, overflow)
/// so the caller defers to `numeric_to_scaled_i128` as the exact oracle.
#[inline]
pub(crate) fn decode_pg_numeric_i128(f: &[u8], scale: u32) -> Result<i128> {
    match pg_numeric_fast_i128(f, scale) {
        Some(v) => Ok(v),
        None => numeric_to_scaled_i128(f, scale),
    }
}

#[inline]
pub(crate) fn pg_numeric_fast_i128(f: &[u8], scale: u32) -> Option<i128> {
    if f.len() < 8 {
        return None;
    }
    let hdr = u64::from_be_bytes([f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7]]);
    let ndigits = (hdr >> 48) as u16;
    let sign = (hdr >> 16) as u16;
    let dscale = (hdr & 0xFFFF) as u32;
    if ndigits > 4 || (sign != 0x0000 && sign != 0x4000) || dscale != scale {
        return None;
    }
    let nd = ndigits as usize;
    if f.len() != 8 + nd * 2 {
        return None;
    }
    if nd == 0 {
        return Some(0);
    }
    let weight = ((hdr >> 32) as u16) as i16 as i32;
    let mut acc: u64 = 0;
    for k in 0..nd {
        let g = u16::from_be_bytes([f[8 + k * 2], f[9 + k * 2]]);
        if g >= 10_000 {
            return None;
        }
        acc = acc * 10_000 + g as u64;
    }
    let exp10 = (weight - nd as i32 + 1) * 4 + dscale as i32;
    let v = if exp10 >= 0 {
        if exp10 > 22 {
            return None;
        }
        match exp10 {
            0 => i128::from(acc),
            1 => i128::from(acc * 10),
            2 => i128::from(acc * 100),
            3 => i128::from(acc * 1000),
            _ => (acc as i128) * POW10_I128[exp10 as usize],
        }
    } else {
        let k = (-exp10) as u32;
        i128::from(match k {
            1 => acc / 10,
            2 => acc / 100,
            3 => acc / 1000,
            4 => acc / 10_000,
            5..=19 => acc / 10u64.pow(k),
            _ => 0,
        })
    };
    Some(if sign == 0x4000 { -v } else { v })
}

/// Safe 8-byte ASCII fast-scan before delegating any non-ASCII tail to
/// `std::str::from_utf8`. Returns the exact same `Utf8Error` on invalid bytes.
#[inline]
pub(crate) fn validate_utf8_fast(d: &[u8]) -> std::result::Result<(), std::str::Utf8Error> {
    let mut pos = 0usize;
    let mut chunks = d.chunks_exact(8);
    for ch in &mut chunks {
        let w = u64::from_ne_bytes([ch[0], ch[1], ch[2], ch[3], ch[4], ch[5], ch[6], ch[7]]);
        if (w & 0x8080_8080_8080_8080) != 0 {
            return std::str::from_utf8(&d[pos..]).map(|_| ());
        }
        pos += 8;
    }
    let rem = chunks.remainder();
    if rem.iter().all(|&b| b < 0x80) {
        return Ok(());
    }
    std::str::from_utf8(rem).map(|_| ())
}

fn bad(what: &str) -> Error {
    Error::Transfer(format!("pg binary COPY: unexpected {what}"))
}

/// A field's offset in the staging window, as the u32 the stage keeps. `as`
/// wrapped past 4 GiB to a smaller, still in-bounds offset: the wrong bytes,
/// decoded silently (P2).
#[inline]
fn stage_off(o: usize) -> Result<u32> {
    u32::try_from(o).map_err(|_| bad("staging window past 4 GiB"))
}

/// Append the bit for `row` (LSB-first). Rows arrive in order, so a fresh
/// byte is needed exactly when `row % 8 == 0`.
fn push_bit(bm: &mut Vec<u8>, row: usize, on: bool) {
    if row % 8 == 0 {
        bm.push(0);
    }
    if on {
        *bm.last_mut().expect("byte pushed above") |= 1 << (row % 8);
    }
}

/// `b` onto `d`. A short value (most text cells: codes, names, flags) is
/// copied with two overlapping loads and stores instead of a call into
/// libc's memcpy, which costs more than the copy at these lengths.
#[inline(always)]
fn put_bytes(d: &mut Vec<u8>, b: &[u8]) {
    let n = b.len();
    if n > 16 || n == 0 {
        d.extend_from_slice(b);
        return;
    }
    d.reserve(n);
    let at = d.len();
    // SAFETY: `reserve` made room for `n` bytes past `at`; every load reads
    // inside `b` and every store writes inside `d[at..at + n]` (the two
    // halves overlap when `n` is not a whole width), then the length covers
    // exactly the bytes written.
    unsafe {
        let src = b.as_ptr();
        let dst = d.as_mut_ptr().add(at);
        if n >= 8 {
            let lo = std::ptr::read_unaligned(src as *const u64);
            let hi = std::ptr::read_unaligned(src.add(n - 8) as *const u64);
            std::ptr::write_unaligned(dst as *mut u64, lo);
            std::ptr::write_unaligned(dst.add(n - 8) as *mut u64, hi);
        } else if n >= 4 {
            let lo = std::ptr::read_unaligned(src as *const u32);
            let hi = std::ptr::read_unaligned(src.add(n - 4) as *const u32);
            std::ptr::write_unaligned(dst as *mut u32, lo);
            std::ptr::write_unaligned(dst.add(n - 4) as *mut u32, hi);
        } else {
            *dst = *src;
            *dst.add(n / 2) = *src.add(n / 2);
            *dst.add(n - 1) = *src.add(n - 1);
        }
        d.set_len(at + n);
    }
}

/// Lazy validity: stays `None` until the first NULL (sealed as `None` =
/// all-valid, so a NULL-free column costs no bitmap at all).
fn mark(v: &mut Option<Vec<u8>>, row: usize, valid: bool) {
    match v {
        Some(bm) => push_bit(bm, row, valid),
        None if valid => {}
        None => {
            // First NULL: backfill `row` set bits, then this row's zero.
            let mut bm = vec![0xFF; row / 8];
            if row % 8 != 0 {
                bm.push((1u8 << (row % 8)) - 1);
            }
            push_bit(&mut bm, row, false);
            *v = Some(bm);
        }
    }
}

enum ColB {
    I16 {
        v: Option<Vec<u8>>,
        d: Vec<i16>,
    },
    I32 {
        v: Option<Vec<u8>>,
        d: Vec<i32>,
    },
    I64 {
        v: Option<Vec<u8>>,
        d: Vec<i64>,
    },
    F32 {
        v: Option<Vec<u8>>,
        d: Vec<f32>,
    },
    F64 {
        v: Option<Vec<u8>>,
        d: Vec<f64>,
    },
    /// Data bitmap, same LSB-first order as validity.
    Bool {
        v: Option<Vec<u8>>,
        d: Vec<u8>,
    },
    Dec {
        v: Option<Vec<u8>>,
        d: Vec<i128>,
        s: u32,
    },
    /// Days since Unix epoch (seals as I32).
    D32 {
        v: Option<Vec<u8>>,
        d: Vec<i32>,
    },
    /// Micros since Unix epoch (seals as I64; utc/naive decode identically).
    Ts {
        v: Option<Vec<u8>>,
        d: Vec<i64>,
    },
    Utf8 {
        v: Option<Vec<u8>>,
        off: Vec<i32>,
        d: Vec<u8>,
    },
    Bin {
        v: Option<Vec<u8>>,
        off: Vec<i32>,
        d: Vec<u8>,
    },
}

/// Fresh offsets vec: Arrow wants a leading 0 plus one entry per row.
fn offsets0(entries: usize) -> Vec<i32> {
    let mut o = Vec::with_capacity(entries);
    o.push(0);
    o
}

/// Adaptive re-reserve for the next batch's buffer: the batch that just
/// sealed ended at `last_bytes`, so reserve that plus 1/8 slack, clamped
/// to [4 KiB, 32 MiB]. A threshold seal fires when the columns together
/// hold ~batch_bytes, so sum(last_bytes) ≈ batch_bytes and the total
/// reservation stays near 1.13x batch_bytes — but skewed per column, so
/// a varlen column that eats most of the batch no longer pays geometric
/// growth reallocs against a uniform batch_bytes/ncols split.
fn adaptive(last_bytes: usize) -> usize {
    (last_bytes + last_bytes / 8).clamp(4096, 32 << 20)
}

impl ColB {
    /// `cap` = per-column byte budget (batch_bytes / ncols) for the FIRST
    /// batch only — there is no size history yet, so the budget splits
    /// uniformly. Every later batch re-reserves adaptively at seal.
    fn new(k: &ArrowKind, cap: usize) -> Self {
        match k {
            ArrowKind::Int16 => ColB::I16 {
                v: None,
                d: Vec::with_capacity(cap / 2),
            },
            ArrowKind::Int32 => ColB::I32 {
                v: None,
                d: Vec::with_capacity(cap / 4),
            },
            ArrowKind::Int64 => ColB::I64 {
                v: None,
                d: Vec::with_capacity(cap / 8),
            },
            ArrowKind::Float32 => ColB::F32 {
                v: None,
                d: Vec::with_capacity(cap / 4),
            },
            ArrowKind::Float64 => ColB::F64 {
                v: None,
                d: Vec::with_capacity(cap / 8),
            },
            ArrowKind::Bool => ColB::Bool {
                v: None,
                d: Vec::with_capacity(cap / 8),
            },
            ArrowKind::Decimal { s, .. } => ColB::Dec {
                v: None,
                d: Vec::with_capacity(cap / 16),
                s: (*s).max(0) as u32,
            },
            ArrowKind::Date32 => ColB::D32 {
                v: None,
                d: Vec::with_capacity(cap / 4),
            },
            ArrowKind::TimestampUtc | ArrowKind::TimestampNaive => ColB::Ts {
                v: None,
                d: Vec::with_capacity(cap / 8),
            },
            ArrowKind::Utf8 => ColB::Utf8 {
                v: None,
                off: offsets0(cap / 16 + 1),
                d: Vec::with_capacity(cap),
            },
            ArrowKind::Binary => ColB::Bin {
                v: None,
                off: offsets0(cap / 16 + 1),
                d: Vec::with_capacity(cap),
            },
        }
    }

    /// Resident bytes (data + offsets), for the batch seal gate.
    fn bytes(&self) -> usize {
        match self {
            ColB::I16 { d, .. } => d.len() * 2,
            ColB::I32 { d, .. } | ColB::D32 { d, .. } => d.len() * 4,
            ColB::I64 { d, .. } | ColB::Ts { d, .. } => d.len() * 8,
            ColB::F32 { d, .. } => d.len() * 4,
            ColB::F64 { d, .. } => d.len() * 8,
            ColB::Bool { d, .. } => d.len(),
            ColB::Dec { d, .. } => d.len() * 16,
            ColB::Utf8 { off, d, .. } | ColB::Bin { off, d, .. } => d.len() + off.len() * 4,
        }
    }

    /// Move the buffers out as-is and re-arm ADAPTIVELY: each fresh Vec
    /// pre-reserves from the sealed batch's FINAL byte size (+1/8 slack,
    /// clamped — see [`adaptive`]). Validity stays lazy (`None` until the
    /// first NULL), so it carries no pre-reserve to adapt.
    fn seal_reusing(&mut self, old: Option<FinishedCol>) -> FinishedCol {
        use std::mem::replace;
        match (self, old) {
            (ColB::I16 { v, d }, Some(FinishedCol::I16 { data: mut od, .. })) => {
                od.clear();
                FinishedCol::I16 { validity: v.take(), data: replace(d, od) }
            }
            (ColB::I32 { v, d } | ColB::D32 { v, d }, Some(FinishedCol::I32 { data: mut od, .. })) => {
                od.clear();
                FinishedCol::I32 { validity: v.take(), data: replace(d, od) }
            }
            (ColB::I64 { v, d } | ColB::Ts { v, d }, Some(FinishedCol::I64 { data: mut od, .. })) => {
                od.clear();
                FinishedCol::I64 { validity: v.take(), data: replace(d, od) }
            }
            (ColB::F32 { v, d }, Some(FinishedCol::F32 { data: mut od, .. })) => {
                od.clear();
                FinishedCol::F32 { validity: v.take(), data: replace(d, od) }
            }
            (ColB::F64 { v, d }, Some(FinishedCol::F64 { data: mut od, .. })) => {
                od.clear();
                FinishedCol::F64 { validity: v.take(), data: replace(d, od) }
            }
            (ColB::Bool { v, d }, Some(FinishedCol::Bool { data: mut od, .. })) => {
                od.clear();
                FinishedCol::Bool { validity: v.take(), data: replace(d, od) }
            }
            (ColB::Dec { v, d, .. }, Some(FinishedCol::Dec128 { data: mut od, .. })) => {
                od.clear();
                FinishedCol::Dec128 { validity: v.take(), data: replace(d, od) }
            }
            (ColB::Utf8 { v, off, d }, Some(FinishedCol::Utf8 { offsets: mut oo, data: mut od, .. })) => {
                oo.clear();
                oo.push(0);
                od.clear();
                FinishedCol::Utf8 {
                    validity: v.take(),
                    offsets: replace(off, oo),
                    data: replace(d, od),
                }
            }
            (ColB::Bin { v, off, d }, Some(FinishedCol::Bin { offsets: mut oo, data: mut od, .. })) => {
                oo.clear();
                oo.push(0);
                od.clear();
                FinishedCol::Bin {
                    validity: v.take(),
                    offsets: replace(off, oo),
                    data: replace(d, od),
                }
            }
            (col, _) => col.seal(),
        }
    }

    fn seal(&mut self) -> FinishedCol {
        use std::mem::replace;
        match self {
            ColB::I16 { v, d } => {
                let cap = adaptive(d.len() * 2) / 2;
                FinishedCol::I16 {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::I32 { v, d } | ColB::D32 { v, d } => {
                let cap = adaptive(d.len() * 4) / 4;
                FinishedCol::I32 {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::I64 { v, d } | ColB::Ts { v, d } => {
                let cap = adaptive(d.len() * 8) / 8;
                FinishedCol::I64 {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::F32 { v, d } => {
                let cap = adaptive(d.len() * 4) / 4;
                FinishedCol::F32 {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::F64 { v, d } => {
                let cap = adaptive(d.len() * 8) / 8;
                FinishedCol::F64 {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::Bool { v, d } => {
                let cap = adaptive(d.len());
                FinishedCol::Bool {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::Dec { v, d, .. } => {
                let cap = adaptive(d.len() * 16) / 16;
                FinishedCol::Dec128 {
                    validity: v.take(),
                    data: replace(d, Vec::with_capacity(cap)),
                }
            }
            ColB::Utf8 { v, off, d } => {
                let dcap = adaptive(d.len());
                let ocap = adaptive(off.len() * 4) / 4;
                FinishedCol::Utf8 {
                    validity: v.take(),
                    offsets: replace(off, offsets0(ocap)),
                    data: replace(d, Vec::with_capacity(dcap)),
                }
            }
            ColB::Bin { v, off, d } => {
                let dcap = adaptive(d.len());
                let ocap = adaptive(off.len() * 4) / 4;
                FinishedCol::Bin {
                    validity: v.take(),
                    offsets: replace(off, offsets0(ocap)),
                    data: replace(d, Vec::with_capacity(dcap)),
                }
            }
        }
    }
}

/// A row gate the decoder applies before it decodes a row (apitap.sql()'s
/// join): an integer column's value must be among `bits`, a set over
/// [lo, lo + 64 * bits.len()). A row whose key is NULL or not in the set is
/// dropped while it is still bytes, so its other columns (the NUMERIC ones
/// the probe would decode for nothing) are never decoded. The consumer
/// checks every row it gets again: a gate moves work, never the answer.
#[derive(Debug, Clone)]
enum GateStore {
    Bitmap(Vec<u64>),
    Direct4 { bytes: std::sync::Arc<Vec<u8>>, nkeys: usize },
    Direct8 { bytes: std::sync::Arc<Vec<u8>> },
    Direct16 { words: std::sync::Arc<Vec<u16>> },
}

pub(crate) enum GateView<'a> {
    Bitmap(&'a [u64]),
    Direct4(&'a [u8], usize),
    Direct8(&'a [u8]),
    Direct16(&'a [u16]),
}

#[derive(Debug)]
pub struct KeyGate {
    /// The column, by its place in the read (the builder's column).
    pub col: usize,
    /// True when this gate directly wraps the join build-side unique `Direct4/8/16` map
    /// so surviving rows can emit pre-resolved group IDs into `ArrowBatch::pre_gids`.
    pub is_build_map: bool,
    lo: i64,
    hi: i64,
    nset: u64,
    store: GateStore,
}

impl KeyGate {
    /// An empty gate over keys [lo, hi]; `None` for an empty or inverted range.
    pub fn new(col: usize, lo: i64, hi: i64) -> Option<KeyGate> {
        let span = u64::try_from(hi as i128 - lo as i128 + 1).ok().filter(|&n| n > 0)?;
        let words = usize::try_from(span.div_ceil(64)).ok()?;
        Some(KeyGate { col, is_build_map: false, lo, hi, nset: 0, store: GateStore::Bitmap(vec![0; words]) })
    }

    /// Zero-allocation gate sharing a `Direct4` build array (`0x0F` = empty nibble).
    pub fn from_direct4(col: usize, lo: i64, nkeys: usize, bytes: std::sync::Arc<Vec<u8>>, nset: u64) -> Option<KeyGate> {
        if nkeys == 0 || bytes.len() < nkeys.div_ceil(2) {
            return None;
        }
        let hi = i64::try_from(lo as i128 + nkeys as i128 - 1).ok()?;
        Some(KeyGate { col, is_build_map: false, lo, hi, nset, store: GateStore::Direct4 { bytes, nkeys } })
    }

    /// Zero-allocation gate sharing a `Direct8` build array (`u8::MAX` = empty).
    pub fn from_direct8(col: usize, lo: i64, bytes: std::sync::Arc<Vec<u8>>, nset: u64) -> Option<KeyGate> {
        let nkeys = bytes.len();
        if nkeys == 0 {
            return None;
        }
        let hi = i64::try_from(lo as i128 + nkeys as i128 - 1).ok()?;
        Some(KeyGate { col, is_build_map: false, lo, hi, nset, store: GateStore::Direct8 { bytes } })
    }

    /// Zero-allocation gate sharing a `Direct16` build array (`u16::MAX` = empty).
    pub fn from_direct16(col: usize, lo: i64, words: std::sync::Arc<Vec<u16>>, nset: u64) -> Option<KeyGate> {
        let nkeys = words.len();
        if nkeys == 0 {
            return None;
        }
        let hi = i64::try_from(lo as i128 + nkeys as i128 - 1).ok()?;
        Some(KeyGate { col, is_build_map: false, lo, hi, nset, store: GateStore::Direct16 { words } })
    }

    /// Mark this gate as wrapping the join build map directly (enables `pre_gids` carry).
    pub fn mark_build_map(mut self) -> Self {
        self.is_build_map = true;
        self
    }

    /// Inclusive `[lo, hi]` key bounds covered by this gate.
    #[inline]
    pub fn key_bounds(&self) -> (i64, i64) {
        (self.lo, self.hi)
    }

    /// Direct `(lo, hi, GateView)` view for tight branchless gate loops.
    #[inline]
    pub(crate) fn view(&self) -> (i64, i64, GateView<'_>) {
        let v = match &self.store {
            GateStore::Bitmap(b) => GateView::Bitmap(b),
            GateStore::Direct4 { bytes, nkeys } => GateView::Direct4(bytes, *nkeys),
            GateStore::Direct8 { bytes } => GateView::Direct8(bytes),
            GateStore::Direct16 { words } => GateView::Direct16(words),
        };
        (self.lo, self.hi, v)
    }

    /// Clone this gate pointing at a remapped wire column index.
    pub fn with_col(&self, col: usize) -> KeyGate {
        KeyGate { col, is_build_map: self.is_build_map, lo: self.lo, hi: self.hi, nset: self.nset, store: self.store.clone() }
    }

    /// Bytes a bitmap gate over this many keys holds.
    pub fn bytes_for(span: u64) -> u64 {
        span.div_ceil(64) * 8
    }

    /// Let key `k` through (a key outside the range is ignored).
    pub fn set(&mut self, k: i64) {
        if let GateStore::Bitmap(bits) = &mut self.store {
            let Ok(i) = u64::try_from(k as i128 - self.lo as i128) else { return };
            let Ok(i) = usize::try_from(i) else { return };
            if i >> 6 < bits.len() {
                let mask = 1u64 << (i & 63);
                if (bits[i >> 6] & mask) == 0 {
                    bits[i >> 6] |= mask;
                    self.nset += 1;
                }
            }
        }
    }

    #[inline]
    pub fn has(&self, k: i64) -> bool {
        if k < self.lo || k > self.hi {
            return false;
        }
        let i = (k as u64).wrapping_sub(self.lo as u64) as usize;
        match &self.store {
            GateStore::Bitmap(bits) => (i >> 6) < bits.len() && ((bits[i >> 6] >> (i & 63)) & 1) == 1,
            GateStore::Direct4 { bytes, nkeys } => i < *nkeys && ((bytes[i >> 1] >> ((i & 1) << 2)) & 0x0F) != 0x0F,
            GateStore::Direct8 { bytes } => i < bytes.len() && bytes[i] != u8::MAX,
            GateStore::Direct16 { words } => i < words.len() && words[i] != u16::MAX,
        }
    }

    /// Additional bytes owned solely by this gate (`0` for Arc-shared direct arrays already priced in `BuildMap`).
    pub fn bytes(&self) -> u64 {
        match &self.store {
            GateStore::Bitmap(bits) => 8 * bits.len() as u64,
            GateStore::Direct4 { .. } | GateStore::Direct8 { .. } | GateStore::Direct16 { .. } => 0,
        }
    }

    /// The share of the range it lets through (O(1)).
    pub fn density(&self) -> f64 {
        let denom = match &self.store {
            GateStore::Bitmap(bits) => (64 * bits.len()).max(1) as f64,
            GateStore::Direct4 { nkeys, .. } => (*nkeys).max(1) as f64,
            GateStore::Direct8 { bytes } => bytes.len().max(1) as f64,
            GateStore::Direct16 { words } => words.len().max(1) as f64,
        };
        self.nset as f64 / denom
    }

    /// Returns `true` iff at least one key in `[q_lo, q_hi]` is set in this gate.
    /// Used by `ice_read` to skip entire Parquet files and row groups with zero HTTP I/O.
    #[inline]
    pub fn any_in_range(&self, q_lo: i64, q_hi: i64) -> bool {
        if q_lo > q_hi || self.nset == 0 {
            return false;
        }
        let gate_lo = self.lo as i128;
        let gate_hi = self.hi as i128;
        let lo = (q_lo as i128).max(gate_lo);
        let hi = (q_hi as i128).min(gate_hi);
        if lo > hi {
            return false;
        }
        let start_idx = (lo - gate_lo) as usize;
        let end_idx = (hi - gate_lo) as usize;
        match &self.store {
            GateStore::Bitmap(bits) => {
                if bits.is_empty() {
                    return false;
                }
                let start_word = start_idx >> 6;
                let end_word = end_idx >> 6;
                let first_mask = !0u64 << (start_idx & 63);
                let last_mask = !0u64 >> (63 - (end_idx & 63));
                if start_word == end_word {
                    return (bits[start_word] & first_mask & last_mask) != 0;
                }
                if (bits[start_word] & first_mask) != 0 {
                    return true;
                }
                for &w in &bits[start_word + 1..end_word] {
                    if w != 0 {
                        return true;
                    }
                }
                (bits[end_word] & last_mask) != 0
            }
            GateStore::Direct4 { bytes, .. } => {
                let mut i = start_idx;
                if (i & 1) == 1 {
                    if (bytes[i >> 1] >> 4) != 0x0F {
                        return true;
                    }
                    i += 1;
                    if i > end_idx {
                        return false;
                    }
                }
                let b_start = i >> 1;
                let b_end = (end_idx + 1) >> 1;
                let slice = &bytes[b_start..b_end];
                let mut chunks = slice.chunks_exact(8);
                for ch in &mut chunks {
                    if u64::from_ne_bytes(ch.try_into().unwrap()) != u64::MAX {
                        return true;
                    }
                }
                if chunks.remainder().iter().any(|&b| b != 0xFF) {
                    return true;
                }
                if (end_idx & 1) == 0 {
                    (bytes[end_idx >> 1] & 0x0F) != 0x0F
                } else {
                    false
                }
            }
            GateStore::Direct8 { bytes } => {
                let slice = &bytes[start_idx..=end_idx];
                let mut chunks = slice.chunks_exact(8);
                for ch in &mut chunks {
                    if u64::from_ne_bytes(ch.try_into().unwrap()) != u64::MAX {
                        return true;
                    }
                }
                chunks.remainder().iter().any(|&b| b != u8::MAX)
            }
            GateStore::Direct16 { words } => {
                words[start_idx..=end_idx].iter().any(|&w| w != u16::MAX)
            }
        }
    }
}

// ============================================================================
// Streaming builder: COPY-binary chunks in → sealed ArrowBatches out
// ============================================================================

/// Per-worker streaming builder: feed raw COPY-binary bytes as a sequence
/// of SPANS (19-byte header, tuples, 0xFFFF trailer — then possibly the
/// next span's header). One synthetic-stream worker feed is simply the
/// one-span case. Seals a batch whenever ~`batch_bytes` accumulated.
/// Where a varlen column seals its batch regardless of the byte target
/// (N28). `to_polars()` asks for one unbounded batch per worker, and Arrow
/// `utf8`/`binary` address only `i32::MAX` bytes: a worker holding more than
/// 2 GiB of one text column was refused at seal, after the whole scan, at any
/// memory size. Half the limit leaves one push of headroom — a COPY chunk,
/// or the 64 rows the MySQL workers take between checks.
const VARLEN_SEAL: usize = 1 << 30;

pub struct BatchBuilder {
    cols: Vec<ColB>,
    batch_bytes: usize,
    /// A varlen column's data past this seals the batch whatever
    /// `batch_bytes` says ([`VARLEN_SEAL`]); a field so a test can lower it.
    varlen_seal: usize,
    /// Rows in the current (unsealed) batch.
    rows: usize,
    rows_sealed: u64,
    // -- COPY framing state (bounds-first; see bqparquet's module docs).
    // `buf` holds ONLY the unconsumed tail (header-in-progress or one
    // straddling tuple) — chunks are otherwise walked in place.
    buf: Vec<u8>,
    /// Inside a span (header consumed, trailer not yet seen).
    in_span: bool,
    // -- micro-batch transpose staging: (offset, len) per field for up to
    // ST_K complete tuples, COLUMN-major. The decode then runs per COLUMN:
    // one variant dispatch per column per micro-batch instead of per field
    // per row — the per-field jump table alone profiled ~10% of a 0.5-core
    // read, and the tight per-column loops vectorize.
    st_off: Vec<u32>,
    st_len: Vec<i32>,
    st_rows: usize,
    /// Framed mode ([`Self::push_framed`]): payload bytes remaining of the
    /// current CopyData message — 0 means the next bytes are a 5-byte
    /// message header.
    fr_left: usize,
    /// Row gates ([`KeyGate`]), all of which a row must pass to be decoded.
    gates: Vec<std::sync::Arc<KeyGate>>,
    /// Same gates indexed directly by wire column (`0..cols.len()`) for O(1)
    /// lookup inside [`Self::gate_skips`].
    gates_by_col: Vec<Vec<std::sync::Arc<KeyGate>>>,
    /// Rows the gates dropped.
    gated: u64,
    /// The highest column a gate reads (the framed skip walks to it only).
    gate_max: usize,
    /// Framed tuples seen to end exactly at their CopyData message's end
    /// (Postgres sends a row per message; the protocol does not promise it).
    one_row_msgs: u32,
    /// A message held more than a row: no message is skipped whole again.
    multi_row: bool,
    recycle: Option<std::sync::Arc<std::sync::Mutex<Vec<ArrowBatch>>>>,
}

/// One decoded cell for the row-major append surface
/// ([`BatchBuilder::append_cell`]). Lifetimes borrow the source's wire
/// buffer — varlen bytes copy exactly once, into the column buffer.
pub enum CellVal<'a> {
    Null,
    I16(i16),
    I32(i32),
    I64(i64),
    F32(f32),
    F64(f64),
    Bool(bool),
    Dec128(i128),
    /// Days since the Unix epoch (Date32 column).
    DateDays(i32),
    /// Micros since the Unix epoch (either timestamp column).
    TsMicros(i64),
    Str(&'a [u8]),
    Bin(&'a [u8]),
}

/// Why [`BatchBuilder::push_framed`] returned.
pub enum FramedPush {
    /// Consumed up to an element that needs more bytes — REFILL the window
    /// (append more data after the unconsumed tail) and call again. The
    /// window owner must GROW on zero progress; a fixed re-lease of the
    /// same bytes would spin (the fill_buf lease bug this replaced).
    NeedMore,
    /// A non-CopyData message header starts at the consumed offset — the
    /// wire layer handles it (CommandComplete, ReadyForQuery, …).
    Control,
    /// A tuple straddles CopyData messages (bytes not contiguous): the
    /// caller falls back to the copying plane, resuming INSIDE the current
    /// payload with this many bytes left. Never observed from Postgres
    /// (one row per message), but the protocol does not forbid it.
    Straddle(usize),
}

/// Tuples staged per micro-batch. 15 cols × 64 × 8 B ≈ 7.7 KB of staging —
/// comfortably L1-resident next to the wire window it points into.
///
/// SWEPT 2026-08-08 and left alone: 64 vs 128 on the 10M × 15-col read leg
/// @0.5cpu/256MB, 3 interleaved rounds with the installed binary md5-verified
/// per leg, medians 13.6 s / 7.3 s CPU (64) vs 13.5 s / 7.2 s (128) — 0.7%,
/// under the lane wall, and round 3 flipped sign. A first sweep did show a
/// 3/3 win for 128; it was an artifact of a harness whose wheel swap silently
/// no-op'd (pip rejects a renamed wheel), so all three legs ran ONE binary.
const ST_K: usize = 64;

/// Why the FRAMED staging stopped.
enum StageStopF {
    /// ST_K tuples staged — decode and stage again.
    Full,
    /// Window exhausted mid-element — refill (append) and call again.
    NeedMore,
    /// A non-CopyData header at the returned offset.
    Control,
    /// Tuple bytes are split across CopyData messages — fall back.
    Straddle,
    /// The span trailer marker is next (not consumed).
    Trailer,
}

/// Why `stage_tuples` stopped.
enum StageStop {
    /// ST_K tuples staged — decode and stage again.
    Full,
    /// Data ran out mid-tuple — decode what staged, keep the tail.
    Incomplete,
    /// The next item is the span trailer (not consumed).
    Trailer,
}

impl BatchBuilder {
    pub fn new(kinds: Vec<ArrowKind>, batch_bytes: usize) -> Self {
        // First-batch reserve only (no size history yet): a uniform
        // batch_bytes/ncols split, clamped — a huge batch_bytes (the
        // materialize fast path never seals mid-stream) must not
        // pre-allocate huge Vecs. Each seal then re-reserves per column
        // from that column's actual final sizes (see ColB::seal).
        let cap = (batch_bytes / kinds.len().max(1)).min(32 << 20);
        Self {
            cols: kinds.iter().map(|k| ColB::new(k, cap)).collect(),
            batch_bytes,
            varlen_seal: VARLEN_SEAL,
            rows: 0,
            rows_sealed: 0,
            buf: Vec::with_capacity(64 << 10),
            in_span: false,
            st_off: vec![0; kinds.len() * ST_K],
            st_len: vec![0; kinds.len() * ST_K],
            st_rows: 0,
            fr_left: 0,
            gates: Vec::new(),
            gates_by_col: Vec::new(),
            gated: 0,
            gate_max: 0,
            one_row_msgs: 0,
            multi_row: false,
            recycle: None,
        }
    }

    /// Attach a shared warm batch buffer pool so `seal()` reuses returned
    /// column `Vec`s instead of allocating fresh `>128 KiB` mmap buffers.
    pub fn set_recycle(&mut self, pool: std::sync::Arc<std::sync::Mutex<Vec<ArrowBatch>>>) {
        self.recycle = Some(pool);
    }

    /// Gate the rows this builder decodes ([`KeyGate`]): a gate over a
    /// column that is not an integer one is left out.
    pub fn set_gates(&mut self, gates: &[std::sync::Arc<KeyGate>]) {
        self.gates = gates
            .iter()
            .filter(|g| matches!(self.cols.get(g.col), Some(ColB::I16 { .. } | ColB::I32 { .. } | ColB::I64 { .. })))
            .cloned()
            .collect();
        self.gate_max = self.gates.iter().map(|g| g.col).max().unwrap_or(0);
        self.gates_by_col = vec![Vec::new(); self.cols.len()];
        for g in &self.gates {
            if g.col < self.gates_by_col.len() {
                self.gates_by_col[g.col].push(std::sync::Arc::clone(g));
            }
        }
    }

    /// Framed mode: whether the tuple at `pos` (its message whole in `win`,
    /// `left` bytes) fails a gate, read off the fields up to the last gated
    /// one only. `None` when that cannot be told cheaply (the staging then
    /// walks the tuple as ever and the decode's gate decides).
    #[inline]
    fn gate_skips(&self, win: &[u8], pos: usize, left: usize) -> Option<bool> {
        let pe = pos + left;
        let mut o = pos + 2;
        for c in 0..=self.gate_max {
            let len = i32::from_be_bytes(win.get(o..o + 4)?.try_into().ok()?);
            o += 4;
            let f = if len == -1 {
                None
            } else {
                let l = usize::try_from(len).ok()?;
                if o + l > pe {
                    return None;
                }
                let f = &win[o..o + l];
                o += l;
                Some(f)
            };
            let cg = &self.gates_by_col[c];
            if cg.is_empty() {
                continue;
            }
            let v = match f {
                None => return Some(true),
                Some(f) => match f.len() {
                    2 => i64::from(i16::from_be_bytes([f[0], f[1]])),
                    4 => i64::from(i32::from_be_bytes([f[0], f[1], f[2], f[3]])),
                    8 => i64::from_be_bytes([f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7]]),
                    _ => return None,
                },
            };
            for g in cg {
                if !g.has(v) {
                    return Some(true);
                }
            }
        }
        Some(false)
    }

    /// Rows the gates dropped so far.
    pub fn gated(&self) -> u64 {
        self.gated
    }

    /// The gates over the staged micro-batch: the rows they drop leave the
    /// staging (each column's (offset, len) list closes up), so the decode
    /// below sees only the rows that passed.
    fn gate_staged(&mut self, data: &[u8]) {
        let n = self.st_rows;
        let mut keep = [true; ST_K];
        let mut m = n;
        for g in &self.gates {
            let base = g.col * ST_K;
            for k in 0..n {
                if !keep[k] {
                    continue;
                }
                let len = self.st_len[base + k];
                let off = self.st_off[base + k] as usize;
                let v = match (len, data.get(off..off + len.max(0) as usize)) {
                    (-1, _) => None,
                    (2, Some(f)) => Some(i64::from(i16::from_be_bytes([f[0], f[1]]))),
                    (4, Some(f)) => Some(i64::from(i32::from_be_bytes([f[0], f[1], f[2], f[3]]))),
                    (8, Some(f)) => Some(i64::from_be_bytes([f[0], f[1], f[2], f[3], f[4], f[5], f[6], f[7]])),
                    // A width the decode refuses: kept, for it to say so.
                    _ => continue,
                };
                if !v.is_some_and(|v| g.has(v)) {
                    keep[k] = false;
                    m -= 1;
                }
            }
        }
        if m == n {
            return;
        }
        for c in 0..self.cols.len() {
            let base = c * ST_K;
            let mut j = 0;
            for k in 0..n {
                if keep[k] {
                    self.st_off[base + j] = self.st_off[base + k];
                    self.st_len[base + j] = self.st_len[base + k];
                    j += 1;
                }
            }
        }
        self.gated += (n - m) as u64;
        self.st_rows = m;
    }

    /// [`Self::append_cell`] of an `i16`, matched once against the column.
    #[inline]
    pub fn append_i16(&mut self, c: usize, x: i16) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::I16 { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::I16(x)),
        }
    }

    /// [`Self::append_cell`] of an `i32`, matched once against the column.
    #[inline]
    pub fn append_i32(&mut self, c: usize, x: i32) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::I32 { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::I32(x)),
        }
    }

    /// [`Self::append_cell`] of an `i64`, the column's own kind matched
    /// once (the hot lanes call this per cell; a `CellVal` is a 32-byte
    /// value matched again against the column).
    #[inline]
    pub fn append_i64(&mut self, c: usize, x: i64) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::I64 { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::I64(x)),
        }
    }

    /// [`Self::append_cell`] of an `f32`, matched once against the column.
    #[inline]
    pub fn append_f32(&mut self, c: usize, x: f32) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::F32 { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::F32(x)),
        }
    }

    /// [`Self::append_cell`] of an `f64`, matched once against the column.
    #[inline]
    pub fn append_f64(&mut self, c: usize, x: f64) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::F64 { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::F64(x)),
        }
    }

    /// [`Self::append_cell`] of a `bool`, matched once against the column.
    #[inline]
    pub fn append_bool(&mut self, c: usize, x: bool) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::Bool { v, d } => {
                push_bit(d, r, x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::Bool(x)),
        }
    }

    /// [`Self::append_cell`] of a scaled `i128` decimal, matched once.
    #[inline]
    pub fn append_dec128(&mut self, c: usize, x: i128) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::Dec { v, d, .. } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::Dec128(x)),
        }
    }

    /// [`Self::append_cell`] of a date (days since Unix epoch), matched once.
    #[inline]
    pub fn append_date_days(&mut self, c: usize, x: i32) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::D32 { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::DateDays(x)),
        }
    }

    /// [`Self::append_cell`] of a timestamp (micros since Unix epoch).
    #[inline]
    pub fn append_ts_micros(&mut self, c: usize, x: i64) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::Ts { v, d } => {
                d.push(x);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::TsMicros(x)),
        }
    }

    /// [`Self::append_cell`] of a text value, as [`Self::append_i64`].
    #[inline]
    pub fn append_str(&mut self, c: usize, b: &[u8]) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::Utf8 { v, off, d } => {
                put_bytes(d, b);
                off.push(d.len() as i32);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::Str(b)),
        }
    }

    /// [`Self::append_cell`] of a binary value, as [`Self::append_str`].
    #[inline]
    pub fn append_bin(&mut self, c: usize, b: &[u8]) {
        let r = self.rows;
        match &mut self.cols[c] {
            ColB::Bin { v, off, d } => {
                put_bytes(d, b);
                off.push(d.len() as i32);
                mark(v, r, true);
            }
            _ => self.append_cell(c, CellVal::Bin(b)),
        }
    }

    /// [`Self::append_cell`] of a NULL value.
    #[inline]
    pub fn append_null(&mut self, c: usize) {
        self.append_cell(c, CellVal::Null);
    }

    /// Append one already-decoded cell of the CURRENT row (columns in
    /// order, then [`Self::row_done`]) — the row-major surface for sources
    /// that decode their own wire (MySQL binary protocol). Varlen values
    /// land in the column buffer in ONE copy; there is no intermediate
    /// COPY stream, no bounds walk, no staging. The variant must match the
    /// column's kind — encoders and kinds derive from the same plan, so a
    /// mismatch is a construction bug and panics loudly.
    #[inline]
    pub fn append_cell(&mut self, c: usize, val: CellVal) {
        let r = self.rows;
        match (&mut self.cols[c], val) {
            (ColB::I16 { v, d }, CellVal::I16(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::I32 { v, d }, CellVal::I32(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::I64 { v, d }, CellVal::I64(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::F32 { v, d }, CellVal::F32(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::F64 { v, d }, CellVal::F64(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::Bool { v, d }, CellVal::Bool(x)) => {
                push_bit(d, r, x);
                mark(v, r, true);
            }
            (ColB::Dec { v, d, .. }, CellVal::Dec128(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::D32 { v, d }, CellVal::DateDays(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::Ts { v, d }, CellVal::TsMicros(x)) => {
                d.push(x);
                mark(v, r, true);
            }
            (ColB::Utf8 { v, off, d }, CellVal::Str(b)) => {
                put_bytes(d, b);
                off.push(d.len() as i32);
                mark(v, r, true);
            }
            (ColB::Bin { v, off, d }, CellVal::Bin(b)) => {
                put_bytes(d, b);
                off.push(d.len() as i32);
                mark(v, r, true);
            }
            (col, CellVal::Null) => match col {
                ColB::I16 { v, d } => {
                    d.push(0);
                    mark(v, r, false);
                }
                ColB::I32 { v, d } | ColB::D32 { v, d } => {
                    d.push(0);
                    mark(v, r, false);
                }
                ColB::I64 { v, d } | ColB::Ts { v, d } => {
                    d.push(0);
                    mark(v, r, false);
                }
                ColB::F32 { v, d } => {
                    d.push(0.0);
                    mark(v, r, false);
                }
                ColB::F64 { v, d } => {
                    d.push(0.0);
                    mark(v, r, false);
                }
                ColB::Bool { v, d } => {
                    push_bit(d, r, false);
                    mark(v, r, false);
                }
                ColB::Dec { v, d, .. } => {
                    d.push(0);
                    mark(v, r, false);
                }
                ColB::Utf8 { v, off, d } | ColB::Bin { v, off, d } => {
                    off.push(d.len() as i32);
                    mark(v, r, false);
                }
            },
            _ => unreachable!("append_cell: cell/kind mismatch (planner bug)"),
        }
    }

    /// Close the current row (every column appended exactly once). Seal
    /// checks stay with the caller ([`Self::take_ready`] at its own
    /// cadence — `acc_bytes` sums every column, too hot for every row).
    #[inline]
    pub fn row_done(&mut self) {
        self.rows += 1;
    }

    /// Framed-window entry: `win` is the RAW wire window — CopyData headers
    /// still embedded. Stages and decodes tuples in place, skipping the
    /// 5-byte 'd' headers inline (`fr_left` counts down each payload; one
    /// payload is one row from Postgres, so headers land on tuple
    /// boundaries). The buffered-tail path is NOT used here: an element
    /// that runs past the window edge is left unconsumed and the caller
    /// refills (appending — see [`FramedPush::NeedMore`]).
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub fn push_framed(&mut self, win: &[u8]) -> Result<(usize, FramedPush)> {
        debug_assert!(self.buf.is_empty(), "framed and buffered modes don't mix");
        let mut pos = 0usize;
        loop {
            // Frame layer: position ourselves inside a 'd' payload.
            if self.fr_left == 0 {
                if win.len() - pos < 5 {
                    return Ok((pos, FramedPush::NeedMore));
                }
                if win[pos] != b'd' {
                    return Ok((pos, FramedPush::Control));
                }
                let len = u32::from_be_bytes(win[pos + 1..pos + 5].try_into().unwrap()) as usize;
                if len < 4 {
                    return Err(Error::Transfer("copy_out: bad message length".into()));
                }
                pos += 5;
                self.fr_left = len - 4;
                continue;
            }
            let payload_end = (pos + self.fr_left).min(win.len());
            // Span layer: header/trailer arrive as their own small payloads.
            if !self.in_span {
                let b = &win[pos..payload_end];
                if b.len() < 19 {
                    if pos + self.fr_left > win.len() {
                        return Ok((pos, FramedPush::NeedMore));
                    }
                    let left = self.fr_left;
                    self.fr_left = 0;
                    return Ok((pos, FramedPush::Straddle(left)));
                }
                if &b[..11] != b"PGCOPY\n\xff\r\n\0" {
                    return Err(Error::Transfer("pg binary COPY: bad header".into()));
                }
                let ext = u32::from_be_bytes(b[15..19].try_into().unwrap()) as usize;
                if b.len() < 19 + ext {
                    if pos + self.fr_left > win.len() {
                        return Ok((pos, FramedPush::NeedMore));
                    }
                    let left = self.fr_left;
                    self.fr_left = 0;
                    return Ok((pos, FramedPush::Straddle(left)));
                }
                pos += 19 + ext;
                self.fr_left -= 19 + ext;
                self.in_span = true;
                continue;
            }
            // Tuple layer: stage up to ST_K rows ACROSS payloads (the
            // staging hops 'd' headers itself — one payload is one row).
            let (end, stop) = self.stage_framed(win, pos)?;
            if self.st_rows > 0 {
                self.decode_staged(win)?;
            }
            pos = end;
            match stop {
                StageStopF::Full => {}
                StageStopF::NeedMore => return Ok((pos, FramedPush::NeedMore)),
                StageStopF::Control => return Ok((pos, FramedPush::Control)),
                StageStopF::Straddle => {
                    let left = self.fr_left;
                    self.fr_left = 0;
                    return Ok((pos, FramedPush::Straddle(left)));
                }
                StageStopF::Trailer => {
                    if self.fr_left < 2 {
                        let left = self.fr_left;
                        self.fr_left = 0;
                        return Ok((pos, FramedPush::Straddle(left)));
                    }
                    pos += 2;
                    self.fr_left -= 2;
                    self.in_span = false;
                }
            }
        }
    }

    /// Consume one raw chunk. Complete tuples decode into the column
    /// builders; a partial tail is buffered for the next chunk (bounds-
    /// first two-pass — a tuple split across chunks never rolls back).
    ///
    /// The chunk is walked IN PLACE: `self.buf` only ever holds the header
    /// (until complete) or one straddling tuple's bytes. Buffering whole
    /// chunks instead measured ~1.4 GB of extra memcpy per 10M-row stream.
    /// Invariant at every return: `buf` holds exactly the unconsumed tail.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub fn push(&mut self, chunk: &[u8]) -> Result<()> {
        let mut start = 0usize;
        // Top-up: while a straddling header/tuple sits in `buf`, feed it
        // bites (doubling, so a huge single value stays O(n)) until it
        // completes, then fall through to the in-place walk.
        let mut bite = 16 << 10;
        while !self.buf.is_empty() {
            if start >= chunk.len() {
                return Ok(());
            }
            let take = (chunk.len() - start).min(bite);
            bite = (bite * 2).min(64 << 20);
            self.buf.extend_from_slice(&chunk[start..start + take]);
            start += take;
            // O(1) swap frees `self` for the builders while we read the buffer.
            let buf = std::mem::take(&mut self.buf);
            let r = self.walk(&buf);
            self.buf = buf;
            let consumed = r?;
            if consumed == self.buf.len() {
                self.buf.clear();
                break;
            }
            // Still incomplete: compact the tail to the front and top up.
            let len = self.buf.len();
            self.buf.copy_within(consumed.., 0);
            self.buf.truncate(len - consumed);
        }

        if start < chunk.len() {
            let consumed = start + self.walk(&chunk[start..])?;
            if consumed < chunk.len() {
                self.buf.extend_from_slice(&chunk[consumed..]);
            }
        }
        Ok(())
    }

    /// Walk headers, tuples and trailers in sequence until the data runs
    /// out mid-element; returns bytes consumed. A trailer closes the span
    /// and the next bytes (if any) must open the next span's header.
    /// Tuples move in micro-batches: stage up to [`ST_K`] complete tuples'
    /// field descriptors, then decode them COLUMN by column.
    fn walk(&mut self, data: &[u8]) -> Result<usize> {
        let mut pos = 0usize;
        loop {
            if !self.in_span {
                let b = &data[pos..];
                if b.len() < 19 {
                    return Ok(pos);
                }
                if &b[..11] != b"PGCOPY\n\xff\r\n\0" {
                    return Err(Error::Transfer("pg binary COPY: bad header".into()));
                }
                let ext = u32::from_be_bytes(b[15..19].try_into().unwrap()) as usize;
                if b.len() < 19 + ext {
                    return Ok(pos);
                }
                pos += 19 + ext;
                self.in_span = true;
            }
            let (end, stop) = self.stage_tuples(data, pos)?;
            if self.st_rows > 0 {
                self.decode_staged(data)?;
            }
            pos = end;
            match stop {
                StageStop::Full => {}
                StageStop::Incomplete => return Ok(pos),
                StageStop::Trailer => {
                    pos += 2;
                    self.in_span = false;
                }
            }
        }
    }

    /// Bounds-walk up to [`ST_K`] complete tuples starting at `start`,
    /// recording each field's (absolute offset, len) column-major into the
    /// staging arrays. Nothing is decoded here — a tuple that turns out
    /// incomplete is simply not staged, so there is never anything to
    /// roll back. Returns (end of staged bytes, why we stopped).
    fn stage_tuples(&mut self, data: &[u8], start: usize) -> Result<(usize, StageStop)> {
        let ncols = self.cols.len();
        let mut pos = start;
        self.st_rows = 0;
        while self.st_rows < ST_K {
            if data.len() - pos < 2 {
                return Ok((pos, StageStop::Incomplete));
            }
            let nc = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap());
            if nc == -1 {
                return Ok((pos, StageStop::Trailer));
            }
            if nc as usize != ncols {
                return Err(Error::Transfer(format!(
                    "pg binary COPY: tuple has {nc} fields, expected {ncols}"
                )));
            }
            let k = self.st_rows;
            let mut o = pos + 2;
            for c in 0..ncols {
                if data.len() - o < 4 {
                    return Ok((pos, StageStop::Incomplete));
                }
                let len = i32::from_be_bytes(data[o..o + 4].try_into().unwrap());
                o += 4;
                if len < -1 {
                    return Err(Error::Transfer(format!(
                        "pg binary COPY: corrupt field length {len}"
                    )));
                }
                if len == -1 {
                    self.st_len[c * ST_K + k] = -1;
                } else {
                    if data.len() - o < len as usize {
                        return Ok((pos, StageStop::Incomplete));
                    }
                    self.st_off[c * ST_K + k] = stage_off(o)?;
                    self.st_len[c * ST_K + k] = len;
                    o += len as usize;
                }
            }
            pos = o;
            self.st_rows += 1;
        }
        Ok((pos, StageStop::Full))
    }

    /// Framed staging: like [`Self::stage_tuples`], but hops the 5-byte
    /// CopyData headers INLINE at tuple boundaries (updating `fr_left`), so
    /// a micro-batch still collects up to [`ST_K`] rows even though
    /// Postgres ships one row per message — bounding the batch by a single
    /// payload measured 15.4s vs 13.1s (per-column dispatch per ROW).
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    fn stage_framed(&mut self, win: &[u8], start: usize) -> Result<(usize, StageStopF)> {
        let ncols = self.cols.len();
        let mut pos = start;
        self.st_rows = 0;
        while self.st_rows < ST_K {
            if self.fr_left == 0 {
                if win.len() - pos < 5 {
                    return Ok((pos, StageStopF::NeedMore));
                }
                if win[pos] != b'd' {
                    return Ok((pos, StageStopF::Control));
                }
                let len = u32::from_be_bytes(win[pos + 1..pos + 5].try_into().unwrap()) as usize;
                if len < 4 {
                    return Err(Error::Transfer("copy_out: bad message length".into()));
                }
                pos += 5;
                self.fr_left = len - 4;
                continue;
            }
            let pe = (pos + self.fr_left).min(win.len());
            if pe - pos < 2 {
                return Ok((
                    pos,
                    if pos + self.fr_left > win.len() {
                        StageStopF::NeedMore
                    } else {
                        StageStopF::Straddle
                    },
                ));
            }
            let nc = i16::from_be_bytes(win[pos..pos + 2].try_into().unwrap());
            if nc == -1 {
                return Ok((pos, StageStopF::Trailer));
            }
            if nc as usize != ncols {
                return Err(Error::Transfer(format!(
                    "pg binary COPY: tuple has {nc} fields, expected {ncols}"
                )));
            }
            // A gated read past its first rows, each its own message: a row
            // a gate drops is skipped by its message's length, its fields
            // past the gated ones never walked (the walk was most of a
            // gated probe's CPU: TPC-H Q8 kept 121K of 60M rows).
            if !self.gates.is_empty() && !self.multi_row && self.one_row_msgs >= 4 && pos + self.fr_left <= win.len() {
                if let Some(true) = self.gate_skips(win, pos, self.fr_left) {
                    pos += self.fr_left;
                    self.fr_left = 0;
                    self.gated += 1;
                    continue;
                }
            }
            let k = self.st_rows;
            let mut o = pos + 2;
            for c in 0..ncols {
                if pe - o < 4 {
                    return Ok((
                        pos,
                        if pos + self.fr_left > win.len() {
                            StageStopF::NeedMore
                        } else {
                            StageStopF::Straddle
                        },
                    ));
                }
                let len = i32::from_be_bytes(win[o..o + 4].try_into().unwrap());
                o += 4;
                if len < -1 {
                    return Err(Error::Transfer(format!(
                        "pg binary COPY: corrupt field length {len}"
                    )));
                }
                if len == -1 {
                    self.st_len[c * ST_K + k] = -1;
                } else {
                    if pe - o < len as usize {
                        return Ok((
                            pos,
                            if pos + self.fr_left > win.len() {
                                StageStopF::NeedMore
                            } else {
                                StageStopF::Straddle
                            },
                        ));
                    }
                    self.st_off[c * ST_K + k] = stage_off(o)?;
                    self.st_len[c * ST_K + k] = len;
                    o += len as usize;
                }
            }
            self.fr_left -= o - pos;
            pos = o;
            self.st_rows += 1;
            if self.fr_left == 0 {
                self.one_row_msgs = self.one_row_msgs.saturating_add(1);
            } else {
                self.multi_row = true;
            }
        }
        Ok((pos, StageStopF::Full))
    }

    /// Decode the staged micro-batch COLUMN by column: one variant dispatch
    /// per column, then a tight loop over its staged values. The unchecked
    /// reads are justified exactly as the old two-pass was: `stage_tuples`
    /// proved every (offset, len) against `data.len()`.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    fn decode_staged(&mut self, data: &[u8]) -> Result<()> {
        if !self.gates.is_empty() {
            self.gate_staged(data);
            if self.st_rows == 0 {
                return Ok(());
            }
        }
        let n = self.st_rows;
        let row0 = self.rows;
        for (c, col) in self.cols.iter_mut().enumerate() {
            let offs = &self.st_off[c * ST_K..c * ST_K + n];
            let lens = &self.st_len[c * ST_K..c * ST_K + n];
            // SAFETY (whole match): every non-NULL (offs[k], lens[k]) was
            // bounds-proven against `data` by stage_tuples this micro-batch.
            match col {
                ColB::I16 { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 2 {
                                return Err(bad(&format!("int2 width {}", lens[k])));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 2] = data[o..o + 2].try_into().unwrap();
                            d.push(i16::from_be_bytes(b));
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0);
                                continue;
                            }
                            if len != 2 {
                                return Err(bad(&format!("int2 width {len}")));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 2] = data[o..o + 2].try_into().unwrap();
                            d.push(i16::from_be_bytes(b));
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::I32 { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 4 {
                                return Err(bad(&format!("int4 width {}", lens[k])));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 4] = data[o..o + 4].try_into().unwrap();
                            d.push(i32::from_be_bytes(b));
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0);
                                continue;
                            }
                            if len != 4 {
                                return Err(bad(&format!("int4 width {len}")));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 4] = data[o..o + 4].try_into().unwrap();
                            d.push(i32::from_be_bytes(b));
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::I64 { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 8 {
                                return Err(bad(&format!("int8 width {}", lens[k])));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 8] = data[o..o + 8].try_into().unwrap();
                            d.push(i64::from_be_bytes(b));
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0);
                                continue;
                            }
                            if len != 8 {
                                return Err(bad(&format!("int8 width {len}")));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 8] = data[o..o + 8].try_into().unwrap();
                            d.push(i64::from_be_bytes(b));
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::F32 { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 4 {
                                return Err(bad("float4"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 4] = data[o..o + 4].try_into().unwrap();
                            d.push(f32::from_be_bytes(b));
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0.0);
                                continue;
                            }
                            if len != 4 {
                                return Err(bad("float4"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 4] = data[o..o + 4].try_into().unwrap();
                            d.push(f32::from_be_bytes(b));
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::F64 { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 8 {
                                return Err(bad("float8"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 8] = data[o..o + 8].try_into().unwrap();
                            d.push(f64::from_be_bytes(b));
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0.0);
                                continue;
                            }
                            if len != 8 {
                                return Err(bad("float8"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 8] = data[o..o + 8].try_into().unwrap();
                            d.push(f64::from_be_bytes(b));
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::Bool { v, d } => {
                    for k in 0..n {
                        let len = lens[k];
                        if len == -1 {
                            mark(v, row0 + k, false);
                            push_bit(d, row0 + k, false);
                            continue;
                        }
                        let on = len > 0 && data[offs[k] as usize] != 0;
                        push_bit(d, row0 + k, on);
                        mark(v, row0 + k, true);
                    }
                }
                ColB::Dec { v, d, s } => {
                    let scale = *s;
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            let o = offs[k] as usize;
                            let f = &data[o..o + lens[k] as usize];
                            let val = match pg_numeric_fast_i128(f, scale) {
                                Some(val) => val,
                                None => numeric_to_scaled_i128(f, scale)?,
                            };
                            d.push(val);
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0);
                                continue;
                            }
                            let o = offs[k] as usize;
                            let f = &data[o..o + len as usize];
                            let val = match pg_numeric_fast_i128(f, scale) {
                                Some(val) => val,
                                None => numeric_to_scaled_i128(f, scale)?,
                            };
                            d.push(val);
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::D32 { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 4 {
                                return Err(bad("date"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 4] = data[o..o + 4].try_into().unwrap();
                            let days = i32::from_be_bytes(b);
                            if days == i32::MAX || days == i32::MIN {
                                return Err(Error::Transfer(
                                    "date 'infinity' has no Arrow representation — cast or \
                                     filter it in a source view"
                                        .into(),
                                ));
                            }
                            d.push(
                                days.checked_add(PG_EPOCH_DAYS)
                                    .ok_or_else(|| bad("date range"))?,
                            );
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0);
                                continue;
                            }
                            if len != 4 {
                                return Err(bad("date"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 4] = data[o..o + 4].try_into().unwrap();
                            let days = i32::from_be_bytes(b);
                            if days == i32::MAX || days == i32::MIN {
                                return Err(Error::Transfer(
                                    "date 'infinity' has no Arrow representation — cast or \
                                     filter it in a source view"
                                        .into(),
                                ));
                            }
                            d.push(
                                days.checked_add(PG_EPOCH_DAYS)
                                    .ok_or_else(|| bad("date range"))?,
                            );
                            mark(v, row0 + k, true);
                        }
                    }
                }
                ColB::Ts { v, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        d.reserve(n);
                        for k in 0..n {
                            if lens[k] != 8 {
                                return Err(bad("timestamp"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 8] = data[o..o + 8].try_into().unwrap();
                            let us = i64::from_be_bytes(b);
                            if us == i64::MAX || us == i64::MIN {
                                return Err(Error::Transfer(
                                    "timestamp 'infinity' has no Arrow representation — cast \
                                     or filter it in a source view"
                                        .into(),
                                ));
                            }
                            d.push(
                                us.checked_add(PG_EPOCH_MICROS)
                                    .ok_or_else(|| bad("timestamp range"))?,
                            );
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                d.push(0);
                                continue;
                            }
                            if len != 8 {
                                return Err(bad("timestamp"));
                            }
                            let o = offs[k] as usize;
                            let b: [u8; 8] = data[o..o + 8].try_into().unwrap();
                            let us = i64::from_be_bytes(b);
                            if us == i64::MAX || us == i64::MIN {
                                return Err(Error::Transfer(
                                    "timestamp 'infinity' has no Arrow representation — cast \
                                     or filter it in a source view"
                                        .into(),
                                ));
                            }
                            d.push(
                                us.checked_add(PG_EPOCH_MICROS)
                                    .ok_or_else(|| bad("timestamp range"))?,
                            );
                            mark(v, row0 + k, true);
                        }
                    }
                }
                // Utf8 fields arrive as final UTF-8 bytes — jsonb/uuid were
                // rewritten to ::text upstream (arrow_kind returns None there).
                ColB::Utf8 { v, off, d } | ColB::Bin { v, off, d } => {
                    if v.is_none() && !lens.contains(&-1) {
                        off.reserve(n);
                        for k in 0..n {
                            let o = offs[k] as usize;
                            let f = &data[o..o + lens[k] as usize];
                            put_bytes(d, f);
                            off.push(
                                i32::try_from(d.len()).map_err(|_| {
                                    bad("varlen column past i32 offsets in one batch")
                                })?,
                            );
                        }
                    } else {
                        for k in 0..n {
                            let len = lens[k];
                            if len == -1 {
                                mark(v, row0 + k, false);
                                off.push(*off.last().expect("offsets seeded with 0"));
                                continue;
                            }
                            let o = offs[k] as usize;
                            let f = &data[o..o + len as usize];
                            put_bytes(d, f);
                            off.push(
                                i32::try_from(d.len()).map_err(|_| {
                                    bad("varlen column past i32 offsets in one batch")
                                })?,
                            );
                            mark(v, row0 + k, true);
                        }
                    }
                }
            }
        }
        self.rows += n;
        self.st_rows = 0;
        Ok(())
    }

    fn acc_bytes(&self) -> usize {
        self.cols.iter().map(ColB::bytes).sum()
    }

    /// Every varlen column must still address inside i32 offsets. The staged
    /// path checks per push because it has a `Result` to hand back; the
    /// direct-Arrow `append_cell` is `#[inline]` on the per-CELL hot path and
    /// returns `()`, so its check lives here. Detection power is identical —
    /// offsets are monotonic and the data buffer only grows, so if any push
    /// wrapped, `d.len()` is past `i32::MAX` at seal too — and the hot path
    /// pays nothing.
    ///
    /// Without it, `off.push(d.len() as i32)` wraps past 2 GiB in one column:
    /// negative offsets (the consumer builds a slice from them UNCHECKED —
    /// polars trusts FFI offsets) below 4 GiB, and silently WRONG strings
    /// above it. Reachable on the default MySQL lane, because `to_polars()`
    /// asks for one unbounded batch per worker.
    fn check_offsets(&self) -> Result<()> {
        self.check_offsets_to(i32::MAX as usize)
    }

    /// `check_offsets` with the ceiling injected, so a test can prove the
    /// detection without allocating 2 GiB (the real-size proof is the
    /// `#[ignore]`d test below).
    fn check_offsets_to(&self, limit: usize) -> Result<()> {
        for c in &self.cols {
            let n = match c {
                ColB::Utf8 { d, .. } | ColB::Bin { d, .. } => d.len(),
                _ => continue,
            };
            if n > limit {
                return Err(bad("varlen column past i32 offsets in one batch"));
            }
        }
        Ok(())
    }

    /// Arrow `utf8` must be valid UTF-8, and nothing on the way checked it: a
    /// SQL_ASCII database's text (or binary carried as text) reached pyarrow
    /// and polars, which assume validity (P2). Once per sealed buffer, with an
    /// 8-byte safe ASCII word pre-scan before falling back to `str::from_utf8`.
    fn check_utf8(&self) -> Result<()> {
        for (i, c) in self.cols.iter().enumerate() {
            if let ColB::Utf8 { d, .. } = c {
                if let Err(e) = validate_utf8_fast(d) {
                    return Err(Error::Transfer(format!(
                        "column {} (0-based) holds text that is not valid UTF-8 ({e}); Arrow \
                         text must be — cast it to bytea on the source, or fix the encoding",
                        i
                    )));
                }
            }
        }
        Ok(())
    }

    fn seal(&mut self) -> Result<ArrowBatch> {
        self.check_offsets()?;
        self.check_utf8()?;
        let rows = self.rows;
        self.rows = 0;
        self.rows_sealed += rows as u64;
        let reused = self
            .recycle
            .as_ref()
            .and_then(|p| p.lock().ok().and_then(|mut g| g.pop()));
        let cols = match reused {
            Some(old) if old.cols.len() == self.cols.len() => self
                .cols
                .iter_mut()
                .zip(old.cols.into_iter())
                .map(|(c, o)| c.seal_reusing(Some(o)))
                .collect(),
            _ => self.cols.iter_mut().map(ColB::seal).collect(),
        };
        Ok(ArrowBatch { rows, cols, pre_gids: None })
    }

    /// The largest varlen data buffer in the current batch.
    fn varlen_max(&self) -> usize {
        self.cols
            .iter()
            .map(|c| match c {
                ColB::Utf8 { d, .. } | ColB::Bin { d, .. } => d.len(),
                _ => 0,
            })
            .max()
            .unwrap_or(0)
    }

    /// A sealed batch, if the size threshold was crossed — or if one varlen
    /// column nears the i32 offset limit. Push decodes whole tuples only, so
    /// any moment between push calls is a tuple boundary.
    pub fn take_ready(&mut self) -> Result<Option<ArrowBatch>> {
        if self.rows == 0
            || (self.acc_bytes() < self.batch_bytes && self.varlen_max() < self.varlen_seal)
        {
            return Ok(None);
        }
        self.seal().map(Some)
    }

    /// Stream over (every span closed): the final partial batch, if any
    /// rows. Mid-span or mid-element leftovers mean truncation — loud.
    pub fn finish(&mut self) -> Result<Option<ArrowBatch>> {
        if self.in_span || !self.buf.is_empty() {
            return Err(Error::Transfer(
                "pg binary COPY: stream ended without the trailer".into(),
            ));
        }
        if self.rows == 0 {
            return Ok(None);
        }
        self.seal().map(Some)
    }

    /// Rows decoded so far (for reporting).
    pub fn rows_total(&self) -> u64 {
        self.rows_sealed + self.rows as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The short copy lays down what `extend_from_slice` does, for every
    /// length either side of its widths, onto a vector at any length.
    #[test]
    fn put_bytes_equals_extend() {
        let src: Vec<u8> = (0..40u8).map(|x| x.wrapping_mul(37).wrapping_add(11)).collect();
        for pre in [0usize, 1, 7, 15] {
            for n in 0..=40 {
                let mut want = vec![0xAAu8; pre];
                let mut got = want.clone();
                want.extend_from_slice(&src[40 - n..]);
                put_bytes(&mut got, &src[40 - n..]);
                put_bytes(&mut got, &[]);
                assert_eq!(got, want, "pre {pre}, n {n}");
            }
        }
    }
    use crate::wire::pgcopy;

    /// GOLDEN cross-check: the row-major append surface must produce the
    /// byte-identical batch the COPY-stream decode produces for the same
    /// logical rows — validity backfill, empty strings, IEEE specials,
    /// epoch rebasing, everything.
    #[test]
    fn append_surface_matches_the_copy_decode() {
        let kinds = vec![
            ArrowKind::Int16,
            ArrowKind::Int32,
            ArrowKind::Int64,
            ArrowKind::Float32,
            ArrowKind::Float64,
            ArrowKind::Bool,
            ArrowKind::Decimal { p: 18, s: 4 },
            ArrowKind::Date32,
            ArrowKind::TimestampUtc,
            ArrowKind::Utf8,
            ArrowKind::Binary,
        ];
        let n = kinds.len();

        // Path A: the COPY stream.
        let mut s = Vec::new();
        pgcopy::header(&mut s);
        pgcopy::tuple_start(n, &mut s);
        pgcopy::field(&(-7i16).to_be_bytes(), &mut s);
        pgcopy::field(&123_456i32.to_be_bytes(), &mut s);
        pgcopy::field(&(-9_876_543_210i64).to_be_bytes(), &mut s);
        pgcopy::field(&1.5f32.to_be_bytes(), &mut s);
        pgcopy::field(&(-2.25f64).to_be_bytes(), &mut s);
        pgcopy::field(&[1], &mut s);
        pgcopy::numeric_field_from_str("1234.5678", &mut s).unwrap();
        pgcopy::field(&0i32.to_be_bytes(), &mut s); // 2000-01-01
        pgcopy::field(&1_500_000i64.to_be_bytes(), &mut s);
        pgcopy::field(b"hello", &mut s);
        pgcopy::field(&[0xDE, 0xAD], &mut s);
        pgcopy::tuple_start(n, &mut s);
        for _ in 0..n {
            pgcopy::null_field(&mut s);
        }
        pgcopy::tuple_start(n, &mut s);
        pgcopy::field(&32_000i16.to_be_bytes(), &mut s);
        pgcopy::field(&(-1i32).to_be_bytes(), &mut s);
        pgcopy::field(&42i64.to_be_bytes(), &mut s);
        pgcopy::field(&f32::NEG_INFINITY.to_be_bytes(), &mut s);
        pgcopy::field(&f64::NAN.to_be_bytes(), &mut s);
        pgcopy::field(&[], &mut s); // empty field = false
        pgcopy::numeric_field_from_str("-0.5000", &mut s).unwrap();
        pgcopy::field(&365i32.to_be_bytes(), &mut s);
        pgcopy::field(&(-1_000_000i64).to_be_bytes(), &mut s);
        pgcopy::field(b"", &mut s);
        pgcopy::field(&[1, 2, 3], &mut s);
        pgcopy::trailer(&mut s);
        let mut a = BatchBuilder::new(kinds.clone(), usize::MAX >> 1);
        a.push(&s).unwrap();
        let batch_a = a.finish().unwrap().expect("rows");

        // Path B: the same logical rows through append_cell.
        let mut b = BatchBuilder::new(kinds, usize::MAX >> 1);
        let ed = pgcopy::PG_EPOCH_DAYS; // unix days of 2000-01-01
        let em = pgcopy::PG_EPOCH_MICROS;
        b.append_cell(0, CellVal::I16(-7));
        b.append_cell(1, CellVal::I32(123_456));
        b.append_cell(2, CellVal::I64(-9_876_543_210));
        b.append_cell(3, CellVal::F32(1.5));
        b.append_cell(4, CellVal::F64(-2.25));
        b.append_cell(5, CellVal::Bool(true));
        b.append_cell(6, CellVal::Dec128(12_345_678));
        b.append_cell(7, CellVal::DateDays(ed));
        b.append_cell(8, CellVal::TsMicros(em + 1_500_000));
        b.append_cell(9, CellVal::Str(b"hello"));
        b.append_cell(10, CellVal::Bin(&[0xDE, 0xAD]));
        b.row_done();
        for c in 0..11 {
            b.append_cell(c, CellVal::Null);
        }
        b.row_done();
        b.append_cell(0, CellVal::I16(32_000));
        b.append_cell(1, CellVal::I32(-1));
        b.append_cell(2, CellVal::I64(42));
        b.append_cell(3, CellVal::F32(f32::NEG_INFINITY));
        b.append_cell(4, CellVal::F64(f64::NAN));
        b.append_cell(5, CellVal::Bool(false));
        b.append_cell(6, CellVal::Dec128(-5_000));
        b.append_cell(7, CellVal::DateDays(ed + 365));
        b.append_cell(8, CellVal::TsMicros(em - 1_000_000));
        b.append_cell(9, CellVal::Str(b""));
        b.append_cell(10, CellVal::Bin(&[1, 2, 3]));
        b.row_done();
        let batch_b = b.finish().unwrap().expect("rows");

        assert_eq!(batch_a.rows, 3);
        assert_eq!(batch_b.rows, 3);
        // NaN != NaN under PartialEq — compare the f64 column by bits.
        let (fa, fb) = match (&batch_a.cols[4], &batch_b.cols[4]) {
            (
                FinishedCol::F64 {
                    validity: va,
                    data: da,
                },
                FinishedCol::F64 {
                    validity: vb,
                    data: db,
                },
            ) => {
                assert_eq!(va, vb);
                (
                    da.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                    db.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                )
            }
            _ => unreachable!(),
        };
        assert_eq!(fa, fb);
        for c in [0, 1, 2, 3, 5, 6, 7, 8, 9, 10] {
            assert_eq!(batch_a.cols[c], batch_b.cols[c], "col {c}");
        }
    }

    #[test]
    fn kind_map_mirrors_the_parquet_gate() {
        use Delivered as D;
        let int = |bytes| D::Int {
            bytes,
            unsigned: false,
        };
        assert_eq!(arrow_kind(&int(2)), Some(ArrowKind::Int16));
        assert_eq!(arrow_kind(&int(4)), Some(ArrowKind::Int32));
        assert_eq!(arrow_kind(&int(8)), Some(ArrowKind::Int64));
        assert_eq!(
            arrow_kind(&D::Decimal { p: 18, s: 4 }),
            Some(ArrowKind::Decimal { p: 18, s: 4 })
        );
        assert_eq!(arrow_kind(&D::Decimal { p: 0, s: 0 }), None); // unconstrained
        assert_eq!(arrow_kind(&D::Decimal { p: 50, s: 2 }), None); // > i128 digits
        assert_eq!(arrow_kind(&D::Uuid), None); // ::text — hyphenated on the wire
        assert_eq!(arrow_kind(&D::Json), None); // ::text — jsonb version byte
        assert_eq!(arrow_kind(&D::Text), Some(ArrowKind::Utf8));
        assert_eq!(arrow_kind(&D::Bytes), Some(ArrowKind::Binary));
        assert_eq!(arrow_kind(&D::Date), Some(ArrowKind::Date32));
        assert_eq!(
            arrow_kind(&D::DateTime { utc: true }),
            Some(ArrowKind::TimestampUtc)
        );
        assert_eq!(
            arrow_kind(&D::DateTime { utc: false }),
            Some(ArrowKind::TimestampNaive)
        );
    }

    #[test]
    fn decodes_every_kind_byte_by_byte_into_exact_buffers() {
        let kinds = vec![
            ArrowKind::Int16,
            ArrowKind::Int32,
            ArrowKind::Int64,
            ArrowKind::Float32,
            ArrowKind::Float64,
            ArrowKind::Bool,
            ArrowKind::Decimal { p: 18, s: 4 },
            ArrowKind::Date32,
            ArrowKind::TimestampUtc,
            ArrowKind::TimestampNaive,
            ArrowKind::Utf8,
            ArrowKind::Binary,
        ];
        let mut s = Vec::new();
        pgcopy::header(&mut s);
        // Row 0: every column valid.
        pgcopy::tuple_start(12, &mut s);
        pgcopy::field(&(-7i16).to_be_bytes(), &mut s);
        pgcopy::field(&123_456i32.to_be_bytes(), &mut s);
        pgcopy::field(&(-9_876_543_210i64).to_be_bytes(), &mut s);
        pgcopy::field(&1.5f32.to_be_bytes(), &mut s);
        pgcopy::field(&(-2.25f64).to_be_bytes(), &mut s);
        pgcopy::field(&[1], &mut s);
        pgcopy::numeric_field_from_str("1234.5678", &mut s).unwrap();
        pgcopy::field(&0i32.to_be_bytes(), &mut s); // 2000-01-01
        pgcopy::field(&0i64.to_be_bytes(), &mut s); // PG epoch
        pgcopy::field(&1_500_000i64.to_be_bytes(), &mut s); // +1.5 s
        pgcopy::field(b"hello", &mut s);
        pgcopy::field(&[0xDE, 0xAD], &mut s);
        // Row 1: all NULL.
        pgcopy::tuple_start(12, &mut s);
        for _ in 0..12 {
            pgcopy::null_field(&mut s);
        }
        // Row 2: empty string, empty-field bool, IEEE specials, negatives.
        pgcopy::tuple_start(12, &mut s);
        pgcopy::field(&32_000i16.to_be_bytes(), &mut s);
        pgcopy::field(&(-1i32).to_be_bytes(), &mut s);
        pgcopy::field(&42i64.to_be_bytes(), &mut s);
        pgcopy::field(&f32::NEG_INFINITY.to_be_bytes(), &mut s);
        pgcopy::field(&f64::NAN.to_be_bytes(), &mut s);
        pgcopy::field(&[], &mut s); // empty field = false
        pgcopy::numeric_field_from_str("-0.5000", &mut s).unwrap();
        pgcopy::field(&365i32.to_be_bytes(), &mut s);
        pgcopy::field(&(-1_000_000i64).to_be_bytes(), &mut s);
        pgcopy::field(&1i64.to_be_bytes(), &mut s);
        pgcopy::field(b"", &mut s);
        pgcopy::field(&[1, 2, 3], &mut s);
        pgcopy::trailer(&mut s);

        // Feed byte-by-byte: chunk boundaries anywhere must be safe.
        let mut b = BatchBuilder::new(kinds, 1 << 20);
        for byte in &s {
            b.push(std::slice::from_ref(byte)).unwrap();
        }
        assert!(b.take_ready().unwrap().is_none()); // threshold never crossed
        let batch = b.finish().unwrap().expect("rows pending");
        assert_eq!(batch.rows, 3);
        assert_eq!(b.rows_total(), 3);

        // Every column: rows 0 and 2 valid, row 1 NULL → 0b101.
        let valid = Some(&[0b101u8][..]);
        match &batch.cols[0] {
            FinishedCol::I16 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[-7, 0, 32_000]);
            }
            _ => panic!("col 0 layout"),
        }
        match &batch.cols[1] {
            FinishedCol::I32 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[123_456, 0, -1]);
            }
            _ => panic!("col 1 layout"),
        }
        match &batch.cols[2] {
            FinishedCol::I64 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[-9_876_543_210, 0, 42]);
            }
            _ => panic!("col 2 layout"),
        }
        match &batch.cols[3] {
            FinishedCol::F32 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[1.5, 0.0, f32::NEG_INFINITY]);
            }
            _ => panic!("col 3 layout"),
        }
        match &batch.cols[4] {
            FinishedCol::F64 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data[0], -2.25);
                assert_eq!(data[1], 0.0);
                assert!(data[2].is_nan());
            }
            _ => panic!("col 4 layout"),
        }
        match &batch.cols[5] {
            FinishedCol::Bool { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[0b001]); // true, null→0, false
            }
            _ => panic!("col 5 layout"),
        }
        match &batch.cols[6] {
            FinishedCol::Dec128 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[12_345_678, 0, -5_000]);
            }
            _ => panic!("col 6 layout"),
        }
        match &batch.cols[7] {
            FinishedCol::I32 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[10_957, 0, 11_322]); // + PG_EPOCH_DAYS
            }
            _ => panic!("col 7 layout"),
        }
        match &batch.cols[8] {
            FinishedCol::I64 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[946_684_800_000_000, 0, 946_684_799_000_000]);
            }
            _ => panic!("col 8 layout"),
        }
        match &batch.cols[9] {
            FinishedCol::I64 { validity, data } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(data, &[946_684_801_500_000, 0, 946_684_800_000_001]);
            }
            _ => panic!("col 9 layout"),
        }
        match &batch.cols[10] {
            FinishedCol::Utf8 {
                validity,
                offsets,
                data,
            } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(offsets, &[0, 5, 5, 5]); // null and "" both repeat
                assert_eq!(data, b"hello");
            }
            _ => panic!("col 10 layout"),
        }
        match &batch.cols[11] {
            FinishedCol::Bin {
                validity,
                offsets,
                data,
            } => {
                assert_eq!(validity.as_deref(), valid);
                assert_eq!(offsets, &[0, 2, 2, 5]);
                assert_eq!(data, &[0xDE, 0xAD, 1, 2, 3]);
            }
            _ => panic!("col 11 layout"),
        }
    }

    /// A gated builder decodes only the rows whose key the gate holds: a
    /// NULL key, a key outside the range and a key not set are all dropped,
    /// and the rows that pass keep their other columns intact, across
    /// micro-batches (200 rows = four of them).
    #[test]
    fn a_gate_drops_rows_before_they_decode() {
        let mut g = KeyGate::new(0, 10, 300).unwrap();
        for k in [10, 77, 150, 151, 299, 300] {
            g.set(k);
        }
        g.set(5); // outside: ignored
        assert!(!g.has(5) && g.has(10) && g.has(300) && !g.has(301) && !g.has(11));
        // Six keys of the 320 the five words cover.
        assert!((g.density() - 6.0 / 320.0).abs() < 1e-12);
        let mut b = BatchBuilder::new(vec![ArrowKind::Int64, ArrowKind::Utf8], usize::MAX >> 1);
        b.set_gates(&[std::sync::Arc::new(g)]);
        let mut s = Vec::new();
        pgcopy::header(&mut s);
        for i in 0..400i64 {
            pgcopy::tuple_start(2, &mut s);
            if i == 150 {
                pgcopy::null_field(&mut s);
            } else {
                pgcopy::field(&i.to_be_bytes(), &mut s);
            }
            pgcopy::field(format!("v{i}").as_bytes(), &mut s);
        }
        pgcopy::trailer(&mut s);
        b.push(&s).unwrap();
        let out = b.finish().unwrap().expect("rows passed");
        assert_eq!(b.gated(), 395);
        match (&out.cols[0], &out.cols[1]) {
            (FinishedCol::I64 { data, .. }, FinishedCol::Utf8 { offsets, data: t, .. }) => {
                assert_eq!(data, &[10, 77, 151, 299, 300]);
                let txt: Vec<&[u8]> = (0..5).map(|r| &t[offsets[r] as usize..offsets[r + 1] as usize]).collect();
                assert_eq!(txt, vec![&b"v10"[..], b"v77", b"v151", b"v299", b"v300"]);
            }
            _ => panic!("kinds"),
        }
        // A gate over a text column is left out: every row decodes.
        let mut b = BatchBuilder::new(vec![ArrowKind::Int64, ArrowKind::Utf8], usize::MAX >> 1);
        b.set_gates(&[std::sync::Arc::new(KeyGate::new(1, 0, 1).unwrap())]);
        b.push(&s).unwrap();
        assert_eq!(b.finish().unwrap().unwrap().rows, 400);
    }

    #[test]
    fn seals_at_the_byte_threshold_and_counts_add_up() {
        // 20 bytes/row (8 i64 + 8 text + 4 offset) + the 4-byte offsets
        // base → a 64-byte threshold crosses at exactly 3 rows.
        let mut b = BatchBuilder::new(vec![ArrowKind::Int64, ArrowKind::Utf8], 64);
        let mut s = Vec::new();
        pgcopy::header(&mut s);
        b.push(&s).unwrap();
        let mut sealed = Vec::new();
        for i in 0..10i64 {
            let mut t = Vec::new();
            pgcopy::tuple_start(2, &mut t);
            pgcopy::field(&i.to_be_bytes(), &mut t);
            pgcopy::field(b"12345678", &mut t);
            b.push(&t).unwrap();
            if let Some(batch) = b.take_ready().unwrap() {
                assert!(b.take_ready().unwrap().is_none()); // counter reset at seal
                sealed.push(batch);
            }
        }
        let mut t = Vec::new();
        pgcopy::trailer(&mut t);
        b.push(&t).unwrap();
        let tail = b.finish().unwrap().expect("a partial remains");
        assert_eq!(
            sealed.iter().map(|x| x.rows).collect::<Vec<_>>(),
            vec![3, 3, 3]
        );
        assert_eq!(tail.rows, 1);
        assert_eq!(b.rows_total(), 10);
        // No NULLs anywhere → validity None; offsets re-seed at 0 per batch.
        match (&sealed[1].cols[0], &sealed[1].cols[1]) {
            (
                FinishedCol::I64 { validity, data },
                FinishedCol::Utf8 {
                    validity: v2,
                    offsets,
                    ..
                },
            ) => {
                assert!(validity.is_none() && v2.is_none());
                assert_eq!(data, &[3, 4, 5]);
                assert_eq!(offsets, &[0, 8, 16, 24]);
            }
            _ => panic!("layout"),
        }
    }

    #[test]
    fn adaptive_reseal_keeps_content_exact_across_many_batches() {
        // Varlen-heavy: the Utf8 column dwarfs the uniform batch_bytes/2
        // split, so every seal re-reserves from that column's history.
        // Only correctness is observable (capacity is not), so walk every
        // sealed batch and check each row's string and int round-tripped.
        let make = |i: i64| format!("row-{i}-{}", "x".repeat(200 + (i as usize * 37) % 57));
        let mut b = BatchBuilder::new(vec![ArrowKind::Utf8, ArrowKind::Int64], 4096);
        let mut s = Vec::new();
        pgcopy::header(&mut s);
        b.push(&s).unwrap();
        let n = 64i64;
        let mut sealed = Vec::new();
        for i in 0..n {
            let mut t = Vec::new();
            pgcopy::tuple_start(2, &mut t);
            pgcopy::field(make(i).as_bytes(), &mut t);
            pgcopy::field(&i.to_be_bytes(), &mut t);
            b.push(&t).unwrap();
            if let Some(batch) = b.take_ready().unwrap() {
                sealed.push(batch);
            }
        }
        let mut t = Vec::new();
        pgcopy::trailer(&mut t);
        b.push(&t).unwrap();
        if let Some(tail) = b.finish().unwrap() {
            sealed.push(tail);
        }
        assert!(sealed.len() >= 3, "want >= 3 seals, got {}", sealed.len());
        assert_eq!(sealed.iter().map(|x| x.rows).sum::<usize>(), n as usize);
        assert_eq!(b.rows_total(), n as u64);
        let mut i = 0i64;
        for batch in &sealed {
            assert!(batch.rows > 0);
            match (&batch.cols[0], &batch.cols[1]) {
                (
                    FinishedCol::Utf8 {
                        validity,
                        offsets,
                        data,
                    },
                    FinishedCol::I64 {
                        validity: v2,
                        data: ints,
                    },
                ) => {
                    assert!(validity.is_none() && v2.is_none());
                    assert_eq!(offsets.len(), batch.rows + 1);
                    assert_eq!(offsets[0], 0); // re-seeded at every seal
                    assert_eq!(*offsets.last().unwrap() as usize, data.len());
                    assert_eq!(ints.len(), batch.rows);
                    for r in 0..batch.rows {
                        let (a, z) = (offsets[r] as usize, offsets[r + 1] as usize);
                        assert_eq!(&data[a..z], make(i).as_bytes(), "row {i}");
                        assert_eq!(ints[r], i);
                        i += 1;
                    }
                }
                _ => panic!("layout"),
            }
        }
        assert_eq!(i, n);
    }

    #[test]
    fn date_and_timestamp_infinity_error_loudly() {
        for (kind, field) in [
            (ArrowKind::Date32, i32::MAX.to_be_bytes().to_vec()),
            (ArrowKind::Date32, i32::MIN.to_be_bytes().to_vec()),
            (ArrowKind::TimestampUtc, i64::MAX.to_be_bytes().to_vec()),
            (ArrowKind::TimestampNaive, i64::MIN.to_be_bytes().to_vec()),
        ] {
            let mut s = Vec::new();
            pgcopy::header(&mut s);
            pgcopy::tuple_start(1, &mut s);
            pgcopy::field(&field, &mut s);
            let err = BatchBuilder::new(vec![kind], 1 << 20).push(&s).unwrap_err();
            assert!(err.to_string().contains("infinity"), "{err}");
        }
    }

    #[test]
    fn trailer_gates_finish_and_rejects_trailing_bytes() {
        let mut s = Vec::new();
        pgcopy::header(&mut s);
        pgcopy::tuple_start(1, &mut s);
        pgcopy::field(&7i16.to_be_bytes(), &mut s);
        // No trailer yet = truncated stream.
        let mut b = BatchBuilder::new(vec![ArrowKind::Int16], 1 << 20);
        b.push(&s).unwrap();
        assert!(b.finish().is_err());
        // Trailer then finish = the partial batch.
        let mut with_trailer = s.clone();
        pgcopy::trailer(&mut with_trailer);
        let mut b = BatchBuilder::new(vec![ArrowKind::Int16], 1 << 20);
        b.push(&with_trailer).unwrap();
        let batch = b.finish().unwrap().expect("partial after trailer");
        assert_eq!(batch.rows, 1);
        assert_eq!(b.rows_total(), 1);
        // Bytes after the trailer must be the NEXT span's header: a short
        // junk tail buffers and turns loud at finish() (truncation), and 19
        // bytes of non-header junk are loud at push (bad header).
        let mut b = BatchBuilder::new(vec![ArrowKind::Int16], 1 << 20);
        b.push(&with_trailer).unwrap();
        b.push(&[0]).unwrap();
        assert!(b.finish().is_err());
        let mut junk_tail = with_trailer.clone();
        junk_tail.extend_from_slice(&[0u8; 19]);
        let mut b = BatchBuilder::new(vec![ArrowKind::Int16], 1 << 20);
        assert!(b.push(&junk_tail).is_err());
    }

    /// Wrap `payload` as one CopyData message ('d' + len + payload).
    fn dmsg(payload: &[u8], out: &mut Vec<u8>) {
        out.push(b'd');
        out.extend(((payload.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(payload);
    }

    /// Push a framed stream through in windows of `grow` bytes; the batch.
    fn drive_framed(b: &mut BatchBuilder, wire: &[u8], grow: usize) -> ArrowBatch {
        let (mut lo, mut hi) = (0usize, 0usize);
        loop {
            if hi < wire.len() {
                hi = (hi + grow).min(wire.len());
            }
            let (consumed, stop) = b.push_framed(&wire[lo..hi]).unwrap();
            lo += consumed;
            match stop {
                FramedPush::NeedMore if lo == wire.len() => break,
                FramedPush::NeedMore => {}
                FramedPush::Control => break,
                FramedPush::Straddle(_) => panic!("no straddles here"),
            }
        }
        b.finish().unwrap().expect("rows")
    }

    /// A gated framed read skips the rows its gate drops by their message's
    /// length once a row per message is seen (the gate on the SECOND column:
    /// the skip reads past the first), and a stream that packs two rows in a
    /// message is never skipped by message, so no row is lost.
    #[test]
    fn framed_gate_skips_whole_messages_and_never_loses_a_packed_row() {
        let keep = [3i64, 100, 250, 299];
        let gate = || {
            let mut g = KeyGate::new(1, 0, 400).unwrap();
            keep.iter().for_each(|&k| g.set(k));
            std::sync::Arc::new(g)
        };
        let tuple = |i: i64| {
            let mut t = Vec::new();
            pgcopy::tuple_start(2, &mut t);
            pgcopy::field(format!("name-{i}").as_bytes(), &mut t);
            if i == 100 + 1 {
                pgcopy::null_field(&mut t);
            } else {
                pgcopy::field(&i.to_be_bytes(), &mut t);
            }
            t
        };
        for packed in [false, true] {
            let mut hdr = Vec::new();
            pgcopy::header(&mut hdr);
            let mut wire = Vec::new();
            dmsg(&hdr, &mut wire);
            let mut i = 0i64;
            while i < 300 {
                let mut m = tuple(i);
                if packed {
                    m.extend(tuple(i + 1));
                    i += 1;
                }
                dmsg(&m, &mut wire);
                i += 1;
            }
            let mut tr = Vec::new();
            pgcopy::trailer(&mut tr);
            dmsg(&tr, &mut wire);
            wire.extend_from_slice(b"Cxxxx");
            for grow in [7usize, 1000, wire.len()] {
                let mut b = BatchBuilder::new(vec![ArrowKind::Utf8, ArrowKind::Int64], 1 << 20);
                b.set_gates(&[gate()]);
                let out = drive_framed(&mut b, &wire, grow);
                assert_eq!(b.gated(), 296, "packed={packed} grow={grow}");
                match (&out.cols[0], &out.cols[1]) {
                    (FinishedCol::Utf8 { offsets, data: t, .. }, FinishedCol::I64 { data, .. }) => {
                        assert_eq!(data, &keep, "packed={packed} grow={grow}");
                        let a = &t[offsets[3] as usize..offsets[4] as usize];
                        assert_eq!(a, b"name-299");
                    }
                    _ => panic!("kinds"),
                }
            }
        }
    }

    #[test]
    fn framed_owned_window_decodes_and_stops_at_control() {
        // The wire shape the framed plane sees: span header, one message
        // per ROW, trailer, then a control message ('C'). The window GROWS
        // on refill (appends) — the driver mimics co_refill, including the
        // tiny-grow case that deadlocked the fill_buf lease design.
        let mut hdr = Vec::new();
        pgcopy::header(&mut hdr);
        let mut wire = Vec::new();
        dmsg(&hdr, &mut wire);
        for i in 0..200i64 {
            let mut t = Vec::new();
            pgcopy::tuple_start(2, &mut t);
            pgcopy::field(&i.to_be_bytes(), &mut t);
            pgcopy::field(format!("row-{i}").as_bytes(), &mut t);
            dmsg(&t, &mut wire);
        }
        let mut tr = Vec::new();
        pgcopy::trailer(&mut tr);
        dmsg(&tr, &mut wire);
        let control_at = wire.len();
        wire.extend_from_slice(b"CxxxxRUBBISH"); // 'C' header starts here

        for grow in [3usize, 17, 1024, wire.len()] {
            let mut b = BatchBuilder::new(vec![ArrowKind::Int64, ArrowKind::Utf8], 1 << 20);
            let mut lo = 0usize; // consumed
            let mut hi = 0usize; // window end — grows like a refill
            let mut spins = 0usize;
            let stopped_at = loop {
                if hi < wire.len() {
                    hi = (hi + grow).min(wire.len());
                }
                let (consumed, stop) = b.push_framed(&wire[lo..hi]).unwrap();
                lo += consumed;
                match stop {
                    FramedPush::NeedMore => {
                        // Progress = consumed bytes OR a grown window;
                        // both stalled would be the deadlock we killed.
                        if consumed == 0 && hi == wire.len() {
                            spins += 1;
                            assert!(spins < 3, "zero progress at grow={grow}");
                        }
                    }
                    FramedPush::Control => break lo,
                    FramedPush::Straddle(_) => panic!("no straddles in this stream"),
                }
            };
            assert_eq!(stopped_at, control_at, "grow={grow}");
            let batch = b.finish().unwrap().expect("rows");
            assert_eq!(batch.rows, 200, "grow={grow}");
            match (&batch.cols[0], &batch.cols[1]) {
                (
                    FinishedCol::I64 { data, .. },
                    FinishedCol::Utf8 {
                        offsets, data: d, ..
                    },
                ) => {
                    assert_eq!(data[0], 0);
                    assert_eq!(data[199], 199);
                    let (a, z) = (offsets[199] as usize, offsets[200] as usize);
                    assert_eq!(&d[a..z], b"row-199");
                }
                _ => panic!("layout"),
            }
        }
    }

    #[test]
    fn multi_span_streams_concatenate_rows() {
        // The FrameRaw lane: several spans, each with its own header and
        // trailer, fed at pathological chunk sizes — rows just continue.
        let mut spans = Vec::new();
        for base in [0i64, 100, 200] {
            let mut s = Vec::new();
            pgcopy::header(&mut s);
            for i in 0..3i64 {
                pgcopy::tuple_start(1, &mut s);
                pgcopy::field(&(base + i).to_be_bytes(), &mut s);
            }
            pgcopy::trailer(&mut s);
            spans.extend_from_slice(&s);
        }
        for chunk_size in [1usize, 7, spans.len()] {
            let mut b = BatchBuilder::new(vec![ArrowKind::Int64], 1 << 20);
            for c in spans.chunks(chunk_size) {
                b.push(c).unwrap();
            }
            let batch = b.finish().unwrap().expect("rows");
            assert_eq!(batch.rows, 9, "chunk_size={chunk_size}");
            match &batch.cols[0] {
                FinishedCol::I64 { validity, data } => {
                    assert!(validity.is_none());
                    assert_eq!(data, &[0, 1, 2, 100, 101, 102, 200, 201, 202]);
                }
                _ => panic!("layout"),
            }
        }
    }

    /// P2: a staging offset past u32 is refused, not wrapped.
    #[test]
    fn a_staging_offset_past_u32_is_refused() {
        assert_eq!(super::stage_off(7).unwrap(), 7);
        assert!(super::stage_off(1 << 32).is_err());
    }

    /// P2: invalid UTF-8 in a text column is refused at seal.
    #[test]
    fn invalid_utf8_text_is_refused() {
        let mut b = BatchBuilder::new(vec![ArrowKind::Utf8], usize::MAX >> 1);
        b.append_cell(0, CellVal::Str(&[0xff, 0xfe]));
        b.row_done();
        let e = b.finish().expect_err("must reject").to_string();
        assert!(e.contains("not valid UTF-8"), "{e}");
        let mut b = BatchBuilder::new(vec![ArrowKind::Utf8], usize::MAX >> 1);
        b.append_cell(0, CellVal::Str("añ".as_bytes()));
        b.row_done();
        assert!(b.finish().unwrap().is_some());
    }

    /// A varlen column past i32 offsets must ERROR, never seal. The
    /// direct-Arrow lane (the MySQL default) writes `d.len() as i32`
    /// unchecked on the per-cell hot path, so without the seal-time guard a
    /// 2 GiB text column wraps: negative offsets below 4 GiB (the consumer
    /// builds its slice from them unchecked) and silently WRONG strings
    /// above it. `to_polars()` asks for one unbounded batch per worker, so
    /// nothing else caps it.
    #[test]
    fn varlen_past_i32_offsets_errors_instead_of_wrapping() {
        let mut b = BatchBuilder::new(vec![ArrowKind::Int64, ArrowKind::Utf8], usize::MAX >> 1);
        b.append_cell(0, CellVal::I64(1));
        b.append_cell(1, CellVal::Str(b"0123456789"));
        b.row_done();
        // Under the ceiling: seals normally.
        assert!(b.check_offsets_to(10).is_ok());
        // Past it: loud, and the same message the staged pg path uses.
        let e = b.check_offsets_to(9).expect_err("must reject");
        assert!(
            e.to_string().contains("past i32 offsets"),
            "unexpected error: {e}"
        );
        // The real guard is not tripped by an ordinary batch.
        assert!(b.finish().unwrap().is_some());
    }

    /// One varlen column nearing the offset limit seals the batch even when
    /// the byte target is unbounded (the `to_polars()` materialize path,
    /// N28): every row lands, across batches, and none errors.
    #[test]
    fn varlen_near_the_offset_limit_seals_an_unbounded_batch() {
        let mut b = BatchBuilder::new(vec![ArrowKind::Int64, ArrowKind::Utf8], usize::MAX >> 1);
        b.varlen_seal = 25;
        let mut sealed = Vec::new();
        for i in 0..10 {
            b.append_cell(0, CellVal::I64(i));
            b.append_cell(1, CellVal::Str(b"0123456789"));
            b.row_done();
            if let Some(batch) = b.take_ready().unwrap() {
                sealed.push(batch.rows);
            }
        }
        if let Some(batch) = b.finish().unwrap() {
            sealed.push(batch.rows);
        }
        assert_eq!(
            sealed,
            vec![3, 3, 3, 1],
            "seals at the first row past 25 bytes"
        );
    }

    /// The real-size proof: 2 GiB in one Utf8 column. Allocates ~2 GiB, so it
    /// is opt-in — run with `cargo test -- --ignored varlen_past_i32_real`.
    #[test]
    #[ignore]
    fn varlen_past_i32_real_size_errors() {
        let mut b = BatchBuilder::new(vec![ArrowKind::Utf8], usize::MAX >> 1);
        let chunk = vec![b'x'; 1 << 20];
        for _ in 0..2049 {
            b.append_cell(0, CellVal::Str(&chunk));
            b.row_done();
        }
        let e = b.finish().expect_err("2 GiB of text must not seal");
        assert!(e.to_string().contains("past i32 offsets"), "{e}");
    }

    #[test]
    fn pg_numeric_fast_matches_oracle_across_shapes() {
        use crate::wire::pgcopy::{numeric_field_from_str, numeric_to_scaled_i128};
        let cases = [
            ("0", 0u32),
            ("0.00", 2),
            ("12345.67", 2),
            ("-987654321098.4321", 4),
            ("99999999999999.9999", 4),
            ("-0.0001", 4),
            ("100000000000000000.00", 2),
            ("123.45", 4),
        ];
        for (lit, sc) in cases {
            let mut buf = Vec::new();
            numeric_field_from_str(lit, &mut buf).unwrap();
            let raw = &buf[4..];
            let oracle = numeric_to_scaled_i128(raw, sc).unwrap();
            if let Some(fast) = pg_numeric_fast_i128(raw, sc) {
                assert_eq!(fast, oracle, "lit={lit} sc={sc}");
            }
        }
        // NaN (sign=0xC000) and corrupt base-10000 digit (>=10000) MUST return None
        // so the caller falls back to `numeric_to_scaled_i128` for error reporting.
        let nan = [0u8, 0, 0, 0, 0xC0, 0x00, 0, 0];
        assert!(pg_numeric_fast_i128(&nan, 2).is_none());
        let bad_digit = [0u8, 1, 0, 0, 0, 0, 0, 2, 0x27, 0x10]; // 10000
        assert!(pg_numeric_fast_i128(&bad_digit, 2).is_none());
    }

    #[test]
    fn validate_utf8_fast_handles_ascii_multibyte_and_invalid() {
        assert!(validate_utf8_fast(b"").is_ok());
        assert!(validate_utf8_fast(b"hello world 0123456789 pure ascii!").is_ok());
        assert!(validate_utf8_fast("01234567café-日本-🎉".as_bytes()).is_ok());
        assert!(validate_utf8_fast(b"01234567\xff\xfe").is_err());
        assert!(validate_utf8_fast(b"abc\x80").is_err());
    }
}
