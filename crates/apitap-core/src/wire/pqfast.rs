//! Direct safe-Rust Parquet v1 column-chunk and page encoders (SNAPPY + PLAIN / RLE_DICTIONARY).
//!
//! Why this exists: driving `parquet-rs`'s generic `ColumnWriterImpl` per cell or per
//! `ByteArray` slice paid:
//! - 50M+ `Bytes::slice` atomic refcount pairs per 10M-row wide load,
//! - a second full copy of every value into `PlainEncoder` / `DictEncoder`,
//! - 150M `i16` definition-level loop iterations through `LevelEncoder` even on
//!   NULL-free columns (where the entire Parquet v1 RLE block is 6–10 bytes),
//! - 100M full `memcmp` calls for `BYTE_ARRAY` page + chunk statistics, and
//! - per-page `Vec` allocations inside `add_data_page` and `ZSTD_createCCtx`.
//!
//! Every column buffer here keeps 16 bytes of front headroom in its `PLAIN` page buffer so
//! NULL-free pages prepend their 6–10 byte RLE definition-level header in O(1) and compress
//! `[def_levels][plain_values]` in one contiguous slice with zero intermediate copies.
//! Low-cardinality columns intern wire slices directly through `foldhash` + `hashbrown::HashTable`
//! into an inline `PLAIN` dictionary buffer (`[len: u32 LE][bytes]` or fixed LE values), copying
//! only unique values once and updating min/max statistics only on dictionary misses.

use crate::error::{Error, Result};
use bytes::Bytes;
use foldhash::fast::FixedState;
use hashbrown::hash_table::Entry;
use hashbrown::HashTable;
use parquet::basic::{Compression, Encoding, PageType};
use parquet::column::page::{CompressedPage, Page, PageWriteSpec, PageWriter};
use parquet::column::writer::ColumnCloseResult;
#[cfg(test)]
use parquet::compression::{create_codec, CodecOptions};
use parquet::data_type::{ByteArray, FixedLenByteArray};
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaData, ParquetMetaDataWriter, RowGroupMetaData,
};
use parquet::file::properties::WriterProperties;
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::file::writer::{SerializedPageWriter, SerializedRowGroupWriter, TrackedWrite};
use parquet::schema::types::{ColumnDescPtr, SchemaDescPtr};
use std::hash::BuildHasher;

pub(crate) const MAX_BATCH: usize = 256;
const DENSE_SLOTS: usize = 16_384;
const I16_DENSE_SLOTS: usize = 65_536;

/// Front headroom reserved in every `PLAIN` buffer (`64 KiB`, allocated lazily on first push)
/// so both NULL-free columns (`6..=10` bytes) and nullable columns (`encode_def_levels_v1`,
/// up to ~500k rows of bit-packed definition levels) prepend their RLE definition levels
/// in-place right in front of `plain[HEADROOM..]` with zero multi-megabyte buffer copies.
pub(crate) const HEADROOM: usize = 64 << 10;

const SCRATCH_CAP_MAX: usize = 4 << 20;
const SCRATCH_CAP_KEEP: usize = 512 << 10;

#[cold]
#[inline(never)]
fn grow_plain_buf(buf: &mut Vec<u8>, need: usize) {
    let cap = need.next_power_of_two().max(HEADROOM + (64 << 10));
    if buf.capacity() < cap {
        buf.reserve(cap - buf.len());
    }
    let init = (need + (64 << 10)).min(buf.capacity());
    buf.resize(init, 0);
}

#[inline(always)]
fn reserve_plain_slice<'a>(buf: &'a mut Vec<u8>, len: &mut usize, add: usize) -> &'a mut [u8] {
    if *len < HEADROOM {
        *len = HEADROOM;
    }
    let end = *len + add;
    if end > buf.len() {
        grow_plain_buf(buf, end);
    }
    let start = *len;
    *len = end;
    &mut buf[start..end]
}

#[inline(always)]
pub(crate) fn plain_active_slice_mut<'a>(buf: &'a mut Vec<u8>, len: &mut usize) -> &'a mut [u8] {
    if *len < HEADROOM {
        if buf.len() < HEADROOM {
            buf.resize(HEADROOM, 0);
        }
        *len = HEADROOM;
    } else if *len > buf.len() {
        buf.resize(*len, 0);
    }
    &mut buf[..*len]
}

#[cold]
#[inline(never)]
fn init_headroom(buf: &mut Vec<u8>) {
    buf.reserve(HEADROOM + (64 << 10));
    buf.resize(HEADROOM, 0);
}

#[inline(always)]
fn ensure_headroom(buf: &mut Vec<u8>) {
    if buf.is_empty() {
        init_headroom(buf);
    }
}

/// Fixed seed for deterministic within-process dictionary hashing (our own DB bytes).
const HASH_SEED: u64 = 0x517c_c1b7_2722_0a95;

#[inline(always)]
fn fold_mix64(a: u64, b: u64) -> u64 {
    let m = (a as u128).wrapping_mul(b as u128);
    (m as u64) ^ ((m >> 64) as u64)
}

#[inline(always)]
fn hash_bytes(state: &FixedState, b: &[u8]) -> u64 {
    let n = b.len();
    if n <= 64 {
        state.hash_one(b)
    } else {
        // Pure-register 40-byte sampled folded-multiply hash covering the full
        // 24-byte prefix (including bytes 8..24 where IDs sit in templated strings),
        // midpoint, and 8-byte suffix with 2 folded multiplies.
        let mid = n >> 1;
        let w0 = u64::from_ne_bytes(b[..8].try_into().unwrap());
        let w1 = u64::from_ne_bytes(b[8..16].try_into().unwrap());
        let w2 = u64::from_ne_bytes(b[16..24].try_into().unwrap());
        let wm = u64::from_ne_bytes(b[mid - 4..mid + 4].try_into().unwrap());
        let wn = u64::from_ne_bytes(b[n - 8..].try_into().unwrap());
        let h0 = fold_mix64(
            w0 ^ (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
            w1 ^ 0xBF58_476D_1CE4_E5B9,
        );
        let h1 = fold_mix64(
            w2 ^ wm.rotate_left(17) ^ HASH_SEED,
            wn ^ 0x94D0_49BB_1331_11EB,
        );
        fold_mix64(h0 ^ h1, 0xD6E8_FEB8_6659_FD93)
    }
}

#[inline(always)]
fn hash_u64(state: &FixedState, v: u64) -> u64 {
    state.hash_one(v)
}

#[inline(always)]
fn hash_u32(state: &FixedState, v: u32) -> u64 {
    state.hash_one(v)
}

/// Big-endian first-8-byte prefix of `b` (zero-padded on the right when `b.len() < 8`).
/// Strict inequality (`prefix8(a) < prefix8(b)`) implies `a < b` lexicographically for all
/// byte slices of any length; ties (`<=` / `>=`) fall back to full slice comparison.
/// Uses pure integer loads/shifts (zero stack array `copy_from_slice` / PLT `memcpy`).
#[inline(always)]
pub(crate) fn prefix8(b: &[u8]) -> u64 {
    let n = b.len();
    if n >= 8 {
        u64::from_be_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
    } else if n >= 4 {
        let hi = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as u64;
        let lo = u32::from_be_bytes([b[n - 4], b[n - 3], b[n - 2], b[n - 1]]) as u64;
        (hi << 32) | ((lo << ((8 - n) * 8)) & 0xFFFF_FFFF)
    } else if n > 0 {
        let b0 = (b[0] as u64) << 56;
        let b1 = if n > 1 { (b[1] as u64) << 48 } else { 0 };
        let b2 = if n > 2 { (b[2] as u64) << 40 } else { 0 };
        b0 | b1 | b2
    } else {
        0
    }
}

#[inline(always)]
fn prefix8_at(b: &[u8], off: usize) -> u64 {
    if off < b.len() {
        prefix8(&b[off..])
    } else {
        0
    }
}

/// Bijective 64-bit packing for `b.len() <= 8` (little-endian bytes, zero-padded; paired
/// with explicit `b.len() as u8` in `ByteDict`'s 256-slot L1 cache so 8-byte keys like
/// `"name_937"` resolve in 4 instructions without hashing).
#[inline(always)]
fn pack_le8(b: &[u8]) -> u64 {
    let n = b.len();
    debug_assert!(n <= 8);
    if n == 8 {
        u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
    } else if n >= 4 {
        let lo = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as u64;
        let hi = u32::from_le_bytes([b[n - 4], b[n - 3], b[n - 2], b[n - 1]]) as u64;
        lo | (hi << ((n - 4) * 8))
    } else if n > 0 {
        let b0 = b[0] as u64;
        let b1 = if n > 1 { (b[1] as u64) << 8 } else { 0 };
        let b2 = if n > 2 { (b[2] as u64) << 16 } else { 0 };
        b0 | b1 | b2
    } else {
        0
    }
}

/// Bijective 128-bit packing for `b.len() <= 16` paired with explicit `b.len() as u8` in
/// `ByteDict`'s 256-slot L1 cache (`"name_1000"`..`"name_9999"`, UUID prefixes, short codes).
#[inline(always)]
fn pack_le16(b: &[u8]) -> (u64, u64) {
    let n = b.len();
    debug_assert!(n <= 16);
    if n <= 8 {
        (pack_le8(b), 0)
    } else {
        let lo = u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]);
        (lo, pack_le8(&b[8..]))
    }
}

/// Fast inline slice equality avoiding PLT `memcmp`/`bcmp` calls for `<= 40`-byte strings
/// (including UUID-36), rejecting templated `> 40`-byte mismatches via first/last/8..24/mid
/// register compares, and delegating matching `> 40`-byte interiors to glibc AVX2 `memcmp`.
#[inline(always)]
pub(crate) fn eq_bytes_fast(a: &[u8], b: &[u8]) -> bool {
    let n = a.len();
    if n != b.len() {
        return false;
    }
    if n <= 8 {
        return match n {
            0 => true,
            1 => a[0] == b[0],
            2 | 3 => {
                u16::from_ne_bytes([a[0], a[1]]) == u16::from_ne_bytes([b[0], b[1]])
                    && a[n - 1] == b[n - 1]
            }
            4..=7 => {
                u32::from_ne_bytes(a[..4].try_into().unwrap())
                    == u32::from_ne_bytes(b[..4].try_into().unwrap())
                    && u32::from_ne_bytes(a[n - 4..].try_into().unwrap())
                        == u32::from_ne_bytes(b[n - 4..].try_into().unwrap())
            }
            _ => {
                u64::from_ne_bytes(a[..8].try_into().unwrap())
                    == u64::from_ne_bytes(b[..8].try_into().unwrap())
            }
        };
    }
    if n <= 16 {
        let a0 = u64::from_ne_bytes(a[..8].try_into().unwrap());
        let b0 = u64::from_ne_bytes(b[..8].try_into().unwrap());
        let a1 = u64::from_ne_bytes(a[n - 8..].try_into().unwrap());
        let b1 = u64::from_ne_bytes(b[n - 8..].try_into().unwrap());
        return ((a0 ^ b0) | (a1 ^ b1)) == 0;
    }
    let at = u64::from_ne_bytes(a[n - 8..].try_into().unwrap());
    let bt = u64::from_ne_bytes(b[n - 8..].try_into().unwrap());
    let a0 = u64::from_ne_bytes(a[..8].try_into().unwrap());
    let b0 = u64::from_ne_bytes(b[..8].try_into().unwrap());
    if (at ^ bt) | (a0 ^ b0) != 0 {
        return false;
    }
    let a1 = u64::from_ne_bytes(a[8..16].try_into().unwrap());
    let b1 = u64::from_ne_bytes(b[8..16].try_into().unwrap());
    if a1 != b1 {
        return false;
    }
    if n <= 32 {
        let a2 = u64::from_ne_bytes(a[n - 16..n - 8].try_into().unwrap());
        let b2 = u64::from_ne_bytes(b[n - 16..n - 8].try_into().unwrap());
        return a2 == b2;
    }
    let a2 = u64::from_ne_bytes(a[16..24].try_into().unwrap());
    let b2 = u64::from_ne_bytes(b[16..24].try_into().unwrap());
    let a3 = u64::from_ne_bytes(a[n - 16..n - 8].try_into().unwrap());
    let b3 = u64::from_ne_bytes(b[n - 16..n - 8].try_into().unwrap());
    if (a2 ^ b2) | (a3 ^ b3) != 0 {
        return false;
    }
    if n <= 40 {
        return true;
    }
    let mid = n >> 1;
    if u64::from_ne_bytes(a[mid - 4..mid + 4].try_into().unwrap())
        != u64::from_ne_bytes(b[mid - 4..mid + 4].try_into().unwrap())
    {
        return false;
    }
    a[24..n - 8] == b[24..n - 8]
}

/// Loop-free inline `u64` equality check for `17..=64`-byte dictionary hits and
/// `first/last u64` + AVX2 slice equality for `> 64`-byte hits that already matched
/// both length and a 44-bit hash tag (`cache_long` / `ByteDict::table`).
#[inline(always)]
fn eq_bytes_likely_equal(a: &[u8], b: &[u8]) -> bool {
    let n = a.len();
    debug_assert_eq!(n, b.len());
    debug_assert!(n > 16);
    let a0 = u64::from_ne_bytes(a[..8].try_into().unwrap());
    let b0 = u64::from_ne_bytes(b[..8].try_into().unwrap());
    let al = u64::from_ne_bytes(a[n - 8..].try_into().unwrap());
    let bl = u64::from_ne_bytes(b[n - 8..].try_into().unwrap());
    if ((a0 ^ b0) | (al ^ bl)) != 0 {
        return false;
    }
    if n <= 64 {
        let a1 = u64::from_ne_bytes(a[8..16].try_into().unwrap());
        let b1 = u64::from_ne_bytes(b[8..16].try_into().unwrap());
        let a2 = u64::from_ne_bytes(a[n - 16..n - 8].try_into().unwrap());
        let b2 = u64::from_ne_bytes(b[n - 16..n - 8].try_into().unwrap());
        if ((a1 ^ b1) | (a2 ^ b2)) != 0 {
            return false;
        }
        if n <= 32 {
            return true;
        }
        let a3 = u64::from_ne_bytes(a[16..24].try_into().unwrap());
        let b3 = u64::from_ne_bytes(b[16..24].try_into().unwrap());
        let a4 = u64::from_ne_bytes(a[n - 24..n - 16].try_into().unwrap());
        let b4 = u64::from_ne_bytes(b[n - 24..n - 16].try_into().unwrap());
        if ((a3 ^ b3) | (a4 ^ b4)) != 0 {
            return false;
        }
        if n <= 48 {
            return true;
        }
        let a5 = u64::from_ne_bytes(a[24..32].try_into().unwrap());
        let b5 = u64::from_ne_bytes(b[24..32].try_into().unwrap());
        let a6 = u64::from_ne_bytes(a[n - 32..n - 24].try_into().unwrap());
        let b6 = u64::from_ne_bytes(b[n - 32..n - 24].try_into().unwrap());
        return ((a5 ^ b5) | (a6 ^ b6)) == 0;
    }
    a[8..n - 8] == b[8..n - 8]
}

#[inline(always)]
fn push_uleb128(mut v: u64, out: &mut Vec<u8>) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Write Parquet v1 RLE definition levels for `num_values > 0` all-non-NULL values (`max_def = 1`)
/// right-aligned at the end of `buf` (`buf.len() >= 16`), returning the start offset.
#[inline]
pub(crate) fn write_all_ones_def_v1(buf: &mut [u8], num_values: u32) -> usize {
    let mut tmp = [0u8; 10];
    let mut v = (num_values as u64) << 1; // LSB 0 = RLE run
    let mut n = 0usize;
    while v >= 0x80 {
        tmp[n] = (v as u8) | 0x80;
        v >>= 7;
        n += 1;
    }
    tmp[n] = v as u8;
    n += 1;
    tmp[n] = 1; // repeated value = 1 (1 byte for bit_width = 1)
    n += 1;
    let total = 4 + n;
    let end = buf.len();
    let start = end - total;
    buf[start..start + 4].copy_from_slice(&(n as u32).to_le_bytes());
    buf[start + 4..end].copy_from_slice(&tmp[..n]);
    start
}

/// Encode `defs` (`0` or `1` per row, `max_def = 1`) in Parquet v1 RLE/bit-packed hybrid
/// format (prefixed by `u32` LE byte length) into `out`.
pub(crate) fn encode_def_levels_v1(defs: &[i16], out: &mut Vec<u8>) {
    let len_pos = out.len();
    out.extend_from_slice(&[0u8; 4]);
    let payload_start = out.len();
    let total = defs.len();
    let mut i = 0usize;
    while i < total {
        let first = (defs[i] != 0) as u8;
        let mut run = 1usize;
        while i + run < total && ((defs[i + run] != 0) as u8) == first {
            run += 1;
        }
        if run >= 8 || total - i < 8 {
            push_uleb128((run as u64) << 1, out);
            out.push(first);
            i += run;
        } else {
            let max_groups = ((total - i) / 8).min(64);
            let mut groups = 0usize;
            let mut packed = [0u8; 64];
            while groups < max_groups {
                let base = i + groups * 8;
                let b0 = (defs[base] != 0) as u8;
                let b1 = (defs[base + 1] != 0) as u8;
                let b2 = (defs[base + 2] != 0) as u8;
                let b3 = (defs[base + 3] != 0) as u8;
                let b4 = (defs[base + 4] != 0) as u8;
                let b5 = (defs[base + 5] != 0) as u8;
                let b6 = (defs[base + 6] != 0) as u8;
                let b7 = (defs[base + 7] != 0) as u8;
                let byte = b0
                    | (b1 << 1)
                    | (b2 << 2)
                    | (b3 << 3)
                    | (b4 << 4)
                    | (b5 << 5)
                    | (b6 << 6)
                    | (b7 << 7);
                if groups > 0 && (byte == 0x00 || byte == 0xFF) {
                    break;
                }
                packed[groups] = byte;
                groups += 1;
            }
            push_uleb128(((groups as u64) << 1) | 1, out);
            out.extend_from_slice(&packed[..groups]);
            i += groups * 8;
        }
    }
    let rle_len = (out.len() - payload_start) as u32;
    out[len_pos..len_pos + 4].copy_from_slice(&rle_len.to_le_bytes());
}

#[inline(always)]
fn eq8_u32(s: &[u32], v: u32) -> bool {
    ((s[0] ^ v)
        | (s[1] ^ v)
        | (s[2] ^ v)
        | (s[3] ^ v)
        | (s[4] ^ v)
        | (s[5] ^ v)
        | (s[6] ^ v)
        | (s[7] ^ v))
        == 0
}

/// Encode non-empty `ids` (`0..dict_len`) in Parquet `RLE_DICTIONARY` format:
/// `[bit_width: u8][RLE / bit-packed hybrid stream]`.
/// Bit-pack `groups` (`1..=64`) 8-value groups of `bw`-bit (`1..=32`) unsigned dictionary IDs
/// directly into pre-reserved `out` using a 64-bit bit-stream accumulator (zero stack buffer
/// `memset`, zero double-copy).
#[inline(always)]
fn pack_u32_groups_le(ids: &[u32], groups: usize, bw: usize, out: &mut Vec<u8>) {
    debug_assert!(groups >= 1 && groups <= 64 && bw >= 1 && bw <= 32);
    let out_bytes = groups * bw;
    let total_vals = groups * 8;
    out.reserve(out_bytes + 8);
    if bw == 1 {
        let len = ids.len();
        for g in 0..groups {
            let base = g * 8;
            let mut b = 0u8;
            if base + 8 <= len {
                let s = &ids[base..base + 8];
                b = ((s[0] & 1)
                    | ((s[1] & 1) << 1)
                    | ((s[2] & 1) << 2)
                    | ((s[3] & 1) << 3)
                    | ((s[4] & 1) << 4)
                    | ((s[5] & 1) << 5)
                    | ((s[6] & 1) << 6)
                    | ((s[7] & 1) << 7)) as u8;
            } else {
                for j in 0..8 {
                    if base + j < len && (ids[base + j] & 1) != 0 {
                        b |= 1u8 << j;
                    }
                }
            }
            out.push(b);
        }
        return;
    }
    if bw == 8 {
        let take = ids.len().min(total_vals);
        for &v in &ids[..take] {
            out.push(v as u8);
        }
        if take < total_vals {
            out.resize(out.len() + (total_vals - take), 0);
        }
        return;
    }
    if bw == 16 {
        let take = ids.len().min(total_vals);
        for &v in &ids[..take] {
            out.extend_from_slice(&(v as u16).to_le_bytes());
        }
        if take < total_vals {
            out.resize(out.len() + (total_vals - take) * 2, 0);
        }
        return;
    }
    if (2..=7).contains(&bw) {
        let len = ids.len();
        for g in 0..groups {
            let base = g * 8;
            let w: u64 = if base + 8 <= len {
                let s = &ids[base..base + 8];
                (s[0] as u64)
                    | ((s[1] as u64) << bw)
                    | ((s[2] as u64) << (bw * 2))
                    | ((s[3] as u64) << (bw * 3))
                    | ((s[4] as u64) << (bw * 4))
                    | ((s[5] as u64) << (bw * 5))
                    | ((s[6] as u64) << (bw * 6))
                    | ((s[7] as u64) << (bw * 7))
            } else {
                let mut acc = 0u64;
                for j in 0..8 {
                    if base + j < len {
                        acc |= (ids[base + j] as u64) << (bw * j);
                    }
                }
                acc
            };
            out.extend_from_slice(&w.to_le_bytes()[..bw]);
        }
        return;
    }
    if (9..=15).contains(&bw) {
        let len = ids.len();
        for g in 0..groups {
            let base = g * 8;
            let w: u128 = if base + 8 <= len {
                let s = &ids[base..base + 8];
                (s[0] as u128)
                    | ((s[1] as u128) << bw)
                    | ((s[2] as u128) << (bw * 2))
                    | ((s[3] as u128) << (bw * 3))
                    | ((s[4] as u128) << (bw * 4))
                    | ((s[5] as u128) << (bw * 5))
                    | ((s[6] as u128) << (bw * 6))
                    | ((s[7] as u128) << (bw * 7))
            } else {
                let mut acc = 0u128;
                for j in 0..8 {
                    if base + j < len {
                        acc |= (ids[base + j] as u128) << (bw * j);
                    }
                }
                acc
            };
            out.extend_from_slice(&w.to_le_bytes()[..bw]);
        }
        return;
    }
    let mut bit_buf = 0u64;
    let mut bit_cnt = 0usize;
    let mut written = 0usize;
    let take = ids.len().min(total_vals);
    for &id in &ids[..take] {
        let val = id as u64;
        bit_buf |= val << bit_cnt;
        let next_cnt = bit_cnt + bw;
        if next_cnt >= 64 {
            out.extend_from_slice(&bit_buf.to_le_bytes());
            written += 8;
            let rem = next_cnt - 64;
            bit_buf = if rem == 0 { 0 } else { val >> (64 - bit_cnt) };
            bit_cnt = rem;
        } else {
            bit_cnt = next_cnt;
        }
    }
    if take < total_vals {
        for _ in take..total_vals {
            let next_cnt = bit_cnt + bw;
            if next_cnt >= 64 {
                out.extend_from_slice(&bit_buf.to_le_bytes());
                written += 8;
                bit_buf = 0;
                bit_cnt = next_cnt - 64;
            } else {
                bit_cnt = next_cnt;
            }
        }
    }
    if written < out_bytes {
        let rem_bytes = out_bytes - written;
        out.extend_from_slice(&bit_buf.to_le_bytes()[..rem_bytes]);
    }
}

pub(crate) fn encode_dict_ids_rle(ids: &[u32], dict_len: usize, out: &mut Vec<u8>) {
    debug_assert!(!ids.is_empty() && dict_len > 0);
    let bit_width: u8 = if dict_len <= 1 {
        0
    } else {
        (32 - ((dict_len - 1) as u32).leading_zeros()) as u8
    };
    out.push(bit_width);
    if bit_width == 0 {
        push_uleb128((ids.len() as u64) << 1, out);
        return;
    }
    let bw = bit_width as usize;
    out.reserve((ids.len() * bw) / 8 + 64);
    let byte_width = (bw + 7) >> 3;
    let total = ids.len();
    let mut i = 0usize;
    while i < total {
        let v = ids[i];
        let mut run = 1usize;
        while i + run + 8 <= total && eq8_u32(&ids[i + run..i + run + 8], v) {
            run += 8;
        }
        while i + run < total && ids[i + run] == v {
            run += 1;
        }
        if run >= 8 {
            push_uleb128((run as u64) << 1, out);
            out.extend_from_slice(&v.to_le_bytes()[..byte_width]);
            i += run;
            continue;
        }
        let start_i = i;
        let mut groups = 0usize;
        while groups < 64 && i < total {
            if groups > 0 && total - i >= 8 {
                let x = ids[i];
                if eq8_u32(&ids[i..i + 8], x) {
                    break;
                }
            }
            groups += 1;
            i = (i + 8).min(total);
        }
        push_uleb128(((groups as u64) << 1) | 1, out);
        pack_u32_groups_le(&ids[start_i..i], groups, bw, out);
    }
}

/// Dictionary ID stream handed to [`FastPageScratch::write_dict_column_direct`]: either a flat
/// `&[u32]` slice or a run-compressed `&[(id, count)]` stream produced by `run_only` columns.
#[derive(Clone, Copy)]
pub(crate) enum DictIds<'a> {
    Slice(&'a [u32]),
    Runs { runs: &'a [(u32, u32)], len: usize },
}

impl<'a> DictIds<'a> {
    #[inline(always)]
    pub(crate) fn is_empty(self) -> bool {
        match self {
            Self::Slice(s) => s.is_empty(),
            Self::Runs { len, .. } => len == 0,
        }
    }
}

/// Append `s` to `out_vec`, updating the L1/L2-hot streaming CRC32 state in lockstep whenever
/// `crc` is active and caught up with `out_vec.len()`.
#[inline(always)]
fn push_out(out_vec: &mut Vec<u8>, crc: &mut Option<&mut (crc32fast::Hasher, usize)>, s: &[u8]) {
    if let Some((h, hashed_len)) = crc.as_deref_mut() {
        if *hashed_len == out_vec.len() {
            out_vec.extend_from_slice(s);
            h.update(s);
            *hashed_len = out_vec.len();
            return;
        }
    }
    out_vec.extend_from_slice(s);
}

#[inline(always)]
fn flush_dict_lits(lits: &mut [u32; 512], n_lits: &mut usize, bw: usize, out: &mut Vec<u8>) {
    let n = *n_lits;
    if n == 0 {
        return;
    }
    let groups = (n + 7) >> 3;
    let padded = groups * 8;
    if n < padded {
        lits[n..padded].fill(0);
    }
    push_uleb128(((groups as u64) << 1) | 1, out);
    pack_u32_groups_le(&lits[..padded], groups, bw, out);
    *n_lits = 0;
}

#[inline(never)]
fn encode_dict_runs_rle_mixed(
    runs: &[(u32, u32)],
    bw: usize,
    byte_width: usize,
    out: &mut Vec<u8>,
) {
    let mut lits = [0u32; 512];
    let mut n_lits = 0usize;
    let mut rbuf = [0u8; 512];
    let mut rw = 0usize;
    for &(id, cnt) in runs {
        if n_lits == 0 && cnt >= 8 {
            if byte_width == 2 && cnt < 64 {
                let b = id.to_le_bytes();
                rbuf[rw] = (cnt as u8) << 1;
                rbuf[rw + 1] = b[0];
                rbuf[rw + 2] = b[1];
                rw += 3;
            } else if byte_width == 1 && cnt < 64 {
                rbuf[rw] = (cnt as u8) << 1;
                rbuf[rw + 1] = id as u8;
                rw += 2;
            } else {
                let mut v = (cnt as u64) << 1;
                while v >= 0x80 {
                    rbuf[rw] = (v as u8) | 0x80;
                    rw += 1;
                    v >>= 7;
                }
                rbuf[rw] = v as u8;
                rw += 1;
                let b = id.to_le_bytes();
                rbuf[rw..rw + byte_width].copy_from_slice(&b[..byte_width]);
                rw += byte_width;
            }
            if rw > 496 {
                out.extend_from_slice(&rbuf[..rw]);
                rw = 0;
            }
            continue;
        }
        let mut rem = cnt;
        while rem > 0 {
            if n_lits > 0 && (n_lits & 7) != 0 {
                let need = (8 - (n_lits & 7)).min(rem as usize);
                lits[n_lits..n_lits + need].fill(id);
                n_lits += need;
                rem -= need as u32;
                if n_lits == 512 {
                    if rw > 0 {
                        out.extend_from_slice(&rbuf[..rw]);
                        rw = 0;
                    }
                    flush_dict_lits(&mut lits, &mut n_lits, bw, out);
                }
                continue;
            }
            if rem >= 8 {
                if n_lits > 0 {
                    if rw > 0 {
                        out.extend_from_slice(&rbuf[..rw]);
                        rw = 0;
                    }
                    flush_dict_lits(&mut lits, &mut n_lits, bw, out);
                }
                if byte_width == 2 && rem < 64 {
                    let b = id.to_le_bytes();
                    rbuf[rw] = (rem as u8) << 1;
                    rbuf[rw + 1] = b[0];
                    rbuf[rw + 2] = b[1];
                    rw += 3;
                } else {
                    let mut v = (rem as u64) << 1;
                    while v >= 0x80 {
                        rbuf[rw] = (v as u8) | 0x80;
                        rw += 1;
                        v >>= 7;
                    }
                    rbuf[rw] = v as u8;
                    rw += 1;
                    let b = id.to_le_bytes();
                    rbuf[rw..rw + byte_width].copy_from_slice(&b[..byte_width]);
                    rw += byte_width;
                }
                if rw > 496 {
                    out.extend_from_slice(&rbuf[..rw]);
                    rw = 0;
                }
                rem = 0;
            } else {
                let c = rem as usize;
                lits[n_lits..n_lits + c].fill(id);
                n_lits += c;
                rem = 0;
            }
        }
    }
    if rw > 0 {
        out.extend_from_slice(&rbuf[..rw]);
    }
    if n_lits > 0 {
        flush_dict_lits(&mut lits, &mut n_lits, bw, out);
    }
}

/// Encode run-compressed `(id, count)` pairs directly into Parquet `RLE_DICTIONARY` format
/// (`[bit_width: u8][RLE / bit-packed hybrid stream]`) without expanding `ids: Vec<u32>`.
/// Pure-RLE streams (`cnt >= 8`) write straight into pre-reserved `out` with zero stack buffers.
pub(crate) fn encode_dict_runs_rle(
    runs: &[(u32, u32)],
    total_ids: usize,
    dict_len: usize,
    out: &mut Vec<u8>,
) {
    debug_assert!(total_ids > 0 && dict_len > 0);
    let bit_width: u8 = if dict_len <= 1 {
        0
    } else {
        (32 - ((dict_len - 1) as u32).leading_zeros()) as u8
    };
    out.push(bit_width);
    if bit_width == 0 {
        push_uleb128((total_ids as u64) << 1, out);
        return;
    }
    let bw = bit_width as usize;
    let byte_width = (bw + 7) >> 3;
    out.reserve(runs.len() * (byte_width + 3) + 64);
    // RLE-dominant streams (avg run >= 4, e.g. clustered/run-only columns): encode every run
    // directly as Parquet RLE without ever falling into bit-packed padding/cascades.
    if total_ids >= runs.len() * 4 {
        let mut rbuf = [0u8; 512];
        let mut rw = 0usize;
        if byte_width == 2 {
            for &(id, cnt) in runs {
                if cnt == 0 {
                    continue;
                }
                let b = id.to_le_bytes();
                if cnt < 64 {
                    rbuf[rw] = (cnt as u8) << 1;
                    rbuf[rw + 1] = b[0];
                    rbuf[rw + 2] = b[1];
                    rw += 3;
                } else {
                    let mut v = (cnt as u64) << 1;
                    while v >= 0x80 {
                        rbuf[rw] = (v as u8) | 0x80;
                        rw += 1;
                        v >>= 7;
                    }
                    rbuf[rw] = v as u8;
                    rbuf[rw + 1] = b[0];
                    rbuf[rw + 2] = b[1];
                    rw += 3;
                }
                if rw > 496 {
                    out.extend_from_slice(&rbuf[..rw]);
                    rw = 0;
                }
            }
        } else if byte_width == 1 {
            for &(id, cnt) in runs {
                if cnt == 0 {
                    continue;
                }
                if cnt < 64 {
                    rbuf[rw] = (cnt as u8) << 1;
                    rbuf[rw + 1] = id as u8;
                    rw += 2;
                } else {
                    let mut v = (cnt as u64) << 1;
                    while v >= 0x80 {
                        rbuf[rw] = (v as u8) | 0x80;
                        rw += 1;
                        v >>= 7;
                    }
                    rbuf[rw] = v as u8;
                    rbuf[rw + 1] = id as u8;
                    rw += 2;
                }
                if rw > 496 {
                    out.extend_from_slice(&rbuf[..rw]);
                    rw = 0;
                }
            }
        } else {
            for &(id, cnt) in runs {
                if cnt == 0 {
                    continue;
                }
                let mut v = (cnt as u64) << 1;
                while v >= 0x80 {
                    rbuf[rw] = (v as u8) | 0x80;
                    rw += 1;
                    v >>= 7;
                }
                rbuf[rw] = v as u8;
                rw += 1;
                let b = id.to_le_bytes();
                rbuf[rw..rw + byte_width].copy_from_slice(&b[..byte_width]);
                rw += byte_width;
                if rw > 496 {
                    out.extend_from_slice(&rbuf[..rw]);
                    rw = 0;
                }
            }
        }
        if rw > 0 {
            out.extend_from_slice(&rbuf[..rw]);
        }
        return;
    }
    let mut idx = 0usize;
    while idx < runs.len() {
        let (id, cnt) = runs[idx];
        if cnt < 8 {
            break;
        }
        if byte_width == 2 && cnt < 64 {
            let b = id.to_le_bytes();
            out.extend_from_slice(&[(cnt as u8) << 1, b[0], b[1]]);
        } else if byte_width == 1 && cnt < 64 {
            out.extend_from_slice(&[(cnt as u8) << 1, id as u8]);
        } else {
            push_uleb128((cnt as u64) << 1, out);
            out.extend_from_slice(&id.to_le_bytes()[..byte_width]);
        }
        idx += 1;
    }
    if idx < runs.len() {
        encode_dict_runs_rle_mixed(&runs[idx..], bw, byte_width, out);
    }
}

/// Encode a signed 32-bit integer in Thrift Compact Protocol (ZigZag + ULEB128) into `dst`.
#[inline(always)]
fn write_thrift_i32(v: i32, dst: &mut [u8]) -> usize {
    let mut zz = ((v << 1) ^ (v >> 31)) as u32;
    let mut i = 0usize;
    while zz >= 0x80 {
        dst[i] = (zz as u8) | 0x80;
        zz >>= 7;
        i += 1;
    }
    dst[i] = zz as u8;
    i + 1
}

/// Serialize a Parquet v1 `DataPage` Thrift Compact `PageHeader` (`statistics = None`,
/// `def_level_encoding = RLE`, `rep_level_encoding = RLE`) into `out` (`<= 29` bytes),
/// byte-for-byte identical to `SerializedPageWriter::serialize_page_header`.
#[inline(always)]
pub(crate) fn encode_data_page_header_v1(
    uncompressed_size: usize,
    compressed_size: usize,
    num_values: u32,
    is_dict_rle: bool,
    out: &mut [u8; 32],
) -> usize {
    let mut w = 0usize;
    // Field 1 (delta=1, CT_I32=5): type_ = PageType::DATA_PAGE (0 -> zigzag 0)
    out[w] = 0x15;
    out[w + 1] = 0x00;
    w += 2;
    // Field 2 (delta=1, CT_I32=5): uncompressed_page_size
    out[w] = 0x15;
    w += 1;
    w += write_thrift_i32(uncompressed_size as i32, &mut out[w..]);
    // Field 3 (delta=1, CT_I32=5): compressed_page_size
    out[w] = 0x15;
    w += 1;
    w += write_thrift_i32(compressed_size as i32, &mut out[w..]);
    // Field 5 (delta=5-3=2, CT_STRUCT=12): data_page_header
    out[w] = 0x2C;
    w += 1;
    // Inner Field 1 (delta=1, CT_I32=5): num_values
    out[w] = 0x15;
    w += 1;
    w += write_thrift_i32(num_values as i32, &mut out[w..]);
    // Inner Field 2 (delta=1, CT_I32=5): encoding (PLAIN=0 -> 0x00, RLE_DICTIONARY=8 -> 0x10)
    out[w] = 0x15;
    out[w + 1] = if is_dict_rle { 0x10 } else { 0x00 };
    w += 2;
    // Inner Field 3 (delta=1, CT_I32=5): definition_level_encoding = RLE (3 -> zigzag 6)
    out[w] = 0x15;
    out[w + 1] = 0x06;
    w += 2;
    // Inner Field 4 (delta=1, CT_I32=5): repetition_level_encoding = RLE (3 -> zigzag 6)
    out[w] = 0x15;
    out[w + 1] = 0x06;
    w += 2;
    // Inner stop + Outer stop
    out[w] = 0x00;
    out[w + 1] = 0x00;
    w + 2
}

/// Serialize a Parquet v1 `DictionaryPage` Thrift Compact `PageHeader`
/// (`encoding = PLAIN`, `is_sorted = Some(false)`) into `out` (`<= 26` bytes),
/// byte-for-byte identical to `SerializedPageWriter::serialize_page_header`.
#[inline(always)]
pub(crate) fn encode_dict_page_header_v1(
    uncompressed_size: usize,
    compressed_size: usize,
    num_values: u32,
    out: &mut [u8; 32],
) -> usize {
    let mut w = 0usize;
    // Field 1 (delta=1, CT_I32=5): type_ = PageType::DICTIONARY_PAGE (2 -> zigzag 4)
    out[w] = 0x15;
    out[w + 1] = 0x04;
    w += 2;
    // Field 2 (delta=1, CT_I32=5): uncompressed_page_size
    out[w] = 0x15;
    w += 1;
    w += write_thrift_i32(uncompressed_size as i32, &mut out[w..]);
    // Field 3 (delta=1, CT_I32=5): compressed_page_size
    out[w] = 0x15;
    w += 1;
    w += write_thrift_i32(compressed_size as i32, &mut out[w..]);
    // Field 7 (delta=7-3=4, CT_STRUCT=12): dictionary_page_header
    out[w] = 0x4C;
    w += 1;
    // Inner Field 1 (delta=1, CT_I32=5): num_values
    out[w] = 0x15;
    w += 1;
    w += write_thrift_i32(num_values as i32, &mut out[w..]);
    // Inner Field 2 (delta=1, CT_I32=5): encoding = PLAIN (0 -> zigzag 0)
    out[w] = 0x15;
    out[w + 1] = 0x00;
    w += 2;
    // Inner Field 3 (delta=1, CT_BOOLEAN_FALSE=2): is_sorted = Some(false)
    out[w] = 0x12;
    // Inner stop + Outer stop
    out[w + 1] = 0x00;
    out[w + 2] = 0x00;
    w + 3
}

/// Write the official `parquet-rs` Thrift `FileMetaData` + 4-byte LE length + `PAR1` footer
/// directly into `out_vec` (emitting the leading `PAR1` header as well when `file_off == 0`).
pub(crate) fn finish_direct_parquet_file(
    out_vec: &mut Vec<u8>,
    file_off: &mut u64,
    schema_descr: SchemaDescPtr,
    props: &WriterProperties,
    total_rows: i64,
    row_groups: Vec<RowGroupMetaData>,
) -> Result<()> {
    if *file_off == 0 {
        out_vec.extend_from_slice(b"PAR1");
        *file_off = 4;
    }
    let fmd = FileMetaData::new(
        props.writer_version().as_num(),
        total_rows,
        Some(props.created_by().to_string()),
        props.key_value_metadata().cloned(),
        schema_descr,
        None,
    );
    let pmd = ParquetMetaData::new(fmd, row_groups);
    let before = out_vec.len();
    ParquetMetaDataWriter::new(&mut *out_vec, &pmd)
        .finish()
        .map_err(|e| Error::Transfer(format!("parquet direct footer: {e}")))?;
    *file_off += (out_vec.len() - before) as u64;
    Ok(())
}

/// Pure safe-Rust Snappy block encoder (Google Snappy block format) that appends
/// directly into a caller-reused `Vec<u8>` without `resize(..., 0)` tail-zeroing
/// (`parquet`'s `SnappyCodec` zeroes `max_compress_len` bytes on every page) and
/// uses an L1-resident 4096-entry `u16` hash table plus 8-byte `u64` match extension.
pub(crate) struct FastSnappy {
    table: [u16; 4096],
}

impl FastSnappy {
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            table: [0u16; 4096],
        }
    }

    #[inline(always)]
    fn load_u32(b: &[u8], i: usize) -> u32 {
        u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
    }

    #[inline(always)]
    fn load_u64(b: &[u8], i: usize) -> u64 {
        u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
    }

    #[inline(always)]
    fn hash4(v: u32, shift: u32) -> usize {
        (v.wrapping_mul(0x1E35_A7BD) >> shift) as usize
    }

    #[inline(always)]
    fn emit_literal_in_block(
        block: &[u8],
        start: usize,
        end: usize,
        dst: &mut [u8],
        op: &mut usize,
    ) {
        let n = end - start;
        debug_assert!(n > 0);
        let o = *op;
        if n <= 16 && start + 16 <= block.len() && o + 17 <= dst.len() {
            dst[o] = ((n - 1) as u8) << 2;
            dst[o + 1..o + 17].copy_from_slice(&block[start..start + 16]);
            *op = o + 1 + n;
            return;
        }
        if n <= 32 && start + 32 <= block.len() && o + 33 <= dst.len() {
            dst[o] = ((n - 1) as u8) << 2;
            dst[o + 1..o + 33].copy_from_slice(&block[start..start + 32]);
            *op = o + 1 + n;
            return;
        }
        if n <= 60 && start + 64 <= block.len() && o + 65 <= dst.len() {
            dst[o] = ((n - 1) as u8) << 2;
            dst[o + 1..o + 65].copy_from_slice(&block[start..start + 64]);
            *op = o + 1 + n;
            return;
        }
        Self::emit_literal_slice(&block[start..end], dst, op);
    }

    #[inline]
    fn emit_literal_slice(lit: &[u8], dst: &mut [u8], op: &mut usize) {
        let n = lit.len();
        debug_assert!(n > 0);
        let n1 = n - 1;
        let mut o = *op;
        if n1 < 60 {
            dst[o] = (n1 as u8) << 2;
            o += 1;
        } else if n1 < 256 {
            dst[o] = 60 << 2;
            dst[o + 1] = n1 as u8;
            o += 2;
        } else if n1 < 65_536 {
            dst[o] = 61 << 2;
            dst[o + 1..o + 3].copy_from_slice(&(n1 as u16).to_le_bytes());
            o += 3;
        } else if n1 < 16_777_216 {
            dst[o] = 62 << 2;
            dst[o + 1] = n1 as u8;
            dst[o + 2] = (n1 >> 8) as u8;
            dst[o + 3] = (n1 >> 16) as u8;
            o += 4;
        } else {
            dst[o] = 63 << 2;
            dst[o + 1..o + 5].copy_from_slice(&(n1 as u32).to_le_bytes());
            o += 5;
        }
        dst[o..o + n].copy_from_slice(lit);
        *op = o + n;
    }

    #[inline(always)]
    fn emit_copy_slice(offset: usize, mut len: usize, dst: &mut [u8], op: &mut usize) {
        debug_assert!((1..=65_535).contains(&offset) && len >= 4);
        let off_lo = offset as u8;
        let off_hi = (offset >> 8) as u8;
        let mut o = *op;
        if len <= 64 && o + 3 <= dst.len() {
            let out = &mut dst[o..o + 3];
            if len < 12 && offset < 2048 {
                out[0] = (((len - 4) as u8) << 2) | ((off_hi & 0x07) << 5) | 0x01;
                out[1] = off_lo;
                *op = o + 2;
            } else {
                out[0] = (((len - 1) as u8) << 2) | 0x02;
                out[1] = off_lo;
                out[2] = off_hi;
                *op = o + 3;
            }
            return;
        }
        if len <= 192 && o + 12 <= dst.len() {
            let out = &mut dst[o..o + 12];
            let mut w = 0usize;
            if len >= 132 {
                out[0] = (63 << 2) | 0x02;
                out[1] = off_lo;
                out[2] = off_hi;
                out[3] = (63 << 2) | 0x02;
                out[4] = off_lo;
                out[5] = off_hi;
                w = 6;
                len -= 128;
            } else if len >= 68 {
                out[0] = (63 << 2) | 0x02;
                out[1] = off_lo;
                out[2] = off_hi;
                w = 3;
                len -= 64;
            }
            if len > 64 {
                out[w] = (59 << 2) | 0x02;
                out[w + 1] = off_lo;
                out[w + 2] = off_hi;
                w += 3;
                len -= 60;
            }
            if len < 12 && offset < 2048 {
                out[w] = (((len - 4) as u8) << 2) | ((off_hi & 0x07) << 5) | 0x01;
                out[w + 1] = off_lo;
                w += 2;
            } else {
                out[w] = (((len - 1) as u8) << 2) | 0x02;
                out[w + 1] = off_lo;
                out[w + 2] = off_hi;
                w += 3;
            }
            *op = o + w;
            return;
        }
        while len >= 68 {
            dst[o..o + 3].copy_from_slice(&[(63 << 2) | 0x02, off_lo, off_hi]);
            o += 3;
            len -= 64;
        }
        if len > 64 {
            dst[o..o + 3].copy_from_slice(&[(59 << 2) | 0x02, off_lo, off_hi]);
            o += 3;
            len -= 60;
        }
        if len < 12 && offset < 2048 {
            dst[o..o + 2].copy_from_slice(&[
                (((len - 4) as u8) << 2) | ((off_hi & 0x07) << 5) | 0x01,
                off_lo,
            ]);
            o += 2;
        } else {
            dst[o..o + 3].copy_from_slice(&[(((len - 1) as u8) << 2) | 0x02, off_lo, off_hi]);
            o += 3;
        }
        *op = o;
    }

    #[inline(always)]
    fn find_match_len(block: &[u8], s1_base: usize, s2_base: usize) -> usize {
        if s1_base >= s2_base {
            return 4;
        }
        let s1 = s1_base + 4;
        let s2 = s2_base + 4;
        let end = block.len();
        let mut done = 0usize;
        if s2 + 8 <= end {
            let d0 = Self::load_u64(block, s1) ^ Self::load_u64(block, s2);
            if d0 != 0 {
                return 4 + (d0.trailing_zeros() >> 3) as usize;
            }
            done = 8;
            if s2 + 16 <= end {
                let d1 = Self::load_u64(block, s1 + 8) ^ Self::load_u64(block, s2 + 8);
                if d1 != 0 {
                    return 12 + (d1.trailing_zeros() >> 3) as usize;
                }
                done = 16;
            }
        }
        let max_rem = end.saturating_sub(s2 + done);
        let a_all = &block[s1 + done..s1 + done + max_rem];
        let b_all = &block[s2 + done..s2 + done + max_rem];
        let mut i = 0usize;
        while i + 32 <= max_rem {
            let a = &a_all[i..i + 32];
            let b = &b_all[i..i + 32];
            let d0 = u64::from_le_bytes(a[0..8].try_into().unwrap())
                ^ u64::from_le_bytes(b[0..8].try_into().unwrap());
            if d0 != 0 {
                return 4 + done + i + (d0.trailing_zeros() >> 3) as usize;
            }
            let d1 = u64::from_le_bytes(a[8..16].try_into().unwrap())
                ^ u64::from_le_bytes(b[8..16].try_into().unwrap());
            if d1 != 0 {
                return 4 + done + i + 8 + (d1.trailing_zeros() >> 3) as usize;
            }
            let d2 = u64::from_le_bytes(a[16..24].try_into().unwrap())
                ^ u64::from_le_bytes(b[16..24].try_into().unwrap());
            if d2 != 0 {
                return 4 + done + i + 16 + (d2.trailing_zeros() >> 3) as usize;
            }
            let d3 = u64::from_le_bytes(a[24..32].try_into().unwrap())
                ^ u64::from_le_bytes(b[24..32].try_into().unwrap());
            if d3 != 0 {
                return 4 + done + i + 24 + (d3.trailing_zeros() >> 3) as usize;
            }
            i += 32;
        }
        while i + 8 <= max_rem {
            let diff = u64::from_le_bytes(a_all[i..i + 8].try_into().unwrap())
                ^ u64::from_le_bytes(b_all[i..i + 8].try_into().unwrap());
            if diff != 0 {
                return 4 + done + i + (diff.trailing_zeros() >> 3) as usize;
            }
            i += 8;
        }
        while i < max_rem && a_all[i] == b_all[i] {
            i += 1;
        }
        4 + done + i
    }

    /// Specialized 4096-entry L1d bulk block compressor (`blen >= 4096`):
    /// compile-time constant `SHIFT = 20` makes `hash4` statically `< 4096`, eliminating
    /// every `table[h]` bounds check and variable shift in the inner LZ77 loop.
    #[inline(always)]
    fn compress_block_4k(table: &mut [u16; 4096], block: &[u8], dst: &mut [u8], op: &mut usize) {
        const SHIFT: u32 = 20;
        let blen = block.len();
        let block = &block[..blen];
        table.fill(0);
        let limit = blen - 15;
        let mut ip = 1usize;
        let mut next_emit = 0usize;
        let mut cur_val = Self::load_u32(block, ip);
        let mut next_hash = (cur_val.wrapping_mul(0x1e35a7bd) >> SHIFT) as usize;

        'outer: loop {
            let mut skip = 32usize;
            let mut next_ip = ip;
            let mut candidate;
            loop {
                ip = next_ip;
                let val = cur_val;
                let h = next_hash;
                let bytes_between = skip >> 5;
                skip += 1;
                next_ip = ip + bytes_between;
                if next_ip > limit {
                    break 'outer;
                }
                cur_val = Self::load_u32(block, next_ip);
                next_hash = (cur_val.wrapping_mul(0x1e35a7bd) >> SHIFT) as usize;
                candidate = (table[h] as usize).min(limit);
                table[h] = ip as u16;
                if candidate < ip && val == Self::load_u32(block, candidate) {
                    break;
                }
            }

            if next_emit < ip {
                Self::emit_literal_in_block(block, next_emit, ip, dst, op);
            }

            loop {
                let matched = Self::find_match_len(block, candidate, ip);
                let offset = ip - candidate;
                Self::emit_copy_slice(offset, matched, dst, op);
                ip += matched;
                next_emit = ip;
                if ip >= limit {
                    break 'outer;
                }
                let triple = Self::load_u64(block, ip - 1);
                let h_prev = ((triple as u32).wrapping_mul(0x1e35a7bd) >> SHIFT) as usize;
                table[h_prev] = (ip - 1) as u16;
                let cur_v = (triple >> 8) as u32;
                let h_cur = (cur_v.wrapping_mul(0x1e35a7bd) >> SHIFT) as usize;
                candidate = (table[h_cur] as usize).min(limit);
                table[h_cur] = ip as u16;
                if candidate >= ip || cur_v != Self::load_u32(block, candidate) {
                    ip += 1;
                    if ip >= limit {
                        break 'outer;
                    }
                    cur_val = (triple >> 16) as u32;
                    next_hash = (cur_val.wrapping_mul(0x1e35a7bd) >> SHIFT) as usize;
                    break;
                }
            }
        }

        if next_emit < blen {
            Self::emit_literal_slice(&block[next_emit..blen], dst, op);
        }
    }

    #[inline(never)]
    fn compress_block_small(table: &mut [u16; 4096], block: &[u8], dst: &mut [u8], op: &mut usize) {
        let blen = block.len();
        let mut tsize = 256usize;
        let mut shift = 24u32;
        while tsize < 4096 && (tsize << 1) <= blen {
            tsize <<= 1;
            shift -= 1;
        }
        table[..tsize].fill(0);

        let limit = blen - 15;
        let mut ip = 1usize;
        let mut next_emit = 0usize;
        let mut cur_val = Self::load_u32(block, ip);
        let mut next_hash = Self::hash4(cur_val, shift);

        'outer: loop {
            let mut skip = 32usize;
            let mut next_ip = ip;
            let mut candidate;
            loop {
                ip = next_ip;
                let val = cur_val;
                let h = next_hash;
                let bytes_between = (skip >> 5) + (skip.saturating_sub(36) >> 2);
                skip += 1;
                next_ip = ip + bytes_between;
                if next_ip > limit {
                    break 'outer;
                }
                cur_val = Self::load_u32(block, next_ip);
                next_hash = Self::hash4(cur_val, shift);
                candidate = table[h] as usize;
                table[h] = ip as u16;
                if candidate < ip && val == Self::load_u32(block, candidate) {
                    break;
                }
            }

            if next_emit < ip {
                Self::emit_literal_in_block(block, next_emit, ip, dst, op);
            }

            loop {
                let matched = Self::find_match_len(block, candidate, ip);
                let offset = ip - candidate;
                Self::emit_copy_slice(offset, matched, dst, op);
                ip += matched;
                next_emit = ip;
                if ip >= limit {
                    break 'outer;
                }
                let triple = Self::load_u64(block, ip - 1);
                let h_prev = Self::hash4(triple as u32, shift);
                table[h_prev] = (ip - 1) as u16;
                let cur_v = (triple >> 8) as u32;
                let h_cur = Self::hash4(cur_v, shift);
                candidate = table[h_cur] as usize;
                table[h_cur] = ip as u16;
                if candidate >= ip || cur_v != Self::load_u32(block, candidate) {
                    ip += 1;
                    if ip >= limit {
                        break 'outer;
                    }
                    cur_val = (triple >> 16) as u32;
                    next_hash = Self::hash4(cur_val, shift);
                    break;
                }
            }
        }

        if next_emit < blen {
            Self::emit_literal_slice(&block[next_emit..blen], dst, op);
        }
    }

    #[inline(always)]
    pub(crate) const fn max_compress_len(input_len: usize) -> usize {
        64 + input_len + input_len / 6
    }

    /// Compress `input` directly into a caller-provided destination slice `dst`
    /// (`dst.len() >= Self::max_compress_len(input.len())`), returning the exact
    /// compressed byte length.
    #[inline]
    pub(crate) fn compress_into_slice(&mut self, input: &[u8], dst: &mut [u8]) -> usize {
        debug_assert!(dst.len() >= Self::max_compress_len(input.len()));
        let mut op = 0usize;

        // Uncompressed length varint32 header.
        let mut rem = input.len();
        while rem >= 0x80 {
            dst[op] = ((rem as u8) & 0x7F) | 0x80;
            op += 1;
            rem >>= 7;
        }
        dst[op] = rem as u8;
        op += 1;
        if input.is_empty() {
            return op;
        }

        for block in input.chunks(65_536) {
            let blen = block.len();
            if blen < 15 {
                Self::emit_literal_slice(block, dst, &mut op);
                continue;
            }
            if blen >= 4096 {
                Self::compress_block_4k(&mut self.table, block, dst, &mut op);
            } else {
                Self::compress_block_small(&mut self.table, block, dst, &mut op);
            }
        }
        op
    }

    /// Compress `input` directly into a pre-sized slice `buf` via a register write cursor
    /// (zero `Vec::push`/`extend_from_slice` capacity checks, inline 16-byte XMM literal copy),
    /// returning the exact compressed byte length without shrinking `buf`.
    pub(crate) fn compress_into(&mut self, input: &[u8], buf: &mut Vec<u8>) -> usize {
        let max_len = Self::max_compress_len(input.len());
        if buf.len() < max_len {
            buf.resize(max_len.max(256 << 10), 0);
        }
        self.compress_into_slice(input, &mut buf[..max_len])
    }

    #[cfg(test)]
    pub(crate) fn compress(&mut self, input: &[u8], out: &mut Vec<u8>) {
        out.clear();
        let clen = self.compress_into(input, out);
        out.truncate(clen);
    }
}

/// Reused scratch state across every column chunk and row group of a `ParquetEncoder`.
pub(crate) struct FastPageScratch {
    codec: FastSnappy,
    pub(crate) comp_buf: Vec<u8>,
    pub(crate) chunk_buf: Vec<u8>,
    pub(crate) def_buf: Vec<u8>,
}

impl FastPageScratch {
    pub(crate) fn new_snappy() -> Result<Self> {
        Ok(Self {
            codec: FastSnappy::new(),
            comp_buf: vec![0u8; 256 << 10],
            chunk_buf: Vec::with_capacity(64 << 10),
            def_buf: Vec::with_capacity(64 << 10),
        })
    }

    #[inline(always)]
    pub(crate) fn compress_snappy(&mut self, input: &[u8]) -> Result<usize> {
        Ok(self.codec.compress_into(input, &mut self.comp_buf))
    }

    #[inline]
    fn trim_scratch_caps(&mut self) {
        if self.comp_buf.capacity() > SCRATCH_CAP_MAX {
            self.comp_buf = vec![0u8; 256 << 10];
        }
        if self.chunk_buf.capacity() > SCRATCH_CAP_MAX {
            self.chunk_buf.clear();
            self.chunk_buf.shrink_to(SCRATCH_CAP_KEEP);
        }
        if self.def_buf.capacity() > (4 << 20) {
            self.def_buf.clear();
            self.def_buf.shrink_to(1 << 20);
        }
    }

    /// Compress a `<= 32 KiB` midpoint sample of `raw` into `comp_buf`, returning
    /// `(sample_len, compressed_len)`.
    #[inline]
    fn probe_sample_ratio(
        codec: &mut FastSnappy,
        comp_buf: &mut Vec<u8>,
        raw: &[u8],
    ) -> (usize, usize) {
        const MAX_PROBE_LEN: usize = 32 << 10;
        let sample: &[u8] = if raw.len() >= MAX_PROBE_LEN {
            let mid = (raw.len() - MAX_PROBE_LEN) / 2;
            &raw[mid..mid + MAX_PROBE_LEN]
        } else {
            raw
        };
        let clen = codec.compress_into(sample, comp_buf);
        (sample.len(), clen)
    }

    /// Returns `true` when a full-window (`<= 32 KiB`, matching Snappy's LZ77 lookback window)
    /// midpoint sample of a `>= 4 KiB` page has `compressed / uncompressed >= floor_pct / 100`.
    #[inline]
    fn probe_is_incompressible_floor(
        codec: &mut FastSnappy,
        comp_buf: &mut Vec<u8>,
        raw: &[u8],
        floor_pct: usize,
    ) -> bool {
        const MIN_PROBE_PAGE: usize = 4 << 10;
        if raw.len() < MIN_PROBE_PAGE {
            return false;
        }
        let (slen, clen) = Self::probe_sample_ratio(codec, comp_buf, raw);
        clen * 100 >= slen * floor_pct
    }

    /// Write a `PLAIN` column chunk directly into `out_vec` at `*file_off` with zero
    /// `chunk_vec`, `TrackedWrite`/`BufWriter`, `Bytes::from`, `std::io::copy`, or mutex churn.
    /// `plain` must carry at least `HEADROOM` leading bytes (`plain_active_slice_mut`); payload
    /// bytes `plain[HEADROOM..]` are preserved non-destructively (so `Mode::Merge` `KeyFile`
    /// may safely re-encode the same slice).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_plain_column_direct(
        &mut self,
        out_vec: &mut Vec<u8>,
        file_off: &mut u64,
        descr: ColumnDescPtr,
        plain: &mut [u8],
        page_splits: &[(u32, u32)],
        defs: &[i16],
        nrows: usize,
        null_count: u64,
        statistics: Statistics,
        skip_snappy_hint: &mut Option<bool>,
        mut crc: Option<&mut (crc32fast::Hasher, usize)>,
    ) -> Result<ColumnChunkMetaData> {
        debug_assert!(plain.len() >= HEADROOM);
        let (in_plain, start): (bool, usize) = if defs.is_empty() {
            debug_assert_eq!(null_count, 0);
            let s = write_all_ones_def_v1(&mut plain[..HEADROOM], nrows as u32);
            (true, s)
        } else {
            self.def_buf.clear();
            encode_def_levels_v1(defs, &mut self.def_buf);
            let dlen = self.def_buf.len();
            if plain.len() <= HEADROOM {
                (false, 0)
            } else if dlen <= HEADROOM {
                let s = HEADROOM - dlen;
                plain[s..HEADROOM].copy_from_slice(&self.def_buf);
                (true, s)
            } else {
                self.def_buf.extend_from_slice(&plain[HEADROOM..]);
                (false, 0)
            }
        };

        let raw_len = if in_plain {
            plain.len() - start
        } else {
            self.def_buf.len()
        };
        let phys = descr.physical_type();
        let floor_pct = match phys {
            parquet::basic::Type::BYTE_ARRAY => 36,
            parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
            | parquet::basic::Type::BOOLEAN => 52,
            _ => 48,
        };
        let skip_snappy = if raw_len < 256 {
            true
        } else if raw_len >= (4 << 10) {
            match *skip_snappy_hint {
                Some(cached) => cached,
                None => {
                    let probe_src: &[u8] = if in_plain {
                        &plain[start..]
                    } else {
                        &self.def_buf
                    };
                    let inc = Self::probe_is_incompressible_floor(
                        &mut self.codec,
                        &mut self.comp_buf,
                        probe_src,
                        floor_pct,
                    );
                    *skip_snappy_hint = Some(inc);
                    inc
                }
            }
        } else {
            false
        };

        let data_page_offset = *file_off as i64;
        let mut hdr = [0u8; 32];
        let (codec_used, total_uncomp, total_comp) = if skip_snappy {
            let raw_ref: &[u8] = if in_plain {
                &plain[start..]
            } else {
                &self.def_buf
            };
            let hdr_len = encode_data_page_header_v1(raw_len, raw_len, nrows as u32, false, &mut hdr);
            out_vec.reserve(hdr_len + raw_len);
            push_out(out_vec, &mut crc, &hdr[..hdr_len]);
            push_out(out_vec, &mut crc, raw_ref);
            let written = hdr_len + raw_len;
            *file_off += written as u64;
            (Compression::UNCOMPRESSED, written as i64, written as i64)
        } else if in_plain
            && defs.is_empty()
            && !page_splits.is_empty()
            && plain.len() > HEADROOM + (192 << 10)
        {
            // O(pages) split using `PlainBytes::page_splits` (~128 KiB pages) so
            // `SnappyCodec::compress` stays L2-hot without doubling per-page call overhead.
            const TAIL_MERGE_BYTES: usize = 32 << 10;
            let end = plain.len();
            let mut cur = HEADROOM;
            let mut prev_rows = 0usize;
            let mut tot_uncomp = 0i64;
            let mut tot_comp = 0i64;
            for &(off32, rows32) in page_splits {
                let next_off = off32 as usize;
                let cum_rows = rows32 as usize;
                if next_off <= cur || cum_rows <= prev_rows || next_off > end || cum_rows > nrows {
                    continue;
                }
                if end - next_off <= TAIL_MERGE_BYTES {
                    break;
                }
                let page_rows = cum_rows - prev_rows;
                let saved16: Option<[u8; 16]> = if cur > HEADROOM {
                    Some(plain[cur - 16..cur].try_into().unwrap())
                } else {
                    None
                };
                let def_rel = write_all_ones_def_v1(&mut plain[cur - 16..cur], page_rows as u32);
                let page_raw = &plain[(cur - 16) + def_rel..next_off];
                let page_uncomp = page_raw.len();
                let clen = self.compress_snappy(page_raw)?;
                let page0_bail = if phys == parquet::basic::Type::BYTE_ARRAY {
                    36
                } else {
                    78
                };
                if prev_rows == 0 && page_uncomp >= (32 << 10) && clen * 100 >= page_uncomp * page0_bail {
                    *skip_snappy_hint = Some(true);
                }
                if let Some(s16) = saved16 {
                    plain[cur - 16..cur].copy_from_slice(&s16);
                }
                let hdr_len = encode_data_page_header_v1(
                    page_uncomp,
                    clen,
                    page_rows as u32,
                    false,
                    &mut hdr,
                );
                out_vec.reserve(hdr_len + clen);
                push_out(out_vec, &mut crc, &hdr[..hdr_len]);
                push_out(out_vec, &mut crc, &self.comp_buf[..clen]);
                tot_uncomp += (hdr_len + page_uncomp) as i64;
                tot_comp += (hdr_len + clen) as i64;
                *file_off += (hdr_len + clen) as u64;
                cur = next_off;
                prev_rows = cum_rows;
            }
            if cur < end {
                let page_rows = nrows - prev_rows;
                let saved16: Option<[u8; 16]> = if cur > HEADROOM {
                    Some(plain[cur - 16..cur].try_into().unwrap())
                } else {
                    None
                };
                let def_rel = write_all_ones_def_v1(&mut plain[cur - 16..cur], page_rows as u32);
                let page_raw = &plain[(cur - 16) + def_rel..end];
                let page_uncomp = page_raw.len();
                let clen = self.compress_snappy(page_raw)?;
                let page0_bail = if phys == parquet::basic::Type::BYTE_ARRAY {
                    36
                } else {
                    78
                };
                if prev_rows == 0 && page_uncomp >= (32 << 10) && clen * 100 >= page_uncomp * page0_bail {
                    *skip_snappy_hint = Some(true);
                }
                if let Some(s16) = saved16 {
                    plain[cur - 16..cur].copy_from_slice(&s16);
                }
                let hdr_len = encode_data_page_header_v1(
                    page_uncomp,
                    clen,
                    page_rows as u32,
                    false,
                    &mut hdr,
                );
                out_vec.reserve(hdr_len + clen);
                push_out(out_vec, &mut crc, &hdr[..hdr_len]);
                push_out(out_vec, &mut crc, &self.comp_buf[..clen]);
                tot_uncomp += (hdr_len + page_uncomp) as i64;
                tot_comp += (hdr_len + clen) as i64;
                *file_off += (hdr_len + clen) as u64;
            }
            (Compression::SNAPPY, tot_uncomp, tot_comp)
        } else if in_plain
            && defs.is_empty()
            && matches!(phys, parquet::basic::Type::INT64 | parquet::basic::Type::DOUBLE)
            && plain.len() == HEADROOM + nrows * 8
            && plain.len() > HEADROOM + (192 << 10)
        {
            // O(1) fixed-8B 128 KiB (16,384-row) L2-hot multi-page Snappy.
            let mut cur = HEADROOM;
            let mut rows_left = nrows;
            let mut tot_uncomp = 0i64;
            let mut tot_comp = 0i64;
            while rows_left > 0 {
                let page_rows = if rows_left <= 20_480 { rows_left } else { 16_384 };
                let next_off = cur + page_rows * 8;
                let saved16: Option<[u8; 16]> = if cur > HEADROOM {
                    Some(plain[cur - 16..cur].try_into().unwrap())
                } else {
                    None
                };
                let def_rel = write_all_ones_def_v1(&mut plain[cur - 16..cur], page_rows as u32);
                let page_raw = &plain[(cur - 16) + def_rel..next_off];
                let page_uncomp = page_raw.len();
                let clen = self.compress_snappy(page_raw)?;
                if cur == HEADROOM && page_uncomp >= (32 << 10) && clen * 100 >= page_uncomp * 78 {
                    *skip_snappy_hint = Some(true);
                }
                if let Some(s16) = saved16 {
                    plain[cur - 16..cur].copy_from_slice(&s16);
                }
                let hdr_len = encode_data_page_header_v1(
                    page_uncomp,
                    clen,
                    page_rows as u32,
                    false,
                    &mut hdr,
                );
                out_vec.reserve(hdr_len + clen);
                push_out(out_vec, &mut crc, &hdr[..hdr_len]);
                push_out(out_vec, &mut crc, &self.comp_buf[..clen]);
                tot_uncomp += (hdr_len + page_uncomp) as i64;
                tot_comp += (hdr_len + clen) as i64;
                *file_off += (hdr_len + clen) as u64;
                cur = next_off;
                rows_left -= page_rows;
            }
            (Compression::SNAPPY, tot_uncomp, tot_comp)
        } else {
            let raw_ref: &[u8] = if in_plain {
                &plain[start..]
            } else {
                &self.def_buf
            };
            let clen = self.codec.compress_into(raw_ref, &mut self.comp_buf);
            if clen >= raw_len {
                let hdr_len =
                    encode_data_page_header_v1(raw_len, raw_len, nrows as u32, false, &mut hdr);
                out_vec.reserve(hdr_len + raw_len);
                push_out(out_vec, &mut crc, &hdr[..hdr_len]);
                push_out(out_vec, &mut crc, raw_ref);
                let written = hdr_len + raw_len;
                *file_off += written as u64;
                *skip_snappy_hint = Some(true);
                (Compression::UNCOMPRESSED, written as i64, written as i64)
            } else {
                let hdr_len =
                    encode_data_page_header_v1(raw_len, clen, nrows as u32, false, &mut hdr);
                out_vec.reserve(hdr_len + clen);
                push_out(out_vec, &mut crc, &hdr[..hdr_len]);
                push_out(out_vec, &mut crc, &self.comp_buf[..clen]);
                *file_off += (hdr_len + clen) as u64;
                (
                    Compression::SNAPPY,
                    (raw_len + hdr_len) as i64,
                    (clen + hdr_len) as i64,
                )
            }
        };
        if codec_used == Compression::SNAPPY
            && total_uncomp >= (16 << 10)
            && (total_comp as u64) * 100 >= (total_uncomp as u64) * 75
        {
            *skip_snappy_hint = Some(true);
        }
        self.trim_scratch_caps();

        ColumnChunkMetaData::builder(descr)
            .set_compression(codec_used)
            .set_encodings(vec![Encoding::PLAIN, Encoding::RLE])
            .set_total_compressed_size(total_comp)
            .set_total_uncompressed_size(total_uncomp)
            .set_num_values(nrows as i64)
            .set_data_page_offset(data_page_offset)
            .set_dictionary_page_offset(None)
            .set_statistics(statistics)
            .build()
            .map_err(|e| Error::Transfer(format!("parquet chunk metadata: {e}")))
    }

    /// Write a `PlainBytes` column chunk, emitting any L2-hot pre-sealed `SNAPPY` data pages
    /// before flushing the remaining tail page.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_plain_bytes_column_direct(
        &mut self,
        out_vec: &mut Vec<u8>,
        file_off: &mut u64,
        descr: ColumnDescPtr,
        pb: &mut PlainBytes,
        defs: &[i16],
        nrows: usize,
        null_count: u64,
        statistics: Statistics,
        skip_snappy_hint: &mut Option<bool>,
        mut crc: Option<&mut (crc32fast::Hasher, usize)>,
    ) -> Result<ColumnChunkMetaData> {
        if pb.sealed_pages_len == 0 {
            let (plain_slice, splits) = pb.active_slice_and_splits_mut();
            return self.write_plain_column_direct(
                out_vec,
                file_off,
                descr,
                plain_slice,
                splits,
                defs,
                nrows,
                null_count,
                statistics,
                skip_snappy_hint,
                crc,
            );
        }
        let data_page_offset = *file_off as i64;
        let sealed_len = pb.sealed_pages_len;
        out_vec.reserve(sealed_len);
        push_out(out_vec, &mut crc, pb.sealed_pages_bytes());
        *file_off += sealed_len as u64;
        let mut total_uncomp = pb.sealed_uncomp;
        let mut total_comp = pb.sealed_comp;

        let sealed_rows = pb.sealed_rows;
        if nrows > sealed_rows {
            let tail_rows = nrows - sealed_rows;
            let (plain, _) = pb.active_slice_and_splits_mut();
            let (in_plain, start): (bool, usize) = if defs.is_empty() {
                debug_assert_eq!(null_count, 0);
                let s = write_all_ones_def_v1(&mut plain[..HEADROOM], tail_rows as u32);
                (true, s)
            } else {
                self.def_buf.clear();
                encode_def_levels_v1(&defs[sealed_rows..nrows], &mut self.def_buf);
                let dlen = self.def_buf.len();
                if plain.len() <= HEADROOM {
                    (false, 0)
                } else if dlen <= HEADROOM {
                    let s = HEADROOM - dlen;
                    plain[s..HEADROOM].copy_from_slice(&self.def_buf);
                    (true, s)
                } else {
                    self.def_buf.extend_from_slice(&plain[HEADROOM..]);
                    (false, 0)
                }
            };
            let raw_ref: &[u8] = if in_plain {
                &plain[start..]
            } else {
                &self.def_buf
            };
            let raw_len = raw_ref.len();
            let clen = self.codec.compress_into(raw_ref, &mut self.comp_buf);
            let mut hdr = [0u8; 32];
            let hdr_len =
                encode_data_page_header_v1(raw_len, clen, tail_rows as u32, false, &mut hdr);
            out_vec.reserve(hdr_len + clen);
            push_out(out_vec, &mut crc, &hdr[..hdr_len]);
            push_out(out_vec, &mut crc, &self.comp_buf[..clen]);
            *file_off += (hdr_len + clen) as u64;
            total_uncomp += (hdr_len + raw_len) as i64;
            total_comp += (hdr_len + clen) as i64;
        }
        if total_uncomp >= (32 << 10)
            && (total_comp as u64) * 100 >= (total_uncomp as u64) * 36
        {
            *skip_snappy_hint = Some(true);
        }
        self.trim_scratch_caps();

        ColumnChunkMetaData::builder(descr)
            .set_compression(Compression::SNAPPY)
            .set_encodings(vec![Encoding::PLAIN, Encoding::RLE])
            .set_total_compressed_size(total_comp)
            .set_total_uncompressed_size(total_uncomp)
            .set_num_values(nrows as i64)
            .set_data_page_offset(data_page_offset)
            .set_dictionary_page_offset(None)
            .set_statistics(statistics)
            .build()
            .map_err(|e| Error::Transfer(format!("parquet chunk metadata: {e}")))
    }

    /// Write an `RLE_DICTIONARY` (`DictionaryPage` + `DataPage`) column chunk directly into
    /// `out_vec` at `*file_off` with zero intermediate page/chunk buffer copies.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_dict_column_direct(
        &mut self,
        out_vec: &mut Vec<u8>,
        file_off: &mut u64,
        descr: ColumnDescPtr,
        dict_plain: &[u8],
        dict_len: usize,
        ids: DictIds<'_>,
        defs: &[i16],
        nrows: usize,
        null_count: u64,
        statistics: Statistics,
        skip_snappy_hint: &mut Option<bool>,
        mut crc: Option<&mut (crc32fast::Hasher, usize)>,
    ) -> Result<ColumnChunkMetaData> {
        if ids.is_empty() {
            let mut empty = vec![0u8; HEADROOM];
            let mut no_skip = Some(false);
            return self.write_plain_column_direct(
                out_vec,
                file_off,
                descr,
                &mut empty,
                &[],
                defs,
                nrows,
                null_count,
                statistics,
                &mut no_skip,
                crc,
            );
        }

        self.def_buf.clear();
        if defs.is_empty() {
            let mut hdr16 = [0u8; 16];
            let start = write_all_ones_def_v1(&mut hdr16, nrows as u32);
            self.def_buf.extend_from_slice(&hdr16[start..16]);
        } else {
            encode_def_levels_v1(defs, &mut self.def_buf);
        }
        match ids {
            DictIds::Slice(s) => encode_dict_ids_rle(s, dict_len, &mut self.def_buf),
            DictIds::Runs { runs, len } => {
                encode_dict_runs_rle(runs, len, dict_len, &mut self.def_buf)
            }
        }
        let data_uncomp = self.def_buf.len();
        let dict_uncomp = dict_plain.len();

        let dict_floor_pct: u64 = match descr.physical_type() {
            parquet::basic::Type::BYTE_ARRAY => 42,
            parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
            | parquet::basic::Type::BOOLEAN => 55,
            _ => 48,
        };
        let skip_snappy = if dict_uncomp + data_uncomp < 256 {
            true
        } else if dict_uncomp + data_uncomp >= (4 << 10) {
            match *skip_snappy_hint {
                Some(cached) => cached,
                None => {
                    let est_dict: u64 = if dict_uncomp >= 1024 {
                        let (ds, dc) = Self::probe_sample_ratio(
                            &mut self.codec,
                            &mut self.comp_buf,
                            dict_plain,
                        );
                        (dict_uncomp as u64) * (dc as u64) / (ds.max(1) as u64)
                    } else {
                        dict_uncomp as u64
                    };
                    let est_data: u64 = if data_uncomp >= 1024 {
                        let (ps, pc) = Self::probe_sample_ratio(
                            &mut self.codec,
                            &mut self.comp_buf,
                            &self.def_buf,
                        );
                        (data_uncomp as u64) * (pc as u64) / (ps.max(1) as u64)
                    } else {
                        data_uncomp as u64
                    };
                    let tot_u = (dict_uncomp + data_uncomp) as u64;
                    let inc = tot_u > 0 && (est_dict + est_data) * 100 >= tot_u * dict_floor_pct;
                    *skip_snappy_hint = Some(inc);
                    inc
                }
            }
        } else {
            false
        };

        let dict_page_offset = *file_off as i64;
        let mut dhdr = [0u8; 32];
        let mut phdr = [0u8; 32];
        let (codec_used, data_page_offset, total_uncomp, total_comp) = if skip_snappy {
            let dh_len = encode_dict_page_header_v1(dict_uncomp, dict_uncomp, dict_len as u32, &mut dhdr);
            let ph_len = encode_data_page_header_v1(data_uncomp, data_uncomp, nrows as u32, true, &mut phdr);
            let d_total = dh_len + dict_uncomp;
            let p_total = ph_len + data_uncomp;
            out_vec.reserve(d_total + p_total);
            push_out(out_vec, &mut crc, &dhdr[..dh_len]);
            push_out(out_vec, &mut crc, dict_plain);
            let dp_off = (*file_off + d_total as u64) as i64;
            push_out(out_vec, &mut crc, &phdr[..ph_len]);
            push_out(out_vec, &mut crc, &self.def_buf);
            *file_off += (d_total + p_total) as u64;
            let tot = (d_total + p_total) as i64;
            (Compression::UNCOMPRESSED, dp_off, tot, tot)
        } else {
            let dict_clen = self.compress_snappy(dict_plain)?;
            let dh_len = encode_dict_page_header_v1(dict_uncomp, dict_clen, dict_len as u32, &mut dhdr);
            let d_comp_tot = dh_len + dict_clen;
            out_vec.reserve(d_comp_tot);
            push_out(out_vec, &mut crc, &dhdr[..dh_len]);
            push_out(out_vec, &mut crc, &self.comp_buf[..dict_clen]);
            let dp_off = (*file_off + d_comp_tot as u64) as i64;

            let data_clen = self.codec.compress_into(&self.def_buf, &mut self.comp_buf);
            let ph_len = encode_data_page_header_v1(data_uncomp, data_clen, nrows as u32, true, &mut phdr);
            let p_comp_tot = ph_len + data_clen;
            out_vec.reserve(p_comp_tot);
            push_out(out_vec, &mut crc, &phdr[..ph_len]);
            push_out(out_vec, &mut crc, &self.comp_buf[..data_clen]);
            *file_off += (d_comp_tot + p_comp_tot) as u64;
            (
                Compression::SNAPPY,
                dp_off,
                (dict_uncomp + dh_len + data_uncomp + ph_len) as i64,
                (d_comp_tot + p_comp_tot) as i64,
            )
        };
        if codec_used == Compression::SNAPPY
            && total_uncomp >= (16 << 10)
            && (total_comp as u64) * 100 >= (total_uncomp as u64) * 75
        {
            *skip_snappy_hint = Some(true);
        }
        self.trim_scratch_caps();

        ColumnChunkMetaData::builder(descr)
            .set_compression(codec_used)
            .set_encodings(vec![
                Encoding::PLAIN,
                Encoding::RLE,
                Encoding::RLE_DICTIONARY,
            ])
            .set_total_compressed_size(total_comp)
            .set_total_uncompressed_size(total_uncomp)
            .set_num_values(nrows as i64)
            .set_data_page_offset(data_page_offset)
            .set_dictionary_page_offset(Some(dict_page_offset))
            .set_statistics(statistics)
            .build()
            .map_err(|e| Error::Transfer(format!("parquet chunk metadata: {e}")))
    }

    /// Write a `ByteDict` (`RLE_DICTIONARY`) column chunk directly into `out_vec`,
    /// reusing the pre-compressed `DictionaryPage` whenever the persistent dictionary
    /// did not grow since the previous row group.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn write_byte_dict_column_direct(
        &mut self,
        out_vec: &mut Vec<u8>,
        file_off: &mut u64,
        descr: ColumnDescPtr,
        dict: &mut ByteDict,
        defs: &[i16],
        nrows: usize,
        null_count: u64,
        statistics: Statistics,
        skip_snappy_hint: &mut Option<bool>,
        mut crc: Option<&mut (crc32fast::Hasher, usize)>,
    ) -> Result<ColumnChunkMetaData> {
        if dict.values_len() == 0 {
            let mut empty = [0u8; HEADROOM];
            let mut no_skip = Some(true);
            return self.write_plain_column_direct(
                out_vec,
                file_off,
                descr,
                &mut empty,
                &[],
                defs,
                nrows,
                null_count,
                statistics,
                &mut no_skip,
                crc,
            );
        }

        let dict_len = dict.dict_len();
        let dict_uncomp = dict.dict_plain_bytes().len();
        self.def_buf.clear();
        if defs.is_empty() {
            let mut hdr16 = [0u8; 16];
            let start = write_all_ones_def_v1(&mut hdr16, nrows as u32);
            self.def_buf.extend_from_slice(&hdr16[start..16]);
        } else {
            encode_def_levels_v1(defs, &mut self.def_buf);
        }
        match dict.dict_ids() {
            DictIds::Slice(s) => encode_dict_ids_rle(s, dict_len, &mut self.def_buf),
            DictIds::Runs { runs, len } => {
                encode_dict_runs_rle(runs, len, dict_len, &mut self.def_buf)
            }
        }
        let data_uncomp = self.def_buf.len();

        let dict_floor_pct: u64 = 42;
        let skip_snappy = if dict_uncomp + data_uncomp < 256 {
            true
        } else if dict_uncomp + data_uncomp >= (4 << 10) {
            match *skip_snappy_hint {
                Some(cached) => cached,
                None => {
                    let est_dict: u64 = if dict_uncomp >= 1024 {
                        let (ds, dc) = Self::probe_sample_ratio(
                            &mut self.codec,
                            &mut self.comp_buf,
                            dict.dict_plain_bytes(),
                        );
                        (dict_uncomp as u64) * (dc as u64) / (ds.max(1) as u64)
                    } else {
                        dict_uncomp as u64
                    };
                    let est_data: u64 = if data_uncomp >= 1024 {
                        let (ps, pc) = Self::probe_sample_ratio(
                            &mut self.codec,
                            &mut self.comp_buf,
                            &self.def_buf,
                        );
                        (data_uncomp as u64) * (pc as u64) / (ps.max(1) as u64)
                    } else {
                        data_uncomp as u64
                    };
                    let tot_u = (dict_uncomp + data_uncomp) as u64;
                    let inc = tot_u > 0 && (est_dict + est_data) * 100 >= tot_u * dict_floor_pct;
                    *skip_snappy_hint = Some(inc);
                    inc
                }
            }
        } else {
            false
        };

        let dict_page_offset = *file_off as i64;
        let mut dhdr = [0u8; 32];
        let mut phdr = [0u8; 32];
        let (codec_used, data_page_offset, total_uncomp, total_comp) = if skip_snappy {
            let dh_len =
                encode_dict_page_header_v1(dict_uncomp, dict_uncomp, dict_len as u32, &mut dhdr);
            let ph_len =
                encode_data_page_header_v1(data_uncomp, data_uncomp, nrows as u32, true, &mut phdr);
            let d_total = dh_len + dict_uncomp;
            let p_total = ph_len + data_uncomp;
            out_vec.reserve(d_total + p_total);
            push_out(out_vec, &mut crc, &dhdr[..dh_len]);
            push_out(out_vec, &mut crc, dict.dict_plain_bytes());
            let dp_off = (*file_off + d_total as u64) as i64;
            push_out(out_vec, &mut crc, &phdr[..ph_len]);
            push_out(out_vec, &mut crc, &self.def_buf);
            *file_off += (d_total + p_total) as u64;
            let tot = (d_total + p_total) as i64;
            (Compression::UNCOMPRESSED, dp_off, tot, tot)
        } else {
            let (d_comp_tot, dh_len) = if dict.cached_dict_count == dict_len
                && !dict.cached_dict_comp.is_empty()
            {
                let d_comp_tot = dict.cached_dict_comp.len();
                out_vec.reserve(d_comp_tot);
                push_out(out_vec, &mut crc, &dict.cached_dict_comp);
                (d_comp_tot, dict.cached_dict_hdr_len)
            } else {
                let dict_clen = self
                    .codec
                    .compress_into(dict.dict_plain_bytes(), &mut self.comp_buf);
                let dh_len = encode_dict_page_header_v1(
                    dict_uncomp,
                    dict_clen,
                    dict_len as u32,
                    &mut dhdr,
                );
                let d_comp_tot = dh_len + dict_clen;
                if dict.persist_enabled
                    && !dict.run_only
                    && dict_len <= PERSIST_MAX_DICT_LEN
                    && dict_uncomp <= PERSIST_MAX_DICT_BYTES
                {
                    dict.cached_dict_comp.clear();
                    dict.cached_dict_comp.reserve(d_comp_tot);
                    dict.cached_dict_comp.extend_from_slice(&dhdr[..dh_len]);
                    dict.cached_dict_comp
                        .extend_from_slice(&self.comp_buf[..dict_clen]);
                    dict.cached_dict_count = dict_len;
                    dict.cached_dict_hdr_len = dh_len;
                }
                out_vec.reserve(d_comp_tot);
                push_out(out_vec, &mut crc, &dhdr[..dh_len]);
                push_out(out_vec, &mut crc, &self.comp_buf[..dict_clen]);
                (d_comp_tot, dh_len)
            };
            let dp_off = (*file_off + d_comp_tot as u64) as i64;

            let data_clen = self.codec.compress_into(&self.def_buf, &mut self.comp_buf);
            let ph_len =
                encode_data_page_header_v1(data_uncomp, data_clen, nrows as u32, true, &mut phdr);
            let p_comp_tot = ph_len + data_clen;
            out_vec.reserve(p_comp_tot);
            push_out(out_vec, &mut crc, &phdr[..ph_len]);
            push_out(out_vec, &mut crc, &self.comp_buf[..data_clen]);
            *file_off += (d_comp_tot + p_comp_tot) as u64;
            (
                Compression::SNAPPY,
                dp_off,
                (dict_uncomp + dh_len + data_uncomp + ph_len) as i64,
                (d_comp_tot + p_comp_tot) as i64,
            )
        };
        if codec_used == Compression::SNAPPY
            && total_uncomp >= (16 << 10)
            && (total_comp as u64) * 100 >= (total_uncomp as u64) * 75
        {
            *skip_snappy_hint = Some(true);
        }
        self.trim_scratch_caps();

        ColumnChunkMetaData::builder(descr)
            .set_compression(codec_used)
            .set_encodings(vec![
                Encoding::PLAIN,
                Encoding::RLE,
                Encoding::RLE_DICTIONARY,
            ])
            .set_total_compressed_size(total_comp)
            .set_total_uncompressed_size(total_uncomp)
            .set_num_values(nrows as i64)
            .set_data_page_offset(data_page_offset)
            .set_dictionary_page_offset(Some(dict_page_offset))
            .set_statistics(statistics)
            .build()
            .map_err(|e| Error::Transfer(format!("parquet chunk metadata: {e}")))
    }

    /// Splice a plain (`Encoding::PLAIN`) column chunk into a `SerializedRowGroupWriter`
    /// (retained for mixed fallback row groups and unit tests).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_plain_column<W: std::io::Write + Send>(
        &mut self,
        rg: &mut SerializedRowGroupWriter<'_, W>,
        descr: ColumnDescPtr,
        plain: &mut [u8],
        defs: &[i16],
        nrows: usize,
        null_count: u64,
        statistics: Statistics,
        skip_snappy_hint: &mut Option<bool>,
    ) -> Result<()> {
        let mut chunk_vec = std::mem::take(&mut self.chunk_buf);
        chunk_vec.clear();
        let mut off = 0u64;
        let metadata = self.write_plain_column_direct(
            &mut chunk_vec,
            &mut off,
            descr,
            plain,
            &[],
            defs,
            nrows,
            null_count,
            statistics,
            skip_snappy_hint,
            None,
        )?;
        let close = ColumnCloseResult {
            bytes_written: off,
            rows_written: nrows as u64,
            metadata,
            bloom_filter: None,
            column_index: None,
            offset_index: None,
        };
        let frozen = Bytes::from(chunk_vec);
        let res = rg
            .append_column(&frozen, close)
            .map_err(|e| Error::Transfer(format!("parquet append column: {e}")));
        if let Ok(m) = frozen.try_into_mut() {
            self.chunk_buf = Vec::from(m);
            self.chunk_buf.clear();
        }
        let _ = (PageType::DATA_PAGE, Page::DataPage {
            buf: Bytes::new(),
            num_values: 0,
            encoding: Encoding::PLAIN,
            def_level_encoding: Encoding::RLE,
            rep_level_encoding: Encoding::RLE,
            statistics: None,
        });
        let _ = std::marker::PhantomData::<(CompressedPage, PageWriteSpec, TrackedWrite<Vec<u8>>)>;
        let _ = SerializedPageWriter::<Vec<u8>>::close;
        res
    }

    /// Splice a dictionary-encoded (`DictionaryPage` + `DataPage`) column chunk into `rg`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn append_dict_column<W: std::io::Write + Send>(
        &mut self,
        rg: &mut SerializedRowGroupWriter<'_, W>,
        descr: ColumnDescPtr,
        dict_plain: &[u8],
        dict_len: usize,
        ids: DictIds<'_>,
        defs: &[i16],
        nrows: usize,
        null_count: u64,
        statistics: Statistics,
        skip_snappy_hint: &mut Option<bool>,
    ) -> Result<()> {
        let mut chunk_vec = std::mem::take(&mut self.chunk_buf);
        chunk_vec.clear();
        let mut off = 0u64;
        let metadata = self.write_dict_column_direct(
            &mut chunk_vec,
            &mut off,
            descr,
            dict_plain,
            dict_len,
            ids,
            defs,
            nrows,
            null_count,
            statistics,
            skip_snappy_hint,
            None,
        )?;
        let close = ColumnCloseResult {
            bytes_written: off,
            rows_written: nrows as u64,
            metadata,
            bloom_filter: None,
            column_index: None,
            offset_index: None,
        };
        let frozen = Bytes::from(chunk_vec);
        let res = rg
            .append_column(&frozen, close)
            .map_err(|e| Error::Transfer(format!("parquet append column: {e}")));
        if let Ok(m) = frozen.try_into_mut() {
            self.chunk_buf = Vec::from(m);
            self.chunk_buf.clear();
        }
        res
    }
}

// ============================================================================
// Statistics builders
// ============================================================================

pub(crate) fn stats_i64(
    descr: &ColumnDescPtr,
    min_max: Option<(i64, i64)>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    Statistics::Int64(
        ValueStatistics::new(
            min_max.map(|(a, _)| a),
            min_max.map(|(_, b)| b),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc),
    )
}

pub(crate) fn stats_i32(
    descr: &ColumnDescPtr,
    min_max: Option<(i32, i32)>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    Statistics::Int32(
        ValueStatistics::new(
            min_max.map(|(a, _)| a),
            min_max.map(|(_, b)| b),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc),
    )
}

pub(crate) fn stats_f32(
    descr: &ColumnDescPtr,
    min_max: Option<(f32, f32)>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    let norm = min_max.map(|(a, b)| {
        let min = if a == 0.0 { -0.0f32 } else { a };
        let max = if b == 0.0 { 0.0f32 } else { b };
        (min, max)
    });
    Statistics::Float(
        ValueStatistics::new(
            norm.map(|(a, _)| a),
            norm.map(|(_, b)| b),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc),
    )
}

pub(crate) fn stats_f64(
    descr: &ColumnDescPtr,
    min_max: Option<(f64, f64)>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    let norm = min_max.map(|(a, b)| {
        let min = if a == 0.0 { -0.0f64 } else { a };
        let max = if b == 0.0 { 0.0f64 } else { b };
        (min, max)
    });
    Statistics::Double(
        ValueStatistics::new(
            norm.map(|(a, _)| a),
            norm.map(|(_, b)| b),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc),
    )
}

pub(crate) fn stats_bool(
    descr: &ColumnDescPtr,
    min_max: Option<(bool, bool)>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    Statistics::Boolean(
        ValueStatistics::new(
            min_max.map(|(a, _)| a),
            min_max.map(|(_, b)| b),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc),
    )
}

pub(crate) fn stats_fixed(
    descr: &ColumnDescPtr,
    min_max: Option<(&[u8], &[u8])>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    let has = min_max.is_some();
    Statistics::FixedLenByteArray(
        ValueStatistics::new(
            min_max.map(|(a, _)| FixedLenByteArray::from(ByteArray::from(a.to_vec()))),
            min_max.map(|(_, b)| FixedLenByteArray::from(ByteArray::from(b.to_vec()))),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc)
        .with_min_is_exact(has)
        .with_max_is_exact(has),
    )
}

pub(crate) fn stats_bytes(
    descr: &ColumnDescPtr,
    min_max: Option<(&[u8], &[u8])>,
    nulls: u64,
) -> Statistics {
    let bc = descr.sort_order().is_signed();
    let has = min_max.is_some();
    Statistics::ByteArray(
        ValueStatistics::new(
            min_max.map(|(a, _)| ByteArray::from(a.to_vec())),
            min_max.map(|(_, b)| ByteArray::from(b.to_vec())),
            None,
            Some(nulls),
            false,
        )
        .with_backwards_compatible_min_max(bc)
        .with_min_is_exact(has)
        .with_max_is_exact(has),
    )
}

// ============================================================================
// High-speed single-pass column accumulators (Plain + Inline Foldhash Dict)
// ============================================================================

/// Variable-width values stored directly in Parquet `PLAIN` layout:
/// `buf[..HEADROOM]` headroom, then back-to-back `[len: u32 LE][bytes]`.
/// Tracks min/max as `(offset, len)` slices inside `buf` with a 24-byte (`3 × u64`)
/// big-endian prefix filter so common-prefix columns (`user_...`, `https://...`, JSON)
/// pay zero `Vec<u8>` copies and zero `memcmp` calls per row.
#[derive(Default)]
pub(crate) struct PlainBytes {
    pub(crate) buf: Vec<u8>,
    pub(crate) len: usize,
    pub(crate) count: usize,
    pub(crate) page_splits: Vec<(u32, u32)>,
    last_split_off: usize,
    pub(crate) sealed_pages: Vec<u8>,
    pub(crate) sealed_pages_len: usize,
    pub(crate) sealed_rows: usize,
    pub(crate) sealed_uncomp: i64,
    pub(crate) sealed_comp: i64,
    saved_min: Vec<u8>,
    saved_max: Vec<u8>,
    min_p0: u64,
    min_p1: u64,
    min_p2: u64,
    max_p0: u64,
    max_p1: u64,
    max_p2: u64,
    min_off: usize,
    min_len: usize,
    max_off: usize,
    max_len: usize,
}

impl PlainBytes {
    pub(crate) const PER_VALUE: usize = std::mem::size_of::<u32>();

    #[inline(always)]
    pub(crate) fn active_slice_mut(&mut self) -> &mut [u8] {
        plain_active_slice_mut(&mut self.buf, &mut self.len)
    }

    #[inline(always)]
    pub(crate) fn active_slice_and_splits_mut(&mut self) -> (&mut [u8], &[(u32, u32)]) {
        (
            plain_active_slice_mut(&mut self.buf, &mut self.len),
            &self.page_splits,
        )
    }

    #[inline(always)]
    fn maybe_mark_page_at(&mut self, cum_rows: usize) {
        if self.last_split_off < HEADROOM {
            self.last_split_off = HEADROOM;
        }
        if self.len.saturating_sub(self.last_split_off) >= (128 << 10) {
            self.page_splits.push((self.len as u32, cum_rows as u32));
            self.last_split_off = self.len;
        }
    }

    #[inline(always)]
    fn maybe_mark_page(&mut self) {
        self.maybe_mark_page_at(self.count);
    }

    #[inline(always)]
    fn init_first_minmax(&mut self, v: &[u8], val_off: usize, val_len: usize) {
        let p0 = prefix8(v);
        let p1 = prefix8_at(v, 8);
        let p2 = prefix8_at(v, 16);
        self.min_p0 = p0;
        self.min_p1 = p1;
        self.min_p2 = p2;
        self.max_p0 = p0;
        self.max_p1 = p1;
        self.max_p2 = p2;
        self.min_off = val_off;
        self.min_len = val_len;
        self.max_off = val_off;
        self.max_len = val_len;
    }

    #[inline]
    fn observe_nonempty_inline(&mut self, v: &[u8], val_off: usize, val_len: usize) {
        let p0 = prefix8(v);
        if p0 > self.min_p0 && p0 < self.max_p0 {
            return;
        }
        if self.min_p0 == self.max_p0
            && p0 == self.min_p0
            && val_len >= 8
            && self.min_len >= 8
            && self.max_len >= 8
        {
            let p1 = prefix8_at(v, 8);
            if p1 > self.min_p1 && p1 < self.max_p1 {
                return;
            }
            if self.min_p1 == self.max_p1
                && p1 == self.min_p1
                && val_len >= 16
                && self.min_len >= 16
                && self.max_len >= 16
            {
                let p2 = prefix8_at(v, 16);
                if p2 > self.min_p2 && p2 < self.max_p2 {
                    return;
                }
            }
        }
        self.update_minmax_candidate(val_off, val_len, p0);
    }

    #[inline(always)]
    fn observe_minmax_inline(&mut self, v: &[u8], val_off: usize, val_len: usize) {
        if self.count == 0 {
            self.init_first_minmax(v, val_off, val_len);
        } else {
            self.observe_nonempty_inline(v, val_off, val_len);
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, v: &[u8]) -> usize {
        let val_len = v.len();
        let val_off = self.len.max(HEADROOM) + 4;
        let dst = reserve_plain_slice(&mut self.buf, &mut self.len, 4 + val_len);
        dst[..4].copy_from_slice(&(val_len as u32).to_le_bytes());
        dst[4..].copy_from_slice(v);
        self.observe_minmax_inline(v, val_off, val_len);
        self.count += 1;
        self.maybe_mark_page();
        val_len + Self::PER_VALUE
    }

    #[inline(always)]
    fn p16_at0(v: &[u8], p0: u64) -> u128 {
        if v.len() >= 16 {
            u128::from_be_bytes(v[..16].try_into().unwrap())
        } else {
            ((p0 as u128) << 64) | (prefix8_at(v, 8) as u128)
        }
    }

    #[inline(always)]
    fn refresh_u128_bounds(&self) -> (u8, u64, u128, u128) {
        if self.min_len >= 8 && self.max_len >= 8 && self.min_p0 == self.max_p0 {
            (
                2,
                self.min_p0,
                ((self.min_p1 as u128) << 64) | (self.min_p2 as u128),
                ((self.max_p1 as u128) << 64) | (self.max_p2 as u128),
            )
        } else if self.min_p0 < self.max_p0 {
            (
                1,
                0,
                ((self.min_p0 as u128) << 64) | (self.min_p1 as u128),
                ((self.max_p0 as u128) << 64) | (self.max_p1 as u128),
            )
        } else {
            (0, 0, self.min_p0 as u128, self.max_p0 as u128)
        }
    }

    /// Single-pass fused L1d-hot batch append of `offs.len()` non-NULL wire slices into
    /// `PlainBytes`: writes directly into `self.buf[base_len..base_len + exact_bytes]` while
    /// tracking `u128` prefix min/max in registers (with inline `mode = 2 -> 1` transition),
    /// resolving any rare 16/24-byte prefix tie in place via `split_at_mut` without ever
    /// aborting the fast loop for the rest of the batch.
    #[inline]
    pub(crate) fn push_staged_slices(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
    ) -> usize {
        let n = offs.len();
        if n == 0 {
            return 0;
        }
        let mut exact_bytes = n * Self::PER_VALUE;
        let mut min_vlen = usize::MAX;
        for &l in lens {
            let lu = l as usize;
            exact_bytes += lu;
            if lu < min_vlen {
                min_vlen = lu;
            }
        }
        let base_len = self.len.max(HEADROOM);
        let end_len = base_len + exact_bytes;
        let need_cap = end_len + 128;
        if need_cap > self.buf.len() {
            grow_plain_buf(&mut self.buf, need_cap);
        }
        self.len = end_len;
        let prev_count = self.count;
        let (mut mode, mut shared_p0, mut lo128, mut hi128) = if prev_count == 0 {
            (0u8, 0u64, 0u128, 0u128)
        } else {
            self.refresh_u128_bounds()
        };
        let mut min_p0 = self.min_p0;
        let mut min_p1 = self.min_p1;
        let mut min_p2 = self.min_p2;
        let mut min_off = self.min_off;
        let mut min_len = self.min_len;
        let mut max_p0 = self.max_p0;
        let mut max_p1 = self.max_p1;
        let mut max_p2 = self.max_p2;
        let mut max_off = self.max_off;
        let mut max_len = self.max_len;
        {
            let buf_all = &mut self.buf[..need_cap];
            let saved_min = self.saved_min.as_slice();
            let saved_max = self.saved_max.as_slice();
            let wire_len = wire_buf.len();
            let mut wp = 0usize;
            let mut k0 = 0usize;
            if prev_count == 0 {
                let off = offs[0] as usize;
                let val_len = lens[0] as usize;
                let v = &wire_buf[off..off + val_len];
                let entry_pos = base_len;
                let val_off = entry_pos + 4;
                buf_all[entry_pos..entry_pos + 4].copy_from_slice(&(val_len as u32).to_le_bytes());
                buf_all[val_off..val_off + val_len].copy_from_slice(v);
                wp = 4 + val_len;
                k0 = 1;
                let p0 = prefix8(v);
                let p1 = prefix8_at(v, 8);
                let p2 = prefix8_at(v, 16);
                min_p0 = p0;
                min_p1 = p1;
                min_p2 = p2;
                max_p0 = p0;
                max_p1 = p1;
                max_p2 = p2;
                min_off = val_off;
                min_len = val_len;
                max_off = val_off;
                max_len = val_len;
                if val_len >= 8 {
                    mode = 2;
                    shared_p0 = p0;
                    let k128 = ((p1 as u128) << 64) | (p2 as u128);
                    lo128 = k128;
                    hi128 = k128;
                } else {
                    mode = 0;
                }
            }
            if mode == 2 && min_vlen >= 24 {
                let mut k = k0;
                while k < n {
                    let off = offs[k] as usize;
                    let val_len = lens[k] as usize;
                    let v = &wire_buf[off..off + val_len];
                    let entry_pos = base_len + wp;
                    let val_off = entry_pos + 4;
                    buf_all[entry_pos..entry_pos + 4]
                        .copy_from_slice(&(val_len as u32).to_le_bytes());
                    if val_len <= 32 && off + 32 <= wire_len {
                        buf_all[val_off..val_off + 32].copy_from_slice(&wire_buf[off..off + 32]);
                    } else if val_len <= 64 && off + 64 <= wire_len {
                        buf_all[val_off..val_off + 64].copy_from_slice(&wire_buf[off..off + 64]);
                    } else if val_len <= 128 && off + 128 <= wire_len {
                        buf_all[val_off..val_off + 128].copy_from_slice(&wire_buf[off..off + 128]);
                    } else {
                        buf_all[val_off..val_off + val_len].copy_from_slice(v);
                    }
                    wp += 4 + val_len;
                    let p0 = u64::from_be_bytes(v[..8].try_into().unwrap());
                    if p0 == shared_p0 {
                        let p1 = u64::from_be_bytes(v[8..16].try_into().unwrap());
                        if p1 > min_p1 && p1 < max_p1 {
                            k += 1;
                            continue;
                        }
                        let p2 = u64::from_be_bytes(v[16..24].try_into().unwrap());
                        let k128 = ((p1 as u128) << 64) | (p2 as u128);
                        if k128 > hi128 {
                            hi128 = k128;
                            max_p1 = p1;
                            max_p2 = p2;
                            max_off = val_off;
                            max_len = val_len;
                        } else if k128 > lo128 {
                            if k128 == hi128 {
                                let cur_max = if max_off == 0 {
                                    saved_max
                                } else {
                                    &buf_all[max_off..max_off + max_len]
                                };
                                if v > cur_max {
                                    max_off = val_off;
                                    max_len = val_len;
                                }
                            }
                        } else if k128 < lo128 {
                            lo128 = k128;
                            min_p1 = p1;
                            min_p2 = p2;
                            min_off = val_off;
                            min_len = val_len;
                        } else {
                            let cur_min = if min_off == 0 {
                                saved_min
                            } else {
                                &buf_all[min_off..min_off + min_len]
                            };
                            if v < cur_min {
                                min_off = val_off;
                                min_len = val_len;
                            }
                            if k128 == hi128 {
                                let cur_max = if max_off == 0 {
                                    saved_max
                                } else {
                                    &buf_all[max_off..max_off + max_len]
                                };
                                if v > cur_max {
                                    max_off = val_off;
                                    max_len = val_len;
                                }
                            }
                        }
                        k += 1;
                        continue;
                    }
                    let p1 = u64::from_be_bytes(v[8..16].try_into().unwrap());
                    let p2 = u64::from_be_bytes(v[16..24].try_into().unwrap());
                    if p0 > shared_p0 {
                        max_p0 = p0;
                        max_p1 = p1;
                        max_p2 = p2;
                        max_off = val_off;
                        max_len = val_len;
                        mode = 1;
                        lo128 = ((min_p0 as u128) << 64) | (min_p1 as u128);
                        hi128 = ((p0 as u128) << 64) | (p1 as u128);
                    } else {
                        min_p0 = p0;
                        min_p1 = p1;
                        min_p2 = p2;
                        min_off = val_off;
                        min_len = val_len;
                        mode = 1;
                        lo128 = ((p0 as u128) << 64) | (p1 as u128);
                        hi128 = ((max_p0 as u128) << 64) | (max_p1 as u128);
                    }
                    k0 = k + 1;
                    break;
                }
                if k == n {
                    k0 = n;
                }
            }
            for k in k0..n {
                let off = offs[k] as usize;
                let val_len = lens[k] as usize;
                let v = &wire_buf[off..off + val_len];
                let entry_pos = base_len + wp;
                let val_off = entry_pos + 4;
                buf_all[entry_pos..entry_pos + 4].copy_from_slice(&(val_len as u32).to_le_bytes());
                if val_len <= 32 && off + 32 <= wire_len {
                    buf_all[val_off..val_off + 32].copy_from_slice(&wire_buf[off..off + 32]);
                } else if val_len <= 64 && off + 64 <= wire_len {
                    buf_all[val_off..val_off + 64].copy_from_slice(&wire_buf[off..off + 64]);
                } else if val_len <= 128 && off + 128 <= wire_len {
                    buf_all[val_off..val_off + 128].copy_from_slice(&wire_buf[off..off + 128]);
                } else {
                    buf_all[val_off..val_off + val_len].copy_from_slice(v);
                }
                wp += 4 + val_len;
                if mode == 2 && val_len >= 8 {
                    let p0 = u64::from_be_bytes(v[..8].try_into().unwrap());
                    if p0 == shared_p0 {
                        let p1 = if val_len >= 16 {
                            u64::from_be_bytes(v[8..16].try_into().unwrap())
                        } else {
                            prefix8_at(v, 8)
                        };
                        if p1 > min_p1 && p1 < max_p1 {
                            // interior — skip loading bytes 16..24 and u128 compare
                        } else {
                            let p2 = if val_len >= 24 {
                                u64::from_be_bytes(v[16..24].try_into().unwrap())
                            } else {
                                prefix8_at(v, 16)
                            };
                            let k128 = ((p1 as u128) << 64) | (p2 as u128);
                            if k128 > lo128 && k128 < hi128 {
                                // interior
                            } else if k128 > hi128 {
                                hi128 = k128;
                                max_p1 = p1;
                                max_p2 = p2;
                                max_off = val_off;
                                max_len = val_len;
                            } else if k128 < lo128 {
                                lo128 = k128;
                                min_p1 = p1;
                                min_p2 = p2;
                                min_off = val_off;
                                min_len = val_len;
                            } else {
                                if k128 == lo128 {
                                    let cur_min = if min_off == 0 {
                                        saved_min
                                    } else {
                                        &buf_all[min_off..min_off + min_len]
                                    };
                                    if v < cur_min {
                                        min_off = val_off;
                                        min_len = val_len;
                                    }
                                }
                                if k128 == hi128 {
                                    let cur_max = if max_off == 0 {
                                        saved_max
                                    } else {
                                        &buf_all[max_off..max_off + max_len]
                                    };
                                    if v > cur_max {
                                        max_off = val_off;
                                        max_len = val_len;
                                    }
                                }
                            }
                        }
                    } else if p0 > shared_p0 {
                        let p1 = prefix8_at(v, 8);
                        max_p0 = p0;
                        max_p1 = p1;
                        max_p2 = prefix8_at(v, 16);
                        max_off = val_off;
                        max_len = val_len;
                        mode = 1;
                        lo128 = ((min_p0 as u128) << 64) | (min_p1 as u128);
                        hi128 = ((p0 as u128) << 64) | (p1 as u128);
                    } else {
                        let p1 = prefix8_at(v, 8);
                        min_p0 = p0;
                        min_p1 = p1;
                        min_p2 = prefix8_at(v, 16);
                        min_off = val_off;
                        min_len = val_len;
                        mode = 1;
                        lo128 = ((p0 as u128) << 64) | (p1 as u128);
                        hi128 = ((max_p0 as u128) << 64) | (max_p1 as u128);
                    }
                } else if mode == 1 {
                    let p0 = if val_len >= 8 {
                        u64::from_be_bytes(v[..8].try_into().unwrap())
                    } else {
                        prefix8(v)
                    };
                    if p0 > min_p0 && p0 < max_p0 {
                        // interior
                    } else {
                        let k128 = Self::p16_at0(v, p0);
                        if k128 > lo128 && k128 < hi128 {
                            // interior
                        } else if k128 > hi128 {
                            hi128 = k128;
                            max_p0 = (k128 >> 64) as u64;
                            max_p1 = k128 as u64;
                            max_p2 = prefix8_at(v, 16);
                            max_off = val_off;
                            max_len = val_len;
                        } else if k128 < lo128 {
                            lo128 = k128;
                            min_p0 = (k128 >> 64) as u64;
                            min_p1 = k128 as u64;
                            min_p2 = prefix8_at(v, 16);
                            min_off = val_off;
                            min_len = val_len;
                        } else {
                            if k128 == lo128 {
                                let cur_min = if min_off == 0 {
                                    saved_min
                                } else {
                                    &buf_all[min_off..min_off + min_len]
                                };
                                if v < cur_min {
                                    min_p2 = prefix8_at(v, 16);
                                    min_off = val_off;
                                    min_len = val_len;
                                }
                            }
                            if k128 == hi128 {
                                let cur_max = if max_off == 0 {
                                    saved_max
                                } else {
                                    &buf_all[max_off..max_off + max_len]
                                };
                                if v > cur_max {
                                    max_p2 = prefix8_at(v, 16);
                                    max_off = val_off;
                                    max_len = val_len;
                                }
                            }
                        }
                    }
                } else {
                    let cur_min = if min_off == 0 {
                        saved_min
                    } else {
                        &buf_all[min_off..min_off + min_len]
                    };
                    if v < cur_min {
                        min_p0 = prefix8(v);
                        min_p1 = prefix8_at(v, 8);
                        min_p2 = prefix8_at(v, 16);
                        min_off = val_off;
                        min_len = val_len;
                    }
                    let cur_max = if max_off == 0 {
                        saved_max
                    } else {
                        &buf_all[max_off..max_off + max_len]
                    };
                    if v > cur_max {
                        max_p0 = prefix8(v);
                        max_p1 = prefix8_at(v, 8);
                        max_p2 = prefix8_at(v, 16);
                        max_off = val_off;
                        max_len = val_len;
                    }
                    if min_len >= 8 && max_len >= 8 && min_p0 == max_p0 {
                        mode = 2;
                        shared_p0 = min_p0;
                        lo128 = ((min_p1 as u128) << 64) | (min_p2 as u128);
                        hi128 = ((max_p1 as u128) << 64) | (max_p2 as u128);
                    } else if min_p0 < max_p0 {
                        mode = 1;
                        lo128 = ((min_p0 as u128) << 64) | (min_p1 as u128);
                        hi128 = ((max_p0 as u128) << 64) | (max_p1 as u128);
                    }
                }
            }
        }
        if self.last_split_off < HEADROOM {
            self.last_split_off = HEADROOM;
        }
        if self.len - self.last_split_off >= (128 << 10) {
            if exact_bytes < (192 << 10) {
                self.page_splits
                    .push((self.len as u32, (prev_count + n) as u32));
                self.last_split_off = self.len;
            } else {
                let mut off_acc = base_len;
                for k in 0..n {
                    off_acc += 4 + lens[k] as usize;
                    if off_acc - self.last_split_off >= (128 << 10) {
                        self.page_splits
                            .push((off_acc as u32, (prev_count + k + 1) as u32));
                        self.last_split_off = off_acc;
                    }
                }
            }
        }
        self.min_p0 = min_p0;
        self.min_p1 = min_p1;
        self.min_p2 = min_p2;
        self.min_off = min_off;
        self.min_len = min_len;
        self.max_p0 = max_p0;
        self.max_p1 = max_p1;
        self.max_p2 = max_p2;
        self.max_off = max_off;
        self.max_len = max_len;
        self.count = prev_count + n;
        exact_bytes
    }

    /// Single-pass fused L1d-hot batch append of `offs.len()` non-NULL PG `json` / `jsonb`
    /// slices (stripping leading `0x01` `jsonb` version byte) directly into `PlainBytes`.
    #[inline]
    pub(crate) fn push_staged_json_slices(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
    ) -> usize {
        let n = offs.len();
        if n == 0 {
            return 0;
        }
        let mut max_bytes = n * Self::PER_VALUE;
        for &l in lens {
            max_bytes += l as usize;
        }
        let base_len = self.len.max(HEADROOM);
        let prev_count = self.count;
        let (mut mode, mut shared_p0, mut lo128, mut hi128) = if prev_count == 0 {
            (0u8, 0u64, 0u128, 0u128)
        } else {
            self.refresh_u128_bounds()
        };
        let mut min_p0 = self.min_p0;
        let mut min_p1 = self.min_p1;
        let mut min_p2 = self.min_p2;
        let mut min_off = self.min_off;
        let mut min_len = self.min_len;
        let mut max_p0 = self.max_p0;
        let mut max_p1 = self.max_p1;
        let mut max_p2 = self.max_p2;
        let mut max_off = self.max_off;
        let mut max_len = self.max_len;
        let mut tie_from = usize::MAX;
        let mut tie_pos = 0usize;
        let wp = {
            let dst = reserve_plain_slice(&mut self.buf, &mut self.len, max_bytes + 64);
            let wire_len = wire_buf.len();
            let mut wp = 0usize;
            for k in 0..n {
                let raw_off = offs[k] as usize;
                let raw_len = lens[k] as usize;
                let (off, val_len) = if raw_len > 0 && wire_buf[raw_off] == 1 {
                    (raw_off + 1, raw_len - 1)
                } else {
                    (raw_off, raw_len)
                };
                let v = &wire_buf[off..off + val_len];
                dst[wp..wp + 4].copy_from_slice(&(val_len as u32).to_le_bytes());
                if val_len <= 32 && off + 32 <= wire_len {
                    dst[wp + 4..wp + 36].copy_from_slice(&wire_buf[off..off + 32]);
                } else if val_len <= 64 && off + 64 <= wire_len {
                    dst[wp + 4..wp + 68].copy_from_slice(&wire_buf[off..off + 64]);
                } else {
                    dst[wp + 4..wp + 4 + val_len].copy_from_slice(v);
                }
                let entry_pos = base_len + wp;
                let val_off = entry_pos + 4;
                wp += 4 + val_len;
                if tie_from == usize::MAX {
                    if prev_count == 0 && k == 0 {
                        let p0 = prefix8(v);
                        let p1 = prefix8_at(v, 8);
                        let p2 = prefix8_at(v, 16);
                        min_p0 = p0;
                        min_p1 = p1;
                        min_p2 = p2;
                        max_p0 = p0;
                        max_p1 = p1;
                        max_p2 = p2;
                        min_off = val_off;
                        min_len = val_len;
                        max_off = val_off;
                        max_len = val_len;
                        if val_len >= 8 {
                            mode = 2;
                            shared_p0 = p0;
                            let k128 = ((p1 as u128) << 64) | (p2 as u128);
                            lo128 = k128;
                            hi128 = k128;
                        } else {
                            mode = 0;
                        }
                    } else if mode == 2 && val_len >= 8 {
                        let p0 = u64::from_be_bytes(v[..8].try_into().unwrap());
                        if p0 == shared_p0 {
                            let p1 = if val_len >= 16 {
                                u64::from_be_bytes(v[8..16].try_into().unwrap())
                            } else {
                                prefix8_at(v, 8)
                            };
                            if p1 > min_p1 && p1 < max_p1 {
                                // interior
                            } else {
                                let p2 = if val_len >= 24 {
                                    u64::from_be_bytes(v[16..24].try_into().unwrap())
                                } else {
                                    prefix8_at(v, 16)
                                };
                                let k128 = ((p1 as u128) << 64) | (p2 as u128);
                                if k128 > lo128 && k128 < hi128 {
                                    // interior
                                } else if k128 > hi128 {
                                    hi128 = k128;
                                    max_p1 = p1;
                                    max_p2 = p2;
                                    max_off = val_off;
                                    max_len = val_len;
                                } else if k128 < lo128 {
                                    lo128 = k128;
                                    min_p1 = p1;
                                    min_p2 = p2;
                                    min_off = val_off;
                                    min_len = val_len;
                                } else {
                                    tie_from = k;
                                    tie_pos = entry_pos;
                                }
                            }
                        } else if p0 > shared_p0 {
                            let p1 = prefix8_at(v, 8);
                            max_p0 = p0;
                            max_p1 = p1;
                            max_p2 = prefix8_at(v, 16);
                            max_off = val_off;
                            max_len = val_len;
                            mode = 1;
                            lo128 = ((min_p0 as u128) << 64) | (min_p1 as u128);
                            hi128 = ((p0 as u128) << 64) | (p1 as u128);
                        } else {
                            let p1 = prefix8_at(v, 8);
                            min_p0 = p0;
                            min_p1 = p1;
                            min_p2 = prefix8_at(v, 16);
                            min_off = val_off;
                            min_len = val_len;
                            mode = 1;
                            lo128 = ((p0 as u128) << 64) | (p1 as u128);
                            hi128 = ((max_p0 as u128) << 64) | (max_p1 as u128);
                        }
                    } else if mode == 1 {
                        let p0 = if val_len >= 8 {
                            u64::from_be_bytes(v[..8].try_into().unwrap())
                        } else {
                            prefix8(v)
                        };
                        if p0 > min_p0 && p0 < max_p0 {
                            // interior
                        } else {
                            let k128 = Self::p16_at0(v, p0);
                            if k128 > lo128 && k128 < hi128 {
                                // interior
                            } else if k128 > hi128 {
                                hi128 = k128;
                                max_p0 = (k128 >> 64) as u64;
                                max_p1 = k128 as u64;
                                max_p2 = prefix8_at(v, 16);
                                max_off = val_off;
                                max_len = val_len;
                            } else if k128 < lo128 {
                                lo128 = k128;
                                min_p0 = (k128 >> 64) as u64;
                                min_p1 = k128 as u64;
                                min_p2 = prefix8_at(v, 16);
                                min_off = val_off;
                                min_len = val_len;
                            } else {
                                tie_from = k;
                                tie_pos = entry_pos;
                            }
                        }
                    } else {
                        tie_from = k;
                        tie_pos = entry_pos;
                    }
                }
            }
            wp
        };
        self.len = base_len + wp;
        if self.last_split_off < HEADROOM {
            self.last_split_off = HEADROOM;
        }
        if self.len - self.last_split_off >= (128 << 10) {
            if wp < (192 << 10) {
                self.page_splits
                    .push((self.len as u32, (prev_count + n) as u32));
                self.last_split_off = self.len;
            } else {
                let mut off_acc = base_len;
                for k in 0..n {
                    let raw_off = offs[k] as usize;
                    let raw_len = lens[k] as usize;
                    let val_len = if raw_len > 0 && wire_buf[raw_off] == 1 {
                        raw_len - 1
                    } else {
                        raw_len
                    };
                    off_acc += 4 + val_len;
                    if off_acc - self.last_split_off >= (128 << 10) {
                        self.page_splits
                            .push((off_acc as u32, (prev_count + k + 1) as u32));
                        self.last_split_off = off_acc;
                    }
                }
            }
        }
        if !(prev_count == 0 && tie_from == 0) {
            self.min_p0 = min_p0;
            self.min_p1 = min_p1;
            self.min_p2 = min_p2;
            self.min_off = min_off;
            self.min_len = min_len;
            self.max_p0 = max_p0;
            self.max_p1 = max_p1;
            self.max_p2 = max_p2;
            self.max_off = max_off;
            self.max_len = max_len;
        }
        if tie_from < n {
            self.count = prev_count + tie_from;
            let mut pos = tie_pos;
            for k in tie_from..n {
                let raw_off = offs[k] as usize;
                let raw_len = lens[k] as usize;
                let (off, val_len) = if raw_len > 0 && wire_buf[raw_off] == 1 {
                    (raw_off + 1, raw_len - 1)
                } else {
                    (raw_off, raw_len)
                };
                let val_off = pos + 4;
                pos += 4 + val_len;
                self.observe_minmax_inline(&wire_buf[off..off + val_len], val_off, val_len);
                self.count += 1;
            }
        }
        self.count = prev_count + n;
        wp
    }

    #[inline]
    pub(crate) fn push_repeat(&mut self, v: &[u8], run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        let one = self.push(v);
        if run > 1 {
            let extra = run - 1;
            let dst = reserve_plain_slice(&mut self.buf, &mut self.len, extra * one);
            let len_le = (v.len() as u32).to_le_bytes();
            let mut wp = 0usize;
            for _ in 0..extra {
                dst[wp..wp + 4].copy_from_slice(&len_le);
                dst[wp + 4..wp + one].copy_from_slice(v);
                wp += one;
            }
            self.count += extra;
            self.maybe_mark_page();
        }
        one * run
    }

    #[inline(never)]
    pub(crate) fn push_tail_runs(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
        runs: &[(u16, u16)],
        strip_jsonb: bool,
    ) -> usize {
        let mut added = 0usize;
        for &(k16, run16) in runs {
            let k = k16 as usize;
            let off = offs[k] as usize;
            let f = &wire_buf[off..off + lens[k] as usize];
            let s = if strip_jsonb && f.first() == Some(&1) {
                &f[1..]
            } else {
                f
            };
            added += self.push_repeat(s, run16 as usize);
        }
        added
    }

    #[inline(never)]
    fn update_minmax_candidate(&mut self, val_off: usize, val_len: usize, p0: u64) {
        let buf = self.buf.as_slice();
        let v = &buf[val_off..val_off + val_len];
        if self.count == 0 {
            let p1 = prefix8_at(v, 8);
            let p2 = prefix8_at(v, 16);
            self.min_p0 = p0;
            self.min_p1 = p1;
            self.min_p2 = p2;
            self.max_p0 = p0;
            self.max_p1 = p1;
            self.max_p2 = p2;
            self.min_off = val_off;
            self.min_len = val_len;
            self.max_off = val_off;
            self.max_len = val_len;
            return;
        }
        let cur_min: &[u8] = if self.min_off == 0 {
            self.saved_min.as_slice()
        } else {
            &buf[self.min_off..self.min_off + self.min_len]
        };
        let cur_max: &[u8] = if self.max_off == 0 {
            self.saved_max.as_slice()
        } else {
            &buf[self.max_off..self.max_off + self.max_len]
        };
        let mut p1_cached: Option<u64> = None;
        let mut p2_cached: Option<u64> = None;

        if p0 <= self.min_p0 {
            let is_lt = if p0 < self.min_p0 {
                true
            } else if val_len >= 8 && self.min_len >= 8 {
                let p1 = prefix8_at(v, 8);
                p1_cached = Some(p1);
                if p1 < self.min_p1 {
                    true
                } else if p1 > self.min_p1 {
                    false
                } else if val_len >= 16 && self.min_len >= 16 {
                    let p2 = prefix8_at(v, 16);
                    p2_cached = Some(p2);
                    if p2 < self.min_p2 {
                        true
                    } else if p2 > self.min_p2 {
                        false
                    } else {
                        &v[16..] < &cur_min[16..]
                    }
                } else {
                    &v[8..] < &cur_min[8..]
                }
            } else {
                v < cur_min
            };
            if is_lt {
                self.min_p0 = p0;
                self.min_p1 = p1_cached.unwrap_or_else(|| prefix8_at(v, 8));
                self.min_p2 = p2_cached.unwrap_or_else(|| prefix8_at(v, 16));
                self.min_off = val_off;
                self.min_len = val_len;
            }
        }

        if p0 >= self.max_p0 {
            let is_gt = if p0 > self.max_p0 {
                true
            } else if val_len >= 8 && self.max_len >= 8 {
                let p1 = p1_cached.unwrap_or_else(|| {
                    let x = prefix8_at(v, 8);
                    p1_cached = Some(x);
                    x
                });
                if p1 > self.max_p1 {
                    true
                } else if p1 < self.max_p1 {
                    false
                } else if val_len >= 16 && self.max_len >= 16 {
                    let p2 = p2_cached.unwrap_or_else(|| {
                        let x = prefix8_at(v, 16);
                        p2_cached = Some(x);
                        x
                    });
                    if p2 > self.max_p2 {
                        true
                    } else if p2 < self.max_p2 {
                        false
                    } else {
                        &v[16..] > &cur_max[16..]
                    }
                } else {
                    &v[8..] > &cur_max[8..]
                }
            } else {
                v > cur_max
            };
            if is_gt {
                self.max_p0 = p0;
                self.max_p1 = p1_cached.unwrap_or_else(|| prefix8_at(v, 8));
                self.max_p2 = p2_cached.unwrap_or_else(|| prefix8_at(v, 16));
                self.max_off = val_off;
                self.max_len = val_len;
            }
        }
    }

    #[inline(always)]
    pub(crate) fn sealed_pages_bytes(&self) -> &[u8] {
        &self.sealed_pages[..self.sealed_pages_len]
    }

    #[inline(always)]
    fn seal_one_page_in_place(
        sealed_pages: &mut Vec<u8>,
        sealed_pages_len: &mut usize,
        sealed_uncomp: &mut i64,
        sealed_comp: &mut i64,
        codec: &mut FastSnappy,
        page_raw: &[u8],
        page_rows: usize,
        hdr: &mut [u8; 32],
    ) {
        let page_uncomp = page_raw.len();
        let pred_hdr_len = encode_data_page_header_v1(page_uncomp, 16_384, page_rows as u32, false, hdr);
        let max_clen = FastSnappy::max_compress_len(page_uncomp);
        let cur_out = *sealed_pages_len;
        let need_len = cur_out + pred_hdr_len.max(32) + max_clen;
        if sealed_pages.len() < need_len {
            let cap = need_len.next_power_of_two().max(256 << 10);
            if sealed_pages.capacity() < cap {
                sealed_pages.reserve(cap - sealed_pages.len());
            }
            sealed_pages.resize(need_len.max(256 << 10), 0);
        }
        let clen = codec.compress_into_slice(
            page_raw,
            &mut sealed_pages[cur_out + pred_hdr_len..cur_out + pred_hdr_len + max_clen],
        );
        let hdr_len = encode_data_page_header_v1(page_uncomp, clen, page_rows as u32, false, hdr);
        if hdr_len != pred_hdr_len {
            sealed_pages.copy_within(
                cur_out + pred_hdr_len..cur_out + pred_hdr_len + clen,
                cur_out + hdr_len,
            );
        }
        sealed_pages[cur_out..cur_out + hdr_len].copy_from_slice(&hdr[..hdr_len]);
        *sealed_pages_len = cur_out + hdr_len + clen;
        *sealed_uncomp += (hdr_len + page_uncomp) as i64;
        *sealed_comp += (hdr_len + clen) as i64;
    }

    /// Compress completed `>= 128 KiB` non-NULL `PLAIN` data pages directly into `self.sealed_pages`
    /// while they are still L1/L2-hot (zero intermediate `comp_buf` copy) and rewind `self.buf` to
    /// `HEADROOM`, returning the exact resident-byte delta (`after - before`, typically strongly negative).
    #[inline(never)]
    pub(crate) fn seal_hot_pages(&mut self, scratch: &mut FastPageScratch) -> Result<isize> {
        if self.len < HEADROOM + (128 << 10) || self.count <= self.sealed_rows {
            return Ok(0);
        }
        let before_res = self.resident_bytes();
        // Preserve current min/max slices outside `self.buf` before rewinding `self.buf`.
        if self.min_off >= HEADROOM {
            self.saved_min.clear();
            self.saved_min
                .extend_from_slice(&self.buf[self.min_off..self.min_off + self.min_len]);
            self.min_off = 0;
        }
        if self.max_off >= HEADROOM {
            self.saved_max.clear();
            self.saved_max
                .extend_from_slice(&self.buf[self.max_off..self.max_off + self.max_len]);
            self.max_off = 0;
        }
        let end = self.len;
        let nrows = self.count;
        let mut cur = HEADROOM;
        let mut prev_rows = self.sealed_rows;
        let mut hdr = [0u8; 32];
        const TAIL_MERGE_BYTES: usize = 32 << 10;
        if end > HEADROOM + (192 << 10) && !self.page_splits.is_empty() {
            for &(off32, rows32) in &self.page_splits {
                let next_off = off32 as usize;
                let cum_rows = rows32 as usize;
                if next_off <= cur || cum_rows <= prev_rows || next_off > end || cum_rows > nrows {
                    continue;
                }
                if end - next_off <= TAIL_MERGE_BYTES {
                    break;
                }
                let page_rows = cum_rows - prev_rows;
                let def_rel = write_all_ones_def_v1(&mut self.buf[cur - 16..cur], page_rows as u32);
                let page_raw = &self.buf[(cur - 16) + def_rel..next_off];
                Self::seal_one_page_in_place(
                    &mut self.sealed_pages,
                    &mut self.sealed_pages_len,
                    &mut self.sealed_uncomp,
                    &mut self.sealed_comp,
                    &mut scratch.codec,
                    page_raw,
                    page_rows,
                    &mut hdr,
                );
                cur = next_off;
                prev_rows = cum_rows;
            }
        }
        if cur < end && prev_rows < nrows {
            let page_rows = nrows - prev_rows;
            let def_rel = write_all_ones_def_v1(&mut self.buf[cur - 16..cur], page_rows as u32);
            let page_raw = &self.buf[(cur - 16) + def_rel..end];
            Self::seal_one_page_in_place(
                &mut self.sealed_pages,
                &mut self.sealed_pages_len,
                &mut self.sealed_uncomp,
                &mut self.sealed_comp,
                &mut scratch.codec,
                page_raw,
                page_rows,
                &mut hdr,
            );
        }
        self.sealed_rows = nrows;
        self.len = HEADROOM;
        self.page_splits.clear();
        self.last_split_off = HEADROOM;
        let after_res = self.resident_bytes();
        Ok(after_res as isize - before_res as isize)
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> usize {
        self.sealed_pages_len + self.len.saturating_sub(HEADROOM)
    }

    pub(crate) fn min_max(&self) -> Option<(&[u8], &[u8])> {
        (self.count > 0).then(|| {
            let mn = if self.min_off == 0 {
                self.saved_min.as_slice()
            } else {
                &self.buf[self.min_off..self.min_off + self.min_len]
            };
            let mx = if self.max_off == 0 {
                self.saved_max.as_slice()
            } else {
                &self.buf[self.max_off..self.max_off + self.max_len]
            };
            (mn, mx)
        })
    }

    pub(crate) fn clear(&mut self) {
        if self.buf.len() >= HEADROOM {
            self.len = HEADROOM;
        } else {
            self.len = 0;
        }
        self.count = 0;
        self.page_splits.clear();
        self.last_split_off = HEADROOM;
        self.sealed_pages_len = 0;
        if self.sealed_pages.len() > (6 << 20) {
            self.sealed_pages.truncate(2 << 20);
            self.sealed_pages.shrink_to(2 << 20);
        }
        self.sealed_rows = 0;
        self.sealed_uncomp = 0;
        self.sealed_comp = 0;
        self.saved_min.clear();
        self.saved_max.clear();
        self.min_off = 0;
        self.min_len = 0;
        self.max_off = 0;
        self.max_len = 0;
    }

    /// Adaptive dictionary check on the first row group: `distinct <= count / 3` for
    /// short strings (avg `<= 16 B`, L1 `Cache16`-eligible) and `distinct <= count / 5`
    /// otherwise.
    pub(crate) fn wants_dict(&self) -> bool {
        let active_len = self.len.min(self.buf.len());
        let data = &self.buf[..active_len];
        if data.len() <= HEADROOM {
            return true;
        }
        let payload_bytes = data.len() - HEADROOM;
        let limit = if payload_bytes <= self.count * 20 {
            self.count / 3
        } else {
            self.count / 5
        };
        let state = FixedState::with_seed(HASH_SEED);
        let mut seen: HashTable<u32> = HashTable::with_capacity(limit.min(1 << 16) + 1);
        let slice_at = |off: u32| -> &[u8] {
            let o = off as usize;
            let len = u32::from_le_bytes([data[o], data[o + 1], data[o + 2], data[o + 3]]) as usize;
            &data[o + 4..o + 4 + len]
        };
        let mut pos = HEADROOM;
        while pos < data.len() {
            let off = pos as u32;
            let len =
                u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
            let val = &data[pos + 4..pos + 4 + len];
            pos += 4 + len;
            let h = hash_bytes(&state, val);
            if seen.find(h, |&o| eq_bytes_fast(slice_at(o), val)).is_none() {
                seen.insert_unique(h, off, |&o| hash_bytes(&state, slice_at(o)));
                if seen.len() > limit {
                    return false;
                }
            }
        }
        true
    }
}

pub(crate) const CACHE16_SLOTS: usize = 4096;
pub(crate) const CACHE16_MAX_DICT: usize = 3072;
pub(crate) const CACHE_LONG_SLOTS: usize = 8192;
pub(crate) const CACHE_LONG_MAX_DICT: usize = 6144;
pub(crate) const PERSIST_MAX_DICT_LEN: usize = 6_144;
pub(crate) const PERSIST_MAX_DICT_BYTES: usize = 768 << 10;

#[derive(Clone, Copy, Default)]
struct Cache16Slot {
    gen: u16,
    len: u8,
    id: u32,
    bits0: u64,
    bits1: u64,
}

#[derive(Clone, Copy, Default)]
struct CacheLongSlot {
    gen: u16,
    len: u16,
    h32: u32,
    id: u32,
    off: u32,
}

/// Inline single-pass `BYTE_ARRAY` dictionary builder:
/// 1) 1-entry MRU (`last_off`, `last_len`, `last_id`) with inline register compare (`eq_bytes_fast`),
/// 2) Lazy 4096-slot O(1)-cleared (`cache_gen: u16`) pin-first-resident caches (`cache16` for
///    `len <= 16` bijective `(len, pack_le16)` keys and `cache_long` for `len > 16` strings
///    with 44-bit hash discrimination + inline `eq_bytes_likely_equal`),
/// 3) Inline hit-probe on `HashTable<(u32, u32, u32, u32)>` (`(id, roff, elen, h32)`) so 7-bit
///    H2 tag collisions never touch `dict_plain`, calling out-of-line `insert_miss_*` ONLY on
///    new dictionary entries, and
/// 4) Dynamic per-row-group `run_only` mode when `avg run >= 4` and `>= 50%` of runs were distinct.
pub(crate) struct ByteDict {
    table: HashTable<(u32, u32, u32, u32)>,
    table16: HashTable<(u64, u64, u32)>,
    pub(crate) dict_plain: Vec<u8>,
    pub(crate) dict_plain_len: usize,
    dict_offs: Vec<u32>,
    dict_offs_len: usize,
    pub(crate) ids: Vec<u32>,
    pub(crate) id_runs: Vec<(u32, u32)>,
    id_runs_len: usize,
    id_count: usize,
    pub(crate) last_id: u32,
    last_off: u32,
    last_len: u32,
    last_bits0: u64,
    last_bits1: u64,
    pub(crate) run_only: bool,
    pub(crate) emit_runs: bool,
    pub(crate) rg_runs: u32,
    cache_gen: u16,
    cache16: Option<Box<[Cache16Slot; CACHE16_SLOTS]>>,
    cache_long: Option<Box<[CacheLongSlot; CACHE_LONG_SLOTS]>>,
    min_p8: u64,
    max_p8: u64,
    min_p128: u128,
    max_p128: u128,
    min_id: u32,
    max_id: u32,
    pub(crate) persist_enabled: bool,
    persisted: bool,
    rg_new_entries: u32,
    rg_min_id: u32,
    rg_max_id: u32,
    rg_minmax_ready: bool,
    ranked_len: usize,
    sorted_ids: Vec<u16>,
    rank_of: Vec<u16>,
    pub(crate) cached_dict_comp: Vec<u8>,
    pub(crate) cached_dict_count: usize,
    pub(crate) cached_dict_hdr_len: usize,
}

impl Default for ByteDict {
    fn default() -> Self {
        Self {
            table: HashTable::new(),
            table16: HashTable::new(),
            dict_plain: Vec::new(),
            dict_plain_len: 0,
            dict_offs: Vec::new(),
            dict_offs_len: 0,
            ids: Vec::new(),
            id_runs: Vec::new(),
            id_runs_len: 0,
            id_count: 0,
            last_id: 0,
            last_off: 0,
            last_len: 0,
            last_bits0: 0,
            last_bits1: 0,
            run_only: false,
            emit_runs: false,
            rg_runs: 0,
            cache_gen: 1,
            cache16: None,
            cache_long: None,
            min_p8: 0,
            max_p8: 0,
            min_p128: 0,
            max_p128: 0,
            min_id: 0,
            max_id: 0,
            persist_enabled: false,
            persisted: false,
            rg_new_entries: 0,
            rg_min_id: 0,
            rg_max_id: 0,
            rg_minmax_ready: false,
            ranked_len: 0,
            sorted_ids: Vec::new(),
            rank_of: Vec::new(),
            cached_dict_comp: Vec::new(),
            cached_dict_count: 0,
            cached_dict_hdr_len: 0,
        }
    }
}

impl ByteDict {
    #[inline]
    pub(crate) fn enable_persist(&mut self) {
        self.persist_enabled = true;
    }

    #[inline]
    pub(crate) fn disable_persist(&mut self) {
        self.persist_enabled = false;
        self.persisted = false;
        self.rg_minmax_ready = false;
        self.ranked_len = 0;
        self.cached_dict_comp.clear();
        self.cached_dict_count = 0;
        self.cached_dict_hdr_len = 0;
    }

    #[inline]
    pub(crate) fn group_dict_len(&self) -> usize {
        if self.persisted {
            self.rg_new_entries as usize
        } else {
            self.dict_offs_len
        }
    }

    /// Compute exact per-row-group `(rg_min_id, rg_max_id)` before `min_max()`.
    pub(crate) fn prepare_rg_minmax(&mut self) {
        let dlen = self.dict_offs_len;
        if dlen == 0 || self.values_len() == 0 {
            self.rg_minmax_ready = false;
            return;
        }
        if !self.persisted {
            self.rg_min_id = self.min_id;
            self.rg_max_id = self.max_id;
            self.rg_minmax_ready = true;
            return;
        }
        if dlen <= u16::MAX as usize {
            if self.ranked_len != dlen {
                self.sorted_ids.clear();
                self.sorted_ids.reserve(dlen.saturating_sub(self.sorted_ids.capacity()));
                for i in 0..dlen {
                    self.sorted_ids.push(i as u16);
                }
                let dp = &self.dict_plain;
                let doffs = &self.dict_offs[..dlen];
                self.sorted_ids.sort_unstable_by(|&a, &b| {
                    let ea = Self::entry(dp, doffs, a as u32);
                    let eb = Self::entry(dp, doffs, b as u32);
                    prefix8(ea).cmp(&prefix8(eb)).then_with(|| ea.cmp(eb))
                });
                self.rank_of.resize(dlen, 0);
                for (rank, &id) in self.sorted_ids.iter().enumerate() {
                    self.rank_of[id as usize] = rank as u16;
                }
                self.ranked_len = dlen;
            }
            let rank_of = &self.rank_of;
            let last_rank = (dlen - 1) as u16;
            let mut min_r = u16::MAX;
            let mut max_r = 0u16;
            if self.id_runs_len > 0 {
                for &(id, _) in &self.id_runs[..self.id_runs_len] {
                    let r = rank_of[id as usize];
                    if r < min_r {
                        min_r = r;
                    }
                    if r > max_r {
                        max_r = r;
                    }
                    if min_r == 0 && max_r == last_rank {
                        break;
                    }
                }
            } else {
                for &id in &self.ids {
                    let r = rank_of[id as usize];
                    if r < min_r {
                        min_r = r;
                    }
                    if r > max_r {
                        max_r = r;
                    }
                    if min_r == 0 && max_r == last_rank {
                        break;
                    }
                }
            }
            self.rg_min_id = self.sorted_ids[min_r as usize] as u32;
            self.rg_max_id = self.sorted_ids[max_r as usize] as u32;
            self.rg_minmax_ready = true;
            return;
        }
        let dp = &self.dict_plain;
        let doffs = &self.dict_offs[..dlen];
        let mut lo_id = if self.id_runs_len > 0 {
            self.id_runs[0].0
        } else {
            self.ids[0]
        };
        let mut hi_id = lo_id;
        let mut lo_v = Self::entry(dp, doffs, lo_id);
        let mut hi_v = lo_v;
        if self.id_runs_len > 0 {
            for &(id, _) in &self.id_runs[1..self.id_runs_len] {
                let v = Self::entry(dp, doffs, id);
                if v < lo_v {
                    lo_v = v;
                    lo_id = id;
                } else if v > hi_v {
                    hi_v = v;
                    hi_id = id;
                }
            }
        } else {
            for &id in &self.ids[1..] {
                let v = Self::entry(dp, doffs, id);
                if v < lo_v {
                    lo_v = v;
                    lo_id = id;
                } else if v > hi_v {
                    hi_v = v;
                    hi_id = id;
                }
            }
        }
        self.rg_min_id = lo_id;
        self.rg_max_id = hi_id;
        self.rg_minmax_ready = true;
    }
    #[inline(always)]
    fn hash_le16(bits0: u64, bits1: u64, len: usize) -> u64 {
        let x = bits0 ^ bits1.rotate_left(29) ^ ((len as u64) << 56) ^ HASH_SEED;
        let y = x.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        y ^ (y >> 32)
    }

    /// Fast O(1) 40-byte head+mid+tail hash for `v.len() > 16` internal dictionary keys.
    /// Exactness is guaranteed because `HashTable::find` always verifies full byte equality.
    #[inline(always)]
    fn hash_long(v: &[u8]) -> u64 {
        let n = v.len();
        debug_assert!(n > 16);
        let a = u64::from_le_bytes(v[0..8].try_into().unwrap());
        let b = u64::from_le_bytes(v[8..16].try_into().unwrap());
        let c = u64::from_le_bytes(v[n - 16..n - 8].try_into().unwrap());
        let d = u64::from_le_bytes(v[n - 8..n].try_into().unwrap());
        let mid = n >> 1;
        let m = u64::from_le_bytes(v[mid - 4..mid + 4].try_into().unwrap());
        let mut h = (n as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ HASH_SEED;
        h = (h ^ a ^ c.rotate_left(23)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h = (h ^ b ^ d.rotate_left(37) ^ m.rotate_left(11)).wrapping_mul(0x94D0_49BB_1331_11EB);
        h ^ (h >> 31)
    }
    #[inline(always)]
    fn entry<'a>(dict_plain: &'a [u8], dict_offs: &[u32], id: u32) -> &'a [u8] {
        let off = dict_offs[id as usize] as usize;
        let len = u32::from_le_bytes([
            dict_plain[off],
            dict_plain[off + 1],
            dict_plain[off + 2],
            dict_plain[off + 3],
        ]) as usize;
        &dict_plain[off + 4..off + 4 + len]
    }

    #[inline(always)]
    fn cache16_slot(bits0: u64, bits1: u64, len: usize) -> usize {
        (((bits0 ^ bits1.rotate_left(29) ^ ((len as u64) << 56))
            .wrapping_mul(0x9E37_79B9_7F4A_7C15))
            >> 52) as usize
    }

    #[cold]
    #[inline(never)]
    fn alloc_cache16() -> Box<[Cache16Slot; CACHE16_SLOTS]> {
        vec![Cache16Slot::default(); CACHE16_SLOTS]
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("cache16")
    }

    #[cold]
    #[inline(never)]
    fn alloc_cache_long() -> Box<[CacheLongSlot; CACHE_LONG_SLOTS]> {
        vec![CacheLongSlot::default(); CACHE_LONG_SLOTS]
            .into_boxed_slice()
            .try_into()
            .ok()
            .expect("cache_long")
    }

    #[inline(always)]
    fn put_cache16(&mut self, bits0: u64, bits1: u64, vlen: usize, id: u32) {
        let dict_len = self.dict_offs_len;
        if dict_len <= CACHE16_MAX_DICT {
            let c16 = self.cache16.get_or_insert_with(Self::alloc_cache16);
            let slot = &mut c16[Self::cache16_slot(bits0, bits1, vlen)];
            if dict_len <= 256 || slot.gen != self.cache_gen {
                *slot = Cache16Slot {
                    gen: self.cache_gen,
                    len: vlen as u8,
                    id,
                    bits0,
                    bits1,
                };
            }
        }
    }

    #[inline(always)]
    fn probe_cache_long(&self, h: u64, v: &[u8]) -> Option<(u32, u32)> {
        let vlen = v.len();
        if vlen <= 65_535 && self.dict_offs_len <= CACHE_LONG_MAX_DICT {
            if let Some(ref cl) = self.cache_long {
                let h32 = (h >> 32) as u32;
                let c0 = cl[(h as usize) & (CACHE_LONG_SLOTS - 1)];
                if c0.gen == self.cache_gen
                    && c0.h32 == h32
                    && c0.len as usize == vlen
                    && eq_bytes_likely_equal(
                        &self.dict_plain[c0.off as usize..c0.off as usize + vlen],
                        v,
                    )
                {
                    return Some((c0.id, c0.off));
                }
                let c1 = cl[((h >> 14) as usize) & (CACHE_LONG_SLOTS - 1)];
                if c1.gen == self.cache_gen
                    && c1.h32 == h32
                    && c1.len as usize == vlen
                    && eq_bytes_likely_equal(
                        &self.dict_plain[c1.off as usize..c1.off as usize + vlen],
                        v,
                    )
                {
                    return Some((c1.id, c1.off));
                }
            }
        }
        None
    }

    #[inline(always)]
    fn put_cache_long(&mut self, h: u64, vlen: usize, id: u32, off: u32) {
        let dict_len = self.dict_offs_len;
        if vlen <= 65_535 && dict_len <= CACHE_LONG_MAX_DICT {
            let cl = self.cache_long.get_or_insert_with(Self::alloc_cache_long);
            let s0 = (h as usize) & (CACHE_LONG_SLOTS - 1);
            let s1 = ((h >> 14) as usize) & (CACHE_LONG_SLOTS - 1);
            let entry = CacheLongSlot {
                gen: self.cache_gen,
                len: vlen as u16,
                h32: (h >> 32) as u32,
                id,
                off,
            };
            if dict_len <= 256 || cl[s0].gen != self.cache_gen {
                cl[s0] = entry;
            } else if cl[s1].gen != self.cache_gen {
                cl[s1] = entry;
            }
        }
    }

    #[inline(always)]
    pub(crate) fn id_runs_slice(&self) -> &[(u32, u32)] {
        &self.id_runs[..self.id_runs_len]
    }

    #[inline(always)]
    fn push_dict_off(&mut self, off: u32) -> u32 {
        let idx = self.dict_offs_len;
        if idx >= self.dict_offs.len() {
            let new_len = (idx + 1).max(self.dict_offs.len().saturating_mul(2).max(64));
            self.dict_offs.resize(new_len, 0);
        }
        self.dict_offs[idx] = off;
        self.dict_offs_len = idx + 1;
        idx as u32
    }

    #[inline(always)]
    fn push_id_run_raw(&mut self, id: u32, run: u32) {
        let idx = self.id_runs_len;
        if idx >= self.id_runs.len() {
            let new_len = (idx + 1).max(self.id_runs.len().saturating_mul(2).max(64));
            self.id_runs.resize(new_len, (0, 0));
        }
        self.id_runs[idx] = (id, run);
        self.id_runs_len = idx + 1;
    }

    #[inline(always)]
    pub(crate) fn values_len(&self) -> usize {
        if self.id_runs_len > 0 {
            self.id_count
        } else {
            self.ids.len()
        }
    }

    #[inline(always)]
    pub(crate) fn dict_ids(&self) -> DictIds<'_> {
        if self.id_runs_len > 0 {
            DictIds::Runs {
                runs: &self.id_runs[..self.id_runs_len],
                len: self.id_count,
            }
        } else {
            DictIds::Slice(&self.ids)
        }
    }

    #[inline(always)]
    pub(crate) fn reserve_ids(&mut self, n: usize) {
        if ((self.emit_runs || self.run_only) && self.ids.is_empty()) || self.id_runs_len > 0 {
            let need = self.id_runs_len + (n >> 3).max(1);
            if self.id_runs.capacity() < need {
                self.id_runs.reserve(need - self.id_runs.len());
            }
        } else {
            self.ids.reserve(n + 16);
        }
    }

    #[inline(always)]
    pub(crate) fn reserve_run_only(&mut self, runs: usize, est_bytes: usize) {
        if self.run_only {
            let need_o = self.dict_offs_len + runs;
            if self.dict_offs.capacity() < need_o {
                self.dict_offs.reserve(need_o - self.dict_offs.len());
            }
            let need_p = self.dict_plain_len + est_bytes;
            if self.dict_plain.capacity() < need_p {
                self.dict_plain.reserve(need_p - self.dict_plain.len());
            }
        }
    }

    #[inline(always)]
    fn append_id_run(&mut self, id: u32, run: usize) -> usize {
        if ((self.emit_runs || self.run_only) && self.ids.is_empty()) || self.id_runs_len > 0 {
            self.id_count += run;
            if self.id_runs_len > 0 && self.id_runs[self.id_runs_len - 1].0 == id {
                self.id_runs[self.id_runs_len - 1].1 += run as u32;
                return 0;
            }
            self.push_id_run_raw(id, run as u32);
            8
        } else {
            if run == 1 {
                self.ids.push(id);
            } else if run <= 16 {
                let len = self.ids.len();
                self.ids.extend_from_slice(&[id; 16]);
                self.ids.truncate(len + run);
            } else {
                self.ids.resize(self.ids.len() + run, id);
            }
            4 * run
        }
    }

    #[inline(always)]
    pub(crate) fn append_last_id_run(&mut self, run: usize) -> usize {
        self.append_id_run(self.last_id, run)
    }

    #[inline(always)]
    fn prefix16_at8(v: &[u8]) -> u128 {
        if v.len() >= 24 {
            u128::from_be_bytes(v[8..24].try_into().unwrap())
        } else {
            ((prefix8_at(v, 8) as u128) << 64) | (prefix8_at(v, 16) as u128)
        }
    }

    #[inline(always)]
    fn observe_dict_minmax(&mut self, v: &[u8], id: u32) {
        let p8 = prefix8(v);
        if id == 0 {
            let p128 = Self::prefix16_at8(v);
            self.min_p8 = p8;
            self.max_p8 = p8;
            self.min_p128 = p128;
            self.max_p128 = p128;
            self.min_id = 0;
            self.max_id = 0;
        } else {
            if p8 > self.min_p8 && p8 < self.max_p8 {
                return;
            }
            if self.min_p8 == self.max_p8 && p8 == self.min_p8 {
                let p128 = Self::prefix16_at8(v);
                if p128 > self.min_p128 && p128 < self.max_p128 {
                    return;
                }
                if p128 < self.min_p128
                    || (p128 == self.min_p128
                        && v < Self::entry(&self.dict_plain, &self.dict_offs, self.min_id))
                {
                    self.min_p128 = p128;
                    self.min_id = id;
                } else if p128 > self.max_p128
                    || (p128 == self.max_p128
                        && v > Self::entry(&self.dict_plain, &self.dict_offs, self.max_id))
                {
                    self.max_p128 = p128;
                    self.max_id = id;
                }
                return;
            }
            let mut p128_opt: Option<u128> = None;
            if p8 <= self.min_p8 {
                let is_lt = if p8 < self.min_p8 {
                    true
                } else {
                    let p128 = Self::prefix16_at8(v);
                    p128_opt = Some(p128);
                    p128 < self.min_p128
                        || (p128 == self.min_p128
                            && v < Self::entry(&self.dict_plain, &self.dict_offs, self.min_id))
                };
                if is_lt {
                    self.min_p8 = p8;
                    self.min_p128 = p128_opt.unwrap_or_else(|| Self::prefix16_at8(v));
                    self.min_id = id;
                }
            }
            if p8 >= self.max_p8 {
                let is_gt = if p8 > self.max_p8 {
                    true
                } else {
                    let p128 = p128_opt.unwrap_or_else(|| {
                        let x = Self::prefix16_at8(v);
                        p128_opt = Some(x);
                        x
                    });
                    p128 > self.max_p128
                        || (p128 == self.max_p128
                            && v > Self::entry(&self.dict_plain, &self.dict_offs, self.max_id))
                };
                if is_gt {
                    self.max_p8 = p8;
                    self.max_p128 = p128_opt.unwrap_or_else(|| Self::prefix16_at8(v));
                    self.max_id = id;
                }
            }
        }
    }

    #[inline(always)]
    pub(crate) fn dict_plain_bytes(&self) -> &[u8] {
        &self.dict_plain[..self.dict_plain_len]
    }

    #[inline(always)]
    fn append_dict_plain(&mut self, vlen32: u32, v: &[u8]) -> u32 {
        let off = self.dict_plain_len;
        let end = off + 4 + v.len();
        if end > self.dict_plain.len() {
            if self.dict_plain.capacity() < end {
                self.dict_plain.reserve(end - self.dict_plain.len());
            }
            self.dict_plain.resize(end, 0);
        }
        self.dict_plain[off..off + 4].copy_from_slice(&vlen32.to_le_bytes());
        self.dict_plain[off + 4..end].copy_from_slice(v);
        self.dict_plain_len = end;
        off as u32
    }

    #[inline(always)]
    fn append_run_only_entry(&mut self, v: &[u8], run: usize) -> usize {
        let off = self.append_dict_plain(v.len() as u32, v);
        let id = self.push_dict_off(off);
        self.rg_new_entries = self.rg_new_entries.saturating_add(1);
        self.observe_dict_minmax(v, id);
        self.last_id = id;
        self.last_off = off + 4;
        self.last_len = v.len() as u32;
        if v.len() <= 16 {
            let (b0, b1) = pack_le16(v);
            self.last_bits0 = b0;
            self.last_bits1 = b1;
        }
        let id_bytes = self.append_id_run(id, run);
        (8 + v.len()) + id_bytes
    }

    #[cold]
    #[inline(never)]
    fn backfill_table_from_run_only(&mut self) {
        let dp = &self.dict_plain;
        let doffs = &self.dict_offs[..self.dict_offs_len];
        for idx in 0..doffs.len() {
            let id = idx as u32;
            let s = Self::entry(dp, doffs, id);
            let slen = s.len();
            let slen32 = slen as u32;
            if slen <= 16 {
                let (b0, b1) = pack_le16(s);
                let h = Self::hash_le16(b0, b1, slen);
                let tag = (slen32 << 24) | id;
                let entry = self.table16.entry(
                    h,
                    |&(eb0, eb1, etag)| eb0 == b0 && eb1 == b1 && (etag >> 24) == slen32,
                    |&(eb0, eb1, etag)| Self::hash_le16(eb0, eb1, (etag >> 24) as usize),
                );
                if let Entry::Vacant(vac) = entry {
                    vac.insert((b0, b1, tag));
                }
            } else {
                let eoff = doffs[idx] + 4;
                let h = Self::hash_long(s);
                let h32 = (h >> 32) as u32;
                let entry = self.table.entry(
                    h,
                    |&(_, roff, elen, eh32)| {
                        eh32 == h32
                            && elen == slen32
                            && eq_bytes_likely_equal(&dp[roff as usize..roff as usize + slen], s)
                    },
                    |&(_, roff, elen, _)| {
                        Self::hash_long(&dp[roff as usize..roff as usize + elen as usize])
                    },
                );
                if let Entry::Vacant(vac) = entry {
                    vac.insert((id, eoff, slen32, h32));
                }
            }
        }
        self.run_only = false;
    }

    #[inline]
    pub(crate) fn push(&mut self, v: &[u8]) -> usize {
        self.push_repeat(v, 1)
    }

    #[inline(always)]
    pub(crate) fn push_repeat(&mut self, v: &[u8], run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        let vlen = v.len();
        if vlen <= 16 {
            let (bits0, bits1) = pack_le16(v);
            if self.dict_offs_len > 0
                && self.last_len as usize == vlen
                && self.last_bits0 == bits0
                && self.last_bits1 == bits1
            {
                return self.append_id_run(self.last_id, run);
            }
            self.rg_runs = self.rg_runs.saturating_add(1);
            if self.run_only && self.dict_offs_len < 32_768 {
                return self.append_run_only_entry(v, run);
            }
            if self.dict_offs_len <= CACHE16_MAX_DICT {
                if let Some(ref c16) = self.cache16 {
                    let slot = Self::cache16_slot(bits0, bits1, vlen);
                    let c = c16[slot];
                    if c.gen == self.cache_gen
                        && c.len as usize == vlen
                        && c.bits0 == bits0
                        && c.bits1 == bits1
                    {
                        let id = c.id;
                        self.last_id = id;
                        self.last_len = vlen as u32;
                        self.last_bits0 = bits0;
                        self.last_bits1 = bits1;
                        return self.append_id_run(id, run);
                    }
                }
            }
            let h = Self::hash_le16(bits0, bits1, vlen);
            if !self.table16.is_empty() {
                let vlen32 = vlen as u32;
                if let Some(&(_, _, tag)) = self.table16.find(h, |&(b0, b1, etag)| {
                    b0 == bits0 && b1 == bits1 && (etag >> 24) == vlen32
                }) {
                    let id = tag & 0x00FF_FFFF;
                    self.last_id = id;
                    self.last_len = vlen32;
                    self.last_bits0 = bits0;
                    self.last_bits1 = bits1;
                    self.put_cache16(bits0, bits1, vlen, id);
                    return self.append_id_run(id, run);
                }
            }
            return self.insert_miss_le16(v, bits0, bits1, h, run);
        }
        if self.dict_offs_len > 0 && self.last_len as usize == vlen {
            let lo = self.last_off as usize;
            if eq_bytes_fast(&self.dict_plain[lo..lo + vlen], v) {
                return self.append_id_run(self.last_id, run);
            }
        }
        self.rg_runs = self.rg_runs.saturating_add(1);
        if self.run_only && self.dict_offs_len < 32_768 {
            return self.append_run_only_entry(v, run);
        }
        let h = Self::hash_long(v);
        if let Some((id, eoff)) = self.probe_cache_long(h, v) {
            self.last_id = id;
            self.last_off = eoff;
            self.last_len = vlen as u32;
            return self.append_id_run(id, run);
        }
        if !self.table.is_empty() {
            let vlen32 = vlen as u32;
            let h32 = (h >> 32) as u32;
            let dp = &self.dict_plain;
            if let Some(&(id, eoff, _, _)) = self.table.find(h, |&(_, roff, elen, eh32)| {
                eh32 == h32
                    && elen == vlen32
                    && eq_bytes_likely_equal(&dp[roff as usize..roff as usize + vlen], v)
            }) {
                self.last_id = id;
                self.last_off = eoff;
                self.last_len = vlen32;
                self.put_cache_long(h, vlen, id, eoff);
                return self.append_id_run(id, run);
            }
        }
        self.insert_miss_hashed(v, h, run)
    }

    #[inline(never)]
    fn push_staged_slices_unclustered(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
    ) -> (usize, usize) {
        let n = offs.len();
        self.ids.reserve(n + 16);
        let mut group_add = 0usize;
        let mut wire_add = n * PlainBytes::PER_VALUE;
        let skip_last_long = self.rg_runs > 64
            && (self.rg_runs as usize).saturating_mul(8) >= self.ids.len().saturating_mul(7);
        let mut start_k = 0usize;
        if self.table16.is_empty() && n > 0 && lens[0] > 16 {
            while start_k < n {
                let vlen = lens[start_k] as usize;
                if vlen <= 16 {
                    break;
                }
                let off = offs[start_k] as usize;
                wire_add += vlen;
                let v = &wire_buf[off..off + vlen];
                if !skip_last_long && self.dict_offs_len > 0 && self.last_len as usize == vlen {
                    let lo = self.last_off as usize;
                    if eq_bytes_fast(&self.dict_plain[lo..lo + vlen], v) {
                        self.ids.push(self.last_id);
                        group_add += 4;
                        start_k += 1;
                        continue;
                    }
                }
                self.rg_runs = self.rg_runs.saturating_add(1);
                let h = Self::hash_long(v);
                if let Some((id, eoff)) = self.probe_cache_long(h, v) {
                    self.last_id = id;
                    self.last_off = eoff;
                    self.last_len = vlen as u32;
                    self.ids.push(id);
                    group_add += 4;
                    start_k += 1;
                    continue;
                }
                if !self.table.is_empty() {
                    let vlen32 = vlen as u32;
                    let h32 = (h >> 32) as u32;
                    let dp = &self.dict_plain;
                    if let Some(&(id, eoff, _, _)) = self.table.find(h, |&(_, roff, elen, eh32)| {
                        eh32 == h32
                            && elen == vlen32
                            && eq_bytes_likely_equal(&dp[roff as usize..roff as usize + vlen], v)
                    }) {
                        self.last_id = id;
                        self.last_off = eoff;
                        self.last_len = vlen32;
                        self.put_cache_long(h, vlen, id, eoff);
                        self.ids.push(id);
                        group_add += 4;
                        start_k += 1;
                        continue;
                    }
                }
                group_add += self.insert_miss_hashed(v, h, 1);
                start_k += 1;
            }
            if start_k == n {
                return (group_add, wire_add);
            }
        }
        for k in start_k..n {
            let off = offs[k] as usize;
            let vlen = lens[k] as usize;
            wire_add += vlen;
            let v = &wire_buf[off..off + vlen];
            if vlen <= 16 {
                let (bits0, bits1) = pack_le16(v);
                if self.dict_offs_len > 0
                    && self.last_len as usize == vlen
                    && self.last_bits0 == bits0
                    && self.last_bits1 == bits1
                {
                    self.ids.push(self.last_id);
                    group_add += 4;
                    continue;
                }
                self.rg_runs = self.rg_runs.saturating_add(1);
                let small_dict = self.dict_offs_len <= CACHE16_MAX_DICT;
                if small_dict {
                    if let Some(ref c16) = self.cache16 {
                        let slot = Self::cache16_slot(bits0, bits1, vlen);
                        let c = c16[slot];
                        if c.gen == self.cache_gen
                            && c.len as usize == vlen
                            && c.bits0 == bits0
                            && c.bits1 == bits1
                        {
                            let id = c.id;
                            self.last_id = id;
                            self.last_len = vlen as u32;
                            self.last_bits0 = bits0;
                            self.last_bits1 = bits1;
                            self.ids.push(id);
                            group_add += 4;
                            continue;
                        }
                    }
                }
                let h = Self::hash_le16(bits0, bits1, vlen);
                if !self.table16.is_empty() {
                    let vlen32 = vlen as u32;
                    if let Some(&(_, _, tag)) = self.table16.find(h, |&(b0, b1, etag)| {
                        b0 == bits0 && b1 == bits1 && (etag >> 24) == vlen32
                    }) {
                        let id = tag & 0x00FF_FFFF;
                        self.last_id = id;
                        self.last_len = vlen32;
                        self.last_bits0 = bits0;
                        self.last_bits1 = bits1;
                        if small_dict {
                            self.put_cache16(bits0, bits1, vlen, id);
                        }
                        self.ids.push(id);
                        group_add += 4;
                        continue;
                    }
                }
                group_add += self.insert_miss_le16(v, bits0, bits1, h, 1);
                continue;
            }
            if !skip_last_long && self.dict_offs_len > 0 && self.last_len as usize == vlen {
                let lo = self.last_off as usize;
                if eq_bytes_fast(&self.dict_plain[lo..lo + vlen], v) {
                    self.ids.push(self.last_id);
                    group_add += 4;
                    continue;
                }
            }
            self.rg_runs = self.rg_runs.saturating_add(1);
            let h = Self::hash_long(v);
            if let Some((id, eoff)) = self.probe_cache_long(h, v) {
                self.last_id = id;
                self.last_off = eoff;
                self.last_len = vlen as u32;
                self.ids.push(id);
                group_add += 4;
                continue;
            }
            if !self.table.is_empty() {
                let vlen32 = vlen as u32;
                let h32 = (h >> 32) as u32;
                let dp = &self.dict_plain;
                if let Some(&(id, eoff, _, _)) = self.table.find(h, |&(_, roff, elen, eh32)| {
                    eh32 == h32
                        && elen == vlen32
                        && eq_bytes_likely_equal(&dp[roff as usize..roff as usize + vlen], v)
                }) {
                    self.last_id = id;
                    self.last_off = eoff;
                    self.last_len = vlen32;
                    self.put_cache_long(h, vlen, id, eoff);
                    self.ids.push(id);
                    group_add += 4;
                    continue;
                }
            }
            group_add += self.insert_miss_hashed(v, h, 1);
        }
        (group_add, wire_add)
    }

    #[inline(never)]
    fn push_staged_json_slices_unclustered(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
    ) -> (usize, usize) {
        let n = offs.len();
        self.ids.reserve(n + 16);
        let mut group_add = 0usize;
        let mut wire_add = n * PlainBytes::PER_VALUE;
        let skip_last_long = self.rg_runs > 64
            && (self.rg_runs as usize).saturating_mul(8) >= self.ids.len().saturating_mul(7);
        for k in 0..n {
            let off = offs[k] as usize;
            let raw = &wire_buf[off..off + lens[k] as usize];
            let v = if raw.first() == Some(&1) { &raw[1..] } else { raw };
            let vlen = v.len();
            wire_add += vlen;
            if vlen <= 16 {
                let (bits0, bits1) = pack_le16(v);
                if self.dict_offs_len > 0
                    && self.last_len as usize == vlen
                    && self.last_bits0 == bits0
                    && self.last_bits1 == bits1
                {
                    self.ids.push(self.last_id);
                    group_add += 4;
                    continue;
                }
                self.rg_runs = self.rg_runs.saturating_add(1);
                let small_dict = self.dict_offs_len <= CACHE16_MAX_DICT;
                if small_dict {
                    if let Some(ref c16) = self.cache16 {
                        let slot = Self::cache16_slot(bits0, bits1, vlen);
                        let c = c16[slot];
                        if c.gen == self.cache_gen
                            && c.len as usize == vlen
                            && c.bits0 == bits0
                            && c.bits1 == bits1
                        {
                            let id = c.id;
                            self.last_id = id;
                            self.last_len = vlen as u32;
                            self.last_bits0 = bits0;
                            self.last_bits1 = bits1;
                            self.ids.push(id);
                            group_add += 4;
                            continue;
                        }
                    }
                }
                let h = Self::hash_le16(bits0, bits1, vlen);
                if !self.table16.is_empty() {
                    let vlen32 = vlen as u32;
                    if let Some(&(_, _, tag)) = self.table16.find(h, |&(b0, b1, etag)| {
                        b0 == bits0 && b1 == bits1 && (etag >> 24) == vlen32
                    }) {
                        let id = tag & 0x00FF_FFFF;
                        self.last_id = id;
                        self.last_len = vlen32;
                        self.last_bits0 = bits0;
                        self.last_bits1 = bits1;
                        if small_dict {
                            self.put_cache16(bits0, bits1, vlen, id);
                        }
                        self.ids.push(id);
                        group_add += 4;
                        continue;
                    }
                }
                group_add += self.insert_miss_le16(v, bits0, bits1, h, 1);
                continue;
            }
            if !skip_last_long && self.dict_offs_len > 0 && self.last_len as usize == vlen {
                let lo = self.last_off as usize;
                if eq_bytes_fast(&self.dict_plain[lo..lo + vlen], v) {
                    self.ids.push(self.last_id);
                    group_add += 4;
                    continue;
                }
            }
            self.rg_runs = self.rg_runs.saturating_add(1);
            let h = Self::hash_long(v);
            if let Some((id, eoff)) = self.probe_cache_long(h, v) {
                self.last_id = id;
                self.last_off = eoff;
                self.last_len = vlen as u32;
                self.ids.push(id);
                group_add += 4;
                continue;
            }
            if !self.table.is_empty() {
                let vlen32 = vlen as u32;
                let h32 = (h >> 32) as u32;
                let dp = &self.dict_plain;
                if let Some(&(id, eoff, _, _)) = self.table.find(h, |&(_, roff, elen, eh32)| {
                    eh32 == h32
                        && elen == vlen32
                        && eq_bytes_likely_equal(&dp[roff as usize..roff as usize + vlen], v)
                }) {
                    self.last_id = id;
                    self.last_off = eoff;
                    self.last_len = vlen32;
                    self.put_cache_long(h, vlen, id, eoff);
                    self.ids.push(id);
                    group_add += 4;
                    continue;
                }
            }
            group_add += self.insert_miss_hashed(v, h, 1);
        }
        (group_add, wire_add)
    }

    #[inline(never)]
    pub(crate) fn push_staged_slices(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
    ) -> (usize, usize) {
        let n = offs.len();
        if n == 0 {
            return (0, 0);
        }
        if !self.emit_runs && !self.run_only && self.id_runs_len == 0 {
            return self.push_staged_slices_unclustered(wire_buf, offs, lens);
        }
        self.reserve_ids(n);
        let mut group_add = 0usize;
        let mut wire_add = 0usize;
        let mut k = 0usize;
        while k < n {
            let off = offs[k] as usize;
            let len = lens[k] as usize;
            let raw = &wire_buf[off..off + len];
            let mut run = 1usize;
            while k + run < n
                && lens[k + run] as usize == len
                && (len == 0 || wire_buf[offs[k + run] as usize] == raw[0])
                && eq_bytes_fast(
                    &wire_buf[offs[k + run] as usize..offs[k + run] as usize + len],
                    raw,
                )
            {
                run += 1;
            }
            group_add += self.push_repeat(raw, run);
            wire_add += (len + PlainBytes::PER_VALUE) * run;
            k += run;
        }
        (group_add, wire_add)
    }

    #[inline(never)]
    pub(crate) fn push_staged_json_slices(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
    ) -> (usize, usize) {
        let n = offs.len();
        if n == 0 {
            return (0, 0);
        }
        if !self.emit_runs && !self.run_only && self.id_runs_len == 0 {
            return self.push_staged_json_slices_unclustered(wire_buf, offs, lens);
        }
        self.reserve_ids(n);
        let mut group_add = 0usize;
        let mut wire_add = 0usize;
        let mut k = 0usize;
        while k < n {
            let off = offs[k] as usize;
            let len = lens[k] as usize;
            let raw = &wire_buf[off..off + len];
            let mut run = 1usize;
            while k + run < n
                && lens[k + run] as usize == len
                && (len == 0 || wire_buf[offs[k + run] as usize] == raw[0])
                && eq_bytes_fast(
                    &wire_buf[offs[k + run] as usize..offs[k + run] as usize + len],
                    raw,
                )
            {
                run += 1;
            }
            let s = if raw.first() == Some(&1) { &raw[1..] } else { raw };
            group_add += self.push_repeat(s, run);
            wire_add += (s.len() + PlainBytes::PER_VALUE) * run;
            k += run;
        }
        (group_add, wire_add)
    }

    #[inline(never)]
    pub(crate) fn push_tail_runs(
        &mut self,
        wire_buf: &[u8],
        offs: &[u32],
        lens: &[u32],
        runs: &[(u16, u16)],
        strip_jsonb: bool,
        total_rows: usize,
    ) -> (usize, usize) {
        if self.run_only && self.ids.is_empty() && self.dict_offs_len + runs.len() < 32_768 {
            let mut est_plain = 0usize;
            for &(k16, _) in runs {
                est_plain += 4 + lens[k16 as usize] as usize;
            }
            let old_dp_len = self.dict_plain_len;
            let need_dp = old_dp_len + est_plain;
            if self.dict_plain.len() < need_dp {
                if self.dict_plain.capacity() < need_dp {
                    self.dict_plain.reserve(need_dp - self.dict_plain.len());
                }
                self.dict_plain.resize(need_dp, 0);
            }
            let old_doffs = self.dict_offs_len;
            let need_doffs = old_doffs + runs.len();
            if self.dict_offs.len() < need_doffs {
                self.dict_offs.resize(need_doffs, 0);
            }
            let old_ir = self.id_runs_len;
            let need_ir = old_ir + runs.len();
            if self.id_runs.len() < need_ir {
                self.id_runs.resize(need_ir, (0, 0));
            }

            let mut dp_pos = old_dp_len;
            let mut doff_w = old_doffs;
            let mut ir_w = old_ir;
            let mut next_id = old_doffs as u32;
            let mut last_id = self.last_id;
            let mut last_off = self.last_off as usize;
            let mut last_len = self.last_len as usize;
            let mut has_entries = next_id > 0;
            let mut rg_runs = self.rg_runs;
            let mut min_p8 = self.min_p8;
            let mut max_p8 = self.max_p8;
            let mut min_p128 = self.min_p128;
            let mut max_p128 = self.max_p128;
            let mut min_id = self.min_id;
            let mut max_id = self.max_id;
            let mut id_count_add = 0usize;
            let mut group_add = 0usize;
            let mut wire_add = 0usize;
            {
                let dp = &mut self.dict_plain[..need_dp];
                let doffs = &mut self.dict_offs[..old_doffs + runs.len()];
                let irs = &mut self.id_runs[..old_ir + runs.len()];
                for &(k16, run16) in runs {
                    let run = run16 as usize;
                    if run == 0 {
                        continue;
                    }
                    let k = k16 as usize;
                    let raw_off = offs[k] as usize;
                    let raw_len = lens[k] as usize;
                    let (soff, slen) = if strip_jsonb && raw_len > 0 && wire_buf[raw_off] == 1 {
                        (raw_off + 1, raw_len - 1)
                    } else {
                        (raw_off, raw_len)
                    };
                    let s = &wire_buf[soff..soff + slen];
                    wire_add += (slen + PlainBytes::PER_VALUE) * run;
                    id_count_add += run;
                    if has_entries
                        && last_len == slen
                        && (slen == 0
                            || (dp[last_off + slen - 1] == s[slen - 1]
                                && dp[last_off + (slen >> 1)] == s[slen >> 1]
                                && eq_bytes_fast(&dp[last_off..last_off + slen], s)))
                    {
                        if ir_w > 0 && irs[ir_w - 1].0 == last_id {
                            irs[ir_w - 1].1 += run as u32;
                        } else {
                            irs[ir_w] = (last_id, run as u32);
                            ir_w += 1;
                            group_add += 8;
                        }
                        continue;
                    }
                    rg_runs = rg_runs.saturating_add(1);
                    let id = next_id;
                    next_id += 1;
                    let doff = dp_pos;
                    doffs[doff_w] = doff as u32;
                    doff_w += 1;
                    dp[dp_pos..dp_pos + 4].copy_from_slice(&(slen as u32).to_le_bytes());
                    let val_pos = dp_pos + 4;
                    dp[val_pos..val_pos + slen].copy_from_slice(s);
                    dp_pos = val_pos + slen;
                    let p8 = prefix8(s);
                    if id == 0 {
                        let p128 = Self::prefix16_at8(s);
                        min_p8 = p8;
                        max_p8 = p8;
                        min_p128 = p128;
                        max_p128 = p128;
                        min_id = 0;
                        max_id = 0;
                    } else if p8 > min_p8 && p8 < max_p8 {
                        // interior
                    } else if min_p8 == max_p8 && p8 == min_p8 {
                        let p128 = Self::prefix16_at8(s);
                        if p128 > min_p128 && p128 < max_p128 {
                            // interior
                        } else if p128 < min_p128
                            || (p128 == min_p128 && s < Self::entry(dp, doffs, min_id))
                        {
                            min_p128 = p128;
                            min_id = id;
                        } else if p128 > max_p128
                            || (p128 == max_p128 && s > Self::entry(dp, doffs, max_id))
                        {
                            max_p128 = p128;
                            max_id = id;
                        }
                    } else {
                        let mut p128_opt: Option<u128> = None;
                        if p8 <= min_p8 {
                            let is_lt = if p8 < min_p8 {
                                true
                            } else {
                                let p128 = Self::prefix16_at8(s);
                                p128_opt = Some(p128);
                                p128 < min_p128
                                    || (p128 == min_p128 && s < Self::entry(dp, doffs, min_id))
                            };
                            if is_lt {
                                min_p8 = p8;
                                min_p128 = p128_opt.unwrap_or_else(|| Self::prefix16_at8(s));
                                min_id = id;
                            }
                        }
                        if p8 >= max_p8 {
                            let is_gt = if p8 > max_p8 {
                                true
                            } else {
                                let p128 = p128_opt.unwrap_or_else(|| {
                                    let x = Self::prefix16_at8(s);
                                    p128_opt = Some(x);
                                    x
                                });
                                p128 > max_p128
                                    || (p128 == max_p128 && s > Self::entry(dp, doffs, max_id))
                            };
                            if is_gt {
                                max_p8 = p8;
                                max_p128 = p128_opt.unwrap_or_else(|| Self::prefix16_at8(s));
                                max_id = id;
                            }
                        }
                    }
                    irs[ir_w] = (id, run as u32);
                    ir_w += 1;
                    last_id = id;
                    last_off = val_pos;
                    last_len = slen;
                    has_entries = true;
                    group_add += 16 + slen;
                }
            }
            self.dict_plain_len = dp_pos;
            self.dict_offs_len = doff_w;
            self.rg_new_entries = self
                .rg_new_entries
                .saturating_add((doff_w - old_doffs) as u32);
            self.id_runs_len = ir_w;
            self.id_count += id_count_add;
            self.last_id = last_id;
            self.last_off = last_off as u32;
            self.last_len = last_len as u32;
            if has_entries && last_len <= 16 {
                let (b0, b1) = pack_le16(&self.dict_plain[last_off..last_off + last_len]);
                self.last_bits0 = b0;
                self.last_bits1 = b1;
            }
            self.rg_runs = rg_runs;
            self.min_p8 = min_p8;
            self.max_p8 = max_p8;
            self.min_p128 = min_p128;
            self.max_p128 = max_p128;
            self.min_id = min_id;
            self.max_id = max_id;
            return (group_add, wire_add);
        }
        self.reserve_ids(total_rows);
        self.reserve_run_only(runs.len(), runs.len() * 64);
        let mut group_add = 0usize;
        let mut wire_add = 0usize;
        for &(k16, run16) in runs {
            let k = k16 as usize;
            let run = run16 as usize;
            let off = offs[k] as usize;
            let f = &wire_buf[off..off + lens[k] as usize];
            let s = if strip_jsonb && f.first() == Some(&1) {
                &f[1..]
            } else {
                f
            };
            group_add += self.push_repeat(s, run);
            wire_add += (s.len() + PlainBytes::PER_VALUE) * run;
        }
        (group_add, wire_add)
    }

    #[cold]
    #[inline(never)]
    fn insert_miss_le16(&mut self, v: &[u8], bits0: u64, bits1: u64, h: u64, run: usize) -> usize {
        let vlen = v.len();
        let vlen32 = vlen as u32;
        if self.run_only {
            self.backfill_table_from_run_only();
            if let Some(&(_, _, tag)) = self.table16.find(h, |&(b0, b1, etag)| {
                b0 == bits0 && b1 == bits1 && (etag >> 24) == vlen32
            }) {
                let id = tag & 0x00FF_FFFF;
                self.last_id = id;
                self.last_len = vlen32;
                self.last_bits0 = bits0;
                self.last_bits1 = bits1;
                self.put_cache16(bits0, bits1, vlen, id);
                return self.append_id_run(id, run);
            }
        }
        if self.table16.capacity() == 0 {
            self.table16.reserve(8192, |_| 0);
        }
        let id = self.dict_offs_len as u32;
        debug_assert!(id < (1 << 24));
        let tag = (vlen32 << 24) | id;
        self.table16
            .insert_unique(h, (bits0, bits1, tag), |&(b0, b1, etag)| {
                Self::hash_le16(b0, b1, (etag >> 24) as usize)
            });
        let off = self.append_dict_plain(vlen32, v);
        let pushed_id = self.push_dict_off(off);
        debug_assert_eq!(pushed_id, id);
        self.rg_new_entries = self.rg_new_entries.saturating_add(1);
        self.observe_dict_minmax(v, id);
        self.last_id = id;
        self.last_off = off + 4;
        self.last_len = vlen32;
        self.last_bits0 = bits0;
        self.last_bits1 = bits1;
        self.put_cache16(bits0, bits1, vlen, id);
        let id_bytes = self.append_id_run(id, run);
        (8 + vlen) + id_bytes
    }

    #[cold]
    #[inline(never)]
    fn insert_miss_hashed(&mut self, v: &[u8], h: u64, run: usize) -> usize {
        let vlen = v.len();
        let vlen32 = vlen as u32;
        let h32 = (h >> 32) as u32;
        if self.run_only {
            self.backfill_table_from_run_only();
            let dp = &self.dict_plain;
            if let Some(&(id, eoff, _, _)) = self.table.find(h, |&(_, roff, elen, eh32)| {
                eh32 == h32
                    && elen == vlen32
                    && eq_bytes_likely_equal(&dp[roff as usize..roff as usize + vlen], v)
            }) {
                self.last_id = id;
                self.last_off = eoff;
                self.last_len = vlen32;
                self.put_cache_long(h, vlen, id, eoff);
                return self.append_id_run(id, run);
            }
        }
        if self.table.capacity() == 0 {
            self.table.reserve(4096, |_| 0);
        }
        let off = self.append_dict_plain(vlen32, v);
        let id = self.push_dict_off(off);
        self.rg_new_entries = self.rg_new_entries.saturating_add(1);
        {
            let dp = &self.dict_plain;
            self.table.insert_unique(
                h,
                (id, off + 4, vlen32, h32),
                |&(_, roff, elen, _)| {
                    Self::hash_long(&dp[roff as usize..roff as usize + elen as usize])
                },
            );
        }
        self.observe_dict_minmax(v, id);
        self.last_id = id;
        self.last_off = off + 4;
        self.last_len = vlen32;
        self.put_cache_long(h, vlen, id, off + 4);
        let id_bytes = self.append_id_run(id, run);
        (8 + vlen) + id_bytes
    }

    pub(crate) fn populate_from_plain(&mut self, pb: &PlainBytes) {
        self.rg_runs = 0;
        self.run_only = false;
        self.emit_runs = false;
        self.clear();
        self.ids.reserve(pb.count);
        let active_len = pb.len.min(pb.buf.len());
        let data = &pb.buf[..active_len];
        let mut pos = HEADROOM;
        while pos < data.len() {
            let len =
                u32::from_le_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
            let val = &data[pos + 4..pos + 4 + len];
            self.push(val);
            pos += 4 + len;
        }
        let n_ids = self.values_len();
        let distinct = self.dict_offs_len;
        let runs = self.rg_runs as usize;
        self.emit_runs = n_ids >= 64 && runs * 3 <= n_ids;
        self.run_only = runs >= 64
            && ((runs * 4 <= n_ids && distinct * 2 >= runs)
                || (runs * 6 <= n_ids && distinct * 5 >= runs * 2));
    }

    #[inline]
    pub(crate) fn should_spill(&self) -> bool {
        let n = self.values_len();
        let d = self.dict_offs_len;
        let d_rg = if self.persisted {
            self.rg_new_entries as usize
        } else {
            d
        };
        n >= 2048
            && ((n >= 8_192 && d_rg * 4 > n * 3)
                || ((self.dict_plain_len >= (1 << 20) || d >= 16_384) && d * 3 > n))
    }

    pub(crate) fn spill_to_plain(&mut self, pb: &mut PlainBytes) {
        pb.clear();
        if self.id_runs_len > 0 {
            for &(id, cnt) in &self.id_runs[..self.id_runs_len] {
                pb.push_repeat(Self::entry(&self.dict_plain, &self.dict_offs, id), cnt as usize);
            }
        } else {
            for &id in &self.ids {
                pb.push(Self::entry(&self.dict_plain, &self.dict_offs, id));
            }
        }
        self.rg_runs = 0;
        self.run_only = false;
        self.emit_runs = false;
        self.disable_persist();
        self.clear();
        self.dict_plain = Vec::new();
        self.dict_plain_len = 0;
        self.dict_offs = Vec::new();
        self.dict_offs_len = 0;
        self.id_runs = Vec::new();
        self.id_runs_len = 0;
        self.cache16 = None;
        self.cache_long = None;
    }

    #[inline]
    pub(crate) fn dict_len(&self) -> usize {
        self.dict_offs_len
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> usize {
        self.ids.len() * 4 + self.id_runs_len * 8 + self.dict_plain_len + self.dict_offs_len * 4
    }

    pub(crate) fn min_max(&self) -> Option<(&[u8], &[u8])> {
        if self.dict_offs_len == 0 || self.values_len() == 0 {
            return None;
        }
        let (lo, hi) = if self.rg_minmax_ready {
            (self.rg_min_id, self.rg_max_id)
        } else {
            (self.min_id, self.max_id)
        };
        Some((
            Self::entry(&self.dict_plain, &self.dict_offs, lo),
            Self::entry(&self.dict_plain, &self.dict_offs, hi),
        ))
    }

    pub(crate) fn clear(&mut self) {
        let n_ids = self.values_len();
        if n_ids >= 64 && self.rg_runs > 0 {
            let distinct = self.dict_offs_len;
            let runs = self.rg_runs as usize;
            self.emit_runs = runs * 3 <= n_ids;
            self.run_only = self.rg_runs >= 64
                && ((runs * 4 <= n_ids && distinct * 2 >= runs)
                    || (runs * 6 <= n_ids && distinct * 5 >= runs * 2));
        }
        if self.persist_enabled
            && !self.run_only
            && self.dict_offs_len > 0
            && self.dict_offs_len <= PERSIST_MAX_DICT_LEN
            && self.dict_plain_len <= PERSIST_MAX_DICT_BYTES
        {
            self.persisted = true;
            self.rg_runs = 0;
            self.rg_new_entries = 0;
            self.rg_minmax_ready = false;
            self.ids.clear();
            self.id_runs_len = 0;
            if self.id_runs.len() > 262_144 {
                self.id_runs.truncate(65_536);
                self.id_runs.shrink_to(65_536);
            }
            self.id_count = 0;
            return;
        }
        self.persisted = false;
        self.rg_runs = 0;
        self.rg_new_entries = 0;
        self.rg_minmax_ready = false;
        self.ranked_len = 0;
        self.cached_dict_comp.clear();
        self.cached_dict_count = 0;
        self.cached_dict_hdr_len = 0;
        self.table.clear();
        self.table16.clear();
        self.dict_plain_len = 0;
        if self.dict_plain.len() > (4 << 20) {
            self.dict_plain.truncate(2 << 20);
            self.dict_plain.shrink_to(2 << 20);
        }
        self.dict_offs_len = 0;
        if self.dict_offs.len() > 262_144 {
            self.dict_offs.truncate(65_536);
            self.dict_offs.shrink_to(65_536);
        }
        self.ids.clear();
        self.id_runs_len = 0;
        if self.id_runs.len() > 262_144 {
            self.id_runs.truncate(65_536);
            self.id_runs.shrink_to(65_536);
        }
        self.id_count = 0;
        self.last_id = 0;
        self.last_off = 0;
        self.last_len = 0;
        self.last_bits0 = 0;
        self.last_bits1 = 0;
        self.min_p8 = 0;
        self.max_p8 = 0;
        self.min_p128 = 0;
        self.max_p128 = 0;
        self.min_id = 0;
        self.max_id = 0;
        self.cache_gen = self.cache_gen.wrapping_add(1);
        if self.cache_gen == 0 {
            if let Some(ref mut c16) = self.cache16 {
                c16.fill(Cache16Slot::default());
            }
            if let Some(ref mut cl) = self.cache_long {
                cl.fill(CacheLongSlot::default());
            }
            self.cache_gen = 1;
        }
    }
}

/// 8-byte primitive accumulator (`i64` or `f64` bits) supporting AVX2 batch `PLAIN` writes,
/// O(1) generation-tagged `65,536`-slot `i16_dense` lookup for `TINYINT`/`SMALLINT` columns,
/// dynamic per-row-group `run_only` mode on run-clustered tables, a 256-slot L1 cache (`cache64`),
/// and inline hit-probing on `HashTable<u32>`.
pub(crate) struct PrimCol64 {
    pub(crate) plain: Vec<u8>,
    pub(crate) plain_len: usize,
    pub(crate) count: usize,
    pub(crate) use_dict: bool,
    pub(crate) run_only: bool,
    pub(crate) emit_runs: bool,
    rg_runs: u32,
    i16_dense_enabled: bool,
    i16_dense: Vec<(u16, u16)>,
    state: FixedState,
    table: HashTable<u32>,
    pub(crate) dict_plain: Vec<u8>,
    pub(crate) dict_plain_len: usize,
    pub(crate) ids: Vec<u32>,
    pub(crate) id_runs: Vec<(u32, u32)>,
    id_runs_len: usize,
    id_count: usize,
    last_bits: u64,
    last_id: u32,
    cache_gen: u16,
    cache64: Box<[(u16, u32, u64); 256]>,
    min_i: i64,
    max_i: i64,
    min_f: f64,
    max_f: f64,
    has_minmax: bool,
    has_nan: bool,
}

impl Default for PrimCol64 {
    fn default() -> Self {
        Self::with_i16_dense(false)
    }
}

impl PrimCol64 {
    pub(crate) fn with_i16_dense(enable: bool) -> Self {
        Self {
            plain: Vec::new(),
            plain_len: 0,
            count: 0,
            use_dict: false,
            run_only: false,
            emit_runs: false,
            rg_runs: 0,
            i16_dense_enabled: enable,
            i16_dense: Vec::new(),
            state: FixedState::with_seed(HASH_SEED),
            table: HashTable::new(),
            dict_plain: Vec::new(),
            dict_plain_len: 0,
            ids: Vec::new(),
            id_runs: Vec::new(),
            id_runs_len: 0,
            id_count: 0,
            last_bits: 0,
            last_id: 0,
            cache_gen: 1,
            cache64: Box::new([(0, 0, 0); 256]),
            min_i: i64::MAX,
            max_i: i64::MIN,
            min_f: f64::INFINITY,
            max_f: f64::NEG_INFINITY,
            has_minmax: false,
            has_nan: false,
        }
    }

    #[inline(always)]
    pub(crate) fn active_plain_mut(&mut self) -> &mut [u8] {
        plain_active_slice_mut(&mut self.plain, &mut self.plain_len)
    }

    #[inline(always)]
    fn active_body(&self) -> &[u8] {
        let end = self.plain_len.min(self.plain.len());
        if end > HEADROOM {
            &self.plain[HEADROOM..end]
        } else {
            &[]
        }
    }

    #[inline(always)]
    pub(crate) fn dict_plain_bytes(&self) -> &[u8] {
        &self.dict_plain[..self.dict_plain_len]
    }

    #[inline(always)]
    fn append_dict_u64(&mut self, bits: u64) -> u32 {
        let off = self.dict_plain_len;
        let id = (off / 8) as u32;
        let end = off + 8;
        if end > self.dict_plain.len() {
            let grow = (end - self.dict_plain.len()).max(256);
            self.dict_plain.resize(self.dict_plain.len() + grow, 0);
        }
        self.dict_plain[off..end].copy_from_slice(&bits.to_le_bytes());
        self.dict_plain_len = end;
        id
    }

    #[inline(always)]
    fn dict_val(dict_plain: &[u8], id: u32) -> u64 {
        let o = (id as usize) * 8;
        u64::from_le_bytes(dict_plain[o..o + 8].try_into().unwrap())
    }

    #[inline(always)]
    fn cache64_slot(bits: u64) -> usize {
        ((bits.wrapping_mul(0x9E37_79B9_7F4A_7C15)) >> 56) as usize
    }

    #[inline(always)]
    fn put_cache64(&mut self, slot: usize, id: u32, bits: u64) {
        if self.i16_dense.is_empty() {
            self.cache64[slot] = (self.cache_gen, id, bits);
        }
    }

    #[inline(always)]
    pub(crate) fn id_runs_slice(&self) -> &[(u32, u32)] {
        &self.id_runs[..self.id_runs_len]
    }

    #[inline(always)]
    fn push_id_run_raw(&mut self, id: u32, run: u32) {
        let idx = self.id_runs_len;
        if idx >= self.id_runs.len() {
            let new_len = (idx + 1).max(self.id_runs.len().saturating_mul(2).max(64));
            self.id_runs.resize(new_len, (0, 0));
        }
        self.id_runs[idx] = (id, run);
        self.id_runs_len = idx + 1;
    }

    #[inline(always)]
    pub(crate) fn values_len(&self) -> usize {
        if self.id_runs_len > 0 {
            self.id_count
        } else {
            self.ids.len()
        }
    }

    #[inline(always)]
    pub(crate) fn dict_ids(&self) -> DictIds<'_> {
        if self.id_runs_len > 0 {
            DictIds::Runs {
                runs: &self.id_runs[..self.id_runs_len],
                len: self.id_count,
            }
        } else {
            DictIds::Slice(&self.ids)
        }
    }

    #[inline(always)]
    pub(crate) fn reserve_ids(&mut self, n: usize) {
        if ((self.emit_runs || self.run_only) && self.ids.is_empty()) || self.id_runs_len > 0 {
            let need = self.id_runs_len + (n >> 3).max(1);
            if self.id_runs.capacity() < need {
                self.id_runs.reserve(need - self.id_runs.len());
            }
        } else {
            self.ids.reserve(n + 16);
        }
    }

    #[inline(always)]
    fn append_id_run(&mut self, id: u32, run: usize) -> usize {
        if ((self.emit_runs || self.run_only) && self.ids.is_empty()) || self.id_runs_len > 0 {
            self.id_count += run;
            if self.id_runs_len > 0 && self.id_runs[self.id_runs_len - 1].0 == id {
                self.id_runs[self.id_runs_len - 1].1 += run as u32;
                return 0;
            }
            self.push_id_run_raw(id, run as u32);
            8
        } else {
            if run == 1 {
                self.ids.push(id);
            } else if run <= 16 {
                let len = self.ids.len();
                self.ids.extend_from_slice(&[id; 16]);
                self.ids.truncate(len + run);
            } else {
                self.ids.resize(self.ids.len() + run, id);
            }
            4 * run
        }
    }

    #[cold]
    #[inline(never)]
    fn init_i16_dense_and_insert(&mut self, v: i64, run: usize) -> usize {
        self.i16_dense = vec![(0u16, 0u16); I16_DENSE_SLOTS];
        let slot = (v + 32_768) as usize;
        let id = self.append_dict_u64(v as u64);
        self.i16_dense[slot] = (self.cache_gen, id as u16);
        if !self.has_minmax {
            self.min_i = v;
            self.max_i = v;
            self.has_minmax = true;
        } else {
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
        }
        self.last_bits = v as u64;
        self.last_id = id;
        8 + self.append_id_run(id, run)
    }

    #[cold]
    #[inline(never)]
    fn backfill_table_from_run_only(&mut self) {
        let n = self.dict_plain_len / 8;
        if self.table.capacity() == 0 {
            self.table.reserve(n.max(8192), |_| 0);
        }
        let state = &self.state;
        let dp = &self.dict_plain;
        for idx in 0..n {
            let id = idx as u32;
            let bits = Self::dict_val(dp, id);
            let h = hash_u64(state, bits);
            if let Entry::Vacant(vac) = self.table.entry(
                h,
                |&eid| Self::dict_val(dp, eid) == bits,
                |&eid| hash_u64(state, Self::dict_val(dp, eid)),
            ) {
                vac.insert(id);
            }
        }
        self.run_only = false;
    }

    #[inline(always)]
    fn push_i64_dict_fast(&mut self, v: i64, run: usize) -> usize {
        let bits = v as u64;
        if self.dict_plain_len > 0 && self.last_bits == bits {
            return self.append_id_run(self.last_id, run);
        }
        self.rg_runs = self.rg_runs.saturating_add(1);
        if self.run_only && (self.dict_plain_len / 8) < 32_768 {
            let id = self.append_dict_u64(bits);
            if !self.has_minmax {
                self.min_i = v;
                self.max_i = v;
                self.has_minmax = true;
            } else {
                if v < self.min_i {
                    self.min_i = v;
                }
                if v > self.max_i {
                    self.max_i = v;
                }
            }
            self.last_bits = bits;
            self.last_id = id;
            return 8 + self.append_id_run(id, run);
        }
        if !self.i16_dense.is_empty() && (-32_768..=32_767).contains(&v) {
            let slot = (v + 32_768) as usize;
            let (g, id16) = self.i16_dense[slot];
            if g == self.cache_gen {
                let id = id16 as u32;
                self.last_bits = bits;
                self.last_id = id;
                return self.append_id_run(id, run);
            }
            let next_id = self.dict_plain_len / 8;
            if self.table.is_empty() && next_id < 65_535 {
                let id = self.append_dict_u64(bits);
                self.i16_dense[slot] = (self.cache_gen, id as u16);
                if !self.has_minmax {
                    self.min_i = v;
                    self.max_i = v;
                    self.has_minmax = true;
                } else {
                    if v < self.min_i {
                        self.min_i = v;
                    }
                    if v > self.max_i {
                        self.max_i = v;
                    }
                }
                self.last_bits = bits;
                self.last_id = id;
                return 8 + self.append_id_run(id, run);
            }
        }
        let slot = Self::cache64_slot(bits);
        let (cg, cid, cbits) = self.cache64[slot];
        if cg == self.cache_gen && cbits == bits {
            self.last_bits = bits;
            self.last_id = cid;
            return self.append_id_run(cid, run);
        }
        if self.i16_dense_enabled
            && self.i16_dense.is_empty()
            && self.table.is_empty()
            && self.dict_plain_len == 0
            && (-32_768..=32_767).contains(&v)
        {
            return self.init_i16_dense_and_insert(v, run);
        }
        let h = hash_u64(&self.state, bits);
        if !self.table.is_empty() {
            let dp = &self.dict_plain;
            if let Some(&id) = self.table.find(h, |&eid| Self::dict_val(dp, eid) == bits) {
                self.put_cache64(slot, id, bits);
                self.last_bits = bits;
                self.last_id = id;
                return self.append_id_run(id, run);
            }
        }
        self.insert_miss_i64(v, h, run)
    }

    #[inline(always)]
    fn push_f64_dict_fast(&mut self, v: f64, bits: u64, run: usize) -> usize {
        if self.dict_plain_len > 0 && self.last_bits == bits {
            return self.append_id_run(self.last_id, run);
        }
        self.rg_runs = self.rg_runs.saturating_add(1);
        if self.run_only && (self.dict_plain_len / 8) < 32_768 {
            let id = self.append_dict_u64(bits);
            if !v.is_nan() {
                if !self.has_minmax {
                    self.min_f = v;
                    self.max_f = v;
                    self.has_minmax = true;
                } else {
                    if v < self.min_f {
                        self.min_f = v;
                    }
                    if v > self.max_f {
                        self.max_f = v;
                    }
                }
            } else {
                self.has_nan = true;
            }
            self.last_bits = bits;
            self.last_id = id;
            return 8 + self.append_id_run(id, run);
        }
        let slot = Self::cache64_slot(bits);
        let (cg, cid, cbits) = self.cache64[slot];
        if cg == self.cache_gen && cbits == bits {
            self.last_bits = bits;
            self.last_id = cid;
            return self.append_id_run(cid, run);
        }
        let h = hash_u64(&self.state, bits);
        if !self.table.is_empty() {
            let dp = &self.dict_plain;
            if let Some(&id) = self.table.find(h, |&eid| Self::dict_val(dp, eid) == bits) {
                self.put_cache64(slot, id, bits);
                self.last_bits = bits;
                self.last_id = id;
                return self.append_id_run(id, run);
            }
        }
        self.insert_miss_f64(v, bits, h, run)
    }

    #[cold]
    #[inline(never)]
    fn insert_miss_i64(&mut self, v: i64, h: u64, run: usize) -> usize {
        let bits = v as u64;
        let slot = Self::cache64_slot(bits);
        if self.run_only {
            self.backfill_table_from_run_only();
            let dp = &self.dict_plain;
            if let Some(&id) = self.table.find(h, |&eid| Self::dict_val(dp, eid) == bits) {
                self.put_cache64(slot, id, bits);
                self.last_bits = bits;
                self.last_id = id;
                return self.append_id_run(id, run);
            }
        }
        if !self.i16_dense.is_empty() && self.table.is_empty() && self.dict_plain_len > 0 {
            let n = self.dict_plain_len / 8;
            self.table.reserve(n.max(8192), |_| 0);
            let state = &self.state;
            let dp = &self.dict_plain;
            for idx in 0..n {
                let eid = idx as u32;
                let ebits = Self::dict_val(dp, eid);
                let eh = hash_u64(state, ebits);
                self.table
                    .insert_unique(eh, eid, |&x| hash_u64(state, Self::dict_val(dp, x)));
            }
            if let Some(&id) = self
                .table
                .find(h, |&eid| Self::dict_val(&self.dict_plain, eid) == bits)
            {
                self.put_cache64(slot, id, bits);
                self.last_bits = bits;
                self.last_id = id;
                return self.append_id_run(id, run);
            }
        }
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let id = self.append_dict_u64(bits);
        {
            let state = &self.state;
            let dp = &self.dict_plain;
            self.table
                .insert_unique(h, id, |&eid| hash_u64(state, Self::dict_val(dp, eid)));
        }
        if !self.has_minmax {
            self.min_i = v;
            self.max_i = v;
            self.has_minmax = true;
        } else {
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
        }
        if !self.i16_dense.is_empty() && (-32_768..=32_767).contains(&v) && id < 65_535 {
            self.i16_dense[(v + 32_768) as usize] = (self.cache_gen, id as u16);
        }
        self.put_cache64(slot, id, bits);
        self.last_bits = bits;
        self.last_id = id;
        8 + self.append_id_run(id, run)
    }

    #[cold]
    #[inline(never)]
    fn insert_miss_f64(&mut self, v: f64, bits: u64, h: u64, run: usize) -> usize {
        let slot = Self::cache64_slot(bits);
        if self.run_only {
            self.backfill_table_from_run_only();
            let dp = &self.dict_plain;
            if let Some(&id) = self.table.find(h, |&eid| Self::dict_val(dp, eid) == bits) {
                self.put_cache64(slot, id, bits);
                self.last_bits = bits;
                self.last_id = id;
                return self.append_id_run(id, run);
            }
        }
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let id = self.append_dict_u64(bits);
        {
            let state = &self.state;
            let dp = &self.dict_plain;
            self.table
                .insert_unique(h, id, |&eid| hash_u64(state, Self::dict_val(dp, eid)));
        }
        if !v.is_nan() {
            if !self.has_minmax {
                self.min_f = v;
                self.max_f = v;
                self.has_minmax = true;
            } else {
                if v < self.min_f {
                    self.min_f = v;
                }
                if v > self.max_f {
                    self.max_f = v;
                }
            }
        } else {
            self.has_nan = true;
        }
        self.put_cache64(slot, id, bits);
        self.last_bits = bits;
        self.last_id = id;
        8 + self.append_id_run(id, run)
    }

    #[inline(always)]
    pub(crate) fn push_i64(&mut self, v: i64) -> usize {
        if !self.use_dict {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, 8);
            dst.copy_from_slice(&v.to_le_bytes());
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
            self.has_minmax = true;
            self.count += 1;
            8
        } else {
            self.push_i64_dict_fast(v, 1)
        }
    }

    #[inline(always)]
    pub(crate) fn push_i64_repeat(&mut self, v: i64, run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        if !self.use_dict {
            let byte_len = run * 8;
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            let le = v.to_le_bytes();
            for out in dst.chunks_exact_mut(8) {
                out.copy_from_slice(&le);
            }
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
            self.has_minmax = true;
            self.count += run;
            byte_len
        } else {
            self.push_i64_dict_fast(v, run)
        }
    }

    #[inline(never)]
    pub(crate) fn push_i64_tail_runs(
        &mut self,
        vals: &[i64],
        runs: &[(u16, u16)],
        total_rows: usize,
    ) -> usize {
        if runs.is_empty() || total_rows == 0 {
            return 0;
        }
        if self.use_dict {
            if self.run_only
                && self.ids.is_empty()
                && (self.dict_plain_len / 8) + runs.len() < 32_768
            {
                let old_dp = self.dict_plain_len;
                let need_dp = old_dp + runs.len() * 8;
                if self.dict_plain.len() < need_dp {
                    self.dict_plain.resize(need_dp, 0);
                }
                let old_ir = self.id_runs_len;
                let need_ir = old_ir + runs.len();
                if self.id_runs.len() < need_ir {
                    self.id_runs.resize(need_ir, (0, 0));
                }
                let mut dp_pos = old_dp;
                let mut ir_w = old_ir;
                let mut min_v = self.min_i;
                let mut max_v = self.max_i;
                let mut last_bits = self.last_bits;
                let mut last_id = self.last_id;
                let mut next_id = (old_dp / 8) as u32;
                let mut has_dict = next_id > 0;
                let mut rg_runs = self.rg_runs;
                let mut added = 0usize;
                let mut id_count_add = 0usize;
                let mut any_val = false;
                {
                    let dp = &mut self.dict_plain[..need_dp];
                    let irs = &mut self.id_runs[..need_ir];
                    for &(k16, run16) in runs {
                        let run = run16 as usize;
                        if run == 0 {
                            continue;
                        }
                        any_val = true;
                        id_count_add += run;
                        let v = vals[k16 as usize];
                        let bits = v as u64;
                        if has_dict && bits == last_bits {
                            if ir_w > 0 && irs[ir_w - 1].0 == last_id {
                                irs[ir_w - 1].1 += run as u32;
                            } else {
                                irs[ir_w] = (last_id, run as u32);
                                ir_w += 1;
                                added += 8;
                            }
                            continue;
                        }
                        rg_runs = rg_runs.saturating_add(1);
                        let id = next_id;
                        next_id += 1;
                        dp[dp_pos..dp_pos + 8].copy_from_slice(&v.to_le_bytes());
                        dp_pos += 8;
                        if v < min_v {
                            min_v = v;
                        }
                        if v > max_v {
                            max_v = v;
                        }
                        irs[ir_w] = (id, run as u32);
                        ir_w += 1;
                        last_bits = bits;
                        last_id = id;
                        has_dict = true;
                        added += 16;
                    }
                }
                self.dict_plain_len = dp_pos;
                self.id_runs_len = ir_w;
                self.id_count += id_count_add;
                if any_val {
                    self.min_i = min_v;
                    self.max_i = max_v;
                    self.has_minmax = true;
                }
                self.last_bits = last_bits;
                self.last_id = last_id;
                self.rg_runs = rg_runs;
                return added;
            }
            self.reserve_ids(total_rows);
            let mut added = 0usize;
            for &(k16, run16) in runs {
                added += self.push_i64_dict_fast(vals[k16 as usize], run16 as usize);
            }
            added
        } else {
            let byte_len = total_rows * 8;
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            let mut min_v = self.min_i;
            let mut max_v = self.max_i;
            let mut wp = 0usize;
            for &(k16, run16) in runs {
                let v = vals[k16 as usize];
                let run = run16 as usize;
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
                let le = v.to_le_bytes();
                let end = wp + run * 8;
                for out in dst[wp..end].chunks_exact_mut(8) {
                    out.copy_from_slice(&le);
                }
                wp = end;
            }
            self.min_i = min_v;
            self.max_i = max_v;
            self.has_minmax = true;
            self.count += total_rows;
            byte_len
        }
    }

    /// Order-preserving IEEE-754 `f64` bits -> signed `i64` bijection for non-NaN values
    /// (maps `-0.0` to `-1` and `+0.0` to `0`, matching Parquet min/max signed-zero rules).
    #[inline(always)]
    fn f64_bits_to_ord_i64(bits: u64) -> i64 {
        let s = bits as i64;
        let mask = ((s >> 63) as u64) >> 1;
        s ^ (mask as i64)
    }

    #[inline(always)]
    fn ord_i64_to_f64(ord: i64) -> f64 {
        let mask = ((ord >> 63) as u64) >> 1;
        f64::from_bits((ord as u64) ^ mask)
    }

    #[inline(never)]
    fn push_i64_batch_dict(&mut self, vals: &[i64]) -> usize {
        self.reserve_ids(vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < vals.len() {
            let v = vals[idx];
            let mut run = 1usize;
            while idx + run < vals.len() && vals[idx + run] == v {
                run += 1;
            }
            added += self.push_i64_dict_fast(v, run);
            idx += run;
        }
        added
    }

    /// Push a batch of non-NULL `i64` values: 4-way branchless `cmov` min/max accumulators
    /// plus single-copy direct write into `self.plain` (zero stack `memset`, zero double-copy),
    /// outlining dictionary mode to `push_i64_batch_dict`.
    #[inline]
    pub(crate) fn push_i64_batch(&mut self, vals: &[i64]) -> usize {
        if vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_i64_batch_dict(vals);
        }
        let (mut min0, mut min1, mut min2, mut min3) =
            (self.min_i, self.min_i, self.min_i, self.min_i);
        let (mut max0, mut max1, mut max2, mut max3) =
            (self.max_i, self.max_i, self.max_i, self.max_i);
        let mut chunks4 = vals.chunks_exact(4);
        for c in &mut chunks4 {
            let (v0, v1, v2, v3) = (c[0], c[1], c[2], c[3]);
            if v0 < min0 { min0 = v0; }
            if v0 > max0 { max0 = v0; }
            if v1 < min1 { min1 = v1; }
            if v1 > max1 { max1 = v1; }
            if v2 < min2 { min2 = v2; }
            if v2 > max2 { max2 = v2; }
            if v3 < min3 { min3 = v3; }
            if v3 > max3 { max3 = v3; }
        }
        let mut min_v = min0.min(min1).min(min2.min(min3));
        let mut max_v = max0.max(max1).max(max2.max(max3));
        for &v in chunks4.remainder() {
            if v < min_v { min_v = v; }
            if v > max_v { max_v = v; }
        }
        self.min_i = min_v;
        self.max_i = max_v;
        self.has_minmax = true;
        let byte_len = vals.len() * 8;
        let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
        for (&v, out) in vals.iter().zip(dst.chunks_exact_mut(8)) {
            out.copy_from_slice(&v.to_le_bytes());
        }
        self.count += vals.len();
        byte_len
    }

    #[inline(always)]
    pub(crate) fn push_f64(&mut self, v: f64) -> usize {
        let bits = v.to_bits();
        if !self.use_dict {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, 8);
            dst.copy_from_slice(&bits.to_le_bytes());
            if !v.is_nan() {
                if !self.has_minmax {
                    self.min_f = v;
                    self.max_f = v;
                    self.has_minmax = true;
                } else {
                    if v < self.min_f {
                        self.min_f = v;
                    }
                    if v > self.max_f {
                        self.max_f = v;
                    }
                }
            } else {
                self.has_nan = true;
            }
            self.count += 1;
            8
        } else {
            self.push_f64_dict_fast(v, bits, 1)
        }
    }

    #[inline(always)]
    pub(crate) fn push_f64_repeat(&mut self, v: f64, run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        let bits = v.to_bits();
        if !self.use_dict {
            let byte_len = run * 8;
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            let le = bits.to_le_bytes();
            for out in dst.chunks_exact_mut(8) {
                out.copy_from_slice(&le);
            }
            if !v.is_nan() {
                if !self.has_minmax {
                    self.min_f = v;
                    self.max_f = v;
                    self.has_minmax = true;
                } else {
                    if v < self.min_f {
                        self.min_f = v;
                    }
                    if v > self.max_f {
                        self.max_f = v;
                    }
                }
            } else {
                self.has_nan = true;
            }
            self.count += run;
            byte_len
        } else {
            self.push_f64_dict_fast(v, bits, run)
        }
    }

    #[inline(never)]
    pub(crate) fn push_f64_bits_tail_runs(
        &mut self,
        vals: &[i64],
        runs: &[(u16, u16)],
        total_rows: usize,
    ) -> usize {
        if runs.is_empty() || total_rows == 0 {
            return 0;
        }
        if self.use_dict {
            if self.run_only
                && self.ids.is_empty()
                && (self.dict_plain_len / 8) + runs.len() < 32_768
            {
                let old_dp = self.dict_plain_len;
                let need_dp = old_dp + runs.len() * 8;
                if self.dict_plain.len() < need_dp {
                    self.dict_plain.resize(need_dp, 0);
                }
                let old_ir = self.id_runs_len;
                let need_ir = old_ir + runs.len();
                if self.id_runs.len() < need_ir {
                    self.id_runs.resize(need_ir, (0, 0));
                }
                let mut dp_pos = old_dp;
                let mut ir_w = old_ir;
                let mut min_ord = if self.has_minmax {
                    Self::f64_bits_to_ord_i64(self.min_f.to_bits())
                } else {
                    i64::MAX
                };
                let mut max_ord = if self.has_minmax {
                    Self::f64_bits_to_ord_i64(self.max_f.to_bits())
                } else {
                    i64::MIN
                };
                let mut any_nan = 0u64;
                let mut last_bits = self.last_bits;
                let mut last_id = self.last_id;
                let mut next_id = (old_dp / 8) as u32;
                let mut has_dict = next_id > 0;
                let mut rg_runs = self.rg_runs;
                let mut added = 0usize;
                let mut id_count_add = 0usize;
                let mut any_new = false;
                {
                    let dp = &mut self.dict_plain[..need_dp];
                    let irs = &mut self.id_runs[..need_ir];
                    for &(k16, run16) in runs {
                        let run = run16 as usize;
                        if run == 0 {
                            continue;
                        }
                        id_count_add += run;
                        let bits = vals[k16 as usize] as u64;
                        if has_dict && bits == last_bits {
                            if ir_w > 0 && irs[ir_w - 1].0 == last_id {
                                irs[ir_w - 1].1 += run as u32;
                            } else {
                                irs[ir_w] = (last_id, run as u32);
                                ir_w += 1;
                                added += 8;
                            }
                            continue;
                        }
                        rg_runs = rg_runs.saturating_add(1);
                        let id = next_id;
                        next_id += 1;
                        dp[dp_pos..dp_pos + 8].copy_from_slice(&bits.to_le_bytes());
                        dp_pos += 8;
                        any_new = true;
                        any_nan |= ((bits & 0x7FFF_FFFF_FFFF_FFFF) > 0x7FF0_0000_0000_0000) as u64;
                        let ord = Self::f64_bits_to_ord_i64(bits);
                        if ord < min_ord {
                            min_ord = ord;
                        }
                        if ord > max_ord {
                            max_ord = ord;
                        }
                        irs[ir_w] = (id, run as u32);
                        ir_w += 1;
                        last_bits = bits;
                        last_id = id;
                        has_dict = true;
                        added += 16;
                    }
                }
                self.dict_plain_len = dp_pos;
                self.id_runs_len = ir_w;
                self.id_count += id_count_add;
                if any_new {
                    if any_nan == 0 {
                        self.min_f = Self::ord_i64_to_f64(min_ord);
                        self.max_f = Self::ord_i64_to_f64(max_ord);
                        self.has_minmax = true;
                    } else {
                        self.has_nan = true;
                        for &(k16, run16) in runs {
                            if run16 == 0 {
                                continue;
                            }
                            let v = f64::from_bits(vals[k16 as usize] as u64);
                            if !v.is_nan() {
                                if !self.has_minmax {
                                    self.min_f = v;
                                    self.max_f = v;
                                    self.has_minmax = true;
                                } else {
                                    if v < self.min_f {
                                        self.min_f = v;
                                    }
                                    if v > self.max_f {
                                        self.max_f = v;
                                    }
                                }
                            }
                        }
                    }
                }
                self.last_bits = last_bits;
                self.last_id = last_id;
                self.rg_runs = rg_runs;
                return added;
            }
            self.reserve_ids(total_rows);
            let mut added = 0usize;
            for &(k16, run16) in runs {
                let bits = vals[k16 as usize] as u64;
                added += self.push_f64_dict_fast(f64::from_bits(bits), bits, run16 as usize);
            }
            added
        } else {
            let byte_len = total_rows * 8;
            let mut min_ord = if self.has_minmax {
                Self::f64_bits_to_ord_i64(self.min_f.to_bits())
            } else {
                i64::MAX
            };
            let mut max_ord = if self.has_minmax {
                Self::f64_bits_to_ord_i64(self.max_f.to_bits())
            } else {
                i64::MIN
            };
            let mut any_nan = 0u64;
            {
                let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
                let mut wp = 0usize;
                for &(k16, run16) in runs {
                    let run = run16 as usize;
                    if run == 0 {
                        continue;
                    }
                    let bits = vals[k16 as usize] as u64;
                    any_nan |= ((bits & 0x7FFF_FFFF_FFFF_FFFF) > 0x7FF0_0000_0000_0000) as u64;
                    let ord = Self::f64_bits_to_ord_i64(bits);
                    if ord < min_ord {
                        min_ord = ord;
                    }
                    if ord > max_ord {
                        max_ord = ord;
                    }
                    let le = bits.to_le_bytes();
                    let end = wp + run * 8;
                    for out in dst[wp..end].chunks_exact_mut(8) {
                        out.copy_from_slice(&le);
                    }
                    wp = end;
                }
            }
            if any_nan == 0 {
                self.min_f = Self::ord_i64_to_f64(min_ord);
                self.max_f = Self::ord_i64_to_f64(max_ord);
                self.has_minmax = true;
            } else {
                self.has_nan = true;
                for &(k16, run16) in runs {
                    if run16 == 0 {
                        continue;
                    }
                    let v = f64::from_bits(vals[k16 as usize] as u64);
                    if !v.is_nan() {
                        if !self.has_minmax {
                            self.min_f = v;
                            self.max_f = v;
                            self.has_minmax = true;
                        } else {
                            if v < self.min_f {
                                self.min_f = v;
                            }
                            if v > self.max_f {
                                self.max_f = v;
                            }
                        }
                    }
                }
            }
            self.count += total_rows;
            byte_len
        }
    }

    #[inline(never)]
    fn push_f64_batch_dict(&mut self, vals: &[f64]) -> usize {
        self.reserve_ids(vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < vals.len() {
            let v = vals[idx];
            let bits = v.to_bits();
            let mut run = 1usize;
            while idx + run < vals.len() && vals[idx + run].to_bits() == bits {
                run += 1;
            }
            added += self.push_f64_dict_fast(v, bits, run);
            idx += run;
        }
        added
    }

    #[inline]
    pub(crate) fn push_f64_batch(&mut self, vals: &[f64]) -> usize {
        if vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_f64_batch_dict(vals);
        }
        let byte_len = vals.len() * 8;
        let mut min_ord = if self.has_minmax {
            Self::f64_bits_to_ord_i64(self.min_f.to_bits())
        } else {
            i64::MAX
        };
        let mut max_ord = if self.has_minmax {
            Self::f64_bits_to_ord_i64(self.max_f.to_bits())
        } else {
            i64::MIN
        };
        let mut any_nan = 0u64;
        {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            for (&v, out) in vals.iter().zip(dst.chunks_exact_mut(8)) {
                let bits = v.to_bits();
                out.copy_from_slice(&bits.to_le_bytes());
                any_nan |= ((bits & 0x7FFF_FFFF_FFFF_FFFF) > 0x7FF0_0000_0000_0000) as u64;
                let ord = Self::f64_bits_to_ord_i64(bits);
                if ord < min_ord {
                    min_ord = ord;
                }
                if ord > max_ord {
                    max_ord = ord;
                }
            }
        }
        if any_nan == 0 {
            self.min_f = Self::ord_i64_to_f64(min_ord);
            self.max_f = Self::ord_i64_to_f64(max_ord);
            self.has_minmax = true;
        } else {
            self.has_nan = true;
            for &v in vals {
                if !v.is_nan() {
                    if !self.has_minmax {
                        self.min_f = v;
                        self.max_f = v;
                        self.has_minmax = true;
                    } else {
                        if v < self.min_f {
                            self.min_f = v;
                        }
                        if v > self.max_f {
                            self.max_f = v;
                        }
                    }
                }
            }
        }
        self.count += vals.len();
        byte_len
    }

    #[inline(never)]
    fn push_f64_bits_batch_dict(&mut self, raw_vals: &[i64]) -> usize {
        self.reserve_ids(raw_vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < raw_vals.len() {
            let bits = raw_vals[idx] as u64;
            let mut run = 1usize;
            while idx + run < raw_vals.len() && (raw_vals[idx + run] as u64) == bits {
                run += 1;
            }
            added += self.push_f64_dict_fast(f64::from_bits(bits), bits, run);
            idx += run;
        }
        added
    }

    /// Push `f64` values stored as raw IEEE-754 bits inside `&[i64]` (`MyParquetStager` /
    /// `PgParquetFramer`), writing once directly into `self.plain` with branchless `i64`
    /// order bijection.
    #[inline]
    pub(crate) fn push_f64_bits_batch(&mut self, raw_vals: &[i64]) -> usize {
        if raw_vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_f64_bits_batch_dict(raw_vals);
        }
        let byte_len = raw_vals.len() * 8;
        let mut min_ord = if self.has_minmax {
            Self::f64_bits_to_ord_i64(self.min_f.to_bits())
        } else {
            i64::MAX
        };
        let mut max_ord = if self.has_minmax {
            Self::f64_bits_to_ord_i64(self.max_f.to_bits())
        } else {
            i64::MIN
        };
        let mut any_nan = 0u64;
        {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            for (&b, out) in raw_vals.iter().zip(dst.chunks_exact_mut(8)) {
                let bits = b as u64;
                out.copy_from_slice(&bits.to_le_bytes());
                any_nan |= ((bits & 0x7FFF_FFFF_FFFF_FFFF) > 0x7FF0_0000_0000_0000) as u64;
                let ord = Self::f64_bits_to_ord_i64(bits);
                if ord < min_ord {
                    min_ord = ord;
                }
                if ord > max_ord {
                    max_ord = ord;
                }
            }
        }
        if any_nan == 0 {
            self.min_f = Self::ord_i64_to_f64(min_ord);
            self.max_f = Self::ord_i64_to_f64(max_ord);
            self.has_minmax = true;
        } else {
            self.has_nan = true;
            for &b in raw_vals {
                let v = f64::from_bits(b as u64);
                if !v.is_nan() {
                    if !self.has_minmax {
                        self.min_f = v;
                        self.max_f = v;
                        self.has_minmax = true;
                    } else {
                        if v < self.min_f {
                            self.min_f = v;
                        }
                        if v > self.max_f {
                            self.max_f = v;
                        }
                    }
                }
            }
        }
        self.count += raw_vals.len();
        byte_len
    }

    pub(crate) fn wants_dict(&self) -> bool {
        let body = self.active_body();
        if body.is_empty() {
            return true;
        }
        let max_limit = if self.i16_dense_enabled {
            self.count / 3
        } else {
            self.count / 4
        };
        let state = FixedState::with_seed(HASH_SEED);
        let mut seen: HashTable<u64> = HashTable::with_capacity(max_limit.min(1 << 16) + 1);
        let mut runs = 0usize;
        let mut prev = 0u64;
        for (idx, chunk) in body.chunks_exact(8).enumerate() {
            let v = u64::from_le_bytes(chunk.try_into().unwrap());
            if idx == 0 || v != prev {
                runs += 1;
                prev = v;
            }
            let h = hash_u64(&state, v);
            if seen.find(h, |&x| x == v).is_none() {
                seen.insert_unique(h, v, |&x| hash_u64(&state, x));
                if seen.len() > max_limit {
                    return false;
                }
            }
        }
        if !self.i16_dense_enabled && runs * 2 > self.count {
            return seen.len() <= self.count / 8;
        }
        true
    }

    /// Populate `dict_plain` + `ids` from `plain[HEADROOM..plain_len]` when Row Group #0 picks dictionary.
    pub(crate) fn populate_dict_from_plain(&mut self) {
        self.table.clear();
        self.dict_plain_len = 0;
        self.ids.clear();
        self.id_runs_len = 0;
        self.id_count = 0;
        self.rg_runs = 0;
        self.run_only = false;
        self.cache_gen = self.cache_gen.wrapping_add(1);
        if self.cache_gen == 0 {
            self.cache64.fill((0, 0, 0));
            self.i16_dense.fill((0, 0));
            self.cache_gen = 1;
        }
        self.ids.reserve(self.count);
        if self.table.capacity() == 0 && !self.i16_dense_enabled {
            self.table.reserve(8192, |_| 0);
        }
        let saved_min_f = self.min_f;
        let saved_max_f = self.max_f;
        let saved_has_mm = self.has_minmax;
        let active_end = self.plain_len.min(self.plain.len());
        let plain = std::mem::take(&mut self.plain);
        self.plain_len = 0;
        let body = if active_end > HEADROOM {
            &plain[HEADROOM..active_end]
        } else {
            &[]
        };
        for chunk in body.chunks_exact(8) {
            let v = i64::from_le_bytes(chunk.try_into().unwrap());
            self.push_i64_dict_fast(v, 1);
        }
        self.min_f = saved_min_f;
        self.max_f = saved_max_f;
        self.has_minmax = saved_has_mm;
        let n_ids = self.values_len();
        let distinct = self.dict_plain_len / 8;
        let runs = self.rg_runs as usize;
        self.emit_runs = n_ids >= 64 && runs * 3 <= n_ids;
        self.run_only = runs >= 64
            && ((runs * 4 <= n_ids && distinct * 2 >= runs)
                || (runs * 6 <= n_ids && distinct * 5 >= runs * 2));
        if self.run_only && !self.i16_dense.is_empty() {
            self.i16_dense = Vec::new();
        }
        self.use_dict = true;
    }

    #[inline]
    pub(crate) fn should_spill(&self) -> bool {
        let n = self.values_len();
        let d = self.dict_len();
        self.use_dict
            && ((n >= 8_192 && d * 4 > n * 3)
                || (!self.i16_dense_enabled && n >= 24_576 && d * 3 > n))
    }

    pub(crate) fn spill_dict_to_plain(&mut self) {
        if !self.use_dict {
            return;
        }
        let total = self.values_len();
        self.plain_len = if self.plain.len() >= HEADROOM { HEADROOM } else { 0 };
        {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, total * 8);
            let mut wp = 0usize;
            if self.id_runs_len > 0 {
                for &(id, cnt) in &self.id_runs[..self.id_runs_len] {
                    let o = (id as usize) * 8;
                    let s = &self.dict_plain[o..o + 8];
                    let end = wp + (cnt as usize) * 8;
                    for out in dst[wp..end].chunks_exact_mut(8) {
                        out.copy_from_slice(s);
                    }
                    wp = end;
                }
            } else {
                for &id in &self.ids {
                    let o = (id as usize) * 8;
                    dst[wp..wp + 8].copy_from_slice(&self.dict_plain[o..o + 8]);
                    wp += 8;
                }
            }
        }
        self.count = total;
        self.use_dict = false;
        self.rg_runs = 0;
        self.run_only = false;
        self.emit_runs = false;
        self.table.clear();
        self.dict_plain = Vec::new();
        self.dict_plain_len = 0;
        self.ids.clear();
        self.id_runs = Vec::new();
        self.id_runs_len = 0;
        self.id_count = 0;
        self.cache_gen = self.cache_gen.wrapping_add(1);
        if self.cache_gen == 0 {
            self.cache64.fill((0, 0, 0));
            self.i16_dense.fill((0, 0));
            self.cache_gen = 1;
        }
        self.last_bits = 0;
        self.last_id = 0;
    }

    #[inline]
    pub(crate) fn dict_len(&self) -> usize {
        self.dict_plain_len / 8
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> usize {
        if self.use_dict {
            self.ids.len() * 4 + self.id_runs_len * 8 + self.dict_plain_len
        } else {
            self.plain_len.saturating_sub(HEADROOM)
        }
    }

    pub(crate) fn min_max_i64(&self) -> Option<(i64, i64)> {
        self.has_minmax.then_some((self.min_i, self.max_i))
    }

    pub(crate) fn min_max_f64(&self) -> Option<(f64, f64)> {
        self.has_minmax.then_some((self.min_f, self.max_f))
    }

    /// Exact count of IEEE-754 `NaN` values in the current row group.
    /// O(1) when no `NaN` was seen (`!self.has_nan`).
    pub(crate) fn count_nans_f64(&self) -> u64 {
        if !self.has_nan {
            return 0;
        }
        let is_nan = |bits: u64| (bits & 0x7FFF_FFFF_FFFF_FFFF) > 0x7FF0_0000_0000_0000;
        if self.use_dict {
            let mut n = 0u64;
            if self.id_runs_len > 0 {
                for &(id, cnt) in &self.id_runs[..self.id_runs_len] {
                    if is_nan(Self::dict_val(&self.dict_plain, id)) {
                        n += cnt as u64;
                    }
                }
            } else {
                for &id in &self.ids {
                    if is_nan(Self::dict_val(&self.dict_plain, id)) {
                        n += 1;
                    }
                }
            }
            n
        } else {
            let mut n = 0u64;
            for ch in self.active_body().chunks_exact(8) {
                if is_nan(u64::from_le_bytes(ch.try_into().unwrap())) {
                    n += 1;
                }
            }
            n
        }
    }

    /// Materialize decoded `i64` values for fallback `parquet-rs` writers (`int_encoding=delta` / `Always`).
    pub(crate) fn to_i64_vec(&self) -> Vec<i64> {
        if self.use_dict {
            if self.id_runs_len > 0 {
                let mut out = Vec::with_capacity(self.id_count);
                for &(id, cnt) in &self.id_runs[..self.id_runs_len] {
                    let v = Self::dict_val(&self.dict_plain, id) as i64;
                    out.resize(out.len() + cnt as usize, v);
                }
                out
            } else {
                self.ids
                    .iter()
                    .map(|&id| Self::dict_val(&self.dict_plain, id) as i64)
                    .collect()
            }
        } else {
            self.active_body()
                .chunks_exact(8)
                .map(|c| i64::from_le_bytes(c.try_into().unwrap()))
                .collect()
        }
    }

    pub(crate) fn to_f64_vec(&self) -> Vec<f64> {
        if self.use_dict {
            if self.id_runs_len > 0 {
                let mut out = Vec::with_capacity(self.id_count);
                for &(id, cnt) in &self.id_runs[..self.id_runs_len] {
                    let v = f64::from_bits(Self::dict_val(&self.dict_plain, id));
                    out.resize(out.len() + cnt as usize, v);
                }
                out
            } else {
                self.ids
                    .iter()
                    .map(|&id| f64::from_bits(Self::dict_val(&self.dict_plain, id)))
                    .collect()
            }
        } else {
            self.active_body()
                .chunks_exact(8)
                .map(|c| f64::from_le_bytes(c.try_into().unwrap()))
                .collect()
        }
    }

    pub(crate) fn clear(&mut self) {
        let n_ids = self.values_len();
        if n_ids >= 64 && self.rg_runs > 0 {
            let distinct = self.dict_plain_len / 8;
            let runs = self.rg_runs as usize;
            self.emit_runs = runs * 3 <= n_ids;
            self.run_only = self.rg_runs >= 64
                && ((runs * 4 <= n_ids && distinct * 2 >= runs)
                    || (runs * 6 <= n_ids && distinct * 5 >= runs * 2));
            if self.run_only && !self.i16_dense.is_empty() {
                self.i16_dense = Vec::new();
            }
        }
        self.rg_runs = 0;
        if self.plain.len() >= HEADROOM {
            self.plain_len = HEADROOM;
        } else {
            self.plain_len = 0;
        }
        self.count = 0;
        self.table.clear();
        self.dict_plain_len = 0;
        if self.dict_plain.len() > (2 << 20) {
            self.dict_plain.truncate(512 << 10);
            self.dict_plain.shrink_to(512 << 10);
        }
        self.ids.clear();
        self.id_runs_len = 0;
        if self.id_runs.len() > 262_144 {
            self.id_runs.truncate(65_536);
            self.id_runs.shrink_to(65_536);
        }
        self.id_count = 0;
        self.cache_gen = self.cache_gen.wrapping_add(1);
        if self.cache_gen == 0 {
            self.cache64.fill((0, 0, 0));
            self.i16_dense.fill((0, 0));
            self.cache_gen = 1;
        }
        self.last_bits = 0;
        self.last_id = 0;
        self.min_i = i64::MAX;
        self.max_i = i64::MIN;
        self.min_f = f64::INFINITY;
        self.max_f = f64::NEG_INFINITY;
        self.has_minmax = false;
        self.has_nan = false;
    }
}

/// 4-byte primitive accumulator (`i32` or `f32` bits) supporting AVX2 batch `PLAIN` writes,
/// O(1) generation-tagged dense `[base .. base + 16384)` integer lookup (44.8 years of `DATE`s),
/// and compact single-probe `HashTable<u32>` dictionary interning.
pub(crate) struct PrimCol32 {
    pub(crate) plain: Vec<u8>,
    pub(crate) plain_len: usize,
    pub(crate) count: usize,
    pub(crate) use_dict: bool,
    pub(crate) emit_runs: bool,
    rg_runs: u32,
    state: FixedState,
    table: HashTable<u32>,
    pub(crate) dict_plain: Vec<u8>,
    pub(crate) ids: Vec<u32>,
    pub(crate) id_runs: Vec<(u32, u32)>,
    id_count: usize,
    last_bits: u32,
    last_id: u32,
    dense_gen: u16,
    dense_only: bool,
    dense_base: i32,
    dense: Vec<(u16, u16)>,
    min_i: i32,
    max_i: i32,
    min_f: f32,
    max_f: f32,
    has_minmax: bool,
    has_nan: bool,
}

impl Default for PrimCol32 {
    fn default() -> Self {
        Self {
            plain: Vec::new(),
            plain_len: 0,
            count: 0,
            use_dict: false,
            emit_runs: false,
            rg_runs: 0,
            state: FixedState::with_seed(HASH_SEED),
            table: HashTable::new(),
            dict_plain: Vec::new(),
            ids: Vec::new(),
            id_runs: Vec::new(),
            id_count: 0,
            last_bits: 0,
            last_id: 0,
            dense_gen: 1,
            dense_only: false,
            dense_base: 0,
            dense: Vec::new(),
            min_i: i32::MAX,
            max_i: i32::MIN,
            min_f: f32::INFINITY,
            max_f: f32::NEG_INFINITY,
            has_minmax: false,
            has_nan: false,
        }
    }
}

impl PrimCol32 {
    #[inline(always)]
    pub(crate) fn active_plain_mut(&mut self) -> &mut [u8] {
        plain_active_slice_mut(&mut self.plain, &mut self.plain_len)
    }

    #[inline(always)]
    fn active_body(&self) -> &[u8] {
        let end = self.plain_len.min(self.plain.len());
        if end > HEADROOM {
            &self.plain[HEADROOM..end]
        } else {
            &[]
        }
    }
    #[inline(always)]
    fn dict_val(dict_plain: &[u8], id: u32) -> u32 {
        let o = (id as usize) * 4;
        u32::from_le_bytes(dict_plain[o..o + 4].try_into().unwrap())
    }

    #[inline(always)]
    pub(crate) fn values_len(&self) -> usize {
        if !self.id_runs.is_empty() {
            self.id_count
        } else {
            self.ids.len()
        }
    }

    #[inline(always)]
    pub(crate) fn dict_ids(&self) -> DictIds<'_> {
        if !self.id_runs.is_empty() {
            DictIds::Runs {
                runs: &self.id_runs,
                len: self.id_count,
            }
        } else {
            DictIds::Slice(&self.ids)
        }
    }

    #[inline(always)]
    pub(crate) fn reserve_ids(&mut self, n: usize) {
        if (self.emit_runs && self.ids.is_empty()) || !self.id_runs.is_empty() {
            self.id_runs.reserve((n >> 3).max(1));
        } else {
            self.ids.reserve(n + 16);
        }
    }

    #[inline(always)]
    fn append_id_run(&mut self, id: u32, run: usize) -> usize {
        if (self.emit_runs && self.ids.is_empty()) || !self.id_runs.is_empty() {
            self.id_count += run;
            if let Some(last) = self.id_runs.last_mut() {
                if last.0 == id {
                    last.1 += run as u32;
                    return 0;
                }
            }
            self.id_runs.push((id, run as u32));
            8
        } else {
            if run == 1 {
                self.ids.push(id);
            } else if run <= 16 {
                let len = self.ids.len();
                self.ids.extend_from_slice(&[id; 16]);
                self.ids.truncate(len + run);
            } else {
                self.ids.resize(self.ids.len() + run, id);
            }
            4 * run
        }
    }

    #[cold]
    #[inline(never)]
    fn backfill_table_from_dense(&mut self) {
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let n = self.dict_plain.len() / 4;
        let state = &self.state;
        let dp = &self.dict_plain;
        for idx in 0..n {
            let id = idx as u32;
            let bits = Self::dict_val(dp, id);
            let h = hash_u32(state, bits);
            self.table
                .insert_unique(h, id, |&eid| hash_u32(state, Self::dict_val(dp, eid)));
        }
        self.dense_only = false;
    }

    #[inline(always)]
    fn push_i32_dict_fast(&mut self, v: i32, run: usize) -> usize {
        let bits = v as u32;
        if !self.dict_plain.is_empty() {
            if self.last_bits == bits {
                return self.append_id_run(self.last_id, run);
            }
            self.rg_runs = self.rg_runs.saturating_add(1);
            if !self.dense.is_empty() {
                let idx = (v as i64).wrapping_sub(self.dense_base as i64) as u64;
                if idx < DENSE_SLOTS as u64 {
                    let slot = idx as usize;
                    let (g, id16) = self.dense[slot];
                    if g == self.dense_gen {
                        let id = id16 as u32;
                        self.last_bits = bits;
                        self.last_id = id;
                        return self.append_id_run(id, run);
                    }
                    let next_id = self.dict_plain.len() / 4;
                    if self.dense_only && next_id < 65_535 {
                        let id = next_id as u32;
                        self.dense[slot] = (self.dense_gen, id as u16);
                        self.dict_plain.extend_from_slice(&v.to_le_bytes());
                        if v < self.min_i {
                            self.min_i = v;
                        }
                        if v > self.max_i {
                            self.max_i = v;
                        }
                        self.last_bits = bits;
                        self.last_id = id;
                        return 4 + self.append_id_run(id, run);
                    }
                }
            }
        } else {
            self.rg_runs = self.rg_runs.saturating_add(1);
        }
        self.lookup_or_insert_i32(v, run)
    }

    #[inline(never)]
    fn lookup_or_insert_i32(&mut self, v: i32, run: usize) -> usize {
        let bits = v as u32;
        if self.dict_plain.is_empty() {
            if self.dense.is_empty() {
                self.dense = vec![(0u16, 0u16); DENSE_SLOTS];
            }
            self.dense_base = v.saturating_sub(4096);
            self.dense_only = true;
            let idx = (v as i64).wrapping_sub(self.dense_base as i64) as u64;
            if idx < DENSE_SLOTS as u64 {
                self.dense[idx as usize] = (self.dense_gen, 0);
                self.dict_plain.extend_from_slice(&v.to_le_bytes());
                self.min_i = v;
                self.max_i = v;
                self.has_minmax = true;
                self.last_bits = bits;
                self.last_id = 0;
                return 4 + self.append_id_run(0, run);
            }
            self.dense_only = false;
        } else if self.dense_only {
            self.backfill_table_from_dense();
        }
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let h = hash_u32(&self.state, bits);
        let next_id = (self.dict_plain.len() / 4) as u32;
        let found = {
            let state = &self.state;
            let dp = &self.dict_plain;
            match self.table.entry(
                h,
                |&id| Self::dict_val(dp, id) == bits,
                |&id| hash_u32(state, Self::dict_val(dp, id)),
            ) {
                Entry::Occupied(o) => Some(*o.get()),
                Entry::Vacant(vac) => {
                    vac.insert(next_id);
                    None
                }
            }
        };
        if let Some(id) = found {
            self.last_bits = bits;
            self.last_id = id;
            return self.append_id_run(id, run);
        }
        let id = next_id;
        self.dict_plain.extend_from_slice(&v.to_le_bytes());
        if !self.has_minmax {
            self.min_i = v;
            self.max_i = v;
            self.has_minmax = true;
        } else {
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
        }
        if !self.dense.is_empty() && id < 65_535 {
            let idx = (v as i64).wrapping_sub(self.dense_base as i64) as u64;
            if idx < DENSE_SLOTS as u64 {
                self.dense[idx as usize] = (self.dense_gen, id as u16);
            }
        }
        self.last_bits = bits;
        self.last_id = id;
        4 + self.append_id_run(id, run)
    }

    #[inline(never)]
    fn lookup_or_insert_f32(&mut self, v: f32, bits: u32, run: usize) -> usize {
        self.rg_runs = self.rg_runs.saturating_add(1);
        if self.dense_only {
            self.backfill_table_from_dense();
        }
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let h = hash_u32(&self.state, bits);
        let next_id = (self.dict_plain.len() / 4) as u32;
        let found = {
            let state = &self.state;
            let dp = &self.dict_plain;
            match self.table.entry(
                h,
                |&id| Self::dict_val(dp, id) == bits,
                |&id| hash_u32(state, Self::dict_val(dp, id)),
            ) {
                Entry::Occupied(o) => Some(*o.get()),
                Entry::Vacant(vac) => {
                    vac.insert(next_id);
                    None
                }
            }
        };
        if let Some(id) = found {
            self.last_bits = bits;
            self.last_id = id;
            return self.append_id_run(id, run);
        }
        let id = next_id;
        self.dict_plain.extend_from_slice(&bits.to_le_bytes());
        if !v.is_nan() {
            if !self.has_minmax {
                self.min_f = v;
                self.max_f = v;
                self.has_minmax = true;
            } else {
                if v < self.min_f {
                    self.min_f = v;
                }
                if v > self.max_f {
                    self.max_f = v;
                }
            }
        } else {
            self.has_nan = true;
        }
        self.last_bits = bits;
        self.last_id = id;
        4 + self.append_id_run(id, run)
    }

    #[inline(always)]
    pub(crate) fn push_i32(&mut self, v: i32) -> usize {
        if !self.use_dict {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, 4);
            dst.copy_from_slice(&v.to_le_bytes());
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
            self.has_minmax = true;
            self.count += 1;
            4
        } else {
            self.push_i32_dict_fast(v, 1)
        }
    }

    #[inline(always)]
    pub(crate) fn push_i32_repeat(&mut self, v: i32, run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        if !self.use_dict {
            let byte_len = run * 4;
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            let le = v.to_le_bytes();
            for out in dst.chunks_exact_mut(4) {
                out.copy_from_slice(&le);
            }
            if v < self.min_i {
                self.min_i = v;
            }
            if v > self.max_i {
                self.max_i = v;
            }
            self.has_minmax = true;
            self.count += run;
            byte_len
        } else {
            self.push_i32_dict_fast(v, run)
        }
    }

    #[inline(never)]
    pub(crate) fn push_i32_from_i64_tail_runs(
        &mut self,
        vals: &[i64],
        runs: &[(u16, u16)],
        total_rows: usize,
    ) -> usize {
        if self.use_dict {
            self.reserve_ids(total_rows);
            let mut added = 0usize;
            for &(k16, run16) in runs {
                added += self.push_i32_dict_fast(vals[k16 as usize] as i32, run16 as usize);
            }
            added
        } else {
            let byte_len = total_rows * 4;
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            let mut min_v = self.min_i;
            let mut max_v = self.max_i;
            let mut wp = 0usize;
            for &(k16, run16) in runs {
                let v = vals[k16 as usize] as i32;
                let run = run16 as usize;
                if v < min_v {
                    min_v = v;
                }
                if v > max_v {
                    max_v = v;
                }
                let le = v.to_le_bytes();
                let end = wp + run * 4;
                for out in dst[wp..end].chunks_exact_mut(4) {
                    out.copy_from_slice(&le);
                }
                wp = end;
            }
            self.min_i = min_v;
            self.max_i = max_v;
            self.has_minmax = true;
            self.count += total_rows;
            byte_len
        }
    }

    #[inline(always)]
    fn f32_bits_to_ord_i32(bits: u32) -> i32 {
        let s = bits as i32;
        let mask = ((s >> 31) as u32) >> 1;
        s ^ (mask as i32)
    }

    #[inline(always)]
    fn ord_i32_to_f32(ord: i32) -> f32 {
        let mask = ((ord >> 31) as u32) >> 1;
        f32::from_bits((ord as u32) ^ mask)
    }

    #[inline(never)]
    fn push_i32_batch_dict(&mut self, vals: &[i32]) -> usize {
        self.reserve_ids(vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < vals.len() {
            let v = vals[idx];
            let mut run = 1usize;
            while idx + run < vals.len() && vals[idx + run] == v {
                run += 1;
            }
            added += self.push_i32_dict_fast(v, run);
            idx += run;
        }
        added
    }

    #[inline]
    pub(crate) fn push_i32_batch(&mut self, vals: &[i32]) -> usize {
        if vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_i32_batch_dict(vals);
        }
        let (mut min0, mut min1, mut min2, mut min3) =
            (self.min_i, self.min_i, self.min_i, self.min_i);
        let (mut max0, mut max1, mut max2, mut max3) =
            (self.max_i, self.max_i, self.max_i, self.max_i);
        let mut chunks4 = vals.chunks_exact(4);
        for c in &mut chunks4 {
            let (v0, v1, v2, v3) = (c[0], c[1], c[2], c[3]);
            if v0 < min0 { min0 = v0; }
            if v0 > max0 { max0 = v0; }
            if v1 < min1 { min1 = v1; }
            if v1 > max1 { max1 = v1; }
            if v2 < min2 { min2 = v2; }
            if v2 > max2 { max2 = v2; }
            if v3 < min3 { min3 = v3; }
            if v3 > max3 { max3 = v3; }
        }
        let mut min_v = min0.min(min1).min(min2.min(min3));
        let mut max_v = max0.max(max1).max(max2.max(max3));
        for &v in chunks4.remainder() {
            if v < min_v { min_v = v; }
            if v > max_v { max_v = v; }
        }
        self.min_i = min_v;
        self.max_i = max_v;
        self.has_minmax = true;
        let byte_len = vals.len() * 4;
        let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
        for (&v, out) in vals.iter().zip(dst.chunks_exact_mut(4)) {
            out.copy_from_slice(&v.to_le_bytes());
        }
        self.count += vals.len();
        byte_len
    }

    #[inline(never)]
    fn push_i32_from_i64_batch_dict(&mut self, vals: &[i64]) -> usize {
        self.reserve_ids(vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < vals.len() {
            let v = vals[idx] as i32;
            let mut run = 1usize;
            while idx + run < vals.len() && (vals[idx + run] as i32) == v {
                run += 1;
            }
            added += self.push_i32_dict_fast(v, run);
            idx += run;
        }
        added
    }

    #[inline]
    pub(crate) fn push_i32_from_i64_batch(&mut self, vals: &[i64]) -> usize {
        if vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_i32_from_i64_batch_dict(vals);
        }
        let (mut min0, mut min1, mut min2, mut min3) =
            (self.min_i, self.min_i, self.min_i, self.min_i);
        let (mut max0, mut max1, mut max2, mut max3) =
            (self.max_i, self.max_i, self.max_i, self.max_i);
        let mut chunks4 = vals.chunks_exact(4);
        for c in &mut chunks4 {
            let (v0, v1, v2, v3) = (c[0] as i32, c[1] as i32, c[2] as i32, c[3] as i32);
            if v0 < min0 { min0 = v0; }
            if v0 > max0 { max0 = v0; }
            if v1 < min1 { min1 = v1; }
            if v1 > max1 { max1 = v1; }
            if v2 < min2 { min2 = v2; }
            if v2 > max2 { max2 = v2; }
            if v3 < min3 { min3 = v3; }
            if v3 > max3 { max3 = v3; }
        }
        let mut min_v = min0.min(min1).min(min2.min(min3));
        let mut max_v = max0.max(max1).max(max2.max(max3));
        for &x in chunks4.remainder() {
            let v = x as i32;
            if v < min_v { min_v = v; }
            if v > max_v { max_v = v; }
        }
        self.min_i = min_v;
        self.max_i = max_v;
        self.has_minmax = true;
        let byte_len = vals.len() * 4;
        let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
        for (&x, out) in vals.iter().zip(dst.chunks_exact_mut(4)) {
            out.copy_from_slice(&(x as i32).to_le_bytes());
        }
        self.count += vals.len();
        byte_len
    }

    #[inline(always)]
    pub(crate) fn push_f32(&mut self, v: f32) -> usize {
        let bits = v.to_bits();
        if !self.use_dict {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, 4);
            dst.copy_from_slice(&bits.to_le_bytes());
            if !v.is_nan() {
                if !self.has_minmax {
                    self.min_f = v;
                    self.max_f = v;
                    self.has_minmax = true;
                } else {
                    if v < self.min_f {
                        self.min_f = v;
                    }
                    if v > self.max_f {
                        self.max_f = v;
                    }
                }
            } else {
                self.has_nan = true;
            }
            self.count += 1;
            4
        } else {
            if !self.dict_plain.is_empty() && self.last_bits == bits {
                return self.append_id_run(self.last_id, 1);
            }
            self.lookup_or_insert_f32(v, bits, 1)
        }
    }

    #[inline(always)]
    pub(crate) fn push_f32_repeat(&mut self, v: f32, run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        let bits = v.to_bits();
        if !self.use_dict {
            let byte_len = run * 4;
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            let le = bits.to_le_bytes();
            for out in dst.chunks_exact_mut(4) {
                out.copy_from_slice(&le);
            }
            if !v.is_nan() {
                if !self.has_minmax {
                    self.min_f = v;
                    self.max_f = v;
                    self.has_minmax = true;
                } else {
                    if v < self.min_f {
                        self.min_f = v;
                    }
                    if v > self.max_f {
                        self.max_f = v;
                    }
                }
            } else {
                self.has_nan = true;
            }
            self.count += run;
            byte_len
        } else {
            if !self.dict_plain.is_empty() && self.last_bits == bits {
                return self.append_id_run(self.last_id, run);
            }
            self.lookup_or_insert_f32(v, bits, run)
        }
    }

    #[inline(never)]
    pub(crate) fn push_f32_bits_from_i64_tail_runs(
        &mut self,
        vals: &[i64],
        runs: &[(u16, u16)],
        total_rows: usize,
    ) -> usize {
        if self.use_dict {
            self.reserve_ids(total_rows);
            let mut added = 0usize;
            for &(k16, run16) in runs {
                let bits = vals[k16 as usize] as u32;
                let run = run16 as usize;
                if !self.dict_plain.is_empty() && self.last_bits == bits {
                    added += self.append_id_run(self.last_id, run);
                } else {
                    added += self.lookup_or_insert_f32(f32::from_bits(bits), bits, run);
                }
            }
            added
        } else {
            let mut added = 0usize;
            for &(k16, run16) in runs {
                let v = f32::from_bits(vals[k16 as usize] as u32);
                added += self.push_f32_repeat(v, run16 as usize);
            }
            added
        }
    }

    #[inline(never)]
    fn push_f32_batch_dict(&mut self, vals: &[f32]) -> usize {
        self.reserve_ids(vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < vals.len() {
            let v = vals[idx];
            let bits = v.to_bits();
            let mut run = 1usize;
            while idx + run < vals.len() && vals[idx + run].to_bits() == bits {
                run += 1;
            }
            if !self.dict_plain.is_empty() && self.last_bits == bits {
                added += self.append_id_run(self.last_id, run);
            } else {
                added += self.lookup_or_insert_f32(v, bits, run);
            }
            idx += run;
        }
        added
    }

    #[inline]
    pub(crate) fn push_f32_batch(&mut self, vals: &[f32]) -> usize {
        if vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_f32_batch_dict(vals);
        }
        let byte_len = vals.len() * 4;
        let mut min_ord = if self.has_minmax {
            Self::f32_bits_to_ord_i32(self.min_f.to_bits())
        } else {
            i32::MAX
        };
        let mut max_ord = if self.has_minmax {
            Self::f32_bits_to_ord_i32(self.max_f.to_bits())
        } else {
            i32::MIN
        };
        let mut any_nan = 0u32;
        {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            for (&v, out) in vals.iter().zip(dst.chunks_exact_mut(4)) {
                let bits = v.to_bits();
                out.copy_from_slice(&bits.to_le_bytes());
                any_nan |= ((bits & 0x7FFF_FFFF) > 0x7F80_0000) as u32;
                let ord = Self::f32_bits_to_ord_i32(bits);
                if ord < min_ord {
                    min_ord = ord;
                }
                if ord > max_ord {
                    max_ord = ord;
                }
            }
        }
        if any_nan == 0 {
            self.min_f = Self::ord_i32_to_f32(min_ord);
            self.max_f = Self::ord_i32_to_f32(max_ord);
            self.has_minmax = true;
        } else {
            self.has_nan = true;
            for &v in vals {
                if !v.is_nan() {
                    if !self.has_minmax {
                        self.min_f = v;
                        self.max_f = v;
                        self.has_minmax = true;
                    } else {
                        if v < self.min_f {
                            self.min_f = v;
                        }
                        if v > self.max_f {
                            self.max_f = v;
                        }
                    }
                }
            }
        }
        self.count += vals.len();
        byte_len
    }

    #[inline(never)]
    fn push_f32_bits_from_i64_batch_dict(&mut self, raw_vals: &[i64]) -> usize {
        self.reserve_ids(raw_vals.len());
        let mut added = 0usize;
        let mut idx = 0usize;
        while idx < raw_vals.len() {
            let bits = raw_vals[idx] as u32;
            let mut run = 1usize;
            while idx + run < raw_vals.len() && (raw_vals[idx + run] as u32) == bits {
                run += 1;
            }
            if !self.dict_plain.is_empty() && self.last_bits == bits {
                added += self.append_id_run(self.last_id, run);
            } else {
                added += self.lookup_or_insert_f32(f32::from_bits(bits), bits, run);
            }
            idx += run;
        }
        added
    }

    #[inline]
    pub(crate) fn push_f32_bits_from_i64_batch(&mut self, raw_vals: &[i64]) -> usize {
        if raw_vals.is_empty() {
            return 0;
        }
        if self.use_dict {
            return self.push_f32_bits_from_i64_batch_dict(raw_vals);
        }
        let byte_len = raw_vals.len() * 4;
        let mut min_ord = if self.has_minmax {
            Self::f32_bits_to_ord_i32(self.min_f.to_bits())
        } else {
            i32::MAX
        };
        let mut max_ord = if self.has_minmax {
            Self::f32_bits_to_ord_i32(self.max_f.to_bits())
        } else {
            i32::MIN
        };
        let mut any_nan = 0u32;
        {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, byte_len);
            for (&b, out) in raw_vals.iter().zip(dst.chunks_exact_mut(4)) {
                let bits = b as u32;
                out.copy_from_slice(&bits.to_le_bytes());
                any_nan |= ((bits & 0x7FFF_FFFF) > 0x7F80_0000) as u32;
                let ord = Self::f32_bits_to_ord_i32(bits);
                if ord < min_ord {
                    min_ord = ord;
                }
                if ord > max_ord {
                    max_ord = ord;
                }
            }
        }
        if any_nan == 0 {
            self.min_f = Self::ord_i32_to_f32(min_ord);
            self.max_f = Self::ord_i32_to_f32(max_ord);
            self.has_minmax = true;
        } else {
            self.has_nan = true;
            for &b in raw_vals {
                let v = f32::from_bits(b as u32);
                if !v.is_nan() {
                    if !self.has_minmax {
                        self.min_f = v;
                        self.max_f = v;
                        self.has_minmax = true;
                    } else {
                        if v < self.min_f {
                            self.min_f = v;
                        }
                        if v > self.max_f {
                            self.max_f = v;
                        }
                    }
                }
            }
        }
        self.count += raw_vals.len();
        byte_len
    }

    pub(crate) fn wants_dict(&self) -> bool {
        let body = self.active_body();
        if body.is_empty() {
            return true;
        }
        let limit = self.count / 5;
        let state = FixedState::with_seed(HASH_SEED);
        let mut seen: HashTable<u32> = HashTable::with_capacity(limit.min(1 << 16) + 1);
        for chunk in body.chunks_exact(4) {
            let v = u32::from_le_bytes(chunk.try_into().unwrap());
            let h = hash_u32(&state, v);
            if seen.find(h, |&x| x == v).is_none() {
                seen.insert_unique(h, v, |&x| hash_u32(&state, x));
                if seen.len() > limit {
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn populate_dict_from_plain(&mut self) {
        self.table.clear();
        self.dict_plain.clear();
        self.ids.clear();
        self.id_runs.clear();
        self.id_count = 0;
        self.rg_runs = 0;
        self.emit_runs = false;
        self.dense_only = false;
        self.ids.reserve(self.count);
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let active_end = self.plain_len.min(self.plain.len());
        let body = if active_end > HEADROOM {
            &self.plain[HEADROOM..active_end]
        } else {
            &[]
        };
        for chunk in body.chunks_exact(4) {
            let bits = u32::from_le_bytes(chunk.try_into().unwrap());
            if !self.dict_plain.is_empty() && self.last_bits == bits {
                self.ids.push(self.last_id);
                continue;
            }
            self.rg_runs = self.rg_runs.saturating_add(1);
            let h = hash_u32(&self.state, bits);
            let next_id = (self.dict_plain.len() / 4) as u32;
            let found = {
                let state = &self.state;
                let dp = &self.dict_plain;
                match self.table.entry(
                    h,
                    |&id| Self::dict_val(dp, id) == bits,
                    |&id| hash_u32(state, Self::dict_val(dp, id)),
                ) {
                    Entry::Occupied(o) => Some(*o.get()),
                    Entry::Vacant(vac) => {
                        vac.insert(next_id);
                        None
                    }
                }
            };
            if let Some(id) = found {
                self.last_bits = bits;
                self.last_id = id;
                self.ids.push(id);
            } else {
                self.dict_plain.extend_from_slice(chunk);
                self.last_bits = bits;
                self.last_id = next_id;
                self.ids.push(next_id);
            }
        }
        let n_ids = self.values_len();
        let runs = self.rg_runs as usize;
        self.emit_runs = n_ids >= 64 && runs * 3 <= n_ids;
        self.use_dict = true;
        self.plain = Vec::new();
        self.plain_len = 0;
    }

    #[inline]
    pub(crate) fn should_spill(&self) -> bool {
        let n = self.values_len();
        let d = self.dict_len();
        self.use_dict && ((n >= 8_192 && d * 4 > n * 3) || (n >= 24_576 && d * 3 > n))
    }

    pub(crate) fn spill_dict_to_plain(&mut self) {
        if !self.use_dict {
            return;
        }
        let total = self.values_len();
        self.plain_len = if self.plain.len() >= HEADROOM { HEADROOM } else { 0 };
        {
            let dst = reserve_plain_slice(&mut self.plain, &mut self.plain_len, total * 4);
            let mut wp = 0usize;
            if !self.id_runs.is_empty() {
                for &(id, cnt) in &self.id_runs {
                    let o = (id as usize) * 4;
                    let s = &self.dict_plain[o..o + 4];
                    let end = wp + (cnt as usize) * 4;
                    for out in dst[wp..end].chunks_exact_mut(4) {
                        out.copy_from_slice(s);
                    }
                    wp = end;
                }
            } else {
                for &id in &self.ids {
                    let o = (id as usize) * 4;
                    dst[wp..wp + 4].copy_from_slice(&self.dict_plain[o..o + 4]);
                    wp += 4;
                }
            }
        }
        self.count = total;
        self.use_dict = false;
        self.rg_runs = 0;
        self.emit_runs = false;
        self.table.clear();
        self.dict_plain.clear();
        self.ids.clear();
        self.id_runs.clear();
        self.id_count = 0;
        self.dense_only = false;
        self.dense_gen = self.dense_gen.wrapping_add(1);
        if self.dense_gen == 0 {
            self.dense.fill((0, 0));
            self.dense_gen = 1;
        }
        self.last_bits = 0;
        self.last_id = 0;
    }

    #[inline]
    pub(crate) fn dict_len(&self) -> usize {
        self.dict_plain.len() / 4
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> usize {
        if self.use_dict {
            self.ids.len() * 4 + self.id_runs.len() * 8 + self.dict_plain.len()
        } else {
            self.plain_len.saturating_sub(HEADROOM)
        }
    }

    pub(crate) fn min_max_i32(&self) -> Option<(i32, i32)> {
        self.has_minmax.then_some((self.min_i, self.max_i))
    }

    pub(crate) fn min_max_f32(&self) -> Option<(f32, f32)> {
        self.has_minmax.then_some((self.min_f, self.max_f))
    }

    /// Exact count of IEEE-754 `NaN` values in the current row group.
    /// O(1) when no `NaN` was seen (`!self.has_nan`).
    pub(crate) fn count_nans_f32(&self) -> u64 {
        if !self.has_nan {
            return 0;
        }
        let is_nan = |bits: u32| (bits & 0x7FFF_FFFF) > 0x7F80_0000;
        if self.use_dict {
            let mut n = 0u64;
            if !self.id_runs.is_empty() {
                for &(id, cnt) in &self.id_runs {
                    if is_nan(Self::dict_val(&self.dict_plain, id)) {
                        n += cnt as u64;
                    }
                }
            } else {
                for &id in &self.ids {
                    if is_nan(Self::dict_val(&self.dict_plain, id)) {
                        n += 1;
                    }
                }
            }
            n
        } else {
            let mut n = 0u64;
            for ch in self.active_body().chunks_exact(4) {
                if is_nan(u32::from_le_bytes(ch.try_into().unwrap())) {
                    n += 1;
                }
            }
            n
        }
    }

    pub(crate) fn to_i32_vec(&self) -> Vec<i32> {
        if self.use_dict {
            if !self.id_runs.is_empty() {
                let mut out = Vec::with_capacity(self.id_count);
                for &(id, cnt) in &self.id_runs {
                    let v = Self::dict_val(&self.dict_plain, id) as i32;
                    out.resize(out.len() + cnt as usize, v);
                }
                out
            } else {
                self.ids
                    .iter()
                    .map(|&id| Self::dict_val(&self.dict_plain, id) as i32)
                    .collect()
            }
        } else {
            self.active_body()
                .chunks_exact(4)
                .map(|c| i32::from_le_bytes(c.try_into().unwrap()))
                .collect()
        }
    }

    pub(crate) fn to_f32_vec(&self) -> Vec<f32> {
        if self.use_dict {
            if !self.id_runs.is_empty() {
                let mut out = Vec::with_capacity(self.id_count);
                for &(id, cnt) in &self.id_runs {
                    let v = f32::from_bits(Self::dict_val(&self.dict_plain, id));
                    out.resize(out.len() + cnt as usize, v);
                }
                out
            } else {
                self.ids
                    .iter()
                    .map(|&id| f32::from_bits(Self::dict_val(&self.dict_plain, id)))
                    .collect()
            }
        } else {
            self.active_body()
                .chunks_exact(4)
                .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
                .collect()
        }
    }

    pub(crate) fn clear(&mut self) {
        let n_ids = self.values_len();
        if n_ids >= 64 && self.rg_runs > 0 {
            let runs = self.rg_runs as usize;
            self.emit_runs = runs * 3 <= n_ids;
        }
        self.rg_runs = 0;
        if self.plain.len() >= HEADROOM {
            self.plain_len = HEADROOM;
        } else {
            self.plain_len = 0;
        }
        self.count = 0;
        self.table.clear();
        self.dict_plain.clear();
        self.ids.clear();
        self.id_runs.clear();
        self.id_count = 0;
        self.dense_only = false;
        self.dense_gen = self.dense_gen.wrapping_add(1);
        if self.dense_gen == 0 {
            self.dense.fill((0, 0));
            self.dense_gen = 1;
        }
        self.last_bits = 0;
        self.last_id = 0;
        self.min_i = i32::MAX;
        self.max_i = i32::MIN;
        self.min_f = f32::INFINITY;
        self.max_f = f32::NEG_INFINITY;
        self.has_minmax = false;
        self.has_nan = false;
    }
}

/// Fixed-length big-endian signed two's-complement decimal accumulator (`1..=16` bytes).
pub(crate) struct FixedDecCol {
    pub(crate) plain: Vec<u8>,
    pub(crate) len: usize,
    pub(crate) count: usize,
    pub(crate) use_dict: bool,
    state: FixedState,
    table: HashTable<u32>,
    pub(crate) dict_plain: Vec<u8>,
    pub(crate) ids: Vec<u32>,
    last_val: i128,
    last_id: u32,
    min_v: i128,
    max_v: i128,
    has_minmax: bool,
}

impl FixedDecCol {
    pub(crate) fn new(len: usize) -> Self {
        Self {
            plain: Vec::new(),
            len,
            count: 0,
            use_dict: false,
            state: FixedState::with_seed(HASH_SEED),
            table: HashTable::new(),
            dict_plain: Vec::new(),
            ids: Vec::new(),
            last_val: 0,
            last_id: 0,
            min_v: i128::MAX,
            max_v: i128::MIN,
            has_minmax: false,
        }
    }

    #[inline(always)]
    pub(crate) fn active_plain_mut(&mut self) -> &mut [u8] {
        ensure_headroom(&mut self.plain);
        &mut self.plain[..]
    }

    #[inline(always)]
    pub(crate) fn reserve_ids(&mut self, n: usize) {
        self.ids.reserve(n);
    }

    #[inline(always)]
    fn dict_slice(dict_plain: &[u8], len: usize, id: u32) -> &[u8] {
        let o = (id as usize) * len;
        &dict_plain[o..o + len]
    }

    #[inline(always)]
    fn append_id_run(&mut self, id: u32, run: usize) {
        if run == 1 {
            self.ids.push(id);
        } else {
            self.ids.resize(self.ids.len() + run, id);
        }
    }

    #[inline(never)]
    fn lookup_or_insert_i128(&mut self, x: i128, run: usize) -> usize {
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let be = x.to_be_bytes();
        let len = self.len;
        let slice = &be[16 - len..];
        let h = hash_bytes(&self.state, slice);
        let next_id = (self.dict_plain.len() / len) as u32;
        let found = {
            let state = &self.state;
            let dp = &self.dict_plain;
            match self.table.entry(
                h,
                |&id| eq_bytes_fast(Self::dict_slice(dp, len, id), slice),
                |&id| hash_bytes(state, Self::dict_slice(dp, len, id)),
            ) {
                Entry::Occupied(o) => Some(*o.get()),
                Entry::Vacant(vac) => {
                    vac.insert(next_id);
                    None
                }
            }
        };
        if let Some(id) = found {
            self.last_val = x;
            self.last_id = id;
            self.append_id_run(id, run);
            return 4 * run;
        }
        let id = next_id;
        self.dict_plain.extend_from_slice(slice);
        if !self.has_minmax {
            self.min_v = x;
            self.max_v = x;
            self.has_minmax = true;
        } else {
            if x < self.min_v {
                self.min_v = x;
            }
            if x > self.max_v {
                self.max_v = x;
            }
        }
        self.last_val = x;
        self.last_id = id;
        self.append_id_run(id, run);
        (4 + len) + 4 * (run - 1)
    }

    #[inline(always)]
    pub(crate) fn push_i128(&mut self, x: i128) -> usize {
        if !self.use_dict {
            ensure_headroom(&mut self.plain);
            let be = x.to_be_bytes();
            let slice = &be[16 - self.len..];
            self.plain.extend_from_slice(slice);
            if !self.has_minmax {
                self.min_v = x;
                self.max_v = x;
                self.has_minmax = true;
            } else {
                if x < self.min_v {
                    self.min_v = x;
                }
                if x > self.max_v {
                    self.max_v = x;
                }
            }
            self.count += 1;
            self.len
        } else {
            if !self.dict_plain.is_empty() && self.last_val == x {
                self.ids.push(self.last_id);
                return 4;
            }
            self.lookup_or_insert_i128(x, 1)
        }
    }

    #[inline(always)]
    pub(crate) fn push_i128_repeat(&mut self, x: i128, run: usize) -> usize {
        if run == 0 {
            return 0;
        }
        if !self.use_dict {
            ensure_headroom(&mut self.plain);
            let be = x.to_be_bytes();
            let slice = &be[16 - self.len..];
            self.plain.reserve(run * self.len);
            for _ in 0..run {
                self.plain.extend_from_slice(slice);
            }
            if !self.has_minmax {
                self.min_v = x;
                self.max_v = x;
                self.has_minmax = true;
            } else {
                if x < self.min_v {
                    self.min_v = x;
                }
                if x > self.max_v {
                    self.max_v = x;
                }
            }
            self.count += run;
            self.len * run
        } else {
            if !self.dict_plain.is_empty() && self.last_val == x {
                self.append_id_run(self.last_id, run);
                return 4 * run;
            }
            self.lookup_or_insert_i128(x, run)
        }
    }

    pub(crate) fn wants_dict(&self) -> bool {
        let data = self.plain.get(HEADROOM..).unwrap_or(&[]);
        if data.is_empty() {
            return true;
        }
        let limit = self.count / 5;
        let state = FixedState::with_seed(HASH_SEED);
        let mut seen: HashTable<u32> = HashTable::with_capacity(limit.min(1 << 16) + 1);
        let len = self.len;
        for (idx, chunk) in data.chunks_exact(len).enumerate() {
            let h = hash_bytes(&state, chunk);
            if seen
                .find(h, |&i| &data[(i as usize) * len..((i as usize) + 1) * len] == chunk)
                .is_none()
            {
                seen.insert_unique(h, idx as u32, |&i| {
                    hash_bytes(&state, &data[(i as usize) * len..((i as usize) + 1) * len])
                });
                if seen.len() > limit {
                    return false;
                }
            }
        }
        true
    }

    pub(crate) fn populate_dict_from_plain(&mut self) {
        self.table.clear();
        self.dict_plain.clear();
        self.ids.clear();
        self.ids.reserve(self.count);
        if self.table.capacity() == 0 {
            self.table.reserve(8192, |_| 0);
        }
        let len = self.len;
        let data = self.plain.get(HEADROOM..).unwrap_or(&[]);
        for chunk in data.chunks_exact(len) {
            let h = hash_bytes(&self.state, chunk);
            let next_id = (self.dict_plain.len() / len) as u32;
            let found = {
                let state = &self.state;
                let dp = &self.dict_plain;
                match self.table.entry(
                    h,
                    |&id| Self::dict_slice(dp, len, id) == chunk,
                    |&id| hash_bytes(state, Self::dict_slice(dp, len, id)),
                ) {
                    Entry::Occupied(o) => Some(*o.get()),
                    Entry::Vacant(vac) => {
                        vac.insert(next_id);
                        None
                    }
                }
            };
            if let Some(id) = found {
                self.ids.push(id);
            } else {
                self.dict_plain.extend_from_slice(chunk);
                self.ids.push(next_id);
            }
        }
        if !self.dict_plain.is_empty() {
            let first = &self.dict_plain[..len];
            let fill = if (first[0] & 0x80) != 0 { 0xFFu8 } else { 0u8 };
            let mut be = [fill; 16];
            be[16 - len..].copy_from_slice(first);
            self.last_val = i128::from_be_bytes(be);
            self.last_id = 0;
        }
        self.use_dict = true;
        self.plain = Vec::new();
    }

    #[inline]
    pub(crate) fn should_spill(&self) -> bool {
        self.use_dict
            && ((self.ids.len() >= 2048 && self.dict_plain.len() >= (1 << 20))
                || self.ids.len() >= 16_384)
            && self.dict_len() * 3 > self.ids.len()
    }

    pub(crate) fn spill_dict_to_plain(&mut self) {
        if !self.use_dict {
            return;
        }
        self.plain.clear();
        ensure_headroom(&mut self.plain);
        let len = self.len;
        self.plain.reserve(self.ids.len() * len);
        for &id in &self.ids {
            let o = (id as usize) * len;
            self.plain.extend_from_slice(&self.dict_plain[o..o + len]);
        }
        self.count = self.ids.len();
        self.use_dict = false;
        self.table.clear();
        self.dict_plain.clear();
        self.ids.clear();
        self.last_val = 0;
        self.last_id = 0;
    }

    #[inline]
    pub(crate) fn dict_len(&self) -> usize {
        self.dict_plain.len() / self.len
    }

    #[inline]
    pub(crate) fn resident_bytes(&self) -> usize {
        if self.use_dict {
            self.ids.len() * 4 + self.dict_plain.len()
        } else {
            self.plain.len().saturating_sub(HEADROOM)
        }
    }

    pub(crate) fn min_max_be(&self) -> Option<([u8; 16], [u8; 16])> {
        self.has_minmax
            .then_some((self.min_v.to_be_bytes(), self.max_v.to_be_bytes()))
    }

    pub(crate) fn clear(&mut self) {
        if !self.plain.is_empty() {
            self.plain.truncate(HEADROOM);
        }
        self.count = 0;
        self.table.clear();
        self.dict_plain.clear();
        self.ids.clear();
        self.last_val = 0;
        self.last_id = 0;
        self.has_minmax = false;
    }
}

/// Bit-packed `BOOLEAN` accumulator (`Encoding::PLAIN`: 1 bit per non-NULL value, LSB-first).
pub(crate) struct BoolCol {
    pub(crate) plain: Vec<u8>,
    pub(crate) count: usize,
    has_false: bool,
    has_true: bool,
}

impl Default for BoolCol {
    fn default() -> Self {
        Self {
            plain: Vec::new(),
            count: 0,
            has_false: false,
            has_true: false,
        }
    }
}

impl BoolCol {
    #[inline(always)]
    pub(crate) fn active_plain_mut(&mut self) -> &mut [u8] {
        ensure_headroom(&mut self.plain);
        &mut self.plain[..]
    }

    #[inline(always)]
    pub(crate) fn push(&mut self, v: bool) -> usize {
        ensure_headroom(&mut self.plain);
        let bit = self.count & 7;
        if bit == 0 {
            self.plain.push(v as u8);
        } else if v {
            let last = self.plain.last_mut().expect("non-empty");
            *last |= 1u8 << bit;
        }
        if v {
            self.has_true = true;
        } else {
            self.has_false = true;
        }
        self.count += 1;
        1
    }

    /// Append `n <= 64` non-NULL booleans from `word` (bit `k` = `k`-th boolean, LSB-first).
    #[inline]
    pub(crate) fn push_word64(&mut self, word: u64, n: usize) -> usize {
        if n == 64 && (self.count & 7) == 0 {
            ensure_headroom(&mut self.plain);
            self.plain.extend_from_slice(&word.to_le_bytes());
            if word != 0 {
                self.has_true = true;
            }
            if word != u64::MAX {
                self.has_false = true;
            }
            self.count += 64;
            64
        } else {
            for k in 0..n {
                self.push(((word >> k) & 1) != 0);
            }
            n
        }
    }

    #[inline]
    pub(crate) fn push_batch_my(&mut self, vals: &[i64]) -> usize {
        let mut total = 0usize;
        for chunk in vals.chunks(64) {
            let mut word = 0u64;
            for (k, &v) in chunk.iter().enumerate() {
                if v != 0 {
                    word |= 1u64 << k;
                }
            }
            total += self.push_word64(word, chunk.len());
        }
        total
    }

    /// Logical resident charge matching `Vec<bool>` (1 byte per pushed bool).
    #[inline]
    pub(crate) fn resident_bytes(&self) -> usize {
        self.count
    }

    pub(crate) fn min_max(&self) -> Option<(bool, bool)> {
        (self.count > 0).then_some((!self.has_false, self.has_true))
    }

    pub(crate) fn to_bool_vec(&self) -> Vec<bool> {
        let body = self.plain.get(HEADROOM..).unwrap_or(&[]);
        (0..self.count)
            .map(|i| (body[i >> 3] >> (i & 7)) & 1 != 0)
            .collect()
    }

    pub(crate) fn clear(&mut self) {
        if !self.plain.is_empty() {
            self.plain.truncate(HEADROOM);
        }
        self.count = 0;
        self.has_false = false;
        self.has_true = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::basic::{LogicalType, Repetition, Type as PhysicalType};
    use parquet::file::properties::WriterProperties;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::record::Field;
    use parquet::schema::types::Type;
    use std::sync::Arc;

    #[test]
    fn prefix8_strict_order_and_pack7_bijection_and_plain_bytes_shared_prefixes() {
        let samples: &[&[u8]] = &[
            b"",
            b"\0",
            b"\0\0",
            b"\0\0\0\0\0\0\0",
            b"a",
            b"a\0",
            b"a\0b",
            b"aa",
            b"abcd",
            b"abcde",
            b"abcdef",
            b"abcdefg",
            b"abcdefgh",
            b"abcdefgh0",
            b"abcdefgh1",
            b"abcdefgi",
            b"extra_text_row_1000000_x",
            b"extra_text_row_1000000_x\0",
            b"extra_text_row_1000001_x",
            b"extra_text_row_999999_xx",
            b"\xff",
            b"\xff\xff\xff\xff\xff\xff\xff",
            b"\xff\xff\xff\xff\xff\xff\xff\xff",
        ];
        for a in samples {
            for b in samples {
                assert_eq!(eq_bytes_fast(a, b), a == b, "eq_bytes_fast({a:?}, {b:?})");
                if a.len() <= 8 && b.len() <= 8 {
                    assert_eq!(
                        (a.len(), pack_le8(a)) == (b.len(), pack_le8(b)),
                        a == b,
                        "pack_le8({a:?}) vs pack_le8({b:?})"
                    );
                }
                let pa = prefix8(a);
                let pb = prefix8(b);
                if pa < pb {
                    assert!(a < b, "prefix8({a:?}) < prefix8({b:?}) but a >= b");
                }
                if pa > pb {
                    assert!(a > b, "prefix8({a:?}) > prefix8({b:?}) but a <= b");
                }
            }
        }
        // Verify PlainBytes min/max across forward, reverse, and interleaved orders.
        for rev in [false, true] {
            let mut pb = PlainBytes::default();
            let iter: Vec<&[u8]> = if rev {
                samples.iter().copied().rev().collect()
            } else {
                samples.to_vec()
            };
            for s in &iter {
                pb.push(s);
            }
            let want_min = *samples.iter().min().unwrap();
            let want_max = *samples.iter().max().unwrap();
            assert_eq!(pb.min_max(), Some((want_min, want_max)), "rev={rev}");
        }
    }

    #[test]
    fn fast_plain_and_dict_pages_roundtrip_all_shapes_and_null_patterns() {
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("id", PhysicalType::INT64)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_id(Some(1))
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("const_s", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_logical_type(Some(LogicalType::String))
                            .with_id(Some(2))
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("dict_s", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_logical_type(Some(LogicalType::String))
                            .with_id(Some(3))
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("flag", PhysicalType::BOOLEAN)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_id(Some(4))
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build(),
        );
        let mut out = Vec::new();
        let mut w = SerializedFileWriter::new(&mut out, schema, props).unwrap();
        let mut scratch = FastPageScratch::new_snappy().unwrap();

        let n = 1037usize;
        let mut col0 = PrimCol64::default();
        let mut defs0 = Vec::with_capacity(n);
        let mut nulls0 = 0u64;

        let mut col1 = ByteDict::default(); // 1 unique value -> bit_width == 0!
        let mut defs1 = Vec::with_capacity(n);
        let mut nulls1 = 0u64;

        let mut col2 = ByteDict::default(); // 19 unique values -> bit_width == 5!
        let defs2 = Vec::new(); // all non-null!

        let mut col3 = BoolCol::default();

        for i in 0..n {
            if i % 7 == 0 {
                defs0.push(0);
                nulls0 += 1;
            } else {
                defs0.push(1);
                col0.push_i64(i as i64 * -13);
            }
            if i % 11 == 3 {
                defs1.push(0);
                nulls1 += 1;
            } else {
                defs1.push(1);
                col1.push(b"only-one-value");
            }
            col2.push(format!("cat-{}", i % 19).as_bytes());
            col3.push(i % 3 == 0);
        }

        let cols = w.schema_descr().columns().to_vec();
        let d0 = cols[0].clone();
        let d1 = cols[1].clone();
        let d2 = cols[2].clone();
        let d3 = cols[3].clone();
        let mut rg = w.next_row_group().unwrap();
        let st0 = stats_i64(&d0, col0.min_max_i64(), nulls0);
        let mut hint0 = None;
        scratch
            .append_plain_column(
                &mut rg,
                d0,
                col0.active_plain_mut(),
                &defs0,
                n,
                nulls0,
                st0,
                &mut hint0,
            )
            .unwrap();
        let st1 = stats_bytes(&d1, col1.min_max(), nulls1);
        let mut hint1 = None;
        scratch
            .append_dict_column(
                &mut rg,
                d1,
                col1.dict_plain_bytes(),
                col1.dict_len(),
                col1.dict_ids(),
                &defs1,
                n,
                nulls1,
                st1,
                &mut hint1,
            )
            .unwrap();
        let st2 = stats_bytes(&d2, col2.min_max(), 0);
        let mut hint2 = None;
        scratch
            .append_dict_column(
                &mut rg,
                d2,
                col2.dict_plain_bytes(),
                col2.dict_len(),
                col2.dict_ids(),
                &defs2,
                n,
                0,
                st2,
                &mut hint2,
            )
            .unwrap();
        let st3 = stats_bool(&d3, col3.min_max(), 0);
        let mut hint3 = None;
        scratch
            .append_plain_column(
                &mut rg,
                d3,
                col3.active_plain_mut(),
                &[],
                n,
                0,
                st3,
                &mut hint3,
            )
            .unwrap();
        rg.close().unwrap();
        w.close().unwrap();

        let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
        assert_eq!(reader.metadata().row_group(0).num_rows(), n as i64);
        assert!(reader.metadata().row_group(0).column(0).dictionary_page_offset().is_none());
        assert!(reader.metadata().row_group(0).column(1).dictionary_page_offset().is_some());
        assert!(reader.metadata().row_group(0).column(2).dictionary_page_offset().is_some());

        for (i, row) in reader.get_row_iter(None).unwrap().enumerate() {
            let row = row.unwrap();
            let fields: Vec<&Field> = row.get_column_iter().map(|(_, f)| f).collect();
            if i % 7 == 0 {
                assert_eq!(fields[0], &Field::Null);
            } else {
                assert_eq!(fields[0], &Field::Long(i as i64 * -13));
            }
            if i % 11 == 3 {
                assert_eq!(fields[1], &Field::Null);
            } else {
                assert_eq!(fields[1], &Field::Str("only-one-value".to_string()));
            }
            assert_eq!(fields[2], &Field::Str(format!("cat-{}", i % 19)));
            assert_eq!(fields[3], &Field::Bool(i % 3 == 0));
        }
    }

    #[test]
    fn incompressible_plain_skips_snappy_zero_copy_and_all_null_columns_roundtrip() {
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("rnd", PhysicalType::DOUBLE)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_id(Some(1))
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("all_null", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_logical_type(Some(LogicalType::String))
                            .with_id(Some(2))
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build(),
        );
        let mut out = Vec::new();
        let mut w = SerializedFileWriter::new(&mut out, schema, props).unwrap();
        let mut scratch = FastPageScratch::new_snappy().unwrap();

        let n = 8_000usize; // 64 KiB of high-entropy f64 values -> >= 32 KiB probe threshold
        let mut col0 = PrimCol64::default();
        let mut defs0 = Vec::with_capacity(n);
        let mut nulls0 = 0u64;
        let col1 = ByteDict::default();
        let defs1 = vec![0i16; n];
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut expected = Vec::with_capacity(n);
        for i in 0..n {
            if i % 97 == 0 {
                defs0.push(0);
                nulls0 += 1;
                expected.push(None);
            } else {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let f = f64::from_bits(0x3FF0_0000_0000_0000 | (state & 0x000F_FFFF_FFFF_FFFF));
                defs0.push(1);
                col0.push_f64(f);
                expected.push(Some(f));
            }
        }

        let cols = w.schema_descr().columns().to_vec();
        let mut rg = w.next_row_group().unwrap();
        let st0 = stats_f64(&cols[0], col0.min_max_f64(), nulls0);
        let mut hint0 = None;
        scratch
            .append_plain_column(
                &mut rg,
                cols[0].clone(),
                col0.active_plain_mut(),
                &defs0,
                n,
                nulls0,
                st0,
                &mut hint0,
            )
            .unwrap();
        assert_eq!(hint0, Some(true));
        // `write_plain_column_direct` borrows `col0.plain` in-place without draining its capacity!
        assert!(col0.plain.capacity() >= HEADROOM + (n - nulls0 as usize) * 8);

        let st1 = stats_bytes(&cols[1], col1.min_max(), n as u64);
        let mut hint1 = None;
        scratch
            .append_dict_column(
                &mut rg,
                cols[1].clone(),
                col1.dict_plain_bytes(),
                col1.dict_len(),
                col1.dict_ids(),
                &defs1,
                n,
                n as u64,
                st1,
                &mut hint1,
            )
            .unwrap();
        rg.close().unwrap();
        w.close().unwrap();

        let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
        assert_eq!(
            reader.metadata().row_group(0).column(0).compression(),
            Compression::UNCOMPRESSED,
            "high-entropy 64 KiB float column should skip Snappy"
        );
        for (i, row) in reader.get_row_iter(None).unwrap().enumerate() {
            let row = row.unwrap();
            let fields: Vec<&Field> = row.get_column_iter().map(|(_, f)| f).collect();
            match expected[i] {
                None => assert_eq!(fields[0], &Field::Null),
                Some(f) => assert_eq!(fields[0], &Field::Double(f)),
            }
            assert_eq!(fields[1], &Field::Null);
        }
    }

    #[test]
    fn direct_thrift_headers_and_file_match_parquet_rs_byte_for_byte_and_dense_dicts_hold() {
        // 1. Exact byte-for-byte identity of `encode_data_page_header_v1` & `encode_dict_page_header_v1`
        //    against `SerializedPageWriter` across 1..5-byte varint boundary sizes.
        for &(uncomp, comp, nvals, is_dict_rle) in &[
            (1usize, 1usize, 1u32, false),
            (63, 40, 63, true),
            (16_384, 9_123, 2_048, false),
            (2_400_000, 712_345, 131_072, true),
        ] {
            let mut got = [0u8; 32];
            let got_len = encode_data_page_header_v1(uncomp, comp, nvals, is_dict_rle, &mut got);
            let mut tw = TrackedWrite::new(Vec::new());
            {
                let mut pw = SerializedPageWriter::new(&mut tw);
                let page = Page::DataPage {
                    buf: Bytes::from(vec![0xAB; comp]),
                    num_values: nvals,
                    encoding: if is_dict_rle {
                        Encoding::RLE_DICTIONARY
                    } else {
                        Encoding::PLAIN
                    },
                    def_level_encoding: Encoding::RLE,
                    rep_level_encoding: Encoding::RLE,
                    statistics: None,
                };
                pw.write_page(CompressedPage::new(page, uncomp)).unwrap();
                pw.close().unwrap();
            }
            let ref_bytes = tw.into_inner().unwrap();
            assert_eq!(
                &got[..got_len],
                &ref_bytes[..ref_bytes.len() - comp],
                "DataPageHeader mismatch for ({uncomp}, {comp}, {nvals}, {is_dict_rle})"
            );

            let mut dgot = [0u8; 32];
            let dgot_len = encode_dict_page_header_v1(uncomp, comp, nvals, &mut dgot);
            let mut dtw = TrackedWrite::new(Vec::new());
            {
                let mut pw = SerializedPageWriter::new(&mut dtw);
                let page = Page::DictionaryPage {
                    buf: Bytes::from(vec![0xCD; comp]),
                    num_values: nvals,
                    encoding: Encoding::PLAIN,
                    is_sorted: false,
                };
                pw.write_page(CompressedPage::new(page, uncomp)).unwrap();
                pw.close().unwrap();
            }
            let dref_bytes = dtw.into_inner().unwrap();
            assert_eq!(
                &dgot[..dgot_len],
                &dref_bytes[..dref_bytes.len() - comp],
                "DictionaryPageHeader mismatch for ({uncomp}, {comp}, {nvals})"
            );
        }

        // 2. Full multi-row-group direct file (`write_*_column_direct` + `finish_direct_parquet_file`)
        //    matches `SerializedFileWriter` + `append_column` BYTE-FOR-BYTE!
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("id", PhysicalType::INT64)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_id(Some(1))
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("tag", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_logical_type(Some(LogicalType::String))
                            .with_id(Some(2))
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .build(),
        );
        let mut ref_out = Vec::new();
        let mut ref_w = SerializedFileWriter::new(&mut ref_out, schema.clone(), props.clone()).unwrap();
        let descr = Arc::new(parquet::schema::types::SchemaDescriptor::new(schema.clone()));
        let col_descrs = descr.columns().to_vec();

        let mut dir_out = Vec::new();
        let mut dir_off = 0u64;
        dir_out.extend_from_slice(b"PAR1");
        dir_off = 4;
        let mut dir_rgs = Vec::new();
        let mut s_ref = FastPageScratch::new_snappy().unwrap();
        let mut s_dir = FastPageScratch::new_snappy().unwrap();

        for rg_idx in 0..2i16 {
            let nrows = 311usize;
            let mut c0_a = PrimCol64::default();
            let mut c0_b = PrimCol64::default();
            let mut c1_a = ByteDict::default();
            let mut c1_b = ByteDict::default();
            for r in 0..nrows {
                let v = (rg_idx as i64) * 10_000 + (r as i64);
                let s = format!("tag_{}", r % 9);
                c0_a.push_i64(v);
                c0_b.push_i64(v);
                c1_a.push(s.as_bytes());
                c1_b.push(s.as_bytes());
            }

            let mut rg = ref_w.next_row_group().unwrap();
            let mut h0 = None;
            let mut h1 = None;
            let st0 = stats_i64(&col_descrs[0], c0_a.min_max_i64(), 0);
            let st1 = stats_bytes(&col_descrs[1], c1_a.min_max(), 0);
            s_ref
                .append_plain_column(
                    &mut rg,
                    col_descrs[0].clone(),
                    c0_a.active_plain_mut(),
                    &[],
                    nrows,
                    0,
                    st0,
                    &mut h0,
                )
                .unwrap();
            s_ref
                .append_dict_column(
                    &mut rg,
                    col_descrs[1].clone(),
                    c1_a.dict_plain_bytes(),
                    c1_a.dict_len(),
                    c1_a.dict_ids(),
                    &[],
                    nrows,
                    0,
                    st1,
                    &mut h1,
                )
                .unwrap();
            rg.close().unwrap();

            let mut dh0 = None;
            let mut dh1 = None;
            let dst0 = stats_i64(&col_descrs[0], c0_b.min_max_i64(), 0);
            let dst1 = stats_bytes(&col_descrs[1], c1_b.min_max(), 0);
            let rg_file_off = dir_off as i64;
            let m0 = s_dir
                .write_plain_column_direct(
                    &mut dir_out,
                    &mut dir_off,
                    col_descrs[0].clone(),
                    c0_b.active_plain_mut(),
                    &[],
                    &[],
                    nrows,
                    0,
                    dst0,
                    &mut dh0,
                    None,
                )
                .unwrap();
            let m1 = s_dir
                .write_dict_column_direct(
                    &mut dir_out,
                    &mut dir_off,
                    col_descrs[1].clone(),
                    c1_b.dict_plain_bytes(),
                    c1_b.dict_len(),
                    c1_b.dict_ids(),
                    &[],
                    nrows,
                    0,
                    dst1,
                    &mut dh1,
                    None,
                )
                .unwrap();
            let total_uncomp = m0.uncompressed_size() + m1.uncompressed_size();
            let rg_md = RowGroupMetaData::builder(descr.clone())
                .set_num_rows(nrows as i64)
                .set_total_byte_size(total_uncomp)
                .set_column_metadata(vec![m0, m1])
                .set_file_offset(rg_file_off)
                .set_ordinal(rg_idx)
                .build()
                .unwrap();
            dir_rgs.push(rg_md);
        }
        ref_w.close().unwrap();
        finish_direct_parquet_file(&mut dir_out, &mut dir_off, descr, &props, 622, dir_rgs).unwrap();
        assert_eq!(dir_off as usize, dir_out.len());
        assert_eq!(dir_out, ref_out, "Direct Parquet file must match SerializedFileWriter byte-for-byte");

        // 3. Dense O(1) dictionary (`PrimCol32` + `PrimCol64::with_i16_dense(true)`) & backfill cycle
        let mut p32 = PrimCol32::default();
        p32.use_dict = true;
        let mut p64 = PrimCol64::with_i16_dense(true);
        p64.use_dict = true;
        let mut bdict = ByteDict::default();
        for round in 0..3 {
            let mut want32 = Vec::new();
            let mut want64 = Vec::new();
            let mut wantb = Vec::new();
            for i in 0..400i32 {
                let v32 = if i < 300 {
                    18_500 + (i % 40)
                } else {
                    1_000_000 + (i % 15)
                };
                let v64 = if i < 350 {
                    -32_768 + ((i * 137) % 65_536) as i64
                } else {
                    (i as i64) * 1_000_000_000 // tests fallback past i16 range too!
                };
                let sb = format!("name_{}", (i + round * 100) % 999);
                p32.push_i32(v32);
                p64.push_i64(v64);
                bdict.push(sb.as_bytes());
                want32.push(v32);
                want64.push(v64);
                wantb.push(sb);
            }
            assert_eq!(p32.to_i32_vec(), want32);
            assert_eq!(p64.to_i64_vec(), want64);
            for (k, &id) in bdict.ids.iter().enumerate() {
                assert_eq!(
                    ByteDict::entry(&bdict.dict_plain, &bdict.dict_offs, id),
                    wantb[k].as_bytes()
                );
            }
            p32.clear();
            p64.clear();
            bdict.clear();
        }

        // 4. Dynamic per-row-group `run_only` detection + interior-byte collision safety
        let mut run_pb = PlainBytes::default();
        let mut cat_pb = PlainBytes::default();
        let mut run_p64 = PrimCol64::default();
        for k in 0..100i64 {
            let s_unique = format!("extra_text_row_{k}_{}", "x".repeat(80));
            let s_cat = format!("category_{}", k % 8);
            for _ in 0..10 {
                run_pb.push(s_unique.as_bytes());
                cat_pb.push(s_cat.as_bytes());
                run_p64.push_i64(k * 1_000_000);
            }
        }
        let mut run_bd = ByteDict::default();
        run_bd.populate_from_plain(&run_pb);
        assert!(run_bd.run_only, "10-row unique runs must activate run_only");
        let mut cat_bd = ByteDict::default();
        cat_bd.populate_from_plain(&cat_pb);
        assert!(!cat_bd.run_only, "cycling categories must keep HashTable active");
        run_p64.populate_dict_from_plain();
        assert!(run_p64.run_only, "10-row unique i64 runs must activate run_only");

        run_bd.clear();
        run_p64.clear();
        for k in 100..200i64 {
            let s_unique = format!("extra_text_row_{k}_{}", "x".repeat(80));
            run_bd.push_repeat(s_unique.as_bytes(), 10);
            run_p64.push_i64_repeat(k * 1_000_000, 10);
        }
        assert_eq!(run_bd.values_len(), 1000);
        assert!(run_bd.ids.is_empty());
        assert_eq!(run_p64.values_len(), 1000);
        assert!(run_p64.ids.is_empty());
        assert_eq!(run_p64.min_max_i64(), Some((100_000_000, 199_000_000)));

        // Split 9+1 runs (`2` distinct per `3` runs = 66.7%, avg run 6.7 >= 4) must activate `run_only`,
        // while unclustered 1-row runs (`runs == n_ids`) must turn `run_only` back off on `clear()`.
        let mut split_pb = PlainBytes::default();
        let mut split_p64 = PrimCol64::default();
        for g in 0..80i64 {
            let s_a = format!("split_a_{g}_{}", "x".repeat(40));
            let s_b = format!("split_b_{g}_{}", "x".repeat(40));
            let va = g * 2;
            let vb = g * 2 + 1;
            for _ in 0..5 {
                split_pb.push(s_a.as_bytes());
                split_p64.push_i64(va);
            }
            for _ in 0..10 {
                split_pb.push(s_b.as_bytes());
                split_p64.push_i64(vb);
            }
            for _ in 0..5 {
                split_pb.push(s_a.as_bytes());
                split_p64.push_i64(va);
            }
        }
        let mut split_bd = ByteDict::default();
        split_bd.populate_from_plain(&split_pb);
        assert!(split_bd.run_only, "66.7% split runs (avg 6.7) must activate ByteDict run_only");
        split_p64.populate_dict_from_plain();
        assert!(split_p64.run_only, "66.7% split runs (avg 6.7) must activate PrimCol64 run_only");

        split_bd.clear();
        split_p64.clear();
        for u in 0..100i64 {
            let su = format!("unclustered_{u}");
            split_bd.push(su.as_bytes());
            split_p64.push_i64(u);
        }
        split_bd.clear();
        split_p64.clear();
        assert!(!split_bd.run_only, "1-row unclustered runs must disable ByteDict run_only");
        assert!(!split_p64.run_only, "1-row unclustered runs must disable PrimCol64 run_only");

        let mut s_a = vec![b'R'; 150];
        let mut s_b = vec![b'R'; 150];
        s_b[61] = b'S';
        cat_bd.clear();
        assert!(cat_bd.emit_runs && !cat_bd.run_only);
        cat_bd.push(&s_a);
        cat_bd.push(&s_b);
        cat_bd.push(&s_a);
        cat_bd.push(&s_b);
        let got_ids: Vec<u32> = if !cat_bd.id_runs_slice().is_empty() {
            cat_bd
                .id_runs_slice()
                .iter()
                .flat_map(|&(id, cnt)| std::iter::repeat(id).take(cnt as usize))
                .collect()
        } else {
            cat_bd.ids.clone()
        };
        assert_eq!(got_ids.len(), 4);
        assert_eq!(
            ByteDict::entry(&cat_bd.dict_plain, &cat_bd.dict_offs, got_ids[0]),
            &s_a[..]
        );
        assert_eq!(
            ByteDict::entry(&cat_bd.dict_plain, &cat_bd.dict_offs, got_ids[1]),
            &s_b[..]
        );
        assert_eq!(got_ids[0], got_ids[2]);
        assert_eq!(got_ids[1], got_ids[3]);
        assert_ne!(got_ids[0], got_ids[1]);
    }

    #[test]
    fn hash_bytes_covers_prefix_ids_and_plain_staged_slices_handle_all_lengths_and_boundaries() {
        let hs = FixedState::with_seed(HASH_SEED);
        let pad = "x".repeat(72);
        let a = format!("extra_text_row_1000001_{pad}");
        let b = format!("extra_text_row_1000002_{pad}");
        assert_eq!(a.len(), 95);
        assert_eq!(b.len(), 95);
        assert_ne!(
            hash_bytes(&hs, a.as_bytes()),
            hash_bytes(&hs, b.as_bytes()),
            "hash_bytes must distinguish IDs in bytes 15..23 of equal-length >64B strings"
        );
        // Also test exact length 96
        let a96 = format!("{a}y");
        let b96 = format!("{b}y");
        assert_eq!(a96.len(), 96);
        assert_ne!(hash_bytes(&hs, a96.as_bytes()), hash_bytes(&hs, b96.as_bytes()));

        // Verify PlainBytes::push_staged_slices & push_staged_json_slices across <32B, 32..96B,
        // >96B, empty slices, and the very end of `wire_buf` (where off + 32/96 > wire_len).
        let samples: Vec<Vec<u8>> = vec![
            b"".to_vec(),
            b"short".to_vec(),
            b"user_123456@example-1.com".to_vec(), // 25B (< 32B)
            b"0123456789abcdef0123456789abcdef".to_vec(), // 32B exact
            "m".repeat(64).into_bytes(),           // 32..96B
            "q".repeat(96).into_bytes(),           // 96B exact
            "z".repeat(140).into_bytes(),          // > 96B
            b"tail_near_end_of_wire".to_vec(),     // sits right at end of wire_buf (< 32B slack)
        ];
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        for s in &samples {
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(s);
        }
        let mut staged = PlainBytes::default();
        let mut scalar = PlainBytes::default();
        let staged_bytes = staged.push_staged_slices(&wire, &offs, &lens);
        let mut scalar_bytes = 0usize;
        for s in &samples {
            scalar_bytes += scalar.push(s);
        }
        assert_eq!(staged_bytes, scalar_bytes);
        assert_eq!(&staged.buf[HEADROOM..staged.len], &scalar.buf[HEADROOM..scalar.len]);
        assert_eq!(staged.count, scalar.count);
        assert_eq!(staged.min_max(), scalar.min_max());

        // Second batch appended onto non-empty PlainBytes
        let staged_bytes2 = staged.push_staged_slices(&wire, &offs, &lens);
        assert_eq!(staged_bytes2, scalar_bytes);
        for s in &samples {
            scalar.push(s);
        }
        assert_eq!(&staged.buf[HEADROOM..staged.len], &scalar.buf[HEADROOM..scalar.len]);
        assert_eq!(staged.min_max(), scalar.min_max());

        // JSON / JSONB slices with leading 0x01 version byte + boundary tail
        let mut jwire = Vec::new();
        let mut joffs = Vec::new();
        let mut jlens = Vec::new();
        let mut jwant = Vec::new();
        for (idx, s) in samples.iter().enumerate() {
            joffs.push(jwire.len() as u32);
            if idx % 2 == 0 {
                jwire.push(1u8);
                jwire.extend_from_slice(s);
                jlens.push((s.len() + 1) as u32);
            } else {
                jwire.extend_from_slice(s);
                jlens.push(s.len() as u32);
            }
            jwant.push(s.as_slice());
        }
        let mut jstaged = PlainBytes::default();
        let mut jscalar = PlainBytes::default();
        let jb = jstaged.push_staged_json_slices(&jwire, &joffs, &jlens);
        let mut jbs = 0usize;
        for s in &jwant {
            jbs += jscalar.push(s);
        }
        assert_eq!(jb, jbs);
        assert_eq!(&jstaged.buf[HEADROOM..jstaged.len], &jscalar.buf[HEADROOM..jscalar.len]);
        assert_eq!(jstaged.min_max(), jscalar.min_max());
    }

    #[test]
    fn plain_bytes_staged_minmax_matches_naive_across_ascending_descending_and_shared_prefixes() {
        let cases: Vec<Vec<Vec<u8>>> = vec![
            // Strictly ascending with 8B/16B shared prefixes
            (1..=600)
                .map(|i| format!("user_{i:06}@example-{}.com", i % 17).into_bytes())
                .collect(),
            // Strictly descending with shared 16B prefix
            (1..=600)
                .rev()
                .map(|i| format!("extra_text_row_{i:06}_xxxxxxxxxxxx").into_bytes())
                .collect(),
            // Shared 24B prefix (forces fallback tie-breaker past byte 24)
            (1..=300)
                .map(|i| format!("extra_text_same24_prefix_{i:05}").into_bytes())
                .collect(),
            // Mixed lengths including <8B and 8..16B ties
            vec![
                b"user_10".to_vec(),
                b"user_100".to_vec(),
                b"user_1".to_vec(),
                b"user_100000000000".to_vec(),
                b"user_10000000000".to_vec(),
                b"user_100000000001".to_vec(),
                b"a".to_vec(),
                b"zzzzzzzzzzzzzzzzzzzzzzzzz".to_vec(),
                b"zzzzzzzzzzzzzzzzzzzzzzzz".to_vec(),
            ],
        ];
        for rows in &cases {
            let mut wire = Vec::new();
            let mut offs = Vec::with_capacity(rows.len());
            let mut lens = Vec::with_capacity(rows.len());
            for r in rows {
                offs.push(wire.len() as u32);
                lens.push(r.len() as u32);
                wire.extend_from_slice(r);
            }
            let mut pb = PlainBytes::default();
            for chunk_start in (0..rows.len()).step_by(64) {
                let end = (chunk_start + 64).min(rows.len());
                pb.push_staged_slices(&wire, &offs[chunk_start..end], &lens[chunk_start..end]);
            }
            let want_min = rows.iter().min().unwrap().as_slice();
            let want_max = rows.iter().max().unwrap().as_slice();
            assert_eq!(pb.min_max(), Some((want_min, want_max)));

            // Same through push_staged_json_slices with leading 0x01 jsonb byte
            let mut jwire = Vec::new();
            let mut joffs = Vec::with_capacity(rows.len());
            let mut jlens = Vec::with_capacity(rows.len());
            for (idx, r) in rows.iter().enumerate() {
                joffs.push(jwire.len() as u32);
                if idx % 2 == 0 {
                    jwire.push(1);
                    jwire.extend_from_slice(r);
                    jlens.push((r.len() + 1) as u32);
                } else {
                    jwire.extend_from_slice(r);
                    jlens.push(r.len() as u32);
                }
            }
            let mut jpb = PlainBytes::default();
            jpb.push_staged_json_slices(&jwire, &joffs, &jlens);
            assert_eq!(jpb.min_max(), Some((want_min, want_max)));
        }
    }

    #[test]
    fn prim_cols_max_batch_256_and_tail_match_scalar() {
        let vals64: Vec<i64> = (0..(MAX_BATCH + 17))
            .map(|i| (i as i64) * 37 - 5000)
            .collect();
        let mut p64_b = PrimCol64::default();
        let mut p64_s = PrimCol64::default();
        p64_b.push_i64_batch(&vals64[..MAX_BATCH]);
        p64_b.push_i64_batch(&vals64[MAX_BATCH..]);
        for &v in &vals64 {
            p64_s.push_i64(v);
        }
        assert_eq!(
            &p64_b.plain[HEADROOM..p64_b.plain_len],
            &p64_s.plain[HEADROOM..p64_s.plain_len]
        );
        assert_eq!(p64_b.min_max_i64(), p64_s.min_max_i64());

        let fvals64: Vec<f64> = (0..(MAX_BATCH + 17))
            .map(|i| (i as f64) * 0.25 - 10.5)
            .collect();
        let raw_f64: Vec<i64> = fvals64.iter().map(|v| v.to_bits() as i64).collect();
        let mut pf64_b = PrimCol64::default();
        let mut pf64_s = PrimCol64::default();
        pf64_b.push_f64_bits_batch(&raw_f64[..MAX_BATCH]);
        pf64_b.push_f64_bits_batch(&raw_f64[MAX_BATCH..]);
        for &v in &fvals64 {
            pf64_s.push_f64(v);
        }
        assert_eq!(
            &pf64_b.plain[HEADROOM..pf64_b.plain_len],
            &pf64_s.plain[HEADROOM..pf64_s.plain_len]
        );
        assert_eq!(pf64_b.min_max_f64(), pf64_s.min_max_f64());

        let vals32: Vec<i32> = (0..(MAX_BATCH + 17)).map(|i| (i as i32) - 100).collect();
        let vals32_i64: Vec<i64> = vals32.iter().map(|&v| v as i64).collect();
        let mut p32_b = PrimCol32::default();
        let mut p32_from64 = PrimCol32::default();
        let mut p32_s = PrimCol32::default();
        p32_b.push_i32_batch(&vals32[..MAX_BATCH]);
        p32_b.push_i32_batch(&vals32[MAX_BATCH..]);
        p32_from64.push_i32_from_i64_batch(&vals32_i64[..MAX_BATCH]);
        p32_from64.push_i32_from_i64_batch(&vals32_i64[MAX_BATCH..]);
        for &v in &vals32 {
            p32_s.push_i32(v);
        }
        assert_eq!(
            &p32_b.plain[HEADROOM..p32_b.plain_len],
            &p32_s.plain[HEADROOM..p32_s.plain_len]
        );
        assert_eq!(
            &p32_from64.plain[HEADROOM..p32_from64.plain_len],
            &p32_s.plain[HEADROOM..p32_s.plain_len]
        );
        assert_eq!(p32_b.min_max_i32(), p32_s.min_max_i32());
        assert_eq!(p32_from64.min_max_i32(), p32_s.min_max_i32());
    }

    #[test]
    fn direct_snappy_page_compression_varint_boundaries_decode_via_parquet_rs() {
        use parquet::basic::{Repetition, Type as PhysicalType};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::schema::types::{SchemaDescriptor, Type};
        use std::sync::Arc;

        let field = Arc::new(
            Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![field])
                .build()
                .unwrap(),
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema));
        let descr = schema_descr.column(0);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        // Exercise both plain and dictionary direct-into-out_vec Snappy across varint size boundaries
        for (nrows, use_dict) in [(5usize, false), (18, false), (1200, false), (1200, true)] {
            let mut scratch = FastPageScratch::new_snappy().unwrap();
            let mut out = Vec::new();
            out.extend_from_slice(b"PAR1");
            let mut file_off = 4u64;
            let mut skip_hint = Some(false);
            let mut want: Vec<Vec<u8>> = Vec::with_capacity(nrows);
            let md = if use_dict {
                let mut bd = ByteDict::default();
                for i in 0..nrows {
                    let s = format!("repeat_val_{:02}_aaaaaaaaaaaaaaaaaa", i % 19).into_bytes();
                    bd.push(&s);
                    want.push(s);
                }
                let st = stats_bytes(&descr, bd.min_max(), 0);
                scratch
                    .write_dict_column_direct(
                        &mut out,
                        &mut file_off,
                        descr.clone(),
                        bd.dict_plain_bytes(),
                        bd.dict_len(),
                        bd.dict_ids(),
                        &[],
                        nrows,
                        0,
                        st,
                        &mut skip_hint,
                        None,
                    )
                    .unwrap()
            } else {
                let mut pb = PlainBytes::default();
                for i in 0..nrows {
                    let s = format!("row_{i:04}_payload_xxxxxxxx").into_bytes();
                    pb.push(&s);
                    want.push(s);
                }
                let st = stats_bytes(&descr, pb.min_max(), 0);
                let pb_splits = pb.page_splits.clone();
                scratch
                    .write_plain_column_direct(
                        &mut out,
                        &mut file_off,
                        descr.clone(),
                        pb.active_slice_mut(),
                        &pb_splits,
                        &[],
                        nrows,
                        0,
                        st,
                        &mut skip_hint,
                        None,
                    )
                    .unwrap()
            };
            let rg_md = RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(nrows as i64)
                .set_total_byte_size(md.uncompressed_size())
                .set_column_metadata(vec![md])
                .set_file_offset(4)
                .set_ordinal(0)
                .build()
                .unwrap();
            finish_direct_parquet_file(
                &mut out,
                &mut file_off,
                schema_descr.clone(),
                &props,
                nrows as i64,
                vec![rg_md],
            )
            .unwrap();
            let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
            let got: Vec<Vec<u8>> = reader
                .get_row_iter(None)
                .unwrap()
                .map(|r| match r.unwrap().get_column_iter().next().unwrap().1 {
                    parquet::record::Field::Bytes(b) => b.data().to_vec(),
                    other => panic!("unexpected field: {other:?}"),
                })
                .collect();
            assert_eq!(got, want, "mismatch for nrows={nrows} use_dict={use_dict}");
        }
    }

    #[test]
    fn byte_dict_cache16_and_cache_long_round_trip_without_collisions() {
        let mut bd = ByteDict::default();
        let mut expected: Vec<Vec<u8>> = Vec::new();
        // 0..=16 byte strings including 9-byte "name_1000".."name_1050"
        let short_pool: Vec<Vec<u8>> = (0..64)
            .map(|i| match i {
                0 => b"".to_vec(),
                1 => b"x".to_vec(),
                2..=15 => format!("name_{}", 995 + i).into_bytes(),
                _ => format!("code_{i:011}").into_bytes(), // 16B exact
            })
            .collect();
        // >16 byte strings including identical prefix+suffix differing only in the middle
        let long_pool: Vec<Vec<u8>> = (0..64)
            .map(|i| {
                let mut v = format!("PREFIX_01234567_mid_{i:04}_").into_bytes();
                v.extend(std::iter::repeat_n(b'Z', 40 + (i % 60)));
                v.extend_from_slice(b"_SUFFIX8");
                v
            })
            .collect();
        for round in 0..5 {
            for s in &short_pool {
                bd.push(s);
                expected.push(s.clone());
            }
            for s in &long_pool {
                bd.push(s);
                expected.push(s.clone());
            }
            // Test run <= 16 fast path via push_repeat
            let r = &long_pool[round % long_pool.len()];
            bd.push_repeat(r, 10);
            for _ in 0..10 {
                expected.push(r.clone());
            }
        }
        assert_eq!(bd.dict_len(), short_pool.len() + long_pool.len());
        assert_eq!(bd.ids.len(), expected.len());
        for (idx, &id) in bd.ids.iter().enumerate() {
            assert_eq!(
                ByteDict::entry(&bd.dict_plain, &bd.dict_offs, id),
                expected[idx].as_slice(),
                "mismatch at idx={idx}"
            );
        }
    }

    #[test]
    fn multi_datapage_plain_bytes_snappy_decodes_via_parquet_rs() {
        use parquet::basic::{Repetition, Type as PhysicalType};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::schema::types::{SchemaDescriptor, Type};
        use std::sync::Arc;

        let field = Arc::new(
            Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![field])
                .build()
                .unwrap(),
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema));
        let descr = schema_descr.column(0);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        // 6,000 rows × ~90 B = ~540 KiB > 192 KiB threshold -> splits into ~4 × 128 KiB DataPages
        let nrows = 6_000usize;
        let mut pb = PlainBytes::default();
        let mut want: Vec<Vec<u8>> = Vec::with_capacity(nrows);
        for i in 0..nrows {
            let s = format!(
                "row_{i:05}_payload_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa_{:03}",
                i % 37
            )
            .into_bytes();
            pb.push(&s);
            want.push(s);
        }
        assert!(pb.len > HEADROOM + (450 << 10));

        let mut scratch = FastPageScratch::new_snappy().unwrap();
        let mut out = Vec::new();
        out.extend_from_slice(b"PAR1");
        let mut crc_state = (crc32fast::Hasher::new(), 4usize);
        crc_state.0.update(b"PAR1");
        let mut file_off = 4u64;
        let mut skip_hint = Some(false);
        let st = stats_bytes(&descr, pb.min_max(), 0);
        let pb_splits = pb.page_splits.clone();
        let md = scratch
            .write_plain_column_direct(
                &mut out,
                &mut file_off,
                descr.clone(),
                pb.active_slice_mut(),
                &pb_splits,
                &[],
                nrows,
                0,
                st,
                &mut skip_hint,
                Some(&mut crc_state),
            )
            .unwrap();
        assert_eq!(md.compression(), Compression::SNAPPY);
        assert_eq!(crc_state.1, out.len());
        assert_eq!(
            crc_state.0.clone().finalize(),
            crc32fast::hash(&out),
            "streaming crc32 during multi-page write_plain_column_direct must match full crc32fast::hash"
        );
        // comp_buf must stay bounded to L2-hot single-page size (<= 256 KiB)
        assert!(scratch.comp_buf.capacity() <= (256 << 10));

        let rg_md = RowGroupMetaData::builder(schema_descr.clone())
            .set_num_rows(nrows as i64)
            .set_total_byte_size(md.uncompressed_size())
            .set_column_metadata(vec![md])
            .set_file_offset(4)
            .set_ordinal(0)
            .build()
            .unwrap();
        finish_direct_parquet_file(
            &mut out,
            &mut file_off,
            schema_descr.clone(),
            &props,
            nrows as i64,
            vec![rg_md],
        )
        .unwrap();

        let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
        // Verify multiple DataPages were actually emitted
        let page_count = reader
            .get_row_group(0)
            .unwrap()
            .get_column_page_reader(0)
            .unwrap()
            .count();
        assert!(page_count >= 3, "expected >= 3 DataPages, got {page_count}");

        let got: Vec<Vec<u8>> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| match r.unwrap().get_column_iter().next().unwrap().1 {
                parquet::record::Field::Bytes(b) => b.data().to_vec(),
                other => panic!("unexpected field: {other:?}"),
            })
            .collect();
        assert_eq!(got, want);
    }

    #[test]
    fn byte_dict_tagged_table_staged_slices_and_run_only_round_trip() {
        // 1) Medium-cardinality cycling strings (> 2,600 long + 3,000 short) via 16-bit hash-tagged table
        let mut bd = ByteDict::default();
        let long_pool: Vec<Vec<u8>> = (0..2700)
            .map(|i| {
                format!(
                    "LONG_SHARED_PREFIX_01234567_{i:04}_payload_zzzzzzzzzzzzzzzzzzzz_SUFFIX"
                )
                .into_bytes()
            })
            .collect();
        let short_pool: Vec<Vec<u8>> = (0..3000)
            .map(|i| format!("name_{i:04}").into_bytes())
            .collect();
        let mut expected: Vec<Vec<u8>> = Vec::with_capacity((long_pool.len() + short_pool.len()) * 2);
        for _ in 0..2 {
            for s in &long_pool {
                bd.push(s);
                expected.push(s.clone());
            }
            for s in &short_pool {
                bd.push(s);
                expected.push(s.clone());
            }
        }
        assert_eq!(bd.dict_len(), long_pool.len() + short_pool.len());
        assert_eq!(bd.ids.len(), expected.len());
        for (idx, &id) in bd.ids.iter().enumerate() {
            assert_eq!(
                ByteDict::entry(&bd.dict_plain, &bd.dict_offs, id),
                expected[idx].as_slice(),
                "mismatch at idx={idx}"
            );
        }

        // 2) ByteDict::push_staged_slices & push_staged_json_slices (with 0x01 jsonb prefix)
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut jwire = Vec::new();
        let mut joffs = Vec::new();
        let mut jlens = Vec::new();
        let mut jwant = Vec::new();
        for k in 0..200usize {
            let idx = (k / 3) % 40;
            let s = format!("staged_item_{idx:04}_payload_xxxxxxxxxxxx");
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(s.as_bytes());

            let js = format!("{{\"k\":{idx}}}");
            joffs.push(jwire.len() as u32);
            if k % 2 == 0 {
                jwire.push(1u8);
                jwire.extend_from_slice(js.as_bytes());
                jlens.push((js.len() + 1) as u32);
            } else {
                jwire.extend_from_slice(js.as_bytes());
                jlens.push(js.len() as u32);
            }
            jwant.push(js.into_bytes());
        }
        let mut bd_st = ByteDict::default();
        let (_, wa) = bd_st.push_staged_slices(&wire, &offs, &lens);
        assert_eq!(bd_st.values_len(), 200);
        assert_eq!(bd_st.dict_len(), 40);
        assert_eq!(wa, wire.len() + 200 * PlainBytes::PER_VALUE);

        let mut bd_js = ByteDict::default();
        let (_, jwa) = bd_js.push_staged_json_slices(&jwire, &joffs, &jlens);
        assert_eq!(bd_js.values_len(), 200);
        assert_eq!(bd_js.dict_len(), 40);
        let expected_jwire: usize = jwant.iter().map(|v| v.len() + PlainBytes::PER_VALUE).sum();
        assert_eq!(jwa, expected_jwire);
        for (idx, &id) in bd_js.ids.iter().enumerate() {
            assert_eq!(ByteDict::entry(&bd_js.dict_plain, &bd_js.dict_offs, id), jwant[idx].as_slice());
        }

        // 3) run_only ByteDict stays run-compressed across clear
        let mut ro = ByteDict::default();
        ro.run_only = true;
        ro.reserve_run_only(300, 300 * 64);
        for i in 0..300 {
            let s = format!("run_only_val_{i:04}_padding_padding_padding").into_bytes();
            ro.push_repeat(&s, 10);
        }
        assert!(ro.run_only);
        assert_eq!(ro.dict_len(), 300);
        assert_eq!(ro.values_len(), 3000);
        assert!(ro.ids.is_empty());
        ro.clear();
        assert!(ro.run_only);
        assert!(ro.emit_runs);
    }

    #[test]
    fn encode_dict_runs_rle_roundtrips_all_bit_widths_and_mixed_run_lengths() {
        use parquet::basic::{Repetition, Type as PhysicalType};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::schema::types::{SchemaDescriptor, Type};
        use std::sync::Arc;

        let field = Arc::new(
            Type::primitive_type_builder("v", PhysicalType::INT64)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![field])
                .build()
                .unwrap(),
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema));
        let descr = schema_descr.column(0);
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        // Covers bit_width = 0, 1, 3, 8, 12, 16, 17
        let run_lens: &[u32] = &[1, 2, 7, 8, 10, 13, 63, 64, 65, 200, 3, 1, 8, 9, 1];
        for &dict_len in &[1usize, 2, 7, 200, 3000, 50_000, 70_000] {
            let mut dict_plain = Vec::with_capacity(dict_len * 8);
            for k in 0..dict_len {
                dict_plain.extend_from_slice(&((k as i64) * 7 - 11).to_le_bytes());
            }
            // Build mixed short (<8) and long (>=8) runs exercising both bit-packed literal flushes
            // (including >63 groups, partial tails, and literal-between-RLE) and RLE headers across
            // bit_width = 0..17, including the highest dictionary index `dict_len - 1`.
            let mut runs: Vec<(u32, u32)> = Vec::new();
            let mut want: Vec<i64> = Vec::new();
            // First emit a dense burst of short runs (1..3) so we also cross >63 bit-packed groups!
            for i in 0..600usize {
                let id = if i == 0 {
                    (dict_len - 1) as u32
                } else {
                    (i % dict_len) as u32
                };
                let rlen = ((i % 3) + 1) as u32;
                runs.push((id, rlen));
                for _ in 0..rlen {
                    want.push((id as i64) * 7 - 11);
                }
            }
            // Then emit all mixed boundary run lengths
            for (idx, &rlen) in run_lens.iter().enumerate() {
                let id = match idx % 4 {
                    0 => 0u32,
                    1 => (dict_len - 1) as u32,
                    2 => (dict_len / 2) as u32,
                    _ => ((idx * 97) % dict_len) as u32,
                };
                runs.push((id, rlen));
                for _ in 0..rlen {
                    want.push((id as i64) * 7 - 11);
                }
            }
            let total = want.len();
            let mut scratch = FastPageScratch::new_snappy().unwrap();
            let mut out = Vec::new();
            out.extend_from_slice(b"PAR1");
            let mut file_off = 4u64;
            let mut skip_hint = Some(false);
            let min_v = *want.iter().min().unwrap();
            let max_v = *want.iter().max().unwrap();
            let st = stats_i64(&descr, Some((min_v, max_v)), 0);
            let md = scratch
                .write_dict_column_direct(
                    &mut out,
                    &mut file_off,
                    descr.clone(),
                    &dict_plain,
                    dict_len,
                    DictIds::Runs {
                        runs: &runs,
                        len: total,
                    },
                    &[],
                    total,
                    0,
                    st,
                    &mut skip_hint,
                    None,
                )
                .unwrap();
            let rg_md = RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(total as i64)
                .set_total_byte_size(md.uncompressed_size())
                .set_column_metadata(vec![md])
                .set_file_offset(4)
                .set_ordinal(0)
                .build()
                .unwrap();
            finish_direct_parquet_file(
                &mut out,
                &mut file_off,
                schema_descr.clone(),
                &props,
                total as i64,
                vec![rg_md],
            )
            .unwrap();
            let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
            let got: Vec<i64> = reader
                .get_row_iter(None)
                .unwrap()
                .map(|r| match r.unwrap().get_column_iter().next().unwrap().1 {
                    parquet::record::Field::Long(v) => *v,
                    other => panic!("unexpected field: {other:?}"),
                })
                .collect();
            assert_eq!(got, want, "roundtrip mismatch for dict_len={dict_len}");
        }
    }

    #[test]
    fn prim_float_order_bijection_batches_handle_signed_zero_inf_and_nan() {
        let mut p64 = PrimCol64::default();
        let vals64: Vec<f64> = vec![-0.0, 0.0, -123.45, 42.5, f64::NEG_INFINITY, f64::INFINITY];
        let raw64: Vec<i64> = vals64.iter().map(|v| v.to_bits() as i64).collect();
        p64.push_f64_bits_batch(&raw64);
        assert_eq!(p64.to_f64_vec(), vals64);
        assert_eq!(p64.min_max_f64(), Some((f64::NEG_INFINITY, f64::INFINITY)));

        let mut p64_z = PrimCol64::default();
        p64_z.push_f64_bits_batch(&[0.0f64.to_bits() as i64, (-0.0f64).to_bits() as i64]);
        let (mn, mx) = p64_z.min_max_f64().unwrap();
        assert!(mn.is_sign_negative() && mn == 0.0);
        assert!(mx.is_sign_positive() && mx == 0.0);

        let mut p64_nan = PrimCol64::default();
        let nan_batch = [
            f64::NAN.to_bits() as i64,
            (-7.5f64).to_bits() as i64,
            (-f64::NAN).to_bits() as i64,
            19.25f64.to_bits() as i64,
        ];
        p64_nan.push_f64_bits_batch(&nan_batch);
        assert_eq!(p64_nan.min_max_f64(), Some((-7.5, 19.25)));

        let mut p32 = PrimCol32::default();
        let vals32: Vec<f32> = vec![-0.0, 0.0, -12.5, 9.25, f32::NEG_INFINITY, f32::INFINITY];
        let raw32: Vec<i64> = vals32.iter().map(|v| v.to_bits() as i64).collect();
        p32.push_f32_bits_from_i64_batch(&raw32);
        assert_eq!(p32.to_f32_vec(), vals32);
        assert_eq!(p32.min_max_f32(), Some((f32::NEG_INFINITY, f32::INFINITY)));

        let mut p32_nan = PrimCol32::default();
        p32_nan.push_f32_bits_from_i64_batch(&[
            f32::NAN.to_bits() as i64,
            (-3.25f32).to_bits() as i64,
            5.5f32.to_bits() as i64,
        ]);
        assert_eq!(p32_nan.min_max_f32(), Some((-3.25, 5.5)));
    }

    #[test]
    fn plain_bytes_stack_coalesce_and_strict_u128_minmax_handle_ascending_giant_and_ties() {
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut want = Vec::new();
        let pad = "x".repeat(125);
        for i in 0..600usize {
            let s = format!("extra_text_row_{i:07}_{pad}").into_bytes();
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(&s);
            want.push(s);
        }
        // Exact 24-byte prefix tie differing only at byte 25 + short 8..23 B common-prefix ties
        let tie_lo = format!("extra_text_row_0000000__{}", "a".repeat(30)).into_bytes();
        let tie_hi = format!("extra_text_row_0000599__{}", "z".repeat(30)).into_bytes();
        // Giant > 4096 B value crossing stack coalesce buffer limit
        let giant = format!("extra_text_row_9999999_{}", "g".repeat(5000)).into_bytes();
        let short_a = b"extra_te_0".to_vec();
        let short_b = b"extra_te_999".to_vec();
        let short_c = b"extra_te_0\0".to_vec();
        let short_d = b"extra_te".to_vec();
        for s in [tie_lo, tie_hi, giant, short_a, short_b, short_c, short_d] {
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(&s);
            want.push(s);
        }

        let mut pb = PlainBytes::default();
        pb.push_staged_slices(&wire, &offs, &lens);
        assert_eq!(pb.count, want.len());
        let expected_min = want.iter().min().unwrap().as_slice();
        let expected_max = want.iter().max().unwrap().as_slice();
        assert_eq!(pb.min_max(), Some((expected_min, expected_max)));

        // Decode every stored [len: u32][bytes] entry out of pb.buf[HEADROOM..]
        let mut pos = HEADROOM;
        for (idx, exp) in want.iter().enumerate() {
            let l = u32::from_le_bytes(pb.buf[pos..pos + 4].try_into().unwrap()) as usize;
            assert_eq!(&pb.buf[pos + 4..pos + 4 + l], exp.as_slice(), "mismatch at {idx}");
            pos += 4 + l;
        }
        assert_eq!(pos, pb.len);
    }

    #[test]
    fn eq_bytes_fast_tagged_dict_run_aware_wants_dict_and_snappy_guards_hold() {
        // 1. eq_bytes_fast exhaustive check across 0..=300 B, differing at every single byte index
        for len in (0..=48usize)
            .chain([63, 64, 65, 95, 96, 97, 127, 128, 129, 149, 150, 199, 200, 255, 256, 257, 300])
        {
            let a: Vec<u8> = (0..len).map(|i| ((i * 37 + 11) & 0xFF) as u8).collect();
            let mut b = a.clone();
            assert!(eq_bytes_fast(&a, &b), "equal failed at len={len}");
            for pos in 0..len {
                b[pos] ^= 0x01;
                assert!(
                    !eq_bytes_fast(&a, &b),
                    "false positive at len={len}, pos={pos}"
                );
                b[pos] ^= 0x01;
            }
            if len > 0 {
                assert!(!eq_bytes_fast(&a, &b[..len - 1]));
            }
        }

        // 2. 16-bit hash-tagged ByteDict cycling across 3,000 distinct ~150-byte strings
        let mut bd_med = ByteDict::default();
        let pad130 = "z".repeat(130);
        let pool_str: Vec<String> = (0..3000usize)
            .map(|k| format!("large_str_{k:06}_{pad130}"))
            .collect();
        for s in &pool_str {
            bd_med.push(s.as_bytes());
        }
        assert_eq!(bd_med.dict_len(), 3000);
        for rep in 0..3usize {
            for (k, s) in pool_str.iter().enumerate() {
                let idx = (k * 997 + rep * 31) % 3000;
                bd_med.push(pool_str[idx].as_bytes());
                assert_eq!(bd_med.last_id, idx as u32, "wrong dict id on rep={rep} idx={idx}");
                let _ = s;
            }
        }
        assert_eq!(bd_med.dict_len(), 3000);
        assert_eq!(bd_med.values_len(), 3000 * 4);

        // 3. Run-aware PrimCol64::wants_dict
        //    - Clustered 10-row runs at 20% distinct -> true
        let mut p_clustered = PrimCol64::default();
        for v in 0..2_000i64 {
            p_clustered.push_i64_repeat(v, 5);
        }
        assert!(p_clustered.wants_dict(), "clustered 20% distinct should want dict");
        //    - Unclustered run=1 cycling at 18% distinct (like MySQL float_val) -> false
        let mut p_unclustered_18 = PrimCol64::default();
        let vals_18: Vec<i64> = (0..10_000i64).map(|i| i % 1_800).collect();
        p_unclustered_18.push_i64_batch(&vals_18);
        assert!(
            !p_unclustered_18.wants_dict(),
            "unclustered 18% distinct should stay PLAIN"
        );
        //    - Unclustered run=1 cycling at 10% distinct -> true
        let mut p_unclustered_10 = PrimCol64::default();
        let vals_10: Vec<i64> = (0..10_000i64).map(|i| i % 1_000).collect();
        p_unclustered_10.push_i64_batch(&vals_10);
        assert!(
            p_unclustered_10.wants_dict(),
            "unclustered 10% distinct should want dict"
        );

        // 4. Weighted write_dict_column_direct probe + single-page incompressible auto-downgrade
        let pad = "x".repeat(100);
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("txt", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_logical_type(Some(LogicalType::String))
                            .with_id(Some(1))
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("num", PhysicalType::DOUBLE)
                            .with_repetition(Repetition::OPTIONAL)
                            .with_id(Some(2))
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let descr = Arc::new(parquet::schema::types::SchemaDescriptor::new(schema));
        let mut scratch = FastPageScratch::new_snappy().unwrap();
        let mut out = Vec::new();
        let mut off = 4u64;
        out.extend_from_slice(b"PAR1");

        // 2,000 compressible ~110B dict strings, 10-row runs (20,000 rows)
        let mut bd = ByteDict::default();
        for k in 0..2000usize {
            let s = format!("extra_text_row_{k:05}_{pad}");
            bd.push_repeat(s.as_bytes(), 10);
        }
        let mut hint_txt = None;
        let md_txt = scratch
            .write_dict_column_direct(
                &mut out,
                &mut off,
                descr.column(0),
                bd.dict_plain_bytes(),
                bd.dict_len(),
                bd.dict_ids(),
                &[],
                bd.values_len(),
                0,
                stats_bytes(&descr.column(0), bd.min_max(), 0),
                &mut hint_txt,
                None,
            )
            .unwrap();
        assert_eq!(
            md_txt.compression(),
            Compression::SNAPPY,
            "200 KiB compressible text dict must compress with SNAPPY even with incompressible RLE IDs"
        );
        assert_eq!(hint_txt, Some(false));

        // 8,192 random f64 dict entries (64 KiB) + 8,192 * 2 high-entropy IDs
        let mut p64 = PrimCol64::default();
        p64.use_dict = true;
        let mut st = 0xCAFE_BABE_1234_5678u64;
        let mut pool = Vec::with_capacity(8192);
        for _ in 0..8192 {
            st ^= st << 13;
            st ^= st >> 7;
            st ^= st << 17;
            let f = f64::from_bits(0x3FF0_0000_0000_0000 | (st & 0x000F_FFFF_FFFF_FFFF));
            pool.push(f);
            p64.push_f64(f);
        }
        for i in 0..8192usize {
            p64.push_f64(pool[(i * 2657) & 8191]);
        }
        let mut hint_num = None;
        let md_num = scratch
            .write_dict_column_direct(
                &mut out,
                &mut off,
                descr.column(1),
                p64.dict_plain_bytes(),
                p64.dict_len(),
                p64.dict_ids(),
                &[],
                p64.values_len(),
                0,
                stats_f64(&descr.column(1), p64.min_max_f64(), 0),
                &mut hint_num,
                None,
            )
            .unwrap();
        assert_eq!(
            md_num.compression(),
            Compression::UNCOMPRESSED,
            "high-entropy f64 dict + high-entropy IDs should skip Snappy"
        );
        assert_eq!(hint_num, Some(true));

        // Single-page incompressible PLAIN with forced hint=Some(false) auto-downgrades to UNCOMPRESSED
        let mut p_inc = PrimCol64::default();
        let mut st2 = 0xDEAD_BEEF_1234_5678u64;
        for _ in 0..2_000 {
            st2 ^= st2 << 13;
            st2 ^= st2 >> 7;
            st2 ^= st2 << 17;
            p_inc.push_f64(f64::from_bits(0x3FF0_0000_0000_0000 | (st2 & 0x000F_FFFF_FFFF_FFFF)));
        }
        let mut forced_snappy = Some(false);
        let p_inc_cnt = p_inc.count;
        let p_inc_mm = p_inc.min_max_f64();
        let md_plain = scratch
            .write_plain_column_direct(
                &mut out,
                &mut off,
                descr.column(1),
                p_inc.active_plain_mut(),
                &[],
                &[],
                p_inc_cnt,
                0,
                stats_f64(&descr.column(1), p_inc_mm, 0),
                &mut forced_snappy,
                None,
            )
            .unwrap();
        assert_eq!(md_plain.compression(), Compression::UNCOMPRESSED);
        assert_eq!(forced_snappy, Some(true));
    }

    #[test]
    fn zero_memset_reuse_nondestructive_multipage_and_l2_dict_gate_hold() {
        // 1. Multi-row-group reuse (`clear()` keeps `Vec::len()` initialized, resets logical `len`/`plain_len`):
        //    RG #0 = 500 rows -> clear() -> RG #1 = 120 rows -> zero stale tail bytes in active slice / decode / dict!
        let mut pb = PlainBytes::default();
        for i in 0..500usize {
            pb.push(format!("rg0_long_row_{i:05}_zzzzzzzzzzzzzzzz").as_bytes());
        }
        let rg0_cap = pb.buf.len();
        pb.clear();
        assert_eq!(pb.buf.len(), rg0_cap, "clear() must keep Vec::len() initialized");
        assert_eq!(pb.len, HEADROOM);
        let mut want_rg1: Vec<Vec<u8>> = Vec::new();
        for i in 0..120usize {
            let s = format!("rg1_{i:03}").into_bytes();
            pb.push(&s);
            want_rg1.push(s);
        }
        assert!(pb.len < rg0_cap);
        assert_eq!(pb.active_slice_mut().len(), pb.len);
        let mut bd_from_pb = ByteDict::default();
        bd_from_pb.populate_from_plain(&pb);
        assert_eq!(bd_from_pb.values_len(), 120);
        for (idx, &id) in bd_from_pb.ids.iter().enumerate() {
            assert_eq!(
                ByteDict::entry(&bd_from_pb.dict_plain, &bd_from_pb.dict_offs, id),
                want_rg1[idx].as_slice()
            );
        }

        let mut p64 = PrimCol64::default();
        let rg0_vals: Vec<i64> = (0..500).map(|i| 10_000 + i).collect();
        p64.push_i64_batch(&rg0_vals);
        let p64_cap = p64.plain.len();
        p64.clear();
        assert_eq!(p64.plain.len(), p64_cap);
        assert_eq!(p64.plain_len, HEADROOM);
        let rg1_vals: Vec<i64> = (0..120).map(|i| -500 + i).collect();
        p64.push_i64_batch(&rg1_vals);
        assert_eq!(p64.to_i64_vec(), rg1_vals);
        assert_eq!(p64.active_plain_mut().len(), HEADROOM + 120 * 8);
        p64.populate_dict_from_plain();
        assert_eq!(p64.values_len(), 120);
        assert_eq!(p64.to_i64_vec(), rg1_vals);

        let mut p32 = PrimCol32::default();
        let rg0_32: Vec<i32> = (0..500).map(|i| 20_000 + i).collect();
        p32.push_i32_batch(&rg0_32);
        p32.clear();
        let rg1_32: Vec<i32> = (0..120).map(|i| -300 + i).collect();
        p32.push_i32_batch(&rg1_32);
        assert_eq!(p32.to_i32_vec(), rg1_32);
        assert_eq!(p32.active_plain_mut().len(), HEADROOM + 120 * 4);
        p32.populate_dict_from_plain();
        assert_eq!(p32.values_len(), 120);
        assert_eq!(p32.to_i32_vec(), rg1_32);

        // 2. Non-destructive multi-page `write_plain_column_direct` (Mode::Merge KeyFile safety):
        //    Calling twice on the same PlainBytes & PrimCol64 buffer emits byte-identical chunks!
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
                            .with_repetition(Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        Type::primitive_type_builder("id", PhysicalType::INT64)
                            .with_repetition(Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let descr = Arc::new(parquet::schema::types::SchemaDescriptor::new(schema));
        let mut scratch = FastPageScratch::new_snappy().unwrap();

        let mut pb_mp = PlainBytes::default();
        for i in 0..4_500usize {
            let s = format!("merge_key_row_{i:06}_{}", "a".repeat(60));
            pb_mp.push(s.as_bytes());
        }
        assert!(pb_mp.len > HEADROOM + (256 << 10));
        let pb_mp_splits = pb_mp.page_splits.clone();
        let st_s = stats_bytes(&descr.column(0), pb_mp.min_max(), 0);
        let mut out_s1 = Vec::new();
        let mut out_s2 = Vec::new();
        let (mut off_s1, mut off_s2) = (4u64, 4u64);
        let (mut hs1, mut hs2) = (Some(false), Some(false));
        scratch
            .write_plain_column_direct(
                &mut out_s1,
                &mut off_s1,
                descr.column(0),
                pb_mp.active_slice_mut(),
                &pb_mp_splits,
                &[],
                4_500,
                0,
                st_s.clone(),
                &mut hs1,
                None,
            )
            .unwrap();
        scratch
            .write_plain_column_direct(
                &mut out_s2,
                &mut off_s2,
                descr.column(0),
                pb_mp.active_slice_mut(),
                &pb_mp_splits,
                &[],
                4_500,
                0,
                st_s,
                &mut hs2,
                None,
            )
            .unwrap();
        assert_eq!(out_s1, out_s2, "multi-page PlainBytes write must be non-destructive");

        let mut p64_mp = PrimCol64::default();
        let ids_mp: Vec<i64> = (0..30_000i64).map(|i| i * 17).collect();
        p64_mp.push_i64_batch(&ids_mp);
        let st_i = stats_i64(&descr.column(1), p64_mp.min_max_i64(), 0);
        let mut out_i1 = Vec::new();
        let mut out_i2 = Vec::new();
        let (mut off_i1, mut off_i2) = (4u64, 4u64);
        let (mut hi1, mut hi2) = (Some(false), Some(false));
        scratch
            .write_plain_column_direct(
                &mut out_i1,
                &mut off_i1,
                descr.column(1),
                p64_mp.active_plain_mut(),
                &[],
                &[],
                30_000,
                0,
                st_i.clone(),
                &mut hi1,
                None,
            )
            .unwrap();
        scratch
            .write_plain_column_direct(
                &mut out_i2,
                &mut off_i2,
                descr.column(1),
                p64_mp.active_plain_mut(),
                &[],
                &[],
                30_000,
                0,
                st_i,
                &mut hi2,
                None,
            )
            .unwrap();
        assert_eq!(out_i1, out_i2, "multi-page INT64 write must be non-destructive");

        // 3. Restored PlainBytes::wants_dict() cardinality rules + run_only hoisted tail_runs:
        //    (a) 2,600 distinct ~100 B cycling strings across 20,000 rows (13% <= 20%, bench_my_10m large_str) -> true
        let mut pb_low_card_long = PlainBytes::default();
        let pad85 = "q".repeat(85);
        for i in 0..20_000usize {
            let s = format!("large_str_{:04}_{pad85}", i % 2_600);
            pb_low_card_long.push(s.as_bytes());
        }
        assert!(
            pb_low_card_long.wants_dict(),
            "low-cardinality 2,600 / 20,000 (13% <= 20%) long strings must use dictionary"
        );
        //    (b) 4,500 distinct ~100 B cycling strings across 20,000 rows (22.5% > 20%) -> false
        let mut pb_high_card_long = PlainBytes::default();
        for i in 0..20_000usize {
            let s = format!("large_str_{:04}_{pad85}", i % 4_500);
            pb_high_card_long.push(s.as_bytes());
        }
        assert!(
            !pb_high_card_long.wants_dict(),
            "high-cardinality 4,500 / 20,000 (22.5% > 20%) long strings must stay PLAIN"
        );
        //    (c) 49% distinct 10-row runs (pg_ice_src large_str) activates ByteDict run_only
        //        and 100% distinct 10-row runs (pg_ice_src tiny_int) activates PrimCol64 run_only
        //        without keeping i16_dense allocated.
        let mut pb_runs = PlainBytes::default();
        for k in 0..500usize {
            let s = format!("large_str_{:04}_{pad85}", k % 245);
            pb_runs.push_repeat(s.as_bytes(), 10);
        }
        let mut bd_ro = ByteDict::default();
        bd_ro.populate_from_plain(&pb_runs);
        assert!(
            bd_ro.run_only,
            "49% distinct 10-row runs must enable ByteDict run_only"
        );
        bd_ro.clear();
        assert!(bd_ro.run_only);
        let mut wire_ro = Vec::new();
        let mut offs_ro = Vec::new();
        let mut lens_ro = Vec::new();
        let mut runs_ro = Vec::new();
        let mut want_ro = Vec::new();
        for k in 0..40usize {
            let s = format!("large_str_{:04}_{pad85}", k % 20).into_bytes();
            offs_ro.push(wire_ro.len() as u32);
            lens_ro.push(s.len() as u32);
            wire_ro.extend_from_slice(&s);
            runs_ro.push((k as u16, 10u16));
            for _ in 0..10 {
                want_ro.push(s.clone());
            }
        }
        bd_ro.push_tail_runs(&wire_ro, &offs_ro, &lens_ro, &runs_ro, false, 400);
        assert_eq!(bd_ro.values_len(), 400);
        let mut got_ro = Vec::with_capacity(400);
        for &(id, cnt) in bd_ro.id_runs_slice() {
            let s = ByteDict::entry(&bd_ro.dict_plain, &bd_ro.dict_offs, id).to_vec();
            for _ in 0..cnt {
                got_ro.push(s.clone());
            }
        }
        assert_eq!(got_ro, want_ro);
        assert_eq!(
            bd_ro.min_max(),
            Some((
                want_ro.iter().min().unwrap().as_slice(),
                want_ro.iter().max().unwrap().as_slice()
            ))
        );

        let mut p_tiny = PrimCol64::with_i16_dense(true);
        for k in 0..500i64 {
            p_tiny.push_i64_repeat(k - 250, 10);
        }
        p_tiny.populate_dict_from_plain();
        assert!(
            p_tiny.run_only,
            "tiny_int with 100%-distinct 10-row runs must enable run_only"
        );
        assert!(
            p_tiny.i16_dense.is_empty(),
            "run_only must release 256 KiB i16_dense table"
        );
        p_tiny.clear();
        let vals_tiny: Vec<i64> = (0..40i64).map(|k| k * 3 - 50).collect();
        p_tiny.push_i64_tail_runs(&vals_tiny, &runs_ro, 400);
        assert!(p_tiny.i16_dense.is_empty());
        assert_eq!(p_tiny.values_len(), 400);
        assert_eq!(p_tiny.min_max_i64(), Some((-50, 67)));
        let want_tiny: Vec<i64> = vals_tiny
            .iter()
            .flat_map(|&v| std::iter::repeat_n(v, 10))
            .collect();
        assert_eq!(p_tiny.to_i64_vec(), want_tiny);

        // 4. Constant-column emit_runs (n_ids >= 64 even when rg_runs == 1 < 64),
        //    unclustered ByteDict cycling, and PlainBytes single-pass mode 2 -> 1 transition.
        let mut pb_const = PlainBytes::default();
        for _ in 0..500 {
            pb_const.push(b"UPD2");
        }
        let mut bd_const = ByteDict::default();
        bd_const.populate_from_plain(&pb_const);
        assert!(
            bd_const.emit_runs,
            "constant 500-row ByteDict (runs=1 < 64) must enable emit_runs"
        );
        bd_const.clear();
        assert!(bd_const.emit_runs);
        let const_wire = b"UPD2".repeat(256);
        let const_offs: Vec<u32> = (0..256u32).map(|i| i * 4).collect();
        let const_lens = vec![4u32; 256];
        bd_const.push_staged_slices(&const_wire, &const_offs, &const_lens);
        assert!(bd_const.ids.is_empty());
        assert_eq!(bd_const.id_runs_slice(), &[(0, 256)]);

        let mut p_const = PrimCol64::default();
        p_const.push_i64_batch(&vec![1_700_000_000_000_000i64; 500]);
        p_const.populate_dict_from_plain();
        assert!(
            p_const.emit_runs,
            "constant 500-row PrimCol64 (runs=1 < 64) must enable emit_runs"
        );
        p_const.clear();
        p_const.push_i64_batch(&vec![1_700_000_000_000_000i64; 256]);
        assert!(p_const.ids.is_empty());
        assert_eq!(p_const.id_runs_slice(), &[(0, 256)]);

        // Unclustered ByteDict::push_staged_slices across 3,000 cycling strings
        let mut bd_unc = ByteDict::default();
        let mut unc_wire = Vec::new();
        let mut unc_offs = Vec::new();
        let mut unc_lens = Vec::new();
        let mut unc_want = Vec::new();
        for i in 0..6_000usize {
            let s = format!("large_str_{:04}_{pad85}", i % 3_000).into_bytes();
            unc_offs.push(unc_wire.len() as u32);
            unc_lens.push(s.len() as u32);
            unc_wire.extend_from_slice(&s);
            unc_want.push(s);
        }
        bd_unc.push_staged_slices(&unc_wire, &unc_offs, &unc_lens);
        assert_eq!(bd_unc.dict_len(), 3_000);
        assert_eq!(bd_unc.ids.len(), 6_000);
        for (idx, &id) in bd_unc.ids.iter().enumerate() {
            assert_eq!(
                ByteDict::entry(&bd_unc.dict_plain, &bd_unc.dict_offs, id),
                unc_want[idx].as_slice()
            );
        }

        // PlainBytes single-pass mode 2 -> 1 inline transition (user_1@.. -> user_999@..)
        let mut u_wire = Vec::new();
        let mut u_offs = Vec::new();
        let mut u_lens = Vec::new();
        let mut u_want = Vec::new();
        for i in 1..=999usize {
            let s = format!("user_{i}@example-{}.com", i % 100).into_bytes();
            u_offs.push(u_wire.len() as u32);
            u_lens.push(s.len() as u32);
            u_wire.extend_from_slice(&s);
            u_want.push(s);
        }
        let mut pb_trans = PlainBytes::default();
        pb_trans.push_staged_slices(&u_wire, &u_offs, &u_lens);
        assert_eq!(pb_trans.count, u_want.len());
        assert_eq!(
            pb_trans.min_max(),
            Some((
                u_want.iter().min().unwrap().as_slice(),
                u_want.iter().max().unwrap().as_slice()
            ))
        );
    }

    #[test]
    fn r2cand21_swar_rle_table16_and_prefix_tie_invariants() {
        use parquet::encodings::rle::RleDecoder;

        // 1. SWAR pack_u32_groups_le across every bit width 1..=16
        for bw in 1u8..=16 {
            let dict_len = 1usize << bw;
            let mask = (dict_len - 1) as u32;
            let ids: Vec<u32> = (0..137u32).map(|i| (i.wrapping_mul(37) ^ (i >> 2)) & mask).collect();
            let mut enc = Vec::new();
            encode_dict_ids_rle(&ids, dict_len, &mut enc);
            assert_eq!(enc[0], bw);
            let mut dec = RleDecoder::new(bw);
            dec.set_data(Bytes::from(enc[1..].to_vec()));
            let mut out = vec![0i32; ids.len()];
            let got = dec.get_batch(&mut out).unwrap();
            assert_eq!(got, ids.len(), "bw={bw}");
            let got_u32: Vec<u32> = out.into_iter().map(|x| x as u32).collect();
            assert_eq!(got_u32, ids, "SWAR mismatch at bw={bw}");
        }

        // 2. RLE-dominant encode_dict_runs_rle with isolated short runs (cnt=1,2,3,7,10,64,300)
        let runs: Vec<(u32, u32)> = vec![
            (0, 10),
            (1, 3),
            (2, 10),
            (3, 1),
            (4, 10),
            (5, 7),
            (6, 63),
            (7, 64),
            (8, 300),
            (2999, 2),
            (3000, 10),
        ];
        let total: usize = runs.iter().map(|&(_, c)| c as usize).sum();
        let mut expected = Vec::with_capacity(total);
        for &(id, c) in &runs {
            expected.extend(std::iter::repeat_n(id, c as usize));
        }
        let mut rle_enc = Vec::new();
        encode_dict_runs_rle(&runs, total, 3001, &mut rle_enc);
        let bw = rle_enc[0];
        let mut dec = RleDecoder::new(bw);
        dec.set_data(Bytes::from(rle_enc[1..].to_vec()));
        let mut out = vec![0i32; total];
        assert_eq!(dec.get_batch(&mut out).unwrap(), total);
        let got: Vec<u32> = out.into_iter().map(|x| x as u32).collect();
        assert_eq!(got, expected);

        // 3. ByteDict table16 (>192 distinct <=16B) + backfill_table_from_run_only transition
        let mut bd = ByteDict::default();
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut want = Vec::new();
        for i in 0..2500usize {
            let s = format!("name_{}", i % 1000).into_bytes();
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(&s);
            want.push(s);
        }
        bd.push_staged_slices(&wire, &offs, &lens);
        assert_eq!(bd.dict_len(), 1000);
        assert_eq!(bd.ids.len(), 2500);
        for (idx, &id) in bd.ids.iter().enumerate() {
            assert_eq!(ByteDict::entry(&bd.dict_plain, &bd.dict_offs, id), want[idx].as_slice());
        }
        // Trigger run_only -> backfill transition with mixed <=16B and >16B values
        let mut bd_bf = ByteDict::default();
        bd_bf.run_only = true;
        bd_bf.emit_runs = true;
        bd_bf.push_repeat(b"short_a", 10);
        bd_bf.push_repeat(b"this_is_a_longer_string_over_16_bytes_a", 10);
        bd_bf.backfill_table_from_run_only();
        bd_bf.push_repeat(b"short_a", 2);
        bd_bf.push_repeat(b"this_is_a_longer_string_over_16_bytes_a", 2);
        assert_eq!(bd_bf.dict_len(), 2);

        // 4. PlainBytes 24-byte prefix tie resolution in place without aborting register loop
        let mut jw = Vec::new();
        let mut jo = Vec::new();
        let mut jl = Vec::new();
        let mut jwant = Vec::new();
        for n in [1000u32, 1000, 1000, 999, 1000, 2000, 1000, 1000] {
            let suffix = match jwant.len() {
                0 => "500",
                1 => "100", // 24-byte tie with #0, strictly smaller!
                2 => "999", // 24-byte tie with #0, strictly larger!
                3 => "001",
                4 => "000",
                5 => "999",
                6 => "050",
                _ => "998",
            };
            let s = format!("{{\"key\": \"val_{n:04}\", \"num\": {suffix}}}").into_bytes();
            jo.push(jw.len() as u32);
            jl.push(s.len() as u32);
            jw.extend_from_slice(&s);
            jwant.push(s);
        }
        let mut pb = PlainBytes::default();
        pb.push_staged_slices(&jw, &jo, &jl);
        assert_eq!(
            pb.min_max(),
            Some((
                jwant.iter().min().unwrap().as_slice(),
                jwant.iter().max().unwrap().as_slice()
            ))
        );
    }

    #[test]
    fn grow_plain_buf_reserves_power_of_two_without_zero_faulting_full_tail() {
        let mut buf = Vec::new();
        let mut len = 0usize;
        let s = reserve_plain_slice(&mut buf, &mut len, 70_000);
        s.fill(0xAB);
        assert_eq!(len, HEADROOM + 70_000);
        assert!(buf.capacity() >= (256 << 10), "cap={}", buf.capacity());
        assert!(
            buf.len() <= HEADROOM + 70_000 + (64 << 10),
            "len={} cap={}",
            buf.len(),
            buf.capacity()
        );
        assert!(buf.len() < buf.capacity(), "len={} cap={}", buf.len(), buf.capacity());
    }

    #[test]
    fn fast_snappy_roundtrips_all_shapes_and_matches_parquet_decoder() {
        let mut enc = FastSnappy::new();
        let mut dec = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut cases: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![0x42],
            vec![b'a'; 59],
            vec![b'b'; 60],
            vec![b'c'; 61],
            vec![0u8; 4096],
            (0..65535).map(|i| (i % 251) as u8).collect(),
            (0..65536).map(|i| ((i * 131) ^ (i >> 3)) as u8).collect(),
            (0..131072)
                .map(|i| {
                    let s = b"{\"order_id\":123456,\"status\":\"completed\",\"note\":\"payload_chunk_0123456789\"}";
                    s[i % s.len()]
                })
                .collect(),
        ];
        // Add incompressible pseudo-random 64 KiB page.
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut rnd = Vec::with_capacity(65_536);
        for _ in 0..65_536 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rnd.push(rng as u8);
        }
        cases.push(rnd);

        let mut comp = Vec::with_capacity(256 << 10);
        let mut decomp = Vec::with_capacity(256 << 10);
        for (idx, src) in cases.iter().enumerate() {
            comp.clear();
            enc.compress(src, &mut comp);
            decomp.clear();
            dec.decompress(&comp, &mut decomp, Some(src.len()))
                .unwrap_or_else(|e| panic!("case {idx} (len={}) decompress failed: {e}", src.len()));
            assert_eq!(
                decomp.as_slice(),
                src.as_slice(),
                "case {idx} (len={}) roundtrip mismatch",
                src.len()
            );
        }
        // Verify repetitive 128 KiB JSON page achieves strong compression (< 20%).
        comp.clear();
        enc.compress(&cases[8], &mut comp);
        assert!(
            comp.len() * 5 < cases[8].len(),
            "repetitive JSON compression ratio too weak: {} / {}",
            comp.len(),
            cases[8].len()
        );
    }

    #[test]
    fn byte_dict_cache16_covers_1000_cycling_short_keys() {
        let mut bd = ByteDict::default();
        let mut wire = Vec::with_capacity(16_000);
        let mut offs = Vec::with_capacity(2000);
        let mut lens = Vec::with_capacity(2000);
        for _pass in 0..2 {
            for i in 0..1000u32 {
                let key = format!("u3_{i}");
                offs.push(wire.len() as u32);
                lens.push(key.len() as u32);
                wire.extend_from_slice(key.as_bytes());
            }
        }
        bd.push_staged_slices(&wire, &offs, &lens);
        assert_eq!(bd.dict_len(), 1000);
        assert!(
            bd.dict_len() <= CACHE16_MAX_DICT,
            "expected 1000-key short dictionary to stay within CACHE16_MAX_DICT ({})",
            CACHE16_MAX_DICT
        );
        assert_eq!(bd.ids.len(), 2000);
        for i in 0..1000 {
            assert_eq!(bd.ids[i], bd.ids[1000 + i]);
        }
    }

    #[test]
    fn fast_snappy_compress_into_reuses_presized_buffer_without_shrinking() {
        let mut enc = FastSnappy::new();
        let mut dec = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let json_128k: Vec<u8> = (0..131_072)
            .map(|i| {
                let s = b"{\"order_id\":123456,\"status\":\"completed\",\"note\":\"payload_chunk_0123456789\"}";
                s[i % s.len()]
            })
            .collect();
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        let mut rnd_64k = Vec::with_capacity(65_536);
        for _ in 0..65_536 {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            rnd_64k.push(rng as u8);
        }
        let cases: [&[u8]; 5] = [
            &json_128k,
            b"short_lit_13!",
            b"",
            &[b'x'; 60],
            &rnd_64k,
        ];
        let mut buf = vec![0u8; SCRATCH_CAP_KEEP];
        let mut decomp = Vec::with_capacity(256 << 10);
        for (idx, src) in cases.iter().enumerate() {
            let clen = enc.compress_into(src, &mut buf);
            assert!(clen > 0, "case {idx}: expected non-zero Snappy output");
            assert!(
                buf.len() >= SCRATCH_CAP_KEEP,
                "case {idx}: presized buffer shrunk: {}",
                buf.len()
            );
            decomp.clear();
            dec.decompress(&buf[..clen], &mut decomp, Some(src.len()))
                .unwrap_or_else(|e| panic!("case {idx} decompress failed: {e}"));
            assert_eq!(decomp.as_slice(), *src, "case {idx} roundtrip mismatch");
            if idx == 0 {
                assert!(
                    clen * 5 < src.len(),
                    "repetitive JSON ratio too weak: {clen} / {}",
                    src.len()
                );
            }
        }
    }

    #[test]
    fn byte_dict_lazy_caches_cover_3000_short_and_2600_long_keys() {
        assert_eq!(CACHE16_SLOTS, 4096);
        assert!(CACHE16_MAX_DICT >= 3072);
        let mut bd = ByteDict::default();
        assert!(bd.cache16.is_none() && bd.cache_long.is_none());
        let mut wire = Vec::with_capacity(2600 * 2 * 170);
        let mut offs = Vec::with_capacity(5200);
        let mut lens = Vec::with_capacity(5200);
        let pad = "x".repeat(148);
        for _pass in 0..2 {
            for i in 0..2600u32 {
                let key = format!("long_key_{i:04}_{pad}");
                offs.push(wire.len() as u32);
                lens.push(key.len() as u32);
                wire.extend_from_slice(key.as_bytes());
            }
        }
        bd.push_staged_slices(&wire, &offs, &lens);
        assert_eq!(bd.dict_len(), 2600);
        assert_eq!(bd.ids.len(), 5200);
        for i in 0..2600 {
            assert_eq!(bd.ids[i], bd.ids[2600 + i]);
        }
    }

    #[test]
    fn fast_snappy_literal_bands_and_long_match_roundtrip() {
        let mut enc = FastSnappy::new();
        let mut dec = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut src = Vec::with_capacity(140_000);
        // Exercise every literal band (1..=16, 17..=32, 33..=60, 61..=180) and match band (4..=256).
        let mut rng = 0xD1B5_4A32_D192_ED03u64;
        for band in [5usize, 16, 17, 24, 32, 33, 48, 60, 61, 128] {
            for _ in 0..band {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                src.push((rng as u8) | 0x40);
            }
            // Follow with repeated patterns of length 4, 16, 32, 96, 200.
            let anchor = b"extra_text_row_1048576_payload_segment_0123456789_abcdefghijklmnop";
            src.extend_from_slice(anchor);
            src.extend_from_slice(anchor);
            src.extend_from_slice(anchor);
            src.extend_from_slice(&anchor[..12]);
        }
        // Append multi-block 65536+ structured data.
        while src.len() < 135_000 {
            let row = format!(
                "{{\"key\":\"val_{:07}\",\"extra\":\"extra_text_row_{:07}_constant_padding_block_0123456789\"}}",
                src.len(),
                src.len()
            );
            src.extend_from_slice(row.as_bytes());
        }
        let mut comp = vec![0u8; 256 << 10];
        let clen = enc.compress_into(&src, &mut comp);
        let mut out = Vec::with_capacity(src.len());
        dec.decompress(&comp[..clen], &mut out, Some(src.len()))
            .expect("snappy decompress");
        assert_eq!(out, src);
    }

    #[test]
    fn eq_bytes_likely_equal_exhaustive_single_byte_mutations_17_to_96() {
        for n in 17..=96usize {
            let a: Vec<u8> = (0..n).map(|i| (i.wrapping_mul(37) ^ 0x5A) as u8).collect();
            let mut b = a.clone();
            assert!(eq_bytes_likely_equal(&a, &b), "equal failed for n={n}");
            for pos in 0..n {
                b[pos] ^= 0x01;
                assert!(
                    !eq_bytes_likely_equal(&a, &b),
                    "missed single-byte diff at pos={pos} for n={n}"
                );
                b[pos] ^= 0x01;
            }
        }
    }

    #[test]
    fn plain_bytes_and_byte_dict_3000_long_keys_and_short_fallback_exact() {
        // PlainBytes wildcard copy across 0..=80 bytes + exact min/max.
        let mut pb = PlainBytes::default();
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut expected_vals: Vec<Vec<u8>> = Vec::new();
        for i in 0..320usize {
            let l = i % 81;
            let mut s = Vec::with_capacity(l);
            for j in 0..l {
                s.push(b'a' + (((i * 7 + j * 13) % 26) as u8));
            }
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(&s);
            expected_vals.push(s);
        }
        pb.push_staged_slices(&wire, &offs, &lens);
        let (mn, mx) = pb.min_max().expect("min_max");
        let exp_min = expected_vals.iter().min().unwrap().as_slice();
        let exp_max = expected_vals.iter().max().unwrap().as_slice();
        assert_eq!(mn, exp_min);
        assert_eq!(mx, exp_max);
        // Verify every encoded PLAIN byte_array entry byte-for-byte.
        let active = &pb.buf[HEADROOM..pb.len];
        let mut p = 0usize;
        for (idx, exp) in expected_vals.iter().enumerate() {
            let l = u32::from_le_bytes(active[p..p + 4].try_into().unwrap()) as usize;
            assert_eq!(l, exp.len(), "entry {idx} len");
            assert_eq!(&active[p + 4..p + 4 + l], exp.as_slice(), "entry {idx} bytes");
            p += 4 + l;
        }
        assert_eq!(p, active.len());

        // ByteDict: 3000 distinct 65-byte keys (2 passes) + mid-batch <= 16B fallback.
        let mut bd = ByteDict::default();
        let mut w2 = Vec::new();
        let mut o2 = Vec::new();
        let mut l2 = Vec::new();
        let pad = "Z".repeat(52);
        for _ in 0..2 {
            for i in 0..3000u32 {
                let s = format!("key_{i:05}_{pad}");
                o2.push(w2.len() as u32);
                l2.push(s.len() as u32);
                w2.extend_from_slice(s.as_bytes());
            }
        }
        // Append a mixed batch starting >16B then dropping to <=16B mid-batch.
        let long_tail = format!("key_{:05}_{pad}", 42);
        let short_val = b"short_after";
        let mix_start = o2.len();
        o2.push(w2.len() as u32);
        l2.push(long_tail.len() as u32);
        w2.extend_from_slice(long_tail.as_bytes());
        o2.push(w2.len() as u32);
        l2.push(short_val.len() as u32);
        w2.extend_from_slice(short_val);
        o2.push(w2.len() as u32);
        l2.push(short_val.len() as u32);
        w2.extend_from_slice(short_val);

        for chunk in (0..o2.len()).step_by(256) {
            let end = (chunk + 256).min(o2.len());
            bd.push_staged_slices(&w2, &o2[chunk..end], &l2[chunk..end]);
        }
        assert_eq!(bd.dict_len(), 3001);
        for i in 0..3000 {
            assert_eq!(bd.ids[i], bd.ids[3000 + i], "key {i} id mismatch");
        }
        assert_eq!(bd.ids[mix_start], bd.ids[42]);
        assert_eq!(bd.ids[mix_start + 1], bd.ids[mix_start + 2]);
    }

    #[test]
    fn fast_snappy_u64_match_lengths_4_to_128_and_plain_bytes_p1_ties() {
        let mut enc = FastSnappy::new();
        let mut dec = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut src = Vec::new();
        // Exercise exact match lengths across 4..=7 (inline tzcnt) and 8..=128 (find_match_len_from8).
        for mlen in [4usize, 5, 6, 7, 8, 9, 15, 16, 31, 32, 63, 64, 65, 128] {
            let pat: Vec<u8> = (0..mlen)
                .map(|j| b'A' + (((mlen * 11 + j * 7) % 26) as u8))
                .collect();
            src.extend_from_slice(&pat);
            src.push(b'!');
            src.extend_from_slice(&pat);
            src.push(b'?');
        }
        let mut comp = vec![0u8; 64 << 10];
        let clen = enc.compress_into(&src, &mut comp);
        let mut out = Vec::with_capacity(src.len());
        dec.decompress(&comp[..clen], &mut out, Some(src.len()))
            .expect("decompress 4..128");
        assert_eq!(out, src);

        // PlainBytes mode==2 p1 interior fast-reject & 24-byte prefix ties.
        let mut pb = PlainBytes::default();
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut expected = Vec::new();
        for i in [500u32, 1, 9999, 2500, 1, 9999, 42, 7777] {
            let s = format!("{{\"key\": \"val_{i}\", \"num\": {i:07}}}");
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(s.as_bytes());
            expected.push(s.into_bytes());
        }
        // Add a 24-byte prefix tie with strictly smaller and strictly larger suffix.
        for s in [
            "{\"key\": \"val_1\", \"num\": 0000000}",
            "{\"key\": \"val_9999\", \"num\": 9999999}",
        ] {
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(s.as_bytes());
            expected.push(s.as_bytes().to_vec());
        }
        pb.push_staged_slices(&wire, &offs, &lens);
        let (mn, mx) = pb.min_max().unwrap();
        assert_eq!(mn, expected.iter().min().unwrap().as_slice());
        assert_eq!(mx, expected.iter().max().unwrap().as_slice());
    }

    #[test]
    fn plain_bytes_streaming_sealed_pages_match_unsealed_with_and_without_late_nulls() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::record::Field;
        use parquet::schema::types::{SchemaDescriptor, Type};
        use std::sync::Arc;

        let f0 = Arc::new(
            Type::primitive_type_builder("c_nonnull", parquet::basic::Type::BYTE_ARRAY)
                .with_converted_type(parquet::basic::ConvertedType::UTF8)
                .build()
                .unwrap(),
        );
        let f1 = Arc::new(
            Type::primitive_type_builder("c_latenull", parquet::basic::Type::BYTE_ARRAY)
                .with_converted_type(parquet::basic::ConvertedType::UTF8)
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![f0, f1])
                .build()
                .unwrap(),
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema));
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();

        let mut scratch = FastPageScratch::new_snappy().unwrap();
        let mut pb0 = PlainBytes::default();
        let mut pb1 = PlainBytes::default();
        let mut defs1: Vec<i16> = Vec::new();
        let mut exp0: Vec<String> = Vec::new();
        let mut exp1: Vec<Option<String>> = Vec::new();
        let pad = "x".repeat(90);

        // Push 3,600 rows (~430 KiB per column -> 3 sealed 128 KiB pages + small tail page).
        let nrows = 3_600usize;
        for batch in (0..nrows).step_by(200) {
            let end = (batch + 200).min(nrows);
            let mut wire = Vec::new();
            let mut offs = Vec::new();
            let mut lens = Vec::new();
            for i in batch..end {
                // Deliberately put global min in page 0 and global max in tail page.
                let s = if i == 5 {
                    format!("extra_text_row_000000_{pad}")
                } else if i == nrows - 2 {
                    format!("extra_text_row_999999_{pad}")
                } else {
                    format!("extra_text_row_{i:06}_{pad}")
                };
                offs.push(wire.len() as u32);
                lens.push(s.len() as u32);
                wire.extend_from_slice(s.as_bytes());
                exp0.push(s.clone());
                if i >= nrows - 20 && (i % 3 == 0) {
                    if defs1.is_empty() {
                        defs1.resize(i, 1);
                    }
                    defs1.push(0);
                    exp1.push(None);
                } else {
                    if !defs1.is_empty() {
                        defs1.push(1);
                    }
                    pb1.push(s.as_bytes());
                    exp1.push(Some(s));
                }
            }
            pb0.push_staged_slices(&wire, &offs, &lens);
            if pb0.len >= HEADROOM + (128 << 10) {
                let delta = pb0.seal_hot_pages(&mut scratch).unwrap();
                assert!(delta < 0, "compressible text page must shrink resident bytes");
            }
            if defs1.is_empty() && pb1.len >= HEADROOM + (128 << 10) {
                let delta = pb1.seal_hot_pages(&mut scratch).unwrap();
                assert!(delta < 0);
            }
        }
        assert!(pb0.sealed_pages_len > 0);
        assert!(pb1.sealed_pages_len > 0);
        assert!(!defs1.is_empty(), "col1 must exercise late NULLs after sealing");

        // Verify min/max stats survived page sealing & buf rewinds.
        let (mn0, mx0) = pb0.min_max().unwrap();
        assert_eq!(mn0, exp0.iter().min().unwrap().as_bytes());
        assert_eq!(mx0, exp0.iter().max().unwrap().as_bytes());

        let mut out = Vec::new();
        out.extend_from_slice(b"PAR1");
        let mut off = 4u64;
        let mut crc_state = (crc32fast::Hasher::new(), 4usize);
        crc_state.0.update(b"PAR1");
        let mut h0 = Some(false);
        let mut h1 = Some(false);
        let st0 = stats_bytes(&schema_descr.column(0), pb0.min_max(), 0);
        let nulls1 = (nrows - pb1.count) as u64;
        let st1 = stats_bytes(&schema_descr.column(1), pb1.min_max(), nulls1);
        let md0 = scratch
            .write_plain_bytes_column_direct(
                &mut out,
                &mut off,
                schema_descr.column(0),
                &mut pb0,
                &[],
                nrows,
                0,
                st0,
                &mut h0,
                Some(&mut crc_state),
            )
            .unwrap();
        let md1 = scratch
            .write_plain_bytes_column_direct(
                &mut out,
                &mut off,
                schema_descr.column(1),
                &mut pb1,
                &defs1,
                nrows,
                nulls1,
                st1,
                &mut h1,
                Some(&mut crc_state),
            )
            .unwrap();
        assert_eq!(md0.compression(), Compression::SNAPPY);
        assert_eq!(md1.compression(), Compression::SNAPPY);
        assert_eq!(crc_state.1, out.len());
        assert_eq!(crc_state.0.clone().finalize(), crc32fast::hash(&out));

        let rg_md = RowGroupMetaData::builder(schema_descr.clone())
            .set_num_rows(nrows as i64)
            .set_total_byte_size(md0.uncompressed_size() + md1.uncompressed_size())
            .set_column_metadata(vec![md0, md1])
            .set_file_offset(4)
            .set_ordinal(0)
            .build()
            .unwrap();
        finish_direct_parquet_file(&mut out, &mut off, schema_descr, &props, nrows as i64, vec![rg_md])
            .unwrap();

        let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), nrows as i64);
        let mut got0 = Vec::with_capacity(nrows);
        let mut got1 = Vec::with_capacity(nrows);
        for row in reader.get_row_iter(None).unwrap() {
            let row = row.unwrap();
            match row.get_column_iter().next().unwrap().1 {
                Field::Str(s) => got0.push(s.clone()),
                other => panic!("unexpected col0 {other:?}"),
            }
            match row.get_column_iter().nth(1).unwrap().1 {
                Field::Str(s) => got1.push(Some(s.clone())),
                Field::Null => got1.push(None),
                other => panic!("unexpected col1 {other:?}"),
            }
        }
        assert_eq!(got0, exp0);
        assert_eq!(got1, exp1);
    }

    #[test]
    fn byte_dict_persistent_across_row_groups_preserves_exact_per_rg_minmax_and_cached_dict_page()
    {
        use parquet::basic::{LogicalType, Repetition, Type as PhysicalType};
        use parquet::file::properties::WriterProperties;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::file::statistics::Statistics;
        use parquet::record::Field;
        use parquet::schema::types::{SchemaDescriptor, Type};

        let col = Arc::new(
            Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .with_logical_type(Some(LogicalType::String))
                .build()
                .unwrap(),
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![col])
                .build()
                .unwrap(),
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema));
        let props = Arc::new(WriterProperties::builder().build());
        let mut scratch = FastPageScratch::new_snappy().unwrap();

        let mut bd = ByteDict::default();
        bd.enable_persist();
        let pad = "P".repeat(90);

        let mut out = Vec::new();
        out.extend_from_slice(b"PAR1");
        let mut off = 4u64;
        let mut crc_state = (crc32fast::Hasher::new(), 4usize);
        crc_state.0.update(b"PAR1");
        let mut skip_hint = Some(false);
        let mut rgs = Vec::new();
        let mut expected_all = Vec::new();

        // RG 0: 300 rows with val_0000..val_0299
        for i in 0..300usize {
            let s = format!("val_{i:04}_{pad}");
            bd.push(s.as_bytes());
            expected_all.push(s);
        }
        bd.prepare_rg_minmax();
        let st0 = stats_bytes(&schema_descr.column(0), bd.min_max(), 0);
        let rg0_off = off as i64;
        let md0 = scratch
            .write_byte_dict_column_direct(
                &mut out,
                &mut off,
                schema_descr.column(0),
                &mut bd,
                &[],
                300,
                0,
                st0,
                &mut skip_hint,
                Some(&mut crc_state),
            )
            .unwrap();
        assert_eq!(bd.cached_dict_count, 300);
        rgs.push(
            RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(300)
                .set_total_byte_size(md0.uncompressed_size())
                .set_column_metadata(vec![md0])
                .set_file_offset(rg0_off)
                .set_ordinal(0)
                .build()
                .unwrap(),
        );
        bd.clear();
        assert_eq!(bd.dict_len(), 300, "persistent ByteDict must retain dictionary across RG clear");

        // RG 1: 100 rows using ONLY subset val_0100..val_0150 (no global min/max!)
        let mut rg1_min = String::new();
        let mut rg1_max = String::new();
        for i in 0..100usize {
            let v = 100 + (i % 51);
            let s = format!("val_{v:04}_{pad}");
            if i == 0 || s < rg1_min {
                rg1_min = s.clone();
            }
            if i == 0 || s > rg1_max {
                rg1_max = s.clone();
            }
            bd.push(s.as_bytes());
            expected_all.push(s);
        }
        bd.prepare_rg_minmax();
        let st1 = stats_bytes(&schema_descr.column(0), bd.min_max(), 0);
        let rg1_off = off as i64;
        let md1 = scratch
            .write_byte_dict_column_direct(
                &mut out,
                &mut off,
                schema_descr.column(0),
                &mut bd,
                &[],
                100,
                0,
                st1,
                &mut skip_hint,
                Some(&mut crc_state),
            )
            .unwrap();
        assert_eq!(bd.cached_dict_count, 300);
        match md1.statistics().unwrap() {
            Statistics::ByteArray(s) => {
                assert_eq!(s.min_bytes_opt().unwrap(), rg1_min.as_bytes());
                assert_eq!(s.max_bytes_opt().unwrap(), rg1_max.as_bytes());
            }
            other => panic!("unexpected stats {other:?}"),
        }
        rgs.push(
            RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(100)
                .set_total_byte_size(md1.uncompressed_size())
                .set_column_metadata(vec![md1])
                .set_file_offset(rg1_off)
                .set_ordinal(1)
                .build()
                .unwrap(),
        );
        bd.clear();

        // RG 2: 120 rows with val_0050..val_0349 (adds 50 new dictionary entries!)
        let mut rg2_min = String::new();
        let mut rg2_max = String::new();
        for i in 0..120usize {
            let v = if i < 50 { 300 + i } else { 50 + (i - 50) };
            let s = format!("val_{v:04}_{pad}");
            if i == 0 || s < rg2_min {
                rg2_min = s.clone();
            }
            if i == 0 || s > rg2_max {
                rg2_max = s.clone();
            }
            bd.push(s.as_bytes());
            expected_all.push(s);
        }
        bd.prepare_rg_minmax();
        let st2 = stats_bytes(&schema_descr.column(0), bd.min_max(), 0);
        let rg2_off = off as i64;
        let md2 = scratch
            .write_byte_dict_column_direct(
                &mut out,
                &mut off,
                schema_descr.column(0),
                &mut bd,
                &[],
                120,
                0,
                st2,
                &mut skip_hint,
                Some(&mut crc_state),
            )
            .unwrap();
        assert_eq!(bd.cached_dict_count, 350);
        match md2.statistics().unwrap() {
            Statistics::ByteArray(s) => {
                assert_eq!(s.min_bytes_opt().unwrap(), rg2_min.as_bytes());
                assert_eq!(s.max_bytes_opt().unwrap(), rg2_max.as_bytes());
            }
            other => panic!("unexpected stats {other:?}"),
        }
        rgs.push(
            RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(120)
                .set_total_byte_size(md2.uncompressed_size())
                .set_column_metadata(vec![md2])
                .set_file_offset(rg2_off)
                .set_ordinal(2)
                .build()
                .unwrap(),
        );
        assert_eq!(crc_state.1, out.len());
        assert_eq!(crc_state.0.clone().finalize(), crc32fast::hash(&out));

        finish_direct_parquet_file(&mut out, &mut off, schema_descr, &props, 520, rgs).unwrap();
        let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
        assert_eq!(reader.metadata().file_metadata().num_rows(), 520);
        let mut got = Vec::with_capacity(520);
        for row in reader.get_row_iter(None).unwrap() {
            match row.unwrap().get_column_iter().next().unwrap().1 {
                Field::Str(s) => got.push(s.clone()),
                other => panic!("unexpected {other:?}"),
            }
        }
        assert_eq!(got, expected_all);
    }

    #[test]
    fn byte_dict_run_only_never_persists_or_sorts_across_row_groups() {
        let pad85 = "Z".repeat(85);
        let mut pb_runs = PlainBytes::default();
        for k in 0..500usize {
            let s = format!("large_str_{:04}_{pad85}", k % 245);
            pb_runs.push_repeat(s.as_bytes(), 10);
        }
        let mut bd_ro = ByteDict::default();
        bd_ro.enable_persist();
        bd_ro.populate_from_plain(&pb_runs);
        assert!(
            bd_ro.run_only,
            "run_only 10-row-run column must stay run_only even when persist_enabled is true"
        );
        bd_ro.clear();
        assert!(bd_ro.run_only);
        assert_eq!(
            bd_ro.dict_len(),
            0,
            "run_only ByteDict must reset cleanly across row groups instead of persisting"
        );
    }

    #[test]
    fn byte_dict_push_tail_runs_never_over_resizes_dict_plain_with_headroom() {
        let mut bd = ByteDict::default();
        bd.run_only = true;
        bd.emit_runs = true;
        let wire = b"alpha_valbeta_val";
        let offs = [0u32, 9u32];
        let lens = [9u32, 8u32];
        let runs = [(0u16, 10u16), (1u16, 10u16)];
        bd.push_tail_runs(wire, &offs, &lens, &runs, false, 20);
        assert_eq!(bd.values_len(), 20);
        assert_eq!(bd.dict_len(), 2);
        assert_eq!(
            bd.min_max(),
            Some((&b"alpha_val"[..], &b"beta_val"[..]))
        );
        assert!(
            bd.dict_plain.capacity() <= 1024,
            "push_tail_runs must not over-resize dict_plain via 128 KiB grow_plain_buf: cap={}",
            bd.dict_plain.capacity()
        );
    }

    #[test]
    fn fast_snappy_rle_rep64_and_long_copy_roundtrip_extra_text_shape() {
        let mut raw = Vec::with_capacity(96 << 10);
        for i in 0..420usize {
            let rep_len = 64 + (i % 197); // spans 64..260 (hits <=64, <=192, and >192 copy paths)
            let mut s = format!("extra_text_row_{i}_").into_bytes();
            let ch = if i % 3 == 0 { b'x' } else if i % 3 == 1 { b'B' } else { b'0' };
            s.resize(s.len() + rep_len, ch);
            raw.extend_from_slice(&(s.len() as u32).to_le_bytes());
            raw.extend_from_slice(&s);
        }
        let mut codec = FastSnappy::new();
        let mut comp = Vec::new();
        let clen = codec.compress_into(&raw, &mut comp);
        assert!(clen * 5 < raw.len(), "expected >5x compression on RLE extra_text: {clen} vs {}", raw.len());
        let mut dec = create_codec(Compression::SNAPPY, &CodecOptions::default()).unwrap().unwrap();
        let mut out = Vec::new();
        dec.decompress(&comp[..clen], &mut out, Some(raw.len())).unwrap();
        assert_eq!(out, raw);
    }

    #[test]
    fn plain_bytes_64b_wildcopy_and_mode2_p1_interior_minmax_exact() {
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut expected = Vec::new();
        let samples = [
            r#"{"key": "val_5000", "num": 5000, "tag": "mid"}"#,
            r#"{"key": "val_1000", "num": 1000, "tag": "zzz"}"#,
            r#"{"key": "val_1000", "num": 1000, "tag": "aaa"}"#,
            r#"{"key": "val_9000", "num": 9000, "tag": "aaa"}"#,
            r#"{"key": "val_9000", "num": 9000, "tag": "zzz"}"#,
            r#"{"key": "val_4242", "num": 4242, "tag": "in1"}"#,
            r#"{"key": "val_7777", "num": 7777, "tag": "in2"}"#,
        ];
        for s in samples {
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(s.as_bytes());
            expected.push(s.as_bytes().to_vec());
        }
        let mut pb = PlainBytes::default();
        pb.push_staged_slices(&wire, &offs, &lens);
        let (mn, mx) = pb.min_max().unwrap();
        assert_eq!(mn, expected.iter().min().unwrap().as_slice());
        assert_eq!(mx, expected.iter().max().unwrap().as_slice());
        let mut pos = HEADROOM;
        let active = &pb.buf[..pb.len];
        for exp in &expected {
            let l = u32::from_le_bytes(active[pos..pos + 4].try_into().unwrap()) as usize;
            assert_eq!(&active[pos + 4..pos + 4 + l], exp.as_slice());
            pos += 4 + l;
        }
        assert_eq!(pos, pb.len);
    }

    #[test]
    fn byte_dict_and_prim64_non_truncating_dict_plain_reuse_across_rgs() {
        let mut bd = ByteDict::default();
        bd.run_only = true;
        bd.emit_runs = true;
        let mut p64 = PrimCol64::default();
        p64.use_dict = true;
        p64.run_only = true;
        p64.emit_runs = true;

        // RG 0: 3 runs; RG 1: 1 shorter run — must reuse backing buffers without exposing stale RG 0 tail.
        let wire0 = b"long_string_alpha_0001long_string_beta_0002long_string_gamma_0003";
        let offs0 = [0u32, 22u32, 43u32];
        let lens0 = [22u32, 21u32, 22u32];
        let runs0 = [(0u16, 10u16), (1u16, 10u16), (2u16, 10u16)];
        bd.push_tail_runs(wire0, &offs0, &lens0, &runs0, false, 30);
        p64.push_i64_tail_runs(&[100i64, -50i64, 42i64], &runs0, 30);
        assert_eq!(bd.dict_plain_bytes().len(), 4 + 22 + 4 + 21 + 4 + 22);
        assert_eq!(bd.dict_len(), 3);
        assert_eq!(bd.id_runs_slice(), &[(0, 10), (1, 10), (2, 10)]);
        assert_eq!(p64.dict_plain_bytes().len(), 24);
        assert_eq!(p64.id_runs_slice(), &[(0, 10), (1, 10), (2, 10)]);
        let bd_alloc_len = bd.dict_plain.len();
        let bd_doff_alloc = bd.dict_offs.len();
        let bd_ir_alloc = bd.id_runs.len();
        let p64_alloc_len = p64.dict_plain.len();
        let p64_ir_alloc = p64.id_runs.len();

        bd.clear();
        p64.clear();
        assert_eq!(bd.dict_plain_bytes().len(), 0);
        assert_eq!(bd.dict_len(), 0);
        assert_eq!(bd.id_runs_slice().len(), 0);
        assert_eq!(p64.dict_plain_bytes().len(), 0);
        assert_eq!(p64.id_runs_slice().len(), 0);
        assert_eq!(bd.dict_plain.len(), bd_alloc_len);
        assert_eq!(bd.dict_offs.len(), bd_doff_alloc);
        assert_eq!(bd.id_runs.len(), bd_ir_alloc);
        assert_eq!(p64.dict_plain.len(), p64_alloc_len);
        assert_eq!(p64.id_runs.len(), p64_ir_alloc);

        let wire1 = b"hi_1";
        let offs1 = [0u32];
        let lens1 = [4u32];
        let runs1 = [(0u16, 10u16)];
        bd.push_tail_runs(wire1, &offs1, &lens1, &runs1, false, 10);
        p64.push_i64_tail_runs(&[7i64], &runs1, 10);
        assert_eq!(bd.dict_plain_bytes().len(), 8);
        assert_eq!(bd.dict_len(), 1);
        assert_eq!(bd.id_runs_slice(), &[(0, 10)]);
        assert_eq!(bd.min_max(), Some((&b"hi_1"[..], &b"hi_1"[..])));
        assert_eq!(p64.dict_plain_bytes().len(), 8);
        assert_eq!(p64.id_runs_slice(), &[(0, 10)]);
        assert_eq!(p64.min_max_i64(), Some((7, 7)));
        assert_eq!(p64.to_i64_vec(), vec![7i64; 10]);
    }

    #[test]
    fn byte_dict_persists_5k_within_l2_cap_and_drops_10k_above_cap_plus_64b_eq() {
        let mut bd = ByteDict::default();
        bd.enable_persist();
        for i in 0..5_001usize {
            let s = if i == 0 {
                "UPD2".to_string()
            } else {
                format!("name_{}", i - 1)
            };
            bd.push(s.as_bytes());
        }
        // Add extra lookups so distinct/total ratio stays well below spill.
        for i in 0..15_000usize {
            let s = format!("name_{}", i % 5_000);
            bd.push(s.as_bytes());
        }
        assert_eq!(bd.dict_len(), 5_001);
        bd.prepare_rg_minmax();
        let mut scratch = FastPageScratch::new_snappy().unwrap();
        let schema_descr = std::sync::Arc::new(parquet::schema::types::SchemaDescriptor::new(
            std::sync::Arc::new(
                parquet::schema::types::Type::group_type_builder("schema")
                    .with_fields(vec![std::sync::Arc::new(
                        parquet::schema::types::Type::primitive_type_builder(
                            "s",
                            parquet::basic::Type::BYTE_ARRAY,
                        )
                        .with_repetition(parquet::basic::Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                    )])
                    .build()
                    .unwrap(),
            ),
        ));
        let mut out = Vec::new();
        let mut off = 4u64;
        let mut skip_hint = Some(false);
        let st = stats_bytes(&schema_descr.column(0), bd.min_max(), 0);
        scratch
            .write_byte_dict_column_direct(
                &mut out,
                &mut off,
                schema_descr.column(0),
                &mut bd,
                &[],
                20_001,
                0,
                st,
                &mut skip_hint,
                None,
            )
            .unwrap();
        assert_eq!(
            bd.cached_dict_count, 5_001,
            "5,001-entry <=16B dictionary (within L2 persist cap 6,144) must cache its compressed DictionaryPage"
        );
        bd.clear();
        assert!(
            bd.persisted && bd.dict_len() == 5_001,
            "5,001-entry short dictionary must persist across row groups"
        );

        // Part 2: 10,001 distinct short strings (> PERSIST_MAX_DICT_LEN = 6,144) must NOT persist
        // so Haswell 256 KiB L2 cache and 10k-entry sort overhead are avoided.
        let mut bd_hi = ByteDict::default();
        bd_hi.enable_persist();
        for i in 0..10_001usize {
            let s = if i == 0 {
                "UPD2".to_string()
            } else {
                format!("name_{}", i - 1)
            };
            bd_hi.push(s.as_bytes());
        }
        for i in 0..20_000usize {
            let s = format!("name_{}", i % 10_000);
            bd_hi.push(s.as_bytes());
        }
        assert_eq!(bd_hi.dict_len(), 10_001);
        bd_hi.clear();
        assert!(
            !bd_hi.persisted && bd_hi.dict_len() == 0,
            "10,001-entry dictionary (> PERSIST_MAX_DICT_LEN = 6,144) must reset instead of persisting"
        );

        // Verify 50..64-byte equality catches single-byte diffs in every interior position.
        for len in [49usize, 50, 55, 63, 64, 65, 80] {
            let a = vec![b'B'; len];
            assert!(eq_bytes_likely_equal(&a, &a));
            for pos in [0, 7, 8, 15, 16, 23, 24, 28, 31, 32, len - 25, len - 17, len - 9, len - 1] {
                if pos < len {
                    let mut b = a.clone();
                    b[pos] = b'X';
                    assert!(
                        !eq_bytes_likely_equal(&a, &b),
                        "eq_bytes_likely_equal missed diff at pos={pos} for len={len}"
                    );
                }
            }
        }
    }

    #[test]
    fn plain_bytes_seal_hot_pages_direct_in_place_handles_short_and_long_headers_and_preserves_slice_len() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::record::Field;

        let schema_descr = std::sync::Arc::new(parquet::schema::types::SchemaDescriptor::new(
            std::sync::Arc::new(
                parquet::schema::types::Type::group_type_builder("schema")
                    .with_fields(vec![std::sync::Arc::new(
                        parquet::schema::types::Type::primitive_type_builder(
                            "s",
                            parquet::basic::Type::BYTE_ARRAY,
                        )
                        .with_repetition(parquet::basic::Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                    )])
                    .build()
                    .unwrap(),
            ),
        ));
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut scratch = FastPageScratch::new_snappy().unwrap();

        // Case A: highly repetitive 128 KiB page compressing to < 8 KiB (2-byte varint header shift).
        // Case B: higher-entropy 128 KiB page compressing to >= 8 KiB (3-byte varint zero-shift).
        for (case_id, high_entropy) in [(0usize, false), (1usize, true)] {
            let mut pb = PlainBytes::default();
            let mut expected = Vec::new();
            for i in 0..2_600usize {
                let s = if high_entropy {
                    format!(
                        "user_{:07}_payload_{:08x}_{:08x}@example-{:03}.com",
                        i * 997,
                        i.wrapping_mul(2654435761) as u32,
                        (i * 17).wrapping_mul(2246822519) as u32,
                        i % 1000
                    )
                } else {
                    format!(
                        "extra_text_row_{:04}_{}",
                        i % 4,
                        "x".repeat(64)
                    )
                };
                pb.push(s.as_bytes());
                expected.push(s);
                if pb.len >= HEADROOM + (128 << 10) {
                    pb.seal_hot_pages(&mut scratch).unwrap();
                }
            }
            let sealed_alloc_len = pb.sealed_pages.len();
            assert!(sealed_alloc_len > 0, "case {case_id}: expected sealed pages");

            let mut out = b"PAR1".to_vec();
            let mut off = 4u64;
            let mut skip_hint = Some(false);
            let st = stats_bytes(&schema_descr.column(0), pb.min_max(), 0);
            let md = scratch
                .write_plain_bytes_column_direct(
                    &mut out,
                    &mut off,
                    schema_descr.column(0),
                    &mut pb,
                    &[],
                    expected.len(),
                    0,
                    st,
                    &mut skip_hint,
                    None,
                )
                .unwrap();
            let rg = RowGroupMetaData::builder(schema_descr.clone())
                .set_num_rows(expected.len() as i64)
                .set_total_byte_size(md.uncompressed_size())
                .set_column_metadata(vec![md])
                .set_file_offset(4)
                .set_ordinal(0)
                .build()
                .unwrap();
            finish_direct_parquet_file(
                &mut out,
                &mut off,
                schema_descr.clone(),
                &props,
                expected.len() as i64,
                vec![rg],
            )
            .unwrap();
            let reader = SerializedFileReader::new(Bytes::from(out)).unwrap();
            let mut got = Vec::with_capacity(expected.len());
            for row in reader.get_row_iter(None).unwrap() {
                match row.unwrap().get_column_iter().next().unwrap().1 {
                    Field::Str(s) => got.push(s.clone()),
                    Field::Bytes(b) => got.push(String::from_utf8(b.data().to_vec()).unwrap()),
                    other => panic!("unexpected {other:?}"),
                }
            }
            assert_eq!(got, expected, "case {case_id} roundtrip mismatch");

            pb.clear();
            assert_eq!(pb.sealed_pages_len, 0);
            assert_eq!(pb.resident_bytes(), 0);
            assert!(
                pb.sealed_pages.len() >= sealed_alloc_len,
                "case {case_id}: PlainBytes::clear must keep sealed_pages initialized len (got {}, had {})",
                pb.sealed_pages.len(),
                sealed_alloc_len
            );
        }
    }

    #[test]
    fn fast_snappy_first_16b_fast_exit_roundtrips_all_match_lengths_4_to_128() {
        let mut raw = Vec::with_capacity(80 << 10);
        // Deterministic pseudo-random base block (>4 KiB so compress_block_4k runs).
        let mut seed = 0x1234_5678_9abc_def0u64;
        for _ in 0..4096 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            raw.push((seed >> 56) as u8);
        }
        // Emit exact match lengths 4..=128 followed by unique mismatch bytes, including near 64 KiB boundary.
        for mlen in 4..=128usize {
            let start = raw.len();
            let src_off = (mlen * 19) % 2048;
            raw.extend_from_within(src_off..src_off + mlen);
            raw.push(raw[src_off + mlen].wrapping_add(1));
            raw.push((start & 0xFF) as u8 ^ 0xA5);
        }
        // Pad to right past 64 KiB boundary with repeated tail matches.
        while raw.len() < 65_530 {
            let tail = raw.len() - 40;
            let chunk: Vec<u8> = raw[tail..tail + 18].to_vec();
            raw.extend_from_slice(&chunk);
            raw.push((raw.len() as u8).wrapping_mul(37));
        }
        raw.extend_from_slice(b"TAIL_END_BYTES_12345");

        let mut codec = FastSnappy::new();
        let mut comp = Vec::new();
        let clen = codec.compress_into(&raw, &mut comp);
        let mut dec = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut out = Vec::new();
        dec.decompress(&comp[..clen], &mut out, Some(raw.len())).unwrap();
        assert_eq!(out, raw);
    }

    #[test]
    fn plain_bytes_mode2_min24_128b_wildcopy_and_p1_interior_exact() {
        let mut wire = Vec::new();
        let mut offs = Vec::new();
        let mut lens = Vec::new();
        let mut expected = Vec::new();
        // All entries >= 24 B and share p0 = "extra_te" so push_staged_slices enters
        // `if mode == 2 && min_vlen >= 24`, spanning <=32, 33..=64, 65..=128, and 129..=150 B,
        // plus 24-byte prefix ties and a tail entry with `off + 128 > wire.len()`.
        let specs: &[(u32, usize, &str)] = &[
            (5000, 10, "mid"),
            (1000, 20, "zzz"),
            (1000, 20, "aaa"),
            (9999, 60, "aaa"),
            (9999, 60, "zzz"),
            (4242, 4, "short26"),
            (7777, 85, "pad85"),
            (3333, 120, "pad120"),
            (6123, 100, "tail_near_wire_end"),
        ];
        for &(num, pad_len, tag) in specs {
            let s = format!(
                "extra_text_row_{num:04}_{tag}_{}",
                "x".repeat(pad_len)
            );
            assert!(s.len() >= 24);
            offs.push(wire.len() as u32);
            lens.push(s.len() as u32);
            wire.extend_from_slice(s.as_bytes());
            expected.push(s.into_bytes());
        }
        let mut pb = PlainBytes::default();
        pb.push_staged_slices(&wire, &offs, &lens);
        let (mn, mx) = pb.min_max().unwrap();
        assert_eq!(mn, expected.iter().min().unwrap().as_slice());
        assert_eq!(mx, expected.iter().max().unwrap().as_slice());
        let mut pos = HEADROOM;
        let active = &pb.buf[..pb.len];
        for (idx, exp) in expected.iter().enumerate() {
            let l = u32::from_le_bytes(active[pos..pos + 4].try_into().unwrap()) as usize;
            assert_eq!(l, exp.len(), "entry {idx} len mismatch");
            assert_eq!(&active[pos + 4..pos + 4 + l], exp.as_slice(), "entry {idx} bytes mismatch");
            pos += 4 + l;
        }
        assert_eq!(pos, pb.len);
    }
}
