//! MySQL connector: [`MySqlSource`] — a ROW source. MySQL has no COPY protocol, so
//! there is no byte-passthrough trick here: rows arrive through the regular wire
//! protocol and the worker DECODES each value straight off the binary protocol's raw
//! bytes (no typed-decode dispatch, no per-cell allocations) and ENCODES the lane's
//! wire format directly — ClickHouse RowBinary or Postgres binary COPY, no
//! intermediate text, no Arrow.

use super::{span_range, spans};
use crate::dialect::mysql::{is_binary_udt, my_ident, my_ident_path};
use crate::error::{Error, Result};
use crate::pipe::{Pipe, PipeBody, Pipes, Rows, Spans};
use crate::plan::{ColumnPlan, Delivered, Delta, Lane, LaneCol, TablePlan, WireFormat};
use crate::sink::Loader;
use crate::source::Source;
use crate::wire::arrowcol::{ArrowKind, BatchBuilder, CellVal};
use crate::wire::mytsv::tsv_escape;
use crate::wire::mywire::{self, MyWire};
use crate::wire::pgcopy as pgc;
use crate::wire::rowbinary::varint;
use sqlx::mysql::{MySqlPool, MySqlPoolOptions, MySqlRow};
use sqlx::Row;

/// How to decode a MySQL column and encode it as RowBinary.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum MyRb {
    I8,
    I16,
    I32,
    I64,
    U8,
    U16,
    U32,
    U64,
    F32,
    F64,
    /// DECIMAL(p≤38, s): arrives as text (MySQL sends NEWDECIMAL as a string) → exact
    /// scaled integer of `width` bytes.
    Dec {
        width: usize,
        scale: u32,
    },
    /// date → Date32 (days since Unix epoch).
    Date,
    /// datetime → DateTime64(6): wall time as the UTC session serves it.
    DateTime,
    /// timestamp → DateTime64(6,'UTC'): an absolute instant.
    TsUtc,
    /// char/varchar/*text/enum/set/json/time and DECIMAL p>38 → String.
    Str,
    /// binary/varbinary/*blob/bit → String (raw bytes).
    Bytes,
}

/// Exact 1-to-1 MySQL binary-protocol column -> ClickHouse physical column
/// `(MyRb, ch_nullable)` mapping for snapshot-accelerated CDC into ClickHouse.
/// Returns `None` on any binary/blob/bit/json/time column or width/scale
/// mismatch so the caller falls back cleanly to binlog draining.
pub(crate) fn cdc_my_rb_for(
    udt: &str,
    unsigned: bool,
    is_binary: bool,
    precision: Option<i32>,
    scale: Option<i32>,
    ch_type: &str,
) -> Option<(MyRb, bool)> {
    if is_binary {
        return None;
    }
    let (inner, ch_nullable) = match ch_type
        .strip_prefix("Nullable(")
        .and_then(|s| s.strip_suffix(')'))
    {
        Some(i) => (i.trim(), true),
        None => (ch_type.trim(), false),
    };
    let ty = match (udt, unsigned, inner) {
        ("tinyint", false, "Int8" | "Bool") => MyRb::I8,
        ("tinyint", true, "UInt8" | "Bool") => MyRb::U8,
        ("smallint", false, "Int16") => MyRb::I16,
        ("smallint", true, "UInt16") | ("year", _, "UInt16") => MyRb::U16,
        ("mediumint" | "int", false, "Int32") => MyRb::I32,
        ("mediumint" | "int", true, "UInt32") => MyRb::U32,
        ("bigint", false, "Int64") => MyRb::I64,
        ("bigint", true, "UInt64") => MyRb::U64,
        ("float", _, "Float32") => MyRb::F32,
        ("double", _, "Float64") => MyRb::F64,
        ("decimal", false, s) if s.starts_with("Decimal(") => {
            let (p, sc) = (precision?, scale?);
            if !(1..=38).contains(&p) || sc < 0 {
                return None;
            }
            let inner_dec = s.strip_prefix("Decimal(")?.strip_suffix(')')?;
            let (ps, scs) = inner_dec.split_once(',')?;
            let p_ch: i32 = ps.trim().parse().ok()?;
            let sc_ch: i32 = scs.trim().parse().ok()?;
            if p_ch != p || sc_ch != sc {
                return None;
            }
            MyRb::Dec {
                width: if p <= 9 {
                    4
                } else if p <= 18 {
                    8
                } else {
                    16
                },
                scale: sc as u32,
            }
        }
        ("date", _, "Date32") => MyRb::Date,
        ("datetime", _, "DateTime64(6)") => MyRb::DateTime,
        ("timestamp", _, s) if s.starts_with("DateTime64(6") => MyRb::TsUtc,
        (
            "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set",
            _,
            "String",
        ) => MyRb::Str,
        _ => return None,
    };
    Some((ty, ch_nullable))
}

/// How to encode one MySQL column as a Postgres binary-COPY field.
#[derive(Clone, Copy, Debug, PartialEq)]
enum PgEnc {
    SmallFromI8,
    SmallFromU8,
    Small,
    SmallFromYear,
    IntFromU16,
    Int,
    BigFromU32,
    Big,
    /// BIGINT UNSIGNED → numeric(20,0), exact.
    NumFromU64,
    F32,
    F64,
    /// DECIMAL of any precision: arrives as text, encodes as binary `numeric`, exact.
    NumStr,
    Date,
    Ts,
    TsTz,
    Text,
    /// JSON text → `jsonb` (version byte + text).
    JsonbText,
    Bytea,
}

/// (RowBinary decoder, delivery) for one MySQL column. The `unsigned` marker lives in
/// COLUMN_TYPE, not DATA_TYPE.
#[cfg(test)]
pub(crate) fn my_rb_ok_for_test(col: &ColumnPlan) -> bool {
    my_rb(col).is_ok()
}

fn my_rb(c: &ColumnPlan) -> Result<(MyRb, Delivered)> {
    let unsigned = c.native_ddl.as_deref().unwrap_or("").contains("unsigned");
    let int = |bytes: u8| Delivered::Int { bytes, unsigned };
    Ok(match c.udt.as_str() {
        "tinyint" if unsigned => (MyRb::U8, int(1)),
        "tinyint" => (MyRb::I8, int(1)),
        "smallint" if unsigned => (MyRb::U16, int(2)),
        "smallint" => (MyRb::I16, int(2)),
        "mediumint" | "int" if unsigned => (MyRb::U32, int(4)),
        "mediumint" | "int" => (MyRb::I32, int(4)),
        "bigint" if unsigned => (MyRb::U64, int(8)),
        "bigint" => (MyRb::I64, int(8)),
        "float" => (MyRb::F32, Delivered::Float32),
        "double" => (MyRb::F64, Delivered::Float64),
        "decimal" => match (c.precision, c.scale) {
            (Some(p), Some(s)) if p <= 38 => (
                MyRb::Dec {
                    width: if p <= 9 {
                        4
                    } else if p <= 18 {
                        8
                    } else {
                        16
                    },
                    scale: s as u32,
                },
                Delivered::Decimal {
                    p: p as u16,
                    s: s as u16,
                },
            ),
            // MySQL DECIMAL goes up to p=65 — beyond Decimal128 it rides as exact text.
            _ => (MyRb::Str, Delivered::Text),
        },
        "date" => (MyRb::Date, Delivered::Date),
        "datetime" => (MyRb::DateTime, Delivered::DateTime { utc: false }),
        // TIMESTAMP is UTC-normalized by the session (`SET time_zone = '+00:00'`).
        "timestamp" => (MyRb::TsUtc, Delivered::DateTime { utc: true }),
        "year" => (
            MyRb::U16,
            Delivered::Int {
                bytes: 2,
                unsigned: true,
            },
        ),
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
        | "json" | "time" => (MyRb::Str, Delivered::Text),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bit" => {
            (MyRb::Bytes, Delivered::Bytes)
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "mysql type '{other}' is not supported yet"
            )))
        }
    })
}

/// Delivery type for one MySQL column (shared with MySQL CDC `Layout` for
/// automatic Iceberg schema evolution).
pub(crate) fn my_pg_delivered(c: &ColumnPlan) -> Result<Delivered> {
    Ok(my_pg(c)?.1)
}

/// (Postgres binary-COPY encoder, delivery) for one MySQL column — lossless: unsigned
/// types widen, BIGINT UNSIGNED and any-precision DECIMAL go through exact `numeric`.
fn my_pg(c: &ColumnPlan) -> Result<(PgEnc, Delivered)> {
    let unsigned = c.native_ddl.as_deref().unwrap_or("").contains("unsigned");
    let int = |bytes: u8| Delivered::Int {
        bytes,
        unsigned: false,
    };
    Ok(match c.udt.as_str() {
        "tinyint" if unsigned => (PgEnc::SmallFromU8, int(2)),
        "tinyint" => (PgEnc::SmallFromI8, int(2)),
        "smallint" if unsigned => (PgEnc::IntFromU16, int(4)),
        "smallint" => (PgEnc::Small, int(2)),
        "mediumint" | "int" if unsigned => (PgEnc::BigFromU32, int(8)),
        "mediumint" | "int" => (PgEnc::Int, int(4)),
        "bigint" if unsigned => (PgEnc::NumFromU64, Delivered::Decimal { p: 20, s: 0 }),
        "bigint" => (PgEnc::Big, int(8)),
        "float" => (PgEnc::F32, Delivered::Float32),
        "double" => (PgEnc::F64, Delivered::Float64),
        "decimal" => match (c.precision, c.scale) {
            (Some(p), Some(s)) => (
                PgEnc::NumStr,
                Delivered::Decimal {
                    p: p as u16,
                    s: s as u16,
                },
            ),
            _ => (PgEnc::NumStr, Delivered::Decimal { p: 0, s: 0 }),
        },
        "date" => (PgEnc::Date, Delivered::Date),
        "datetime" => (PgEnc::Ts, Delivered::DateTime { utc: false }),
        "timestamp" => (PgEnc::TsTz, Delivered::DateTime { utc: true }),
        "year" => (PgEnc::SmallFromYear, int(2)),
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
        | "time" => (PgEnc::Text, Delivered::Text),
        "json" => (PgEnc::JsonbText, Delivered::Json),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bit" => {
            (PgEnc::Bytea, Delivered::Bytes)
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "mysql type '{other}' is not supported yet"
            )))
        }
    })
}

/// How to decode a MySQL binary-protocol cell STRAIGHT into an Arrow column
/// builder — the read path's direct lane ([`MySqlSource::run_arrow_read`]).
/// No intermediate COPY stream: one dispatch and at most one copy per cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MyAr {
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    /// BIGINT UNSIGNED — exact as Decimal128(20,0), mirroring `my_pg`.
    U64Dec,
    F32,
    F64,
    /// NEWDECIMAL ASCII text → scaled i128, ONE conversion (the COPY lane
    /// pays text → pg-numeric groups → i128).
    Dec {
        scale: u32,
    },
    Date,
    /// DATETIME and TIMESTAMP decode identically (session is UTC-pinned);
    /// only the delivered tag differs.
    DateTime,
    Year,
    Str,
    Bin,
}

/// (direct-Arrow decoder, delivery) for one MySQL column. Deliveries MIRROR
/// [`my_pg`] exactly (asserted by test) — the read schema must not depend on
/// which lane runs.
pub(crate) fn my_ar(c: &ColumnPlan) -> Result<(MyAr, Delivered)> {
    let unsigned = c.native_ddl.as_deref().unwrap_or("").contains("unsigned");
    let int = |bytes: u8| Delivered::Int {
        bytes,
        unsigned: false,
    };
    Ok(match c.udt.as_str() {
        "tinyint" if unsigned => (MyAr::U8, int(2)),
        "tinyint" => (MyAr::I8, int(2)),
        "smallint" if unsigned => (MyAr::U16, int(4)),
        "smallint" => (MyAr::I16, int(2)),
        "mediumint" | "int" if unsigned => (MyAr::U32, int(8)),
        "mediumint" | "int" => (MyAr::I32, int(4)),
        "bigint" if unsigned => (MyAr::U64Dec, Delivered::Decimal { p: 20, s: 0 }),
        "bigint" => (MyAr::I64, int(8)),
        "float" => (MyAr::F32, Delivered::Float32),
        "double" => (MyAr::F64, Delivered::Float64),
        "decimal" => match (c.precision, c.scale) {
            (Some(p), Some(s)) => (
                MyAr::Dec {
                    scale: s.max(0) as u32,
                },
                Delivered::Decimal {
                    p: p as u16,
                    s: s as u16,
                },
            ),
            // arrow_kind(None) — the read planner rewrites the column to
            // longtext before encoders derive; this arm is a parity mirror.
            _ => (MyAr::Str, Delivered::Decimal { p: 0, s: 0 }),
        },
        "date" => (MyAr::Date, Delivered::Date),
        "datetime" => (MyAr::DateTime, Delivered::DateTime { utc: false }),
        "timestamp" => (MyAr::DateTime, Delivered::DateTime { utc: true }),
        "year" => (MyAr::Year, int(2)),
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
        | "time" => (MyAr::Str, Delivered::Text),
        // Parity mirror — rewritten to longtext by the read planner.
        "json" => (MyAr::Str, Delivered::Json),
        "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bit" => {
            (MyAr::Bin, Delivered::Bytes)
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "mysql type '{other}' is not supported yet"
            )))
        }
    })
}

/// Fixed-width little-endian read with a loud width check (cold on the
/// error path; the happy path compiles to one unaligned load).
#[inline]
/// `(MIN, MAX)` of a cursor column as text → i64 bounds, when both parse and
/// fit. `None` when a bound does not parse OR exceeds i64 (a BIGINT UNSIGNED
/// tail): the caller then falls back to the single full read. The text form
/// exists because sqlx refuses to decode MIN/MAX of an UNSIGNED column into
/// Option<i64> (review round 2 P1-5).
fn cursor_bounds(lo: Option<&str>, hi: Option<&str>) -> Option<(i64, i64)> {
    let l = lo?.parse::<i128>().ok()?;
    let h = hi?.parse::<i128>().ok()?;
    Some((i64::try_from(l).ok()?, i64::try_from(h).ok()?))
}

fn le<const N: usize>(b: &[u8]) -> Result<[u8; N]> {
    b.try_into()
        .map_err(|_| Error::Transfer(format!("mysql cell width {} (want {N})", b.len())))
}

/// One non-NULL binary-protocol cell → the column's [`CellVal`].
#[inline]
fn ar_cell<'a>(b: &'a [u8], enc: MyAr) -> Result<CellVal<'a>> {
    Ok(match enc {
        MyAr::I8 => CellVal::I16(i8::from_le_bytes(le::<1>(b)?) as i16),
        MyAr::U8 => CellVal::I16(le::<1>(b)?[0] as i16),
        MyAr::I16 => CellVal::I16(i16::from_le_bytes(le::<2>(b)?)),
        MyAr::U16 => CellVal::I32(u16::from_le_bytes(le::<2>(b)?) as i32),
        MyAr::I32 => CellVal::I32(i32::from_le_bytes(le::<4>(b)?)),
        MyAr::U32 => CellVal::I64(u32::from_le_bytes(le::<4>(b)?) as i64),
        MyAr::I64 => CellVal::I64(i64::from_le_bytes(le::<8>(b)?)),
        MyAr::U64Dec => CellVal::Dec128(u64::from_le_bytes(le::<8>(b)?) as i128),
        MyAr::F32 => CellVal::F32(f32::from_le_bytes(le::<4>(b)?)),
        MyAr::F64 => CellVal::F64(f64::from_le_bytes(le::<8>(b)?)),
        MyAr::Dec { scale } => CellVal::Dec128(dec_bytes_to_scaled_i128(b, scale)?),
        MyAr::Date => CellVal::DateDays(bin_date_days(b)? as i32),
        MyAr::DateTime => CellVal::TsMicros(bin_datetime_micros(b)?),
        MyAr::Year => CellVal::I16(u16::from_le_bytes(le::<2>(b)?) as i16),
        MyAr::Str => CellVal::Str(b),
        MyAr::Bin => CellVal::Bin(b),
    })
}

/// Exact text-decimal → integer scaled to `scale` places ("1234.5678", 4 → 12345678).
/// Operates on raw ASCII bytes — the hot path hands wire bytes straight in, no String.
fn dec_bytes_to_scaled_i128(s: &[u8], scale: u32) -> Result<i128> {
    let bad = || {
        Error::Transfer(format!(
            "malformed decimal '{}'",
            String::from_utf8_lossy(s)
        ))
    };
    let (neg, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, s),
    };
    let dot = digits.iter().position(|&b| b == b'.');
    let (int_part, frac_part) = match dot {
        Some(p) => (&digits[..p], &digits[p + 1..]),
        None => (digits, &[][..]),
    };
    let mut acc: i128 = 0;
    for &c in int_part {
        if !c.is_ascii_digit() {
            return Err(bad());
        }
        acc = acc
            .checked_mul(10)
            .and_then(|a| a.checked_add((c - b'0') as i128))
            .ok_or_else(bad)?;
    }
    for i in 0..scale as usize {
        let d = frac_part.get(i).copied().unwrap_or(b'0');
        if !d.is_ascii_digit() {
            return Err(bad());
        }
        acc = acc
            .checked_mul(10)
            .and_then(|a| a.checked_add((d - b'0') as i128))
            .ok_or_else(bad)?;
    }
    // Digits beyond the declared scale would mean silent truncation — MySQL doesn't
    // store them for a DECIMAL(p,s) column, so anything here is a real inconsistency.
    if frac_part.len() > scale as usize && frac_part[scale as usize..].iter().any(|&b| b != b'0') {
        return Err(bad());
    }
    Ok(if neg { -acc } else { acc })
}

/// Fast single-pass 64-bit ASCII decimal parser for `DECIMAL(p, s)` with
/// `p <= 18` (`width <= 8`). Avoids `i128` multiply/overflow math on every
/// digit; falls back to [`dec_bytes_to_scaled_i128`] for >18 digits so
/// exactness and overflow checks remain identical.
#[cold]
#[inline(never)]
fn dec_bytes_to_scaled_i64(s: &[u8], scale: u32) -> Result<i64> {
    if s.len() > 20 || scale > 18 {
        let v = dec_bytes_to_scaled_i128(s, scale)?;
        return i64::try_from(v).map_err(|_| {
            Error::Transfer(format!("decimal '{}' overflows i64", String::from_utf8_lossy(s)))
        });
    }
    let bad = || {
        Error::Transfer(format!(
            "malformed decimal '{}'",
            String::from_utf8_lossy(s)
        ))
    };
    let (neg, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, s),
    };
    let mut acc: u64 = 0;
    let mut ndigits: u32 = 0;
    let mut i = 0;
    let len = digits.len();
    while i < len {
        let c = digits[i];
        if c == b'.' {
            i += 1;
            break;
        }
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return Err(bad());
        }
        if ndigits < 18 {
            acc = acc * 10 + d as u64;
        } else {
            acc = acc
                .checked_mul(10)
                .and_then(|a| a.checked_add(d as u64))
                .ok_or_else(bad)?;
        }
        ndigits += 1;
        i += 1;
    }
    let frac = &digits[i..];
    let flen = frac.len();
    let sc = scale as usize;
    let take = flen.min(sc);
    for &c in &frac[..take] {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return Err(bad());
        }
        if ndigits < 18 {
            acc = acc * 10 + d as u64;
        } else {
            acc = acc
                .checked_mul(10)
                .and_then(|a| a.checked_add(d as u64))
                .ok_or_else(bad)?;
        }
        ndigits += 1;
    }
    for _ in take..sc {
        if ndigits < 18 {
            acc *= 10;
        } else {
            acc = acc.checked_mul(10).ok_or_else(bad)?;
        }
        ndigits += 1;
    }
    if flen > sc && frac[sc..].iter().any(|&b| b != b'0') {
        return Err(bad());
    }
    if neg {
        if acc == (i64::MAX as u64) + 1 {
            Ok(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Ok(-(acc as i64))
        } else {
            Err(bad())
        }
    } else if acc <= i64::MAX as u64 {
        Ok(acc as i64)
    } else {
        Err(bad())
    }
}

/// SWAR 4-ASCII-digit parser on a little-endian `u32`: validates all 4 bytes are
/// `'0'..='9'` in parallel (zero branches per digit) and returns `0..=9999`.
#[inline(always)]
fn parse_4digits_u32(w: u32) -> Option<u64> {
    let d = w.wrapping_sub(0x3030_3030);
    if ((d | 0x3939_3939u32.wrapping_sub(w)) & 0x8080_8080) != 0 {
        return None;
    }
    let pairs = ((d & 0x00FF_00FF) * 10) + ((d >> 8) & 0x00FF_00FF);
    Some((((pairs & 0x0000_FFFF) * 100) + (pairs >> 16)) as u64)
}

#[inline(always)]
fn parse_4digits_swar(b: &[u8; 4]) -> Option<u64> {
    parse_4digits_u32(u32::from_le_bytes(*b))
}

/// Branchless SWAR fast-path decimal parser for MySQL binary-protocol NEWDECIMAL
/// values with fixed `.dddd` fractional digits (`p <= 18`), falling back to
/// [`dec_bytes_to_scaled_i64`] on non-canonical spellings or `i64::MIN`.
#[inline(always)]
fn dec_i64_fast(b: &[u8], scale: u32) -> Result<i64> {
    let sc = scale as usize;
    if sc > 0 && b.len() > sc + 1 && b.len() <= 20 {
        let dot_pos = b.len() - 1 - sc;
        if b[dot_pos] == b'.' {
            let (neg, start) = match b[0] {
                b'-' => (true, 1usize),
                b'+' => (false, 1usize),
                _ => (false, 0usize),
            };
            if dot_pos > start && (b.len() - start - 1) <= 18 {
                let mut acc: u64 = 0;
                let mut ok = true;
                let mut bad_digit = 0u8;
                let int_s = &b[start..dot_pos];
                let ilen = int_s.len();
                if ilen <= 4 {
                    let lo_w: u32 = match ilen {
                        1 => 0x0030_3030 | ((int_s[0] as u32) << 24),
                        2 => {
                            0x0000_3030
                                | ((u16::from_le_bytes([int_s[0], int_s[1]]) as u32) << 16)
                        }
                        3 => {
                            0x0000_0030
                                | ((int_s[0] as u32) << 8)
                                | ((u16::from_le_bytes([int_s[1], int_s[2]]) as u32) << 16)
                        }
                        _ => u32::from_le_bytes([int_s[0], int_s[1], int_s[2], int_s[3]]),
                    };
                    if let Some(lo) = parse_4digits_u32(lo_w) {
                        acc = lo;
                    } else {
                        ok = false;
                    }
                } else if ilen <= 8 {
                    let w8: u64 = if ilen == 8 {
                        u64::from_le_bytes(int_s[..8].try_into().unwrap())
                    } else {
                        let pad_bits = (8 - ilen) * 8;
                        let hi4 =
                            u32::from_le_bytes([int_s[0], int_s[1], int_s[2], int_s[3]]) as u64;
                        let lo4 = u32::from_le_bytes([
                            int_s[ilen - 4],
                            int_s[ilen - 3],
                            int_s[ilen - 2],
                            int_s[ilen - 1],
                        ]) as u64;
                        (0x3030_3030_3030_3030u64 >> (ilen * 8))
                            | (hi4 << pad_bits)
                            | (lo4 << 32)
                    };
                    if let (Some(hi), Some(lo)) = (
                        parse_4digits_u32(w8 as u32),
                        parse_4digits_u32((w8 >> 32) as u32),
                    ) {
                        acc = hi * 10_000 + lo;
                    } else {
                        ok = false;
                    }
                } else {
                    let mut i = 0usize;
                    while i + 4 <= ilen {
                        if let Some(chunk) = parse_4digits_swar(int_s[i..i + 4].try_into().unwrap())
                        {
                            acc = acc * 10_000 + chunk;
                            i += 4;
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        while i < ilen {
                            let d = int_s[i].wrapping_sub(b'0');
                            bad_digit |= d.saturating_sub(9);
                            acc = acc * 10 + (d as u64);
                            i += 1;
                        }
                    }
                }
                if ok {
                    let frac_s = &b[dot_pos + 1..];
                    if sc == 4 {
                        if let Some(chunk) =
                            parse_4digits_swar(frac_s[..4].try_into().unwrap())
                        {
                            acc = acc * 10_000 + chunk;
                        } else {
                            ok = false;
                        }
                    } else if sc == 2 {
                        let w2 = 0x0000_3030u32
                            | ((u16::from_le_bytes([frac_s[0], frac_s[1]]) as u32) << 16);
                        if let Some(chunk) = parse_4digits_u32(w2) {
                            acc = acc * 100 + chunk;
                        } else {
                            ok = false;
                        }
                    } else {
                        let mut j = 0usize;
                        while j + 4 <= frac_s.len() {
                            if let Some(chunk) =
                                parse_4digits_swar(frac_s[j..j + 4].try_into().unwrap())
                            {
                                acc = acc * 10_000 + chunk;
                                j += 4;
                            } else {
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            while j < frac_s.len() {
                                let d = frac_s[j].wrapping_sub(b'0');
                                bad_digit |= d.saturating_sub(9);
                                acc = acc * 10 + (d as u64);
                                j += 1;
                            }
                        }
                    }
                    if ok && bad_digit == 0 {
                        return Ok(if neg { -(acc as i64) } else { acc as i64 });
                    }
                }
            }
        }
    }
    dec_bytes_to_scaled_i64(b, scale)
}

const fn days_from_civil_const(y: i32, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y } as i64;
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = ((m as i64) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + (d as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Precomputed days since 1970-01-01 for Jan 1 of years 1900..=2155 (`1 KiB`
/// L1-resident table: eliminates `DateCache` thrashing when rows carry multiple
/// distinct date/datetime columns).
const YEAR_DAYS_1900_2155: [i32; 256] = {
    let mut t = [0i32; 256];
    let mut i = 0usize;
    while i < 256 {
        t[i] = days_from_civil_const(1900 + i as i32, 1, 1) as i32;
        i += 1;
    }
    t
};

const MONTH_OFFSET_COMMON: [i32; 13] = [0, 0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];
const MONTH_OFFSET_LEAP: [i32; 13] = [0, 0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335];

#[inline(always)]
fn days_from_civil_fast(y: i32, m: u32, d: u32) -> i64 {
    if (1900..=2155).contains(&y) && (1..=12).contains(&m) {
        let leap = (y & 3 == 0) && (y != 1900) && (y != 2100);
        let moff = if leap {
            MONTH_OFFSET_LEAP[m as usize]
        } else {
            MONTH_OFFSET_COMMON[m as usize]
        };
        return (YEAR_DAYS_1900_2155[(y - 1900) as usize] + moff + (d as i32 - 1)) as i64;
    }
    days_from_civil(y, m, d)
}

#[cold]
fn partial_date_err(b: &[u8]) -> Error {
    Error::Transfer(format!(
        "partial binary DATE {:04}-{:02}-{:02} (month or day 0) has no calendar day — \
         fix the source rows, or read the column as text (CAST(col AS CHAR))",
        u16::from_le_bytes([b[1], b[2]]),
        b[3],
        b[4]
    ))
}

#[inline(always)]
fn bin_date_days_fast(b: &[u8]) -> Result<i32> {
    if b.len() < 5 || b[0] < 4 {
        return Err(Error::Transfer("malformed/zero binary DATE".into()));
    }
    let m = b[3];
    let d = b[4];
    if m == 0 || d == 0 {
        return Err(partial_date_err(b));
    }
    let y = u16::from_le_bytes([b[1], b[2]]) as i32;
    Ok(days_from_civil_fast(y, m as u32, d as u32) as i32)
}

#[inline(always)]
fn bin_datetime_micros_fast(b: &[u8]) -> Result<i64> {
    let l = *b
        .first()
        .ok_or_else(|| Error::Transfer("malformed/zero binary DATETIME".into()))?;
    if l == 11 && b.len() >= 12 {
        let m = b[3];
        let d = b[4];
        if m == 0 || d == 0 {
            return Err(partial_date_err(b));
        }
        let y = u16::from_le_bytes([b[1], b[2]]) as i32;
        let days = days_from_civil_fast(y, m as u32, d as u32);
        let secs = b[5] as i64 * 3600 + b[6] as i64 * 60 + b[7] as i64;
        let micros = u32::from_le_bytes([b[8], b[9], b[10], b[11]]) as i64;
        return Ok((days * 86_400 + secs) * 1_000_000 + micros);
    }
    if l == 7 && b.len() >= 8 {
        let m = b[3];
        let d = b[4];
        if m == 0 || d == 0 {
            return Err(partial_date_err(b));
        }
        let y = u16::from_le_bytes([b[1], b[2]]) as i32;
        let days = days_from_civil_fast(y, m as u32, d as u32);
        let secs = b[5] as i64 * 3600 + b[6] as i64 * 60 + b[7] as i64;
        return Ok((days * 86_400 + secs) * 1_000_000);
    }
    bin_datetime_micros(b)
}

/// Days from the Unix epoch for a civil date (Howard Hinnant's algorithm) — the hot
/// path avoids chrono and uses a 12-entry month-offset table + division-free fast
/// path for years 1600..2399.
#[cold]
#[inline(never)]
fn days_from_civil(y: i32, m: u32, d: u32) -> i64 {
    const MONTH_DOY: [i64; 12] = [306, 337, 0, 31, 61, 92, 122, 153, 184, 214, 245, 275];
    let y = if m <= 2 { y - 1 } else { y } as i64;
    let doy = if (1..=12).contains(&m) {
        MONTH_DOY[(m - 1) as usize] + (d as i64) - 1
    } else {
        let mp = ((m as i64) + 9) % 12;
        (153 * mp + 2) / 5 + (d as i64) - 1
    };
    let (era, yoe) = if (1600..2000).contains(&y) {
        (4, y - 1600)
    } else if (2000..2400).contains(&y) {
        (5, y - 2000)
    } else {
        let e = if y >= 0 { y } else { y - 399 } / 400;
        (e, y - e * 400)
    };
    let yoe_div_100 = if yoe < 100 {
        0
    } else if yoe < 200 {
        1
    } else if yoe < 300 {
        2
    } else {
        3
    };
    let doe = yoe * 365 + (yoe >> 2) - yoe_div_100 + doy;
    era * 146_097 + doe - 719_468
}

/// MySQL binary-protocol DATE payload `[len][year u16 LE][month][day]` → days since
/// the Unix epoch. Zero-length = the invalid zero date; refuse it.
#[cold]
#[inline(never)]
fn bin_date_days(b: &[u8]) -> Result<i64> {
    if b.len() < 5 || b[0] < 4 {
        return Err(Error::Transfer("malformed/zero binary DATE".into()));
    }
    // A partial date ('2024-05-00', accepted under MariaDB's default
    // sql_mode) has no calendar day: day 0 folded into the last day of the
    // previous month, 2024-04-30, silently (MASTER M-41).
    if b[3] == 0 || b[4] == 0 {
        return Err(Error::Transfer(format!(
            "partial binary DATE {:04}-{:02}-{:02} (month or day 0) has no calendar day — \
             fix the source rows, or read the column as text (CAST(col AS CHAR))",
            u16::from_le_bytes([b[1], b[2]]),
            b[3],
            b[4]
        )));
    }
    let y = u16::from_le_bytes([b[1], b[2]]) as i32;
    Ok(days_from_civil(y, b[3] as u32, b[4] as u32))
}

/// MySQL binary-protocol DATETIME/TIMESTAMP payload
/// `[len][year u16][month][day][hour][min][sec][micros u32]` (len ∈ 4/7/11) → Unix
/// micros. The session runs UTC, so this is absolute for TIMESTAMP and wall-as-UTC for
/// DATETIME.
#[cold]
#[inline(never)]
fn bin_datetime_micros(b: &[u8]) -> Result<i64> {
    if b.is_empty() || b[0] < 4 || b.len() < 1 + b[0] as usize {
        return Err(Error::Transfer("malformed/zero binary DATETIME".into()));
    }
    let days = bin_date_days(b)?;
    let (mut secs, mut micros) = (0i64, 0i64);
    if b[0] >= 7 {
        secs = b[5] as i64 * 3600 + b[6] as i64 * 60 + b[7] as i64;
    }
    if b[0] >= 11 {
        micros = u32::from_le_bytes([b[8], b[9], b[10], b[11]]) as i64;
    }
    Ok((days * 86_400 + secs) * 1_000_000 + micros)
}

/// Raw wire bytes for column `i`, or None for NULL. sqlx's `query()` always prepares,
/// so rows arrive in the BINARY protocol whose per-column slices sqlx has already cut —
/// `try_get_raw` hands them over without the typed-decode dispatch or the per-cell
/// String/Vec allocations that `try_get::<T>` pays (150M cells at 10M rows).
fn raw_cell(row: &MySqlRow, i: usize) -> Result<Option<&[u8]>> {
    use sqlx::ValueRef;
    let v =
        sqlx::Row::try_get_raw(row, i).map_err(|e| Error::Transfer(format!("column {i}: {e}")))?;
    if v.is_null() {
        return Ok(None);
    }
    let b: &[u8] = sqlx::Decode::<sqlx::MySql>::decode(v)
        .map_err(|e| Error::Transfer(format!("column {i} bytes: {e}")))?;
    Ok(Some(b))
}

fn want(b: &[u8], w: usize, i: usize) -> Result<()> {
    if b.len() != w {
        return Err(Error::Transfer(format!(
            "column {i}: width {} != {w}",
            b.len()
        )));
    }
    Ok(())
}

/// Encode one column as RowBinary straight from the wire bytes (`cell` comes
/// from sqlx's [`raw_cell`] or the raw plane's [`walk_raw_cells`] — same
/// slices either way). MySQL's binary protocol stores ints/floats
/// little-endian fixed-width — exactly RowBinary's layout, so those are pure
/// copies.
fn encode_value(
    cell: Option<&[u8]>,
    i: usize,
    ty: MyRb,
    nullable: bool,
    out: &mut Vec<u8>,
) -> Result<()> {
    let Some(b) = cell else {
        if !nullable {
            return Err(Error::Transfer(format!("NULL in non-nullable column {i}")));
        }
        out.push(1);
        return Ok(());
    };
    if nullable {
        out.push(0);
    }
    match ty {
        MyRb::I8 | MyRb::U8 => {
            want(b, 1, i)?;
            out.extend_from_slice(b);
        }
        MyRb::I16 | MyRb::U16 => {
            want(b, 2, i)?;
            out.extend_from_slice(b);
        }
        MyRb::I32 | MyRb::U32 | MyRb::F32 => {
            want(b, 4, i)?;
            out.extend_from_slice(b);
        }
        MyRb::I64 | MyRb::U64 | MyRb::F64 => {
            want(b, 8, i)?;
            out.extend_from_slice(b);
        }
        MyRb::Dec { width, scale } => {
            let v = dec_bytes_to_scaled_i128(b, scale)?;
            match width {
                4 => out.extend((v as i32).to_le_bytes()),
                8 => out.extend((v as i64).to_le_bytes()),
                _ => out.extend(v.to_le_bytes()),
            }
        }
        MyRb::Date => out.extend((bin_date_days(b)? as i32).to_le_bytes()),
        MyRb::DateTime | MyRb::TsUtc => out.extend(bin_datetime_micros(b)?.to_le_bytes()),
        MyRb::Str | MyRb::Bytes => {
            varint(b.len() as u64, out);
            out.extend_from_slice(b);
        }
    }
    Ok(())
}

/// Pre-compiled instruction tape for MySQL binary-row → ClickHouse RowBinary
/// transcoding on non-null rows, writing into an L1 stack scratch slice so
/// zero per-cell `Vec` capacity branches execute.
#[derive(Clone, Copy, Debug)]
enum RbOp {
    /// Contiguous run of non-nullable fixed-width columns totaling `usize` bytes.
    NonNullFixed(usize),
    NullFixed1,
    NullFixed2,
    NullFixed4,
    NullFixed8,
    /// Fused 4-column nullable fixed numeric sequence `(2B, 4B, 8B, 8B)` =
    /// 22 wire bytes -> 26 RowBinary bytes in a single bounds check.
    NullFixed2488,
    NonNullStr,
    NullStr,
    Dec32 {
        scale: u32,
        nullable: bool,
    },
    Dec64 {
        scale: u32,
        nullable: bool,
    },
    Dec128 {
        scale: u32,
        nullable: bool,
    },
    Date {
        nullable: bool,
    },
    DateTime64 {
        nullable: bool,
    },
}

#[derive(Clone)]
pub(crate) struct RbPlan {
    pub(crate) cols: Vec<(MyRb, bool)>,
    ops: Vec<RbOp>,
    pub(crate) bm_len: usize,
    pub(crate) max_row_expansion: usize,
}

impl RbPlan {
    pub(crate) fn compile(cols: Vec<(MyRb, bool)>) -> Self {
        let fixed_width = |ty: MyRb| -> Option<usize> {
            match ty {
                MyRb::I8 | MyRb::U8 => Some(1),
                MyRb::I16 | MyRb::U16 => Some(2),
                MyRb::I32 | MyRb::U32 | MyRb::F32 => Some(4),
                MyRb::I64 | MyRb::U64 | MyRb::F64 => Some(8),
                _ => None,
            }
        };
        let mut ops = Vec::with_capacity(cols.len());
        let mut i = 0usize;
        while i < cols.len() {
            let (ty, nullable) = cols[i];
            if !nullable {
                if let Some(mut run) = fixed_width(ty) {
                    let mut j = i + 1;
                    while j < cols.len() && !cols[j].1 {
                        if let Some(w) = fixed_width(cols[j].0) {
                            run += w;
                            j += 1;
                        } else {
                            break;
                        }
                    }
                    ops.push(RbOp::NonNullFixed(run));
                    i = j;
                    continue;
                }
            } else if i + 4 <= cols.len()
                && cols[i].1
                && cols[i + 1].1
                && cols[i + 2].1
                && cols[i + 3].1
                && fixed_width(cols[i].0) == Some(2)
                && fixed_width(cols[i + 1].0) == Some(4)
                && fixed_width(cols[i + 2].0) == Some(8)
                && fixed_width(cols[i + 3].0) == Some(8)
            {
                ops.push(RbOp::NullFixed2488);
                i += 4;
                continue;
            }

            let op = match (ty, nullable) {
                (MyRb::I8 | MyRb::U8, true) => RbOp::NullFixed1,
                (MyRb::I16 | MyRb::U16, true) => RbOp::NullFixed2,
                (MyRb::I32 | MyRb::U32 | MyRb::F32, true) => RbOp::NullFixed4,
                (MyRb::I64 | MyRb::U64 | MyRb::F64, true) => RbOp::NullFixed8,
                (MyRb::I8 | MyRb::U8 | MyRb::I16 | MyRb::U16 | MyRb::I32 | MyRb::U32 | MyRb::F32 | MyRb::I64 | MyRb::U64 | MyRb::F64, false) => {
                    unreachable!("handled by NonNullFixed run above")
                }
                (MyRb::Str | MyRb::Bytes, false) => RbOp::NonNullStr,
                (MyRb::Str | MyRb::Bytes, true) => RbOp::NullStr,
                (MyRb::Dec { width: 4, scale }, nullable) => RbOp::Dec32 { scale, nullable },
                (MyRb::Dec { width: 8, scale }, nullable) => RbOp::Dec64 { scale, nullable },
                (MyRb::Dec { scale, .. }, nullable) => RbOp::Dec128 { scale, nullable },
                (MyRb::Date, nullable) => RbOp::Date { nullable },
                (MyRb::DateTime | MyRb::TsUtc, nullable) => RbOp::DateTime64 { nullable },
            };
            ops.push(op);
            i += 1;
        }
        let n = cols.len();
        let bm_len = (n + 7 + 2) / 8;
        let max_row_expansion = n * 16 + 16;
        Self {
            cols,
            ops,
            bm_len,
            max_row_expansion,
        }
    }
}

#[cold]
fn trunc_row() -> Error {
    Error::Transfer("mysql wire: truncated row".into())
}

#[inline(always)]
fn encode_str_into(p: &[u8], pos: &mut usize, dst: &mut [u8], w: &mut usize, nullable: bool) -> Result<()> {
    let b0 = *p.get(*pos).ok_or_else(trunc_row)?;
    if b0 < 0x80 {
        // MySQL `[1B len (<128)][bytes]` is bit-for-bit identical to ClickHouse
        // RowBinary `[1B varint (<128)][bytes]` — copy length + body together!
        let n1 = 1 + (b0 as usize);
        let slice = p.get(*pos..*pos + n1).ok_or_else(trunc_row)?;
        if nullable {
            dst[*w] = 0;
            *w += 1;
        }
        dst[*w..*w + n1].copy_from_slice(slice);
        *w += n1;
        *pos += n1;
        return Ok(());
    }
    if b0 < 0xFB {
        let l = b0 as usize;
        let slice = p.get(*pos + 1..*pos + 1 + l).ok_or_else(trunc_row)?;
        if nullable {
            dst[*w] = 0;
            *w += 1;
        }
        // 128..=250 always encodes as 2-byte LEB128 `[(l & 0x7F) | 0x80, 1]`.
        dst[*w] = (b0 & 0x7F) | 0x80;
        dst[*w + 1] = 1;
        *w += 2;
        dst[*w..*w + l].copy_from_slice(slice);
        *w += l;
        *pos += 1 + l;
        return Ok(());
    }
    if b0 == 0xFC {
        let hdr = p.get(*pos + 1..*pos + 3).ok_or_else(trunc_row)?;
        let l = u16::from_le_bytes([hdr[0], hdr[1]]) as usize;
        let slice = p.get(*pos + 3..*pos + 3 + l).ok_or_else(trunc_row)?;
        if nullable {
            dst[*w] = 0;
            *w += 1;
        }
        if l < 0x4000 {
            // 251..=16383 -> 2-byte LEB128
            dst[*w] = ((l as u8) & 0x7F) | 0x80;
            dst[*w + 1] = (l >> 7) as u8;
            *w += 2;
        } else {
            // 16384..=65535 -> 3-byte LEB128
            dst[*w] = ((l as u8) & 0x7F) | 0x80;
            dst[*w + 1] = (((l >> 7) as u8) & 0x7F) | 0x80;
            dst[*w + 2] = (l >> 14) as u8;
            *w += 3;
        }
        dst[*w..*w + l].copy_from_slice(slice);
        *w += l;
        *pos += 3 + l;
        return Ok(());
    }
    let tail = p.get(*pos..).ok_or_else(trunc_row)?;
    let (lv, hv) = mywire::lenenc(tail)?;
    let l = lv as usize;
    let slice = p
        .get(*pos + hv..)
        .and_then(|s| s.get(..l))
        .ok_or_else(trunc_row)?;
    if nullable {
        dst[*w] = 0;
        *w += 1;
    }
    let mut v = lv;
    while v >= 0x80 {
        dst[*w] = (v as u8) | 0x80;
        *w += 1;
        v >>= 7;
    }
    dst[*w] = v as u8;
    *w += 1;
    dst[*w..*w + l].copy_from_slice(slice);
    *w += l;
    *pos += hv + l;
    Ok(())
}

#[inline(always)]
fn take_dec_slice<'a>(p: &'a [u8], pos: &mut usize) -> Result<&'a [u8]> {
    let b0 = *p.get(*pos).ok_or_else(trunc_row)?;
    if b0 < 0xFB {
        let l = b0 as usize;
        let b = p.get(*pos + 1..*pos + 1 + l).ok_or_else(trunc_row)?;
        *pos += 1 + l;
        Ok(b)
    } else {
        let (lv, hv) = mywire::lenenc(&p[*pos..])?;
        let l = lv as usize;
        let b = p
            .get(*pos + hv..)
            .and_then(|s| s.get(..l))
            .ok_or_else(trunc_row)?;
        *pos += hv + l;
        Ok(b)
    }
}

/// Fast non-null row encoder running the compiled [`RbOp`] tape directly into
/// a stack L1 buffer `dst` (guaranteed `dst.len() >= p.len() + max_row_expansion`),
/// eliminating all per-column `Vec` capacity checks.
#[inline(always)]
pub(crate) fn encode_row_fast_no_nulls(p: &[u8], plan: &RbPlan, dst: &mut [u8]) -> Result<usize> {
    let mut pos = 1 + plan.bm_len;
    let mut w = 0usize;
    for &op in &plan.ops {
        match op {
            RbOp::NonNullFixed(k) => {
                let b = p.get(pos..pos + k).ok_or_else(trunc_row)?;
                dst[w..w + k].copy_from_slice(b);
                pos += k;
                w += k;
            }
            RbOp::NullFixed1 => {
                let b = *p.get(pos).ok_or_else(trunc_row)?;
                dst[w] = 0;
                dst[w + 1] = b;
                pos += 1;
                w += 2;
            }
            RbOp::NullFixed2 => {
                let b = p.get(pos..pos + 2).ok_or_else(trunc_row)?;
                dst[w] = 0;
                dst[w + 1..w + 3].copy_from_slice(b);
                pos += 2;
                w += 3;
            }
            RbOp::NullFixed4 => {
                let b = p.get(pos..pos + 4).ok_or_else(trunc_row)?;
                dst[w] = 0;
                dst[w + 1..w + 5].copy_from_slice(b);
                pos += 4;
                w += 5;
            }
            RbOp::NullFixed8 => {
                let b = p.get(pos..pos + 8).ok_or_else(trunc_row)?;
                dst[w] = 0;
                dst[w + 1..w + 9].copy_from_slice(b);
                pos += 8;
                w += 9;
            }
            RbOp::NullFixed2488 => {
                let b = p.get(pos..pos + 22).ok_or_else(trunc_row)?;
                dst[w] = 0;
                dst[w + 1..w + 3].copy_from_slice(&b[0..2]);
                dst[w + 3] = 0;
                dst[w + 4..w + 8].copy_from_slice(&b[2..6]);
                dst[w + 8] = 0;
                dst[w + 9..w + 17].copy_from_slice(&b[6..14]);
                dst[w + 17] = 0;
                dst[w + 18..w + 26].copy_from_slice(&b[14..22]);
                pos += 22;
                w += 26;
            }
            RbOp::NonNullStr => encode_str_into(p, &mut pos, dst, &mut w, false)?,
            RbOp::NullStr => encode_str_into(p, &mut pos, dst, &mut w, true)?,
            RbOp::Dec64 { scale, nullable } => {
                let b = take_dec_slice(p, &mut pos)?;
                let v = dec_i64_fast(b, scale)?;
                if nullable {
                    dst[w] = 0;
                    w += 1;
                }
                dst[w..w + 8].copy_from_slice(&v.to_le_bytes());
                w += 8;
            }
            RbOp::Dec32 { scale, nullable } => {
                let b = take_dec_slice(p, &mut pos)?;
                let v = dec_i64_fast(b, scale)? as i32;
                if nullable {
                    dst[w] = 0;
                    w += 1;
                }
                dst[w..w + 4].copy_from_slice(&v.to_le_bytes());
                w += 4;
            }
            RbOp::Dec128 { scale, nullable } => {
                let b = take_dec_slice(p, &mut pos)?;
                let v = dec_bytes_to_scaled_i128(b, scale)?;
                if nullable {
                    dst[w] = 0;
                    w += 1;
                }
                dst[w..w + 16].copy_from_slice(&v.to_le_bytes());
                w += 16;
            }
            RbOp::Date { nullable } => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let b = p.get(pos..pos + 1 + l).ok_or_else(trunc_row)?;
                pos += 1 + l;
                let days = bin_date_days_fast(b)?;
                if nullable {
                    dst[w] = 0;
                    w += 1;
                }
                dst[w..w + 4].copy_from_slice(&days.to_le_bytes());
                w += 4;
            }
            RbOp::DateTime64 { nullable } => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let b = p.get(pos..pos + 1 + l).ok_or_else(trunc_row)?;
                pos += 1 + l;
                let micros = bin_datetime_micros_fast(b)?;
                if nullable {
                    dst[w] = 0;
                    w += 1;
                }
                dst[w..w + 8].copy_from_slice(&micros.to_le_bytes());
                w += 8;
            }
        }
    }
    Ok(w)
}

/// General fallback for rows with any NULL bitmap bit set or rows larger than
/// the stack fast-path buffer (`> 1024 B`).
pub(crate) fn encode_raw_rowbinary_general(p: &[u8], plan: &[(MyRb, bool)], out: &mut Vec<u8>) -> Result<()> {
    #[inline]
    fn take<'a>(p: &'a [u8], pos: usize, n: usize) -> Result<&'a [u8]> {
        pos.checked_add(n)
            .and_then(|end| p.get(pos..end))
            .ok_or_else(trunc_row)
    }
    let n = plan.len();
    let bm_len = (n + 7 + 2) / 8;
    let bm = take(p, 1, bm_len)?;
    let mut pos = 1 + bm_len;
    let need = p.len() + n * 16 + 16;
    if out.capacity() - out.len() < need {
        out.reserve(need);
    }
    let no_nulls = bm.iter().all(|&b| b == 0);
    for (i, &(ty, nullable)) in plan.iter().enumerate() {
        if !no_nulls {
            let bit = i + 2;
            if bm[bit >> 3] & (1u8 << (bit & 7)) != 0 {
                if !nullable {
                    return Err(Error::Transfer(format!("NULL in non-nullable column {i}")));
                }
                out.push(1);
                continue;
            }
        }
        if nullable {
            out.push(0);
        }
        match ty {
            MyRb::I8 | MyRb::U8 => {
                let b = take(p, pos, 1)?;
                out.push(b[0]);
                pos += 1;
            }
            MyRb::I16 | MyRb::U16 => {
                let b = take(p, pos, 2)?;
                out.extend_from_slice(b);
                pos += 2;
            }
            MyRb::I32 | MyRb::U32 | MyRb::F32 => {
                let b = take(p, pos, 4)?;
                out.extend_from_slice(b);
                pos += 4;
            }
            MyRb::I64 | MyRb::U64 | MyRb::F64 => {
                let b = take(p, pos, 8)?;
                out.extend_from_slice(b);
                pos += 8;
            }
            MyRb::Dec { width, scale } => {
                let (l, h) = match p.get(pos) {
                    Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
                    _ => {
                        let (lv, hv) = mywire::lenenc(&p[pos..])?;
                        (lv as usize, hv)
                    }
                };
                let b = take(p, pos + h, l)?;
                pos += h + l;
                match width {
                    4 => out.extend_from_slice(&(dec_i64_fast(b, scale)? as i32).to_le_bytes()),
                    8 => out.extend_from_slice(&dec_i64_fast(b, scale)?.to_le_bytes()),
                    _ => out.extend_from_slice(&dec_bytes_to_scaled_i128(b, scale)?.to_le_bytes()),
                }
            }
            MyRb::Date => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let b = take(p, pos, 1 + l)?;
                pos += 1 + l;
                out.extend_from_slice(&bin_date_days_fast(b)?.to_le_bytes());
            }
            MyRb::DateTime | MyRb::TsUtc => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let b = take(p, pos, 1 + l)?;
                pos += 1 + l;
                out.extend_from_slice(&bin_datetime_micros_fast(b)?.to_le_bytes());
            }
            MyRb::Str | MyRb::Bytes => {
                let (l, h) = match p.get(pos) {
                    Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
                    _ => {
                        let (lv, hv) = mywire::lenenc(&p[pos..])?;
                        (lv as usize, hv)
                    }
                };
                let b = take(p, pos + h, l)?;
                pos += h + l;
                if l < 0x80 {
                    out.push(l as u8);
                } else {
                    varint(l as u64, out);
                }
                out.extend_from_slice(b);
            }
        }
    }
    Ok(())
}

#[inline(always)]
fn encode_raw_rowbinary_row(
    p: &[u8],
    plan: &RbPlan,
    row_tmp: &mut [u8; 1024],
    out: &mut Vec<u8>,
) -> Result<()> {
    let bm_end = 1 + plan.bm_len;
    if p.len() >= bm_end && p.len() + plan.max_row_expansion <= row_tmp.len() {
        let no_nulls = match plan.bm_len {
            1 => p[1] == 0,
            2 => (p[1] | p[2]) == 0,
            3 => (p[1] | p[2] | p[3]) == 0,
            _ => p[1..bm_end].iter().all(|&b| b == 0),
        };
        if no_nulls {
            let w = encode_row_fast_no_nulls(p, plan, row_tmp)?;
            out.extend_from_slice(&row_tmp[..w]);
            return Ok(());
        }
    }
    encode_raw_rowbinary_general(p, &plan.cols, out)
}

/// Encode one column as a Postgres binary-COPY field straight from the wire bytes
/// (little-endian in, big-endian out). The staging table carries no NOT NULL
/// constraints, so NULL is always legal.
fn encode_pg(cell: Option<&[u8]>, i: usize, enc: PgEnc, out: &mut Vec<u8>) -> Result<()> {
    let Some(b) = cell else {
        pgc::null_field(out);
        return Ok(());
    };
    match enc {
        PgEnc::SmallFromI8 => {
            want(b, 1, i)?;
            pgc::field(&(b[0] as i8 as i16).to_be_bytes(), out);
        }
        PgEnc::SmallFromU8 => {
            want(b, 1, i)?;
            pgc::field(&(b[0] as i16).to_be_bytes(), out);
        }
        PgEnc::Small => {
            want(b, 2, i)?;
            pgc::field(&[b[1], b[0]], out);
        }
        PgEnc::SmallFromYear => {
            want(b, 2, i)?;
            pgc::field(
                &(u16::from_le_bytes([b[0], b[1]]) as i16).to_be_bytes(),
                out,
            );
        }
        PgEnc::IntFromU16 => {
            want(b, 2, i)?;
            pgc::field(
                &(u16::from_le_bytes([b[0], b[1]]) as i32).to_be_bytes(),
                out,
            );
        }
        PgEnc::Int | PgEnc::F32 => {
            want(b, 4, i)?;
            pgc::field(&[b[3], b[2], b[1], b[0]], out);
        }
        PgEnc::BigFromU32 => {
            want(b, 4, i)?;
            pgc::field(
                &(u32::from_le_bytes(b.try_into().unwrap()) as i64).to_be_bytes(),
                out,
            );
        }
        PgEnc::Big | PgEnc::F64 => {
            want(b, 8, i)?;
            pgc::field(&[b[7], b[6], b[5], b[4], b[3], b[2], b[1], b[0]], out);
        }
        PgEnc::NumFromU64 => {
            want(b, 8, i)?;
            // Format into a stack buffer — a heap String per cell is pure overhead on
            // this CPU-tight feeder (u64::MAX is 20 digits).
            let mut v = u64::from_le_bytes(b.try_into().unwrap());
            let mut tmp = [0u8; 20];
            let mut p = tmp.len();
            loop {
                p -= 1;
                tmp[p] = b'0' + (v % 10) as u8;
                v /= 10;
                if v == 0 {
                    break;
                }
            }
            pgc::numeric_field_from_str(std::str::from_utf8(&tmp[p..]).unwrap(), out)?;
        }
        PgEnc::NumStr => {
            let s = std::str::from_utf8(b)
                .map_err(|_| Error::Transfer(format!("column {i}: decimal not ascii")))?;
            pgc::numeric_field_from_str(s, out)?;
        }
        PgEnc::Date => {
            pgc::field(
                &((bin_date_days(b)? as i32) - pgc::PG_EPOCH_DAYS).to_be_bytes(),
                out,
            );
        }
        PgEnc::Ts | PgEnc::TsTz => {
            pgc::field(
                &(bin_datetime_micros(b)? - pgc::PG_EPOCH_MICROS).to_be_bytes(),
                out,
            );
        }
        PgEnc::Text => pgc::field(b, out),
        PgEnc::JsonbText => pgc::jsonb_field(b, out),
        PgEnc::Bytea => pgc::field(b, out),
    }
    Ok(())
}

/// Per-column encoder for the MySQL text lane: read the BINARY wire value and
/// render the exact text `LOAD DATA` expects, client-side. Reading binary (not
/// `CAST … AS CHAR`) is ~3x cheaper on the wire and offloads nothing to the
/// source — the measured win that took mysql→mysql under the CAST-text lane's
/// floor. Strings/decimals/json are already text on the wire (StrEsc just
/// escapes); ints/floats/dates/datetimes are decoded + formatted here.
#[derive(Clone, Copy)]
enum MyTsv {
    Int {
        bytes: u8,
        unsigned: bool,
    },
    /// Binary YEAR (a 2-byte integer) → four digits. LOAD DATA reads a field
    /// as a string, and YEAR maps the one-digit string `0` to 2000: the
    /// legal zero year arrived as 2000 (deep review D29). `0000` stays 0.
    Year,
    F32,
    F64,
    /// Already text on the wire (varchar/text/json/enum/set/decimal-as-text,
    /// and time via CAST) — escape and relay.
    StrEsc,
    /// Binary DATE payload → `YYYY-MM-DD`.
    DateBin,
    /// Binary DATETIME/TIMESTAMP payload → `YYYY-MM-DD HH:MM:SS[.ffffff]`.
    DateTimeBin,
    /// binary/blob/bit → uppercase HEX (the sink UNHEXes it back).
    Hex,
}

fn my_tsv(c: &ColumnPlan) -> MyTsv {
    let unsigned = c.native_ddl.as_deref().unwrap_or("").contains("unsigned");
    let int = |bytes: u8| MyTsv::Int { bytes, unsigned };
    match c.udt.as_str() {
        "tinyint" => int(1),
        "smallint" => int(2),
        "year" => MyTsv::Year,
        "mediumint" | "int" => int(4),
        "bigint" => int(8),
        "float" => MyTsv::F32,
        "double" => MyTsv::F64,
        "date" => MyTsv::DateBin,
        "datetime" | "timestamp" => MyTsv::DateTimeBin,
        u if is_binary_udt(u) => MyTsv::Hex,
        // char/varchar/text*/enum/set/json/decimal/time → already text (time is
        // CAST to CHAR in the SELECT; decimal is NEWDECIMAL ascii on the wire).
        _ => MyTsv::StrEsc,
    }
}

const HEXDIG: &[u8; 16] = b"0123456789ABCDEF";

/// Render one non-NULL MySQL binary field as `LOAD DATA` text into `out`.
fn tsv_write(enc: MyTsv, b: &[u8], out: &mut Vec<u8>) -> Result<()> {
    match enc {
        MyTsv::StrEsc => tsv_escape(b, out),
        MyTsv::Int { bytes, unsigned } => {
            let mut buf = itoa::Buffer::new();
            let s = match (bytes, unsigned) {
                // Every width checked, not indexed: an empty or short cell is
                // an error, not a panic (P2).
                (1, false) => {
                    buf.format(i8::from_le_bytes(b.try_into().map_err(|_| bad_int())?) as i64)
                }
                (1, true) => {
                    buf.format(u8::from_le_bytes(b.try_into().map_err(|_| bad_int())?) as u64)
                }
                (2, false) => {
                    buf.format(i16::from_le_bytes(b.try_into().map_err(|_| bad_int())?) as i64)
                }
                (2, true) => {
                    buf.format(u16::from_le_bytes(b.try_into().map_err(|_| bad_int())?) as u64)
                }
                (4, false) => {
                    buf.format(i32::from_le_bytes(b.try_into().map_err(|_| bad_int())?) as i64)
                }
                (4, true) => {
                    buf.format(u32::from_le_bytes(b.try_into().map_err(|_| bad_int())?) as u64)
                }
                (8, false) => buf.format(i64::from_le_bytes(b.try_into().map_err(|_| bad_int())?)),
                _ => buf.format(u64::from_le_bytes(b.try_into().map_err(|_| bad_int())?)),
            };
            out.extend_from_slice(s.as_bytes());
        }
        MyTsv::Year => {
            let y = u16::from_le_bytes(b.try_into().map_err(|_| bad_int())?);
            w4(out, u32::from(y));
        }
        MyTsv::F32 => {
            let v = f32::from_le_bytes(b.try_into().map_err(|_| bad_int())?);
            let mut buf = ryu::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        }
        MyTsv::F64 => {
            let v = f64::from_le_bytes(b.try_into().map_err(|_| bad_int())?);
            let mut buf = ryu::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        }
        MyTsv::DateBin => write_date(b, out)?,
        MyTsv::DateTimeBin => write_datetime(b, out)?,
        MyTsv::Hex => {
            out.reserve(b.len() * 2);
            for &byte in b {
                out.push(HEXDIG[(byte >> 4) as usize]);
                out.push(HEXDIG[(byte & 0xf) as usize]);
            }
        }
    }
    Ok(())
}

fn bad_int() -> Error {
    Error::Transfer("mysql binary numeric: unexpected width".into())
}

fn w4(out: &mut Vec<u8>, v: u32) {
    out.push(b'0' + (v / 1000 % 10) as u8);
    out.push(b'0' + (v / 100 % 10) as u8);
    out.push(b'0' + (v / 10 % 10) as u8);
    out.push(b'0' + (v % 10) as u8);
}
fn w2(out: &mut Vec<u8>, v: u32) {
    out.push(b'0' + (v / 10 % 10) as u8);
    out.push(b'0' + (v % 10) as u8);
}

/// MySQL binary DATE `[len][year u16 LE][month][day]` → `YYYY-MM-DD`.
fn write_date(b: &[u8], out: &mut Vec<u8>) -> Result<()> {
    // Length 0 = MySQL's all-zero date '0000-00-00' (legal under a lax sql_mode);
    // the dest loads it under the same lax mode, so relay the literal.
    if b == [0] {
        out.extend_from_slice(b"0000-00-00");
        return Ok(());
    }
    if b.is_empty() || b[0] < 4 || b.len() < 5 {
        return Err(Error::Transfer("malformed binary DATE".into()));
    }
    let y = u16::from_le_bytes([b[1], b[2]]) as u32;
    w4(out, y);
    out.push(b'-');
    w2(out, b[3] as u32);
    out.push(b'-');
    w2(out, b[4] as u32);
    Ok(())
}

/// MySQL binary DATETIME/TIMESTAMP `[len][y u16][mon][day]([h][m][s]([micros u32]))`
/// (len ∈ 4/7/11) → `YYYY-MM-DD HH:MM:SS[.ffffff]`. Trailing zero components are
/// omitted by MySQL; we mirror that so a DATETIME(0) round-trips without a
/// spurious `.000000` and a DATETIME(6) keeps its exact fraction.
fn write_datetime(b: &[u8], out: &mut Vec<u8>) -> Result<()> {
    if b == [0] {
        out.extend_from_slice(b"0000-00-00 00:00:00");
        return Ok(());
    }
    // The claimed length must be there: fields past it were indexed on the
    // claim alone (P2, T10).
    if b.is_empty() || b[0] < 4 || b.len() < 1 + b[0] as usize {
        return Err(Error::Transfer("malformed binary DATETIME".into()));
    }
    write_date(b, out)?;
    let len = b[0];
    let (h, mi, s) = if len >= 7 {
        (b[5] as u32, b[6] as u32, b[7] as u32)
    } else {
        (0, 0, 0)
    };
    out.push(b' ');
    w2(out, h);
    out.push(b':');
    w2(out, mi);
    out.push(b':');
    w2(out, s);
    if len >= 11 {
        let micros = u32::from_le_bytes([b[8], b[9], b[10], b[11]]);
        if micros > 0 {
            out.push(b'.');
            let mut buf = [0u8; 6];
            let mut m = micros;
            for i in (0..6).rev() {
                buf[i] = b'0' + (m % 10) as u8;
                m /= 10;
            }
            out.extend_from_slice(&buf);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------------
// Source
// ---------------------------------------------------------------------------------

pub(crate) struct MySqlSource {
    pool: MySqlPool,
    /// Kept for the raw read plane's own worker connections.
    url: std::sync::Arc<str>,
    /// A snapshot group the read's workers take their connections from
    /// (`__apitap_my_snapshot=` on the URL), instead of connecting.
    snap: Option<String>,
    /// Idle authenticated `MyWire` connections reused across canary probes and
    /// across tables in multi-table runs.
    idle_wires: std::sync::Arc<std::sync::Mutex<Vec<MyWire>>>,
    /// B225: Optional SQL Studio execution deadline enforced on dedicated MySQL
    /// (`max_execution_time`) / MariaDB (`max_statement_time`) connections.
    /// `None` for all bulk transfers, CDC, and Resync.
    source_deadline: Option<std::time::Instant>,
}

/// B225: Session-level timeout SQL for MySQL (`max_execution_time` in ms) and
/// MariaDB (`max_statement_time` in seconds), preserving any shorter
/// customer-configured session/user/global timeout (`> 0 AND < limit`).
pub(crate) fn mysql_set_timeout_sql(is_mariadb: bool, rem_ms: u64) -> String {
    let ms = rem_ms.clamp(1, i32::MAX as u64);
    if is_mariadb {
        let secs = format!("{:.3}", (ms as f64 / 1000.0).max(0.001));
        format!(
            "SET @__apitap_prev_t = @@SESSION.max_statement_time, \
             @@SESSION.max_statement_time = IF(@@SESSION.max_statement_time > 0 \
             AND @@SESSION.max_statement_time < {secs}, @@SESSION.max_statement_time, {secs}) + 0e0"
        )
    } else {
        format!(
            "SET @__apitap_prev_t = @@SESSION.max_execution_time, \
             @@SESSION.max_execution_time = CAST(IF(@@SESSION.max_execution_time > 0 \
             AND @@SESSION.max_execution_time < {ms}, @@SESSION.max_execution_time, {ms}) AS UNSIGNED)"
        )
    }
}

pub(crate) fn mysql_restore_timeout_sql(is_mariadb: bool) -> &'static str {
    if is_mariadb {
        "SET @@SESSION.max_statement_time = @__apitap_prev_t + 0e0"
    } else {
        "SET @@SESSION.max_execution_time = CAST(@__apitap_prev_t AS UNSIGNED)"
    }
}

/// Apply B225 timeout on a `MyWire` connection before executing a span SELECT.
async fn apply_mysql_wire_timeout(
    w: &mut MyWire,
    deadline: Option<std::time::Instant>,
) -> Result<()> {
    let Some(dl) = deadline else {
        return Ok(());
    };
    let rem_ms = crate::read::remaining_timeout_ms(dl)?;
    let sql = mysql_set_timeout_sql(w.is_mariadb(), rem_ms);
    if let Err(e) = w.exec(&sql).await {
        let msg = e.to_string().to_ascii_lowercase();
        if !msg.contains("unknown system variable") {
            return Err(crate::read::map_source_timeout_err(e, deadline));
        }
    }
    Ok(())
}

/// Apply B225 timeout on a dedicated `sqlx::MySqlConnection`, returning whether
/// it was MariaDB so the caller can restore the variable on clean completion.
pub(crate) async fn apply_mysql_sqlx_timeout(
    conn: &mut sqlx::MySqlConnection,
    is_mariadb: bool,
    deadline: Option<std::time::Instant>,
) -> Result<bool> {
    let Some(dl) = deadline else {
        return Ok(false);
    };
    let rem_ms = crate::read::remaining_timeout_ms(dl)?;
    let sql = mysql_set_timeout_sql(is_mariadb, rem_ms);
    use sqlx::Executor as _;
    match conn.execute(sql.as_str()).await {
        Ok(_) => Ok(true),
        Err(e) => {
            let msg = e.to_string().to_ascii_lowercase();
            if msg.contains("unknown system variable") {
                Ok(false)
            } else {
                Err(crate::read::map_source_timeout_err(
                    Error::Transfer(format!("mysql set timeout: {e}")),
                    deadline,
                ))
            }
        }
    }
}

pub(crate) async fn probe_mysql_is_mariadb(conn: &mut sqlx::MySqlConnection) -> bool {
    sqlx::query_scalar::<_, String>("SELECT CAST(VERSION() AS CHAR)")
        .fetch_one(conn)
        .await
        .map(|v| v.to_ascii_lowercase().contains("mariadb"))
        .unwrap_or(false)
}

/// Per-row fetch/decode/send timers in the read workers. Their own switch,
/// not APITAP_DEBUG: two clock reads a row were ~20% of a 0.5-core read,
/// so a debug run measured a different program.
fn row_timers() -> bool {
    std::env::var_os("APITAP_DEBUG_ROWTIME").is_some()
}

/// URL parameter naming a group of raw connections already inside one
/// consistent snapshot (see [`snapshot_group`]).
pub(crate) const SNAPSHOT_PARAM: &str = "__apitap_my_snapshot";

type Groups = std::sync::Mutex<std::collections::HashMap<String, Vec<MyWire>>>;
static SNAPSHOT_GROUPS: std::sync::LazyLock<Groups> = std::sync::LazyLock::new(Default::default);

/// Park `conns` (each inside `START TRANSACTION WITH CONSISTENT SNAPSHOT`,
/// all opened under one FLUSH TABLES WITH READ LOCK, so they see the same
/// instant) under `token`: a read of a URL carrying `__apitap_my_snapshot=
/// <token>` runs its workers on them, MySQL having no snapshot export the
/// way Postgres does. Dropping the guard closes what the read left.
pub(crate) fn snapshot_group(token: &str, conns: Vec<MyWire>) -> SnapshotGroup {
    SNAPSHOT_GROUPS.lock().expect("snapshot groups").insert(token.to_string(), conns);
    SnapshotGroup(token.to_string())
}

pub(crate) struct SnapshotGroup(String);

impl Drop for SnapshotGroup {
    fn drop(&mut self) {
        if let Ok(mut g) = SNAPSHOT_GROUPS.lock() {
            g.remove(&self.0);
        }
    }
}

fn take_snapshot_conn(token: &str) -> Result<MyWire> {
    SNAPSHOT_GROUPS
        .lock()
        .expect("snapshot groups")
        .get_mut(token)
        .and_then(Vec::pop)
        .ok_or_else(|| Error::Transfer(format!("mysql snapshot group {token}: no connection left for a read worker")))
}

/// The URL without `__apitap_my_snapshot=`, and its value.
fn split_snapshot(url: &str) -> (String, Option<String>) {
    let Ok(mut u) = reqwest::Url::parse(url) else { return (url.to_string(), None) };
    let mut token = None;
    let rest: Vec<(String, String)> = u
        .query_pairs()
        .filter_map(|(k, v)| {
            if k == SNAPSHOT_PARAM {
                token = Some(v.to_string());
                None
            } else {
                Some((k.to_string(), v.to_string()))
            }
        })
        .collect();
    if token.is_none() {
        return (url.to_string(), None);
    }
    if rest.is_empty() {
        u.set_query(None);
    } else {
        u.query_pairs_mut().clear().extend_pairs(rest);
    }
    (u.to_string(), token)
}

impl MySqlSource {
    /// Attach a SQL Studio source execution deadline (B225).
    pub(crate) fn with_source_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.source_deadline = deadline;
        self
    }

    /// The pool, for apitap.sql()'s key-range probe.
    pub(crate) fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    fn shared_pools() -> &'static std::sync::Mutex<std::collections::HashMap<String, MySqlPool>> {
        static POOLS: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<String, MySqlPool>>> =
            std::sync::OnceLock::new();
        POOLS.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    /// Reuse a process-wide lazy `MySqlPool` (`max_connections = 8`) keyed by
    /// the snapshot-stripped URL so planning, key-range, and read probes do not
    /// repeat TCP/TLS handshakes on every call.
    pub(crate) async fn connect_shared(url: &str) -> Result<Self> {
        let (clean, snap) = split_snapshot(url);
        crate::wire::mywire::check_ssl_mode(&clean)?;
        let sec = crate::dialect::mysql::secure_url(&clean);
        if let Some(pool) = Self::shared_pools()
            .lock()
            .ok()
            .and_then(|g| g.get(&sec).filter(|p| !p.is_closed()).cloned())
        {
            return Ok(Self {
                pool,
                url: std::sync::Arc::from(clean.as_str()),
                snap,
                idle_wires: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
                source_deadline: None,
            });
        }
        let s = Self::connect(url, 8).await?;
        if let Ok(mut g) = Self::shared_pools().lock() {
            g.insert(sec, s.pool.clone());
        }
        Ok(s)
    }

    /// Evict and close any shared pool + idle raw sockets for `url`.
    pub(crate) async fn evict_shared(url: &str) {
        let (clean, _) = split_snapshot(url);
        let sec = crate::dialect::mysql::secure_url(&clean);
        let old = Self::shared_pools().lock().ok().and_then(|mut g| g.remove(&sec));
        if let Some(p) = old {
            p.close().await;
        }
        MyWire::evict_pooled(&clean);
    }

    pub(crate) async fn connect(url: &str, max_conns: usize) -> Result<Self> {
        // Before the pool: sqlx would accept `ssl-mode=verify_ca`, the raw
        // plane cannot express it, and the read path uses both.
        let (url, snap) = split_snapshot(url);
        let url = url.as_str();
        crate::wire::mywire::check_ssl_mode(url)?;
        // TLS by default off-loopback, the same rule the MySQL DESTINATION
        // follows since 0.55.1 and the CDC lanes adopted with it (P0-4). The
        // mapping lives in `dialect::mysql::secure_url` now — one copy.
        let url = crate::dialect::mysql::secure_url(url);
        let url = url.as_str();
        // An account at its MAX_USER_CONNECTIONS (1226) or a server at
        // max_connections (1040) for now is waited for, within the bound the
        // reads wait, then named (W1 round P, p5: a connection the statement
        // just closed is not yet gone on the server).
        let t0 = std::time::Instant::now();
        let pool = loop {
            let r = MySqlPoolOptions::new()
                .max_connections(max_conns as u32)
                .after_connect(|conn, _| {
                    Box::pin(async move {
                        // TIMESTAMP columns then arrive as UTC wall time.
                        sqlx::Executor::execute(conn, "SET time_zone = '+00:00'").await?;
                        Ok(())
                    })
                })
                .connect(url)
                .await;
            match r {
                Err(sqlx::Error::Database(d)) if matches!(d.code().as_deref(), Some("42000") | Some("08004") | Some("HY000"))
                    && (d.message().contains("max_user_connections") || d.message().contains("Too many connections")) =>
                {
                    if t0.elapsed() >= crate::source::ACQUIRE_WAIT {
                        return Err(Error::Connect(format!(
                            "mysql source: no connection within {} s: the account's MAX_USER_CONNECTIONS or the server's \
                             max_connections stayed in use ({}); run fewer statements at once or raise the limit",
                            t0.elapsed().as_secs(),
                            d.message()
                        )));
                    }
                    let jitter = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |x| x.subsec_nanos()) % 1000;
                    tokio::time::sleep(std::time::Duration::from_millis(300 + u64::from(jitter))).await;
                }
                r => break r,
            }
        }
        .map_err(|e| {
                let base = crate::urlerr::connect_err("mysql source", url, e);
                if crate::dialect::mysql::host_is_loopback(url) {
                    base
                } else {
                    // Same reasoning as the destination: a server without TLS
                    // now fails here, and an unhelpful TLS error is how people
                    // disable security wholesale instead of narrowly.
                    crate::error::Error::Connect(format!(
                        "{base} — {}",
                        crate::dialect::mysql::tls_required_hint(url)
                    ))
                }
            })?;
        Ok(Self {
            pool,
            url: url.into(),
            snap,
            idle_wires: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
            source_deadline: None,
        })
    }
}

impl Source for MySqlSource {
    async fn catalog(
        &self,
        schema: Option<&str>,
        tables: Option<&[String]>,
    ) -> Result<Vec<(String, i64)>> {
        // TABLE_ROWS is InnoDB's estimate (may be stale) — it only orders and
        // sizes the work; NULL = unknown = -1 (treated as large).
        if let Some(ts) = tables {
            // Resolve the current database once so qualified and bare names get
            // EXACT (schema, table) matching — probe stays the final authority,
            // but a typo should fail here, before any table has moved.
            let curdb: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
                .fetch_one(&self.pool)
                .await
                .map_err(|e| Error::Connect(e.to_string()))?;
            let mut pairs = Vec::with_capacity(ts.len());
            for t in ts {
                let (s, bare) = match t.rsplit_once('.') {
                    Some((s, b)) => (s.to_string(), b.to_string()),
                    None => (
                        curdb.clone().ok_or_else(|| {
                            Error::InvalidInput(format!(
                                "table '{t}' is unqualified and the mysql url has no \
                                 database — use 'db.{t}'"
                            ))
                        })?,
                        t.to_string(),
                    ),
                };
                pairs.push((s, bare));
            }
            let mut sql = String::from(
                "SELECT CAST(TABLE_SCHEMA AS CHAR) AS s, CAST(TABLE_NAME AS CHAR) AS t, \
                        CAST(COALESCE(TABLE_ROWS, -1) AS SIGNED) AS est \
                 FROM information_schema.tables WHERE ",
            );
            sql.push_str(
                &std::iter::repeat_n("(TABLE_SCHEMA = ? AND TABLE_NAME = ?)", pairs.len())
                    .collect::<Vec<_>>()
                    .join(" OR "),
            );
            let mut q = sqlx::query(&sql);
            for (s, b) in &pairs {
                q = q.bind(s).bind(b);
            }
            let rows = q
                .fetch_all(&self.pool)
                .await
                .map_err(|e| Error::InvalidInput(format!("resolving tables: {e}")))?;
            let found: std::collections::HashMap<(String, String), i64> = rows
                .iter()
                .map(|r| {
                    (
                        (r.get::<String, _>("s"), r.get::<String, _>("t")),
                        r.get::<i64, _>("est"),
                    )
                })
                .collect();
            let mut out = Vec::with_capacity(ts.len());
            for (given, (s, b)) in ts.iter().zip(&pairs) {
                // Second chance lowercased: lower_case_table_names=1/2 servers
                // store (and return) lowercase while accepting any-case input —
                // probe and the read path take the given spelling fine.
                let est = found
                    .get(&(s.clone(), b.clone()))
                    .or_else(|| found.get(&(s.to_lowercase(), b.to_lowercase())));
                match est {
                    Some(est) => out.push((given.clone(), *est)),
                    None => {
                        return Err(Error::InvalidInput(format!(
                            "source table {given} not found"
                        )))
                    }
                }
            }
            return Ok(out);
        }
        // Whole schema (None = the URL's database). BASE TABLE only — views are
        // derived data; apitap's own staging/state artifacts never travel.
        // Exclusion GENERATED from `naming::Artifact::ALL` — see the note on the
        // Postgres side; the hand-written clause covered three of eight.
        let rows = sqlx::query(&format!(
            "SELECT CAST(TABLE_NAME AS CHAR) AS t, CAST(COALESCE(TABLE_ROWS, -1) AS SIGNED) AS est \
             FROM information_schema.tables \
             WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_TYPE = 'BASE TABLE'{} \
             ORDER BY TABLE_ROWS DESC",
            crate::naming::sql_exclusion("TABLE_NAME", crate::naming::Dialect::MySql),
        ))
        .bind(schema)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::InvalidInput(format!("listing tables: {e}")))?;
        Ok(rows
            .iter()
            .map(|r| {
                let t: String = r.get("t");
                let name = match schema {
                    Some(s) => format!("{s}.{t}"),
                    None => t,
                };
                (name, r.get::<i64, _>("est"))
            })
            .collect())
    }

    /// Backslash is an escape character in this dialect, so it has to be
    /// doubled as well — see the trait's note.
    fn cursor_literal(&self, raw: &str) -> String {
        format!("'{}'", raw.replace('\\', "\\\\").replace('\'', "''"))
    }

    fn cursor_quoted(&self, udt: &str) -> Result<bool> {
        crate::dialect::mysql::cursor_quoted(udt)
    }

    async fn probe_append_max_cursor(
        &self,
        table: &str,
        cursor_col: &ColumnPlan,
        lower_literal: Option<&str>,
    ) -> Result<crate::plan::AppendMaxProbe> {
        let quoted = self.cursor_quoted(&cursor_col.udt)?;
        let src_t = my_ident_path(table);
        let qcol = my_ident(&cursor_col.name);
        let where_clause = match lower_literal {
            Some(lo) => format!(" WHERE {qcol} > {lo}"),
            None => String::new(),
        };
        let (max_val,): (Option<String>,) = sqlx::query_as(&format!(
            "SELECT CAST(MAX({qcol}) AS CHAR) FROM {src_t}{where_clause}"
        ))
        .fetch_one(&self.pool)
        .await
        .map_err(|e| Error::InvalidInput(format!("probing max({}): {e}", cursor_col.name)))?;
        match max_val {
            None => Ok(crate::plan::AppendMaxProbe::Empty),
            Some(raw) => Ok(crate::plan::format_append_upper_literal(
                "mysql",
                &cursor_col.udt,
                quoted,
                &raw,
                |s| self.cursor_literal(s),
            )),
        }
    }

    async fn probe(&self, table: &str) -> Result<TablePlan> {
        let (schema, bare) = match table.rsplit_once('.') {
            Some((s, t)) => (Some(s.to_string()), t.to_string()),
            None => (None, table.to_string()),
        };
        // `CAST(… AS CHAR)` everywhere: MySQL 8 serves these columns with a BINARY
        // collation that drivers refuse to decode as text.
        let rows = sqlx::query(
            "SELECT CAST(COLUMN_NAME AS CHAR) AS name, CAST(DATA_TYPE AS CHAR) AS dt, \
                    CAST(COLUMN_TYPE AS CHAR) AS ct, NUMERIC_PRECISION AS p, NUMERIC_SCALE AS s, \
                    CAST(IS_NULLABLE AS CHAR) AS nullable, CAST(COLUMN_KEY AS CHAR) AS ckey, \
                    CAST(CHARACTER_SET_NAME AS CHAR) AS charset, \
                    CAST(COLLATION_NAME AS CHAR) AS collation \
             FROM information_schema.columns \
             WHERE TABLE_SCHEMA = COALESCE(?, DATABASE()) AND TABLE_NAME = ? \
             ORDER BY ORDINAL_POSITION",
        )
        .bind(&schema)
        .bind(&bare)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::InvalidInput(format!("probing {table}: {e}")))?;
        if rows.is_empty() {
            return Err(Error::InvalidInput(format!(
                "source table {table} not found"
            )));
        }
        let mut cols = Vec::with_capacity(rows.len());
        let mut pk_cols: Vec<String> = Vec::new();
        let mut rejected_cols: Vec<crate::plan::RejectedCol> = Vec::new();
        for r in &rows {
            let dt: String = r.get("dt");
            let nullable: String = r.get("nullable");
            let ckey: String = r.get("ckey");
            if ckey == "PRI" {
                pk_cols.push(r.get::<String, _>("name"));
            }
            let col = ColumnPlan {
                name: r.get("name"),
                nullable: nullable == "YES",
                int_pk: ckey == "PRI"
                    && matches!(
                        dt.as_str(),
                        "tinyint" | "smallint" | "mediumint" | "int" | "bigint"
                    ),
                native_ddl: Some({
                    // Same-engine mirror: COLUMN_TYPE alone drops CHARACTER SET /
                    // COLLATE, so a case/accent-SENSITIVE text PK would be rebuilt
                    // case-insensitive and silently collapse distinct keys. Fold the
                    // source charset+collation back in (both NULL for numerics).
                    let ct: String = r.get("ct");
                    let charset: Option<String> = r.try_get("charset").unwrap_or(None);
                    let collation: Option<String> = r.try_get("collation").unwrap_or(None);
                    match (charset, collation) {
                        (Some(cs), Some(col)) => {
                            format!("{ct} CHARACTER SET {cs} COLLATE {col}")
                        }
                        _ => ct,
                    }
                }),
                udt: dt,
                precision: r
                    .try_get::<Option<u64>, _>("p")
                    .unwrap_or(None)
                    .map(|v| v as i32),
                scale: r
                    .try_get::<Option<u64>, _>("s")
                    .unwrap_or(None)
                    .map(|v| v as i32),
                    base: None,
            };
            // Fail fast, reporting every unsupported column at once instead of
            // discovering them one by one at lane planning.
            if my_rb(&col).is_err() {
                rejected_cols.push(crate::plan::RejectedCol::cast(
                    col.name.clone(),
                    col.source_type_display(),
                    format!("mysql type '{}' is not supported yet", col.udt),
                ));
            }
            cols.push(col);
        }
        if !rejected_cols.is_empty() {
            return Err(Error::InvalidInput(crate::plan::format_wire_rejection(
                &rejected_cols,
                0,
                "",
            )));
        }
        Ok(TablePlan {
            engine: "mysql",
            cols,
            cursor: None,
            pk_cols,
            cursor_col: None,
            pg_rel: None,
        })
    }

    fn can_produce(&self, _plan: &TablePlan, format: WireFormat) -> bool {
        // Probe validated every column for the row encoders; the text lane
        // renders server-side (CAST/HEX) so it handles every column too.
        matches!(
            format,
            WireFormat::RowBinary | WireFormat::PgCopyBinary | WireFormat::MyTsv
        )
    }

    fn plan_lane(&self, plan: &TablePlan, format: WireFormat) -> Lane {
        let cols = plan
            .cols
            .iter()
            .map(|c| {
                let q = my_ident(&c.name);
                // TIME arrives in a binary layout the decoders don't cover — cast it
                // server-side. DECIMAL and JSON need no cast: the raw-bytes path reads
                // NEWDECIMAL's ASCII digits and JSON's utf8 text straight off the wire.
                let (select, delivered) = match format {
                    WireFormat::PgCopyBinary => {
                        // TIME arrives in a binary layout the decoders don't cover.
                        let sel = if c.udt == "time" {
                            format!("CAST({q} AS CHAR)")
                        } else {
                            q.clone()
                        };
                        (sel, my_pg(c).expect("validated at probe").1)
                    }
                    WireFormat::RowBinary => {
                        let sel = if c.udt == "time" {
                            format!("CAST({q} AS CHAR)")
                        } else {
                            q.clone()
                        };
                        (sel, my_rb(c).expect("validated at probe").1)
                    }
                    // Same-engine text lane: let MySQL render each value as
                    // connection-charset text (round-trips exactly on reload),
                    // HEX for binary so bytes survive the charset. delivered is a
                    // marker — the sink mirrors native_ddl for its DDL, not this.
                    WireFormat::TabSeparated => {
                        unreachable!("can_produce refuses the PG text dialect for the MySQL source")
                    }
                    WireFormat::MyTsv => {
                        // Read BINARY and format client-side (measured ~3x cheaper
                        // than CAST-to-text on the wire). Only TIME is CAST — its
                        // binary layout isn't covered by the decoders.
                        let sel = if c.udt == "time" {
                            format!("CAST({q} AS CHAR)")
                        } else {
                            q.clone()
                        };
                        (sel, Delivered::Text)
                    }
                };
                LaneCol { delivered, select }
            })
            .collect();
        Lane {
            format,
            cols,
            raw_frames: false,
            push_where: None,
        }
    }

    async fn span_stmts(
        &self,
        table: &str,
        plan: &TablePlan,
        lane: &Lane,
        want: usize,
        delta: Option<&Delta>,
    ) -> Result<Vec<String>> {
        self.span_stmts_hint(table, plan, lane, want, delta, None).await
    }

    async fn span_stmts_hint(
        &self,
        table: &str,
        plan: &TablePlan,
        lane: &Lane,
        want: usize,
        delta: Option<&Delta>,
        hint: Option<&(String, i64, i64)>,
    ) -> Result<Vec<String>> {
        let src_t = my_ident_path(table);
        let select_list = lane
            .cols
            .iter()
            .map(|c| c.select.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let dprobe = delta
            .map(|d| d.sql_and_predicate(&my_ident(&d.col), |lit| lit.to_string()))
            .unwrap_or_default();
        let mut dpred = dprobe.clone();
        if let Some(w) = &lane.push_where {
            dpred.push_str(&format!(" AND ({w})"));
        }
        let int_cursor = plan.cursor.as_deref().and_then(|c| {
            plan.cursor_plan()
                .filter(|pc| {
                    matches!(
                        pc.udt.as_str(),
                        "tinyint" | "smallint" | "mediumint" | "int" | "bigint"
                    )
                })
                .map(|_| c.to_string())
        });
        let mut stmts: Vec<String> = Vec::new();
        if want > 1 {
            if let Some(col) = &int_cursor {
                let qcol = my_ident(col);
                let hinted = hint
                    .filter(|(hc, lo, hi)| hc.eq_ignore_ascii_case(col) && lo <= hi)
                    .map(|(_, lo, hi)| (*lo, *hi));
                let bounds_opt = if let Some(b) = hinted {
                    Some(b)
                } else {
                    let minmax_sql = if dprobe.is_empty() {
                        format!(
                            "SELECT CAST(MIN({qcol}) AS CHAR), CAST(MAX({qcol}) AS CHAR) \
                             FROM {src_t}"
                        )
                    } else {
                        format!(
                            "SELECT CAST(MIN({qcol}) AS CHAR), CAST(MAX({qcol}) AS CHAR) \
                             FROM {src_t} WHERE true{dprobe}"
                        )
                    };
                    let (lo, hi): (Option<String>, Option<String>) = sqlx::query_as(&minmax_sql)
                        .fetch_one(&self.pool)
                        .await
                        .map_err(|e| Error::InvalidInput(format!("min/max of cursor {col}: {e}")))?;
                    match (lo.as_deref(), hi.as_deref()) {
                        (Some(l), Some(h)) => cursor_bounds(Some(l), Some(h)),
                        _ => {
                            if delta.is_some_and(Delta::has_lower) || lane.push_where.is_some() {
                                stmts.push(format!("SELECT {select_list} FROM {src_t} WHERE false"));
                            }
                            None
                        }
                    }
                };
                if let Some((lo, hi)) = bounds_opt {
                    let ranges = spans(lo, hi, want);
                    let last = ranges.len() - 1;
                    let nullable = plan.source_cursor_nullable();
                    for (k, (rlo, rhi)) in ranges.into_iter().enumerate() {
                        let range = span_range(&qcol, k == 0, k == last, rlo, rhi, nullable);
                        stmts.push(format!(
                            "SELECT {select_list} FROM {src_t} WHERE {range}{dpred}"
                        ));
                    }
                }
            }
        }
        if stmts.is_empty() {
            if dpred.is_empty() {
                stmts.push(format!("SELECT {select_list} FROM {src_t}"));
            } else {
                stmts.push(format!(
                    "SELECT {select_list} FROM {src_t} WHERE true{dpred}"
                ));
            }
        }
        Ok(stmts)
    }

    async fn run_workers<L: Loader>(
        &self,
        plan: &TablePlan,
        lane: &Lane,
        stmts: Vec<String>,
        pipes: Pipes<L>,
        chunk: usize,
    ) -> Result<u64> {
        let enc = match lane.format {
            WireFormat::PgCopyBinary => MyEnc::PgCopy(
                plan.cols
                    .iter()
                    .map(|c| my_pg(c).expect("validated at probe").0)
                    .collect(),
            ),
            WireFormat::RowBinary => MyEnc::RowBinary(std::sync::Arc::new(RbPlan::compile(
                plan.cols
                    .iter()
                    .map(|c| (my_rb(c).expect("validated at probe").0, c.nullable))
                    .collect(),
            ))),
            WireFormat::MyTsv => MyEnc::Tsv(plan.cols.iter().map(my_tsv).collect()),
            WireFormat::TabSeparated => {
                unreachable!("can_produce refuses the PG text dialect for the MySQL source")
            }
        };
        // Raw-plane canary, same dance as the Arrow lane: one probe connect
        // decides (and is retained in `idle_wires` so Worker #0 and subsequent
        // tables in multi-table runs reuse the authenticated connection!).
        // Refused dialects (TLS-verify, exotic auth) ride sqlx, and
        // APITAP_MY_RAW=0 forces the sqlx lane for A/B.
        let wire: Option<std::sync::Arc<Vec<MyAr>>> =
            if std::env::var("APITAP_MY_RAW").is_ok_and(|v| v == "0") {
                None
            } else {
                match plan
                    .cols
                    .iter()
                    .map(|c| my_ar(c).map(|(e, _)| e))
                    .collect::<Result<Vec<_>>>()
                {
                    Err(_) => None,
                    Ok(w) => {
                        let already_pooled = self
                            .idle_wires
                            .lock()
                            .ok()
                            .is_some_and(|g| !g.is_empty());
                        if already_pooled {
                            Some(std::sync::Arc::new(w))
                        } else {
                            match crate::shutdown::race_exit(MyWire::connect(&self.url)).await.map_err(|()| crate::pipeline::bootstrap_exit_error())? {
                                Ok(conn) => {
                                    if let Ok(mut g) = self.idle_wires.lock() {
                                        g.push(conn);
                                    }
                                    Some(std::sync::Arc::new(w))
                                }
                                Err(e) => {
                                    if std::env::var_os("APITAP_DEBUG").is_some() {
                                        eprintln!(
                                            "[apitap] mysql raw transfer plane declined: {e}"
                                        );
                                    }
                                    None
                                }
                            }
                        }
                    }
                }
            };
        let sockets = if pipes.any_parquet_direct_capable() && pipes.len() > 2 {
            crate::rcvbuf::Sockets::plan(pipes.len())
        } else {
            crate::rcvbuf::Sockets::unplanned(pipes.len())
        };
        let source_deadline = self.source_deadline;
        pipes
            .run(stmts, |_| match &wire {
                Some(w) => MyBody::Raw {
                    url: self.url.clone(),
                    enc: enc.clone(),
                    wire: w.clone(),
                    chunk,
                    idle_wires: self.idle_wires.clone(),
                    sockets: sockets.clone(),
                    source_deadline,
                },
                None => MyBody::Row {
                    pool: self.pool.clone(),
                    enc: enc.clone(),
                    chunk,
                    source_deadline,
                },
            })
            .await
    }
}

/// One transfer worker's plan, chosen once per connection canary: the raw
/// plane when a MyWire handshake succeeded, sqlx otherwise.
enum MyBody {
    Row {
        pool: MySqlPool,
        enc: MyEnc,
        chunk: usize,
        source_deadline: Option<std::time::Instant>,
    },
    Raw {
        url: std::sync::Arc<str>,
        enc: MyEnc,
        wire: std::sync::Arc<Vec<MyAr>>,
        chunk: usize,
        idle_wires: std::sync::Arc<std::sync::Mutex<Vec<MyWire>>>,
        sockets: crate::rcvbuf::Sockets,
        source_deadline: Option<std::time::Instant>,
    },
}

impl<L: Loader> PipeBody<L> for MyBody {
    async fn run(self, pipe: &mut Pipe<L>, spans: Spans) -> Result<Rows> {
        match self {
            MyBody::Row {
                pool,
                enc,
                chunk,
                source_deadline,
            } => row_worker(pool, spans, enc, pipe, chunk, source_deadline).await,
            MyBody::Raw {
                url,
                enc,
                wire,
                chunk,
                idle_wires,
                sockets,
                source_deadline,
            } => {
                raw_transfer_worker(
                    url,
                    spans,
                    enc,
                    wire,
                    pipe,
                    chunk,
                    idle_wires,
                    sockets,
                    source_deadline,
                )
                .await
            }
        }
    }
}

async fn race_my<T>(spans: &Spans, fut: impl std::future::Future<Output = T>) -> Result<T> {
    if spans.is_cancelled() { return Err(spans.cancel_error()); }
    tokio::select! {
        biased;
        v = fut => Ok(v),
        _ = spans.wait_cancelled() => Err(spans.cancel_error()),
    }
}

async fn acquire_mysql_sqlx(
    pool: &MySqlPool,
    spans: &Spans,
    is_mariadb: &mut Option<bool>,
    source_deadline: Option<std::time::Instant>,
) -> Result<(sqlx::pool::PoolConnection<sqlx::MySql>, bool)> {
    let mut conn = race_my(spans, pool.acquire()).await?.map_err(|e| Error::Transfer(format!("mysql acquire: {e}")))?;
    let mut timeout_set = false;
    if source_deadline.is_some() {
        let md = match *is_mariadb {
            Some(b) => b,
            None => {
                let b = match race_my(spans, probe_mysql_is_mariadb(&mut conn)).await { Ok(b) => b, Err(e) => { conn.close_on_drop(); return Err(e); } };
                *is_mariadb = Some(b);
                b
            }
        };
        timeout_set = match race_my(spans, apply_mysql_sqlx_timeout(&mut conn, md, source_deadline)).await { Ok(r) => r?, Err(e) => { conn.close_on_drop(); return Err(e); } };
    }
    Ok((conn, timeout_set))
}

#[derive(Clone)]
enum MyEnc {
    RowBinary(std::sync::Arc<RbPlan>),
    PgCopy(Vec<PgEnc>),
    /// MySQL text lane (for the MySQL sink's LOAD DATA): decode the binary wire
    /// value per column and render the exact LOAD DATA text client-side.
    Tsv(Vec<MyTsv>),
}

/// One worker: pulls SELECT statements, decodes rows off the wire, encodes the lane's
/// format, and streams into ONE sink loader, coalescing to ~`chunk`-byte sends.
async fn row_worker<L: Loader>(
    pool: MySqlPool,
    spans: Spans,
    enc: MyEnc,
    pipe: &mut Pipe<L>,
    chunk: usize,
    source_deadline: Option<std::time::Instant>,
) -> Result<Rows> {
    use futures::TryStreamExt;
    let dbg = row_timers();
    let (mut t_fetch, mut t_enc, mut t_send) = (
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    );
    let mut out: Vec<u8> = Vec::with_capacity(chunk + 64 * 1024);
    let mut pending_rows = 0u64;
    if let MyEnc::PgCopy(_) = &enc {
        pgc::header(&mut out);
    }
    let mut is_mariadb: Option<bool> = None;
    while let Some(sql) = spans.next()? {
        let (mut conn, timeout_set) =
            acquire_mysql_sqlx(&pool, &spans, &mut is_mariadb, source_deadline).await?;
        let mut cancel_err = None;
        {
            let mut rows = sqlx::query(&sql).fetch(&mut *conn);
            loop {
                let tf = dbg.then(std::time::Instant::now);
                let row = match race_my(&spans, rows.try_next()).await {
                    Ok(Ok(Some(r))) => r,
                    Ok(Ok(None)) => break,
                    Err(e) => { cancel_err = Some(e); break; }
                    Ok(Err(e)) => {
                        return Err(crate::read::map_source_timeout_err(
                            Error::Transfer(format!("mysql read: {e}")),
                            source_deadline,
                        ));
                    }
                };
                if let Some(tf) = tf {
                    t_fetch += tf.elapsed();
                }
                let te = dbg.then(std::time::Instant::now);
                let step = match &enc {
                    MyEnc::RowBinary(plan) => {
                        let mut r = Ok(());
                        for (i, (ty, nullable)) in plan.cols.iter().enumerate() {
                            r = raw_cell(&row, i)
                                .and_then(|c| encode_value(c, i, *ty, *nullable, &mut out));
                            if r.is_err() {
                                break;
                            }
                        }
                        r
                    }
                    MyEnc::Tsv(encs) => {
                        let mut r = Ok(());
                        for (i, enc) in encs.iter().enumerate() {
                            if i > 0 {
                                out.push(b'\t');
                            }
                            match raw_cell(&row, i) {
                                Ok(None) => out.extend_from_slice(b"\\N"),
                                Ok(Some(b)) => {
                                    if let Err(e) = tsv_write(*enc, b, &mut out) {
                                        r = Err(e);
                                        break;
                                    }
                                }
                                Err(e) => {
                                    r = Err(e);
                                    break;
                                }
                            }
                        }
                        if r.is_ok() {
                            out.push(b'\n');
                        }
                        r
                    }
                    MyEnc::PgCopy(plan) => {
                        pgc::tuple_start(plan.len(), &mut out);
                        let mut r = Ok(());
                        for (i, e) in plan.iter().enumerate() {
                            r = raw_cell(&row, i).and_then(|c| encode_pg(c, i, *e, &mut out));
                            if r.is_err() {
                                break;
                            }
                        }
                        r
                    }
                };
                if let Some(te) = te {
                    t_enc += te.elapsed();
                }
                step?;
                pending_rows += 1;
                if out.len() >= chunk {
                    let full = std::mem::replace(
                        &mut out,
                        pipe.reclaim()
                            .unwrap_or_else(|| Vec::with_capacity(chunk + 64 * 1024)),
                    );
                    let ts = std::time::Instant::now();
                    crate::progress::add_rows(std::mem::take(&mut pending_rows));
                    if let Err(e) = pipe.send(full).await { if spans.is_cancelled() { cancel_err = Some(e); break; } return Err(e); }
                    if dbg {
                        t_send += ts.elapsed();
                    }
                }
            }
        }
        if let Some(e) = cancel_err {
            conn.close_on_drop();
            return Err(e);
        }
        if timeout_set {
            use sqlx::Executor as _;
            let _ = conn
                .execute(mysql_restore_timeout_sql(is_mariadb.unwrap_or(false)))
                .await;
        }
    }
    if spans.is_cancelled() {
        return Err(spans.cancel_error());
    }
    if let MyEnc::PgCopy(_) = &enc {
        pgc::trailer(&mut out);
    }
    if !out.is_empty() {
        crate::progress::add_rows(std::mem::take(&mut pending_rows));
        pipe.send(out).await?;
    }
    if dbg {
        eprintln!(
            "[my worker] fetch(wire+parse)={:.1}s encode(cpu)={:.1}s send(backpressure)={:.1}s",
            t_fetch.as_secs_f64(),
            t_enc.as_secs_f64(),
            t_send.as_secs_f64()
        );
    }
    Ok(Rows::FromLoader)
}

/// [`row_worker`]'s raw-plane twin: own TCP connection, prepared span
/// SELECTs, row payloads walked in place off the socket buffer straight into
/// the lane encoders — sqlx's per-row machinery (BinaryRow allocation,
/// async-stream yields, tracing spans) is gone. Wire slices are identical to
/// what [`raw_cell`] hands over, so the encoders don't know which plane fed
/// them.
#[cold]
#[inline(never)]
fn mysql_row_pkt_err(p: &[u8]) -> Error {
    let msg = if p.len() >= 10 && p[3] == b'#' {
        String::from_utf8_lossy(&p[9..]).into_owned()
    } else if p.len() >= 3 {
        String::from_utf8_lossy(&p[3..]).into_owned()
    } else {
        "mysql error".into()
    };
    Error::Transfer(format!("mysql error: {msg}"))
}

#[allow(clippy::too_many_arguments)]
async fn raw_transfer_worker<L: Loader>(
    url: std::sync::Arc<str>,
    spans: Spans,
    enc: MyEnc,
    wire: std::sync::Arc<Vec<MyAr>>,
    pipe: &mut Pipe<L>,
    chunk: usize,
    idle_wires: std::sync::Arc<std::sync::Mutex<Vec<MyWire>>>,
    sockets: crate::rcvbuf::Sockets,
    source_deadline: Option<std::time::Instant>,
) -> Result<Rows> {
    let dbg = row_timers();
    let (mut t_fetch, t_enc, mut t_send) = (
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    );
    let use_slice = matches!(&enc, MyEnc::RowBinary(_)) && pipe.send_slice_capable();
    let use_parquet_direct = matches!(&enc, MyEnc::PgCopy(_)) && pipe.parquet_direct_capable();
    let mut slice_out: Vec<u8> = if use_slice {
        vec![0u8; chunk + 128 * 1024]
    } else {
        Vec::new()
    };
    let mut out_len = 0usize;
    let mut force_flush = false;
    let mut out: Vec<u8> = if use_slice || use_parquet_direct {
        Vec::new()
    } else {
        Vec::with_capacity(chunk + 64 * 1024)
    };
    let mut row_tmp = [0u8; 1024];
    let mut pending_rows = 0u64;
    if matches!(&enc, MyEnc::PgCopy(_)) && !use_parquet_direct {
        pgc::header(&mut out);
    }
    let (can_batch_my, mut rg_budget) = if use_parquet_direct {
        pipe.with_parquet_encoder(|pq| Ok((0, (pq.can_batch_mysql(), pq.rg_budget_rem()))))?
    } else {
        (false, 0)
    };
    let my_pq_plan = if use_parquet_direct && can_batch_my {
        Some(MyPqPlan::compile(&wire))
    } else {
        None
    };
    let mut my_stager = crate::wire::bqparquet::MyParquetStager::new(
        if my_pq_plan.is_some() { wire.len() } else { 0 },
    );
    let mut my_caches = if my_pq_plan.is_some() {
        vec![MyColCache::default(); wire.len()]
    } else {
        Vec::new()
    };
    let mut w = if source_deadline.is_some() {
        race_my(&spans, MyWire::connect(&url)).await??
    } else {
        match idle_wires.lock().ok().and_then(|mut g| g.pop()) {
            Some(conn) => conn,
            None => race_my(&spans, MyWire::connect(&url)).await??,
        }
    };
    let _rcv = if use_parquet_direct && sockets.pipes > 2 {
        if w.raw_fd() >= 0 {
            crate::rcvbuf::apply(
                w.raw_fd(),
                sockets,
                crate::rcvbuf::Plane::My,
                &crate::rcvbuf::endpoint_of(&url),
            )
        } else {
            crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::My)
        }
    } else {
        crate::rcvbuf::Reservation::default()
    };
    while let Some(sql) = spans.next()? {
        race_my(&spans, apply_mysql_wire_timeout(&mut w, source_deadline)).await??;
        let (sid, ncols) = match race_my(&spans, w.prepare(&sql)).await? {
            Ok(v) => v,
            Err(e) => return Err(crate::read::map_source_timeout_err(e, source_deadline)),
        };
        if ncols != wire.len() {
            return Err(Error::Transfer(format!(
                "mysql wire: span returned {ncols} columns, planned {}",
                wire.len()
            )));
        }
        race_my(&spans, w.execute(sid))
            .await?
            .map_err(|e| crate::read::map_source_timeout_err(e, source_deadline))?;
        loop {
            let tf = dbg.then(std::time::Instant::now);
            let more = match &enc {
                MyEnc::RowBinary(rb_plan) if use_slice => {
                    let bm_end = 1 + rb_plan.bm_len;
                    let fut = w.raw_frames_until(|view| match view {
                        mywire::FrameView::Batch {
                            buf,
                            deprecate_eof,
                            mut seq,
                        } => {
                            let mut at = 0usize;
                            let mut end = false;
                            let mut paused = false;
                            while buf.len() - at >= 4 {
                                let len = u32::from_le_bytes([
                                    buf[at],
                                    buf[at + 1],
                                    buf[at + 2],
                                    0,
                                ]) as usize;
                                if len >= 0xFF_FFFF || buf.len() - at - 4 < len {
                                    break;
                                }
                                if buf[at + 3] != seq {
                                    return Err(Error::Transfer(
                                        "mysql wire: protocol out of sync (packet sequence)".into(),
                                    ));
                                }
                                let p = &buf[at + 4..at + 4 + len];
                                match p.first() {
                                    Some(0x00) => {
                                        let need = p.len() + rb_plan.max_row_expansion;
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
                                                    rb_plan,
                                                    &mut slice_out[out_len..],
                                                )?;
                                                out_len += nw;
                                                pending_rows += 1;
                                                if out_len >= chunk {
                                                    paused = true;
                                                }
                                            } else {
                                                out.clear();
                                                encode_raw_rowbinary_general(
                                                    p,
                                                    &rb_plan.cols,
                                                    &mut out,
                                                )?;
                                                if out.len() <= slice_out.len() - out_len {
                                                    slice_out[out_len..out_len + out.len()]
                                                        .copy_from_slice(&out);
                                                    out_len += out.len();
                                                    out.clear();
                                                    pending_rows += 1;
                                                    if out_len >= chunk {
                                                        paused = true;
                                                    }
                                                } else {
                                                    pending_rows += 1;
                                                    paused = true;
                                                }
                                            }
                                        } else if out_len > 0 {
                                            // Flush accumulated chunk first without consuming this row.
                                            force_flush = true;
                                            paused = true;
                                            break;
                                        } else {
                                            // Single row larger than slice_out: encode into fallback Vec.
                                            out.clear();
                                            encode_raw_rowbinary_general(
                                                p,
                                                &rb_plan.cols,
                                                &mut out,
                                            )?;
                                            pending_rows += 1;
                                            paused = true;
                                        }
                                    }
                                    Some(0xFF) => {
                                        let msg = if p.len() >= 10 && p[3] == b'#' {
                                            String::from_utf8_lossy(&p[9..]).into_owned()
                                        } else if p.len() >= 3 {
                                            String::from_utf8_lossy(&p[3..]).into_owned()
                                        } else {
                                            "mysql error".into()
                                        };
                                        return Err(Error::Transfer(format!("mysql error: {msg}")));
                                    }
                                    Some(0xFE) if deprecate_eof || p.len() <= 5 => {
                                        end = true;
                                    }
                                    _ => {
                                        return Err(Error::Transfer(
                                            "mysql wire: protocol out of sync (row packet header)"
                                                .into(),
                                        ));
                                    }
                                }
                                seq = seq.wrapping_add(1);
                                at += 4 + len;
                                if end || paused {
                                    break;
                                }
                            }
                            Ok(mywire::FrameStep {
                                consumed: at,
                                seq,
                                end,
                                paused,
                            })
                        }
                        mywire::FrameView::Giant(giant) => {
                            out.clear();
                            encode_raw_rowbinary_general(giant, &rb_plan.cols, &mut out)?;
                            pending_rows += 1;
                            Ok(mywire::FrameStep {
                                consumed: 0,
                                seq: 0,
                                end: false,
                                paused: true,
                            })
                        }
                    });
                    race_my(&spans, fut).await??
                }
                MyEnc::RowBinary(rb_plan) => {
                    let fut = w.raw_frames_until(|view| match view {
                        mywire::FrameView::Batch {
                            buf,
                            deprecate_eof,
                            mut seq,
                        } => {
                            let mut at = 0usize;
                            let mut end = false;
                            let mut paused = false;
                            while buf.len() - at >= 4 {
                                let len = u32::from_le_bytes([
                                    buf[at],
                                    buf[at + 1],
                                    buf[at + 2],
                                    0,
                                ]) as usize;
                                if len >= 0xFF_FFFF || buf.len() - at - 4 < len {
                                    break;
                                }
                                if buf[at + 3] != seq {
                                    return Err(Error::Transfer(
                                        "mysql wire: protocol out of sync (packet sequence)".into(),
                                    ));
                                }
                                let p = &buf[at + 4..at + 4 + len];
                                match p.first() {
                                    Some(0x00) => {
                                        encode_raw_rowbinary_row(
                                            p,
                                            rb_plan,
                                            &mut row_tmp,
                                            &mut out,
                                        )?;
                                        pending_rows += 1;
                                        if out.len() >= chunk {
                                            paused = true;
                                        }
                                    }
                                    Some(0xFF) => {
                                        let msg = if p.len() >= 10 && p[3] == b'#' {
                                            String::from_utf8_lossy(&p[9..]).into_owned()
                                        } else if p.len() >= 3 {
                                            String::from_utf8_lossy(&p[3..]).into_owned()
                                        } else {
                                            "mysql error".into()
                                        };
                                        return Err(Error::Transfer(format!("mysql error: {msg}")));
                                    }
                                    Some(0xFE) if deprecate_eof || p.len() <= 5 => {
                                        end = true;
                                    }
                                    _ => {
                                        return Err(Error::Transfer(
                                            "mysql wire: protocol out of sync (row packet header)"
                                                .into(),
                                        ));
                                    }
                                }
                                seq = seq.wrapping_add(1);
                                at += 4 + len;
                                if end || paused {
                                    break;
                                }
                            }
                            Ok(mywire::FrameStep {
                                consumed: at,
                                seq,
                                end,
                                paused,
                            })
                        }
                        mywire::FrameView::Giant(giant) => {
                            encode_raw_rowbinary_general(giant, &rb_plan.cols, &mut out)?;
                            pending_rows += 1;
                            Ok(mywire::FrameStep {
                                consumed: 0,
                                seq: 0,
                                end: false,
                                paused: out.len() >= chunk,
                            })
                        }
                    });
                    race_my(&spans, fut).await??
                }
                MyEnc::PgCopy(_) if use_parquet_direct => {
                    let more = if let Some(pq_plan) = &my_pq_plan {
                        let fut = w.raw_frames_until(|view| match view {
                            mywire::FrameView::Batch {
                                buf,
                                deprecate_eof,
                                mut seq,
                            } => {
                                let mut at = 0usize;
                                let mut end = false;
                                let mut paused = false;
                                while !end && !paused && buf.len() - at >= 4 {
                                    my_stager.reset();
                                    let step = stage_my_packet_batch(
                                        buf,
                                        at,
                                        deprecate_eof,
                                        seq,
                                        rg_budget,
                                        pq_plan,
                                        &mut my_stager,
                                        &mut my_caches,
                                    )?;
                                    seq = step.seq;
                                    end = step.end;
                                    if step.consumed == 0 {
                                        break;
                                    }
                                    at += step.consumed;
                                    if my_stager.st_rows > 0 {
                                        let flushed = my_stager.st_rows as u64;
                                        let (ready, next_budget) =
                                            pipe.with_parquet_encoder(|pq| {
                                                pq.push_my_staged(&my_stager, buf)?;
                                                Ok((
                                                    flushed,
                                                    (pq.out.has_ready(), pq.rg_budget_rem()),
                                                ))
                                            })?;
                                        rg_budget = next_budget;
                                        crate::progress::add_rows(flushed);
                                        my_stager.reset();
                                        if ready {
                                            paused = true;
                                        }
                                    }
                                }
                                if at > 0 {
                                    crate::progress::add_bytes(at as u64);
                                }
                                Ok(mywire::FrameStep {
                                    consumed: at,
                                    seq,
                                    end,
                                    paused,
                                })
                            }
                            mywire::FrameView::Giant(giant) => {
                                let (ready, next_budget) = pipe.with_parquet_encoder(|pq| {
                                    decode_raw_mysql_parquet_row(giant, &wire, pq)?;
                                    Ok((1, (pq.out.has_ready(), pq.rg_budget_rem())))
                                })?;
                                rg_budget = next_budget;
                                crate::progress::add_rows(1);
                                crate::progress::add_bytes(giant.len() as u64);
                                Ok(mywire::FrameStep {
                                    consumed: 0,
                                    seq: 0,
                                    end: false,
                                    paused: ready,
                                })
                            }
                        });
                        race_my(&spans, fut).await??
                    } else {
                        let fut = w.raw_frames_until(|view| {
                            pipe.with_parquet_encoder(|pq| match view {
                                mywire::FrameView::Batch {
                                    buf,
                                    deprecate_eof,
                                    mut seq,
                                } => {
                                    let mut at = 0usize;
                                    let mut end = false;
                                    let mut paused = false;
                                    let mut added = 0u64;
                                    while buf.len() - at >= 4 {
                                        let len = u32::from_le_bytes([
                                            buf[at],
                                            buf[at + 1],
                                            buf[at + 2],
                                            0,
                                        ]) as usize;
                                        if len >= 0xFF_FFFF || buf.len() - at - 4 < len {
                                            break;
                                        }
                                        if buf[at + 3] != seq {
                                            return Err(Error::Transfer(
                                                "mysql wire: protocol out of sync (packet sequence)"
                                                    .into(),
                                            ));
                                        }
                                        let p = &buf[at + 4..at + 4 + len];
                                        match p.first() {
                                            Some(0x00) => {
                                                decode_raw_mysql_parquet_row(p, &wire, pq)?;
                                                added += 1;
                                                if (added & 63) == 0 && pq.out.has_ready() {
                                                    paused = true;
                                                }
                                            }
                                            Some(0xFF) => {
                                                return Err(mysql_row_pkt_err(p));
                                            }
                                            Some(0xFE) if deprecate_eof || p.len() <= 5 => {
                                                end = true;
                                            }
                                            _ => {
                                                return Err(Error::Transfer(
                                                    "mysql wire: protocol out of sync (row packet header)"
                                                        .into(),
                                                ));
                                            }
                                        }
                                        seq = seq.wrapping_add(1);
                                        at += 4 + len;
                                        if end || paused {
                                            break;
                                        }
                                    }
                                    if added > 0 {
                                        crate::progress::add_rows(added);
                                    }
                                    if at > 0 {
                                        crate::progress::add_bytes(at as u64);
                                    }
                                    Ok((
                                        added,
                                        mywire::FrameStep {
                                            consumed: at,
                                            seq,
                                            end,
                                            paused,
                                        },
                                    ))
                                }
                                mywire::FrameView::Giant(giant) => {
                                    decode_raw_mysql_parquet_row(giant, &wire, pq)?;
                                    crate::progress::add_rows(1);
                                    crate::progress::add_bytes(giant.len() as u64);
                                    Ok((
                                        1,
                                        mywire::FrameStep {
                                            consumed: 0,
                                            seq: 0,
                                            end: false,
                                            paused: pq.out.has_ready(),
                                        },
                                    ))
                                }
                            })
                        });
                        race_my(&spans, fut).await??
                    };
                    more
                }
                _ => {
                    let fut = w.rows_buffered_until(|p| {
                        match &enc {
                            MyEnc::RowBinary(_) => unreachable!(),
                            MyEnc::Tsv(encs) => {
                                walk_raw_cells(p, &wire, |i, c| {
                                    if i > 0 {
                                        out.push(b'\t');
                                    }
                                    match c {
                                        None => {
                                            out.extend_from_slice(b"\\N");
                                            Ok(())
                                        }
                                        Some(b) => tsv_write(encs[i], b, &mut out),
                                    }
                                })?;
                                out.push(b'\n');
                            }
                            MyEnc::PgCopy(plan) => {
                                pgc::tuple_start(plan.len(), &mut out);
                                walk_raw_cells(p, &wire, |i, c| {
                                    encode_pg(c, i, plan[i], &mut out)
                                })?;
                            }
                        }
                        pending_rows += 1;
                        Ok(out.len() < chunk)
                    });
                    race_my(&spans, fut).await??
                }
            };
            if let Some(tf) = tf {
                t_fetch += tf.elapsed();
            }
            if use_parquet_direct {
                let ts = dbg.then(std::time::Instant::now);
                pipe.flush_parquet_parts().await?;
                if let Some(ts) = ts {
                    t_send += ts.elapsed();
                }
            } else if use_slice {
                if out_len >= chunk || ((force_flush || !out.is_empty()) && out_len > 0) {
                    let ts = dbg.then(std::time::Instant::now);
                    crate::progress::add_rows(std::mem::take(&mut pending_rows));
                    pipe.send_slice(&slice_out[..out_len]).await?;
                    out_len = 0;
                    force_flush = false;
                    if let Some(ts) = ts {
                        t_send += ts.elapsed();
                    }
                }
                if !out.is_empty() {
                    let ts = dbg.then(std::time::Instant::now);
                    crate::progress::add_rows(std::mem::take(&mut pending_rows));
                    pipe.send_slice(&out).await?;
                    out.clear();
                    if let Some(ts) = ts {
                        t_send += ts.elapsed();
                    }
                }
            } else if out.len() >= chunk {
                let full = std::mem::take(&mut out);
                let ts = dbg.then(std::time::Instant::now);
                crate::progress::add_rows(std::mem::take(&mut pending_rows));
                pipe.send(full).await?;
                if let Some(ts) = ts {
                    t_send += ts.elapsed();
                }
                out = pipe
                    .reclaim()
                    .unwrap_or_else(|| Vec::with_capacity(chunk + 64 * 1024));
            }
            if !more {
                break;
            }
        }
        race_my(&spans, w.stmt_close(sid)).await??;
    }
    if spans.is_cancelled() {
        return Err(spans.cancel_error());
    }
    // Cleanly finished every span: park the authenticated connection for reuse
    // by the next table in a multi-table run (never for B225 timed reads).
    if source_deadline.is_none() {
        if let Ok(mut g) = idle_wires.lock() {
            if g.len() < 32 {
                g.push(w);
            }
        }
    }
    if use_parquet_direct {
        pipe.flush_parquet_parts().await?;
    } else if use_slice {
        if out_len > 0 {
            crate::progress::add_rows(std::mem::take(&mut pending_rows));
            pipe.send_slice(&slice_out[..out_len]).await?;
        }
        if !out.is_empty() {
            crate::progress::add_rows(std::mem::take(&mut pending_rows));
            pipe.send_slice(&out).await?;
        }
    } else {
        if let MyEnc::PgCopy(_) = &enc {
            pgc::trailer(&mut out);
        }
        if !out.is_empty() {
            crate::progress::add_rows(std::mem::take(&mut pending_rows));
            pipe.send(out).await?;
        }
    }
    if dbg {
        eprintln!(
            "[my raw transfer] fetch(wire)={:.1}s encode(cpu)={:.1}s send(backpressure)={:.1}s",
            t_fetch.as_secs_f64(),
            t_enc.as_secs_f64(),
            t_send.as_secs_f64()
        );
    }
    Ok(Rows::FromLoader)
}

impl MySqlSource {
    /// The read path's DIRECT lane: binary-protocol cells decode straight
    /// into per-worker [`BatchBuilder`]s — no intermediate COPY stream, no
    /// bounds walk, varlen values copied exactly once. Sealed batches go
    /// into `tx` (bounded — backpressure is the channel). Returns total
    /// rows. `APITAP_MY_ARROW=0` keeps the COPY lane for A/B.
    pub(crate) async fn run_arrow_read(
        &self,
        plan: &TablePlan,
        stmts: Vec<String>,
        kinds: Vec<ArrowKind>,
        batch_bytes: usize,
        tx: crate::read::BatchTx,
        workers: usize,
        gates: Vec<std::sync::Arc<crate::wire::arrowcol::KeyGate>>,
        recycle: Option<std::sync::Arc<std::sync::Mutex<Vec<crate::wire::arrowcol::ArrowBatch>>>>,
    ) -> Result<u64> {
        let encs: std::sync::Arc<Vec<MyAr>> = std::sync::Arc::new(
            plan.cols
                .iter()
                .map(|c| my_ar(c).map(|(e, _)| e))
                .collect::<Result<_>>()?,
        );
        // Raw plane canary: check process-wide cache first; on cold URL, dial
        // once and push the live authenticated socket into the warm MyWire pool
        // instead of throwing it away with QUIT.
        let mut raw = self.snap.is_some() || !std::env::var("APITAP_MY_RAW").is_ok_and(|v| v == "0");
        if raw && self.snap.is_none() {
            static CANARY_OK: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
                std::sync::OnceLock::new();
            let cache = CANARY_OK.get_or_init(|| std::sync::Mutex::new(std::collections::HashSet::new()));
            let known = cache.lock().ok().is_some_and(|g| g.contains(self.url.as_ref()));
            if !known {
                match crate::shutdown::race_exit(MyWire::connect(&self.url)).await.map_err(|()| crate::pipeline::bootstrap_exit_error())? {
                    Ok(w) => {
                        w.return_pooled(&self.url);
                        if let Ok(mut g) = cache.lock() {
                            g.insert(self.url.to_string());
                        }
                    }
                    Err(e) => {
                        if std::env::var_os("APITAP_DEBUG").is_some() {
                            eprintln!("[my raw] canary failed, sqlx lane: {e}");
                        }
                        raw = false;
                    }
                }
            }
        }
        // The read's sockets planned once, before any opens (W1 review R8).
        let sockets = crate::rcvbuf::Sockets::plan(workers);
        let gates = std::sync::Arc::new(gates);
        let source_deadline = self.source_deadline;
        let bodies: Vec<ArrowBody> = (0..workers)
            .map(|_| {
                let mut bb = BatchBuilder::new(kinds.clone(), batch_bytes);
                if let Some(pool) = &recycle {
                    bb.set_recycle(std::sync::Arc::clone(pool));
                }
                if raw {
                    ArrowBody::Raw {
                        url: self.url.clone(),
                        snap: self.snap.clone(),
                        encs: encs.clone(),
                        bb,
                        tx: tx.clone(),
                        sockets: sockets.clone(),
                        gates: gates.clone(),
                        source_deadline,
                    }
                } else {
                    ArrowBody::Row {
                        pool: self.pool.clone(),
                        encs: encs.clone(),
                        bb,
                        tx: tx.clone(),
                        source_deadline,
                    }
                }
            })
            .collect();
        // The loader-less lane runs through the same crew join loop as the
        // loader-bound lanes; only the body differs.
        crate::pipe::run_tasks(stmts, bodies).await
    }
}

/// One direct-Arrow read worker's plan. The body is loader-less (cells go into
/// a [`BatchBuilder`], sealed batches into `tx`), so it runs as a `SpanBody`.
enum ArrowBody {
    Row {
        pool: MySqlPool,
        encs: std::sync::Arc<Vec<MyAr>>,
        bb: BatchBuilder,
        tx: crate::read::BatchTx,
        source_deadline: Option<std::time::Instant>,
    },
    Raw {
        url: std::sync::Arc<str>,
        snap: Option<String>,
        encs: std::sync::Arc<Vec<MyAr>>,
        bb: BatchBuilder,
        tx: crate::read::BatchTx,
        /// The read's sockets: each one's receive buffer is sized for its
        /// share of the round trip and of the room ([`crate::rcvbuf`]).
        sockets: crate::rcvbuf::Sockets,
        gates: std::sync::Arc<Vec<std::sync::Arc<crate::wire::arrowcol::KeyGate>>>,
        source_deadline: Option<std::time::Instant>,
    },
}

impl crate::pipe::SpanBody for ArrowBody {
    async fn run(self, spans: Spans) -> Result<u64> {
        match self {
            ArrowBody::Row {
                pool,
                encs,
                bb,
                tx,
                source_deadline,
            } => arrow_row_worker(pool, spans, encs, bb, tx, source_deadline).await,
            ArrowBody::Raw {
                url,
                snap,
                encs,
                bb,
                tx,
                sockets,
                gates,
                source_deadline,
            } => {
                raw_arrow_worker(
                    url,
                    snap,
                    spans,
                    encs,
                    bb,
                    tx,
                    sockets,
                    gates,
                    source_deadline,
                )
                .await
            }
        }
    }
}

/// Walk one raw binary-protocol row payload, handing each column's wire
/// bytes (`None` for NULL) to `cell` in column order. Layout: 0x00 header,
/// NULL bitmap with a 2-bit offset, then values — fixed little-endian for
/// ints/floats, `[len][fields]` for temporals, length-encoded bytes for the
/// rest. The slices match what sqlx's [`raw_cell`] hands the encoders
/// (temporals keep their length byte, varlen values lose their prefix), so
/// the Arrow lane and the transfer lanes share this one frame.
fn walk_raw_cells<F>(p: &[u8], encs: &[MyAr], mut cell: F) -> Result<()>
where
    F: FnMut(usize, Option<&[u8]>) -> Result<()>,
{
    #[inline]
    fn take<'a>(p: &'a [u8], pos: usize, n: usize) -> Result<&'a [u8]> {
        // Checked: a lenenc length near u64::MAX overflowed (P2, T17).
        pos.checked_add(n)
            .and_then(|end| p.get(pos..end))
            .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))
    }
    let n = encs.len();
    let bm_len = (n + 7 + 2) / 8;
    let bm = take(p, 1, bm_len)?;
    let mut pos = 1 + bm_len;
    for (i, enc) in encs.iter().enumerate() {
        let bit = i + 2;
        if bm[bit / 8] & (1 << (bit % 8)) != 0 {
            cell(i, None)?;
            continue;
        }
        let b = match enc {
            MyAr::I8 | MyAr::U8 => take(p, pos, 1)?,
            MyAr::I16 | MyAr::U16 | MyAr::Year => take(p, pos, 2)?,
            MyAr::I32 | MyAr::U32 | MyAr::F32 => take(p, pos, 4)?,
            MyAr::I64 | MyAr::U64Dec | MyAr::F64 => take(p, pos, 8)?,
            MyAr::Date | MyAr::DateTime => {
                let l = *p
                    .get(pos)
                    .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                    as usize;
                take(p, pos, 1 + l)?
            }
            MyAr::Dec { .. } | MyAr::Str | MyAr::Bin => {
                let (l, h) = mywire::lenenc(&p[pos..])?;
                let b = take(p, pos + h, l as usize)?;
                pos += h; // the prefix; the value advances below
                b
            }
        };
        cell(i, Some(b))?;
        pos += b.len();
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
pub(crate) struct MyColCache {
    last_len: u8,
    last_w0: u64,
    last_w1: u64,
    last_val: i64,
    min_len: u8,
    min_key: u64,
    min_base_us: i64,
}

/// Pre-compiled instruction tape for staging non-NULL binary-protocol MySQL rows
/// into [`crate::wire::bqparquet::MyParquetStager`], fusing contiguous fixed numeric
/// tuples, temporal tuples, and variable-width string runs while skipping per-cell
/// `MyAr` matching and null-bitmap checks.
#[derive(Clone, Copy)]
enum MyPqOp {
    /// Fused 8-column OLTP prefix `(I32, Str/Bin x3, I16, I32, I64|F64, I64|F64)`.
    I32Str3Fixed2488(usize),
    /// Fused 7-column OLTP suffix `(Dec, I8, Date, DateTime, DateTime, Str/Bin x2)`.
    DecBoolDateDt2Str2 { col: usize, scale: u32 },
    /// Fused 4-column fixed numeric block `(I16, I32, I64|F64, I64|F64)` = 22 wire bytes.
    Fixed2488(usize),
    /// Fused 5-column fixed numeric block `(I64|F64, I16, I32, I64|F64, I64|F64)` = 30 wire bytes.
    Fixed82488(usize),
    /// Fused 4-column temporal block `(I8, Date, DateTime, DateTime)`.
    BoolDateDt2(usize),
    /// Unrolled 2-column run of `MyAr::Str | MyAr::Bin`.
    Str2(usize),
    /// Unrolled 3-column run of `MyAr::Str | MyAr::Bin`.
    Str3(usize),
    /// Contiguous run of `MyAr::Str | MyAr::Bin` columns (`start..start + count`).
    StrRun { start: usize, count: usize },
    I8(usize),
    U8(usize),
    I16(usize),
    U16(usize),
    I32(usize),
    U32(usize),
    I64(usize),
    U64Dec(usize),
    Dec { col: usize, scale: u32 },
    Date(usize),
    DateTime(usize),
}

pub(crate) struct MyPqPlan {
    encs: Vec<MyAr>,
    ops: Vec<MyPqOp>,
    bm_len: usize,
}

impl MyPqPlan {
    pub(crate) fn compile(wire: &[MyAr]) -> Self {
        let is_i64_bits = |a: MyAr| matches!(a, MyAr::I64 | MyAr::F64);
        let is_str = |a: MyAr| matches!(a, MyAr::Str | MyAr::Bin);
        let mut ops = Vec::with_capacity(wire.len());
        let mut i = 0usize;
        while i < wire.len() {
            if i + 8 <= wire.len()
                && matches!(wire[i], MyAr::I32)
                && is_str(wire[i + 1])
                && is_str(wire[i + 2])
                && is_str(wire[i + 3])
                && matches!(wire[i + 4], MyAr::I16)
                && matches!(wire[i + 5], MyAr::I32)
                && is_i64_bits(wire[i + 6])
                && is_i64_bits(wire[i + 7])
            {
                ops.push(MyPqOp::I32Str3Fixed2488(i));
                i += 8;
                continue;
            }
            if i + 7 <= wire.len() {
                if let MyAr::Dec { scale } = wire[i] {
                    if matches!(wire[i + 1], MyAr::I8)
                        && matches!(wire[i + 2], MyAr::Date)
                        && matches!(wire[i + 3], MyAr::DateTime)
                        && matches!(wire[i + 4], MyAr::DateTime)
                        && is_str(wire[i + 5])
                        && is_str(wire[i + 6])
                    {
                        ops.push(MyPqOp::DecBoolDateDt2Str2 { col: i, scale });
                        i += 7;
                        continue;
                    }
                }
            }
            if i + 5 <= wire.len()
                && is_i64_bits(wire[i])
                && matches!(wire[i + 1], MyAr::I16)
                && matches!(wire[i + 2], MyAr::I32)
                && is_i64_bits(wire[i + 3])
                && is_i64_bits(wire[i + 4])
            {
                ops.push(MyPqOp::Fixed82488(i));
                i += 5;
                continue;
            }
            if i + 4 <= wire.len()
                && matches!(wire[i], MyAr::I16)
                && matches!(wire[i + 1], MyAr::I32)
                && is_i64_bits(wire[i + 2])
                && is_i64_bits(wire[i + 3])
            {
                ops.push(MyPqOp::Fixed2488(i));
                i += 4;
                continue;
            }
            if i + 4 <= wire.len()
                && matches!(wire[i], MyAr::I8)
                && matches!(wire[i + 1], MyAr::Date)
                && matches!(wire[i + 2], MyAr::DateTime)
                && matches!(wire[i + 3], MyAr::DateTime)
            {
                ops.push(MyPqOp::BoolDateDt2(i));
                i += 4;
                continue;
            }
            if is_str(wire[i]) {
                let mut j = i + 1;
                while j < wire.len() && is_str(wire[j]) {
                    j += 1;
                }
                let count = j - i;
                ops.push(match count {
                    2 => MyPqOp::Str2(i),
                    3 => MyPqOp::Str3(i),
                    _ => MyPqOp::StrRun { start: i, count },
                });
                i = j;
                continue;
            }
            let op = match wire[i] {
                MyAr::I8 => MyPqOp::I8(i),
                MyAr::U8 => MyPqOp::U8(i),
                MyAr::I16 => MyPqOp::I16(i),
                MyAr::U16 | MyAr::Year => MyPqOp::U16(i),
                MyAr::I32 => MyPqOp::I32(i),
                MyAr::U32 | MyAr::F32 => MyPqOp::U32(i),
                MyAr::I64 | MyAr::F64 => MyPqOp::I64(i),
                MyAr::U64Dec => MyPqOp::U64Dec(i),
                MyAr::Dec { scale } => MyPqOp::Dec { col: i, scale },
                MyAr::Date => MyPqOp::Date(i),
                MyAr::DateTime => MyPqOp::DateTime(i),
                MyAr::Str | MyAr::Bin => unreachable!("handled by StrRun above"),
            };
            ops.push(op);
            i += 1;
        }
        let bm_len = (wire.len() + 7 + 2) / 8;
        Self {
            encs: wire.to_vec(),
            ops,
            bm_len,
        }
    }
}

#[inline(always)]
fn decode_my_date_cached(b: &[u8], c: &mut MyColCache) -> Result<i32> {
    if b.len() == 5 && b[0] == 4 {
        let key = u32::from_le_bytes([b[1], b[2], b[3], b[4]]) as u64;
        if c.last_len == 5 && c.last_w0 == key {
            return Ok(c.last_val as i32);
        }
        let ym = key & 0x00FF_FFFF;
        let day = (key >> 24) as u32;
        if c.min_len == 5 && c.min_key == ym && (1..=28).contains(&day) {
            let d = c.min_base_us as i32 + (day as i32);
            c.last_len = 5;
            c.last_w0 = key;
            c.last_val = d as i64;
            return Ok(d);
        }
        let d = bin_date_days_fast(b)?;
        c.last_len = 5;
        c.last_w0 = key;
        c.last_val = d as i64;
        c.min_len = 5;
        c.min_key = ym;
        c.min_base_us = (d - (day as i32)) as i64;
        return Ok(d);
    }
    bin_date_days_fast(b)
}

#[inline(always)]
fn decode_my_datetime_cached(b: &[u8], c: &mut MyColCache) -> Result<i64> {
    let tot = b.len();
    if tot == 12 {
        let w0 = u64::from_le_bytes(b[..8].try_into().unwrap());
        let w1 = u32::from_le_bytes(b[8..12].try_into().unwrap()) as u64;
        if c.last_len == 12 && c.last_w0 == w0 && c.last_w1 == w1 {
            return Ok(c.last_val);
        }
        let min_key = w0 & 0x00FF_FFFF_FFFF_FFFF;
        let sec = w0 >> 56;
        if c.min_len == 12 && c.min_key == min_key && sec < 60 && w1 < 1_000_000 {
            let v = c.min_base_us + (sec as i64) * 1_000_000 + (w1 as i64);
            c.last_len = 12;
            c.last_w0 = w0;
            c.last_w1 = w1;
            c.last_val = v;
            return Ok(v);
        }
    } else if tot == 8 {
        let w0 = u64::from_le_bytes(b[..8].try_into().unwrap());
        if c.last_len == 8 && c.last_w0 == w0 {
            return Ok(c.last_val);
        }
        let min_key = w0 & 0x00FF_FFFF_FFFF_FFFF;
        let sec = w0 >> 56;
        if c.min_len == 8 && c.min_key == min_key && sec < 60 {
            let v = c.min_base_us + (sec as i64) * 1_000_000;
            c.last_len = 8;
            c.last_w0 = w0;
            c.last_val = v;
            return Ok(v);
        }
    }
    decode_my_datetime_miss(b, c)
}

#[inline(never)]
fn decode_my_datetime_miss(b: &[u8], c: &mut MyColCache) -> Result<i64> {
    let tot = b.len();
    let v = bin_datetime_micros_fast(b)?;
    if tot == 12 {
        let w0 = u64::from_le_bytes(b[..8].try_into().unwrap());
        let w1 = u32::from_le_bytes(b[8..12].try_into().unwrap()) as u64;
        let min_key = w0 & 0x00FF_FFFF_FFFF_FFFF;
        let sec = w0 >> 56;
        let sec_us = (sec as i64) * 1_000_000 + (w1 as i64);
        c.last_len = 12;
        c.last_w0 = w0;
        c.last_w1 = w1;
        c.last_val = v;
        c.min_len = 12;
        c.min_key = min_key;
        c.min_base_us = v - sec_us;
    } else if tot == 8 {
        let w0 = u64::from_le_bytes(b[..8].try_into().unwrap());
        let min_key = w0 & 0x00FF_FFFF_FFFF_FFFF;
        let sec = w0 >> 56;
        c.last_len = 8;
        c.last_w0 = w0;
        c.last_val = v;
        c.min_len = 8;
        c.min_key = min_key;
        c.min_base_us = v - (sec as i64) * 1_000_000;
    }
    Ok(v)
}

#[cold]
#[inline(never)]
fn stage_my_dec_wide(
    b: &[u8],
    scale: u32,
    i: usize,
    k: usize,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
) -> Result<()> {
    let x = dec_bytes_to_scaled_i128(b, scale)?;
    stager.ensure_wide(i, k)[k] = x;
    Ok(())
}

#[inline(always)]
fn stage_my_dec_cached(
    b: &[u8],
    scale: u32,
    i: usize,
    k: usize,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
) -> Result<()> {
    if !stager.col_wide[i] {
        let n = b.len();
        if scale == 4 && (6..=14).contains(&n) && b[n - 5] == b'.' {
            let f0 = b[n - 4].wrapping_sub(b'0');
            let f1 = b[n - 3].wrapping_sub(b'0');
            let f2 = b[n - 2].wrapping_sub(b'0');
            let f3 = b[n - 1].wrapping_sub(b'0');
            if f0 < 10 && f1 < 10 && f2 < 10 && f3 < 10 {
                let mut iv = 0i64;
                let mut ok = true;
                for &ch in &b[..n - 5] {
                    let d = ch.wrapping_sub(b'0');
                    if d >= 10 {
                        ok = false;
                        break;
                    }
                    iv = iv * 10 + (d as i64);
                }
                if ok {
                    let frac = (f0 as i64) * 1000
                        + (f1 as i64) * 100
                        + (f2 as i64) * 10
                        + (f3 as i64);
                    stager.st_i64[i][k] = iv * 10_000 + frac;
                    return Ok(());
                }
            }
        }
        if n <= 20 && scale <= 18 {
            if let Ok(v) = dec_i64_fast(b, scale) {
                stager.st_i64[i][k] = v;
                return Ok(());
            }
        }
    }
    stage_my_dec_wide(b, scale, i, k, stager)
}

#[inline(always)]
fn stage_my_dec(
    b: &[u8],
    scale: u32,
    i: usize,
    k: usize,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
) -> Result<()> {
    if !stager.col_wide[i] && b.len() <= 20 && scale <= 18 {
        if let Ok(v) = dec_i64_fast(b, scale) {
            stager.st_i64[i][k] = v;
            return Ok(());
        }
    }
    stage_my_dec_wide(b, scale, i, k, stager)
}

pub(crate) struct MyStageBatchStep {
    pub(crate) consumed: usize,
    pub(crate) seq: u8,
    pub(crate) end: bool,
}

/// Stage up to `MY_ST_K` binary-protocol MySQL row packets (or until `rg_budget` / `EOF` /
/// incomplete frame) outside `raw_transfer_worker`'s async state machine, with a zero-dispatch
/// specialized loop for the 15-column OLTP shape `[I32Str3Fixed2488(0), DecBoolDateDt2Str2]`.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn stage_my_packet_batch(
    buf: &[u8],
    start_at: usize,
    deprecate_eof: bool,
    mut seq: u8,
    rg_budget: usize,
    pq_plan: &MyPqPlan,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<MyStageBatchStep> {
    use crate::wire::bqparquet::MY_ST_K;
    let ncols = pq_plan.encs.len();
    assert!(
        ncols <= stager.col_nulls.len()
            && ncols <= stager.col_wide.len()
            && ncols <= stager.st_i64.len()
            && ncols <= stager.st_i128.len()
            && ncols <= stager.st_off.len()
            && ncols <= stager.st_len.len()
            && ncols <= caches.len()
    );
    let mut at = start_at;
    let mut end = false;
    let mut staged_wire = 0usize;
    let col_overhead = ncols * 8;

    if pq_plan.bm_len == 3 && ncols == 15 {
        if let [MyPqOp::I32Str3Fixed2488(0), MyPqOp::DecBoolDateDt2Str2 { col: 8, scale }] =
            pq_plan.ops.as_slice()
        {
            let scale = *scale;
            while buf.len() - at >= 4 {
                let len =
                    u32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], 0]) as usize;
                if len >= 0xFF_FFFF || buf.len() - at - 4 < len {
                    break;
                }
                if buf[at + 3] != seq {
                    return Err(Error::Transfer(
                        "mysql wire: protocol out of sync (packet sequence)".into(),
                    ));
                }
                let p_off = at + 4;
                let p = &buf[p_off..p_off + len];
                match p.first() {
                    Some(0x00) => {
                        let k = stager.st_rows;
                        assert!(k < MY_ST_K);
                        let bm = p.get(1..4).ok_or_else(trunc_row)?;
                        if (bm[0] | bm[1] | bm[2]) == 0 {
                            let mut pos = 4usize;
                            let b0 = p.get(pos..pos + 4).ok_or_else(trunc_row)?;
                            pos += 4;
                            stager.st_i64[0][k] =
                                i32::from_le_bytes([b0[0], b0[1], b0[2], b0[3]]) as i64;
                            {
                                let offs = &mut stager.st_off[1..4];
                                let lens = &mut stager.st_len[1..4];
                                stage_one_my_str(p, p_off, &mut pos, &mut offs[0][k], &mut lens[0][k])?;
                                stage_one_my_str(p, p_off, &mut pos, &mut offs[1][k], &mut lens[1][k])?;
                                stage_one_my_str(p, p_off, &mut pos, &mut offs[2][k], &mut lens[2][k])?;
                            }
                            let bf = p.get(pos..pos + 22).ok_or_else(trunc_row)?;
                            pos += 22;
                            {
                                let cols = &mut stager.st_i64[4..8];
                                cols[0][k] = i16::from_le_bytes([bf[0], bf[1]]) as i64;
                                cols[1][k] =
                                    i32::from_le_bytes([bf[2], bf[3], bf[4], bf[5]]) as i64;
                                cols[2][k] = i64::from_le_bytes(bf[6..14].try_into().unwrap());
                                cols[3][k] = i64::from_le_bytes(bf[14..22].try_into().unwrap());
                            }
                            let dec_b = take_dec_slice(p, &mut pos)?;
                            stage_my_dec_cached(dec_b, scale, 8, k, stager)?;
                            stage_my_bool_date_dt2(p, &mut pos, 9, k, stager, caches)?;
                            {
                                let offs = &mut stager.st_off[13..15];
                                let lens = &mut stager.st_len[13..15];
                                stage_one_my_str(p, p_off, &mut pos, &mut offs[0][k], &mut lens[0][k])?;
                                stage_one_my_str(p, p_off, &mut pos, &mut offs[1][k], &mut lens[1][k])?;
                            }
                            stager.st_rows = k + 1;
                        } else {
                            stage_my_row_with_nulls(
                                p,
                                p_off,
                                k,
                                bm,
                                &pq_plan.encs,
                                stager,
                                caches,
                            )?;
                        }
                        staged_wire += len + col_overhead;
                        seq = seq.wrapping_add(1);
                        at += 4 + len;
                        if stager.st_rows >= MY_ST_K || staged_wire >= rg_budget {
                            break;
                        }
                        continue;
                    }
                    Some(0xFF) => return Err(mysql_row_pkt_err(p)),
                    Some(0xFE) if deprecate_eof || p.len() <= 5 => {
                        end = true;
                    }
                    _ => {
                        return Err(Error::Transfer(
                            "mysql wire: protocol out of sync (row packet header)".into(),
                        ));
                    }
                }
                seq = seq.wrapping_add(1);
                at += 4 + len;
                if end {
                    break;
                }
            }
            return Ok(MyStageBatchStep {
                consumed: at - start_at,
                seq,
                end,
            });
        }
    }

    stage_my_packet_batch_general(
        buf,
        start_at,
        deprecate_eof,
        seq,
        rg_budget,
        pq_plan,
        stager,
        caches,
    )
}

#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn stage_my_packet_batch_general(
    buf: &[u8],
    start_at: usize,
    deprecate_eof: bool,
    mut seq: u8,
    rg_budget: usize,
    pq_plan: &MyPqPlan,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<MyStageBatchStep> {
    use crate::wire::bqparquet::MY_ST_K;
    let ncols = pq_plan.encs.len();
    let mut at = start_at;
    let mut end = false;
    let mut staged_wire = 0usize;
    let col_overhead = ncols * 8;
    while buf.len() - at >= 4 {
        let len = u32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], 0]) as usize;
        if len >= 0xFF_FFFF || buf.len() - at - 4 < len {
            break;
        }
        if buf[at + 3] != seq {
            return Err(Error::Transfer(
                "mysql wire: protocol out of sync (packet sequence)".into(),
            ));
        }
        let p_off = at + 4;
        let p = &buf[p_off..p_off + len];
        match p.first() {
            Some(0x00) => {
                stage_raw_mysql_parquet_row_unchecked_cols(
                    buf,
                    p_off,
                    len,
                    pq_plan,
                    stager,
                    caches,
                )?;
                staged_wire += len + col_overhead;
                seq = seq.wrapping_add(1);
                at += 4 + len;
                if stager.st_rows >= MY_ST_K || staged_wire >= rg_budget {
                    break;
                }
                continue;
            }
            Some(0xFF) => return Err(mysql_row_pkt_err(p)),
            Some(0xFE) if deprecate_eof || p.len() <= 5 => {
                end = true;
            }
            _ => {
                return Err(Error::Transfer(
                    "mysql wire: protocol out of sync (row packet header)".into(),
                ));
            }
        }
        seq = seq.wrapping_add(1);
        at += 4 + len;
        if end {
            break;
        }
    }
    Ok(MyStageBatchStep {
        consumed: at - start_at,
        seq,
        end,
    })
}

/// Stage one binary-protocol MySQL row packet (`buf[p_off..p_off + p_len]`) into
/// `stager` at slot `stager.st_rows`, assuming the caller already asserted column slice
/// lengths once for the batch.
#[inline(always)]
fn stage_raw_mysql_parquet_row_unchecked_cols(
    buf: &[u8],
    p_off: usize,
    p_len: usize,
    plan: &MyPqPlan,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<()> {
    use crate::wire::bqparquet::MY_ST_K;
    let p = &buf[p_off..p_off + p_len];
    let k = stager.st_rows;
    assert!(k < MY_ST_K);
    let bm_len = plan.bm_len;
    let bm = p.get(1..1 + bm_len).ok_or_else(trunc_row)?;
    let no_nulls = match bm_len {
        1 => bm[0] == 0,
        2 => (bm[0] | bm[1]) == 0,
        3 => (bm[0] | bm[1] | bm[2]) == 0,
        _ => bm.iter().all(|&x| x == 0),
    };
    if no_nulls {
        return stage_my_row_no_nulls(p, p_off, k, plan, stager, caches);
    }
    stage_my_row_with_nulls(p, p_off, k, bm, &plan.encs, stager, caches)
}

/// Stage one binary-protocol MySQL row packet (`buf[p_off..p_off + p_len]`) into
/// `stager` at slot `stager.st_rows`, pre-decoding fixed primitives, temporals,
/// and decimals outside the `ParquetEncoder` mutex while leaving `Str`/`Bin` as
/// zero-copy `(offset, len)` slices into `buf`.
#[inline(always)]
#[allow(dead_code)]
fn stage_raw_mysql_parquet_row(
    buf: &[u8],
    p_off: usize,
    p_len: usize,
    plan: &MyPqPlan,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<()> {
    let ncols = plan.encs.len();
    assert!(
        ncols <= stager.col_nulls.len()
            && ncols <= stager.col_wide.len()
            && ncols <= stager.st_i64.len()
            && ncols <= stager.st_i128.len()
            && ncols <= stager.st_off.len()
            && ncols <= stager.st_len.len()
            && ncols <= caches.len()
    );
    stage_raw_mysql_parquet_row_unchecked_cols(buf, p_off, p_len, plan, stager, caches)
}

#[inline(always)]
fn stage_one_my_str(
    p: &[u8],
    p_off: usize,
    pos: &mut usize,
    off_out: &mut u32,
    len_out: &mut u32,
) -> Result<()> {
    let cur = *pos;
    let b0 = *p.get(cur).ok_or_else(trunc_row)?;
    if b0 < 0xFB {
        let l = b0 as usize;
        let val_pos = cur + 1;
        let end = val_pos + l;
        if end > p.len() {
            return Err(trunc_row());
        }
        *off_out = (p_off + val_pos) as u32;
        *len_out = l as u32;
        *pos = end;
        Ok(())
    } else if b0 == 0xFC {
        let hdr = p.get(cur + 1..cur + 3).ok_or_else(trunc_row)?;
        let l = u16::from_le_bytes([hdr[0], hdr[1]]) as usize;
        let val_pos = cur + 3;
        let end = val_pos + l;
        if end > p.len() {
            return Err(trunc_row());
        }
        *off_out = (p_off + val_pos) as u32;
        *len_out = l as u32;
        *pos = end;
        Ok(())
    } else {
        let (lv, hv) = mywire::lenenc(&p[cur..])?;
        let l = lv as usize;
        let val_pos = cur + hv;
        let end = val_pos
            .checked_add(l)
            .filter(|&e| e <= p.len())
            .ok_or_else(trunc_row)?;
        *off_out = (p_off + val_pos) as u32;
        *len_out = l as u32;
        *pos = end;
        Ok(())
    }
}

#[inline(always)]
fn stage_my_bool_date_dt2(
    p: &[u8],
    pos: &mut usize,
    c: usize,
    k: usize,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<()> {
    let cur = *pos;
    if cur + 7 <= p.len() && p[cur + 1] == 4 {
        let l1 = p[cur + 6] as usize;
        let off2 = cur + 7 + l1;
        if (l1 == 7 || l1 == 11) && off2 < p.len() {
            let l2 = p[off2] as usize;
            let end = off2 + 1 + l2;
            if (l2 == 7 || l2 == 11) && end <= p.len() {
                let v0 = (p[cur] as i8) as i64;
                let v1 = decode_my_date_cached(&p[cur + 1..cur + 6], &mut caches[c + 1])? as i64;
                let dt1 = &p[cur + 6..off2];
                let dt2 = &p[off2..end];
                let v2 = decode_my_datetime_cached(dt1, &mut caches[c + 2])?;
                let v3 = if l1 == l2
                    && u64::from_ne_bytes(dt1[..8].try_into().unwrap())
                        == u64::from_ne_bytes(dt2[..8].try_into().unwrap())
                    && (l1 == 7
                        || u32::from_ne_bytes(dt1[8..12].try_into().unwrap())
                            == u32::from_ne_bytes(dt2[8..12].try_into().unwrap()))
                {
                    v2
                } else {
                    decode_my_datetime_cached(dt2, &mut caches[c + 3])?
                };
                let cols = &mut stager.st_i64[c..c + 4];
                cols[0][k] = v0;
                cols[1][k] = v1;
                cols[2][k] = v2;
                cols[3][k] = v3;
                *pos = end;
                return Ok(());
            }
        }
    }
    {
        let mut pcur = cur;
        let b_bool = *p.get(pcur).ok_or_else(trunc_row)?;
        pcur += 1;
        let v0 = (b_bool as i8) as i64;

        let l_date = *p.get(pcur).ok_or_else(trunc_row)? as usize;
        let t_date = 1 + l_date;
        let bd = p.get(pcur..pcur + t_date).ok_or_else(trunc_row)?;
        pcur += t_date;
        let v1 = decode_my_date_cached(bd, &mut caches[c + 1])? as i64;

        let l_dt1 = *p.get(pcur).ok_or_else(trunc_row)? as usize;
        let t_dt1 = 1 + l_dt1;
        let bdt1 = p.get(pcur..pcur + t_dt1).ok_or_else(trunc_row)?;
        pcur += t_dt1;
        let v2 = decode_my_datetime_cached(bdt1, &mut caches[c + 2])?;

        let l_dt2 = *p.get(pcur).ok_or_else(trunc_row)? as usize;
        let t_dt2 = 1 + l_dt2;
        let bdt2 = p.get(pcur..pcur + t_dt2).ok_or_else(trunc_row)?;
        pcur += t_dt2;
        let v3 = if bdt1 == bdt2 {
            v2
        } else {
            decode_my_datetime_cached(bdt2, &mut caches[c + 3])?
        };

        let cols = &mut stager.st_i64[c..c + 4];
        cols[0][k] = v0;
        cols[1][k] = v1;
        cols[2][k] = v2;
        cols[3][k] = v3;
        *pos = pcur;
    }
    Ok(())
}

#[inline(always)]
fn stage_my_row_no_nulls(
    p: &[u8],
    p_off: usize,
    k: usize,
    plan: &MyPqPlan,
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<()> {
    assert!(k < crate::wire::bqparquet::MY_ST_K);
    let mut pos = 1 + plan.bm_len;
    for &op in &plan.ops {
        match op {
            MyPqOp::I32Str3Fixed2488(c) => {
                let b0 = p.get(pos..pos + 4).ok_or_else(trunc_row)?;
                pos += 4;
                stager.st_i64[c][k] = i32::from_le_bytes([b0[0], b0[1], b0[2], b0[3]]) as i64;
                {
                    let offs = &mut stager.st_off[c + 1..c + 4];
                    let lens = &mut stager.st_len[c + 1..c + 4];
                    stage_one_my_str(p, p_off, &mut pos, &mut offs[0][k], &mut lens[0][k])?;
                    stage_one_my_str(p, p_off, &mut pos, &mut offs[1][k], &mut lens[1][k])?;
                    stage_one_my_str(p, p_off, &mut pos, &mut offs[2][k], &mut lens[2][k])?;
                }
                let bf = p.get(pos..pos + 22).ok_or_else(trunc_row)?;
                pos += 22;
                let cols = &mut stager.st_i64[c + 4..c + 8];
                cols[0][k] = i16::from_le_bytes([bf[0], bf[1]]) as i64;
                cols[1][k] = i32::from_le_bytes([bf[2], bf[3], bf[4], bf[5]]) as i64;
                cols[2][k] = i64::from_le_bytes(bf[6..14].try_into().unwrap());
                cols[3][k] = i64::from_le_bytes(bf[14..22].try_into().unwrap());
            }
            MyPqOp::DecBoolDateDt2Str2 { col: c, scale } => {
                let b = take_dec_slice(p, &mut pos)?;
                stage_my_dec(b, scale, c, k, stager)?;
                stage_my_bool_date_dt2(p, &mut pos, c + 1, k, stager, caches)?;
                let offs = &mut stager.st_off[c + 5..c + 7];
                let lens = &mut stager.st_len[c + 5..c + 7];
                stage_one_my_str(p, p_off, &mut pos, &mut offs[0][k], &mut lens[0][k])?;
                stage_one_my_str(p, p_off, &mut pos, &mut offs[1][k], &mut lens[1][k])?;
            }
            MyPqOp::Fixed82488(c) => {
                let b = p.get(pos..pos + 30).ok_or_else(trunc_row)?;
                pos += 30;
                let cols = &mut stager.st_i64[c..c + 5];
                cols[0][k] = i64::from_le_bytes(b[0..8].try_into().unwrap());
                cols[1][k] = i16::from_le_bytes([b[8], b[9]]) as i64;
                cols[2][k] = i32::from_le_bytes([b[10], b[11], b[12], b[13]]) as i64;
                cols[3][k] = i64::from_le_bytes(b[14..22].try_into().unwrap());
                cols[4][k] = i64::from_le_bytes(b[22..30].try_into().unwrap());
            }
            MyPqOp::Fixed2488(c) => {
                let b = p.get(pos..pos + 22).ok_or_else(trunc_row)?;
                pos += 22;
                let cols = &mut stager.st_i64[c..c + 4];
                cols[0][k] = i16::from_le_bytes([b[0], b[1]]) as i64;
                cols[1][k] = i32::from_le_bytes([b[2], b[3], b[4], b[5]]) as i64;
                cols[2][k] = i64::from_le_bytes(b[6..14].try_into().unwrap());
                cols[3][k] = i64::from_le_bytes(b[14..22].try_into().unwrap());
            }
            MyPqOp::BoolDateDt2(c) => {
                stage_my_bool_date_dt2(p, &mut pos, c, k, stager, caches)?;
            }
            MyPqOp::Str2(s) => {
                let offs = &mut stager.st_off[s..s + 2];
                let lens = &mut stager.st_len[s..s + 2];
                stage_one_my_str(p, p_off, &mut pos, &mut offs[0][k], &mut lens[0][k])?;
                stage_one_my_str(p, p_off, &mut pos, &mut offs[1][k], &mut lens[1][k])?;
            }
            MyPqOp::Str3(s) => {
                let offs = &mut stager.st_off[s..s + 3];
                let lens = &mut stager.st_len[s..s + 3];
                stage_one_my_str(p, p_off, &mut pos, &mut offs[0][k], &mut lens[0][k])?;
                stage_one_my_str(p, p_off, &mut pos, &mut offs[1][k], &mut lens[1][k])?;
                stage_one_my_str(p, p_off, &mut pos, &mut offs[2][k], &mut lens[2][k])?;
            }
            MyPqOp::StrRun { start, count } => {
                let offs = &mut stager.st_off[start..start + count];
                let lens = &mut stager.st_len[start..start + count];
                for idx in 0..count {
                    stage_one_my_str(p, p_off, &mut pos, &mut offs[idx][k], &mut lens[idx][k])?;
                }
            }
            MyPqOp::I8(i) => {
                let b = *p.get(pos).ok_or_else(trunc_row)?;
                pos += 1;
                stager.st_i64[i][k] = (b as i8) as i64;
            }
            MyPqOp::U8(i) => {
                let b = *p.get(pos).ok_or_else(trunc_row)?;
                pos += 1;
                stager.st_i64[i][k] = b as i64;
            }
            MyPqOp::I16(i) => {
                let b = p.get(pos..pos + 2).ok_or_else(trunc_row)?;
                pos += 2;
                stager.st_i64[i][k] = i16::from_le_bytes([b[0], b[1]]) as i64;
            }
            MyPqOp::U16(i) => {
                let b = p.get(pos..pos + 2).ok_or_else(trunc_row)?;
                pos += 2;
                stager.st_i64[i][k] = u16::from_le_bytes([b[0], b[1]]) as i64;
            }
            MyPqOp::I32(i) => {
                let b = p.get(pos..pos + 4).ok_or_else(trunc_row)?;
                pos += 4;
                stager.st_i64[i][k] = i32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64;
            }
            MyPqOp::U32(i) => {
                let b = p.get(pos..pos + 4).ok_or_else(trunc_row)?;
                pos += 4;
                stager.st_i64[i][k] = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64;
            }
            MyPqOp::I64(i) => {
                let b = p.get(pos..pos + 8).ok_or_else(trunc_row)?;
                pos += 8;
                stager.st_i64[i][k] = i64::from_le_bytes(b.try_into().unwrap());
            }
            MyPqOp::U64Dec(i) => {
                let b = p.get(pos..pos + 8).ok_or_else(trunc_row)?;
                pos += 8;
                let x = u64::from_le_bytes(b.try_into().unwrap()) as i128;
                stager.ensure_wide(i, k)[k] = x;
            }
            MyPqOp::Dec { col: i, scale } => {
                let b = take_dec_slice(p, &mut pos)?;
                stage_my_dec(b, scale, i, k, stager)?;
            }
            MyPqOp::Date(i) => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let tot = 1 + l;
                let b = p.get(pos..pos + tot).ok_or_else(trunc_row)?;
                pos += tot;
                stager.st_i64[i][k] = decode_my_date_cached(b, &mut caches[i])? as i64;
            }
            MyPqOp::DateTime(i) => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let tot = 1 + l;
                let b = p.get(pos..pos + tot).ok_or_else(trunc_row)?;
                pos += tot;
                stager.st_i64[i][k] = decode_my_datetime_cached(b, &mut caches[i])?;
            }
        }
    }
    stager.st_rows = k + 1;
    Ok(())
}

#[cold]
#[inline(never)]
fn stage_my_row_with_nulls(
    p: &[u8],
    p_off: usize,
    k: usize,
    bm: &[u8],
    encs: &[MyAr],
    stager: &mut crate::wire::bqparquet::MyParquetStager,
    caches: &mut [MyColCache],
) -> Result<()> {
    #[inline(always)]
    fn take<'a>(p: &'a [u8], pos: usize, n: usize) -> Result<&'a [u8]> {
        pos.checked_add(n)
            .and_then(|end| p.get(pos..end))
            .ok_or_else(trunc_row)
    }
    let mut pos = 1 + bm.len();
    for (i, &enc) in encs.iter().enumerate() {
        let bit = i + 2;
        if bm[bit >> 3] & (1 << (bit & 7)) != 0 {
            stager.set_null(i, k);
            continue;
        }
        match enc {
            MyAr::I8 => {
                let b = take(p, pos, 1)?;
                pos += 1;
                stager.st_i64[i][k] = (b[0] as i8) as i64;
            }
            MyAr::U8 => {
                let b = take(p, pos, 1)?;
                pos += 1;
                stager.st_i64[i][k] = b[0] as i64;
            }
            MyAr::I16 => {
                let b = take(p, pos, 2)?;
                pos += 2;
                stager.st_i64[i][k] = i16::from_le_bytes([b[0], b[1]]) as i64;
            }
            MyAr::U16 | MyAr::Year => {
                let b = take(p, pos, 2)?;
                pos += 2;
                stager.st_i64[i][k] = u16::from_le_bytes([b[0], b[1]]) as i64;
            }
            MyAr::I32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                stager.st_i64[i][k] = i32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64;
            }
            MyAr::U32 | MyAr::F32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                stager.st_i64[i][k] = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64;
            }
            MyAr::I64 | MyAr::F64 => {
                let b = take(p, pos, 8)?;
                pos += 8;
                stager.st_i64[i][k] = i64::from_le_bytes(b.try_into().unwrap());
            }
            MyAr::U64Dec => {
                let b = take(p, pos, 8)?;
                pos += 8;
                let x = u64::from_le_bytes(b.try_into().unwrap()) as i128;
                stager.ensure_wide(i, k)[k] = x;
            }
            MyAr::Dec { scale } => {
                let b = take_dec_slice(p, &mut pos)?;
                stage_my_dec(b, scale, i, k, stager)?;
            }
            MyAr::Date => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let tot = 1 + l;
                let b = take(p, pos, tot)?;
                pos += tot;
                stager.st_i64[i][k] = decode_my_date_cached(b, &mut caches[i])? as i64;
            }
            MyAr::DateTime => {
                let l = *p.get(pos).ok_or_else(trunc_row)? as usize;
                let tot = 1 + l;
                let b = take(p, pos, tot)?;
                pos += tot;
                stager.st_i64[i][k] = decode_my_datetime_cached(b, &mut caches[i])?;
            }
            MyAr::Str | MyAr::Bin => {
                let (l, h) = match p.get(pos) {
                    Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
                    _ => {
                        let (lv, hv) = mywire::lenenc(&p[pos..])?;
                        (lv as usize, hv)
                    }
                };
                let _ = take(p, pos + h, l)?;
                stager.st_off[i][k] = (p_off + pos + h) as u32;
                stager.st_len[i][k] = l as u32;
                pos += h + l;
            }
        }
    }
    stager.st_rows = k + 1;
    Ok(())
}

/// Walk one raw binary-protocol MySQL row payload straight into a
/// [`crate::wire::bqparquet::ParquetEncoder`] — bypasses `MyEnc::PgCopy`
/// completely (no big-endian byte swaps, no `u64 -> ASCII -> PG NUMERIC -> i128`,
/// no `0x01` jsonb copy, no intermediate `out: Vec<u8>`).
#[cold]
#[inline(never)]
pub(crate) fn decode_raw_mysql_parquet_row(
    p: &[u8],
    encs: &[MyAr],
    pq: &mut crate::wire::bqparquet::ParquetEncoder,
) -> Result<()> {
    #[inline(always)]
    fn take<'a>(p: &'a [u8], pos: usize, n: usize) -> Result<&'a [u8]> {
        pos.checked_add(n)
            .and_then(|end| p.get(pos..end))
            .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))
    }
    let n = encs.len();
    let bm_len = (n + 7 + 2) / 8;
    let bm = take(p, 1, bm_len)?;
    let mut pos = 1 + bm_len;
    for (i, &enc) in encs.iter().enumerate() {
        let bit = i + 2;
        if bm[bit >> 3] & (1 << (bit & 7)) != 0 {
            pq.push_direct_null(i)?;
            continue;
        }
        match enc {
            MyAr::I8 => {
                let b = take(p, pos, 1)?;
                pos += 1;
                pq.push_direct_i64(i, (b[0] as i8) as i64)?;
            }
            MyAr::U8 => {
                let b = take(p, pos, 1)?;
                pos += 1;
                pq.push_direct_i64(i, b[0] as i64)?;
            }
            MyAr::I16 => {
                let b = take(p, pos, 2)?;
                pos += 2;
                pq.push_direct_i64(i, i16::from_le_bytes([b[0], b[1]]) as i64)?;
            }
            MyAr::U16 | MyAr::Year => {
                let b = take(p, pos, 2)?;
                pos += 2;
                pq.push_direct_i64(i, u16::from_le_bytes([b[0], b[1]]) as i64)?;
            }
            MyAr::I32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                pq.push_direct_i64(i, i32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64)?;
            }
            MyAr::U32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                pq.push_direct_i64(i, u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64)?;
            }
            MyAr::I64 => {
                let b = take(p, pos, 8)?;
                pos += 8;
                pq.push_direct_i64(i, i64::from_le_bytes(b.try_into().unwrap()))?;
            }
            MyAr::U64Dec => {
                let b = take(p, pos, 8)?;
                pos += 8;
                pq.push_direct_dec_i128(i, u64::from_le_bytes(b.try_into().unwrap()) as i128)?;
            }
            MyAr::F32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                pq.push_direct_f32(i, f32::from_le_bytes([b[0], b[1], b[2], b[3]]))?;
            }
            MyAr::F64 => {
                let b = take(p, pos, 8)?;
                pos += 8;
                pq.push_direct_f64(i, f64::from_le_bytes(b.try_into().unwrap()))?;
            }
            MyAr::Dec { scale } => {
                let (l, h) = match p.get(pos) {
                    Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
                    _ => {
                        let (lv, hv) = mywire::lenenc(&p[pos..])?;
                        (lv as usize, hv)
                    }
                };
                let b = take(p, pos + h, l)?;
                pos += h + l;
                if b.len() <= 20 && scale <= 18 {
                    match dec_i64_fast(b, scale) {
                        Ok(v) => pq.push_direct_dec_i64(i, v)?,
                        Err(_) => pq.push_direct_dec_i128(i, dec_bytes_to_scaled_i128(b, scale)?)?,
                    }
                } else {
                    pq.push_direct_dec_i128(i, dec_bytes_to_scaled_i128(b, scale)?)?;
                }
            }
            MyAr::Date => {
                let l = *p
                    .get(pos)
                    .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                    as usize;
                let b = take(p, pos, 1 + l)?;
                pos += 1 + l;
                pq.push_direct_date_days(i, bin_date_days_fast(b)?)?;
            }
            MyAr::DateTime => {
                let l = *p
                    .get(pos)
                    .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                    as usize;
                let b = take(p, pos, 1 + l)?;
                pos += 1 + l;
                pq.push_direct_ts_micros(i, bin_datetime_micros_fast(b)?)?;
            }
            MyAr::Str | MyAr::Bin => {
                let (l, h) = match p.get(pos) {
                    Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
                    _ => {
                        let (lv, hv) = mywire::lenenc(&p[pos..])?;
                        (lv as usize, hv)
                    }
                };
                let b = take(p, pos + h, l)?;
                pos += h + l;
                pq.push_direct_bytes(i, b)?;
            }
        }
    }
    pq.finish_direct_row()
}

/// Walk one raw binary-protocol MySQL row payload straight into the Arrow
/// [`BatchBuilder`] with zero `CellVal` boxing, an all-non-null fast branch,
/// 1-byte `< 0xFB` lenenc inline checks, `dec_i64_fast`, and cached date/datetime
/// decoding.
#[inline]
fn walk_raw_row_cached(
    p: &[u8],
    encs: &[MyAr],
    bb: &mut BatchBuilder,
    caches: &mut [MyColCache],
) -> Result<()> {
    #[inline(always)]
    fn take<'a>(p: &'a [u8], pos: usize, n: usize) -> Result<&'a [u8]> {
        pos.checked_add(n)
            .and_then(|end| p.get(pos..end))
            .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))
    }
    #[inline(always)]
    fn take_lenenc<'a>(p: &'a [u8], pos: &mut usize) -> Result<&'a [u8]> {
        let (l, h) = match p.get(*pos) {
            Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
            _ => {
                let (lv, hv) = mywire::lenenc(&p[*pos..])?;
                let lv = usize::try_from(lv)
                    .map_err(|_| Error::Transfer("mysql wire: truncated row".into()))?;
                (lv, hv)
            }
        };
        let b = take(p, *pos + h, l)?;
        *pos += h + l;
        Ok(b)
    }
    let n = encs.len();
    let bm_len = (n + 7 + 2) / 8;
    let bm = take(p, 1, bm_len)?;
    let mut pos = 1 + bm_len;
    let mut has_null = (bm[0] & !0x03) != 0;
    if !has_null && bm_len > 1 {
        for &b in &bm[1..] {
            if b != 0 {
                has_null = true;
                break;
            }
        }
    }
    let use_cache = caches.len() == n;
    if !has_null {
        for (i, &enc) in encs.iter().enumerate() {
            match enc {
                MyAr::I8 => {
                    let b = take(p, pos, 1)?;
                    pos += 1;
                    bb.append_i16(i, (b[0] as i8) as i16);
                }
                MyAr::U8 => {
                    let b = take(p, pos, 1)?;
                    pos += 1;
                    bb.append_i16(i, b[0] as i16);
                }
                MyAr::I16 => {
                    let b = take(p, pos, 2)?;
                    pos += 2;
                    bb.append_i16(i, i16::from_le_bytes([b[0], b[1]]));
                }
                MyAr::Year => {
                    let b = take(p, pos, 2)?;
                    pos += 2;
                    bb.append_i16(i, u16::from_le_bytes([b[0], b[1]]) as i16);
                }
                MyAr::U16 => {
                    let b = take(p, pos, 2)?;
                    pos += 2;
                    bb.append_i32(i, u16::from_le_bytes([b[0], b[1]]) as i32);
                }
                MyAr::I32 => {
                    let b = take(p, pos, 4)?;
                    pos += 4;
                    bb.append_i32(i, i32::from_le_bytes([b[0], b[1], b[2], b[3]]));
                }
                MyAr::U32 => {
                    let b = take(p, pos, 4)?;
                    pos += 4;
                    bb.append_i64(i, u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64);
                }
                MyAr::I64 => {
                    let b = take(p, pos, 8)?;
                    pos += 8;
                    let a: [u8; 8] = b.try_into().unwrap();
                    bb.append_i64(i, i64::from_le_bytes(a));
                }
                MyAr::U64Dec => {
                    let b = take(p, pos, 8)?;
                    pos += 8;
                    let a: [u8; 8] = b.try_into().unwrap();
                    bb.append_dec128(i, u64::from_le_bytes(a) as i128);
                }
                MyAr::F32 => {
                    let b = take(p, pos, 4)?;
                    pos += 4;
                    bb.append_f32(i, f32::from_le_bytes([b[0], b[1], b[2], b[3]]));
                }
                MyAr::F64 => {
                    let b = take(p, pos, 8)?;
                    pos += 8;
                    let a: [u8; 8] = b.try_into().unwrap();
                    bb.append_f64(i, f64::from_le_bytes(a));
                }
                MyAr::Dec { scale } => {
                    let b = take_lenenc(p, &mut pos)?;
                    let v = if b.len() <= 20 && scale <= 18 {
                        match dec_i64_fast(b, scale) {
                            Ok(v) => v as i128,
                            Err(_) => dec_bytes_to_scaled_i128(b, scale)?,
                        }
                    } else {
                        dec_bytes_to_scaled_i128(b, scale)?
                    };
                    bb.append_dec128(i, v);
                }
                MyAr::Date => {
                    let l = *p
                        .get(pos)
                        .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                        as usize;
                    let b = take(p, pos, 1 + l)?;
                    pos += 1 + l;
                    let days = if use_cache {
                        decode_my_date_cached(b, &mut caches[i])?
                    } else {
                        bin_date_days_fast(b)?
                    };
                    bb.append_date_days(i, days);
                }
                MyAr::DateTime => {
                    let l = *p
                        .get(pos)
                        .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                        as usize;
                    let b = take(p, pos, 1 + l)?;
                    pos += 1 + l;
                    let us = if use_cache {
                        decode_my_datetime_cached(b, &mut caches[i])?
                    } else {
                        bin_datetime_micros_fast(b)?
                    };
                    bb.append_ts_micros(i, us);
                }
                MyAr::Str => {
                    let b = take_lenenc(p, &mut pos)?;
                    bb.append_str(i, b);
                }
                MyAr::Bin => {
                    let b = take_lenenc(p, &mut pos)?;
                    bb.append_bin(i, b);
                }
            }
        }
        return Ok(());
    }
    for (i, &enc) in encs.iter().enumerate() {
        let bit = i + 2;
        if bm[bit >> 3] & (1 << (bit & 7)) != 0 {
            bb.append_null(i);
            continue;
        }
        match enc {
            MyAr::I8 => {
                let b = take(p, pos, 1)?;
                pos += 1;
                bb.append_i16(i, (b[0] as i8) as i16);
            }
            MyAr::U8 => {
                let b = take(p, pos, 1)?;
                pos += 1;
                bb.append_i16(i, b[0] as i16);
            }
            MyAr::I16 => {
                let b = take(p, pos, 2)?;
                pos += 2;
                bb.append_i16(i, i16::from_le_bytes([b[0], b[1]]));
            }
            MyAr::Year => {
                let b = take(p, pos, 2)?;
                pos += 2;
                bb.append_i16(i, u16::from_le_bytes([b[0], b[1]]) as i16);
            }
            MyAr::U16 => {
                let b = take(p, pos, 2)?;
                pos += 2;
                bb.append_i32(i, u16::from_le_bytes([b[0], b[1]]) as i32);
            }
            MyAr::I32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                bb.append_i32(i, i32::from_le_bytes([b[0], b[1], b[2], b[3]]));
            }
            MyAr::U32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                bb.append_i64(i, u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as i64);
            }
            MyAr::I64 => {
                let b = take(p, pos, 8)?;
                pos += 8;
                let a: [u8; 8] = b.try_into().unwrap();
                bb.append_i64(i, i64::from_le_bytes(a));
            }
            MyAr::U64Dec => {
                let b = take(p, pos, 8)?;
                pos += 8;
                let a: [u8; 8] = b.try_into().unwrap();
                bb.append_dec128(i, u64::from_le_bytes(a) as i128);
            }
            MyAr::F32 => {
                let b = take(p, pos, 4)?;
                pos += 4;
                bb.append_f32(i, f32::from_le_bytes([b[0], b[1], b[2], b[3]]));
            }
            MyAr::F64 => {
                let b = take(p, pos, 8)?;
                pos += 8;
                let a: [u8; 8] = b.try_into().unwrap();
                bb.append_f64(i, f64::from_le_bytes(a));
            }
            MyAr::Dec { scale } => {
                let b = take_lenenc(p, &mut pos)?;
                let v = if b.len() <= 20 && scale <= 18 {
                    match dec_i64_fast(b, scale) {
                        Ok(v) => v as i128,
                        Err(_) => dec_bytes_to_scaled_i128(b, scale)?,
                    }
                } else {
                    dec_bytes_to_scaled_i128(b, scale)?
                };
                bb.append_dec128(i, v);
            }
            MyAr::Date => {
                let l = *p
                    .get(pos)
                    .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                    as usize;
                let b = take(p, pos, 1 + l)?;
                pos += 1 + l;
                let days = if use_cache {
                    decode_my_date_cached(b, &mut caches[i])?
                } else {
                    bin_date_days_fast(b)?
                };
                bb.append_date_days(i, days);
            }
            MyAr::DateTime => {
                let l = *p
                    .get(pos)
                    .ok_or_else(|| Error::Transfer("mysql wire: truncated row".into()))?
                    as usize;
                let b = take(p, pos, 1 + l)?;
                pos += 1 + l;
                let us = if use_cache {
                    decode_my_datetime_cached(b, &mut caches[i])?
                } else {
                    bin_datetime_micros_fast(b)?
                };
                bb.append_ts_micros(i, us);
            }
            MyAr::Str => {
                let b = take_lenenc(p, &mut pos)?;
                bb.append_str(i, b);
            }
            MyAr::Bin => {
                let b = take_lenenc(p, &mut pos)?;
                bb.append_bin(i, b);
            }
        }
    }
    Ok(())
}

/// Walk one raw row payload straight into the Arrow builder — the read
/// lane's binding without per-column temporal caches.
fn walk_raw_row(p: &[u8], encs: &[MyAr], bb: &mut BatchBuilder) -> Result<()> {
    walk_raw_row_cached(p, encs, bb, &mut [])
}

/// Wire-level pre-filter for MySQL binary rows with one or more `KeyGate`s on
/// any leading integer columns (`0..=gate_max`): walks only up to `gate_max`
/// directly in the raw `[0x00, null_bitmap, fields...]` packet and skips
/// decoding all remaining columns (CHAR/VARCHAR/DECIMAL/DATE) on any miss.
#[inline]
fn my_wire_gates_pass(
    p: &[u8],
    encs: &[MyAr],
    nbm: usize,
    gates_by_col: &[Vec<std::sync::Arc<crate::wire::arrowcol::KeyGate>>],
    gate_max: usize,
) -> Option<bool> {
    if p.first().copied() != Some(0x00) || p.len() < 1 + nbm {
        return None;
    }
    let last = gate_max.min(encs.len().saturating_sub(1));
    let mut off = 1 + nbm;
    for (c, enc) in encs.iter().enumerate().take(last + 1) {
        let cg = &gates_by_col[c];
        let bit = c + 2;
        let is_null = (*p.get(1 + (bit >> 3))? & (1u8 << (bit & 7))) != 0;
        if is_null {
            if !cg.is_empty() {
                return Some(false);
            }
            continue;
        }
        if cg.is_empty() {
            match enc {
                MyAr::I8 | MyAr::U8 => {
                    off += 1;
                    if off > p.len() {
                        return None;
                    }
                }
                MyAr::I16 | MyAr::U16 | MyAr::Year => {
                    off += 2;
                    if off > p.len() {
                        return None;
                    }
                }
                MyAr::I32 | MyAr::U32 | MyAr::F32 => {
                    off += 4;
                    if off > p.len() {
                        return None;
                    }
                }
                MyAr::I64 | MyAr::U64Dec | MyAr::F64 => {
                    off += 8;
                    if off > p.len() {
                        return None;
                    }
                }
                MyAr::Date | MyAr::DateTime => {
                    let l = *p.get(off)? as usize;
                    off += 1 + l;
                    if off > p.len() {
                        return None;
                    }
                }
                MyAr::Dec { .. } | MyAr::Str | MyAr::Bin => {
                    let (l, h) = match p.get(off) {
                        Some(&b0) if b0 < 0xFB => (b0 as usize, 1usize),
                        Some(_) => {
                            let (lv, hv) = mywire::lenenc(&p[off..]).ok()?;
                            (usize::try_from(lv).ok()?, hv)
                        }
                        None => return None,
                    };
                    off = off.checked_add(h)?.checked_add(l)?;
                    if off > p.len() {
                        return None;
                    }
                }
            }
            continue;
        }
        let val_i64: i64 = match enc {
            MyAr::I8 => {
                let v = i64::from(*p.get(off)? as i8);
                off += 1;
                v
            }
            MyAr::U8 => {
                let v = i64::from(*p.get(off)?);
                off += 1;
                v
            }
            MyAr::I16 => {
                let v = i64::from(i16::from_le_bytes(p.get(off..off + 2)?.try_into().ok()?));
                off += 2;
                v
            }
            MyAr::U16 | MyAr::Year => {
                let v = i64::from(u16::from_le_bytes(p.get(off..off + 2)?.try_into().ok()?));
                off += 2;
                v
            }
            MyAr::I32 => {
                let v = i64::from(i32::from_le_bytes(p.get(off..off + 4)?.try_into().ok()?));
                off += 4;
                v
            }
            MyAr::U32 => {
                let v = i64::from(u32::from_le_bytes(p.get(off..off + 4)?.try_into().ok()?));
                off += 4;
                v
            }
            MyAr::I64 => {
                let v = i64::from_le_bytes(p.get(off..off + 8)?.try_into().ok()?);
                off += 8;
                v
            }
            _ => return None,
        };
        for g in cg {
            if !g.has(val_i64) {
                return Some(false);
            }
        }
    }
    Some(true)
}

/// One raw-plane worker: own TCP connection, prepared span SELECTs, rows
/// walked in place from the socket buffer into the column builders.
#[allow(clippy::too_many_arguments)]
async fn raw_arrow_worker(
    url: std::sync::Arc<str>,
    snap: Option<String>,
    spans: Spans,
    encs: std::sync::Arc<Vec<MyAr>>,
    mut bb: BatchBuilder,
    tx: crate::read::BatchTx,
    sockets: crate::rcvbuf::Sockets,
    gates: std::sync::Arc<Vec<std::sync::Arc<crate::wire::arrowcol::KeyGate>>>,
    source_deadline: Option<std::time::Instant>,
) -> Result<u64> {
    let dbg = row_timers();
    let (mut t_dec, mut t_send) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
    let cancelled = || Error::Transfer("read cancelled by consumer".into());
    // B225: Timed reads dial a dedicated socket and never return it to the shared
    // warm pool so modified `max_execution_time` / `max_statement_time` cannot leak.
    let (mut w, mut from_pool) = match &snap {
        Some(t) => (take_snapshot_conn(t)?, false),
        None if source_deadline.is_some() => (
            race_my(&spans, MyWire::connect(&url)).await??,
            false,
        ),
        None => race_my(&spans, MyWire::connect_pooled(&url)).await??,
    };
    // An explicit receive buffer by the law (autotuning grew each socket to
    // tcp_rmem's 6 MiB behind a 0.5-core reader), held in the account while
    // the worker lives.
    let mut _rcv = if w.raw_fd() >= 0 {
        crate::rcvbuf::apply(w.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::My, &crate::rcvbuf::endpoint_of(&url))
    } else {
        crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::My)
    };
    let mut caches = vec![MyColCache::default(); encs.len()];
    let nbm = (encs.len() + 9) / 8;
    let gate_max = gates.iter().map(|g| g.col).max().unwrap_or(0);
    let mut gates_by_col: Vec<Vec<std::sync::Arc<crate::wire::arrowcol::KeyGate>>> = vec![Vec::new(); encs.len()];
    for g in gates.iter() {
        if g.col < gates_by_col.len() {
            gates_by_col[g.col].push(std::sync::Arc::clone(g));
        }
    }
    let mut first_span = true;
    while let Some(sql) = spans.next()? {
        race_my(&spans, apply_mysql_wire_timeout(&mut w, source_deadline)).await??;
        let (sid, ncols) = match race_my(&spans, w.prepare(&sql)).await? {
            Ok(v) => v,
            Err(_) if first_span && from_pool && snap.is_none() => {
                // Pooled idle socket went stale; redial fresh once seamlessly.
                w = race_my(&spans, MyWire::connect(&url)).await??;
                from_pool = false;
                _rcv = if w.raw_fd() >= 0 {
                    crate::rcvbuf::apply(w.raw_fd(), sockets.clone(), crate::rcvbuf::Plane::My, &crate::rcvbuf::endpoint_of(&url))
                } else {
                    crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::My)
                };
                race_my(&spans, w.prepare(&sql)).await??
            }
            Err(e) => return Err(crate::read::map_source_timeout_err(e, source_deadline)),
        };
        first_span = false;
        if ncols != encs.len() {
            return Err(Error::Transfer(format!(
                "mysql wire: span returned {ncols} columns, planned {}",
                encs.len()
            )));
        }
        race_my(&spans, w.execute(sid))
            .await?
            .map_err(|e| crate::read::map_source_timeout_err(e, source_deadline))?;
        loop {
            // Every row the socket buffer holds, decoded in one pass; the
            // batch is sealed between passes (a pass is at most the 1 MiB
            // read buffer, so a batch overshoots its size by that at most).
            let tf = dbg.then(std::time::Instant::now);
            let more = race_my(&spans, w
                .rows_buffered(|p| {
                    if !gates.is_empty()
                        && my_wire_gates_pass(p, &encs, nbm, &gates_by_col, gate_max) == Some(false)
                    {
                        return Ok(());
                    }
                    walk_raw_row_cached(p, &encs, &mut bb, &mut caches)?;
                    bb.row_done();
                    Ok(())
                }))
                .await?
                .map_err(|e| crate::read::map_source_timeout_err(e, source_deadline))?;
            if let Some(tf) = tf {
                t_dec += tf.elapsed();
            }
            if let Some(batch) = bb.take_ready()? {
                let ts = dbg.then(std::time::Instant::now);
                tx.send(Ok(batch)).await.map_err(|_| cancelled())?;
                if let Some(ts) = ts {
                    t_send += ts.elapsed();
                }
            }
            if !more {
                break;
            }
        }
        race_my(&spans, w.stmt_close(sid)).await??;
    }
    if spans.is_cancelled() {
        return Err(spans.cancel_error());
    }
    if source_deadline.is_none() {
        if snap.is_none() {
            w.return_pooled(&url);
        } else if w.exec("COMMIT").await.is_ok() {
            w.return_pooled(&url);
        }
    } else if snap.is_some() {
        let _ = w.exec("COMMIT").await;
    }
    if let Some(batch) = bb.finish()? {
        tx.send(Ok(batch)).await.map_err(|_| cancelled())?;
    }
    if dbg {
        eprintln!(
            "[my raw worker] wire+decode={:.1}s send(backpressure)={:.1}s",
            t_dec.as_secs_f64(),
            t_send.as_secs_f64()
        );
    }
    Ok(bb.rows_total())
}

/// One direct-lane worker: pull span statements until the queue drains,
/// stream rows, append cells column-by-column, seal by size. The seal
/// check runs every 64 rows — `acc_bytes` sums every column and is too
/// hot for every row.
async fn arrow_row_worker(
    pool: MySqlPool,
    spans: Spans,
    encs: std::sync::Arc<Vec<MyAr>>,
    mut bb: BatchBuilder,
    tx: crate::read::BatchTx,
    source_deadline: Option<std::time::Instant>,
) -> Result<u64> {
    use futures::TryStreamExt;
    let dbg = row_timers();
    let (mut t_fetch, mut t_dec, mut t_send) = (
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
        std::time::Duration::ZERO,
    );
    let cancelled = || Error::Transfer("read cancelled by consumer".into());
    // A sqlx connection: the pipe is in the account at its unsized price.
    let _rcv = crate::rcvbuf::unsized_pipe(crate::rcvbuf::Plane::My);
    let mut since_seal = 0u32;
    let mut is_mariadb: Option<bool> = None;
    while let Some(sql) = spans.next()? {
        let (mut conn, timeout_set) =
            acquire_mysql_sqlx(&pool, &spans, &mut is_mariadb, source_deadline).await?;
        let mut cancel_err = None;
        {
            let mut rows = sqlx::query(&sql).fetch(&mut *conn);
            loop {
                let tf = dbg.then(std::time::Instant::now);
                let row = match race_my(&spans, rows.try_next()).await {
                    Ok(Ok(Some(r))) => r,
                    Ok(Ok(None)) => break,
                    Err(e) => { cancel_err = Some(e); break; }
                    Ok(Err(e)) => {
                        return Err(crate::read::map_source_timeout_err(
                            Error::Transfer(format!("mysql read: {e}")),
                            source_deadline,
                        ));
                    }
                };
                if let Some(tf) = tf {
                    t_fetch += tf.elapsed();
                }
                let td = dbg.then(std::time::Instant::now);
                for (i, enc) in encs.iter().enumerate() {
                    match raw_cell(&row, i)? {
                        None => bb.append_cell(i, CellVal::Null),
                        Some(b) => bb.append_cell(i, ar_cell(b, *enc)?),
                    }
                }
                bb.row_done();
                if let Some(td) = td {
                    t_dec += td.elapsed();
                }
                since_seal += 1;
                if since_seal >= 64 {
                    since_seal = 0;
                    if let Some(batch) = bb.take_ready()? {
                        let ts = dbg.then(std::time::Instant::now);
                        if tx.send(Ok(batch)).await.is_err() {
                            if spans.is_cancelled() { cancel_err = Some(spans.cancel_error()); break; }
                            return Err(cancelled());
                        }
                        if let Some(ts) = ts {
                            t_send += ts.elapsed();
                        }
                    }
                }
            }
        }
        if let Some(e) = cancel_err {
            conn.close_on_drop();
            return Err(e);
        }
        if timeout_set {
            use sqlx::Executor as _;
            let _ = conn
                .execute(mysql_restore_timeout_sql(is_mariadb.unwrap_or(false)))
                .await;
        }
    }
    if spans.is_cancelled() {
        return Err(spans.cancel_error());
    }
    if let Some(batch) = bb.finish()? {
        tx.send(Ok(batch)).await.map_err(|_| cancelled())?;
    }
    if dbg {
        eprintln!(
            "[my arrow worker] fetch(wire+parse)={:.1}s decode(cpu)={:.1}s send(backpressure)={:.1}s",
            t_fetch.as_secs_f64(),
            t_dec.as_secs_f64(),
            t_send.as_secs_f64()
        );
    }
    Ok(bb.rows_total())
}

#[cfg(test)]
mod tests {
    /// P2: a short cell is an error at every width, and a binary DATETIME
    /// claiming more bytes than it has is refused, not indexed.
    #[test]
    fn short_cells_and_datetimes_are_errors_not_panics() {
        assert!(super::ar_cell(&[], super::MyAr::U8).is_err());
        let mut v = Vec::new();
        for (bytes, unsigned) in [(1, false), (1, true), (2, false), (2, true)] {
            let enc = super::MyTsv::Int { bytes, unsigned };
            assert!(
                super::tsv_write(enc, &[], &mut v).is_err(),
                "{bytes} {unsigned}"
            );
        }
        assert!(super::tsv_write(
            super::MyTsv::Int {
                bytes: 2,
                unsigned: true
            },
            &[1],
            &mut v
        )
        .is_err());
        assert!(super::write_datetime(&[11, 0xE8, 0x07, 1, 1], &mut v).is_err());
    }

    /// P1-5: unsigned bounds arrive as text; the helper parses them and, on a
    /// BIGINT UNSIGNED tail beyond i64, refuses so the caller reads fully
    /// instead of wrapping to a negative span.
    #[test]
    fn cursor_bounds_parse_unsigned_text_and_refuse_beyond_i64() {
        assert_eq!(cursor_bounds(Some("5"), Some("10")), Some((5, 10)));
        assert_eq!(cursor_bounds(Some("-3"), Some("-1")), Some((-3, -1)));
        assert_eq!(
            cursor_bounds(Some("0"), Some("4294967295")),
            Some((0, 4294967295))
        );
        assert_eq!(
            cursor_bounds(Some("0"), Some("18446744073709551615")),
            None,
            "u64::MAX does not fit i64 — refuse, never wrap"
        );
        assert_eq!(cursor_bounds(None, Some("1")), None);
        assert_eq!(cursor_bounds(Some("junk"), Some("1")), None);
    }
    use super::*;

    /// The raw-plane row walker against a hand-built binary-protocol row:
    /// nulls via the offset-2 bitmap, fixed widths, temporal `[len][...]`
    /// payloads, and a lenenc string long enough to need a 2-byte prefix.
    #[test]
    fn raw_row_walker_decodes_a_synthetic_packet() {
        use crate::wire::arrowcol::FinishedCol;
        let encs = [
            MyAr::I32,
            MyAr::Str,
            MyAr::Dec { scale: 2 },
            MyAr::Date,
            MyAr::I64,
        ];
        let kinds = vec![
            ArrowKind::Int32,
            ArrowKind::Utf8,
            ArrowKind::Decimal { p: 10, s: 2 },
            ArrowKind::Date32,
            ArrowKind::Int64,
        ];
        // Bitmap: (5 cols + 2 offset + 7) / 8 = 1 byte.
        // Row 1: 42, "hi", "12.34", 2024-02-08, NULL(i64 → bit 6).
        let mut p = vec![0x00, 0b0100_0000];
        p.extend_from_slice(&42i32.to_le_bytes());
        p.extend_from_slice(&[2, b'h', b'i']);
        p.extend_from_slice(&[5, b'1', b'2', b'.', b'3', b'4']);
        p.extend_from_slice(&[4, 0xe8, 0x07, 2, 8]); // 2024-02-08
        let mut bb = BatchBuilder::new(kinds.clone(), usize::MAX >> 1);
        walk_raw_row(&p, &encs, &mut bb).unwrap();
        bb.row_done();
        // Row 2: NULL i32 (bit 2), 300-byte string (lenenc 0xFC), rest set.
        let mut p = vec![0x00, 0b0000_0100];
        p.extend_from_slice(&[0xFC, 0x2C, 0x01]); // 300
        p.extend_from_slice(&[b'x'; 300]);
        p.extend_from_slice(&[1, b'7']);
        p.extend_from_slice(&[0]); // zero-length date payload is the ZERO date
        p.extend_from_slice(&(-5i64).to_le_bytes());
        // zero date must error loudly (same policy as the COPY lane)
        let err = walk_raw_row(&p, &encs, &mut bb).unwrap_err();
        assert!(format!("{err}").contains("DATE"), "{err}");
        // Row 2 fixed: real date.
        let mut p = vec![0x00, 0b0000_0100];
        p.extend_from_slice(&[0xFC, 0x2C, 0x01]);
        p.extend_from_slice(&[b'x'; 300]);
        p.extend_from_slice(&[1, b'7']);
        p.extend_from_slice(&[4, 0xe8, 0x07, 2, 9]);
        p.extend_from_slice(&(-5i64).to_le_bytes());
        let mut bb = BatchBuilder::new(kinds, usize::MAX >> 1);
        walk_raw_row(&p, &encs, &mut bb).unwrap();
        bb.row_done();
        let batch = bb.finish().unwrap().expect("rows");
        assert_eq!(batch.rows, 1);
        match &batch.cols[0] {
            FinishedCol::I32 { validity, data } => {
                assert!(validity.is_some());
                assert_eq!(data, &vec![0]);
            }
            _ => unreachable!(),
        }
        match &batch.cols[1] {
            FinishedCol::Utf8 { offsets, data, .. } => {
                assert_eq!(offsets, &vec![0, 300]);
                assert!(data.iter().all(|&b| b == b'x'));
            }
            _ => unreachable!(),
        }
        match &batch.cols[2] {
            FinishedCol::Dec128 { data, .. } => assert_eq!(data, &vec![700]),
            _ => unreachable!(),
        }
        match &batch.cols[4] {
            FinishedCol::I64 { data, .. } => assert_eq!(data, &vec![-5]),
            _ => unreachable!(),
        }
    }

    /// The direct-Arrow lane must deliver EXACTLY what the COPY lane
    /// delivers — the read schema (and polars dtypes) cannot depend on
    /// which lane runs. One matrix over every udt the mappers know.
    #[test]
    fn my_ar_delivery_mirrors_my_pg() {
        let col = |udt: &str, ddl: Option<&str>, p: Option<i32>, s: Option<i32>| ColumnPlan {
            name: "c".into(),
            nullable: true,
            int_pk: false,
            native_ddl: ddl.map(|d| d.to_string()),
            udt: udt.into(),
            precision: p,
            scale: s,
            base: None,
        };
        let mut cases: Vec<ColumnPlan> = Vec::new();
        for udt in [
            "tinyint",
            "smallint",
            "mediumint",
            "int",
            "bigint",
            "float",
            "double",
            "date",
            "datetime",
            "timestamp",
            "year",
            "char",
            "varchar",
            "tinytext",
            "text",
            "mediumtext",
            "longtext",
            "enum",
            "set",
            "time",
            "json",
            "binary",
            "varbinary",
            "tinyblob",
            "blob",
            "mediumblob",
            "longblob",
            "bit",
        ] {
            cases.push(col(udt, None, None, None));
            cases.push(col(udt, Some(&format!("{udt} unsigned")), None, None));
        }
        cases.push(col("decimal", None, Some(18), Some(4)));
        cases.push(col("decimal", None, Some(65), Some(10)));
        cases.push(col("decimal", None, None, None));
        for c in &cases {
            let pg = my_pg(c).expect("my_pg").1;
            let ar = my_ar(c).expect("my_ar").1;
            assert_eq!(pg, ar, "udt={} ddl={:?}", c.udt, c.native_ddl);
        }
    }

    fn tw(enc: MyTsv, b: &[u8]) -> String {
        let mut o = Vec::new();
        tsv_write(enc, b, &mut o).unwrap();
        String::from_utf8(o).unwrap()
    }

    /// D29: YEAR goes out as four digits, so the zero year stays 0000.
    #[test]
    fn a_year_is_four_digits() {
        assert_eq!(tw(MyTsv::Year, &0u16.to_le_bytes()), "0000");
        assert_eq!(tw(MyTsv::Year, &2026u16.to_le_bytes()), "2026");
        assert_eq!(tw(MyTsv::Year, &1901u16.to_le_bytes()), "1901");
    }

    #[test]
    fn tsv_formatters_render_load_data_text() {
        // ints (LE binary → decimal text)
        assert_eq!(
            tw(
                MyTsv::Int {
                    bytes: 4,
                    unsigned: false
                },
                &(-42i32).to_le_bytes()
            ),
            "-42"
        );
        assert_eq!(
            tw(
                MyTsv::Int {
                    bytes: 1,
                    unsigned: true
                },
                &[255]
            ),
            "255"
        );
        assert_eq!(
            tw(
                MyTsv::Int {
                    bytes: 8,
                    unsigned: true
                },
                &u64::MAX.to_le_bytes()
            ),
            "18446744073709551615"
        );
        // float round-trips via ryu
        assert_eq!(tw(MyTsv::F64, &1.5f64.to_le_bytes()), "1.5");
        // hex for binary
        assert_eq!(tw(MyTsv::Hex, &[0x48, 0x69]), "4869");
        // DATE: [len=4][year LE][mon][day]
        assert_eq!(tw(MyTsv::DateBin, &[4, 0xe8, 0x07, 2, 8]), "2024-02-08"); // 2024=0x07e8
                                                                              // DATETIME no fraction (len=7)
        assert_eq!(
            tw(MyTsv::DateTimeBin, &[7, 0xe8, 0x07, 2, 8, 13, 46, 40]),
            "2024-02-08 13:46:40"
        );
        // DATETIME with micros (len=11)
        assert_eq!(
            tw(
                MyTsv::DateTimeBin,
                &[11, 0xe8, 0x07, 2, 8, 13, 46, 40, 0xa0, 0x86, 1, 0]
            ),
            "2024-02-08 13:46:40.100000"
        ); // 100000 micros = 0x000186a0 LE
           // date-only datetime (len=4) → time zeros
        assert_eq!(
            tw(MyTsv::DateTimeBin, &[4, 0xe8, 0x07, 2, 8]),
            "2024-02-08 00:00:00"
        );
        // StrEsc still escapes
        assert_eq!(tw(MyTsv::StrEsc, b"a\tb"), "a\\tb");
    }

    #[test]
    fn binary_udts_go_via_hex() {
        assert!(is_binary_udt("blob"));
        assert!(is_binary_udt("varbinary"));
        assert!(is_binary_udt("bit"));
        assert!(!is_binary_udt("varchar"));
        assert!(!is_binary_udt("json"));
        assert!(!is_binary_udt("datetime"));
    }

    fn col(udt: &str, ct: &str, p: Option<i32>, s: Option<i32>) -> ColumnPlan {
        ColumnPlan {
            name: "c".into(),
            nullable: true,
            int_pk: false,
            native_ddl: Some(ct.to_string()),
            udt: udt.into(),
            precision: p,
            scale: s,
            base: None,
        }
    }

    #[test]
    fn pg_lane_maps_lossless() {
        assert_eq!(
            my_pg(&col("tinyint", "tinyint(1)", None, None)).unwrap().0,
            PgEnc::SmallFromI8
        );
        assert_eq!(
            my_pg(&col("bigint", "bigint unsigned", None, None)).unwrap(),
            (PgEnc::NumFromU64, Delivered::Decimal { p: 20, s: 0 })
        );
        assert_eq!(
            my_pg(&col("smallint", "smallint unsigned", None, None))
                .unwrap()
                .1,
            Delivered::Int {
                bytes: 4,
                unsigned: false
            }
        );
        assert_eq!(
            my_pg(&col("decimal", "decimal(18,4)", Some(18), Some(4))).unwrap(),
            (PgEnc::NumStr, Delivered::Decimal { p: 18, s: 4 })
        );
        assert_eq!(
            my_pg(&col("json", "json", None, None)).unwrap().1,
            Delivered::Json
        );
        assert_eq!(
            my_pg(&col("timestamp", "timestamp", None, None)).unwrap().1,
            Delivered::DateTime { utc: true }
        );
        assert_eq!(
            my_pg(&col("blob", "blob", None, None)).unwrap().1,
            Delivered::Bytes
        );
    }

    #[test]
    fn rowbinary_lane_covers_the_bench_schema_and_unsigned() {
        assert_eq!(my_rb(&col("int", "int", None, None)).unwrap().0, MyRb::I32);
        assert_eq!(
            my_rb(&col("int", "int unsigned", None, None)).unwrap().0,
            MyRb::U32
        );
        assert_eq!(
            my_rb(&col("bigint", "bigint unsigned", None, None))
                .unwrap()
                .1,
            Delivered::Int {
                bytes: 8,
                unsigned: true
            }
        );
        let (rb, d) = my_rb(&col("decimal", "decimal(18,4)", Some(18), Some(4))).unwrap();
        assert_eq!(rb, MyRb::Dec { width: 8, scale: 4 });
        assert_eq!(d, Delivered::Decimal { p: 18, s: 4 });
        // p>38 rides as exact text.
        assert_eq!(
            my_rb(&col("decimal", "decimal(65,10)", Some(65), Some(10)))
                .unwrap()
                .0,
            MyRb::Str
        );
        let (rb, d) = my_rb(&col("timestamp", "timestamp", None, None)).unwrap();
        assert_eq!((rb, d), (MyRb::TsUtc, Delivered::DateTime { utc: true }));
        assert_eq!(
            my_rb(&col("datetime", "datetime", None, None)).unwrap().1,
            Delivered::DateTime { utc: false }
        );
        assert_eq!(
            my_rb(&col("json", "json", None, None)).unwrap().0,
            MyRb::Str
        );
        assert_eq!(
            my_rb(&col("blob", "blob", None, None)).unwrap().0,
            MyRb::Bytes
        );
        assert!(my_rb(&col("geometry", "geometry", None, None)).is_err());
    }

    #[test]
    fn civil_days_and_binary_datetime_layouts() {
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(1969, 12, 31), -1);
        assert_eq!(days_from_civil(2020, 1, 1), 18_262);
        assert_eq!(days_from_civil(2000, 3, 1), 11_017);
        // DATE payload [4][year lo][year hi][month][day]
        let d = [4u8, 0xE4, 0x07, 1, 1]; // 2020-01-01
        assert_eq!(bin_date_days(&d).unwrap(), 18_262);
        // DATETIME payload [11][year][month][day][h][m][s][micros u32] = 2020-01-01 00:00:01.000005
        let mut dt = vec![11u8, 0xE4, 0x07, 1, 1, 0, 0, 1];
        dt.extend(5u32.to_le_bytes());
        assert_eq!(
            bin_datetime_micros(&dt).unwrap(),
            18_262i64 * 86_400 * 1_000_000 + 1_000_005
        );
        // Seconds-only variant (len 7).
        let dt7 = [7u8, 0xE4, 0x07, 1, 1, 13, 53, 20];
        assert_eq!(
            bin_datetime_micros(&dt7).unwrap(),
            (18_262i64 * 86_400 + 13 * 3600 + 53 * 60 + 20) * 1_000_000
        );
        // Zero date refused.
        assert!(bin_date_days(&[0u8]).is_err());
    }

    #[test]
    fn decimal_text_parses_exactly() {
        let p = |s: &str, sc| dec_bytes_to_scaled_i128(s.as_bytes(), sc);
        let p64 = |s: &str, sc| dec_bytes_to_scaled_i64(s.as_bytes(), sc);
        for &(s, sc, want) in &[
            ("1234.5678", 4, 12_345_678i64),
            ("-1234.5678", 4, -12_345_678),
            ("50.0000", 4, 500_000),
            ("50", 4, 500_000),
            ("0.5", 4, 5_000),
            ("50.00", 4, 500_000),
            ("+99999999999999.9999", 4, 999_999_999_999_999_999),
            ("-9223372036854775808", 0, i64::MIN),
            ("9223372036854775807", 0, i64::MAX),
            ("0.000000", 4, 0),
        ] {
            assert_eq!(p(s, sc).unwrap(), want as i128, "i128 {s}");
            assert_eq!(p64(s, sc).unwrap(), want, "i64 {s}");
        }
        assert!(p("1.23456", 4).is_err());
        assert!(p64("1.23456", 4).is_err());
        assert!(p("abc", 4).is_err());
        assert!(p64("abc", 4).is_err());
        assert!(p64("9223372036854775808", 0).is_err());
    }

    #[test]
    fn days_from_civil_table_matches_hinnant_1600_to_2400() {
        let orig = |y: i32, m: u32, d: u32| -> i64 {
            let y = if m <= 2 { y - 1 } else { y } as i64;
            let era = if y >= 0 { y } else { y - 399 } / 400;
            let yoe = y - era * 400;
            let mp = ((m as i64) + 9) % 12;
            let doy = (153 * mp + 2) / 5 + (d as i64) - 1;
            let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
            era * 146_097 + doe - 719_468
        };
        for y in (-100..=2500).step_by(37) {
            for m in 1..=12 {
                for d in [1, 15, 28] {
                    assert_eq!(days_from_civil(y, m, d), orig(y, m, d), "{y}-{m}-{d}");
                }
            }
        }
        for y in 1968..=2030 {
            for m in 1..=12 {
                for d in [1, 28, 29] {
                    assert_eq!(days_from_civil(y, m, d), orig(y, m, d), "{y}-{m}-{d}");
                }
            }
        }
    }

    #[test]
    fn fused_rowbinary_matches_walk_raw_cells_bit_for_bit() {
        for y in 1899..=2157 {
            for m in 1..=12 {
                for d in [1, 15, 28, 29, 31] {
                    assert_eq!(
                        days_from_civil_fast(y, m, d),
                        days_from_civil(y, m, d),
                        "{y}-{m}-{d}"
                    );
                }
            }
        }

        // Cover NullFixed2488, <128B Str, 128..250B Str, 300B Str, Dec64, Date, DateTime, Dec128
        let wire = vec![
            MyAr::I32,
            MyAr::Str,
            MyAr::Str,
            MyAr::I16,
            MyAr::I32,
            MyAr::I64,
            MyAr::F64,
            MyAr::Dec { scale: 4 },
            MyAr::Date,
            MyAr::DateTime,
            MyAr::Str,
            MyAr::Dec { scale: 2 },
        ];
        let plan = vec![
            (MyRb::I32, false),
            (MyRb::Str, true),
            (MyRb::Str, true),
            (MyRb::I16, true),
            (MyRb::I32, true),
            (MyRb::I64, true),
            (MyRb::F64, true),
            (MyRb::Dec { width: 8, scale: 4 }, true),
            (MyRb::Date, true),
            (MyRb::DateTime, true),
            (MyRb::Str, true),
            (MyRb::Dec { width: 16, scale: 2 }, true),
        ];
        let compiled = RbPlan::compile(plan.clone());
        let mut row_tmp = [0u8; 1024];

        // Case A: no NULLs (hits encode_row_fast_no_nulls + NullFixed2488 + <128B & 150B & 300B Str!)
        let mut pkt_nn = vec![0x00, 0x00, 0x00];
        pkt_nn.extend_from_slice(&42i32.to_le_bytes());
        pkt_nn.push(5);
        pkt_nn.extend_from_slice(b"hello");
        pkt_nn.push(150);
        pkt_nn.extend_from_slice(&vec![b'm'; 150]);
        pkt_nn.extend_from_slice(&(-17i16).to_le_bytes());
        pkt_nn.extend_from_slice(&123_456i32.to_le_bytes());
        pkt_nn.extend_from_slice(&(-9_876_543_210i64).to_le_bytes());
        pkt_nn.extend_from_slice(&3.14159f64.to_le_bytes());
        pkt_nn.push(9);
        pkt_nn.extend_from_slice(b"1234.5678");
        pkt_nn.extend_from_slice(&[4, 0xE4, 0x07, 2, 29]); // 2020-02-29 leap year
        pkt_nn.extend_from_slice(&[11, 0xEA, 0x07, 12, 8, 12, 34, 56]);
        pkt_nn.extend_from_slice(&789u32.to_le_bytes());
        pkt_nn.push(0xFC);
        pkt_nn.extend_from_slice(&300u16.to_le_bytes());
        pkt_nn.extend_from_slice(&vec![b'x'; 300]);
        pkt_nn.push(15);
        pkt_nn.extend_from_slice(b"-12345678901.25");

        let mut ref_nn = Vec::new();
        walk_raw_cells(&pkt_nn, &wire, |i, c| {
            encode_value(c, i, plan[i].0, plan[i].1, &mut ref_nn)
        })
        .unwrap();
        let mut fused_nn = Vec::new();
        encode_raw_rowbinary_row(&pkt_nn, &compiled, &mut row_tmp, &mut fused_nn).unwrap();
        assert_eq!(fused_nn, ref_nn);

        // Case B: with NULLs (col 5 = I64 NULL -> bit 7 = 0x80)
        let mut pkt_null = vec![0x00, 0x80, 0x00];
        pkt_null.extend_from_slice(&42i32.to_le_bytes());
        pkt_null.push(5);
        pkt_null.extend_from_slice(b"hello");
        pkt_null.push(150);
        pkt_null.extend_from_slice(&vec![b'm'; 150]);
        pkt_null.extend_from_slice(&(-17i16).to_le_bytes());
        pkt_null.extend_from_slice(&123_456i32.to_le_bytes());
        // col 5 is NULL
        pkt_null.extend_from_slice(&3.14159f64.to_le_bytes());
        pkt_null.push(9);
        pkt_null.extend_from_slice(b"1234.5678");
        pkt_null.extend_from_slice(&[4, 0xE4, 0x07, 1, 1]);
        pkt_null.extend_from_slice(&[11, 0xE4, 0x07, 1, 1, 12, 34, 56]);
        pkt_null.extend_from_slice(&789u32.to_le_bytes());
        pkt_null.push(0xFC);
        pkt_null.extend_from_slice(&300u16.to_le_bytes());
        pkt_null.extend_from_slice(&vec![b'x'; 300]);
        pkt_null.push(15);
        pkt_null.extend_from_slice(b"-12345678901.25");

        let mut ref_out = Vec::new();
        walk_raw_cells(&pkt_null, &wire, |i, c| {
            encode_value(c, i, plan[i].0, plan[i].1, &mut ref_out)
        })
        .unwrap();
        let mut fused_out = Vec::new();
        encode_raw_rowbinary_row(&pkt_null, &compiled, &mut row_tmp, &mut fused_out).unwrap();
        assert_eq!(fused_out, ref_out);
    }

    /// Round II (r2cand4): compiled `MyPqPlan` (`Fixed2488`, `StrRun`, direct `Dec`/`Date`,
    /// `12`-byte & `8`-byte `DateTime` caches, mid-batch `i64 -> i128` decimal widening,
    /// and nullable rows) matches `decode_raw_mysql_parquet_row` row-for-row.
    #[test]
    fn compiled_mysql_parquet_plan_matches_direct_decoder_across_runs_and_nulls() {
        use crate::plan::Delivered;
        use crate::wire::bqparquet::{MyParquetStager, ParquetEncoder, ParquetLane, RowGroup, MY_ST_K};
        use parquet::file::reader::{FileReader, SerializedFileReader};

        let wire = vec![
            MyAr::I32,
            MyAr::Str,
            MyAr::Str,
            MyAr::I16,
            MyAr::I32,
            MyAr::I64,
            MyAr::F64,
            MyAr::Dec { scale: 4 },
            MyAr::Date,
            MyAr::DateTime,
            MyAr::DateTime,
            MyAr::Dec { scale: 2 },
        ];
        let names: Vec<String> = (0..wire.len()).map(|i| format!("c{i}")).collect();
        let delivered = vec![
            Delivered::Int { bytes: 4, unsigned: false },
            Delivered::Text,
            Delivered::Text,
            Delivered::Int { bytes: 2, unsigned: false },
            Delivered::Int { bytes: 4, unsigned: false },
            Delivered::Int { bytes: 8, unsigned: false },
            Delivered::Float64,
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Date,
            Delivered::DateTime { utc: true },
            Delivered::DateTime { utc: true },
            Delivered::Decimal { p: 30, s: 2 },
        ];
        let plan = MyPqPlan::compile(&wire);
        let mut stager = MyParquetStager::new(wire.len());
        let mut caches = vec![MyColCache::default(); wire.len()];

        let mut staged_enc = ParquetEncoder::new_ext(
            names.clone(),
            delivered.clone(),
            None,
            Some((1..=wire.len() as i32).collect()),
            None,
            RowGroup::Test(64 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let mut ref_enc = ParquetEncoder::new_ext(
            names,
            delivered,
            None,
            Some((1..=wire.len() as i32).collect()),
            None,
            RowGroup::Test(64 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();

        let mut stream_buf = Vec::new();
        let mut pkt_ranges = Vec::new();
        for r in 0..310u32 {
            let start = stream_buf.len();
            if r % 29 == 7 {
                // Nullable row: col 5 (I64, bit 7 = 0x80 in bm[0]) and col 10 (DateTime, bit 12 = 0x10 in bm[1]) NULL
                stream_buf.extend_from_slice(&[0x00, 0x80, 0x10]);
                stream_buf.extend_from_slice(&(r as i32).to_le_bytes());
                stream_buf.push(4);
                stream_buf.extend_from_slice(b"UPD2");
                let s2 = format!("user_{r}@example.com");
                stream_buf.push(s2.len() as u8);
                stream_buf.extend_from_slice(s2.as_bytes());
                stream_buf.extend_from_slice(&(-(r as i16)).to_le_bytes());
                stream_buf.extend_from_slice(&(r as i32 * 10).to_le_bytes());
                // col 5 NULL
                stream_buf.extend_from_slice(&((r as f64) * 1.125).to_le_bytes());
                let d1 = format!("{}.{:04}", r, r % 10_000);
                stream_buf.push(d1.len() as u8);
                stream_buf.extend_from_slice(d1.as_bytes());
                stream_buf.extend_from_slice(&[4, 0xE4, 0x07, 2, 1 + (r % 28) as u8]);
                stream_buf.extend_from_slice(&[11, 0xEA, 0x07, 8, 1, 18, 35, 15]);
                stream_buf.extend_from_slice(&333_892u32.to_le_bytes());
                // col 10 NULL
                let d2 = format!("-{}.25", (r as u128) * 10_000_000_000_000_000u128);
                stream_buf.push(d2.len() as u8);
                stream_buf.extend_from_slice(d2.as_bytes());
            } else {
                stream_buf.extend_from_slice(&[0x00, 0x00, 0x00]);
                stream_buf.extend_from_slice(&(r as i32).to_le_bytes());
                stream_buf.push(4);
                stream_buf.extend_from_slice(b"UPD2");
                let s2 = if r % 19 == 0 {
                    "x".repeat(300)
                } else {
                    format!("user_{r}@example.com")
                };
                if s2.len() >= 251 {
                    stream_buf.push(0xFC);
                    stream_buf.extend_from_slice(&(s2.len() as u16).to_le_bytes());
                } else {
                    stream_buf.push(s2.len() as u8);
                }
                stream_buf.extend_from_slice(s2.as_bytes());
                stream_buf.extend_from_slice(&((r as i16) - 50).to_le_bytes());
                stream_buf.extend_from_slice(&(r as i32 * 10).to_le_bytes());
                stream_buf.extend_from_slice(&(r as i64 * 1_000_000).to_le_bytes());
                stream_buf.extend_from_slice(&((r as f64) * 1.125).to_le_bytes());
                let d1 = format!("{}.{:04}", r, r % 10_000);
                stream_buf.push(d1.len() as u8);
                stream_buf.extend_from_slice(d1.as_bytes());
                stream_buf.extend_from_slice(&[4, 0xE4, 0x07, 1 + ((r / 28) % 12) as u8, 1 + (r % 28) as u8]);
                // Col 9: constant 12-byte DATETIME(6)
                stream_buf.extend_from_slice(&[11, 0xEA, 0x07, 8, 1, 18, 35, 15]);
                stream_buf.extend_from_slice(&333_892u32.to_le_bytes());
                // Col 10: 8-byte whole-second DATETIME incrementing across minute boundaries
                let min = ((r / 60) % 60) as u8;
                let sec = (r % 60) as u8;
                stream_buf.extend_from_slice(&[7, 0xE4, 0x07, 1, 1, 0, min, sec]);
                // Col 11: starts narrow i64 for first 10 rows of batch, then widens mid-batch to > i64::MAX!
                let d2 = if (r % (MY_ST_K as u32)) < 10 {
                    format!("{r}.50")
                } else {
                    format!("{}.75", 100_000_000_000_000_000_000u128 + r as u128)
                };
                stream_buf.push(d2.len() as u8);
                stream_buf.extend_from_slice(d2.as_bytes());
            }
            let end = stream_buf.len();
            pkt_ranges.push((start, end - start));
        }

        for &(off, len) in &pkt_ranges {
            decode_raw_mysql_parquet_row(&stream_buf[off..off + len], &wire, &mut ref_enc).unwrap();
            stage_raw_mysql_parquet_row(&stream_buf, off, len, &plan, &mut stager, &mut caches)
                .unwrap();
            if stager.st_rows == MY_ST_K {
                staged_enc.push_my_staged(&stager, &stream_buf).unwrap();
                stager.reset();
            }
        }
        if stager.st_rows > 0 {
            staged_enc.push_my_staged(&stager, &stream_buf).unwrap();
            stager.reset();
        }
        staged_enc.finish_file().unwrap();
        ref_enc.finish_file().unwrap();

        let got_r = SerializedFileReader::new(bytes::Bytes::from(staged_enc.out.take_all())).unwrap();
        let want_r = SerializedFileReader::new(bytes::Bytes::from(ref_enc.out.take_all())).unwrap();
        let mut count = 0usize;
        for (gr, wr) in got_r.get_row_iter(None).unwrap().zip(want_r.get_row_iter(None).unwrap()) {
            assert_eq!(gr.unwrap(), wr.unwrap(), "row {count}");
            count += 1;
        }
        assert_eq!(count, 310);
    }

    #[test]
    fn swar_decimal_and_str_run_0xfc_and_fused_temporals_hold() {
        // 1. SWAR 4-digit parser boundary tests (valid digits + adjacent '/' 0x2F, ':' 0x3A, high-bit)
        assert_eq!(parse_4digits_swar(b"0000"), Some(0));
        assert_eq!(parse_4digits_swar(b"9999"), Some(9999));
        assert_eq!(parse_4digits_swar(b"5901"), Some(5901));
        assert_eq!(parse_4digits_swar(b"/123"), None);
        assert_eq!(parse_4digits_swar(b"123:"), None);
        assert_eq!(parse_4digits_swar(b"1/23"), None);
        assert_eq!(parse_4digits_swar(b"12:3"), None);
        assert_eq!(parse_4digits_swar(&[0xB0, b'1', b'2', b'3']), None);
        assert_eq!(parse_4digits_swar(&[b'1', b'2', b'3', 0x00]), None);

        // 2. `dec_i64_fast` vs `dec_bytes_to_scaled_i64` across 1..=14 int digits + `.dddd`, signs, edge chars
        let dec_cases = [
            "0.0000",
            "-0.0001",
            "+1.2345",
            "12.3456",
            "-123.4567",
            "1234.5678",
            "-12345.6789",
            "12345678.9012",
            "12345678901234.5678",
            "-99999999999999.9999",
            "12345",
            "123.45",
        ];
        for s in dec_cases {
            assert_eq!(
                dec_i64_fast(s.as_bytes(), 4).unwrap(),
                dec_bytes_to_scaled_i64(s.as_bytes(), 4).unwrap(),
                "decimal mismatch for {s}"
            );
        }
        assert!(dec_i64_fast(b"12/4.5678", 4).is_err());
        assert!(dec_i64_fast(b"1234.56:8", 4).is_err());
        assert_eq!(
            dec_i64_fast(b"123456.789012", 6).unwrap(),
            dec_bytes_to_scaled_i64(b"123456.789012", 6).unwrap()
        );

        // 3. Fused `BoolDateDt2` + `StrRun` `0xFC` (250, 251, 300B) + constant 12B & incrementing 8B DT
        use crate::wire::bqparquet::{MyParquetStager, MY_ST_K};
        let wire = vec![
            MyAr::I8,
            MyAr::Date,
            MyAr::DateTime,
            MyAr::DateTime,
            MyAr::Str,
            MyAr::Str,
        ];
        let plan = MyPqPlan::compile(&wire);
        assert!(
            matches!(plan.ops.first(), Some(MyPqOp::BoolDateDt2(0))),
            "expected BoolDateDt2 op at col 0"
        );
        let mut stager = MyParquetStager::new(wire.len());
        let mut caches = vec![MyColCache::default(); wire.len()];
        let mut buf = Vec::new();
        let mut ranges = Vec::new();
        for r in 0..130u32 {
            let start = buf.len();
            buf.extend_from_slice(&[0x00, 0x00]); // header + 1B null bitmap (all 0)
            buf.push((r & 1) as u8);
            buf.extend_from_slice(&[4, 0xE4, 0x07, 1 + ((r / 28) % 12) as u8, 1 + (r % 28) as u8]);
            // Constant 12B DATETIME(6) for first 65 rows, then switches to 8B to exercise fallback
            if r < 65 {
                buf.extend_from_slice(&[11, 0xEA, 0x07, 8, 1, 18, 35, 15]);
                buf.extend_from_slice(&333_892u32.to_le_bytes());
            } else {
                buf.extend_from_slice(&[7, 0xEA, 0x07, 8, 1, 18, 35, (r % 60) as u8]);
            }
            // Incrementing 8B DATETIME across minute boundaries
            buf.extend_from_slice(&[7, 0xE4, 0x07, 1, 1, 0, ((r / 60) % 60) as u8, (r % 60) as u8]);
            // StrRun testing 250B (<0xFB), 251B (0xFC), and 300B (0xFC)
            let lens = [250usize, 251usize, 300usize];
            let l1 = lens[(r as usize) % 3];
            let l2 = lens[((r as usize) + 1) % 3];
            for (l, ch) in [(l1, b'a'), (l2, b'b')] {
                if l < 251 {
                    buf.push(l as u8);
                } else {
                    buf.push(0xFC);
                    buf.extend_from_slice(&(l as u16).to_le_bytes());
                }
                buf.resize(buf.len() + l, ch);
            }
            let end = buf.len();
            ranges.push((start, end - start));
        }
        assert!(ranges.len() < MY_ST_K);
        for (idx, &(off, len)) in ranges.iter().enumerate() {
            stage_raw_mysql_parquet_row(&buf, off, len, &plan, &mut stager, &mut caches).unwrap();
            let p = &buf[off..off + len];
            let mut got_cells = Vec::new();
            walk_raw_cells(p, &wire, |ci, cell| {
                got_cells.push((ci, cell.unwrap().to_vec()));
                Ok(())
            })
            .unwrap();
            assert_eq!(stager.st_i64[0][idx], (got_cells[0].1[0] as i8) as i64);
            assert_eq!(
                stager.st_i64[1][idx],
                bin_date_days(&got_cells[1].1).unwrap()
            );
            assert_eq!(
                stager.st_i64[2][idx],
                bin_datetime_micros(&got_cells[2].1).unwrap()
            );
            assert_eq!(
                stager.st_i64[3][idx],
                bin_datetime_micros(&got_cells[3].1).unwrap()
            );
            for ci in [4usize, 5usize] {
                let so = stager.st_off[ci][idx] as usize;
                let sl = stager.st_len[ci][idx] as usize;
                assert_eq!(&buf[so..so + sl], got_cells[ci].1.as_slice());
            }
        }
    }

    #[test]
    fn pure_register_dec_i64_fast_and_same_month_date_cache_match_reference() {
        // 1. dec_i64_fast across integer lengths 1..=14, signs, and scales 1, 2, 4, 6
        let prefixes = ["", "-", "+"];
        let digits = "12345678901234";
        for sc in [1u32, 2, 4, 6] {
            let frac = &"987654"[..sc as usize];
            for ilen in 1..=14usize {
                if ilen + sc as usize > 18 {
                    continue;
                }
                for pfx in prefixes {
                    let s = format!("{pfx}{}.{frac}", &digits[..ilen]);
                    let got = dec_i64_fast(s.as_bytes(), sc).unwrap();
                    let want = dec_bytes_to_scaled_i64(s.as_bytes(), sc).unwrap();
                    assert_eq!(got, want, "mismatch on {s} scale={sc}");
                }
            }
        }
        // Zero and non-digit rejection
        assert_eq!(dec_i64_fast(b"0.0100", 4).unwrap(), 100);
        assert_eq!(dec_i64_fast(b"-0.0100", 4).unwrap(), -100);
        assert!(dec_i64_fast(b"12a4.5678", 4).is_err());
        assert!(dec_i64_fast(b"1234.5x78", 4).is_err());

        // 2. decode_my_date_cached day-by-day across 2020 (leap) + 2021 + partial-date rejection
        let mut cache = MyColCache::default();
        for year in [2020u16, 2021u16, 2024u16] {
            let y_le = year.to_le_bytes();
            let leap = year % 4 == 0;
            for month in 1u8..=12 {
                let max_day: u8 = match month {
                    2 => if leap { 29 } else { 28 },
                    4 | 6 | 9 | 11 => 30,
                    _ => 31,
                };
                for day in 1u8..=max_day {
                    let raw = [4u8, y_le[0], y_le[1], month, day];
                    let got = decode_my_date_cached(&raw, &mut cache).unwrap();
                    let want = bin_date_days(&raw).unwrap() as i32;
                    assert_eq!(got, want, "date mismatch {year}-{month:02}-{day:02}");
                }
            }
        }
        // Partial dates with month=0 or day=0 must still fail even with a warm cache
        let y24 = 2024u16.to_le_bytes();
        assert!(decode_my_date_cached(&[4, y24[0], y24[1], 0, 5], &mut cache).is_err());
        assert!(decode_my_date_cached(&[4, y24[0], y24[1], 5, 0], &mut cache).is_err());
    }

    #[test]
    fn cdc_my_rb_for_validates_exact_ch_types_and_rejects_mismatches() {
        assert_eq!(
            cdc_my_rb_for("int", false, false, None, None, "Int32"),
            Some((MyRb::I32, false))
        );
        assert_eq!(
            cdc_my_rb_for("bigint", false, false, None, None, "Nullable(Int64)"),
            Some((MyRb::I64, true))
        );
        assert_eq!(
            cdc_my_rb_for(
                "decimal",
                false,
                false,
                Some(18),
                Some(4),
                "Nullable(Decimal(18, 4))"
            ),
            Some((MyRb::Dec { width: 8, scale: 4 }, true))
        );
        // Scale mismatch, width mismatch, json, and binary/blob MUST be rejected.
        assert_eq!(
            cdc_my_rb_for(
                "decimal",
                false,
                false,
                Some(18),
                Some(4),
                "Nullable(Decimal(18, 2))"
            ),
            None
        );
        assert_eq!(
            cdc_my_rb_for("int", false, false, None, None, "Int64"),
            None
        );
        assert_eq!(
            cdc_my_rb_for("json", false, false, None, None, "String"),
            None
        );
        assert_eq!(
            cdc_my_rb_for("blob", false, true, None, None, "String"),
            None
        );
    }

    #[test]
    fn walk_raw_row_cached_matches_ar_cell_with_and_without_nulls() {
        let encs = vec![
            MyAr::I8,
            MyAr::U8,
            MyAr::I16,
            MyAr::U16,
            MyAr::I32,
            MyAr::U32,
            MyAr::I64,
            MyAr::U64Dec,
            MyAr::F32,
            MyAr::F64,
            MyAr::Dec { scale: 4 },
            MyAr::Date,
            MyAr::DateTime,
            MyAr::Year,
            MyAr::Str,
            MyAr::Bin,
        ];
        let kinds = vec![
            ArrowKind::Int16,
            ArrowKind::Int16,
            ArrowKind::Int16,
            ArrowKind::Int32,
            ArrowKind::Int32,
            ArrowKind::Int64,
            ArrowKind::Int64,
            ArrowKind::Decimal { p: 20, s: 0 },
            ArrowKind::Float32,
            ArrowKind::Float64,
            ArrowKind::Decimal { p: 18, s: 4 },
            ArrowKind::Date32,
            ArrowKind::TimestampNaive,
            ArrowKind::Int16,
            ArrowKind::Utf8,
            ArrowKind::Binary,
        ];
        // Build a non-NULL binary row + a row with NULLs at col 0, 10, 14.
        let mut row_full = vec![0x00u8, 0, 0, 0]; // header + 3-byte null bitmap ((16+9)/8 = 3)
        row_full.push((-7i8) as u8);
        row_full.push(200u8);
        row_full.extend_from_slice(&(-1234i16).to_le_bytes());
        row_full.extend_from_slice(&50000u16.to_le_bytes());
        row_full.extend_from_slice(&(-999_999i32).to_le_bytes());
        row_full.extend_from_slice(&3_000_000_000u32.to_le_bytes());
        row_full.extend_from_slice(&(-123_456_789_012i64).to_le_bytes());
        row_full.extend_from_slice(&12_345_678_901_234u64.to_le_bytes());
        row_full.extend_from_slice(&1.5f32.to_le_bytes());
        row_full.extend_from_slice(&(-2.25f64).to_le_bytes());
        let dec = b"-12345.6789";
        row_full.push(dec.len() as u8);
        row_full.extend_from_slice(dec);
        // Date 2026-12-11
        row_full.extend_from_slice(&[4, 0xEA, 0x07, 12, 11]);
        // DateTime 2026-12-11 08:09:10.123456
        row_full.push(11);
        row_full.extend_from_slice(&2026u16.to_le_bytes());
        row_full.extend_from_slice(&[12, 11, 8, 9, 10]);
        row_full.extend_from_slice(&123456u32.to_le_bytes());
        row_full.extend_from_slice(&2026u16.to_le_bytes());
        row_full.push(5);
        row_full.extend_from_slice(b"hello");
        row_full.push(3);
        row_full.extend_from_slice(&[0xDE, 0xAD, 0xBE]);

        let mut row_nulls = vec![0x00u8, 0, 0, 0];
        for null_col in [0usize, 10, 14] {
            let bit = null_col + 2;
            row_nulls[1 + (bit >> 3)] |= 1 << (bit & 7);
        }
        row_nulls.push(42u8);
        row_nulls.extend_from_slice(&10i16.to_le_bytes());
        row_nulls.extend_from_slice(&20u16.to_le_bytes());
        row_nulls.extend_from_slice(&30i32.to_le_bytes());
        row_nulls.extend_from_slice(&40u32.to_le_bytes());
        row_nulls.extend_from_slice(&50i64.to_le_bytes());
        row_nulls.extend_from_slice(&60u64.to_le_bytes());
        row_nulls.extend_from_slice(&0.5f32.to_le_bytes());
        row_nulls.extend_from_slice(&0.25f64.to_le_bytes());
        // col 10 NULL
        row_nulls.extend_from_slice(&[4, 0xEA, 0x07, 12, 11]); // cached date hit!
        row_nulls.push(11);
        row_nulls.extend_from_slice(&2026u16.to_le_bytes());
        row_nulls.extend_from_slice(&[12, 11, 8, 9, 10]);
        row_nulls.extend_from_slice(&123456u32.to_le_bytes()); // cached datetime hit!
        row_nulls.extend_from_slice(&2025u16.to_le_bytes());
        // col 14 NULL
        row_nulls.push(2);
        row_nulls.extend_from_slice(&[1, 2]);

        let mut bb_fast = BatchBuilder::new(kinds.clone(), usize::MAX >> 1);
        let mut bb_ref = BatchBuilder::new(kinds, usize::MAX >> 1);
        let mut caches = vec![MyColCache::default(); encs.len()];
        for row in [&row_full, &row_nulls, &row_full] {
            walk_raw_row_cached(row, &encs, &mut bb_fast, &mut caches).unwrap();
            bb_fast.row_done();
            walk_raw_cells(row, &encs, |i, c| match c {
                None => {
                    bb_ref.append_cell(i, CellVal::Null);
                    Ok(())
                }
                Some(b) => {
                    bb_ref.append_cell(i, ar_cell(b, encs[i])?);
                    Ok(())
                }
            })
            .unwrap();
            bb_ref.row_done();
        }
        let b_fast = bb_fast.finish().unwrap().unwrap();
        let b_ref = bb_ref.finish().unwrap().unwrap();
        assert_eq!(b_fast.rows, b_ref.rows);
        assert_eq!(b_fast.cols, b_ref.cols);
    }

    #[test]
    fn stage_my_dec_cached_exact_across_scale4_signs_cache_hits_and_wide() {
        let mut stager = crate::wire::bqparquet::MyParquetStager::new(1);
        let cases: [(&[u8], i64); 9] = [
            (b"0.0000", 0),
            (b"0.0100", 100),
            (b"0.0100", 100), // cached MRU hit
            (b"999.9999", 9_999_999),
            (b"999.9999", 9_999_999), // cached 8-byte MRU hit
            (b"12345.6789", 123_456_789),
            (b"-0.0100", -100),
            (b"+1.2300", 12_300),
            (b"999999999.9999", 9_999_999_999_999),
        ];
        for (k, &(raw, expected)) in cases.iter().enumerate() {
            stage_my_dec_cached(raw, 4, 0, k, &mut stager).unwrap();
            assert_eq!(
                stager.st_i64[0][k], expected,
                "mismatch for {:?}",
                std::str::from_utf8(raw)
            );
        }
        assert!(stage_my_dec_cached(b"12.34x6", 4, 0, 9, &mut stager).is_err());
    }

    #[test]
    fn race_my_returns_err_on_cancel() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        struct Body {
            pre_armed: bool,
        }
        impl crate::pipe::SpanBody for Body {
            async fn run(self, spans: crate::pipe::Spans) -> crate::error::Result<u64> {
                let r = if self.pre_armed {
                    crate::shutdown::request_process_exit();
                    super::race_my(&spans, std::future::pending::<Option<()>>()).await
                } else {
                    let (r, ()) = tokio::join!(
                        super::race_my(&spans, std::future::pending::<Option<()>>()),
                        async {
                            tokio::task::yield_now().await;
                            crate::shutdown::request_process_exit();
                        }
                    );
                    r
                };
                assert!(r.is_err(), "cancelled wait must return Err, never Ok(None)");
                r.map(|_| 0)
            }
        }
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for pre_armed in [true, false] {
            crate::shutdown::reset_process_exit_for_test();
            let err = rt.block_on(crate::pipe::run_tasks(vec!["s".into()], vec![Body { pre_armed }]))
                .expect_err("race_my must propagate cancel error");
            assert_eq!(err.to_string(), format!("transfer: {}", crate::pipeline::BOOTSTRAP_EXIT_ERR));
        }
    }
}
