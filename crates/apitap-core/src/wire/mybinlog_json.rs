//! Decoder for MySQL's binary JSON wire format (`MYSQL_TYPE_JSON`, `0xF5`),
//! matching `sql-common/json_binary.h/.cc` and `sql-common/json_dom.cc`
//! (`CAST(j AS CHAR)` canonical text output).
//!
//! Strict failure policy: any malformed header, truncated payload, out-of-bounds
//! offset, trailing byte, invalid UTF-8, non-finite double, nesting depth past
//! [`MAX_JSON_DEPTH`], unknown type tag, invalid literal byte, or unknown/corrupt
//! opaque subtype returns `Err` and leaves `out` unchanged. Never emit `NULL`
//! or `""` on a decode error.

use crate::error::{Error, Result};
use crate::wire::mybinlog as bl;
use base64::Engine as _;

const JSONB_TYPE_SMALL_OBJECT: u8 = 0x00;
const JSONB_TYPE_LARGE_OBJECT: u8 = 0x01;
const JSONB_TYPE_SMALL_ARRAY: u8 = 0x02;
const JSONB_TYPE_LARGE_ARRAY: u8 = 0x03;
const JSONB_TYPE_LITERAL: u8 = 0x04;
const JSONB_TYPE_INT16: u8 = 0x05;
const JSONB_TYPE_UINT16: u8 = 0x06;
const JSONB_TYPE_INT32: u8 = 0x07;
const JSONB_TYPE_UINT32: u8 = 0x08;
const JSONB_TYPE_INT64: u8 = 0x09;
const JSONB_TYPE_UINT64: u8 = 0x0A;
const JSONB_TYPE_DOUBLE: u8 = 0x0B;
const JSONB_TYPE_STRING: u8 = 0x0C;
const JSONB_TYPE_OPAQUE: u8 = 0x0F;

const JSONB_NULL_LITERAL: u8 = 0x00;
const JSONB_TRUE_LITERAL: u8 = 0x01;
const JSONB_FALSE_LITERAL: u8 = 0x02;

const MAX_JSON_DEPTH: usize = 128;

fn bad(what: &str) -> Error {
    Error::Transfer(format!("mysql binlog json: {what}"))
}

/// Decode one complete MySQL binary JSON value envelope (`[type: u8][payload...]`)
/// directly into `out` as canonical UTF-8 JSON text matching `CAST(j AS CHAR)`.
///
/// On error, `out` is truncated back to its original length before returning.
pub(crate) fn decode_json_into(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    if let Err(e) = decode_top(raw, out) {
        out.truncate(start);
        return Err(e);
    }
    Ok(())
}

fn decode_top(raw: &[u8], out: &mut Vec<u8>) -> Result<()> {
    if raw.is_empty() {
        // MySQL `sql-common/json_binary.cc::parse_binary`: an empty 0-byte
        // top-level binary JSON value represents JSON `null` (produced by
        // `INSERT IGNORE` of NULL into `JSON NOT NULL`, non-strict mode
        // omitting `JSON NOT NULL`, and `ALTER TABLE ADD COLUMN j JSON NOT NULL`
        // on a non-empty table). Nested empty/truncated values go through
        // `decode_value` directly and still return `Err`.
        out.extend_from_slice(b"null");
        return Ok(());
    }
    decode_value(raw[0], &raw[1..], true, 0, out)
}

fn decode_value(
    tag: u8,
    payload: &[u8],
    exact: bool,
    depth: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    match tag {
        JSONB_TYPE_SMALL_OBJECT => decode_object(payload, false, exact, depth, out),
        JSONB_TYPE_LARGE_OBJECT => decode_object(payload, true, exact, depth, out),
        JSONB_TYPE_SMALL_ARRAY => decode_array(payload, false, exact, depth, out),
        JSONB_TYPE_LARGE_ARRAY => decode_array(payload, true, exact, depth, out),
        JSONB_TYPE_LITERAL => {
            check_len(payload.len(), 1, exact, "literal")?;
            decode_literal(payload[0], out)
        }
        JSONB_TYPE_INT16 => {
            check_len(payload.len(), 2, exact, "INT16")?;
            let v = i16::from_le_bytes([payload[0], payload[1]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_UINT16 => {
            check_len(payload.len(), 2, exact, "UINT16")?;
            let v = u16::from_le_bytes([payload[0], payload[1]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_INT32 => {
            check_len(payload.len(), 4, exact, "INT32")?;
            let v = i32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_UINT32 => {
            check_len(payload.len(), 4, exact, "UINT32")?;
            let v = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_INT64 => {
            check_len(payload.len(), 8, exact, "INT64")?;
            let v = i64::from_le_bytes(payload[..8].try_into().unwrap());
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_UINT64 => {
            check_len(payload.len(), 8, exact, "UINT64")?;
            let v = u64::from_le_bytes(payload[..8].try_into().unwrap());
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_DOUBLE => {
            check_len(payload.len(), 8, exact, "DOUBLE")?;
            let v = f64::from_le_bytes(payload[..8].try_into().unwrap());
            format_mysql_double(v, out)
        }
        JSONB_TYPE_STRING => {
            let (str_len, vlen) = read_varint(payload)?;
            let end = vlen
                .checked_add(str_len)
                .ok_or_else(|| bad("JSON string length overflow"))?;
            check_len(payload.len(), end, exact, "STRING")?;
            let s = std::str::from_utf8(&payload[vlen..end])
                .map_err(|_| bad("JSON string is not valid UTF-8"))?;
            write_json_string(s, out);
            Ok(())
        }
        JSONB_TYPE_OPAQUE => decode_opaque(payload, exact, out),
        other => Err(bad(&format!("unknown JSON binary type tag {other:#04x}"))),
    }
}

#[inline]
fn check_len(actual: usize, needed: usize, exact: bool, what: &str) -> Result<()> {
    if exact {
        if actual != needed {
            return Err(bad(&format!(
                "JSON {what} length mismatch: expected {needed} byte(s), got {actual}"
            )));
        }
    } else if actual < needed {
        return Err(bad(&format!(
            "truncated JSON {what}: expected at least {needed} byte(s), got {actual}"
        )));
    }
    Ok(())
}

#[inline]
fn decode_literal(b: u8, out: &mut Vec<u8>) -> Result<()> {
    match b {
        JSONB_NULL_LITERAL => out.extend_from_slice(b"null"),
        JSONB_TRUE_LITERAL => out.extend_from_slice(b"true"),
        JSONB_FALSE_LITERAL => out.extend_from_slice(b"false"),
        other => return Err(bad(&format!("invalid JSON literal byte {other:#04x}"))),
    }
    Ok(())
}

fn read_offset(buf: &[u8], off: usize, large: bool) -> Result<usize> {
    if large {
        let end = off
            .checked_add(4)
            .ok_or_else(|| bad("JSON offset calculation overflow"))?;
        let b = buf
            .get(off..end)
            .ok_or_else(|| bad("truncated JSON u32 offset"))?;
        usize::try_from(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            .map_err(|_| bad("JSON u32 offset overflows usize"))
    } else {
        let end = off
            .checked_add(2)
            .ok_or_else(|| bad("JSON offset calculation overflow"))?;
        let b = buf
            .get(off..end)
            .ok_or_else(|| bad("truncated JSON u16 offset"))?;
        Ok(u16::from_le_bytes([b[0], b[1]]) as usize)
    }
}

fn read_container_header(
    buf: &[u8],
    large: bool,
    exact: bool,
) -> Result<(usize, usize, usize, usize)> {
    let off_sz = if large { 4 } else { 2 };
    let hdr_len = 2 * off_sz;
    if buf.len() < hdr_len {
        return Err(bad("truncated JSON container header"));
    }
    let elem_count = read_offset(buf, 0, large)?;
    let byte_size = read_offset(buf, off_sz, large)?;
    if byte_size < hdr_len || byte_size > buf.len() {
        return Err(bad(&format!(
            "invalid JSON container byte_size {byte_size} for buffer len {}",
            buf.len()
        )));
    }
    if exact && byte_size != buf.len() {
        return Err(bad(&format!(
            "trailing bytes after top-level JSON container: byte_size {byte_size}, buffer len {}",
            buf.len()
        )));
    }
    Ok((off_sz, hdr_len, elem_count, byte_size))
}

fn decode_object(
    buf: &[u8],
    large: bool,
    exact: bool,
    depth: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    if depth >= MAX_JSON_DEPTH {
        return Err(bad("JSON nesting depth exceeds 128"));
    }
    let (off_sz, hdr_len, elem_count, byte_size) = read_container_header(buf, large, exact)?;
    let container = &buf[..byte_size];
    // Key entry is `(offset: u16, key_len: u16)` = 4 bytes for SMALL_OBJECT,
    // and `(offset: u32, key_len: u16)` = 6 bytes for LARGE_OBJECT (`key_len`
    // stays `u16` in both formats).
    let key_entry_sz = off_sz + 2;
    let val_entry_sz = 1 + off_sz;
    let key_table_bytes = elem_count
        .checked_mul(key_entry_sz)
        .ok_or_else(|| bad("JSON object key table overflow"))?;
    let val_table_start = hdr_len
        .checked_add(key_table_bytes)
        .ok_or_else(|| bad("JSON object key table offset overflow"))?;
    let val_table_bytes = elem_count
        .checked_mul(val_entry_sz)
        .ok_or_else(|| bad("JSON object value table overflow"))?;
    let header_end = val_table_start
        .checked_add(val_table_bytes)
        .ok_or_else(|| bad("JSON object header overflow"))?;
    if header_end > byte_size {
        return Err(bad(&format!(
            "JSON object header ({header_end} bytes) exceeds container byte_size {byte_size}"
        )));
    }
    out.push(b'{');
    for i in 0..elem_count {
        if i > 0 {
            out.extend_from_slice(b", ");
        }
        let ke = hdr_len + i * key_entry_sz;
        let key_off = read_offset(container, ke, large)?;
        let len_off = ke + off_sz;
        let key_len = u16::from_le_bytes([container[len_off], container[len_off + 1]]) as usize;
        let key_end = key_off
            .checked_add(key_len)
            .ok_or_else(|| bad("JSON object key end overflow"))?;
        // Do NOT require `key_off < byte_size` when `key_len == 0`: an empty
        // key `{"": 1}` with an inlined value legitimately sits at
        // `key_off == header_end == byte_size`.
        if key_off < header_end || key_end > byte_size {
            return Err(bad(&format!(
                "JSON object key slice [{key_off}..{key_end}] out of bounds [{header_end}..{byte_size}]"
            )));
        }
        let key_str = std::str::from_utf8(&container[key_off..key_end])
            .map_err(|_| bad("JSON object key is not valid UTF-8"))?;
        write_json_string(key_str, out);
        out.extend_from_slice(b": ");
        let ve = val_table_start + i * val_entry_sz;
        decode_container_entry(container, ve, header_end, byte_size, large, depth + 1, out)?;
    }
    out.push(b'}');
    Ok(())
}

fn decode_array(
    buf: &[u8],
    large: bool,
    exact: bool,
    depth: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    if depth >= MAX_JSON_DEPTH {
        return Err(bad("JSON nesting depth exceeds 128"));
    }
    let (off_sz, hdr_len, elem_count, byte_size) = read_container_header(buf, large, exact)?;
    let container = &buf[..byte_size];
    let val_entry_sz = 1 + off_sz;
    let val_table_bytes = elem_count
        .checked_mul(val_entry_sz)
        .ok_or_else(|| bad("JSON array value table overflow"))?;
    let header_end = hdr_len
        .checked_add(val_table_bytes)
        .ok_or_else(|| bad("JSON array header overflow"))?;
    if header_end > byte_size {
        return Err(bad(&format!(
            "JSON array header ({header_end} bytes) exceeds container byte_size {byte_size}"
        )));
    }
    out.push(b'[');
    for i in 0..elem_count {
        if i > 0 {
            out.extend_from_slice(b", ");
        }
        let ve = hdr_len + i * val_entry_sz;
        decode_container_entry(container, ve, header_end, byte_size, large, depth + 1, out)?;
    }
    out.push(b']');
    Ok(())
}

fn decode_container_entry(
    container: &[u8],
    ve: usize,
    header_end: usize,
    byte_size: usize,
    large: bool,
    depth: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    let off_sz = if large { 4 } else { 2 };
    let val_type = container[ve];
    let slot = &container[ve + 1..ve + 1 + off_sz];
    match val_type {
        JSONB_TYPE_LITERAL => {
            if !slot[1..].iter().all(|&b| b == 0) {
                return Err(bad("non-zero padding in inlined JSON literal slot"));
            }
            decode_literal(slot[0], out)
        }
        // INT16/UINT16 are always inlined in the first 2 bytes of the slot,
        // even in LARGE containers (matching MySQL `sint2korr`/`uint2korr`).
        JSONB_TYPE_INT16 => {
            let v = i16::from_le_bytes([slot[0], slot[1]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_UINT16 => {
            let v = u16::from_le_bytes([slot[0], slot[1]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_INT32 if large => {
            let v = i32::from_le_bytes([slot[0], slot[1], slot[2], slot[3]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_UINT32 if large => {
            let v = u32::from_le_bytes([slot[0], slot[1], slot[2], slot[3]]);
            out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
            Ok(())
        }
        JSONB_TYPE_SMALL_OBJECT
        | JSONB_TYPE_LARGE_OBJECT
        | JSONB_TYPE_SMALL_ARRAY
        | JSONB_TYPE_LARGE_ARRAY
        | JSONB_TYPE_INT32
        | JSONB_TYPE_UINT32
        | JSONB_TYPE_INT64
        | JSONB_TYPE_UINT64
        | JSONB_TYPE_DOUBLE
        | JSONB_TYPE_STRING
        | JSONB_TYPE_OPAQUE => {
            let val_off = read_offset(slot, 0, large)?;
            if val_off < header_end || val_off >= byte_size {
                return Err(bad(&format!(
                    "JSON value offset {val_off} out of bounds [{header_end}..{byte_size})"
                )));
            }
            decode_value(val_type, &container[val_off..byte_size], false, depth, out)
        }
        other => Err(bad(&format!("unknown JSON binary type tag {other:#04x}"))),
    }
}

/// Read a base-128 little-endian variable-length integer (up to 5 bytes,
/// fitting in `u32`), matching `sql-common/json_binary.cc::read_variable_length`.
fn read_varint(buf: &[u8]) -> Result<(usize, usize)> {
    let mut len: u32 = 0;
    for i in 0..5 {
        let b = *buf
            .get(i)
            .ok_or_else(|| bad("truncated JSON variable length"))?;
        if i == 4 && b > 0x0F {
            return Err(bad("JSON variable length overflows u32"));
        }
        len |= u32::from(b & 0x7F) << (7 * i);
        if b & 0x80 == 0 {
            let n = usize::try_from(len)
                .map_err(|_| bad("JSON variable length overflows usize"))?;
            return Ok((n, i + 1));
        }
    }
    Err(bad("JSON variable length exceeds 5 bytes"))
}

/// Write a UTF-8 string as a JSON quoted string matching MySQL's
/// `double_quote()` in `sql-common/json_dom.cc`. Does NOT escape `/`.
fn write_json_string(s: &str, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for &b in s.as_bytes() {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0C => out.extend_from_slice(b"\\f"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x00..=0x1F => {
                out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(b >> 4) as usize],
                    HEX[(b & 0x0F) as usize],
                ]);
            }
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

/// Format an IEEE 754 `f64` matching MySQL's `json_dom.cc::wrapper_to_string`
/// (`J_DOUBLE`) and `my_gcvt(v, MY_GCVT_ARG_DOUBLE, MY_GCVT_MAX_FIELD_WIDTH)`
/// (`strings/dtoa.cc`).
///
/// Rejects `NaN` and `±Infinity`, preserves the sign of `-0.0` (`"-0.0"`),
/// appends `".0"` whenever `my_gcvt` output contains neither `.` nor `e`
/// (e.g. `1.0` -> `"1.0"`, `0.0` -> `"0.0"`, `-42.0` -> `"-42.0"`), prints
/// fixed decimal when `decpt > 0 && (decpt <= 15 || sig.len() > decpt)` (e.g.
/// `1234567890123456.8` -> `"1234567890123456.8"`) or `-14 <= decpt <= 0`
/// (within 34 chars excluding sign), and uses scientific notation
/// `d[.ddd]e[-]<exp>` (no `+` sign, no zero padding) outside that range.
///
/// Live MySQL 8.0/8.4 oracle QA (`real_mysql_json_binlog_matches_server_cast_char`)
/// verifies integer-valued doubles (`0.0e0`, `-0.0e0`, `1.0e0`, `-42.0e0`,
/// `CAST('1.0' AS JSON)`, `CAST('1e2' AS JSON)`), `dtoa.cc` `len > decpt`
/// thresholds (`1234567890123456.8`, `-1234567890123456.8`,
/// `123456789012345680.0`), and scientific-notation thresholds (`1e-4`..`1e20`)
/// byte-for-byte against `CAST(j AS CHAR)`.
fn format_mysql_double(v: f64, out: &mut Vec<u8>) -> Result<()> {
    const MAX_DECPT_FOR_F_FORMAT: i32 = 15;
    // DBL_DIG (15) + 4 + max(5, MAX_DECPT_FOR_F_FORMAT (15)) = 34
    const MY_GCVT_MAX_FIELD_WIDTH: i32 = 34;

    if !v.is_finite() {
        return Err(bad(&format!("non-finite double in JSON: {v}")));
    }
    if v == 0.0 {
        if v.is_sign_negative() {
            out.extend_from_slice(b"-0.0");
        } else {
            out.extend_from_slice(b"0.0");
        }
        return Ok(());
    }
    let mut buf = ryu::Buffer::new();
    let s = buf.format_finite(v);
    let (neg, rest) = match s.as_bytes().split_first() {
        Some((b'-', r)) => (true, r),
        _ => (false, s.as_bytes()),
    };
    let (mantissa, exp) = match rest.iter().position(|&b| b == b'e' || b == b'E') {
        Some(i) => {
            let exp_str =
                std::str::from_utf8(&rest[i + 1..]).map_err(|_| bad("invalid ryu exponent"))?;
            let e: i32 = exp_str
                .parse()
                .map_err(|_| bad("ryu exponent overflow"))?;
            (&rest[..i], e)
        }
        None => (rest, 0i32),
    };
    let mut digits = [0u8; 32];
    let mut dlen = 0usize;
    let mut seen_dot = false;
    let mut frac_digits = 0i32;
    for &b in mantissa {
        if b == b'.' {
            seen_dot = true;
        } else if b.is_ascii_digit() {
            if dlen == 0 && b == b'0' {
                if seen_dot {
                    frac_digits += 1;
                }
                continue;
            }
            if dlen >= digits.len() {
                return Err(bad("ryu mantissa exceeds 32 digits"));
            }
            digits[dlen] = b;
            dlen += 1;
            if seen_dot {
                frac_digits += 1;
            }
        } else {
            return Err(bad("unexpected character in ryu output"));
        }
    }
    if dlen == 0 {
        if neg {
            out.extend_from_slice(b"-0.0");
        } else {
            out.extend_from_slice(b"0.0");
        }
        return Ok(());
    }
    let decpt = dlen as i32 - frac_digits + exp;
    while dlen > 1 && digits[dlen - 1] == b'0' {
        dlen -= 1;
    }
    let sig = &digits[..dlen];
    if neg {
        out.push(b'-');
    }
    let avail = MY_GCVT_MAX_FIELD_WIDTH - i32::from(neg);
    // `strings/dtoa.cc:392-393`: stay in fixed decimal format when
    // `decpt <= MAX_DECPT_FOR_F_FORMAT` OR `sig.len() > decpt`.
    if decpt > 0
        && (decpt <= MAX_DECPT_FOR_F_FORMAT || sig.len() as i32 > decpt)
        && decpt <= avail
    {
        let dp = decpt as usize;
        if sig.len() <= dp {
            out.extend_from_slice(sig);
            out.resize(out.len() + (dp - sig.len()), b'0');
            // `sql-common/json_dom.cc::wrapper_to_string` (`J_DOUBLE`): append
            // `.0` whenever `my_gcvt` output contains neither `.` nor `e`.
            out.extend_from_slice(b".0");
        } else {
            out.extend_from_slice(&sig[..dp]);
            out.push(b'.');
            out.extend_from_slice(&sig[dp..]);
        }
    } else if decpt <= 0
        && -decpt < MAX_DECPT_FOR_F_FORMAT
        && (2 - decpt + sig.len() as i32) <= avail
    {
        out.extend_from_slice(b"0.");
        out.resize(out.len() + (-decpt) as usize, b'0');
        out.extend_from_slice(sig);
    } else {
        out.push(sig[0]);
        if sig.len() > 1 {
            out.push(b'.');
            out.extend_from_slice(&sig[1..]);
        }
        out.push(b'e');
        out.extend_from_slice(itoa::Buffer::new().format(decpt - 1).as_bytes());
    }
    Ok(())
}

fn decode_opaque(payload: &[u8], exact: bool, out: &mut Vec<u8>) -> Result<()> {
    let (&field_type, rest) = payload
        .split_first()
        .ok_or_else(|| bad("truncated JSON opaque field type"))?;
    let (data_len, vlen) = read_varint(rest)?;
    let data_end = vlen
        .checked_add(data_len)
        .ok_or_else(|| bad("JSON opaque data length overflow"))?;
    check_len(rest.len(), data_end, exact, "OPAQUE")?;
    let data = &rest[vlen..data_end];
    match field_type {
        bl::MT_NEWDECIMAL => {
            if data.len() < 2 {
                return Err(bad("truncated JSON opaque NEWDECIMAL precision/scale"));
            }
            let precision = data[0] as u32;
            let scale = data[1] as u32;
            bl::decode_decimal_exact_into(&data[2..], precision, scale, out)?;
            Ok(())
        }
        bl::MT_DATE | bl::MT_NEWDATE => decode_opaque_datetime(data, false, out),
        bl::MT_DATETIME | bl::MT_DATETIME2 | bl::MT_TIMESTAMP | bl::MT_TIMESTAMP2 => {
            decode_opaque_datetime(data, true, out)
        }
        bl::MT_TIME | bl::MT_TIME2 => decode_opaque_time(data, out),
        bl::MT_DECIMAL
        | bl::MT_VARCHAR
        | bl::MT_BIT
        | bl::MT_ENUM
        | bl::MT_SET
        | bl::MT_TINY_BLOB
        | bl::MT_MEDIUM_BLOB
        | bl::MT_LONG_BLOB
        | bl::MT_BLOB
        | bl::MT_VAR_STRING
        | bl::MT_STRING
        | bl::MT_GEOMETRY => {
            out.extend_from_slice(b"\"base64:type");
            out.extend_from_slice(itoa::Buffer::new().format(field_type).as_bytes());
            out.push(b':');
            let b64 = base64::engine::general_purpose::STANDARD.encode(data);
            // MySQL `mysys/base64.cc` (`include/base64.h`): `base64_encode`
            // inserts `'\n'` every 76 base64 chars (between chunks only, never
            // trailing), and JSON string quoting escapes `'\n'` as `\n`.
            for (i, chunk) in b64.as_bytes().chunks(76).enumerate() {
                if i > 0 {
                    out.extend_from_slice(b"\\n");
                }
                out.extend_from_slice(chunk);
            }
            out.push(b'"');
            Ok(())
        }
        other => Err(bad(&format!("unknown JSON opaque field type {other:#04x}"))),
    }
}

/// Decode an 8-byte LE packed `MYSQL_TIME` matching
/// `TIME_from_longlong_datetime_packed`.
///
/// `DATE`/`NEWDATE` emit `"YYYY-MM-DD"`; `DATETIME`/`DATETIME2`/`TIMESTAMP`/
/// `TIMESTAMP2` always emit 6 fractional digits `"YYYY-MM-DD HH:MM:SS.ffffff"`
/// matching MySQL 8.0/8.4 `my_TIME_to_str(..., 6)` (Bug #84082).
fn decode_opaque_datetime(data: &[u8], with_time: bool, out: &mut Vec<u8>) -> Result<()> {
    if data.len() != 8 {
        return Err(bad(&format!(
            "invalid JSON opaque temporal byte length {} (expected 8)",
            data.len()
        )));
    }
    let packed = i64::from_le_bytes(data.try_into().unwrap());
    if packed < 0 {
        return Err(bad("negative packed JSON opaque DATE/DATETIME"));
    }
    let u = packed as u64;
    let micros = (u & 0xFF_FFFF) as u32;
    let ymdhms = u >> 24;
    let ymd = ymdhms >> 17;
    let ym = ymd >> 5;
    let hms = ymdhms & 0x1_FFFF;
    let d = (ymd & 0x1F) as u32;
    let mo = (ym % 13) as u32;
    let y = (ym / 13) as u32;
    let sec = (hms & 0x3F) as u32;
    let mi = ((hms >> 6) & 0x3F) as u32;
    let h = (hms >> 12) as u32;
    if y > 9999 || mo > 12 || d > 31 || h > 23 || mi > 59 || sec > 59 || micros > 999_999 {
        return Err(bad(&format!(
            "out-of-range JSON opaque DATE/DATETIME ({y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{sec:02}.{micros:06})"
        )));
    }
    out.push(b'"');
    push_year4(out, y);
    out.push(b'-');
    push2(out, mo);
    out.push(b'-');
    push2(out, d);
    if with_time {
        out.push(b' ');
        push2(out, h);
        out.push(b':');
        push2(out, mi);
        out.push(b':');
        push2(out, sec);
        out.push(b'.');
        push_micros6(out, micros);
    }
    out.push(b'"');
    Ok(())
}

/// Decode an 8-byte LE packed `MYSQL_TIME` matching
/// `TIME_from_longlong_time_packed`, always emitting 6 fractional digits
/// `"[-]HH:MM:SS.ffffff"`.
fn decode_opaque_time(data: &[u8], out: &mut Vec<u8>) -> Result<()> {
    if data.len() != 8 {
        return Err(bad(&format!(
            "invalid JSON opaque TIME byte length {} (expected 8)",
            data.len()
        )));
    }
    let packed = i64::from_le_bytes(data.try_into().unwrap());
    let negative = packed < 0;
    let a = packed.unsigned_abs();
    if (a >> 46) != 0 {
        return Err(bad("out-of-range JSON opaque TIME packed bits"));
    }
    let v = (a >> 24) as u32;
    let micros = (a & 0xFF_FFFF) as u32;
    let h = (v >> 12) & 0x3FF;
    let mi = (v >> 6) & 0x3F;
    let sec = v & 0x3F;
    if mi > 59 || sec > 59 || micros > 999_999 {
        return Err(bad(&format!(
            "out-of-range JSON opaque TIME ({h:02}:{mi:02}:{sec:02}.{micros:06})"
        )));
    }
    out.push(b'"');
    if negative && a != 0 {
        out.push(b'-');
    }
    if h < 100 {
        push2(out, h);
    } else {
        out.extend_from_slice(itoa::Buffer::new().format(h).as_bytes());
    }
    out.push(b':');
    push2(out, mi);
    out.push(b':');
    push2(out, sec);
    out.push(b'.');
    push_micros6(out, micros);
    out.push(b'"');
    Ok(())
}

#[inline]
fn push2(out: &mut Vec<u8>, v: u32) {
    out.push(b'0' + (v / 10) as u8);
    out.push(b'0' + (v % 10) as u8);
}

#[inline]
fn push_year4(out: &mut Vec<u8>, y: u32) {
    push2(out, y / 100);
    push2(out, y % 100);
}

#[inline]
fn push_micros6(out: &mut Vec<u8>, micros: u32) {
    push2(out, micros / 10_000);
    push2(out, (micros / 100) % 100);
    push2(out, micros % 100);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(raw: &[u8]) -> Result<String> {
        let mut out = b"PRE:".to_vec();
        match decode_json_into(raw, &mut out) {
            Ok(()) => {
                assert_eq!(&out[..4], b"PRE:");
                Ok(String::from_utf8(out[4..].to_vec()).expect("valid UTF-8 JSON"))
            }
            Err(e) => {
                assert_eq!(out, b"PRE:", "error must leave output buffer unchanged: {e}");
                Err(e)
            }
        }
    }

    fn push_varint(out: &mut Vec<u8>, mut n: u32) {
        loop {
            let mut b = (n & 0x7F) as u8;
            n >>= 7;
            if n != 0 {
                b |= 0x80;
            }
            out.push(b);
            if n == 0 {
                break;
            }
        }
    }

    fn enc_str_body(s: &str) -> Vec<u8> {
        let mut b = Vec::new();
        push_varint(&mut b, s.len() as u32);
        b.extend_from_slice(s.as_bytes());
        b
    }

    fn enc_str(s: &str) -> Vec<u8> {
        let mut b = vec![JSONB_TYPE_STRING];
        b.extend_from_slice(&enc_str_body(s));
        b
    }

    fn enc_opaque_body(field_type: u8, data: &[u8]) -> Vec<u8> {
        let mut b = vec![field_type];
        push_varint(&mut b, data.len() as u32);
        b.extend_from_slice(data);
        b
    }

    fn enc_opaque(field_type: u8, data: &[u8]) -> Vec<u8> {
        let mut b = vec![JSONB_TYPE_OPAQUE];
        b.extend_from_slice(&enc_opaque_body(field_type, data));
        b
    }

    fn pack_datetime(y: u64, mo: u64, d: u64, h: u64, mi: u64, sec: u64, micros: u64) -> [u8; 8] {
        let ym = y * 13 + mo;
        let ymd = (ym << 5) | d;
        let hms = (h << 12) | (mi << 6) | sec;
        let ymdhms = (ymd << 17) | hms;
        let packed = ((ymdhms << 24) | micros) as i64;
        packed.to_le_bytes()
    }

    fn pack_time(negative: bool, h: u64, mi: u64, sec: u64, micros: u64) -> [u8; 8] {
        let v = (h << 12) | (mi << 6) | sec;
        let mag = ((v << 24) | micros) as i64;
        let packed = if negative { -mag } else { mag };
        packed.to_le_bytes()
    }

    fn enc_decimal_payload(precision: u8, scale: u8, decimal2bin: &[u8]) -> Vec<u8> {
        let mut b = vec![precision, scale];
        b.extend_from_slice(decimal2bin);
        b
    }

    #[derive(Clone)]
    enum EncVal {
        Literal(u8),
        I16(i16),
        U16(u16),
        I32(i32),
        U32(u32),
        I64(i64),
        U64(u64),
        Double(f64),
        Str(String),
        Opaque(u8, Vec<u8>),
        RawContainer(u8, Vec<u8>),
    }

    fn write_off(buf: &mut [u8], pos: usize, val: usize, large: bool) {
        if large {
            buf[pos..pos + 4].copy_from_slice(&(val as u32).to_le_bytes());
        } else {
            buf[pos..pos + 2].copy_from_slice(&(val as u16).to_le_bytes());
        }
    }

    fn enc_container_val(
        val: &EncVal,
        buf: &mut Vec<u8>,
        ve: usize,
        large: bool,
    ) {
        match val {
            EncVal::Literal(lit) => {
                buf[ve] = JSONB_TYPE_LITERAL;
                buf[ve + 1] = *lit;
            }
            EncVal::I16(v) => {
                buf[ve] = JSONB_TYPE_INT16;
                buf[ve + 1..ve + 3].copy_from_slice(&v.to_le_bytes());
            }
            EncVal::U16(v) => {
                buf[ve] = JSONB_TYPE_UINT16;
                buf[ve + 1..ve + 3].copy_from_slice(&v.to_le_bytes());
            }
            EncVal::I32(v) if large => {
                buf[ve] = JSONB_TYPE_INT32;
                buf[ve + 1..ve + 5].copy_from_slice(&v.to_le_bytes());
            }
            EncVal::U32(v) if large => {
                buf[ve] = JSONB_TYPE_UINT32;
                buf[ve + 1..ve + 5].copy_from_slice(&v.to_le_bytes());
            }
            EncVal::I32(v) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_INT32;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            EncVal::U32(v) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_UINT32;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            EncVal::I64(v) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_INT64;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            EncVal::U64(v) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_UINT64;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            EncVal::Double(v) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_DOUBLE;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&v.to_le_bytes());
            }
            EncVal::Str(s) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_STRING;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&enc_str_body(s));
            }
            EncVal::Opaque(ft, data) => {
                let off = buf.len();
                buf[ve] = JSONB_TYPE_OPAQUE;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(&enc_opaque_body(*ft, data));
            }
            EncVal::RawContainer(tag, body) => {
                let off = buf.len();
                buf[ve] = *tag;
                write_off(buf, ve + 1, off, large);
                buf.extend_from_slice(body);
            }
        }
    }

    fn enc_object_body(entries: &[(&str, EncVal)], large: bool) -> Vec<u8> {
        let off_sz = if large { 4 } else { 2 };
        let hdr_len = 2 * off_sz;
        let key_entry_sz = off_sz + 2;
        let val_entry_sz = 1 + off_sz;
        let val_table_start = hdr_len + entries.len() * key_entry_sz;
        let header_end = val_table_start + entries.len() * val_entry_sz;
        let mut buf = vec![0u8; header_end];
        write_off(&mut buf, 0, entries.len(), large);
        for (i, (k, _)) in entries.iter().enumerate() {
            let ke = hdr_len + i * key_entry_sz;
            let key_off = buf.len();
            write_off(&mut buf, ke, key_off, large);
            buf[ke + off_sz..ke + off_sz + 2].copy_from_slice(&(k.len() as u16).to_le_bytes());
            buf.extend_from_slice(k.as_bytes());
        }
        for (i, (_, v)) in entries.iter().enumerate() {
            let ve = val_table_start + i * val_entry_sz;
            enc_container_val(v, &mut buf, ve, large);
        }
        let total = buf.len();
        write_off(&mut buf, off_sz, total, large);
        buf
    }

    fn enc_object(entries: &[(&str, EncVal)], large: bool) -> Vec<u8> {
        let mut out = vec![if large {
            JSONB_TYPE_LARGE_OBJECT
        } else {
            JSONB_TYPE_SMALL_OBJECT
        }];
        out.extend_from_slice(&enc_object_body(entries, large));
        out
    }

    fn enc_array_body(items: &[EncVal], large: bool) -> Vec<u8> {
        let off_sz = if large { 4 } else { 2 };
        let hdr_len = 2 * off_sz;
        let val_entry_sz = 1 + off_sz;
        let header_end = hdr_len + items.len() * val_entry_sz;
        let mut buf = vec![0u8; header_end];
        write_off(&mut buf, 0, items.len(), large);
        for (i, v) in items.iter().enumerate() {
            let ve = hdr_len + i * val_entry_sz;
            enc_container_val(v, &mut buf, ve, large);
        }
        let total = buf.len();
        write_off(&mut buf, off_sz, total, large);
        buf
    }

    fn enc_array(items: &[EncVal], large: bool) -> Vec<u8> {
        let mut out = vec![if large {
            JSONB_TYPE_LARGE_ARRAY
        } else {
            JSONB_TYPE_SMALL_ARRAY
        }];
        out.extend_from_slice(&enc_array_body(items, large));
        out
    }

    #[test]
    fn decodes_scalars_literals_and_integer_extremes() {
        // Empty 0-byte top-level binary JSON represents `null` (`json_binary.cc`).
        assert_eq!(decode(&[]).unwrap(), "null");
        assert_eq!(decode(&[JSONB_TYPE_LITERAL, JSONB_NULL_LITERAL]).unwrap(), "null");
        assert_eq!(decode(&[JSONB_TYPE_LITERAL, JSONB_TRUE_LITERAL]).unwrap(), "true");
        assert_eq!(decode(&[JSONB_TYPE_LITERAL, JSONB_FALSE_LITERAL]).unwrap(), "false");

        let mut b = vec![JSONB_TYPE_INT16];
        b.extend_from_slice(&i16::MIN.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "-32768");

        let mut b = vec![JSONB_TYPE_INT16];
        b.extend_from_slice(&i16::MAX.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "32767");

        let mut b = vec![JSONB_TYPE_UINT16];
        b.extend_from_slice(&u16::MAX.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "65535");

        let mut b = vec![JSONB_TYPE_INT32];
        b.extend_from_slice(&i32::MIN.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "-2147483648");

        let mut b = vec![JSONB_TYPE_UINT32];
        b.extend_from_slice(&u32::MAX.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "4294967295");

        let mut b = vec![JSONB_TYPE_INT64];
        b.extend_from_slice(&i64::MIN.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "-9223372036854775808");

        let mut b = vec![JSONB_TYPE_INT64];
        b.extend_from_slice(&i64::MAX.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "9223372036854775807");

        let mut b = vec![JSONB_TYPE_UINT64];
        b.extend_from_slice(&u64::MAX.to_le_bytes());
        assert_eq!(decode(&b).unwrap(), "18446744073709551615");
    }

    #[test]
    fn decodes_doubles_and_rejects_non_finite() {
        let cases = [
            (0.0_f64, "0.0"),
            (-0.0_f64, "-0.0"),
            (1.0, "1.0"),
            (-42.0, "-42.0"),
            (100.0, "100.0"),
            (1.5, "1.5"),
            (3.141592653589793, "3.141592653589793"),
            (0.0001, "0.0001"),
            (1e-5, "0.00001"),
            (1e-15, "0.000000000000001"),
            (1e-16, "1e-16"),
            (1e14, "100000000000000.0"),
            (1234567890123456.8, "1234567890123456.8"),
            (-1234567890123456.8, "-1234567890123456.8"),
            (123456789012345680.0, "1.2345678901234568e17"),
            (1e15, "1e15"),
            (1e20, "1e20"),
            (f64::MAX, "1.7976931348623157e308"),
            (5e-324, "5e-324"),
        ];
        for (v, want) in cases {
            let mut b = vec![JSONB_TYPE_DOUBLE];
            b.extend_from_slice(&v.to_le_bytes());
            assert_eq!(decode(&b).unwrap(), want, "value {v:?}");
        }
        for bad_v in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut b = vec![JSONB_TYPE_DOUBLE];
            b.extend_from_slice(&bad_v.to_le_bytes());
            assert!(decode(&b).is_err(), "expected Err for {bad_v:?}");
        }
    }

    #[test]
    fn decodes_strings_escapes_utf8_and_multibyte_varints() {
        assert_eq!(decode(&enc_str("")).unwrap(), "\"\"");
        assert_eq!(decode(&enc_str("a/b")).unwrap(), "\"a/b\"");
        assert_eq!(decode(&enc_str("日本語🎉é\x7f")).unwrap(), "\"日本語🎉é\x7f\"");
        assert_eq!(
            decode(&enc_str("\"\\\x08\x0c\n\r\t\x00\x01\x1f")).unwrap(),
            "\"\\\"\\\\\\b\\f\\n\\r\\t\\u0000\\u0001\\u001f\""
        );
        let s128 = "a".repeat(128);
        assert_eq!(decode(&enc_str(&s128)).unwrap(), format!("\"{s128}\""));
        let s16k = "z".repeat(16_384);
        let raw16k = enc_str(&s16k);
        assert_eq!(raw16k[1] & 0x80, 0x80);
        assert_eq!(raw16k[2] & 0x80, 0x80);
        assert_eq!(decode(&raw16k).unwrap(), format!("\"{s16k}\""));
    }

    #[test]
    fn decodes_small_and_large_objects_and_arrays() {
        // Empty containers
        assert_eq!(decode(&enc_object(&[], false)).unwrap(), "{}");
        assert_eq!(decode(&enc_object(&[], true)).unwrap(), "{}");
        assert_eq!(decode(&enc_array(&[], false)).unwrap(), "[]");
        assert_eq!(decode(&enc_array(&[], true)).unwrap(), "[]");

        // Empty key with inlined value: key_off == header_end == byte_size
        assert_eq!(decode(&enc_object(&[("", EncVal::I16(1))], false)).unwrap(), "{\"\": 1}");
        assert_eq!(decode(&enc_object(&[("", EncVal::I16(-7))], true)).unwrap(), "{\"\": -7}");

        // Small object with mixed inlined and out-of-line values in MySQL key order
        let nested_arr = enc_array_body(&[EncVal::Literal(JSONB_TRUE_LITERAL), EncVal::U16(9)], false);
        let small = enc_object(
            &[
                ("a", EncVal::I16(-5)),
                ("b", EncVal::U16(50000)),
                ("c", EncVal::I32(-100_000)),
                ("d", EncVal::U32(3_000_000_000)),
                ("e", EncVal::I64(-9_000_000_000_000)),
                ("f", EncVal::U64(u64::MAX)),
                ("g", EncVal::Double(1.5)),
                ("h", EncVal::Str("x/y\n".into())),
                ("i", EncVal::RawContainer(JSONB_TYPE_SMALL_ARRAY, nested_arr)),
                ("aa", EncVal::Literal(JSONB_NULL_LITERAL)),
            ],
            false,
        );
        assert_eq!(
            decode(&small).unwrap(),
            "{\"a\": -5, \"b\": 50000, \"c\": -100000, \"d\": 3000000000, \"e\": -9000000000000, \
             \"f\": 18446744073709551615, \"g\": 1.5, \"h\": \"x/y\\n\", \"i\": [true, 9], \"aa\": null}"
        );

        // Large object: key entry is 6 bytes, INT16 reads 2 bytes, INT32/UINT32 inlined
        let nested_obj = enc_object_body(&[("k", EncVal::Literal(JSONB_FALSE_LITERAL))], false);
        let large = enc_object(
            &[
                ("i16", EncVal::I16(-123)),
                ("u16", EncVal::U16(65000)),
                ("i32", EncVal::I32(-123_456_789)),
                ("u32", EncVal::U32(4_000_000_000)),
                ("sub", EncVal::RawContainer(JSONB_TYPE_SMALL_OBJECT, nested_obj)),
            ],
            true,
        );
        assert_eq!(
            decode(&large).unwrap(),
            "{\"i16\": -123, \"u16\": 65000, \"i32\": -123456789, \"u32\": 4000000000, \"sub\": {\"k\": false}}"
        );

        // Large array with mixed values
        let large_arr = enc_array(
            &[
                EncVal::Literal(JSONB_NULL_LITERAL),
                EncVal::I16(-1),
                EncVal::U16(65535),
                EncVal::I32(-2_000_000_000),
                EncVal::U32(3_500_000_000),
                EncVal::Str("ok".into()),
            ],
            true,
        );
        assert_eq!(
            decode(&large_arr).unwrap(),
            "[null, -1, 65535, -2000000000, 3500000000, \"ok\"]"
        );
    }

    #[test]
    fn decodes_opaque_decimal_temporals_and_base64() {
        // NEWDECIMAL(3,2): 0.00 (int 1B=0, frac 1B=0)
        let d_zero = enc_decimal_payload(3, 2, &[0x80, 0x00]);
        assert_eq!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &d_zero)).unwrap(), "0.00");

        // NEWDECIMAL(3,2): 1.20
        let d_pos = enc_decimal_payload(3, 2, &[0x81, 20]);
        assert_eq!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &d_pos)).unwrap(), "1.20");

        // NEWDECIMAL(5,2): -123.45 (int 2B=123, frac 1B=45; invert + flip top bit)
        let mut neg_bytes = [0u8, 123u8, 45u8];
        for x in &mut neg_bytes {
            *x = !*x;
        }
        neg_bytes[0] ^= 0x80;
        let d_neg = enc_decimal_payload(5, 2, &neg_bytes);
        assert_eq!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &d_neg)).unwrap(), "-123.45");

        // NEWDECIMAL(2,2): -0.05 (precision == scale)
        let mut neg_frac = [!5u8];
        neg_frac[0] ^= 0x80;
        let d_nf = enc_decimal_payload(2, 2, &neg_frac);
        assert_eq!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &d_nf)).unwrap(), "-0.05");

        // NEWDECIMAL(40,10): 123456789012345678901234567890.1234567890
        // int=30 (rest 3 => 2B: 123, full 3 => 4B each), frac=10 (full 1 => 4B, rest 1 => 1B: 0)
        let mut big = Vec::new();
        big.extend_from_slice(&123u16.to_be_bytes());
        big.extend_from_slice(&456_789_012u32.to_be_bytes());
        big.extend_from_slice(&345_678_901u32.to_be_bytes());
        big.extend_from_slice(&234_567_890u32.to_be_bytes());
        big.extend_from_slice(&123_456_789u32.to_be_bytes());
        big.push(0u8);
        big[0] ^= 0x80;
        let d_big = enc_decimal_payload(40, 10, &big);
        assert_eq!(
            decode(&enc_opaque(bl::MT_NEWDECIMAL, &d_big)).unwrap(),
            "123456789012345678901234567890.1234567890"
        );

        // Decimal errors: truncated header, trailing byte, invalid metadata, bad digit group
        assert!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &[3])).is_err());
        assert!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &[3, 2, 0x81, 20, 0x00])).is_err());
        assert!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &[0, 0])).is_err());
        assert!(decode(&enc_opaque(bl::MT_NEWDECIMAL, &[1, 0, 0x8A])).is_err());

        // DATE / NEWDATE
        let dt_zero = pack_datetime(2024, 2, 29, 0, 0, 0, 0);
        assert_eq!(decode(&enc_opaque(bl::MT_DATE, &dt_zero)).unwrap(), "\"2024-02-29\"");
        assert_eq!(decode(&enc_opaque(bl::MT_NEWDATE, &dt_zero)).unwrap(), "\"2024-02-29\"");

        // DATETIME / DATETIME2 / TIMESTAMP / TIMESTAMP2 (always 6 micros digits)
        let dtm0 = pack_datetime(2024, 1, 15, 10, 20, 30, 0);
        let dtm6 = pack_datetime(2024, 1, 15, 10, 20, 30, 654_321);
        for ft in [bl::MT_DATETIME, bl::MT_DATETIME2, bl::MT_TIMESTAMP, bl::MT_TIMESTAMP2] {
            assert_eq!(
                decode(&enc_opaque(ft, &dtm0)).unwrap(),
                "\"2024-01-15 10:20:30.000000\""
            );
            assert_eq!(
                decode(&enc_opaque(ft, &dtm6)).unwrap(),
                "\"2024-01-15 10:20:30.654321\""
            );
        }

        // TIME / TIME2
        let t0 = pack_time(false, 0, 0, 0, 0);
        let tp = pack_time(false, 12, 34, 56, 120_000);
        let tn = pack_time(true, 123, 45, 56, 5);
        for ft in [bl::MT_TIME, bl::MT_TIME2] {
            assert_eq!(decode(&enc_opaque(ft, &t0)).unwrap(), "\"00:00:00.000000\"");
            assert_eq!(decode(&enc_opaque(ft, &tp)).unwrap(), "\"12:34:56.120000\"");
            assert_eq!(decode(&enc_opaque(ft, &tn)).unwrap(), "\"-123:45:56.000005\"");
        }

        // Temporal errors
        assert!(decode(&enc_opaque(bl::MT_DATE, &[0u8; 7])).is_err());
        assert!(decode(&enc_opaque(bl::MT_DATETIME, &(-1i64).to_le_bytes())).is_err());
        // `ym = y * 13 + mo` cannot encode month 13 and the 5-bit day field cannot encode day 32;
        // test out-of-range year (`y > 9999`) and minute (`mi > 59`) instead.
        assert!(decode(&enc_opaque(bl::MT_DATE, &pack_datetime(10_000, 1, 1, 0, 0, 0, 0))).is_err());
        assert!(decode(&enc_opaque(bl::MT_DATETIME, &pack_datetime(2024, 1, 1, 0, 60, 0, 0))).is_err());
        assert!(decode(&enc_opaque(bl::MT_DATETIME, &pack_datetime(2024, 1, 1, 24, 0, 0, 0))).is_err());
        assert!(decode(&enc_opaque(bl::MT_DATETIME, &pack_datetime(2024, 1, 1, 0, 0, 0, 1_000_000))).is_err());
        assert!(decode(&enc_opaque(bl::MT_TIME, &i64::MIN.to_le_bytes())).is_err());
        assert!(decode(&enc_opaque(bl::MT_TIME, &pack_time(false, 1, 60, 0, 0))).is_err());
        assert!(decode(&enc_opaque(bl::MT_TIME, &pack_time(false, 1, 0, 0, 1_000_000))).is_err());

        // Base64 opaque types
        assert_eq!(
            decode(&enc_opaque(bl::MT_BLOB, &[])).unwrap(),
            "\"base64:type252:\""
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_BLOB, &[0xDE, 0xAD, 0xBE, 0xEF])).unwrap(),
            "\"base64:type252:3q2+7w==\""
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_VAR_STRING, b"abc")).unwrap(),
            "\"base64:type253:YWJj\""
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_STRING, b"xy")).unwrap(),
            "\"base64:type254:eHk=\""
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_BIT, &[0x2D])).unwrap(),
            "\"base64:type16:LQ==\""
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_TINY_BLOB, &[1])).unwrap(),
            "\"base64:type249:AQ==\""
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_GEOMETRY, &[0, 0])).unwrap(),
            "\"base64:type255:AAA=\""
        );

        // Base64 line wrapping every 76 base64 chars (no trailing `\n`).
        let b57 = vec![0xABu8; 57];
        let b57_raw = base64::engine::general_purpose::STANDARD.encode(&b57);
        assert_eq!(b57_raw.len(), 76);
        assert_eq!(
            decode(&enc_opaque(bl::MT_BLOB, &b57)).unwrap(),
            format!("\"base64:type252:{b57_raw}\"")
        );

        let b58 = vec![0xCDu8; 58];
        let b58_raw = base64::engine::general_purpose::STANDARD.encode(&b58);
        assert_eq!(b58_raw.len(), 80);
        let b58_wrapped = format!("{}\\n{}", &b58_raw[..76], &b58_raw[76..]);
        assert_eq!(
            decode(&enc_opaque(bl::MT_BLOB, &b58)).unwrap(),
            format!("\"base64:type252:{b58_wrapped}\"")
        );

        let b200 = vec![0xEFu8; 200];
        let b200_raw = base64::engine::general_purpose::STANDARD.encode(&b200);
        assert_eq!(b200_raw.len(), 268);
        let b200_wrapped = format!(
            "{}\\n{}\\n{}\\n{}",
            &b200_raw[..76],
            &b200_raw[76..152],
            &b200_raw[152..228],
            &b200_raw[228..]
        );
        assert_eq!(
            decode(&enc_opaque(bl::MT_BLOB, &b200)).unwrap(),
            format!("\"base64:type252:{b200_wrapped}\"")
        );

        // Unknown opaque field types
        assert!(decode(&enc_opaque(0x20, &[1, 2])).is_err());
        assert!(decode(&enc_opaque(bl::MT_JSON, &[0x04, 0x00])).is_err());
    }

    #[test]
    fn enforces_max_nesting_depth_128() {
        let build = |levels: usize| -> Vec<u8> {
            let mut cur = enc_array_body(&[], false);
            for _ in 1..levels {
                cur = enc_array_body(&[EncVal::RawContainer(JSONB_TYPE_SMALL_ARRAY, cur)], false);
            }
            let mut out = vec![JSONB_TYPE_SMALL_ARRAY];
            out.extend_from_slice(&cur);
            out
        };
        assert_eq!(
            decode(&build(128)).unwrap(),
            format!("{}{}", "[".repeat(128), "]".repeat(128))
        );
        assert!(decode(&build(129)).is_err());
    }

    #[test]
    fn rejects_all_malformed_truncated_trailing_and_invalid_utf8_inputs() {
        // Unknown tags and non-empty truncated top-level values
        assert!(decode(&[0x0D]).is_err());
        assert!(decode(&[0x0E]).is_err());
        assert!(decode(&[0xFF]).is_err());
        assert!(decode(&[JSONB_TYPE_LITERAL]).is_err());
        assert!(decode(&[JSONB_TYPE_STRING]).is_err());
        assert!(decode(&[JSONB_TYPE_OPAQUE]).is_err());
        // Truncated nested value inside an array must still fail (only top-level
        // 0-byte document maps to `null`).
        let mut trunc_nested_arr = vec![JSONB_TYPE_SMALL_ARRAY, 1, 0, 7, 0, JSONB_TYPE_STRING, 7, 0];
        assert!(decode(&trunc_nested_arr).is_err());
        trunc_nested_arr[5] = JSONB_TYPE_OPAQUE;
        assert!(decode(&trunc_nested_arr).is_err());
        // Truncated nested container inside an object (byte_size points past end)
        let mut trunc_nested_obj = enc_object(&[("a", EncVal::RawContainer(JSONB_TYPE_SMALL_ARRAY, vec![0, 0, 4, 0]))], false);
        trunc_nested_obj.pop();
        assert!(decode(&trunc_nested_obj).is_err());

        // Trailing byte on every top-level type
        let mut with_trail = vec![
            enc_object(&[], false),
            enc_array(&[], false),
            vec![JSONB_TYPE_LITERAL, JSONB_NULL_LITERAL],
            vec![JSONB_TYPE_INT16, 1, 0],
            vec![JSONB_TYPE_UINT16, 1, 0],
            vec![JSONB_TYPE_INT32, 1, 0, 0, 0],
            vec![JSONB_TYPE_UINT32, 1, 0, 0, 0],
            vec![JSONB_TYPE_INT64, 1, 0, 0, 0, 0, 0, 0, 0],
            vec![JSONB_TYPE_UINT64, 1, 0, 0, 0, 0, 0, 0, 0],
            vec![JSONB_TYPE_DOUBLE, 0, 0, 0, 0, 0, 0, 0, 0],
            enc_str("ok"),
            enc_opaque(bl::MT_BLOB, &[1]),
        ];
        for buf in &mut with_trail {
            buf.push(0x00);
            assert!(decode(buf).is_err(), "expected trailing-byte Err for {buf:?}");
        }

        // Invalid literals (top-level and inlined with non-zero padding)
        assert!(decode(&[JSONB_TYPE_LITERAL, 0x03]).is_err());
        assert!(decode(&[JSONB_TYPE_LITERAL, 0xFF]).is_err());
        let mut bad_lit_slot = enc_array(&[EncVal::Literal(JSONB_TRUE_LITERAL)], false);
        bad_lit_slot[7] = 0x01; // padding byte after literal byte in slot
        assert!(decode(&bad_lit_slot).is_err());

        // Truncated container header & invalid byte_size
        assert!(decode(&[JSONB_TYPE_SMALL_OBJECT, 0, 0]).is_err());
        assert!(decode(&[JSONB_TYPE_LARGE_OBJECT, 0, 0, 0, 0, 0]).is_err());
        assert!(decode(&[JSONB_TYPE_SMALL_ARRAY, 0, 0, 3, 0]).is_err()); // byte_size < hdr_len
        assert!(decode(&[JSONB_TYPE_SMALL_ARRAY, 0, 0, 10, 0]).is_err()); // byte_size > len

        // header_end > byte_size
        assert!(decode(&[JSONB_TYPE_SMALL_ARRAY, 1, 0, 4, 0]).is_err());
        assert!(decode(&[JSONB_TYPE_SMALL_OBJECT, 1, 0, 4, 0]).is_err());

        // Out-of-bounds key_off (< header_end) and key_end (> byte_size)
        let mut bad_key_off = enc_object(&[("a", EncVal::I16(1))], false);
        bad_key_off[5..7].copy_from_slice(&4u16.to_le_bytes());
        assert!(decode(&bad_key_off).is_err());

        let mut bad_key_end = enc_object(&[("a", EncVal::I16(1))], false);
        bad_key_end[7..9].copy_from_slice(&99u16.to_le_bytes());
        assert!(decode(&bad_key_end).is_err());

        // Out-of-bounds val_off (< header_end and >= byte_size)
        let mut bad_val_lo = enc_array(&[EncVal::I64(1)], false);
        bad_val_lo[6..8].copy_from_slice(&4u16.to_le_bytes());
        assert!(decode(&bad_val_lo).is_err());

        let mut bad_val_hi = enc_array(&[EncVal::I64(1)], false);
        let len = (bad_val_hi.len() - 1) as u16;
        bad_val_hi[6..8].copy_from_slice(&len.to_le_bytes());
        assert!(decode(&bad_val_hi).is_err());

        // Invalid UTF-8 in key and string value
        let mut bad_utf8_str = vec![JSONB_TYPE_STRING, 2, 0xFF, 0xFE];
        assert!(decode(&bad_utf8_str).is_err());
        bad_utf8_str.clear();
        bad_utf8_str.extend_from_slice(&enc_object(&[("a", EncVal::I16(1))], false));
        let key_pos = bad_utf8_str.len() - 1;
        bad_utf8_str[key_pos] = 0xFF;
        assert!(decode(&bad_utf8_str).is_err());

        // Truncated, 6-byte, and u32-overflow varints
        assert!(decode(&[JSONB_TYPE_STRING, 0x80]).is_err());
        assert!(decode(&[JSONB_TYPE_STRING, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01]).is_err());
        assert!(decode(&[JSONB_TYPE_STRING, 0x80, 0x80, 0x80, 0x80, 0x10]).is_err());
    }
}
