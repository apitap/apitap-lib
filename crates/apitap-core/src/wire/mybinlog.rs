//! MySQL binlog (ROW format) → the SAME message shape `pgoutput` produces,
//! so everything downstream — collapse, the four destination appliers, the
//! window/watermark machinery — is reused verbatim and never learns which
//! database the events came from.
//!
//! Scope: the events a ROW-format replica must understand —
//! FORMAT_DESCRIPTION(15), ROTATE(4), TABLE_MAP(19), WRITE/UPDATE/
//! DELETE_ROWS_v2(30/31/32), XID(16), QUERY(2, for BEGIN and DDL),
//! HEARTBEAT(27/41). Values decode from binlog's packed binary into TEXT
//! bytes, because that is the currency every apply path already speaks
//! (`Cell::Text`, UTC-normalised temporals, `\x` hex for binary).
//!
//! Confirmed against a live MySQL 8.0 (the `binlog_probe_live` test in
//! `mywire`): the declared `event_size` INCLUDES the CRC32 trailer, and
//! artificial events (the initial ROTATE, heartbeats) carry it too — so
//! stripping 4 bytes uniformly when checksums are on is correct.

use crate::error::{Error, Result};
pub(crate) use crate::wire::mybinlog_charset::{
    charset_from_name, collation_id_to_charset, ColCharset,
};
use crate::wire::pgoutput::{CellR, OldImage, PgoMessage, Relation, RelationCol, Tuple};
use std::collections::HashMap;

/// The 19-byte common header every event after v4 carries.
pub(crate) const HEADER_LEN: usize = 19;

// Event type codes.
const EV_QUERY: u8 = 2;
const EV_ROTATE: u8 = 4;
const EV_FORMAT_DESCRIPTION: u8 = 15;
const EV_XID: u8 = 16;
const EV_TABLE_MAP: u8 = 19;
const EV_WRITE_ROWS: u8 = 30;
const EV_UPDATE_ROWS: u8 = 31;
const EV_DELETE_ROWS: u8 = 32;
pub(crate) const EV_PARTIAL_UPDATE_ROWS: u8 = 39;
const EV_HEARTBEAT: u8 = 27;
const EV_HEARTBEAT_V2: u8 = 41;
const EV_TRANSACTION_PAYLOAD: u8 = 40;

// MariaDB never adopted MySQL 5.6's v2 rows events: 10.x still writes the v1
// codes, whose body is identical except that it has no extra-data header.
// Verified on mariadb:10.6.28 — a 4-statement session produced Gtid,
// Annotate_rows, Table_map, Write_rows_v1/Update_rows_v1/Delete_rows_v1, Xid.
const EV_WRITE_ROWS_V1: u8 = 23;
const EV_UPDATE_ROWS_V1: u8 = 24;
const EV_DELETE_ROWS_V1: u8 = 25;

// MariaDB-only frame events. ANNOTATE_ROWS carries the originating SQL text
// (informational), BINLOG_CHECKPOINT/GTID_LIST are recovery bookkeeping, and
// GTID *replaces* the `BEGIN` QUERY event that MySQL writes — so it, not a
// query, is what opens a MariaDB transaction.
const EV_MA_ANNOTATE_ROWS: u8 = 160;
const EV_MA_BINLOG_CHECKPOINT: u8 = 161;
const EV_MA_GTID: u8 = 162;
const EV_MA_GTID_LIST: u8 = 163;
const EV_MA_START_ENCRYPTION: u8 = 164;

// The MYSQL_TYPE_* codes TABLE_MAP reports.
#[allow(dead_code)]
pub(crate) const MT_DECIMAL: u8 = 0x00;
pub(crate) const MT_TINY: u8 = 0x01;
pub(crate) const MT_SHORT: u8 = 0x02;
pub(crate) const MT_LONG: u8 = 0x03;
pub(crate) const MT_FLOAT: u8 = 0x04;
pub(crate) const MT_DOUBLE: u8 = 0x05;
pub(crate) const MT_NULL: u8 = 0x06;
pub(crate) const MT_TIMESTAMP: u8 = 0x07;
pub(crate) const MT_LONGLONG: u8 = 0x08;
pub(crate) const MT_INT24: u8 = 0x09;
pub(crate) const MT_DATE: u8 = 0x0a;
#[allow(dead_code)]
pub(crate) const MT_TIME: u8 = 0x0b;
#[allow(dead_code)]
pub(crate) const MT_DATETIME: u8 = 0x0c;
pub(crate) const MT_YEAR: u8 = 0x0d;
#[allow(dead_code)]
pub(crate) const MT_NEWDATE: u8 = 0x0e;
pub(crate) const MT_VARCHAR: u8 = 0x0f;
pub(crate) const MT_BIT: u8 = 0x10;
pub(crate) const MT_TIMESTAMP2: u8 = 0x11;
pub(crate) const MT_DATETIME2: u8 = 0x12;
pub(crate) const MT_TIME2: u8 = 0x13;
pub(crate) const MT_JSON: u8 = 0xf5;
pub(crate) const MT_NEWDECIMAL: u8 = 0xf6;
pub(crate) const MT_ENUM: u8 = 0xf7;
pub(crate) const MT_SET: u8 = 0xf8;
pub(crate) const MT_TINY_BLOB: u8 = 0xf9;
pub(crate) const MT_MEDIUM_BLOB: u8 = 0xfa;
pub(crate) const MT_LONG_BLOB: u8 = 0xfb;
pub(crate) const MT_BLOB: u8 = 0xfc;
pub(crate) const MT_VAR_STRING: u8 = 0xfd;
pub(crate) const MT_STRING: u8 = 0xfe;
pub(crate) const MT_GEOMETRY: u8 = 0xff;
/// MariaDB 10.3+ storage-engine-independent column compression (`COMPRESSED`
/// attribute) RBR internal binlog types (`include/mysql_com.h`).
pub(crate) const MT_BLOB_COMPRESSED: u8 = 140;
pub(crate) const MT_VARCHAR_COMPRESSED: u8 = 141;

fn bad(what: &str) -> Error {
    Error::Transfer(format!("mysql binlog: {what}"))
}

/// The parsed common header.
#[derive(Debug, Clone, Copy)]
pub(crate) struct EventHeader {
    pub timestamp: u32,
    pub event_type: u8,
    pub event_size: u32,
    /// Position of the NEXT event in the current file (0 on artificial ones).
    pub log_pos: u32,
    pub flags: u16,
}

/// Split one raw event into (header, body) with the CRC32 trailer removed
/// when the session negotiated checksums. Verified live: `event_size`
/// counts the trailer, and artificial events carry it too.
pub(crate) fn split_event(ev: &[u8], checksummed: bool) -> Result<(EventHeader, &[u8])> {
    if ev.len() < HEADER_LEN {
        return Err(bad("event shorter than its header"));
    }
    let h = EventHeader {
        timestamp: u32::from_le_bytes(ev[0..4].try_into().unwrap()),
        event_type: ev[4],
        event_size: u32::from_le_bytes(ev[9..13].try_into().unwrap()),
        log_pos: u32::from_le_bytes(ev[13..17].try_into().unwrap()),
        flags: u16::from_le_bytes(ev[17..19].try_into().unwrap()),
    };
    let end = if checksummed {
        ev.len()
            .checked_sub(4)
            .ok_or_else(|| bad("no room for checksum"))?
    } else {
        ev.len()
    };
    if end < HEADER_LEN {
        return Err(bad("event body underflow"));
    }
    Ok((h, &ev[HEADER_LEN..end]))
}

/// One column as TABLE_MAP describes it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ColDef {
    pub kind: u8,
    /// Per-type metadata from TABLE_MAP (0, 1 or 2 bytes, packed as u16).
    pub meta: u16,
    pub nullable: bool,
    /// Unsigned integer column (from the optional SIGNEDNESS metadata, or
    /// resolved from information_schema when the server sends MINIMAL).
    pub unsigned: bool,
    /// The catalog says BINARY (not CHAR): the server strips trailing 0x00
    /// from the wire, and as a key that must be re-padded (MASTER M-3).
    pub binary: bool,
    /// ENUM/SET member labels in declaration order, from the catalog's
    /// COLUMN_TYPE. The binlog carries only an INDEX for an ENUM and a BITMASK
    /// for a SET, so without these the lane wrote "3" where the bulk load had
    /// written "shipped" — the same column holding two different values
    /// depending on which path last touched it, with no error anywhere.
    pub labels: Option<std::sync::Arc<Vec<String>>>,
    /// Resolved binlog text charset (`RawBytes` for binary/non-text columns,
    /// `ENUM`/`SET`, `JSON`, numeric, temporal; `Utf8`/`Ascii`/`Latin1` for
    /// `CHAR`/`VARCHAR`/`*TEXT`).
    pub charset: ColCharset,
}

/// Raw `TABLE_MAP` optional metadata TLV `DEFAULT_CHARSET` (`0x02`) or
/// `COLUMN_CHARSET` (`0x03`) payload bytes, deferred until the table is known
/// to be tracked so untracked tables never abort `parse_table_map`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RawCharsetTlv {
    DefaultCharset(Vec<u8>),
    ColumnCharset(Vec<u8>),
}

/// A live TABLE_MAP entry: what the numeric table id currently means.
#[derive(Debug, Clone)]
pub(crate) struct TableMap {
    pub table_id: u64,
    pub db: String,
    pub table: String,
    pub cols: Vec<ColDef>,
    /// Authoritative column names from `TABLE_MAP` optional metadata TLV
    /// `COLUMN_NAME` (`0x04`) when the MySQL source runs with
    /// `binlog_row_metadata=FULL`; `None` under the default `MINIMAL`.
    pub col_names: Option<Vec<String>>,
    /// Deferred raw `DEFAULT_CHARSET` (`0x02`) or `COLUMN_CHARSET` (`0x03`)
    /// TLV payload bytes, decoded via [`decode_table_map_charsets`] only for
    /// tracked tables. `None` when omitted (MySQL 5.7 / older MariaDB).
    pub raw_charset_tlv: Option<RawCharsetTlv>,
}

/// Schema facts the binlog itself does not carry under
/// `binlog_row_metadata=MINIMAL` — column names and key flags come from
/// information_schema, keyed by `db.table`.
#[derive(Debug, Clone)]
pub(crate) struct TableSchema {
    pub names: Vec<String>,
    /// The binlog TABLE_MAP type byte this catalog type should carry, per
    /// column — `(raw byte, real type when folded 0xFE)` — or `None` when
    /// there is no reliable mapping (the position check skips it).
    pub kinds: Vec<Option<(u8, Option<u8>)>>,
    /// DATA_TYPE == binary, positional (MASTER M-3: trailing 0x00 must be
    /// re-padded; a BINARY(16) UUID ending in 0x00 arrives 15 bytes long and
    /// as a key that UPDATEs a different row than it DELETEs).
    pub binaries: Vec<bool>,
    /// Primary-key membership, positional with `names`.
    pub key: Vec<bool>,
    /// Unsigned flags, positional (binlog MINIMAL omits signedness).
    pub unsigned: Vec<bool>,
    /// ENUM/SET member labels per column, parsed from COLUMN_TYPE. Empty for
    /// every other type. The binlog sends an index or a bitmask, so these are
    /// the only way to write the value the bulk load would have written.
    pub labels: Vec<Option<std::sync::Arc<Vec<String>>>>,
    /// Binlog text-column charset per column (`RawBytes` for binary, numeric,
    /// temporal, `JSON`, and `ENUM`/`SET`).
    pub charsets: Vec<ColCharset>,
    /// Full column metadata from `information_schema.columns` so snapshot
    /// catch-up paths avoid a duplicate catalog round-trip.
    pub cols: Vec<crate::plan::ColumnPlan>,
}

impl TableSchema {
    /// Slice this catalog schema to its first `n` columns (used when a
    /// pre-`ALTER TABLE ADD COLUMN` binlog `TABLE_MAP` precedes the DDL in the
    /// same backlog).
    pub(crate) fn prefix(&self, n: usize) -> Self {
        Self {
            names: self.names[..n.min(self.names.len())].to_vec(),
            kinds: self.kinds[..n.min(self.kinds.len())].to_vec(),
            binaries: self.binaries[..n.min(self.binaries.len())].to_vec(),
            key: self.key[..n.min(self.key.len())].to_vec(),
            unsigned: self.unsigned[..n.min(self.unsigned.len())].to_vec(),
            labels: self.labels[..n.min(self.labels.len())].to_vec(),
            charsets: self.charsets[..n.min(self.charsets.len())].to_vec(),
            cols: self.cols[..n.min(self.cols.len())].to_vec(),
        }
    }

    /// Reorder/project this catalog schema to match an exact column-name list
    /// carried by a `binlog_row_metadata=FULL` `TABLE_MAP` event (B204).
    /// Returns `Err(missing_name)` if any event column no longer exists in the
    /// live catalog (or appears twice).
    pub(crate) fn reorder_by_names(&self, names: &[String]) -> std::result::Result<Self, String> {
        let mut used = vec![false; self.names.len()];
        let mut idxs = Vec::with_capacity(names.len());
        for want in names {
            let exact = self
                .names
                .iter()
                .enumerate()
                .find(|(i, n)| !used[*i] && *n == want)
                .map(|(i, _)| i);
            let idx = match exact {
                Some(i) => i,
                None => self
                    .names
                    .iter()
                    .enumerate()
                    .find(|(i, n)| !used[*i] && n.eq_ignore_ascii_case(want))
                    .map(|(i, _)| i)
                    .ok_or_else(|| want.clone())?,
            };
            used[idx] = true;
            idxs.push(idx);
        }
        let pick = |v_len: usize| -> bool { v_len == self.names.len() };
        Ok(Self {
            names: idxs.iter().map(|&i| self.names[i].clone()).collect(),
            kinds: if pick(self.kinds.len()) {
                idxs.iter().map(|&i| self.kinds[i]).collect()
            } else {
                vec![None; idxs.len()]
            },
            binaries: if pick(self.binaries.len()) {
                idxs.iter().map(|&i| self.binaries[i]).collect()
            } else {
                vec![false; idxs.len()]
            },
            key: if pick(self.key.len()) {
                idxs.iter().map(|&i| self.key[i]).collect()
            } else {
                vec![false; idxs.len()]
            },
            unsigned: if pick(self.unsigned.len()) {
                idxs.iter().map(|&i| self.unsigned[i]).collect()
            } else {
                vec![false; idxs.len()]
            },
            labels: if pick(self.labels.len()) {
                idxs.iter().map(|&i| self.labels[i].clone()).collect()
            } else {
                vec![None; idxs.len()]
            },
            charsets: if pick(self.charsets.len()) {
                idxs.iter().map(|&i| self.charsets[i]).collect()
            } else {
                vec![ColCharset::RawBytes; idxs.len()]
            },
            cols: if pick(self.cols.len()) {
                idxs.iter().map(|&i| self.cols[i].clone()).collect()
            } else {
                Vec::new()
            },
        })
    }
}

/// Decoder state across one replication session: the table-id map plus the
/// schema facts fetched out of band.
#[derive(Default)]
pub(crate) struct BinlogState {
    pub maps: HashMap<u64, TableMap>,
    pub schemas: HashMap<String, TableSchema>,
    /// `rel_id` handed downstream per `db.table` — stable for the session,
    /// mirroring pgoutput's relation ids.
    rel_ids: HashMap<String, u32>,
    next_rel_id: u32,
}

impl BinlogState {
    pub(crate) fn rel_id(&mut self, key: &str) -> u32 {
        if let Some(id) = self.rel_ids.get(key) {
            return *id;
        }
        self.next_rel_id += 1;
        self.rel_ids.insert(key.to_string(), self.next_rel_id);
        self.next_rel_id
    }
}

struct R<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> R<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, p: 0 }
    }
    fn left(&self) -> usize {
        self.b.len() - self.p
    }
    fn u8(&mut self) -> Result<u8> {
        let v = *self.b.get(self.p).ok_or_else(|| bad("truncated u8"))?;
        self.p += 1;
        Ok(v)
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        // Checked: a lenenc length near u64::MAX overflowed `p + n` (a
        // panic under overflow checks) (P2, T17).
        let end = self
            .p
            .checked_add(n)
            .ok_or_else(|| bad("truncated slice"))?;
        let s = self
            .b
            .get(self.p..end)
            .ok_or_else(|| bad("truncated slice"))?;
        self.p += n;
        Ok(s)
    }
    fn u16le(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32le(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u48le(&mut self) -> Result<u64> {
        let s = self.take(6)?;
        Ok(u64::from_le_bytes([
            s[0], s[1], s[2], s[3], s[4], s[5], 0, 0,
        ]))
    }
    fn u64le(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    /// Length-encoded integer (the same encoding the client protocol uses).
    fn lenenc(&mut self) -> Result<u64> {
        let first = self.u8()?;
        Ok(match first {
            0xFC => self.u16le()? as u64,
            0xFD => {
                let s = self.take(3)?;
                u32::from_le_bytes([s[0], s[1], s[2], 0]) as u64
            }
            0xFE => self.u64le()?,
            v => v as u64,
        })
    }
}

/// MySQL `Table_map_event::Optional_metadata_fields` TLV codes (WL#4618).
const OPT_META_DEFAULT_CHARSET: u8 = 2;
const OPT_META_COLUMN_CHARSET: u8 = 3;
const OPT_META_COLUMN_NAME: u8 = 4;

/// Columns that occupy a slot in `TABLE_MAP` optional metadata TLV `2`
/// (`DEFAULT_CHARSET`) or TLV `3` (`COLUMN_CHARSET`): `CHAR`/`BINARY`,
/// `VARCHAR`/`VARBINARY`, and `*TEXT`/`*BLOB` (binary columns carry collation
/// `63`). On MariaDB (`sql/log_event_server.cc`), `GEOMETRY` and compressed
/// `VARCHAR`/`BLOB` columns also occupy a charset slot while `ENUM`/`SET`,
/// `JSON`, `BIT`, numeric, and temporal columns are excluded.
pub(crate) fn is_tlv_charset_col(c: &ColDef, is_mariadb: bool) -> bool {
    match c.kind {
        MT_VARCHAR
        | MT_VAR_STRING
        | MT_BLOB
        | MT_TINY_BLOB
        | MT_MEDIUM_BLOB
        | MT_LONG_BLOB => true,
        MT_GEOMETRY | MT_BLOB_COMPRESSED | MT_VARCHAR_COMPRESSED => is_mariadb,
        MT_STRING => !matches!(event_real_type(c), MT_ENUM | MT_SET),
        _ => false,
    }
}

/// Extract optional metadata TLVs from `TABLE_MAP`: best-effort `COLUMN_NAME`
/// (`0x04`) and raw `DEFAULT_CHARSET` (`0x02`) / `COLUMN_CHARSET` (`0x03`)
/// payload bytes.
///
/// Infallible by design: decoding/validating charset TLVs is deferred to
/// [`decode_table_map_charsets`] so untracked tables (for example a MariaDB
/// table with `GEOMETRY` or `COMPRESSED` columns in another database) never
/// fail `parse_table_map`.
fn parse_table_map_opt_meta(
    tail: &[u8],
    ncols: usize,
) -> (Option<Vec<String>>, Option<RawCharsetTlv>) {
    if tail.is_empty() || ncols == 0 {
        return (None, None);
    }
    let mut col_names: Option<Vec<String>> = None;
    let mut raw_charset_tlv: Option<RawCharsetTlv> = None;
    let mut r = R::new(tail);
    while r.left() > 0 {
        let Ok(ftype) = r.u8() else { break };
        let Ok(flen_u64) = r.lenenc() else { break };
        let Ok(flen) = usize::try_from(flen_u64) else {
            break;
        };
        let Ok(val) = r.take(flen) else { break };
        match ftype {
            OPT_META_DEFAULT_CHARSET => {
                raw_charset_tlv = Some(RawCharsetTlv::DefaultCharset(val.to_vec()));
            }
            OPT_META_COLUMN_CHARSET => {
                raw_charset_tlv = Some(RawCharsetTlv::ColumnCharset(val.to_vec()));
            }
            OPT_META_COLUMN_NAME => {
                let mut vr = R::new(val);
                let mut names = Vec::with_capacity(ncols);
                let mut ok = true;
                while vr.left() > 0 {
                    let Ok(slen_u64) = vr.lenenc() else {
                        ok = false;
                        break;
                    };
                    let Ok(slen) = usize::try_from(slen_u64) else {
                        ok = false;
                        break;
                    };
                    let Ok(sbytes) = vr.take(slen) else {
                        ok = false;
                        break;
                    };
                    let Ok(s) = std::str::from_utf8(sbytes) else {
                        ok = false;
                        break;
                    };
                    if s.is_empty() {
                        ok = false;
                        break;
                    }
                    names.push(s.to_string());
                }
                if ok && names.len() == ncols && vr.left() == 0 {
                    col_names = Some(names);
                }
            }
            _ => {}
        }
    }
    (col_names, raw_charset_tlv)
}

/// Decode a tracked table's deferred `DEFAULT_CHARSET` (`0x02`) or
/// `COLUMN_CHARSET` (`0x03`) TLV payload into per-column collation IDs.
pub(crate) fn decode_table_map_charsets(
    cols: &[ColDef],
    tlv: &RawCharsetTlv,
    is_mariadb: bool,
) -> Result<Vec<Option<u32>>> {
    let ncols = cols.len();
    let char_cols: Vec<usize> = cols
        .iter()
        .enumerate()
        .filter_map(|(i, c)| is_tlv_charset_col(c, is_mariadb).then_some(i))
        .collect();
    match tlv {
        RawCharsetTlv::DefaultCharset(val) => {
            let mut vr = R::new(val);
            let default_coll = u32::try_from(vr.lenenc()?)
                .map_err(|_| bad("TABLE_MAP DEFAULT_CHARSET collation overflows u32"))?;
            let mut per_col = vec![None; ncols];
            for &col_idx in &char_cols {
                per_col[col_idx] = Some(default_coll);
            }
            while vr.left() > 0 {
                let char_ord = usize::try_from(vr.lenenc()?)
                    .map_err(|_| bad("TABLE_MAP DEFAULT_CHARSET index overflows usize"))?;
                let coll = u32::try_from(vr.lenenc()?)
                    .map_err(|_| bad("TABLE_MAP DEFAULT_CHARSET collation overflows u32"))?;
                let &col_idx = char_cols.get(char_ord).ok_or_else(|| {
                    bad(&format!(
                        "TABLE_MAP DEFAULT_CHARSET column index {char_ord} out of range (have {} char cols)",
                        char_cols.len()
                    ))
                })?;
                per_col[col_idx] = Some(coll);
            }
            Ok(per_col)
        }
        RawCharsetTlv::ColumnCharset(val) => {
            let mut vr = R::new(val);
            let mut per_col = vec![None; ncols];
            for &col_idx in &char_cols {
                let coll = u32::try_from(vr.lenenc()?)
                    .map_err(|_| bad("TABLE_MAP COLUMN_CHARSET collation overflows u32"))?;
                per_col[col_idx] = Some(coll);
            }
            if vr.left() != 0 {
                return Err(bad(&format!(
                    "TABLE_MAP COLUMN_CHARSET has {} trailing byte(s) after {} char cols",
                    vr.left(),
                    char_cols.len()
                )));
            }
            Ok(per_col)
        }
    }
}

/// TABLE_MAP(19): table id, db, table, column types + per-type metadata,
/// null bitmap, then optional metadata TLVs (`COLUMN_NAME` 0x04 when
/// `binlog_row_metadata=FULL`).
pub(crate) fn parse_table_map(body: &[u8]) -> Result<TableMap> {
    let mut r = R::new(body);
    let table_id = r.u48le()?;
    r.take(2)?; // flags
    let dblen = r.u8()? as usize;
    let db = String::from_utf8_lossy(r.take(dblen)?).into_owned();
    r.u8()?; // NUL
    let tlen = r.u8()? as usize;
    let table = String::from_utf8_lossy(r.take(tlen)?).into_owned();
    r.u8()?; // NUL
    let ncols = r.lenenc()? as usize;
    let kinds = r.take(ncols)?.to_vec();
    let metalen = r.lenenc()? as usize;
    let metablob = r.take(metalen)?;

    // Per-type metadata widths: 0, 1 or 2 bytes, in column order.
    let mut cols = Vec::with_capacity(ncols);
    let mut mp = 0usize;
    for &kind in &kinds {
        let meta = match kind {
            MT_FLOAT | MT_DOUBLE | MT_BLOB | MT_TINY_BLOB | MT_MEDIUM_BLOB | MT_LONG_BLOB
            | MT_GEOMETRY | MT_JSON | MT_TIME2 | MT_DATETIME2 | MT_TIMESTAMP2
            | MT_BLOB_COMPRESSED => {
                let v = *metablob.get(mp).ok_or_else(|| bad("meta underflow"))? as u16;
                mp += 1;
                v
            }
            MT_VARCHAR | MT_VAR_STRING | MT_VARCHAR_COMPRESSED => {
                let s = metablob
                    .get(mp..mp + 2)
                    .ok_or_else(|| bad("meta underflow"))?;
                mp += 2;
                u16::from_le_bytes([s[0], s[1]])
            }
            // STRING/ENUM/SET/NEWDECIMAL: two bytes, but big-endian-ish
            // packing (real type in the high byte for STRING). Not the
            // pre-5.0 DECIMAL (0x00): the server writes no metadata for it,
            // and reading two shifted every later column's (P2).
            MT_STRING | MT_ENUM | MT_SET | MT_NEWDECIMAL | MT_BIT => {
                let s = metablob
                    .get(mp..mp + 2)
                    .ok_or_else(|| bad("meta underflow"))?;
                mp += 2;
                ((s[0] as u16) << 8) | s[1] as u16
            }
            _ => 0,
        };
        cols.push(ColDef {
            kind,
            meta,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        });
    }
    // Null bitmap (LSB-first, one bit per column).
    let bmlen = (ncols + 7) / 8;
    let bm = r.take(bmlen)?;
    for (i, c) in cols.iter_mut().enumerate() {
        c.nullable = bm[i / 8] & (1 << (i % 8)) != 0;
    }
    let (col_names, raw_charset_tlv) = parse_table_map_opt_meta(&body[r.p..], ncols);
    Ok(TableMap {
        table_id,
        db,
        table,
        cols,
        col_names,
        raw_charset_tlv,
    })
}

/// Bits of a row-image bitmap (LSB-first within each byte).
#[inline(always)]
pub(crate) fn bit(bm: &[u8], i: usize) -> bool {
    bm.get(i / 8).is_some_and(|b| b & (1 << (i % 8)) != 0)
}

/// The catalog's `DATA_TYPE` mapped to the binlog TABLE_MAP type byte —
/// `(type byte, real type when the byte is folded 0xFE)` — or `None` for a
/// type without a reliable mapping, which the schema-position check skips
/// rather than refusing a legitimate table.
///
/// CAPTURED LIVE (review MASTER rule 2; 8.0.46 :3307, 8.4 :3310, MariaDB
/// 10.6 :3309, all three identical): DATE is **0x0A** (0x0E never appears on
/// a supported server), every TEXT/BLOB size is **0xFC** (the size lives in
/// the metadata byte), CHAR and BINARY are **0xFE**, and ENUM/SET ride the
/// folded STRING byte **0xFE** with the real type (0xF7/0xF8) in the
/// metadata's high byte. The first cut of this table believed the
/// mysqlbinlog documentation instead of a server and refused every
/// DATE/ENUM/SET/TEXT table on every drain (MASTER M-1, REPRO).
pub(crate) fn catalog_kind(dt: &str) -> Option<(u8, Option<u8>)> {
    let dt = dt
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    Some(match dt.as_str() {
        "tinyint" => (MT_TINY, None),
        "smallint" => (MT_SHORT, None),
        "mediumint" => (MT_INT24, None),
        "int" | "integer" => (MT_LONG, None),
        "bigint" => (MT_LONGLONG, None),
        "float" => (MT_FLOAT, None),
        "double" => (MT_DOUBLE, None),
        "decimal" | "numeric" => (MT_NEWDECIMAL, None),
        // 5.6+ (every supported server) ships the *2 encodings.
        "timestamp" => (MT_TIMESTAMP2, None),
        "datetime" => (MT_DATETIME2, None),
        "time" => (MT_TIME2, None),
        "date" => (MT_DATE, None),
        "year" => (MT_YEAR, None),
        "varchar" | "varbinary" => (MT_VARCHAR, None),
        "char" | "binary" => (MT_STRING, None),
        "enum" => (MT_STRING, Some(MT_ENUM)),
        "set" => (MT_STRING, Some(MT_SET)),
        "bit" => (MT_BIT, None),
        "json" => (MT_JSON, None),
        // ALL text/blob sizes arrive as MYSQL_TYPE_BLOB; the size is the
        // metadata byte (captured: length_size 1/2/3/4 per size).
        "tinytext" | "text" | "mediumtext" | "longtext" | "tinyblob" | "blob" | "mediumblob"
        | "longblob" => (MT_BLOB, None),
        _ => return None,
    })
}

/// The EVENT column's real type: 0xFE folds the true type into the metadata
/// (captured: ENUM=0xF7, SET=0xF8, CHAR/BINARY=0xFE); everything else is its
/// own type byte.
pub(crate) fn event_real_type(c: &ColDef) -> u8 {
    if c.kind == MT_STRING {
        string_meta(c.meta).0
    } else {
        c.kind
    }
}

/// One row image decoded directly into a shared `arena` and event-wide
/// `cell_slab`: returns `(slab_off, ncols)` so one `Arc<Vec<CellR>>` backs the
/// entire ROWS event with zero per-row heap allocations.
fn read_row_into(
    r: &mut R<'_>,
    cols: &[ColDef],
    present: &[u8],
    n_present: usize,
    ncols: usize,
    keep_cols: Option<&[bool]>,
    arena: &mut Vec<u8>,
    cell_slab: &mut Vec<CellR>,
) -> Result<(u32, u16)> {
    let nullbm = r.take((n_present + 7) / 8)?;
    let off = cell_slab.len() as u32;
    cell_slab.reserve(ncols);
    let mut k = 0usize; // index within the present/null bitmaps
    for (i, c) in cols.iter().enumerate().take(ncols) {
        if !bit(present, i) {
            cell_slab.push(CellR::UnchangedToast);
            continue;
        }
        if bit(nullbm, k) {
            cell_slab.push(CellR::Null);
        } else if keep_cols.is_some_and(|m| !m.get(i).copied().unwrap_or(true)) {
            skip_cell(r, c)?;
            cell_slab.push(CellR::UnchangedToast);
        } else {
            let start = arena.len() as u32;
            decode_cell_into(r, c, arena)?;
            cell_slab.push(CellR::Text(start, arena.len() as u32 - start));
        }
        k += 1;
    }
    Ok((off, ncols as u16))
}

#[inline]
pub(crate) fn frac_len(fsp: u8) -> usize {
    match fsp {
        0 => 0,
        1 | 2 => 1,
        3 | 4 => 2,
        _ => 3,
    }
}

/// Precomputed per-column skip rule for zero-copy scanning of MySQL binlog
/// packed binary rows (`BinlogRawPlan`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColSkip {
    Fixed(u16),
    Var1,
    Var2,
    Blob1,
    Blob2,
    Blob3,
    Blob4,
}

/// Specialized single-column integer PK decoder kind for `BinlogRawPlan`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PkIntKind {
    I8,
    U8,
    I16,
    U16,
    I24,
    U24,
    I32,
    U32,
    I64,
    U64Checked,
}

/// Decoded single-integer-PK binlog row op emitted by `parse_rows_raw_ops`:
/// avoids allocating `before_img` `Tuple`s, `Bytes` clones, or `Arc` clones
/// for non-PK-changing `UPDATE`s (`UpdateSame`) and `DELETE`s (`Delete`).
#[allow(dead_code)]
pub(crate) enum RawRowOp {
    Insert(i64, Tuple),
    UpdateSame(i64, Tuple),
    Rekey {
        old_pk: i64,
        new_pk: i64,
        new_row: Tuple,
    },
    Delete(i64),
}

/// Zero-atomic decoded single-integer-PK binlog row op emitted by
/// `parse_rows_raw_idx`: carries `(off, len, pk_rel)` slice indices into the
/// event body rather than cloning `Bytes` or `Arc<BinlogRawPlan>` per row,
/// letting the collapser copy only surviving after-images into its `TupleSlab`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RawRowIdxOp {
    Insert {
        pk: i64,
        off: u32,
        len: u32,
        pk_rel: u16,
    },
    UpdateSame {
        pk: i64,
        off: u32,
        len: u32,
        pk_rel: u16,
    },
    Rekey {
        old_pk: i64,
        new_pk: i64,
        off: u32,
        len: u32,
        pk_rel: u16,
    },
    Delete(i64),
}

fn fuse_skips(skips: &[ColSkip]) -> Vec<ColSkip> {
    let mut out: Vec<ColSkip> = Vec::with_capacity(skips.len());
    for &sk in skips {
        match (out.last_mut(), sk) {
            (Some(ColSkip::Fixed(a)), ColSkip::Fixed(b)) => {
                if let Some(sum) = a.checked_add(b) {
                    *a = sum;
                } else {
                    out.push(sk);
                }
            }
            (_, ColSkip::Fixed(0)) => {}
            _ => out.push(sk),
        }
    }
    out
}

/// Precomputed schema plan for zero-copy `TupleCells::BinlogRaw` rows on
/// single-integer-PK tables: scans packed binary row slices directly inside the
/// network event `Bytes`, extracts the integer PK without ASCII formatting, and
/// defers non-PK decoding until `dest_ch` transcodes surviving rows 1:1 into
/// ClickHouse `RowBinary`.
#[derive(Debug, Clone)]
pub(crate) struct BinlogRawPlan {
    pub cols: Vec<ColDef>,
    pub skips: Vec<ColSkip>,
    pub steps_before_pk: Vec<ColSkip>,
    pub steps_after_pk: Vec<ColSkip>,
    pub fixed_before_pk: Option<usize>,
    pub fixed_after_pk: Option<usize>,
    pub pk_col: usize,
    pub pk_kind: PkIntKind,
    pub nullbm_len: usize,
    pub tail_null_mask: u8,
}

impl BinlogRawPlan {
    pub(crate) fn new(cols: &[ColDef], key_idx: &[usize]) -> Option<Self> {
        if key_idx.len() != 1 || cols.is_empty() || cols.len() > u16::MAX as usize {
            return None;
        }
        let pk_col = key_idx[0];
        let pk_def = cols.get(pk_col)?;
        let pk_kind = match (pk_def.kind, pk_def.unsigned) {
            (MT_TINY, false) => PkIntKind::I8,
            (MT_TINY, true) => PkIntKind::U8,
            (MT_SHORT, false) => PkIntKind::I16,
            (MT_SHORT, true) => PkIntKind::U16,
            (MT_INT24, false) => PkIntKind::I24,
            (MT_INT24, true) => PkIntKind::U24,
            (MT_LONG, false) => PkIntKind::I32,
            (MT_LONG, true) => PkIntKind::U32,
            (MT_LONGLONG, false) => PkIntKind::I64,
            (MT_LONGLONG, true) => PkIntKind::U64Checked,
            _ => return None,
        };
        let mut skips = Vec::with_capacity(cols.len());
        for c in cols {
            // `Latin1` columns must go through `decode_cell_into` so
            // ClickHouse never receives untranscoded bytes. `Utf8`, `Ascii`,
            // and `RawBytes` stay on the fast path identically to `0.75.21`.
            if c.charset.needs_binlog_decode() {
                return None;
            }
            let sk = match c.kind {
                MT_TINY | MT_YEAR => ColSkip::Fixed(1),
                MT_SHORT => ColSkip::Fixed(2),
                MT_INT24 | MT_DATE => ColSkip::Fixed(3),
                MT_LONG | MT_FLOAT => ColSkip::Fixed(4),
                MT_LONGLONG | MT_DOUBLE => ColSkip::Fixed(8),
                MT_TIMESTAMP2 => ColSkip::Fixed((4 + frac_len(c.meta as u8)) as u16),
                MT_DATETIME2 => ColSkip::Fixed((5 + frac_len(c.meta as u8)) as u16),
                MT_TIME2 => ColSkip::Fixed((3 + frac_len(c.meta as u8)) as u16),
                MT_NEWDECIMAL => {
                    const DIG_PER: u32 = 9;
                    const BYTES_FOR: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
                    let precision = (c.meta >> 8) as u32;
                    let scale = (c.meta & 0xFF) as u32;
                    if precision == 0 || precision > 65 || scale > 30 || scale > precision {
                        return None;
                    }
                    let int_digits = precision - scale;
                    let total = ((int_digits / DIG_PER) + (scale / DIG_PER)) as usize * 4
                        + BYTES_FOR[(int_digits % DIG_PER) as usize]
                        + BYTES_FOR[(scale % DIG_PER) as usize];
                    ColSkip::Fixed(total as u16)
                }
                MT_VARCHAR | MT_VAR_STRING => {
                    if c.meta < 256 {
                        ColSkip::Var1
                    } else {
                        ColSkip::Var2
                    }
                }
                MT_BIT => {
                    let leftover = (c.meta >> 8) as usize;
                    let n = (c.meta & 0xFF) as usize + usize::from(leftover > 0);
                    ColSkip::Fixed(n.max(1) as u16)
                }
                MT_STRING => {
                    let (rt, len) = string_meta(c.meta);
                    match rt {
                        MT_ENUM => ColSkip::Fixed(if len == 1 { 1 } else { 2 }),
                        MT_SET => ColSkip::Fixed((len as usize).max(1) as u16),
                        _ => {
                            if len < 256 {
                                ColSkip::Var1
                            } else {
                                ColSkip::Var2
                            }
                        }
                    }
                }
                MT_ENUM => ColSkip::Fixed(if c.meta & 0xFF == 1 { 1 } else { 2 }),
                MT_SET => ColSkip::Fixed(((c.meta & 0xFF) as usize).max(1) as u16),
                MT_BLOB | MT_TINY_BLOB | MT_MEDIUM_BLOB | MT_LONG_BLOB | MT_GEOMETRY => {
                    match c.meta {
                        1 => ColSkip::Blob1,
                        2 => ColSkip::Blob2,
                        3 => ColSkip::Blob3,
                        _ => ColSkip::Blob4,
                    }
                }
                // Binary JSON envelopes must be decoded to canonical UTF-8 JSON
                // text via `mybinlog_json::decode_json_into`; refuse the raw
                // pass-through plan so ClickHouse never receives raw binary JSON bytes.
                MT_JSON => return None,
                MT_NULL => ColSkip::Fixed(0),
                _ => return None,
            };
            skips.push(sk);
        }
        let steps_before_pk = fuse_skips(&skips[..pk_col]);
        let steps_after_pk = fuse_skips(&skips[pk_col + 1..]);
        let fixed_of = |steps: &[ColSkip]| match steps {
            [] => Some(0usize),
            [ColSkip::Fixed(n)] => Some(*n as usize),
            _ => None,
        };
        let fixed_before_pk = fixed_of(&steps_before_pk);
        let fixed_after_pk = fixed_of(&steps_after_pk);
        let rem_bits = cols.len() & 7;
        let tail_null_mask = if rem_bits == 0 {
            0xFF
        } else {
            (1u8 << rem_bits) - 1
        };
        Some(Self {
            nullbm_len: (cols.len() + 7) / 8,
            tail_null_mask,
            cols: cols.to_vec(),
            skips,
            steps_before_pk,
            steps_after_pk,
            fixed_before_pk,
            fixed_after_pk,
            pk_col,
            pk_kind,
        })
    }

    /// True when none of the `0..ncols` bits in `nullbm` are set (masking off
    /// any unused padding bits in the final byte).
    #[inline(always)]
    pub(crate) fn nullbm_all_zero(&self, nullbm: &[u8]) -> bool {
        let last = self.nullbm_len - 1;
        for &b in &nullbm[..last] {
            if b != 0 {
                return false;
            }
        }
        (nullbm[last] & self.tail_null_mask) == 0
    }

    /// Decode the single integer PK directly from `row_bytes[pk_rel_off..]` in O(1).
    #[inline(always)]
    pub(crate) fn read_pk_i64(&self, row_bytes: &[u8], pk_rel_off: u16) -> i64 {
        let p = pk_rel_off as usize;
        match self.pk_kind {
            PkIntKind::I8 => (row_bytes[p] as i8) as i64,
            PkIntKind::U8 => row_bytes[p] as i64,
            PkIntKind::I16 => i16::from_le_bytes([row_bytes[p], row_bytes[p + 1]]) as i64,
            PkIntKind::U16 => u16::from_le_bytes([row_bytes[p], row_bytes[p + 1]]) as i64,
            PkIntKind::I24 => {
                let raw = u32::from_le_bytes([row_bytes[p], row_bytes[p + 1], row_bytes[p + 2], 0]);
                if raw & 0x80_0000 != 0 {
                    ((raw | 0xFF00_0000) as i32) as i64
                } else {
                    (raw as i32) as i64
                }
            }
            PkIntKind::U24 => {
                u32::from_le_bytes([row_bytes[p], row_bytes[p + 1], row_bytes[p + 2], 0]) as i64
            }
            PkIntKind::I32 => i32::from_le_bytes([
                row_bytes[p],
                row_bytes[p + 1],
                row_bytes[p + 2],
                row_bytes[p + 3],
            ]) as i64,
            PkIntKind::U32 => u32::from_le_bytes([
                row_bytes[p],
                row_bytes[p + 1],
                row_bytes[p + 2],
                row_bytes[p + 3],
            ]) as i64,
            PkIntKind::I64 | PkIntKind::U64Checked => i64::from_le_bytes([
                row_bytes[p],
                row_bytes[p + 1],
                row_bytes[p + 2],
                row_bytes[p + 3],
                row_bytes[p + 4],
                row_bytes[p + 5],
                row_bytes[p + 6],
                row_bytes[p + 7],
            ]),
        }
    }

    /// On-demand text materialization of one full packed binary row slice (used
    /// only on rare spill / TSV fallback paths, never on the RowBinary hot path).
    pub(crate) fn decode_to_text(&self, row_bytes: &[u8]) -> Result<Tuple> {
        let ncols = self.cols.len();
        let all_present = vec![0xFFu8; (ncols + 7) / 8];
        let mut r = R::new(row_bytes);
        let mut arena = Vec::with_capacity(row_bytes.len() + 64);
        let mut cells = Vec::with_capacity(ncols);
        read_row_into(
            &mut r,
            &self.cols,
            &all_present,
            ncols,
            ncols,
            None,
            &mut arena,
            &mut cells,
        )?;
        Ok(Tuple::from_rendered(arena, cells))
    }
}

#[cold]
#[inline(never)]
fn trunc_row_err() -> Error {
    bad("truncated binlog event")
}

#[inline(always)]
fn advance_step(b: &[u8], p: usize, sk: ColSkip) -> Option<usize> {
    let len = b.len();
    match sk {
        ColSkip::Fixed(n) => {
            let next = p.checked_add(n as usize)?;
            (next <= len).then_some(next)
        }
        ColSkip::Var1 | ColSkip::Blob1 => {
            if p >= len {
                return None;
            }
            let next = p + 1 + b[p] as usize;
            (next <= len).then_some(next)
        }
        ColSkip::Var2 | ColSkip::Blob2 => {
            if p + 2 > len {
                return None;
            }
            let n = u16::from_le_bytes([b[p], b[p + 1]]) as usize;
            let next = p + 2 + n;
            (next <= len).then_some(next)
        }
        ColSkip::Blob3 => {
            if p + 3 > len {
                return None;
            }
            let n = u32::from_le_bytes([b[p], b[p + 1], b[p + 2], 0]) as usize;
            let next = p + 3 + n;
            (next <= len).then_some(next)
        }
        ColSkip::Blob4 => {
            if p + 4 > len {
                return None;
            }
            let n = u32::from_le_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]) as usize;
            let next = p.checked_add(4)?.checked_add(n)?;
            (next <= len).then_some(next)
        }
    }
}

#[inline(always)]
fn read_pk_at(b: &[u8], p: usize, kind: PkIntKind) -> Option<(usize, Option<i64>)> {
    let len = b.len();
    match kind {
        PkIntKind::I8 => {
            if p + 1 > len {
                return None;
            }
            Some((p + 1, Some((b[p] as i8) as i64)))
        }
        PkIntKind::U8 => {
            if p + 1 > len {
                return None;
            }
            Some((p + 1, Some(b[p] as i64)))
        }
        PkIntKind::I16 => {
            if p + 2 > len {
                return None;
            }
            Some((p + 2, Some(i16::from_le_bytes([b[p], b[p + 1]]) as i64)))
        }
        PkIntKind::U16 => {
            if p + 2 > len {
                return None;
            }
            Some((p + 2, Some(u16::from_le_bytes([b[p], b[p + 1]]) as i64)))
        }
        PkIntKind::I24 => {
            if p + 3 > len {
                return None;
            }
            let raw = u32::from_le_bytes([b[p], b[p + 1], b[p + 2], 0]);
            let v = if raw & 0x80_0000 != 0 {
                ((raw | 0xFF00_0000) as i32) as i64
            } else {
                (raw as i32) as i64
            };
            Some((p + 3, Some(v)))
        }
        PkIntKind::U24 => {
            if p + 3 > len {
                return None;
            }
            Some((p + 3, Some(u32::from_le_bytes([b[p], b[p + 1], b[p + 2], 0]) as i64)))
        }
        PkIntKind::I32 => {
            if p + 4 > len {
                return None;
            }
            Some((
                p + 4,
                Some(i32::from_le_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]) as i64),
            ))
        }
        PkIntKind::U32 => {
            if p + 4 > len {
                return None;
            }
            Some((
                p + 4,
                Some(u32::from_le_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]) as i64),
            ))
        }
        PkIntKind::I64 => {
            if p + 8 > len {
                return None;
            }
            Some((
                p + 8,
                Some(i64::from_le_bytes([
                    b[p],
                    b[p + 1],
                    b[p + 2],
                    b[p + 3],
                    b[p + 4],
                    b[p + 5],
                    b[p + 6],
                    b[p + 7],
                ])),
            ))
        }
        PkIntKind::U64Checked => {
            if p + 8 > len {
                return None;
            }
            let v = u64::from_le_bytes([
                b[p],
                b[p + 1],
                b[p + 2],
                b[p + 3],
                b[p + 4],
                b[p + 5],
                b[p + 6],
                b[p + 7],
            ]);
            Some((p + 8, (v <= i64::MAX as u64).then_some(v as i64)))
        }
    }
}

/// Scan one full packed binary row image in place, extracting `(pk_rel_off, pk_i64)`
/// using pure-register `Option<usize>` cursor math and fused fixed-width skip runs
/// when the row has no NULLs (fast path).
#[inline]
fn scan_raw_row_pk(r: &mut R<'_>, plan: &BinlogRawPlan) -> Result<(usize, usize, Option<(u16, i64)>)> {
    let b = r.b;
    let start = r.p;
    let bm_end = start + plan.nullbm_len;
    if bm_end > b.len() {
        return Err(trunc_row_err());
    }
    let nullbm = &b[start..bm_end];
    let mut p = bm_end;
    if plan.nullbm_all_zero(nullbm) {
        if let (Some(b_skip), Some(a_skip)) = (plan.fixed_before_pk, plan.fixed_after_pk) {
            p += b_skip;
            let rel = u16::try_from(p - start).ok();
            let (after_pk, pk_val) = read_pk_at(b, p, plan.pk_kind).ok_or_else(trunc_row_err)?;
            let end = after_pk + a_skip;
            if end > b.len() {
                return Err(trunc_row_err());
            }
            r.p = end;
            return Ok((start, end - start, rel.zip(pk_val)));
        }
        if plan.pk_col == 0 {
            let rel = plan.nullbm_len as u16;
            let (after_pk, pk_val) = read_pk_at(b, p, plan.pk_kind).ok_or_else(trunc_row_err)?;
            p = after_pk;
            for &sk in &plan.steps_after_pk {
                p = advance_step(b, p, sk).ok_or_else(trunc_row_err)?;
            }
            r.p = p;
            return Ok((start, p - start, pk_val.map(|v| (rel, v))));
        }
        for &sk in &plan.steps_before_pk {
            p = advance_step(b, p, sk).ok_or_else(trunc_row_err)?;
        }
        let rel = u16::try_from(p - start).ok();
        let (after_pk, pk_val) = read_pk_at(b, p, plan.pk_kind).ok_or_else(trunc_row_err)?;
        p = after_pk;
        for &sk in &plan.steps_after_pk {
            p = advance_step(b, p, sk).ok_or_else(trunc_row_err)?;
        }
        r.p = p;
        return Ok((start, p - start, rel.zip(pk_val)));
    }
    let mut pk_out: Option<(u16, i64)> = None;
    for (i, &sk) in plan.skips.iter().enumerate() {
        if bit(nullbm, i) {
            continue;
        }
        if i == plan.pk_col {
            let rel = u16::try_from(p - start).ok();
            let (after_pk, pk_val) = read_pk_at(b, p, plan.pk_kind).ok_or_else(trunc_row_err)?;
            p = after_pk;
            pk_out = rel.zip(pk_val);
        } else {
            p = advance_step(b, p, sk).ok_or_else(trunc_row_err)?;
        }
    }
    r.p = p;
    Ok((start, p - start, pk_out))
}

/// Count the logical row operations in one binlog `ROWS` event body without
/// allocating `Tuple`s or `Vec`s. Used to calibrate bytes-per-row for `raw_tx`
/// transaction-cap accounting on large multi-event transactions.
pub(crate) fn count_raw_rows(
    body: &[u8],
    kind: u8,
    plan: &BinlogRawPlan,
) -> Option<(usize, usize)> {
    let op = row_op(kind).ok()?;
    let mut r = R::new(body);
    let _table_id = r.u48le().ok()?;
    r.take(2).ok()?;
    if matches!(kind, EV_WRITE_ROWS | EV_UPDATE_ROWS | EV_DELETE_ROWS) {
        let extra = r.u16le().ok()? as usize;
        if extra >= 2 {
            r.take(extra - 2).ok()?;
        }
    }
    let ncols = r.lenenc().ok()? as usize;
    if ncols != plan.cols.len() {
        return None;
    }
    let bmlen = plan.nullbm_len;
    let present1 = r.take(bmlen).ok()?;
    if (0..ncols).any(|i| !bit(present1, i)) {
        return None;
    }
    if op == RowOp::Update {
        let present2 = r.take(bmlen).ok()?;
        if (0..ncols).any(|i| !bit(present2, i)) {
            return None;
        }
    }
    let payload_bytes = r.left();
    let mut rows = 0usize;
    while r.left() > 0 {
        let before = r.left();
        match op {
            RowOp::Insert | RowOp::Delete => {
                scan_raw_row_pk(&mut r, plan).ok()?;
            }
            RowOp::Update => {
                scan_raw_row_pk(&mut r, plan).ok()?;
                scan_raw_row_pk(&mut r, plan).ok()?;
            }
        }
        if r.left() == before {
            return None;
        }
        rows += 1;
    }
    (rows > 0).then_some((rows, payload_bytes))
}

/// Direct callback sink for single-pass zero-allocation raw binlog `ROWS`
/// folding (`fold_rows_raw_direct`), eliminating per-event `Vec<RawRowIdxOp>`
/// heap allocations.
pub(crate) trait RawRowSink {
    fn on_insert(&mut self, row_ord: u32, pk: i64, row_bytes: &[u8], pk_rel: u16);
    fn on_update_same(&mut self, row_ord: u32, pk: i64, row_bytes: &[u8], pk_rel: u16);
    fn on_rekey(&mut self, row_ord: u32, old_pk: i64, new_pk: i64, row_bytes: &[u8], pk_rel: u16);
    fn on_delete(&mut self, row_ord: u32, pk: i64);
}

/// Scan one MySQL binlog `ROWS` event body in place and deliver every row op
/// directly to `sink` with ZERO heap allocation. Returns `Ok(Some(row_count))`
/// on success, or `Ok(None)` if the event has a partial present bitmap, NULL
/// PK, or `UNSIGNED BIGINT > i64::MAX` (before delivering any ambiguous row if
/// the header rejected it; note if a mid-event row fails `scan_raw_row_pk` with
/// `None`, callers must fall back cleanly).
pub(crate) fn fold_rows_raw_direct(
    body: &[u8],
    kind: u8,
    plan: &BinlogRawPlan,
    sink: &mut impl RawRowSink,
) -> Result<Option<u32>> {
    let op = row_op(kind)?;
    let mut r = R::new(body);
    let _table_id = r.u48le()?;
    r.take(2)?; // flags
    if matches!(kind, EV_WRITE_ROWS | EV_UPDATE_ROWS | EV_DELETE_ROWS) {
        let extra = r.u16le()? as usize;
        if extra >= 2 {
            r.take(extra - 2)?;
        }
    }
    let ncols = r.lenenc()? as usize;
    if ncols != plan.cols.len() {
        return Ok(None);
    }
    let bmlen = plan.nullbm_len;
    let present1 = r.take(bmlen)?;
    if (0..ncols).any(|i| !bit(present1, i)) {
        return Ok(None);
    }
    if op == RowOp::Update {
        let present2 = r.take(bmlen)?;
        if (0..ncols).any(|i| !bit(present2, i)) {
            return Ok(None);
        }
    }
    let mut row_ord = 0u32;
    while r.left() > 0 {
        let before = r.left();
        match op {
            RowOp::Insert => {
                let (off, len, Some((pk_rel, pk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                sink.on_insert(row_ord, pk, &body[off..off + len], pk_rel);
            }
            RowOp::Delete => {
                let (_, _, Some((_, pk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                sink.on_delete(row_ord, pk);
            }
            RowOp::Update => {
                let (_, _, Some((_, bpk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                let (aoff, alen, Some((apk_rel, apk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                if bpk == apk {
                    sink.on_update_same(row_ord, apk, &body[aoff..aoff + alen], apk_rel);
                } else {
                    sink.on_rekey(row_ord, bpk, apk, &body[aoff..aoff + alen], apk_rel);
                }
            }
        }
        if r.left() == before {
            return Err(bad(
                "rows event stopped consuming bytes with data still left — a row \
                 that reads nothing would repeat for ever, so the frame is \
                 refused as damaged",
            ));
        }
        row_ord += 1;
    }
    Ok(Some(row_ord))
}

/// Zero-atomic raw-binary ROWS event scanner returning index-only `RawRowIdxOp`s
/// with pre-extracted `i64` PKs and ZERO `Bytes::clone` / `Arc::clone` per row.
/// Offsets are relative to `body` (`body[off..off+len]` is the exact packed row).
/// Returns `Ok(None)` if the event has a partial present bitmap, NULL PK, or
/// `UNSIGNED BIGINT > i64::MAX`.
pub(crate) fn parse_rows_raw_idx(
    body: &[u8],
    kind: u8,
    plan: &BinlogRawPlan,
) -> Result<Option<Vec<RawRowIdxOp>>> {
    let op = row_op(kind)?;
    let mut r = R::new(body);
    let _table_id = r.u48le()?;
    r.take(2)?; // flags
    if matches!(kind, EV_WRITE_ROWS | EV_UPDATE_ROWS | EV_DELETE_ROWS) {
        let extra = r.u16le()? as usize;
        if extra >= 2 {
            r.take(extra - 2)?;
        }
    }
    let ncols = r.lenenc()? as usize;
    if ncols != plan.cols.len() {
        return Ok(None);
    }
    let bmlen = plan.nullbm_len;
    let present1 = r.take(bmlen)?;
    if (0..ncols).any(|i| !bit(present1, i)) {
        return Ok(None);
    }
    if op == RowOp::Update {
        let present2 = r.take(bmlen)?;
        if (0..ncols).any(|i| !bit(present2, i)) {
            return Ok(None);
        }
    }
    let mut ops = Vec::with_capacity((r.left() / 32).clamp(4, 1024));
    while r.left() > 0 {
        let before = r.left();
        match op {
            RowOp::Insert => {
                let (off, len, Some((pk_rel, pk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                ops.push(RawRowIdxOp::Insert {
                    pk,
                    off: off as u32,
                    len: len as u32,
                    pk_rel,
                });
            }
            RowOp::Delete => {
                let (_, _, Some((_, pk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                ops.push(RawRowIdxOp::Delete(pk));
            }
            RowOp::Update => {
                let (_, _, Some((_, bpk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                let (aoff, alen, Some((apk_rel, apk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                if bpk == apk {
                    ops.push(RawRowIdxOp::UpdateSame {
                        pk: apk,
                        off: aoff as u32,
                        len: alen as u32,
                        pk_rel: apk_rel,
                    });
                } else {
                    ops.push(RawRowIdxOp::Rekey {
                        old_pk: bpk,
                        new_pk: apk,
                        off: aoff as u32,
                        len: alen as u32,
                        pk_rel: apk_rel,
                    });
                }
            }
        }
        if r.left() == before {
            return Err(bad(
                "rows event stopped consuming bytes with data still left — a row \
                 that reads nothing would repeat for ever, so the frame is \
                 refused as damaged",
            ));
        }
    }
    Ok(Some(ops))
}

/// Zero-copy raw-binary ROWS event scanner returning compact `RawRowOp`s with
/// pre-extracted `i64` PKs and ZERO `before_img` `Tuple`/`Bytes`/`Arc` clones
/// on `UpdateSame` and `Delete`. Returns `Ok(None)` if the event has a partial
/// present bitmap, NULL PK, or `UNSIGNED BIGINT > i64::MAX`.
#[allow(dead_code)]
pub(crate) fn parse_rows_raw_ops(
    raw_ev: &bytes::Bytes,
    body_off: usize,
    body_len: usize,
    kind: u8,
    plan: &std::sync::Arc<BinlogRawPlan>,
) -> Result<Option<(Vec<RawRowOp>, usize)>> {
    let op = row_op(kind)?;
    let body = &raw_ev[body_off..body_off + body_len];
    let mut r = R::new(body);
    let _table_id = r.u48le()?;
    r.take(2)?; // flags
    if matches!(kind, EV_WRITE_ROWS | EV_UPDATE_ROWS | EV_DELETE_ROWS) {
        let extra = r.u16le()? as usize;
        if extra >= 2 {
            r.take(extra - 2)?;
        }
    }
    let ncols = r.lenenc()? as usize;
    if ncols != plan.cols.len() {
        return Ok(None);
    }
    let bmlen = plan.nullbm_len;
    let present1 = r.take(bmlen)?;
    if (0..ncols).any(|i| !bit(present1, i)) {
        return Ok(None);
    }
    if op == RowOp::Update {
        let present2 = r.take(bmlen)?;
        if (0..ncols).any(|i| !bit(present2, i)) {
            return Ok(None);
        }
    }
    let rows_start = r.p;
    let mut ops = Vec::with_capacity((r.left() / 32).clamp(4, 1024));
    while r.left() > 0 {
        let before = r.left();
        match op {
            RowOp::Insert => {
                let (off, len, Some((pk_rel, pk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                ops.push(RawRowOp::Insert(
                    pk,
                    Tuple::from_binlog_raw(
                        raw_ev.clone(),
                        (body_off + off) as u32,
                        len as u32,
                        pk_rel,
                        plan.clone(),
                    ),
                ));
            }
            RowOp::Delete => {
                let (_, _, Some((_, pk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                ops.push(RawRowOp::Delete(pk));
            }
            RowOp::Update => {
                let (_, _, Some((_, bpk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                let (aoff, alen, Some((apk_rel, apk))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                let after = Tuple::from_binlog_raw(
                    raw_ev.clone(),
                    (body_off + aoff) as u32,
                    alen as u32,
                    apk_rel,
                    plan.clone(),
                );
                if bpk == apk {
                    ops.push(RawRowOp::UpdateSame(apk, after));
                } else {
                    ops.push(RawRowOp::Rekey {
                        old_pk: bpk,
                        new_pk: apk,
                        new_row: after,
                    });
                }
            }
        }
        if r.left() == before {
            return Err(bad(
                "rows event stopped consuming bytes with data still left — a row \
                 that reads nothing would repeat for ever, so the frame is \
                 refused as damaged",
            ));
        }
    }
    let arena_bytes = body_len.saturating_sub(rows_start);
    Ok(Some((ops, arena_bytes)))
}

/// Zero-copy raw-binary ROWS event scanner for single-integer-PK tables on
/// ClickHouse replica mode: returns `Ok(None)` if the event has a partial
/// present bitmap, NULL PK, or `UNSIGNED BIGINT > i64::MAX`, in which case the
/// caller falls back seamlessly to `parse_rows_filtered`.
#[allow(dead_code)]
pub(crate) fn parse_rows_raw(
    raw_ev: &bytes::Bytes,
    body_off: usize,
    body_len: usize,
    kind: u8,
    plan: &std::sync::Arc<BinlogRawPlan>,
) -> Result<Option<RowsEvent>> {
    let op = row_op(kind)?;
    let body = &raw_ev[body_off..body_off + body_len];
    let mut r = R::new(body);
    let table_id = r.u48le()?;
    r.take(2)?; // flags
    if matches!(kind, EV_WRITE_ROWS | EV_UPDATE_ROWS | EV_DELETE_ROWS) {
        let extra = r.u16le()? as usize;
        if extra >= 2 {
            r.take(extra - 2)?;
        }
    }
    let ncols = r.lenenc()? as usize;
    if ncols != plan.cols.len() {
        return Ok(None);
    }
    let bmlen = plan.nullbm_len;
    let present1 = r.take(bmlen)?;
    if (0..ncols).any(|i| !bit(present1, i)) {
        return Ok(None);
    }
    if op == RowOp::Update {
        let present2 = r.take(bmlen)?;
        if (0..ncols).any(|i| !bit(present2, i)) {
            return Ok(None);
        }
    }
    let rows_start = r.p;
    let mut rows = Vec::with_capacity((r.left() / 32).clamp(4, 1024));
    while r.left() > 0 {
        let before = r.left();
        match op {
            RowOp::Insert => {
                let (off, len, Some((pk, _))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                rows.push((
                    None,
                    Some(Tuple::from_binlog_raw(
                        raw_ev.clone(),
                        (body_off + off) as u32,
                        len as u32,
                        pk,
                        plan.clone(),
                    )),
                ));
            }
            RowOp::Delete => {
                let (off, len, Some((pk, _))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                rows.push((
                    Some(Tuple::from_binlog_raw(
                        raw_ev.clone(),
                        (body_off + off) as u32,
                        len as u32,
                        pk,
                        plan.clone(),
                    )),
                    None,
                ));
            }
            RowOp::Update => {
                let (boff, blen, Some((bpk, _))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                let (aoff, alen, Some((apk, _))) = scan_raw_row_pk(&mut r, plan)? else {
                    return Ok(None);
                };
                rows.push((
                    Some(Tuple::from_binlog_raw(
                        raw_ev.clone(),
                        (body_off + boff) as u32,
                        blen as u32,
                        bpk,
                        plan.clone(),
                    )),
                    Some(Tuple::from_binlog_raw(
                        raw_ev.clone(),
                        (body_off + aoff) as u32,
                        alen as u32,
                        apk,
                        plan.clone(),
                    )),
                ));
            }
        }
        if r.left() == before {
            return Err(bad(
                "rows event stopped consuming bytes with data still left — a row \
                 that reads nothing would repeat for ever, so the frame is \
                 refused as damaged",
            ));
        }
    }
    let arena_bytes = body_len.saturating_sub(rows_start);
    Ok(Some(RowsEvent {
        table_id,
        rows,
        arena_bytes,
    }))
}

/// Advance `r` past one non-NULL packed binlog column value without decoding
/// or allocating (used to skip non-PK columns of UPDATE/DELETE old images when
/// the consumer only needs the primary key).
fn skip_cell(r: &mut R<'_>, c: &ColDef) -> Result<()> {
    match c.kind {
        MT_TINY | MT_YEAR => {
            r.take(1)?;
        }
        MT_SHORT => {
            r.take(2)?;
        }
        MT_INT24 | MT_DATE => {
            r.take(3)?;
        }
        MT_LONG | MT_FLOAT => {
            r.take(4)?;
        }
        MT_LONGLONG | MT_DOUBLE => {
            r.take(8)?;
        }
        MT_TIMESTAMP => {
            return Err(bad(
                "the legacy TIMESTAMP (0x07) binlog encoding — rebuild the \
                 table (ALTER TABLE ... FORCE) so the server writes \
                 TIMESTAMP2, or drop this column from the publication",
            ));
        }
        MT_TIMESTAMP2 => {
            r.take(4 + frac_len(c.meta as u8))?;
        }
        MT_DATETIME2 => {
            r.take(5 + frac_len(c.meta as u8))?;
        }
        MT_TIME2 => {
            r.take(3 + frac_len(c.meta as u8))?;
        }
        MT_NEWDECIMAL => {
            const DIG_PER: u32 = 9;
            const BYTES_FOR: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
            let precision = (c.meta >> 8) as u32;
            let scale = (c.meta & 0xFF) as u32;
            if precision == 0 || precision > 65 || scale > 30 || scale > precision {
                return Err(bad(&format!("NEWDECIMAL({precision},{scale}) metadata")));
            }
            let int_digits = precision - scale;
            let total = ((int_digits / DIG_PER) + (scale / DIG_PER)) as usize * 4
                + BYTES_FOR[(int_digits % DIG_PER) as usize]
                + BYTES_FOR[(scale % DIG_PER) as usize];
            r.take(total)?;
        }
        MT_VARCHAR | MT_VAR_STRING => {
            let n = if c.meta < 256 {
                r.u8()? as usize
            } else {
                r.u16le()? as usize
            };
            r.take(n)?;
        }
        MT_BIT => {
            let leftover = (c.meta >> 8) as usize;
            let n = (c.meta & 0xFF) as usize + usize::from(leftover > 0);
            r.take(n.max(1))?;
        }
        MT_STRING => {
            let (rt, len) = string_meta(c.meta);
            match rt {
                MT_ENUM => {
                    r.take(if len == 1 { 1 } else { 2 })?;
                }
                MT_SET => {
                    r.take((len as usize).max(1))?;
                }
                _ => {
                    let n = if len < 256 {
                        r.u8()? as usize
                    } else {
                        r.u16le()? as usize
                    };
                    r.take(n)?;
                }
            }
        }
        MT_ENUM => {
            r.take(if c.meta & 0xFF == 1 { 1 } else { 2 })?;
        }
        MT_SET => {
            r.take((c.meta & 0xFF).max(1) as usize)?;
        }
        MT_BLOB | MT_TINY_BLOB | MT_MEDIUM_BLOB | MT_LONG_BLOB | MT_GEOMETRY | MT_JSON => {
            let n = match c.meta {
                1 => r.u8()? as usize,
                2 => r.u16le()? as usize,
                3 => {
                    let b = r.take(3)?;
                    u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize
                }
                _ => r.u32le()? as usize,
            };
            r.take(n)?;
        }
        MT_NULL => {}
        other => return Err(bad(&format!("unsupported column type {other:#04x}"))),
    }
    Ok(())
}

#[cfg(test)]
fn decode_cell(r: &mut R<'_>, c: &ColDef) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    decode_cell_into(r, c, &mut out)?;
    Ok(out)
}

/// Decode one non-NULL packed binlog value straight into `out` (zero temporary
/// heap allocation).
fn decode_cell_into(r: &mut R<'_>, c: &ColDef, out: &mut Vec<u8>) -> Result<()> {
    match c.kind {
        MT_TINY => {
            let v = r.u8()?;
            if c.unsigned {
                push_int(out, v);
            } else {
                push_int(out, v as i8);
            }
        }
        MT_SHORT => {
            let v = r.u16le()?;
            if c.unsigned {
                push_int(out, v);
            } else {
                push_int(out, v as i16);
            }
        }
        MT_INT24 => {
            let b = r.take(3)?;
            let raw = u32::from_le_bytes([b[0], b[1], b[2], 0]);
            if c.unsigned {
                push_int(out, raw);
            } else {
                // Sign-extend 24 bits.
                let v = if raw & 0x80_0000 != 0 {
                    (raw | 0xFF00_0000) as i32
                } else {
                    raw as i32
                };
                push_int(out, v);
            }
        }
        MT_LONG => {
            let v = r.u32le()?;
            if c.unsigned {
                push_int(out, v);
            } else {
                push_int(out, v as i32);
            }
        }
        MT_LONGLONG => {
            let v = r.u64le()?;
            if c.unsigned {
                push_int(out, v);
            } else {
                push_int(out, v as i64);
            }
        }
        MT_FLOAT => {
            let v = f32::from_le_bytes(r.take(4)?.try_into().unwrap());
            let mut buf = ryu::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        }
        MT_DOUBLE => {
            let v = f64::from_le_bytes(r.take(8)?.try_into().unwrap());
            let mut buf = ryu::Buffer::new();
            out.extend_from_slice(buf.format(v).as_bytes());
        }
        MT_YEAR => {
            let v = r.u8()? as u32;
            if v == 0 {
                out.extend_from_slice(b"0000");
            } else {
                push_int(out, 1900 + v);
            }
        }
        MT_DATE => {
            let b = r.take(3)?;
            let v = u32::from_le_bytes([b[0], b[1], b[2], 0]);
            let (y, m, d) = (v >> 9, (v >> 5) & 0xF, v & 0x1F);
            push_year(out, y);
            out.push(b'-');
            push2(out, m);
            out.push(b'-');
            push2(out, d);
        }
        MT_TIMESTAMP => {
            // The 4-byte pre-5.6 TIMESTAMP. Every supported server writes
            // TIMESTAMP2 (captured live on 8.0/8.4/MariaDB 10.6); this byte
            // only appears for a .frm that predates binary temporal v2, and
            // reading it as the old format silently corrupts hire-precision
            // values (MASTER M-36). Refuse with the rebuild hint.
            return Err(bad(
                "the legacy TIMESTAMP (0x07) binlog encoding — rebuild the \
                 table (ALTER TABLE ... FORCE) so the server writes \
                 TIMESTAMP2, or drop this column from the publication",
            ));
        }
        MT_TIMESTAMP2 => {
            // Unsigned: MariaDB stores TIMESTAMP up to 2106, and read as i32
            // every value past 2038-01-19 went negative — a 1901 date
            // (MASTER M-66).
            let secs = u32::from_be_bytes(r.take(4)?.try_into().unwrap()) as i64;
            let frac = read_frac(r, c.meta as u8)?;
            if secs == 0 && frac == 0 {
                // Epoch 0 is not a TIMESTAMP value (the range starts one
                // second later); it is the zero TIMESTAMP, '0000-00-00
                // 00:00:00', which rendered as 1970-01-01 — a real instant
                // the source never held. Relay the zero literal, as DATE and
                // DATETIME do, and let the destination accept or refuse it.
                out.extend_from_slice(b"0000-00-00 00:00:00+00");
                return Ok(());
            }
            fmt_epoch_into(secs, frac, out);
        }
        MT_DATETIME2 => {
            // 5 bytes big-endian, 40 bits: sign(1) yearmonth(17) day(5)
            // hour(5) minute(6) second(6), then the fractional tail.
            let b = r.take(5)?;
            let packed = ((b[0] as u64) << 32)
                | ((b[1] as u64) << 24)
                | ((b[2] as u64) << 16)
                | ((b[3] as u64) << 8)
                | b[4] as u64;
            let v = packed & ((1u64 << 39) - 1); // drop the sign bit
            let ym = (v >> 22) & 0x1_FFFF;
            let (y, mo) = (ym / 13, ym % 13);
            let d = (v >> 17) & 0x1F;
            let h = (v >> 12) & 0x1F;
            let mi = (v >> 6) & 0x3F;
            let sec = v & 0x3F;
            let frac = read_frac(r, c.meta as u8)?;
            push_year(out, y as u32);
            out.push(b'-');
            push2(out, mo as u32);
            out.push(b'-');
            push2(out, d as u32);
            out.push(b' ');
            push2(out, h as u32);
            out.push(b':');
            push2(out, mi as u32);
            out.push(b':');
            push2(out, sec as u32);
            push_frac(out, frac, c.meta as u8);
        }
        MT_TIME2 => {
            let b = r.take(3)?;
            let int = (((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32) as i64;
            let fsp = c.meta as u8;
            let packed: i64 = match fsp {
                0 => (int - 0x80_0000) << 24,
                1 | 2 => {
                    let (mut ip, mut fr) = (int - 0x80_0000, r.u8()? as i64);
                    if ip < 0 && fr != 0 {
                        ip += 1;
                        fr -= 0x100;
                    }
                    (ip << 24) + fr * 10_000
                }
                3 | 4 => {
                    let f = r.take(2)?;
                    let (mut ip, mut fr) =
                        (int - 0x80_0000, u16::from_be_bytes([f[0], f[1]]) as i64);
                    if ip < 0 && fr != 0 {
                        ip += 1;
                        fr -= 0x1_0000;
                    }
                    (ip << 24) + fr * 100
                }
                _ => {
                    let f = r.take(3)?;
                    let whole =
                        (int << 24) | ((f[0] as i64) << 16) | ((f[1] as i64) << 8) | f[2] as i64;
                    whole - 0x8000_0000_0000
                }
            };
            let negative = packed < 0;
            let a = packed.unsigned_abs();
            let v = (a >> 24) as u32;
            let frac = (a & 0xFF_FFFF) as u32;
            if frac > 999_999 {
                return Err(bad("TIME2 fraction out of range"));
            }
            let h = (v >> 12) & 0x3FF;
            let mi = (v >> 6) & 0x3F;
            let sec = v & 0x3F;
            if negative && a != 0 {
                out.push(b'-');
            }
            if h < 100 {
                push2(out, h);
            } else {
                push_int(out, h);
            }
            out.push(b':');
            push2(out, mi);
            out.push(b':');
            push2(out, sec);
            push_frac(out, frac, c.meta as u8);
        }
        MT_NEWDECIMAL => {
            let precision = (c.meta >> 8) as u32;
            let scale = (c.meta & 0xFF) as u32;
            decode_decimal_into(r, precision, scale, out)?;
        }
        MT_VARCHAR | MT_VAR_STRING => {
            let n = if c.meta < 256 {
                r.u8()? as usize
            } else {
                r.u16le()? as usize
            };
            let slice = r.take(n)?;
            crate::wire::mybinlog_charset::decode_text_into(slice, c.charset, out);
        }
        MT_BIT => {
            let leftover = (c.meta >> 8) as usize;
            let n = (c.meta & 0xFF) as usize + usize::from(leftover > 0);
            out.extend_from_slice(r.take(n.max(1))?);
        }
        MT_STRING => {
            let (rt, len) = string_meta(c.meta);
            match rt {
                MT_ENUM => {
                    let v = match len {
                        1 => r.u8()? as u64,
                        _ => r.u16le()? as u64,
                    };
                    render_enum_into(&c.labels, v, out)?;
                }
                MT_SET => {
                    let b = r.take((len as usize).max(1))?;
                    let mut v = 0u64;
                    for (i, byte) in b.iter().take(8).enumerate() {
                        v |= (*byte as u64) << (8 * i);
                    }
                    render_set_into(&c.labels, v, out)?;
                }
                _ => {
                    let n = if len < 256 {
                        r.u8()? as usize
                    } else {
                        r.u16le()? as usize
                    };
                    let slice = r.take(n)?;
                    if c.binary {
                        out.extend_from_slice(slice);
                        if slice.len() < len as usize {
                            out.resize(out.len() + (len as usize - slice.len()), 0);
                        }
                    } else {
                        crate::wire::mybinlog_charset::decode_text_into(slice, c.charset, out);
                    }
                }
            }
        }
        MT_ENUM => {
            let v = if c.meta & 0xFF == 1 {
                r.u8()? as u64
            } else {
                r.u16le()? as u64
            };
            render_enum_into(&c.labels, v, out)?;
        }
        MT_SET => {
            let b = r.take((c.meta & 0xFF).max(1) as usize)?;
            let mut v = 0u64;
            for (i, byte) in b.iter().take(8).enumerate() {
                v |= (*byte as u64) << (8 * i);
            }
            render_set_into(&c.labels, v, out)?;
        }
        MT_BLOB | MT_TINY_BLOB | MT_MEDIUM_BLOB | MT_LONG_BLOB => {
            let n = match c.meta {
                1 => r.u8()? as usize,
                2 => r.u16le()? as usize,
                3 => {
                    let b = r.take(3)?;
                    u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize
                }
                _ => r.u32le()? as usize,
            };
            let slice = r.take(n)?;
            // `*BLOB` carries `ColCharset::RawBytes` (untouched bytes); `*TEXT`
            // carries its text charset (`Latin1` transcodes, others pass through).
            crate::wire::mybinlog_charset::decode_text_into(slice, c.charset, out);
        }
        MT_GEOMETRY => {
            let n = match c.meta {
                1 => r.u8()? as usize,
                2 => r.u16le()? as usize,
                3 => {
                    let b = r.take(3)?;
                    u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize
                }
                _ => r.u32le()? as usize,
            };
            out.extend_from_slice(r.take(n)?);
        }
        MT_JSON => {
            let n = match c.meta {
                1 => r.u8()? as usize,
                2 => r.u16le()? as usize,
                3 => {
                    let b = r.take(3)?;
                    u32::from_le_bytes([b[0], b[1], b[2], 0]) as usize
                }
                4 => r.u32le()? as usize,
                other => {
                    return Err(bad(&format!("invalid JSON length metadata {other}")));
                }
            };
            let raw = r.take(n)?;
            crate::wire::mybinlog_json::decode_json_into(raw, out)?;
        }
        MT_NULL => {}
        other => return Err(bad(&format!("unsupported column type {other:#04x}"))),
    }
    Ok(())
}

#[cfg(test)]
fn render_enum(labels: &Option<std::sync::Arc<Vec<String>>>, v: u64) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    render_enum_into(labels, v, &mut out)?;
    Ok(out)
}

#[cfg(test)]
fn render_set(labels: &Option<std::sync::Arc<Vec<String>>>, v: u64) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    render_set_into(labels, v, &mut out)?;
    Ok(out)
}

/// An ENUM cell is a 1-based INDEX into the members declared in the catalog.
/// Writing that number is what turned 'shipped' into "3" on a CDC update while
/// the bulk load had written the label — same column, two different values.
fn render_enum_into(
    labels: &Option<std::sync::Arc<Vec<String>>>,
    v: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    match (labels, v) {
        // 0 is MySQL's "invalid value" slot; a SELECT shows it as ''.
        (_, 0) => Ok(()),
        (Some(l), v) if (v as usize) <= l.len() => {
            out.extend_from_slice(l[v as usize - 1].as_bytes());
            Ok(())
        }
        _ => Err(bad(&format!(
            "ENUM index {v} has no matching label in the source catalog — the \
             column definition changed while the stream was running, or the \
             schema could not be read. Refusing to write the raw index."
        ))),
    }
}

/// A SET cell is a BITMASK over the declared members. "3" is not a compact way
/// of writing 'read,write'; it is a different value.
fn render_set_into(
    labels: &Option<std::sync::Arc<Vec<String>>>,
    v: u64,
    out: &mut Vec<u8>,
) -> Result<()> {
    let l = labels.as_ref().ok_or_else(|| {
        bad(
            "SET column has no members in the source catalog — refusing to write \
             the raw bitmask, which is not what the bulk load writes",
        )
    })?;
    let declared = if l.len() >= 64 {
        u64::MAX
    } else {
        (1u64 << l.len()) - 1
    };
    if v & !declared != 0 {
        return Err(bad(&format!(
            "SET bitmask {v} carries bits outside the {} declared members — the \
             column definition changed while the stream was running",
            l.len()
        )));
    }
    let start = out.len();
    for (i, label) in l.iter().enumerate() {
        if v & (1 << i) != 0 {
            if out.len() != start {
                out.push(b',');
            }
            out.extend_from_slice(label.as_bytes());
        }
    }
    Ok(())
}

/// STRING metadata: MySQL folds the high length bits into the type byte.
pub(crate) fn string_meta(meta: u16) -> (u8, u16) {
    let mut rt = (meta >> 8) as u8;
    let mut len = meta & 0xFF;
    // MySQL's own rule: the high length bits live in the type byte's bits
    // 4-5 whenever they are not BOTH set. The old `rt >= 0xF1` guard missed
    // the folded CHAR/BINARY bytes (0xEE/0xDE/0xCE for a 256-byte CHAR(64)
    // utf8mb4, captured live), so those columns read a 1-byte length where
    // the server wrote 2 and every later column of the row was misaligned
    // (MASTER M-2).
    if rt & 0x30 != 0x30 {
        len |= ((rt as u16 & 0x30) ^ 0x30) << 4;
        rt |= 0x30;
    }
    (rt, len)
}

/// Fractional-seconds tail: 0-3 bytes big-endian by fsp.
fn read_frac(r: &mut R<'_>, fsp: u8) -> Result<u32> {
    Ok(match fsp {
        0 => 0,
        1 | 2 => r.u8()? as u32 * 10_000,
        3 | 4 => {
            let b = r.take(2)?;
            u16::from_be_bytes([b[0], b[1]]) as u32 * 100
        }
        _ => {
            let b = r.take(3)?;
            ((b[0] as u32) << 16 | (b[1] as u32) << 8 | b[2] as u32) & 0xFF_FFFF
        }
    })
}

/// "00".."99" as one flat table — the two-digit building block the temporal
/// renderers use instead of core::fmt (fmt machinery profiled ~10% of the
/// capped my→ch CDC drain; a schema A/B put the whole temporal+decimal cell
/// cost at ~20% of the lane).
static DIGITS2: [u8; 200] = *b"00010203040506070809\
10111213141516171819\
20212223242526272829\
30313233343536373839\
40414243444546474849\
50515253545556575859\
60616263646566676869\
70717273747576777879\
80818283848586878889\
90919293949596979899";

#[inline(always)]
fn push2(out: &mut Vec<u8>, v: u32) {
    debug_assert!(v < 100);
    let i = (v as usize % 100) * 2;
    out.extend_from_slice(&DIGITS2[i..i + 2]);
}

/// Years are 4-digit in every valid MySQL temporal; corrupt/edge encodings
/// (17-bit yearmonth can reach 10082) fall back to full digits, matching
/// what `{y:04}` printed before.
#[inline(always)]
fn push_year(out: &mut Vec<u8>, y: u32) {
    if y < 10_000 {
        push2(out, y / 100);
        push2(out, y % 100);
    } else {
        out.extend_from_slice(itoa::Buffer::new().format(y).as_bytes());
    }
}

#[inline(always)]
fn push_int<T: itoa::Integer>(out: &mut Vec<u8>, v: T) {
    out.extend_from_slice(itoa::Buffer::new().format(v).as_bytes());
}

/// Zero-padded fixed-width decimal digits (base-1e9 group middles and the
/// fractional remainder of NEWDECIMAL — where leading zeros are data).
fn push_padded(out: &mut Vec<u8>, mut v: u32, width: usize) {
    let mut pow = 10u32.pow(width as u32 - 1);
    for _ in 0..width {
        out.push(b'0' + (v / pow) as u8);
        v %= pow;
        pow = pow.max(1) / 10;
    }
}

fn push_frac(out: &mut Vec<u8>, frac: u32, fsp: u8) {
    if fsp > 0 {
        let digits = fsp.min(6) as u32;
        let mut scaled = frac / 10u32.pow(6 - digits);
        out.push(b'.');
        let mut pow = 10u32.pow(digits - 1);
        for _ in 0..digits {
            out.push(b'0' + (scaled / pow) as u8);
            scaled %= pow;
            pow = pow.max(1) / 10;
        }
    }
}

#[cfg(test)]
fn fmt_epoch(secs: i64, micros: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(29);
    fmt_epoch_into(secs, micros, &mut out);
    out
}

/// Unix seconds (+ micros) → `YYYY-MM-DD HH:MM:SS[.ffffff]+00` written directly
/// into `out` (zero temporary allocation).
fn fmt_epoch_into(secs: i64, micros: u32, out: &mut Vec<u8>) {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    push_year(out, y as u32);
    out.push(b'-');
    push2(out, m);
    out.push(b'-');
    push2(out, d);
    out.push(b' ');
    push2(out, h as u32);
    out.push(b':');
    push2(out, mi as u32);
    out.push(b':');
    push2(out, s as u32);
    if micros > 0 {
        out.push(b'.');
        push2(out, micros / 10_000);
        push2(out, (micros / 100) % 100);
        push2(out, micros % 100);
    }
    out.extend_from_slice(b"+00");
}

/// Howard Hinnant's civil_from_days (the inverse of the days_from_civil we
/// already use on the MySQL bulk path — no chrono on the hot path).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
fn decode_decimal(r: &mut R<'_>, precision: u32, scale: u32) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(precision as usize + 3);
    decode_decimal_into(r, precision, scale, &mut out)?;
    Ok(out)
}

/// NEWDECIMAL: base-1e9 groups, big-endian, sign in the top bit of the
/// first byte (negative values arrive one's-complemented). Uses a 32-byte
/// stack buffer (max precision 65 => max 30 bytes) and appends straight to `out`.
fn decode_decimal_into(
    r: &mut R<'_>,
    precision: u32,
    scale: u32,
    out: &mut Vec<u8>,
) -> Result<()> {
    const DIG_PER: u32 = 9;
    const BYTES_FOR: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    if precision == 0 || precision > 65 || scale > 30 || scale > precision {
        return Err(bad(&format!("NEWDECIMAL({precision},{scale}) metadata")));
    }
    let int_digits = precision - scale;
    let (int_full, int_rest) = (int_digits / DIG_PER, int_digits % DIG_PER);
    let (frac_full, frac_rest) = (scale / DIG_PER, scale % DIG_PER);
    let total = (int_full + frac_full) as usize * 4
        + BYTES_FOR[int_rest as usize]
        + BYTES_FOR[frac_rest as usize];
    if total == 0 || total > 32 {
        return Err(bad(&format!("NEWDECIMAL({precision},{scale}) width {total}")));
    }
    let raw = r.take(total)?;
    let mut b = [0u8; 32];
    b[..total].copy_from_slice(raw);
    let negative = b[0] & 0x80 == 0;
    b[0] ^= 0x80; // clear/insert the sign bit
    if negative {
        for x in &mut b[..total] {
            *x = !*x;
        }
    }
    let mut rd = R::new(&b[..total]);
    if negative {
        out.push(b'-');
    }
    let int_start = out.len();
    if int_rest > 0 {
        let n = BYTES_FOR[int_rest as usize];
        let mut v = 0u32;
        for byte in rd.take(n)? {
            v = (v << 8) | *byte as u32;
        }
        if v >= 10u32.pow(int_rest) {
            return Err(bad("NEWDECIMAL digit group out of range"));
        }
        if v != 0 {
            push_int(out, v);
        }
    }
    for _ in 0..int_full {
        let v = u32::from_be_bytes(rd.take(4)?.try_into().unwrap());
        if v >= 1_000_000_000 {
            return Err(bad("NEWDECIMAL digit group out of range"));
        }
        if out.len() != int_start {
            push_padded(out, v, 9);
        } else if v != 0 {
            push_int(out, v);
        }
    }
    if out.len() == int_start {
        out.push(b'0');
    }
    if scale > 0 {
        out.push(b'.');
        for _ in 0..frac_full {
            let v = u32::from_be_bytes(rd.take(4)?.try_into().unwrap());
            if v >= 1_000_000_000 {
                return Err(bad("NEWDECIMAL digit group out of range"));
            }
            push_padded(out, v, 9);
        }
        if frac_rest > 0 {
            let n = BYTES_FOR[frac_rest as usize];
            let mut v = 0u32;
            for byte in rd.take(n)? {
                v = (v << 8) | *byte as u32;
            }
            if v >= 10u32.pow(frac_rest) {
                return Err(bad("NEWDECIMAL digit group out of range"));
            }
            push_padded(out, v, frac_rest as usize);
        }
    }
    Ok(())
}

/// Decode an exact `decimal2bin` byte slice for `mybinlog_json.rs`
/// (`JSONB_TYPE_OPAQUE` + `MYSQL_TYPE_NEWDECIMAL`), rejecting trailing bytes.
pub(crate) fn decode_decimal_exact_into(
    raw: &[u8],
    precision: u32,
    scale: u32,
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut r = R::new(raw);
    decode_decimal_into(&mut r, precision, scale, out)?;
    if r.left() != 0 {
        return Err(bad(&format!(
            "NEWDECIMAL({precision},{scale}) has {} trailing byte(s)",
            r.left()
        )));
    }
    Ok(())
}

/// A decoded ROWS event, ready to become `PgoMessage`s.
pub(crate) struct RowsEvent {
    #[allow(dead_code)]
    pub table_id: u64,
    pub rows: Vec<(Option<Tuple>, Option<Tuple>)>,
    /// Exact byte length of the ONE shared `Bytes` arena backing all rows of
    /// this event (charged once to `buf_bytes` / `tx_bytes`, never multiplied
    /// by the row count).
    pub arena_bytes: usize,
}

/// What a rows event does, with its dialect folded away: MySQL's v2 codes
/// (30/31/32) and MariaDB's v1 codes (23/24/25) mean the same three things.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum RowOp {
    Insert,
    Update,
    Delete,
}

pub(crate) fn row_op(kind: u8) -> Result<RowOp> {
    match kind {
        EV_WRITE_ROWS | EV_WRITE_ROWS_V1 => Ok(RowOp::Insert),
        EV_UPDATE_ROWS | EV_UPDATE_ROWS_V1 => Ok(RowOp::Update),
        EV_DELETE_ROWS | EV_DELETE_ROWS_V1 => Ok(RowOp::Delete),
        _ => Err(bad("not a rows event")),
    }
}

/// WRITE/UPDATE/DELETE_ROWS — v2 (30/31/32, MySQL) and v1 (23/24/25, MariaDB).
/// The two bodies are identical apart from v2's extra-data header.
pub(crate) fn parse_rows(body: &[u8], kind: u8, map: &TableMap) -> Result<RowsEvent> {
    parse_rows_filtered(body, kind, map, None)
}

/// Like [`parse_rows`], with ONE shared byte arena frozen once per event and
/// optional column filtering (`old_keep_cols`) for old images on UPDATE/DELETE
/// (replica mode only reads PK columns of old images, skipping the other
/// columns' decoding and buffering).
pub(crate) fn parse_rows_filtered(
    body: &[u8],
    kind: u8,
    map: &TableMap,
    old_keep_cols: Option<&[bool]>,
) -> Result<RowsEvent> {
    let op = row_op(kind)?;
    let mut r = R::new(body);
    let table_id = r.u48le()?;
    r.take(2)?; // flags
    if matches!(kind, EV_WRITE_ROWS | EV_UPDATE_ROWS | EV_DELETE_ROWS) {
        let extra = r.u16le()? as usize; // v2 header: extra-data length (incl. itself)
        if extra >= 2 {
            r.take(extra - 2)?;
        }
    }
    let ncols = r.lenenc()? as usize;
    if ncols == 0 || ncols > map.cols.len() {
        return Err(bad(&format!(
            "rows event declares {ncols} columns but its table map declares {} \
             — the event does not belong to that map, or the frame is damaged",
            map.cols.len()
        )));
    }
    let bmlen = (ncols + 7) / 8;
    let present1 = r.take(bmlen)?;
    let n_present1 = (0..ncols).filter(|&i| bit(present1, i)).count();
    let (present2, n_present2) = if op == RowOp::Update {
        let p2 = r.take(bmlen)?;
        let n2 = (0..ncols).filter(|&i| bit(p2, i)).count();
        (p2, n2)
    } else {
        (&[][..], 0)
    };

    // One shared arena + one shared CellR slab for the whole ROWS event; frozen
    // once all rows are decoded so every Tuple slices into them with zero
    // per-row frame or Vec<CellR> heap allocations.
    let mut arena = Vec::with_capacity(if old_keep_cols.is_some() && op != RowOp::Insert {
        body.len() / 2 + 64
    } else {
        body.len() + 64
    });
    let mut cell_slab: Vec<CellR> = Vec::with_capacity((body.len() / 16).max(ncols * 4));
    let mut raw_rows: Vec<(Option<(u32, u16)>, Option<(u32, u16)>)> = Vec::new();
    while r.left() > 0 {
        let before = r.left();
        match op {
            RowOp::Insert => {
                let t = read_row_into(
                    &mut r,
                    &map.cols,
                    present1,
                    n_present1,
                    ncols,
                    None,
                    &mut arena,
                    &mut cell_slab,
                )?;
                raw_rows.push((None, Some(t)));
            }
            RowOp::Delete => {
                let t = read_row_into(
                    &mut r,
                    &map.cols,
                    present1,
                    n_present1,
                    ncols,
                    old_keep_cols,
                    &mut arena,
                    &mut cell_slab,
                )?;
                raw_rows.push((Some(t), None));
            }
            RowOp::Update => {
                let before_img = read_row_into(
                    &mut r,
                    &map.cols,
                    present1,
                    n_present1,
                    ncols,
                    old_keep_cols,
                    &mut arena,
                    &mut cell_slab,
                )?;
                let after = read_row_into(
                    &mut r,
                    &map.cols,
                    present2,
                    n_present2,
                    ncols,
                    None,
                    &mut arena,
                    &mut cell_slab,
                )?;
                raw_rows.push((Some(before_img), Some(after)));
            }
        }
        if r.left() == before {
            return Err(bad(
                "rows event stopped consuming bytes with data still left — a row \
                 that reads nothing would repeat for ever, so the frame is \
                 refused as damaged",
            ));
        }
    }
    let arena_bytes = arena.len() + cell_slab.len() * std::mem::size_of::<CellR>();
    let shared = bytes::Bytes::from(arena);
    let slab = std::sync::Arc::new(cell_slab);
    let rows = raw_rows
        .into_iter()
        .map(|(b, a)| {
            (
                b.map(|(o, l)| Tuple::from_slab(shared.clone(), slab.clone(), o, l)),
                a.map(|(o, l)| Tuple::from_slab(shared.clone(), slab.clone(), o, l)),
            )
        })
        .collect();
    Ok(RowsEvent {
        table_id,
        rows,
        arena_bytes,
    })
}

/// Zero-allocation fast check for `BEGIN` QUERY events (1 per transaction).
pub(crate) fn is_begin_query(body: &[u8]) -> bool {
    if body.len() < 13 {
        return false;
    }
    let dblen = body[8] as usize;
    let statuslen = u16::from_le_bytes([body[11], body[12]]) as usize;
    let sql_start = 13usize.saturating_add(statuslen).saturating_add(dblen).saturating_add(1);
    let Some(sql) = body.get(sql_start..) else {
        return false;
    };
    let s = sql.trim_ascii_start();
    s.len() == 5 && s.eq_ignore_ascii_case(b"begin")
}

/// QUERY(2): the statement text — BEGIN frames a transaction, everything
/// else is DDL the caller must react to (cache invalidation / loud refusal).
pub(crate) fn parse_query(body: &[u8]) -> Result<(String, String)> {
    let mut r = R::new(body);
    r.u32le()?; // slave proxy id
    r.u32le()?; // execution time
    let dblen = r.u8()? as usize;
    r.u16le()?; // error code
    let statuslen = r.u16le()? as usize;
    r.take(statuslen)?;
    let db = String::from_utf8_lossy(r.take(dblen)?).into_owned();
    r.u8()?; // NUL
    let sql = String::from_utf8_lossy(r.take(r.left())?).into_owned();
    Ok((db, sql))
}

/// ROTATE(4): the next file the stream continues in.
pub(crate) fn parse_rotate(body: &[u8]) -> Result<(u64, String)> {
    let mut r = R::new(body);
    let pos = r.u64le()?;
    let name = String::from_utf8_lossy(r.take(r.left())?).into_owned();
    Ok((pos, name))
}

/// Turn one decoded ROWS event into the `PgoMessage`s the collapse layer
/// consumes, materialising a `Relation` the first time a table appears.
pub(crate) fn to_messages(
    st: &mut BinlogState,
    kind: u8,
    ev: RowsEvent,
) -> Result<Vec<PgoMessage>> {
    let map = st
        .maps
        .get(&ev.table_id)
        .ok_or_else(|| bad("rows event before its TABLE_MAP"))?
        .clone();
    let qname = format!("{}.{}", map.db, map.table);
    let schema = st
        .schemas
        .get(&qname)
        .ok_or_else(|| bad(&format!("no resolved schema for {qname}")))?
        .clone();
    let rel_id = st.rel_id(&qname);

    let mut out = Vec::with_capacity(ev.rows.len() + 1);
    out.push(PgoMessage::Relation(Relation {
        rel_id,
        namespace: map.db.clone(),
        name: map.table.clone(),
        replica_identity: b'i',
        cols: schema
            .names
            .iter()
            .enumerate()
            .map(|(i, n)| RelationCol {
                key: schema.key.get(i).copied().unwrap_or(false),
                name: n.clone(),
                // Type identity travels with the value text; the MySQL
                // appliers key off the destination's own DDL.
                type_oid: 0,
                type_mod: -1,
            })
            .collect(),
    }));
    let op = row_op(kind)?;
    for (before, after) in ev.rows {
        match op {
            RowOp::Insert => out.push(PgoMessage::Insert {
                rel_id,
                new: after.ok_or_else(|| bad("insert without image"))?,
            }),
            RowOp::Delete => out.push(PgoMessage::Delete {
                rel_id,
                old: OldImage {
                    full: true,
                    tuple: before.ok_or_else(|| bad("delete without image"))?,
                },
            }),
            RowOp::Update => out.push(PgoMessage::Update {
                rel_id,
                old: before.map(|t| OldImage {
                    full: true,
                    tuple: t,
                }),
                new: after.ok_or_else(|| bad("update without after-image"))?,
            }),
        }
    }
    Ok(out)
}

/// Event codes the reader may skip without losing data: heartbeats, GTID
/// bookkeeping (both dialects), the session-context events that only matter
/// to statement-based replay, and MariaDB's informational frame events.
pub(crate) fn skippable(t: u8) -> bool {
    matches!(
        t,
        EV_HEARTBEAT
            | EV_HEARTBEAT_V2
            | 33 | 34 | 35 // MySQL GTID / ANONYMOUS_GTID / PREVIOUS_GTIDS
            // GTID_TAGGED_LOG_EVENT (MySQL 8.3+, `gtid_next='AUTOMATIC:<tag>'`):
            // a GTID marker like 33, no rows. Refused, it wedged the lane on
            // the first tagged transaction, every rerun (P2).
            | 42
            | 3 | 5 | 9    // STOP / INTVAR / APPEND_BLOCK
            | 1            // START_EVENT_V3
            | 13 | 14      // RAND / USER_VAR (statement-based context)
            | 28 | 29      // IGNORABLE / ROWS_QUERY (informational)
            | 36 | 37      // TRANSACTION_CONTEXT / VIEW_CHANGE
            | EV_MA_ANNOTATE_ROWS
            | EV_MA_BINLOG_CHECKPOINT
            | EV_MA_GTID_LIST
            | EV_MA_START_ENCRYPTION
    )
}

/// MySQL v2 (30/31/32) and MariaDB v1 (23/24/25) rows events alike.
pub(crate) fn is_rows(t: u8) -> bool {
    matches!(
        t,
        EV_WRITE_ROWS
            | EV_UPDATE_ROWS
            | EV_DELETE_ROWS
            | EV_WRITE_ROWS_V1
            | EV_UPDATE_ROWS_V1
            | EV_DELETE_ROWS_V1
    )
}

/// MariaDB opens a transaction with a GTID event instead of the `BEGIN`
/// QUERY event MySQL writes — same meaning, different code.
pub(crate) fn is_tx_start(t: u8) -> bool {
    t == EV_MA_GTID
}

/// Every event code that is neither handled above nor safely skippable lands
/// here, and it must be LOUD. Silence is the one thing CDC can never do: an
/// unknown code may carry row changes (MySQL 8's partial JSON updates,
/// MariaDB's compressed rows) or announce that the master itself lost events
/// (INCIDENT) — dropping either diverges the destination without a word.
/// The reader's old catch-all did exactly that for anything it had not been
/// taught, MySQL 8's partial-JSON rows included.
pub(crate) fn unhandled(t: u8) -> Error {
    let hint = match t {
        39 => "partial JSON update rows (MySQL 8) — set binlog_row_value_options=''",
        26 => "INCIDENT: the master reports it LOST events — this stream has a hole",
        165..=171 => "compressed query/rows events (MariaDB) — set log_bin_compress=OFF",
        6 | 8 | 10 | 11 | 12 | 17 | 18 => {
            "LOAD DATA statement-based events — set binlog_format=ROW"
        }
        20..=22 => "pre-GA rows events from a pre-5.1.16 master",
        38 => "XA PREPARE — XA transactions are not decoded yet",
        _ => "unknown event type",
    };
    bad(&format!(
        "log_based: binlog event type {t} not handled ({hint}). Refusing rather \
         than skipping it — a skipped event is silent data loss. Please report \
         this event code."
    ))
}

/// Loud refusal when `PARTIAL_UPDATE_ROWS_EVENT` (39) hits a tracked table:
/// names the table and gives actionable recovery instructions without silent
/// skipping.
pub(crate) fn unhandled_partial_json_table(table: &str) -> Error {
    bad(&format!(
        "log_based: binlog event type 39 not handled (partial JSON update rows on \
         tracked table {table} — this UPDATE on {table} was written while \
         binlog_row_value_options was enabled). Set binlog_row_value_options='', \
         reconnect existing application connections (which keep their old session \
         settings), then Resync all, or Resync each table where Resync all is not \
         available. On a changelog pipeline, a Resync replaces the change history. \
         Refusing rather than skipping it — a skipped event is silent data loss."
    ))
}

pub(crate) const TYPE_QUERY: u8 = EV_QUERY;
pub(crate) const TYPE_XID: u8 = EV_XID;
pub(crate) const TYPE_TABLE_MAP: u8 = EV_TABLE_MAP;
pub(crate) const TYPE_ROTATE: u8 = EV_ROTATE;
pub(crate) const TYPE_FDE: u8 = EV_FORMAT_DESCRIPTION;
pub(crate) const TYPE_HEARTBEAT: u8 = EV_HEARTBEAT;
pub(crate) const TYPE_HEARTBEAT_V2: u8 = EV_HEARTBEAT_V2;
pub(crate) const TYPE_PARTIAL_UPDATE_ROWS: u8 = EV_PARTIAL_UPDATE_ROWS;
pub(crate) const TYPE_TX_PAYLOAD: u8 = EV_TRANSACTION_PAYLOAD;

/// Read `post_header_len[event_type - 1]` from a MySQL binlog v4
/// `FORMAT_DESCRIPTION_EVENT` body (`2B binlog_version + 50B server_version +
/// 4B create_timestamp + 1B event_header_length = offset 57`). Returns `None`
/// for non-v4, truncated, or `event_type == 0`.
pub(crate) fn fde_post_header_len(body: &[u8], event_type: u8) -> Option<u8> {
    if event_type == 0 || body.len() < 57 {
        return None;
    }
    let binlog_version = u16::from_le_bytes([body[0], body[1]]);
    if binlog_version != 4 {
        return None;
    }
    body.get(57 + usize::from(event_type - 1)).copied()
}

/// Extract the 6-byte LE `table_id` from a `PARTIAL_UPDATE_ROWS_EVENT` (39)
/// body whose v2 post-header is 10 bytes (`6B table_id + 2B flags +
/// 2B extra_data_len`). Rejects truncated bodies, invalid `extra_data_len`,
/// and the `0x00ff_ffff` sentinel table-map reset id.
pub(crate) fn partial_update_rows_table_id(body: &[u8]) -> Option<u64> {
    const ROWS_HEADER_LEN_V2: usize = 10;
    if body.len() < ROWS_HEADER_LEN_V2 {
        return None;
    }
    let extra_data_len = u16::from_le_bytes([body[8], body[9]]) as usize;
    if extra_data_len < 2 {
        return None;
    }
    let end = ROWS_HEADER_LEN_V2.checked_add(extra_data_len - 2)?;
    if end > body.len() {
        return None;
    }
    let tid = u64::from_le_bytes([body[0], body[1], body[2], body[3], body[4], body[5], 0, 0]);
    if tid == 0x00ff_ffff {
        return None;
    }
    Some(tid)
}

#[cfg(test)]
mod tests {
    /// P2: the pre-5.0 DECIMAL carries no metadata; the next column's is
    /// read where it is.
    #[test]
    fn legacy_decimal_carries_no_metadata() {
        // table id 6B, flags 2B, db "d", table "t", ncols 2, kinds, meta 2B (VARCHAR's), null bitmap
        let mut body = vec![1, 0, 0, 0, 0, 0, 0, 0];
        body.extend_from_slice(&[
            1, b'd', 0, 1, b't', 0, 2, MT_DECIMAL, MT_VARCHAR, 2, 0x10, 0x00, 0,
        ]);
        let tm = parse_table_map(&body).unwrap();
        assert_eq!(tm.cols[1].meta, 16, "VARCHAR's metadata, not shifted");
    }

    /// P2/T17: a length near usize::MAX is a clean error, not an overflow.
    #[test]
    fn a_huge_take_is_an_error() {
        let mut r = R::new(&[1, 2, 3]);
        r.take(1).unwrap();
        assert!(r.take(usize::MAX).is_err());
    }

    /// P2-10: NEWDECIMAL metadata no server writes (scale past precision,
    /// precision 0) is refused, not an underflow or an empty-value index.
    #[test]
    fn impossible_decimal_metadata_is_refused() {
        assert!(super::decode_decimal(&mut super::R::new(&[0x80]), 2, 5).is_err());
        assert!(super::decode_decimal(&mut super::R::new(&[]), 0, 0).is_err());
        assert!(super::decode_decimal(&mut super::R::new(&[0x80; 40]), 66, 0).is_err());
        assert_eq!(
            super::decode_decimal(&mut super::R::new(&[0x81]), 1, 0).unwrap(),
            b"1"
        );
    }

    /// MASTER M-3 + M-36: stripped BINARY values are re-padded to the
    /// declared length (a CHAR with the same bytes is not), and the legacy
    /// TIMESTAMP encoding is refused with the rebuild hint.
    #[test]
    fn stripped_binary_values_are_right_padded_and_legacy_timestamps_refused() {
        let mut b = vec![15u8];
        b.extend_from_slice(&[0xAA; 14]);
        b.push(0x11);
        let bin = ColDef {
            kind: MT_STRING,
            meta: ((MT_STRING as u16) << 8) | 16, // BINARY(16): real FE, len 16
            nullable: false,
            unsigned: false,
            binary: true,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&b);
        let v = decode_cell(&mut r, &bin).unwrap();
        assert_eq!(v.len(), 16);
        assert_eq!(v[15], 0x00);
        let ch = ColDef {
            binary: false,
            ..bin
        };
        let mut r = R::new(&b);
        assert_eq!(decode_cell(&mut r, &ch).unwrap().len(), 15);

        let legacy = ColDef {
            kind: MT_TIMESTAMP,
            meta: 0,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&[0u8; 8]);
        let e = decode_cell(&mut r, &legacy).unwrap_err().to_string();
        assert!(e.contains("ALTER TABLE ... FORCE"), "{e}");
    }

    /// MASTER M-1: pinned to LIVE-CAPTURED bytes (8.0.46 :3307, 8.4 :3310,
    /// MariaDB 10.6 :3309 — identical on all three): DATE is 0x0A, every
    /// text/blob size is 0xFC, CHAR/BINARY are 0xFE, ENUM/SET ride folded
    /// 0xFE with their real type. The first cut believed the docs and
    /// refused every DATE/ENUM/SET/TEXT table on every drain.
    #[test]
    fn catalog_kinds_pin_the_live_captured_bytes() {
        assert_eq!(catalog_kind("int"), Some((MT_LONG, None)));
        assert_eq!(catalog_kind("INT"), Some((MT_LONG, None)));
        assert_eq!(catalog_kind("bigint"), Some((MT_LONGLONG, None)));
        assert_eq!(catalog_kind("date"), Some((MT_DATE, None))); // 0x0a, never 0x0e
        assert_eq!(catalog_kind("enum"), Some((MT_STRING, Some(MT_ENUM))));
        assert_eq!(catalog_kind("set"), Some((MT_STRING, Some(MT_SET))));
        assert_eq!(catalog_kind("tinytext"), Some((MT_BLOB, None))); // 0xfc all sizes
        assert_eq!(catalog_kind("longtext"), Some((MT_BLOB, None)));
        assert_eq!(catalog_kind("tinyblob"), Some((MT_BLOB, None)));
        assert_eq!(catalog_kind("longblob"), Some((MT_BLOB, None)));
        assert_eq!(catalog_kind("char"), Some((MT_STRING, None)));
        assert_eq!(catalog_kind("binary"), Some((MT_STRING, None)));
        assert_eq!(catalog_kind("varchar"), Some((MT_VARCHAR, None)));
        assert_eq!(catalog_kind("datetime"), Some((MT_DATETIME2, None)));
        assert_eq!(catalog_kind("timestamp"), Some((MT_TIMESTAMP2, None)));
        assert_eq!(catalog_kind("decimal"), Some((MT_NEWDECIMAL, None)));
        assert_eq!(catalog_kind("bit"), Some((MT_BIT, None)));
        assert_eq!(catalog_kind("geometry"), None);
        assert_eq!(catalog_kind("future_type"), None);
    }

    /// MASTER M-2: the folded CHAR/BINARY type byte (captured: CHAR(64)
    /// utf8mb4 arrives as rt=0xEE with len-byte 0x00) unfolds to the real
    /// STRING type and the full 256-byte length; the old `rt >= 0xF1` guard
    /// never unfolded the folded bytes.
    #[test]
    fn folded_string_metadata_unfolds_the_high_length_bits() {
        assert_eq!(string_meta(0xEE00), (MT_STRING, 256));
        assert_eq!(string_meta(0xFE28), (MT_STRING, 40));
        assert_eq!(string_meta((0xF7u16) << 8 | 0x01), (MT_ENUM, 1));
    }

    /// Every case here was first observed as a DIFFERS line on a live server:
    /// the bootstrap wrote one value, a CDC update of the same row wrote
    /// another. The numbers on the left are what the binlog actually carries.
    #[test]
    fn enum_set_bit_and_negative_time_match_the_bulk_load() {
        let labels = Some(std::sync::Arc::new(vec![
            "new".to_string(),
            "paid".to_string(),
            "shipped".to_string(),
        ]));
        // ENUM ships the 1-based index; 'shipped' had been written as "3".
        assert_eq!(render_enum(&labels, 3).unwrap(), b"shipped");
        assert_eq!(render_enum(&labels, 1).unwrap(), b"new");
        // 0 is the invalid-value slot and reads as '' through a SELECT.
        assert_eq!(render_enum(&labels, 0).unwrap(), b"");
        // Past the declared members means the column was ALTERed mid-stream.
        assert!(render_enum(&labels, 4).is_err());
        assert!(render_enum(&None, 2).is_err());

        // SET ships a bitmask; 'read,write' had been written as "3".
        let perms = Some(std::sync::Arc::new(vec![
            "read".to_string(),
            "write".to_string(),
            "admin".to_string(),
        ]));
        assert_eq!(render_set(&perms, 0b011).unwrap(), b"read,write");
        assert_eq!(render_set(&perms, 0b101).unwrap(), b"read,admin");
        assert_eq!(render_set(&perms, 0).unwrap(), b"");
        assert!(render_set(&perms, 0b1000).is_err());
        assert!(render_set(&None, 1).is_err());

        // BIT(8) = 0x05. Rendering the decimal put the ASCII "5" (0x35) where
        // the bootstrap had put the byte 0x05.
        // Metadata is (bits % 8) << 8 | whole bytes: BIT(8) = (0, 1). The
        // value is the BYTE, not a rendering of it — the bulk load writes
        // 0x05, so anything printable here would be a second spelling.
        let bit = ColDef {
            kind: MT_BIT,
            meta: 0x0001,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&[0x05]);
        assert_eq!(decode_cell(&mut r, &bit).unwrap(), vec![0x05]);
        // BIT(12) = (4, 1) — two bytes, not the five the swapped halves asked
        // for. The trailing byte proves the reader stopped where it should.
        let wide = ColDef {
            kind: MT_BIT,
            meta: 0x0401,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&[0x0A, 0xAA, 0x7F]);
        assert_eq!(decode_cell(&mut r, &wide).unwrap(), vec![0x0A, 0xAA]);

        // TIME2 is biased by 0x800000 with negatives stored as the complement;
        // masking the sign away turned -01:00:00 into 1023:00:00.
        let t = ColDef {
            kind: MT_TIME2,
            meta: 0,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let packed: u32 = 0x80_0000 - (1 << 12);
        let b = [(packed >> 16) as u8, (packed >> 8) as u8, packed as u8];
        let mut r = R::new(&b);
        assert_eq!(decode_cell(&mut r, &t).unwrap(), b"-01:00:00");
        let mut r = R::new(&[0x80, 0x10, 0x00]);
        assert_eq!(decode_cell(&mut r, &t).unwrap(), b"01:00:00");
    }
    #[test]
    fn digit_renderers_match_the_fmt_oracle() {
        // fmt_epoch vs the format! it replaced.
        for (secs, micros) in [
            (0i64, 0u32),
            (1, 5),
            (951_827_696, 123_456),
            (-1, 0),
            (2_147_483_647, 999_999),
        ] {
            let days = secs.div_euclid(86_400);
            let rem = secs.rem_euclid(86_400);
            let (y, m, d) = civil_from_days(days);
            let (h, mi, sc) = (rem / 3600, (rem % 3600) / 60, rem % 60);
            let mut want = format!("{y:04}-{m:02}-{d:02} {h:02}:{mi:02}:{sc:02}");
            if micros > 0 {
                want.push_str(&format!(".{micros:06}"));
            }
            want.push_str("+00");
            assert_eq!(fmt_epoch(secs, micros), want.into_bytes(), "secs={secs}");
        }
        // push_frac truncation vs the format! it replaced, all fsp widths.
        for fsp in 1u8..=6 {
            for frac in [0u32, 5, 123_456, 999_999, 500_000] {
                let mut got = Vec::new();
                push_frac(&mut got, frac, fsp);
                let digits = fsp.min(6) as usize;
                let scaled = frac / 10u32.pow(6 - digits as u32);
                let want = format!(".{scaled:0digits$}", digits = digits);
                assert_eq!(got, want.into_bytes(), "fsp={fsp} frac={frac}");
            }
        }
        // push_padded is the {v:0width$} of the decimal middle groups.
        let mut got = Vec::new();
        push_padded(&mut got, 5, 9);
        assert_eq!(got, b"000000005");
        let mut got = Vec::new();
        push_padded(&mut got, 987_654_321, 9);
        assert_eq!(got, b"987654321");
    }

    use super::*;
    use crate::wire::pgoutput::{Cell, Cellv};

    fn hdr(t: u8, body: &[u8], log_pos: u32) -> Vec<u8> {
        let mut e = Vec::new();
        e.extend_from_slice(&1_785_882_720u32.to_le_bytes());
        e.push(t);
        e.extend_from_slice(&1u32.to_le_bytes());
        e.extend_from_slice(&((HEADER_LEN + body.len() + 4) as u32).to_le_bytes());
        e.extend_from_slice(&log_pos.to_le_bytes());
        e.extend_from_slice(&0u16.to_le_bytes());
        e.extend_from_slice(body);
        e.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]); // CRC32 placeholder
        e
    }

    #[test]
    fn header_split_strips_the_checksum_when_negotiated() {
        let e = hdr(EV_XID, &[7u8; 8], 2864);
        let (h, body) = split_event(&e, true).unwrap();
        assert_eq!(h.event_type, EV_XID);
        assert_eq!(h.log_pos, 2864);
        assert_eq!(
            h.event_size as usize,
            e.len(),
            "size counts the trailer (live-verified)"
        );
        assert_eq!(body, &[7u8; 8]);
        // Without checksums the trailer belongs to the body.
        let (_, body) = split_event(&e, false).unwrap();
        assert_eq!(body.len(), 12);
        assert!(split_event(&[0u8; 4], true).is_err());
    }

    #[test]
    fn table_map_parses_names_types_and_nullability() {
        // db="bench", table="t", cols: LONG, VARCHAR(300 bytes), NEWDECIMAL(12,4)
        let mut b = Vec::new();
        b.extend_from_slice(&[0x2a, 0, 0, 0, 0, 0]); // table_id 42 (6B)
        b.extend_from_slice(&[0, 0]); // flags
        b.push(5);
        b.extend_from_slice(b"bench");
        b.push(0);
        b.push(1);
        b.extend_from_slice(b"t");
        b.push(0);
        b.push(3); // ncols
        b.extend_from_slice(&[MT_LONG, MT_VARCHAR, MT_NEWDECIMAL]);
        // meta length: LONG 0 + VARCHAR 2 + NEWDECIMAL 2 = 4 bytes
        b.push(4);
        b.extend_from_slice(&300u16.to_le_bytes()); // VARCHAR meta
        b.extend_from_slice(&[12, 4]); // NEWDECIMAL precision/scale
        b.push(0b0000_0110); // nullable: col1, col2
        let m = parse_table_map(&b).unwrap();
        assert_eq!(
            (m.table_id, m.db.as_str(), m.table.as_str()),
            (42, "bench", "t")
        );
        assert_eq!(m.cols.len(), 3);
        assert_eq!(m.cols[1].kind, MT_VARCHAR);
        assert_eq!(m.cols[1].meta, 300);
        assert_eq!(m.cols[2].meta, (12 << 8) | 4);
        assert_eq!(
            m.cols.iter().map(|c| c.nullable).collect::<Vec<_>>(),
            vec![false, true, true]
        );
    }

    #[test]
    fn decimal_round_trips_both_signs_and_scales() {
        // 1234.5678 at (12,4): int part 8 digits -> 4 bytes, frac 4 -> 2 bytes.
        let mut enc = Vec::new();
        enc.extend_from_slice(&1234u32.to_be_bytes());
        enc.extend_from_slice(&(5678u16).to_be_bytes());
        enc[0] |= 0x80; // positive
        let c = ColDef {
            kind: MT_NEWDECIMAL,
            meta: (12 << 8) | 4,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&enc);
        assert_eq!(decode_cell(&mut r, &c).unwrap(), b"1234.5678");

        // Negative: one's complement of the same payload, sign bit clear.
        let mut neg: Vec<u8> = enc.iter().map(|b| !b).collect();
        neg[0] &= 0x7F;
        let mut r = R::new(&neg);
        let got = decode_cell(&mut r, &c).unwrap();
        assert_eq!(String::from_utf8(got).unwrap(), "-1234.5678");
    }

    #[test]
    fn temporals_render_as_the_appliers_expect() {
        // DATETIME2 fsp=6: 2026-08-05 01:02:03.000004
        let ym = (2026u64 * 13 + 8) << 22;
        let v = ym | (5u64 << 17) | (1u64 << 12) | (2u64 << 6) | 3;
        let packed = v | (1u64 << 39); // sign bit set = non-negative
        let mut enc = vec![
            (packed >> 32) as u8,
            (packed >> 24) as u8,
            (packed >> 16) as u8,
            (packed >> 8) as u8,
            packed as u8,
        ];
        enc.extend_from_slice(&[0, 0, 4]); // 4 micros, 3-byte tail
        let c = ColDef {
            kind: MT_DATETIME2,
            meta: 6,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&enc);
        assert_eq!(
            String::from_utf8(decode_cell(&mut r, &c).unwrap()).unwrap(),
            "2026-08-05 01:02:03.000004"
        );

        // TIMESTAMP2 renders UTC with the +00 suffix rowtext.rs demands.
        let secs: i32 = 1_785_882_723;
        let mut enc = secs.to_be_bytes().to_vec();
        enc.push(0); // fsp=1 tail
        let c = ColDef {
            kind: MT_TIMESTAMP2,
            meta: 1,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&enc);
        let got = String::from_utf8(decode_cell(&mut r, &c).unwrap()).unwrap();
        assert!(got.ends_with("+00"), "{got}");
        assert!(got.starts_with("2026-"), "{got}");

        // DATE
        let c = ColDef {
            kind: MT_DATE,
            meta: 0,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let v: u32 = (2026 << 9) | (8 << 5) | 5;
        let enc = v.to_le_bytes();
        let mut r = R::new(&enc[..3]);
        assert_eq!(decode_cell(&mut r, &c).unwrap(), b"2026-08-05");
    }

    #[test]
    fn ints_honour_signedness_and_widths() {
        let cases: Vec<(ColDef, Vec<u8>, &str)> = vec![
            (
                ColDef {
                    kind: MT_TINY,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                vec![0xFF],
                "-1",
            ),
            (
                ColDef {
                    kind: MT_TINY,
                    meta: 0,
                    nullable: false,
                    unsigned: true,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                vec![0xFF],
                "255",
            ),
            (
                ColDef {
                    kind: MT_INT24,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                vec![0xFF, 0xFF, 0xFF],
                "-1",
            ),
            (
                ColDef {
                    kind: MT_LONG,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                (-42i32).to_le_bytes().to_vec(),
                "-42",
            ),
            (
                ColDef {
                    kind: MT_LONGLONG,
                    meta: 0,
                    nullable: false,
                    unsigned: true,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                u64::MAX.to_le_bytes().to_vec(),
                "18446744073709551615",
            ),
            (
                ColDef {
                    kind: MT_YEAR,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                vec![126],
                "2026",
            ),
        ];
        for (c, bytes, want) in cases {
            let mut r = R::new(&bytes);
            let got = String::from_utf8(decode_cell(&mut r, &c).unwrap()).unwrap();
            assert_eq!(got, want, "type {:#04x}", c.kind);
        }
    }

    #[test]
    fn varchar_prefix_width_follows_the_declared_byte_length() {
        // meta < 256 -> 1-byte prefix
        let c = ColDef {
            kind: MT_VARCHAR,
            meta: 100,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut enc = vec![2u8];
        enc.extend_from_slice(b"hi");
        let mut r = R::new(&enc);
        assert_eq!(decode_cell(&mut r, &c).unwrap(), b"hi");
        // meta >= 256 (utf8mb4 VARCHAR(64) = 256 bytes) -> 2-byte prefix
        let c = ColDef {
            kind: MT_VARCHAR,
            meta: 300,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut enc = 260u16.to_le_bytes().to_vec();
        enc.extend_from_slice(&[b'x'; 260]);
        let mut r = R::new(&enc);
        assert_eq!(decode_cell(&mut r, &c).unwrap().len(), 260);
    }

    #[test]
    fn mariadb_v1_rows_events_decode_without_the_v2_extra_header() {
        // Same body as the v2 case below, minus the 2-byte extra-data header.
        // MariaDB 10.x writes these codes; before this they fell through the
        // reader's catch-all and every change vanished silently.
        let map = TableMap {
            table_id: 42,
            db: "bench".into(),
            table: "t".into(),
            cols: vec![
                ColDef {
                    kind: MT_LONG,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_VARCHAR,
                    meta: 100,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
            ],
            col_names: None,
            raw_charset_tlv: None,
        };
        let head = |b: &mut Vec<u8>| {
            b.extend_from_slice(&[0x2a, 0, 0, 0, 0, 0]); // table id
            b.extend_from_slice(&[0, 0]); // flags — NO extra-data length in v1
            b.push(2); // ncols
        };
        // WRITE_ROWS_V1
        let mut b = Vec::new();
        head(&mut b);
        b.push(0b0000_0011); // present: both
        b.push(0); // no nulls
        b.extend_from_slice(&7i32.to_le_bytes());
        b.push(2);
        b.extend_from_slice(b"hi");
        let ev = parse_rows(&b, EV_WRITE_ROWS_V1, &map).unwrap();
        assert_eq!(ev.table_id, 42);
        let after = ev.rows[0].1.clone().unwrap();
        assert_eq!(after.view(0), Cellv::Text(b"7"));
        assert_eq!(after.view(1), Cellv::Text(b"hi"));
        assert!(ev.rows[0].0.is_none());

        // UPDATE_ROWS_V1 carries both images, so both bitmaps must be read.
        let mut b = Vec::new();
        head(&mut b);
        b.push(0b0000_0011); // present (before)
        b.push(0b0000_0011); // present (after)
        b.push(0); // before nulls
        b.extend_from_slice(&7i32.to_le_bytes());
        b.push(2);
        b.extend_from_slice(b"hi");
        b.push(0); // after nulls
        b.extend_from_slice(&8i32.to_le_bytes());
        b.push(2);
        b.extend_from_slice(b"yo");
        let ev = parse_rows(&b, EV_UPDATE_ROWS_V1, &map).unwrap();
        assert_eq!(ev.rows.len(), 1);
        assert_eq!(ev.rows[0].0.clone().unwrap().view(0), Cellv::Text(b"7"));
        assert_eq!(ev.rows[0].1.clone().unwrap().view(0), Cellv::Text(b"8"));

        // DELETE_ROWS_V1 lands as a before-image only.
        let mut b = Vec::new();
        head(&mut b);
        b.push(0b0000_0011);
        b.push(0);
        b.extend_from_slice(&7i32.to_le_bytes());
        b.push(2);
        b.extend_from_slice(b"hi");
        let ev = parse_rows(&b, EV_DELETE_ROWS_V1, &map).unwrap();
        assert!(ev.rows[0].1.is_none());
        assert_eq!(ev.rows[0].0.clone().unwrap().view(0), Cellv::Text(b"7"));
    }

    #[test]
    fn event_codes_are_classified_not_silently_dropped() {
        // Both dialects' rows events decode.
        for t in [30u8, 31, 32, 23, 24, 25] {
            assert!(is_rows(t), "type {t} must be a rows event");
        }
        // MariaDB frame events are safe to skip; its GTID opens a transaction.
        for t in [
            EV_MA_ANNOTATE_ROWS,
            EV_MA_BINLOG_CHECKPOINT,
            EV_MA_GTID_LIST,
        ] {
            assert!(skippable(t), "type {t} must be skippable");
        }
        assert!(is_tx_start(EV_MA_GTID));
        assert!(!skippable(EV_MA_GTID));
        // MySQL 8.3+ tagged GTID: a marker like 33, no rows (P2).
        assert!(skippable(42), "a tagged GTID event carries no rows");
        // Events that can carry data (or announce loss) are never skippable —
        // the reader refuses on them instead.
        for t in [39u8, 26, 166, 0, 200] {
            assert!(
                !skippable(t) && !is_rows(t),
                "type {t} must reach the refusal"
            );
            assert!(unhandled(t).to_string().contains(&t.to_string()));
        }
    }

    #[test]
    fn rows_event_maps_images_and_absent_columns() {
        let map = TableMap {
            table_id: 42,
            db: "bench".into(),
            table: "t".into(),
            col_names: None,
            raw_charset_tlv: None,
            cols: vec![
                ColDef {
                    kind: MT_LONG,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_VARCHAR,
                    meta: 100,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_LONG,
                    meta: 0,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
            ],
        };
        // WRITE_ROWS: all three present, third NULL.
        let mut b = Vec::new();
        b.extend_from_slice(&[0x2a, 0, 0, 0, 0, 0]);
        b.extend_from_slice(&[0, 0]); // flags
        b.extend_from_slice(&2u16.to_le_bytes()); // extra-data len (self only)
        b.push(3); // ncols
        b.push(0b0000_0111); // present: all
        b.push(0b0000_0100); // nulls: col3
        b.extend_from_slice(&7i32.to_le_bytes());
        b.push(2);
        b.extend_from_slice(b"hi");
        let ev = parse_rows(&b, EV_WRITE_ROWS, &map).unwrap();
        assert_eq!(ev.rows.len(), 1);
        let after = ev.rows[0].1.clone().unwrap();
        assert_eq!(after.view(0), Cellv::Text(b"7"));
        assert_eq!(after.view(1), Cellv::Text(b"hi"));
        assert_eq!(after.view(2), Cellv::Null);

        // A partial image (MINIMAL): column 2 absent -> UnchangedToast.
        let mut b = Vec::new();
        b.extend_from_slice(&[0x2a, 0, 0, 0, 0, 0]);
        b.extend_from_slice(&[0, 0]);
        b.extend_from_slice(&2u16.to_le_bytes());
        b.push(3);
        b.push(0b0000_0101); // present: col1, col3
        b.push(0b0000_0000); // no nulls
        b.extend_from_slice(&7i32.to_le_bytes());
        b.extend_from_slice(&9i32.to_le_bytes());
        let ev = parse_rows(&b, EV_WRITE_ROWS, &map).unwrap();
        let after = ev.rows[0].1.clone().unwrap();
        assert_eq!(
            after.view(1),
            Cellv::UnchangedToast,
            "absent column must not read as NULL"
        );
        assert_eq!(after.view(2), Cellv::Text(b"9"));
    }

    #[test]
    fn messages_carry_a_relation_and_stable_rel_ids() {
        let mut st = BinlogState::default();
        st.maps.insert(
            42,
            TableMap {
                table_id: 42,
                db: "bench".into(),
                table: "t".into(),
                cols: vec![ColDef {
                    kind: MT_LONG,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                }],
                col_names: None,
                raw_charset_tlv: None,
            },
        );
        st.schemas.insert(
            "bench.t".into(),
            TableSchema {
                names: vec!["id".into()],
                kinds: vec![None],
                binaries: vec![false],
                key: vec![true],
                unsigned: vec![false],
                labels: vec![None],
                charsets: vec![ColCharset::RawBytes],
                cols: Vec::new(),
            },
        );
        let ev = RowsEvent {
            table_id: 42,
            rows: vec![(
                None,
                Some(Tuple::from_cells(&[Cell::Text(bytes::Bytes::from_static(
                    b"1",
                ))])),
            )],
            arena_bytes: 1,
        };
        let msgs = to_messages(&mut st, EV_WRITE_ROWS, ev).unwrap();
        match &msgs[0] {
            PgoMessage::Relation(r) => {
                assert_eq!((r.namespace.as_str(), r.name.as_str()), ("bench", "t"));
                assert!(r.cols[0].key);
                assert_eq!(r.cols[0].name, "id");
            }
            other => panic!("expected Relation, got {other:?}"),
        }
        let first_rel = st.rel_id("bench.t");
        assert!(matches!(&msgs[1], PgoMessage::Insert { rel_id, .. } if *rel_id == first_rel));
        // The id is stable across events for the session.
        assert_eq!(st.rel_id("bench.t"), first_rel);
    }

    #[test]
    fn query_and_rotate_parse() {
        let mut b = Vec::new();
        b.extend_from_slice(&1u32.to_le_bytes());
        b.extend_from_slice(&0u32.to_le_bytes());
        b.push(5); // db len
        b.extend_from_slice(&0u16.to_le_bytes()); // error
        b.extend_from_slice(&0u16.to_le_bytes()); // status len
        b.extend_from_slice(b"bench");
        b.push(0);
        b.extend_from_slice(b"BEGIN");
        let (db, sql) = parse_query(&b).unwrap();
        assert_eq!((db.as_str(), sql.as_str()), ("bench", "BEGIN"));

        let mut b = 4u64.to_le_bytes().to_vec();
        b.extend_from_slice(b"binlog.000009");
        let (pos, name) = parse_rotate(&b).unwrap();
        assert_eq!((pos, name.as_str()), (4, "binlog.000009"));
    }

    #[test]
    fn parse_rows_raw_ops_fused_skips_and_null_fallback() {
        let col = |kind, meta, unsigned| ColDef {
            kind,
            meta,
            nullable: true,
            unsigned,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let cols = vec![
            col(MT_LONGLONG, 0, false), // 0: pk (8B)
            col(MT_LONG, 0, false),     // 1: fixed 4B
            col(MT_DOUBLE, 0, false),   // 2: fixed 8B (fuses with col 1 -> Fixed(12)!)
            col(MT_VARCHAR, 100, false),// 3: Var1
        ];
        let plan = std::sync::Arc::new(BinlogRawPlan::new(&cols, &[0]).unwrap());
        assert!(plan.steps_before_pk.is_empty());
        assert_eq!(plan.steps_after_pk, vec![ColSkip::Fixed(12), ColSkip::Var1]);
        assert_eq!(plan.tail_null_mask, 0x0F);

        let build_ev = |kind: u8, payload: &[u8]| -> bytes::Bytes {
            let mut ev = vec![0u8; HEADER_LEN];
            ev[4] = kind;
            ev.extend_from_slice(&1u64.to_le_bytes()[..6]); // table_id
            ev.extend_from_slice(&0u16.to_le_bytes()); // flags
            ev.extend_from_slice(&2u16.to_le_bytes()); // extra len
            ev.push(4); // ncols
            ev.push(0x0F); // present1
            if kind == EV_UPDATE_ROWS {
                ev.push(0x0F); // present2
            }
            ev.extend_from_slice(payload);
            bytes::Bytes::from(ev)
        };

        // UPDATE with two rows: row 1 same PK (10->10, non-null + garbage high bits 0xF0 in nullbm!),
        // row 2 rekey (20->25, col 3 NULL -> nullbm = 0x08).
        let mut p = Vec::new();
        // row 1 before (id=10, all present, high padding bits 0xF0 set)
        p.push(0xF0);
        p.extend_from_slice(&10i64.to_le_bytes());
        p.extend_from_slice(&1i32.to_le_bytes());
        p.extend_from_slice(&1.5f64.to_le_bytes());
        p.push(2);
        p.extend_from_slice(b"ab");
        // row 1 after (id=10)
        p.push(0x00);
        p.extend_from_slice(&10i64.to_le_bytes());
        p.extend_from_slice(&2i32.to_le_bytes());
        p.extend_from_slice(&2.5f64.to_le_bytes());
        p.push(3);
        p.extend_from_slice(b"xyz");
        // row 2 before (id=20, col 3 NULL)
        p.push(0x08);
        p.extend_from_slice(&20i64.to_le_bytes());
        p.extend_from_slice(&3i32.to_le_bytes());
        p.extend_from_slice(&3.5f64.to_le_bytes());
        // row 2 after (id=25, col 3 NULL)
        p.push(0x08);
        p.extend_from_slice(&25i64.to_le_bytes());
        p.extend_from_slice(&4i32.to_le_bytes());
        p.extend_from_slice(&4.5f64.to_le_bytes());

        let ev = build_ev(EV_UPDATE_ROWS, &p);
        let (ops, _) = parse_rows_raw_ops(&ev, HEADER_LEN, ev.len() - HEADER_LEN, EV_UPDATE_ROWS, &plan)
            .unwrap()
            .unwrap();
        assert_eq!(ops.len(), 2);
        assert!(matches!(&ops[0], RawRowOp::UpdateSame(10, t) if t.fast_pk_i64() == Some(10)));
        assert!(matches!(&ops[1], RawRowOp::Rekey { old_pk: 20, new_pk: 25, new_row } if new_row.fast_pk_i64() == Some(25)));

        // DELETE row (id=99)
        let mut dp = vec![0x00u8];
        dp.extend_from_slice(&99i64.to_le_bytes());
        dp.extend_from_slice(&0i32.to_le_bytes());
        dp.extend_from_slice(&0.0f64.to_le_bytes());
        dp.push(0);
        let dev = build_ev(EV_DELETE_ROWS, &dp);
        let (dops, _) = parse_rows_raw_ops(&dev, HEADER_LEN, dev.len() - HEADER_LEN, EV_DELETE_ROWS, &plan)
            .unwrap()
            .unwrap();
        assert!(matches!(dops.as_slice(), [RawRowOp::Delete(99)]));

        // Verify zero-atomic `parse_rows_raw_idx` produces identical PKs & exact body slices.
        let body = &ev[HEADER_LEN..];
        let idx_ops = parse_rows_raw_idx(body, EV_UPDATE_ROWS, &plan)
            .unwrap()
            .unwrap();
        assert_eq!(idx_ops.len(), 2);
        match idx_ops[0] {
            RawRowIdxOp::UpdateSame { pk, off, len, pk_rel } => {
                assert_eq!(pk, 10);
                let slice = &body[off as usize..(off + len) as usize];
                assert_eq!(plan.read_pk_i64(slice, pk_rel), 10);
                let decoded = plan.decode_to_text(slice).unwrap();
                assert_eq!(decoded.get(3), Some(crate::wire::pgoutput::Cellv::Text(b"xyz")));
            }
            other => panic!("expected UpdateSame, got {other:?}"),
        }
        match idx_ops[1] {
            RawRowIdxOp::Rekey { old_pk, new_pk, off, len, pk_rel } => {
                assert_eq!((old_pk, new_pk), (20, 25));
                let slice = &body[off as usize..(off + len) as usize];
                assert_eq!(plan.read_pk_i64(slice, pk_rel), 25);
                let decoded = plan.decode_to_text(slice).unwrap();
                assert_eq!(decoded.get(3), Some(crate::wire::pgoutput::Cellv::Null));
            }
            other => panic!("expected Rekey, got {other:?}"),
        }
        let didx = parse_rows_raw_idx(&dev[HEADER_LEN..], EV_DELETE_ROWS, &plan)
            .unwrap()
            .unwrap();
        assert_eq!(didx, vec![RawRowIdxOp::Delete(99)]);
    }

    #[test]
    fn parse_table_map_extracts_column_name_tlv_and_reorders_schema() {
        let mut body = Vec::new();
        body.extend_from_slice(&[7, 0, 0, 0, 0, 0]);
        body.extend_from_slice(&[0, 0]);
        body.push(3);
        body.extend_from_slice(b"app");
        body.push(0);
        body.push(1);
        body.extend_from_slice(b"t");
        body.push(0);
        body.push(3);
        body.extend_from_slice(&[MT_LONG, MT_VARCHAR, MT_VARCHAR]);
        body.push(4);
        body.extend_from_slice(&[100, 0, 100, 0]);
        body.push(0b0000_0110);
        body.push(1);
        body.push(1);
        body.push(0);
        let mut names_val = Vec::new();
        for name in ["id", "a", "b"] {
            names_val.push(name.len() as u8);
            names_val.extend_from_slice(name.as_bytes());
        }
        body.push(OPT_META_COLUMN_NAME);
        body.push(names_val.len() as u8);
        body.extend_from_slice(&names_val);

        let tm = parse_table_map(&body).unwrap();
        assert_eq!(
            tm.col_names,
            Some(vec!["id".into(), "a".into(), "b".into()])
        );

        let sc = TableSchema {
            names: vec!["id".into(), "b".into(), "a".into()],
            kinds: vec![
                Some((MT_LONG, None)),
                Some((MT_VARCHAR, None)),
                Some((MT_VARCHAR, None)),
            ],
            binaries: vec![false, true, false],
            key: vec![true, false, false],
            unsigned: vec![true, false, false],
            labels: vec![None, None, None],
            charsets: vec![ColCharset::RawBytes, ColCharset::RawBytes, ColCharset::Latin1],
            cols: Vec::new(),
        };
        let reordered = sc.reorder_by_names(tm.col_names.as_ref().unwrap()).unwrap();
        assert_eq!(reordered.names, vec!["id", "a", "b"]);
        assert_eq!(reordered.binaries, vec![false, false, true]);
        assert_eq!(reordered.unsigned, vec![true, false, false]);
        assert_eq!(
            reordered.charsets,
            vec![ColCharset::RawBytes, ColCharset::Latin1, ColCharset::RawBytes]
        );

        let missing = sc.reorder_by_names(&["id".into(), "gone".into(), "b".into()]);
        assert_eq!(missing.unwrap_err(), "gone");
    }

    #[test]
    fn bigint_unsigned_2p63_and_u64_max_decode_positively_for_insert_update_delete() {
        let cols = vec![
            ColDef {
                kind: MT_LONGLONG,
                meta: 0,
                nullable: false,
                binary: false,
                unsigned: true,
                labels: None,
                charset: ColCharset::RawBytes,
            },
            ColDef {
                kind: MT_VARCHAR,
                meta: 100,
                nullable: true,
                binary: false,
                unsigned: false,
                labels: None,
                charset: ColCharset::RawBytes,
            },
        ];
        let map = TableMap {
            table_id: 99,
            db: "app".into(),
            table: "u64_t".into(),
            cols: cols.clone(),
            col_names: None,
            raw_charset_tlv: None,
        };
        let plan = BinlogRawPlan::new(&cols, &[0]).expect("u64 single PK builds U64Checked plan");
        let pack_row = |id: u64, val: &str| -> Vec<u8> {
            let mut r = Vec::new();
            r.push(0x00); // null bitmap (2 cols, none null)
            r.extend_from_slice(&id.to_le_bytes());
            r.push(val.len() as u8);
            r.extend_from_slice(val.as_bytes());
            r
        };
        let wrap_rows = |kind: u8, payload: &[u8]| -> Vec<u8> {
            let mut b = Vec::new();
            b.extend_from_slice(&[99, 0, 0, 0, 0, 0]); // table_id
            b.extend_from_slice(&[0, 0]); // flags
            b.extend_from_slice(&[2, 0]); // extra_data_len = 2 (empty)
            b.push(2); // n_cols = 2
            b.push(0x03); // cols_present1
            if kind == EV_UPDATE_ROWS {
                b.push(0x03); // cols_present2
            }
            b.extend_from_slice(payload);
            b
        };

        let boundary_2p63: u64 = (i64::MAX as u64) + 1; // 9223372036854775808
        let boundary_max: u64 = u64::MAX; // 18446744073709551615

        // 1. INSERT with i64::MAX, 2^63, and u64::MAX: raw i64 fast path MUST return None
        //    (never wrap negative!), and fallback `parse_rows_filtered` MUST decode positive strings.
        let mut ins_payload = Vec::new();
        ins_payload.extend_from_slice(&pack_row(i64::MAX as u64, "i64max"));
        ins_payload.extend_from_slice(&pack_row(boundary_2p63, "two63"));
        ins_payload.extend_from_slice(&pack_row(boundary_max, "u64max"));
        let ins_body = wrap_rows(EV_WRITE_ROWS, &ins_payload);
        assert!(
            parse_rows_raw_idx(&ins_body, EV_WRITE_ROWS, &plan).unwrap().is_none(),
            "U64Checked fast path must fall back when any PK >= 2^63"
        );
        let ins_parsed = parse_rows_filtered(&ins_body, EV_WRITE_ROWS, &map, None).unwrap();
        let ins_ids: Vec<String> = ins_parsed
            .rows
            .iter()
            .map(|(_, after)| match after.as_ref().unwrap().get(0) {
                Some(crate::wire::pgoutput::Cellv::Text(b)) => String::from_utf8(b.to_vec()).unwrap(),
                other => panic!("unexpected cell {other:?}"),
            })
            .collect();
        assert_eq!(
            ins_ids,
            vec!["9223372036854775807", "9223372036854775808", "18446744073709551615"]
        );

        // 2. UPDATE on 2^63 and u64::MAX: both before-image and after-image decode positively.
        let mut upd_payload = Vec::new();
        upd_payload.extend_from_slice(&pack_row(boundary_2p63, "old"));
        upd_payload.extend_from_slice(&pack_row(boundary_2p63, "new"));
        upd_payload.extend_from_slice(&pack_row(boundary_max, "old_m"));
        upd_payload.extend_from_slice(&pack_row(boundary_max, "new_m"));
        let upd_body = wrap_rows(EV_UPDATE_ROWS, &upd_payload);
        assert!(parse_rows_raw_idx(&upd_body, EV_UPDATE_ROWS, &plan).unwrap().is_none());
        let upd_parsed = parse_rows_filtered(&upd_body, EV_UPDATE_ROWS, &map, None).unwrap();
        let upd_pairs: Vec<(String, String)> = upd_parsed
            .rows
            .iter()
            .map(|(before, after)| {
                let b_id = match before.as_ref().unwrap().get(0) {
                    Some(crate::wire::pgoutput::Cellv::Text(b)) => String::from_utf8(b.to_vec()).unwrap(),
                    other => panic!("unexpected before {other:?}"),
                };
                let a_id = match after.as_ref().unwrap().get(0) {
                    Some(crate::wire::pgoutput::Cellv::Text(b)) => String::from_utf8(b.to_vec()).unwrap(),
                    other => panic!("unexpected after {other:?}"),
                };
                (b_id, a_id)
            })
            .collect();
        assert_eq!(
            upd_pairs,
            vec![
                ("9223372036854775808".into(), "9223372036854775808".into()),
                ("18446744073709551615".into(), "18446744073709551615".into()),
            ]
        );

        // 3. DELETE on 2^63 and u64::MAX: before-image decodes positively.
        let mut del_payload = Vec::new();
        del_payload.extend_from_slice(&pack_row(boundary_2p63, "gone1"));
        del_payload.extend_from_slice(&pack_row(boundary_max, "gone2"));
        let del_body = wrap_rows(EV_DELETE_ROWS, &del_payload);
        assert!(parse_rows_raw_idx(&del_body, EV_DELETE_ROWS, &plan).unwrap().is_none());
        let del_parsed = parse_rows_filtered(&del_body, EV_DELETE_ROWS, &map, None).unwrap();
        let del_ids: Vec<String> = del_parsed
            .rows
            .iter()
            .map(|(before, _)| match before.as_ref().unwrap().get(0) {
                Some(crate::wire::pgoutput::Cellv::Text(b)) => String::from_utf8(b.to_vec()).unwrap(),
                other => panic!("unexpected del {other:?}"),
            })
            .collect();
        assert_eq!(
            del_ids,
            vec!["9223372036854775808", "18446744073709551615"]
        );
    }

    #[test]
    fn binlog_raw_plan_returns_none_for_json_column() {
        let cols = vec![
            ColDef {
                kind: MT_LONG,
                meta: 0,
                nullable: false,
                unsigned: false,
                binary: false,
                labels: None,
                charset: ColCharset::RawBytes,
            },
            ColDef {
                kind: MT_JSON,
                meta: 4,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: ColCharset::RawBytes,
            },
        ];
        assert!(BinlogRawPlan::new(&cols, &[0]).is_none());
    }

    #[test]
    fn decode_cell_json_valid_corrupt_and_invalid_meta() {
        // meta = 4: u32 LE length prefix + JSONB_TYPE_LITERAL(true)
        let col4 = ColDef {
            kind: MT_JSON,
            meta: 4,
            nullable: true,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let mut r = R::new(&[2, 0, 0, 0, 0x04, 0x01]);
        assert_eq!(decode_cell(&mut r, &col4).unwrap(), b"true");
        assert_eq!(r.left(), 0);

        // meta = 1: u8 length prefix + empty small object
        let col1 = ColDef { meta: 1, ..col4.clone() };
        let mut r = R::new(&[5, 0x00, 0, 0, 4, 0]);
        assert_eq!(decode_cell(&mut r, &col1).unwrap(), b"{}");
        assert_eq!(r.left(), 0);

        // Corrupt JSON payload (invalid literal byte) must return Err, never NULL/empty
        let mut r = R::new(&[2, 0, 0, 0, 0x04, 0x09]);
        assert!(decode_cell(&mut r, &col4).is_err());

        // Truncated JSON payload must return Err
        let mut r = R::new(&[2, 0, 0, 0, 0x04]);
        assert!(decode_cell(&mut r, &col4).is_err());

        // Invalid JSON length metadata (0 and 5) must return Err
        for bad_meta in [0u16, 5u16] {
            let col_bad = ColDef {
                meta: bad_meta,
                ..col4.clone()
            };
            let mut r = R::new(&[2, 0, 0, 0, 0x04, 0x00]);
            assert!(decode_cell(&mut r, &col_bad).is_err());
        }
    }

    #[test]
    fn partial_update_rows_event_39_is_refused_loudly() {
        assert!(!skippable(39));
        assert!(!is_rows(39));
        let msg = unhandled(39).to_string();
        assert!(msg.contains("partial JSON"), "got: {msg}");
        assert!(msg.contains("binlog_row_value_options"), "got: {msg}");
    }

    #[test]
    fn b335_fde_post_header_len_and_partial_update_rows_table_id() {
        assert_eq!(TYPE_PARTIAL_UPDATE_ROWS, 39);
        assert_eq!(EV_PARTIAL_UPDATE_ROWS, 39);

        // Valid v4 FDE with post_header_len[38] = 10.
        let mut fde = vec![0u8; 57 + 41];
        fde[0..2].copy_from_slice(&4u16.to_le_bytes());
        fde[56] = 19; // header_length
        fde[57 + 38] = 10; // event_type 39
        assert_eq!(fde_post_header_len(&fde, 39), Some(10));
        assert_eq!(fde_post_header_len(&fde, 0), None);
        assert_eq!(fde_post_header_len(&fde, 45), None);
        assert_eq!(fde_post_header_len(&fde[..56], 39), None);

        // Non-v4 FDE rejected.
        let mut fde_v3 = fde.clone();
        fde_v3[0..2].copy_from_slice(&3u16.to_le_bytes());
        assert_eq!(fde_post_header_len(&fde_v3, 39), None);

        // Valid EV39 body with extra_data_len = 2 and table_id = 0x123456.
        let mut body = vec![0x56, 0x34, 0x12, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00];
        assert_eq!(partial_update_rows_table_id(&body), Some(0x123456));

        // Valid EV39 body with extra_data_len = 4 and 2 extra bytes.
        body[8..10].copy_from_slice(&4u16.to_le_bytes());
        assert_eq!(partial_update_rows_table_id(&body), None); // truncated extra data
        body.extend_from_slice(&[0xAA, 0xBB]);
        assert_eq!(partial_update_rows_table_id(&body), Some(0x123456));

        // Invalid extra_data_len < 2.
        body[8..10].copy_from_slice(&1u16.to_le_bytes());
        assert_eq!(partial_update_rows_table_id(&body), None);

        // Truncated < 10 bytes.
        assert_eq!(partial_update_rows_table_id(&body[..9]), None);

        // Sentinel 0x00ff_ffff rejected.
        let sentinel = [0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00];
        assert_eq!(partial_update_rows_table_id(&sentinel), None);

        // Tracked-table refusal names the table and carries exact recovery wording.
        let err = unhandled_partial_json_table("app.orders");
        assert!(matches!(err, Error::Transfer(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("log_based: binlog event type 39 not handled"), "{msg}");
        assert!(msg.contains("partial JSON"), "{msg}");
        assert!(msg.contains("binlog_row_value_options"), "{msg}");
        assert!(msg.contains("app.orders"), "{msg}");
        assert!(msg.contains("was written while binlog_row_value_options was enabled"), "{msg}");
        assert!(msg.contains("reconnect existing application connections"), "{msg}");
        assert!(
            msg.contains("then Resync all, or Resync each table where Resync all is not available"),
            "{msg}"
        );
        assert!(
            msg.contains("On a changelog pipeline, a Resync replaces the change history."),
            "{msg}"
        );
    }

    fn push_lenenc_test(out: &mut Vec<u8>, v: u64) {
        if v < 0xFB {
            out.push(v as u8);
        } else if v <= 0xFFFF {
            out.push(0xFC);
            out.extend_from_slice(&(v as u16).to_le_bytes());
        } else {
            out.push(0xFD);
            let b = (v as u32).to_le_bytes();
            out.extend_from_slice(&b[..3]);
        }
    }

    fn build_mixed_charset_table_map(tlv: &[u8]) -> Vec<u8> {
        // Columns (10 total):
        //   0: INT            (skip)
        //   1: CHAR(4)        (char_ord 0)
        //   2: VARCHAR(10)    (char_ord 1)
        //   3: BINARY(4)      (char_ord 2)
        //   4: VARBINARY(10)  (char_ord 3)
        //   5: BLOB           (char_ord 4)
        //   6: TEXT           (char_ord 5)
        //   7: ENUM           (skip — folded MT_STRING real=MT_ENUM)
        //   8: SET            (skip — folded MT_STRING real=MT_SET)
        //   9: JSON           (skip)
        let mut b = Vec::new();
        b.extend_from_slice(&[55, 0, 0, 0, 0, 0]); // table_id
        b.extend_from_slice(&[0, 0]); // flags
        b.push(3);
        b.extend_from_slice(b"app");
        b.push(0);
        b.push(5);
        b.extend_from_slice(b"mixed");
        b.push(0);
        b.push(10); // ncols
        b.extend_from_slice(&[
            MT_LONG, MT_STRING, MT_VARCHAR, MT_STRING, MT_VAR_STRING, MT_BLOB, MT_BLOB, MT_STRING,
            MT_STRING, MT_JSON,
        ]);
        let mut meta = Vec::new();
        // col 1 CHAR(4): (MT_STRING, 4)
        meta.extend_from_slice(&[MT_STRING, 4]);
        // col 2 VARCHAR(10)
        meta.extend_from_slice(&10u16.to_le_bytes());
        // col 3 BINARY(4): (MT_STRING, 4)
        meta.extend_from_slice(&[MT_STRING, 4]);
        // col 4 VARBINARY(10)
        meta.extend_from_slice(&10u16.to_le_bytes());
        // col 5 BLOB (packlen 2)
        meta.push(2);
        // col 6 TEXT (packlen 2)
        meta.push(2);
        // col 7 ENUM (1-byte)
        meta.extend_from_slice(&[MT_ENUM, 1]);
        // col 8 SET (1-byte)
        meta.extend_from_slice(&[MT_SET, 1]);
        // col 9 JSON (packlen 4)
        meta.push(4);
        b.push(meta.len() as u8);
        b.extend_from_slice(&meta);
        // null bitmap for 10 cols (2 bytes)
        b.extend_from_slice(&[0xFF, 0x03]);
        b.extend_from_slice(tlv);
        b
    }

    #[test]
    fn parse_table_map_tlv2_and_tlv3_mixed_table_and_errors() {
        // TLV 2 (DEFAULT_CHARSET): default = latin1 (8), overrides:
        //   char_ord 2 (BINARY) = 63, char_ord 3 (VARBINARY) = 63,
        //   char_ord 4 (BLOB) = 63, char_ord 5 (TEXT) = utf8mb4 (255).
        let mut v2 = Vec::new();
        push_lenenc_test(&mut v2, 8);
        for (ord, coll) in [(2, 63), (3, 63), (4, 63), (5, 255)] {
            push_lenenc_test(&mut v2, ord);
            push_lenenc_test(&mut v2, coll);
        }
        let mut tlv2 = vec![OPT_META_DEFAULT_CHARSET];
        push_lenenc_test(&mut tlv2, v2.len() as u64);
        tlv2.extend_from_slice(&v2);
        let tm2 = parse_table_map(&build_mixed_charset_table_map(&tlv2)).unwrap();
        assert_eq!(
            decode_table_map_charsets(&tm2.cols, tm2.raw_charset_tlv.as_ref().unwrap(), false)
                .unwrap(),
            vec![
                None,
                Some(8),
                Some(8),
                Some(63),
                Some(63),
                Some(63),
                Some(255),
                None,
                None,
                None,
            ]
        );

        // TLV 3 (COLUMN_CHARSET): all 6 charset slots explicitly listed (simulating
        // mid-stream ALTER TABLE shifting CHAR/VARCHAR from latin1 (8) to utf8mb4 (255)).
        let mut v3 = Vec::new();
        for coll in [255u64, 255, 63, 63, 63, 8] {
            push_lenenc_test(&mut v3, coll);
        }
        let mut tlv3 = vec![OPT_META_COLUMN_CHARSET];
        push_lenenc_test(&mut tlv3, v3.len() as u64);
        tlv3.extend_from_slice(&v3);
        let tm3 = parse_table_map(&build_mixed_charset_table_map(&tlv3)).unwrap();
        assert_eq!(
            decode_table_map_charsets(&tm3.cols, tm3.raw_charset_tlv.as_ref().unwrap(), false)
                .unwrap(),
            vec![
                None,
                Some(255),
                Some(255),
                Some(63),
                Some(63),
                Some(63),
                Some(8),
                None,
                None,
                None,
            ]
        );

        // Malformed TLV 2: char_ord 6 out of range (only 6 char cols: 0..=5).
        // `parse_table_map` itself stays infallible so untracked tables never abort;
        // `decode_table_map_charsets` rejects the malformed payload for tracked tables.
        let mut bad_v2 = Vec::new();
        push_lenenc_test(&mut bad_v2, 8);
        push_lenenc_test(&mut bad_v2, 6);
        push_lenenc_test(&mut bad_v2, 255);
        let mut bad_tlv2 = vec![OPT_META_DEFAULT_CHARSET];
        push_lenenc_test(&mut bad_tlv2, bad_v2.len() as u64);
        bad_tlv2.extend_from_slice(&bad_v2);
        let bad_tm2 = parse_table_map(&build_mixed_charset_table_map(&bad_tlv2)).unwrap();
        assert!(decode_table_map_charsets(
            &bad_tm2.cols,
            bad_tm2.raw_charset_tlv.as_ref().unwrap(),
            false
        )
        .is_err());

        // Malformed TLV 3: trailing 7th collation ID.
        let mut bad_v3 = v3.clone();
        push_lenenc_test(&mut bad_v3, 8);
        let mut bad_tlv3 = vec![OPT_META_COLUMN_CHARSET];
        push_lenenc_test(&mut bad_tlv3, bad_v3.len() as u64);
        bad_tlv3.extend_from_slice(&bad_v3);
        let bad_tm3 = parse_table_map(&build_mixed_charset_table_map(&bad_tlv3)).unwrap();
        assert!(decode_table_map_charsets(
            &bad_tm3.cols,
            bad_tm3.raw_charset_tlv.as_ref().unwrap(),
            false
        )
        .is_err());
    }

    #[test]
    fn parse_table_map_mariadb_geometry_and_compressed_tlv() {
        // MariaDB table: (g GEOMETRY, a TEXT, b TEXT, c TEXT)
        let build_geom_tm = |tlv: &[u8]| -> Vec<u8> {
            let mut b = vec![77, 0, 0, 0, 0, 0, 0, 0];
            b.extend_from_slice(&[
                3, b'a', b'p', b'p', 0,
                4, b'g', b'e', b'o', b'm', 0,
                4,
                MT_GEOMETRY, MT_BLOB, MT_BLOB, MT_BLOB,
                4, 4, 2, 2, 2,
                0x0F,
            ]);
            b.extend_from_slice(tlv);
            b
        };
        // MINIMAL TLV 2: default=latin1 (8), char_ord 0 (GEOMETRY)=binary (63).
        let mut v2 = Vec::new();
        for n in [8u64, 0, 63] {
            push_lenenc_test(&mut v2, n);
        }
        let mut tlv2 = vec![OPT_META_DEFAULT_CHARSET];
        push_lenenc_test(&mut tlv2, v2.len() as u64);
        tlv2.extend_from_slice(&v2);
        let tm2 = parse_table_map(&build_geom_tm(&tlv2)).unwrap();
        assert_eq!(
            decode_table_map_charsets(&tm2.cols, tm2.raw_charset_tlv.as_ref().unwrap(), true)
                .unwrap(),
            vec![Some(63), Some(8), Some(8), Some(8)]
        );
        // Without is_mariadb=true, slot 0 would shift onto `a` (wrong!).
        assert_eq!(
            decode_table_map_charsets(&tm2.cols, tm2.raw_charset_tlv.as_ref().unwrap(), false)
                .unwrap(),
            vec![None, Some(63), Some(8), Some(8)]
        );

        // FULL TLV 3: [63, 8, 8, 8].
        let mut v3 = Vec::new();
        for coll in [63u64, 8, 8, 8] {
            push_lenenc_test(&mut v3, coll);
        }
        let mut tlv3 = vec![OPT_META_COLUMN_CHARSET];
        push_lenenc_test(&mut tlv3, v3.len() as u64);
        tlv3.extend_from_slice(&v3);
        let tm3 = parse_table_map(&build_geom_tm(&tlv3)).unwrap();
        assert_eq!(
            decode_table_map_charsets(&tm3.cols, tm3.raw_charset_tlv.as_ref().unwrap(), true)
                .unwrap(),
            vec![Some(63), Some(8), Some(8), Some(8)]
        );
        assert!(decode_table_map_charsets(
            &tm3.cols,
            tm3.raw_charset_tlv.as_ref().unwrap(),
            false
        )
        .is_err());

        // MariaDB table: (id INT, cb BLOB COMPRESSED, cv VARCHAR(40) COMPRESSED, t TEXT)
        let build_comp_tm = |tlv: &[u8]| -> Vec<u8> {
            let mut b = vec![78, 0, 0, 0, 0, 0, 0, 0];
            b.extend_from_slice(&[
                3, b'a', b'p', b'p', 0,
                4, b'c', b'o', b'm', b'p', 0,
                4,
                MT_LONG, MT_BLOB_COMPRESSED, MT_VARCHAR_COMPRESSED, MT_BLOB,
                4, 2, 40, 0, 2,
                0x0E,
            ]);
            b.extend_from_slice(tlv);
            b
        };
        let mut cv2 = Vec::new();
        for n in [8u64, 0, 63, 1, 255] {
            push_lenenc_test(&mut cv2, n);
        }
        let mut ctlv2 = vec![OPT_META_DEFAULT_CHARSET];
        push_lenenc_test(&mut ctlv2, cv2.len() as u64);
        ctlv2.extend_from_slice(&cv2);
        let ctm2 = parse_table_map(&build_comp_tm(&ctlv2)).unwrap();
        assert_eq!(ctm2.cols[1].meta, 2);
        assert_eq!(ctm2.cols[2].meta, 40);
        assert_eq!(ctm2.cols[3].meta, 2);
        assert_eq!(
            decode_table_map_charsets(&ctm2.cols, ctm2.raw_charset_tlv.as_ref().unwrap(), true)
                .unwrap(),
            vec![None, Some(63), Some(255), Some(8)]
        );

        let mut cv3 = Vec::new();
        for coll in [63u64, 255, 8] {
            push_lenenc_test(&mut cv3, coll);
        }
        let mut ctlv3 = vec![OPT_META_COLUMN_CHARSET];
        push_lenenc_test(&mut ctlv3, cv3.len() as u64);
        ctlv3.extend_from_slice(&cv3);
        let ctm3 = parse_table_map(&build_comp_tm(&ctlv3)).unwrap();
        assert_eq!(
            decode_table_map_charsets(&ctm3.cols, ctm3.raw_charset_tlv.as_ref().unwrap(), true)
                .unwrap(),
            vec![None, Some(63), Some(255), Some(8)]
        );
    }

    #[test]
    fn blob_vs_text_latin1_pk_enum_set_and_raw_plan_charset_rules() {
        // MT_BLOB disambiguation: BLOB untouched, TEXT transcoded latin1 -> UTF-8.
        let blob_col = ColDef {
            kind: MT_BLOB,
            meta: 2,
            nullable: true,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let text_col = ColDef {
            charset: ColCharset::Latin1,
            ..blob_col.clone()
        };
        let mut r = R::new(&[3, 0, 0x80, 0xFF, 0xE9]);
        assert_eq!(decode_cell(&mut r, &blob_col).unwrap(), vec![0x80, 0xFF, 0xE9]);
        let mut r = R::new(&[3, 0, 0x80, 0x81, 0xE9]);
        assert_eq!(
            decode_cell(&mut r, &text_col).unwrap(),
            "€\u{0081}é".as_bytes()
        );

        // latin1 PK UPDATE_ROWS + DELETE_ROWS decode both before/after images to canonical UTF-8,
        // and latin1 ENUM/SET decode via UTF-8 catalog labels without byte transcoding.
        let enum_labels = std::sync::Arc::new(vec!["café".to_string(), "€uro".to_string()]);
        let set_labels = std::sync::Arc::new(vec!["é".to_string(), "€".to_string()]);
        let cols = vec![
            ColDef {
                kind: MT_VARCHAR,
                meta: 32,
                nullable: false,
                unsigned: false,
                binary: false,
                labels: None,
                charset: ColCharset::Latin1,
            },
            ColDef {
                kind: MT_STRING,
                meta: ((MT_ENUM as u16) << 8) | 1,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: Some(enum_labels),
                charset: ColCharset::RawBytes,
            },
            ColDef {
                kind: MT_STRING,
                meta: ((MT_SET as u16) << 8) | 1,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: Some(set_labels),
                charset: ColCharset::RawBytes,
            },
        ];
        let map = TableMap {
            table_id: 11,
            db: "app".into(),
            table: "lat".into(),
            cols: cols.clone(),
            col_names: None,
            raw_charset_tlv: None,
        };
        let mut upd = Vec::new();
        upd.extend_from_slice(&[11, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
        upd.push(3);
        upd.push(0x07);
        upd.push(0x07);
        // before: pk="café" (0xE9), e=1 ("café"), s=0b11 ("é,€")
        upd.push(0x00);
        upd.extend_from_slice(&[4, b'c', b'a', b'f', 0xE9, 1, 0x03]);
        // after: pk="€uro" (0x80), e=2 ("€uro"), s=0b10 ("€")
        upd.push(0x00);
        upd.extend_from_slice(&[4, 0x80, b'u', b'r', b'o', 2, 0x02]);
        let ev = parse_rows(&upd, EV_UPDATE_ROWS, &map).unwrap();
        let before = ev.rows[0].0.as_ref().unwrap();
        let after = ev.rows[0].1.as_ref().unwrap();
        assert_eq!(before.view(0), Cellv::Text("café".as_bytes()));
        assert_eq!(before.view(1), Cellv::Text("café".as_bytes()));
        assert_eq!(before.view(2), Cellv::Text("é,€".as_bytes()));
        assert_eq!(after.view(0), Cellv::Text("€uro".as_bytes()));
        assert_eq!(after.view(1), Cellv::Text("€uro".as_bytes()));
        assert_eq!(after.view(2), Cellv::Text("€".as_bytes()));

        let mut del = Vec::new();
        del.extend_from_slice(&[11, 0, 0, 0, 0, 0, 0, 0, 2, 0]);
        del.push(3);
        del.push(0x07);
        del.push(0x00);
        del.extend_from_slice(&[4, 0x80, b'u', b'r', b'o', 2, 0x02]);
        let dev = parse_rows(&del, EV_DELETE_ROWS, &map).unwrap();
        assert_eq!(
            dev.rows[0].0.as_ref().unwrap().view(0),
            Cellv::Text("€uro".as_bytes())
        );

        // Ascii and Utf8 preserve 0.75.21 raw byte passthrough (never halt the stream).
        let ascii_col = ColDef {
            kind: MT_VARCHAR,
            meta: 32,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::Ascii,
        };
        let mut r = R::new(&[2, b'a', 0x80]);
        assert_eq!(decode_cell(&mut r, &ascii_col).unwrap(), vec![b'a', 0x80]);

        let utf8_col = ColDef {
            charset: ColCharset::Utf8,
            ..ascii_col.clone()
        };
        let mut r = R::new(&[2, 0xFF, 0xFE]);
        assert_eq!(decode_cell(&mut r, &utf8_col).unwrap(), vec![0xFF, 0xFE]);

        // BinlogRawPlan::new rejects ONLY Latin1; Ascii (including CHAR(36) UUID),
        // Utf8, and RawBytes stay on the fast path.
        let pk_col = ColDef {
            kind: MT_LONG,
            meta: 0,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::RawBytes,
        };
        let char36_ascii = ColDef {
            kind: MT_STRING,
            meta: ((MT_STRING as u16) << 8) | 36,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: ColCharset::Ascii,
        };
        assert!(BinlogRawPlan::new(&[pk_col.clone(), text_col], &[0]).is_none());
        assert!(BinlogRawPlan::new(&[pk_col.clone(), ascii_col], &[0]).is_some());
        assert!(BinlogRawPlan::new(&[pk_col.clone(), char36_ascii], &[0]).is_some());
        assert!(BinlogRawPlan::new(&[pk_col.clone(), utf8_col], &[0]).is_some());
        assert!(BinlogRawPlan::new(&[pk_col, blob_col], &[0]).is_some());
    }
}
