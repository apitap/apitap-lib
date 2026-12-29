//! Postgres binary COPY → Parquet (SNAPPY), for the BigQuery lane.
//!
//! Why this exists: the CSV lane renders every value to text in Postgres,
//! re-escapes it here, and gzips ~monomorphic text; BigQuery then re-parses
//! it. Parquet skips all three: values arrive BINARY from `COPY (FORMAT
//! binary)`, land in typed column chunks (SNAPPY compresses at several
//! hundred MB/s/core vs gzip's ~100), and BigQuery ingests Parquet on its
//! fastest path. No `arrow` dependency — the `parquet` crate's low-level
//! column writer is driven directly.
//!
//! Framing is a bounds-first two-pass: walk one tuple's length prefixes to
//! prove it is complete, THEN decode fields into the builders — so a tuple
//! split across chunk boundaries never needs columnar rollback. (The CH
//! RowBinary transcoder keeps its tuned single-pass; this module shares its
//! epoch constants and exact NUMERIC decoder instead of its emit loop.)

use crate::error::{Error, Result};
use crate::plan::Delivered;
use crate::sink::PipeResidency;
use crate::wire::pgcopy::{numeric_to_scaled_i128, PG_EPOCH_DAYS, PG_EPOCH_MICROS};
use crate::wire::pqfast::{
    eq_bytes_fast, finish_direct_parquet_file, stats_bool, stats_bytes, stats_f32, stats_f64,
    stats_fixed, stats_i32, stats_i64, BoolCol, ByteDict, DictIds, FastPageScratch, FixedDecCol,
    PlainBytes, PrimCol32, PrimCol64, HEADROOM,
};
use bytes::Bytes;
use parquet::basic::{
    Compression, Encoding, LogicalType, Repetition, TimeUnit, Type as PhysicalType,
};
use parquet::column::writer::ColumnWriterImpl;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType,
    FloatType, Int32Type, Int64Type,
};
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::{ColumnPath, SchemaDescPtr, SchemaDescriptor, Type};
use std::io::Write;
use std::sync::{Arc, Mutex};

/// Encoded bytes a parquet loader holds before shipping a part / resumable
/// chunk. S3 keeps its `>= MIN_PART` assert; GCS and BigQuery assert the
/// `UPLOAD_ALIGN` multiple. One symbol, so a loader cannot charge one price
/// and drain at another.
pub(crate) const SEND_THRESHOLD: usize = 8 << 20;
/// The frame buffer `push` starts with and drains above; one chunk of consumed
/// COPY prefix is dead weight between calls, not part of the resident builders.
pub(crate) const FRAME_BUF: usize = 1 << 20;
/// One open data page + dictionary page. parquet-rs's defaults are 1 MiB each,
/// and the writer properties here do not override them.
pub(crate) const PAGE_TRANSIENT: usize = 2 << 20;
/// Builders during one row group (≤ 1 rg + one row) plus compressed pages
/// landing in `out` before the part ships (≤ 1 rg), priced with E1's measured
/// margin: at 2 the fitted (2 MiB, rg4, 2 pipes) plan peaked 134 MB in a
/// 128 MB cage (model 126), so a capped tier got a pipe the row group's own
/// transient could not afford. 3 sends the 128 MiB cell to its measured-safe
/// one-pipe plan (75 MB peak). E1's failure text names this knob: raise it and
/// re-derive T2/T3.
pub(crate) const PER_ROW_GROUP: u64 = 3;
/// `push` copies the input into `buf` while the worker's own `Vec<u8>` argument
/// stays alive until `send` returns.
pub(crate) const LOADER_CHUNKS: u64 = 2;

/// A row-group size the planner can choose. There is no integer constructor:
/// every value is a rung the planner priced, or the CDC window size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowGroup {
    Mib24,
    Mib8,
    Mib4,
    #[cfg(test)]
    Test(usize),
}

impl RowGroup {
    /// Top rung = 0.56.0's ROW_GROUP_BYTES. 8 MiB lets 4 pipes fit 256 MiB/2
    /// cores and 2 merge pipes fit 256 MiB/0.5 CPU. 4 MiB (floor) lets 2 pipes
    /// fit 128 MiB (2×43+40 = 126). Below 4 MiB, per-row-group metadata and
    /// page count start to cost readers.
    pub(crate) const LADDER: [RowGroup; 3] = [RowGroup::Mib24, RowGroup::Mib8, RowGroup::Mib4];

    pub(crate) const fn bytes(self) -> usize {
        match self {
            Self::Mib24 => 24 << 20,
            Self::Mib8 => 8 << 20,
            Self::Mib4 => 4 << 20,
            #[cfg(test)]
            Self::Test(n) => n,
        }
    }

    pub(crate) const fn wire_cap_bytes(self) -> usize {
        match self {
            Self::Mib24 => 24 << 20,
            Self::Mib8 => 20 << 20,
            Self::Mib4 => 8 << 20,
            #[cfg(test)]
            Self::Test(n) => n,
        }
    }

    pub(crate) const fn max_rows(self) -> usize {
        match self {
            Self::Mib24 => 1 << 20,
            Self::Mib8 => 1 << 19,
            Self::Mib4 => 1 << 18,
            #[cfg(test)]
            Self::Test(_) => usize::MAX,
        }
    }

    /// CDC window files are bounded by the drain's byte budget, not by pipes.
    pub(crate) const fn cdc_window() -> Self {
        Self::Mib24
    }
}

/// The only spelling of a parquet lane's per-pipe residency: the 8 MiB part
/// buffer, a 1 MiB frame buffer and a 2 MiB page — plus one more part buffer
/// and page for an Iceberg merge's companion key file.
pub(crate) fn parquet_residency(key_companion: bool) -> PipeResidency {
    let companion = if key_companion {
        SEND_THRESHOLD + PAGE_TRANSIENT
    } else {
        0
    };
    PipeResidency {
        fixed: (SEND_THRESHOLD + FRAME_BUF + PAGE_TRANSIENT + companion) as u64,
        per_row_group: PER_ROW_GROUP,
        chunks: LOADER_CHUNKS,
    }
}

/// Merge-key type gate, written once. `new_ext` and the Iceberg CDC delete
/// file both ask here, so the two spellings cannot drift.
/// Allows exact integers, whole-number decimals (`scale == 0`, `1 <= p <= 38`,
/// e.g. MySQL `BIGINT UNSIGNED` delivered as `decimal(20, 0)`), UUID, and text.
pub(crate) fn merge_key_ok(d: &Delivered) -> Result<()> {
    match d {
        Delivered::Int { .. }
        | Delivered::Decimal { p: 1..=38, s: 0 }
        | Delivered::Uuid
        | Delivered::Text => Ok(()),
        other => Err(Error::InvalidInput(format!(
            "merge key column has type {other:?} — supported merge \
             key types on this destination: integer, decimal(p,0), text, uuid"
        ))),
    }
}

/// Postgres binary-COPY udts this lane can decode. Everything else must be
/// cast in a source view — better a loud, early error than a garbled column.
/// Column-level go/no-go for the parquet lane: the udt must have a known
/// binary layout AND numerics must carry an exact ≤38-digit declaration
/// (unconstrained NUMERIC rides as Float64 whose PG bytes are digit groups,
/// and >38 digits exceed i128 — both fall back to the text lane).
pub(crate) fn parquet_col_ok(engine: &str, udt: &str, precision: Option<i32>) -> bool {
    if !parquet_decodable(engine, udt) {
        return false;
    }
    !matches!(udt, "numeric" | "decimal") || matches!(precision, Some(p) if (1..=38).contains(&p))
}

/// Explain why [`parquet_col_ok`] rejected a column, returning `None` when
/// the column is accepted. Error-message helper only — never alters gating.
pub(crate) fn parquet_col_limit(
    dest: &str,
    engine: &str,
    udt: &str,
    precision: Option<i32>,
) -> Option<String> {
    if parquet_col_ok(engine, udt, precision) {
        return None;
    }
    let msg = if !parquet_decodable(engine, udt) {
        if dest == "BigQuery" {
            format!("{udt} is not supported on BigQuery")
        } else {
            format!("{udt} is not supported on {dest} Parquet")
        }
    } else if precision.is_none() {
        if dest == "BigQuery" {
            "BigQuery requires explicit DECIMAL/NUMERIC precision up to 38 digits (unconstrained is rejected)".to_string()
        } else {
            format!(
                "{dest} Parquet requires explicit DECIMAL/NUMERIC precision up to 38 digits (unconstrained is rejected)"
            )
        }
    } else if dest == "BigQuery" {
        "BigQuery DECIMAL/NUMERIC precision is up to 38 digits".to_string()
    } else {
        format!("{dest} Parquet DECIMAL/NUMERIC precision is up to 38 digits")
    };
    Some(msg)
}

/// Validate all columns of `plan` for a Parquet-only destination, reporting
/// every rejected column at once with its source type and destination limit.
pub(crate) fn validate_parquet_cols(
    dest: &str,
    plan: &crate::plan::TablePlan,
    extra_hint: &str,
) -> Result<()> {
    let mut rejected = Vec::new();
    for c in &plan.cols {
        if let Some(limit) = parquet_col_limit(dest, plan.engine, &c.udt, c.precision) {
            rejected.push(crate::plan::RejectedCol::cast(
                c.name.clone(),
                c.source_type_display(),
                limit,
            ));
        }
    }
    if !rejected.is_empty() {
        let prefix = format!("{dest}: ");
        return Err(Error::InvalidInput(format!(
            "{prefix}{}",
            crate::plan::format_wire_rejection(&rejected, prefix.chars().count(), extra_hint)
        )));
    }
    Ok(())
}

/// Whether a column of `udt`, read from an `engine` source, decodes exactly
/// from the typed binary stream. The MySQL spellings below are MySQL's
/// DATA_TYPE vocabulary and mean nothing else: a Postgres `time` (time_send's
/// int64 micros) or `"char"` (one raw byte) matched them and landed as raw
/// bytes in a STRING column (deep review 2, N18). A non-MySQL source is
/// judged by the Postgres names alone.
pub(crate) fn parquet_decodable(engine: &str, udt: &str) -> bool {
    let pg = matches!(
        udt,
        "int2"
            | "int4"
            | "int8"
            | "float4"
            | "float8"
            | "numeric"
            | "bool"
            | "date"
            | "timestamp"
            | "timestamptz"
            | "uuid"
            | "json"
            | "jsonb"
            | "text"
            | "varchar"
            | "bpchar"
            | "name"
            | "bytea"
    );
    pg || (engine == "mysql"
        && matches!(
            udt,
            // MySQL DATA_TYPE vocabulary — the delivered types are the same
            // standard set (the MySQL reader encodes typed PgCopyBinary / direct
            // Parquet BYTE_ARRAY for binary/blob/bit); only the udt SPELLINGS differ.
            "tinyint"
                | "smallint"
                | "mediumint"
                | "int"
                | "bigint"
                | "float"
                | "double"
                | "decimal"
                | "datetime"
                | "char"
                | "tinytext"
                | "mediumtext"
                | "longtext"
                | "enum"
                | "set"
                | "year"
                | "time"
                | "binary"
                | "varbinary"
                | "tinyblob"
                | "blob"
                | "mediumblob"
                | "longblob"
                | "bit"
        ))
}

// ============================================================================
// Column builders
// ============================================================================

/// Decimal(P,S) after the one clamp every spelling shares (parquet field,
/// builder, Iceberg type): P outside 1..=38 (0 = unconstrained) rides as 38,
/// S never exceeds P. A value scaled to another exponent than the declared
/// scale reads wrong, so nobody clamps on their own.
pub(crate) fn decimal_ps(p: u16, s: u16) -> (u32, u32) {
    let precision = if p == 0 || p > 38 { 38 } else { p as u32 };
    (precision, (s as u32).min(precision))
}

/// Which lane a parquet file is for; it decides two layout facts, each in
/// one function:
/// - decimals ([`dec_phys`]): `Iceberg` writes the Iceberg spec's Parquet
///   mapping (INT32 for P ≤ 9, INT64 for P ≤ 18, else FIXED of the minimum
///   bytes for P); 0.68.0 wrote FIXED(16) for every P (QA D2: off-spec for
///   strict readers, 2× the bytes of an int64 at decimal(18,4)). `Plain`
///   (s3://, gs://, BigQuery parquet, to_parquet) keeps FIXED(16): an
///   existing dataset of plain parquet files must not get mixed physical
///   types for one column (round I ruling 5). The footer bootstrap reads
///   every layout.
/// - encodings ([`ParquetLane::delta_ok`]): a column without a dictionary
///   may be DELTA_BINARY_PACKED on the Iceberg lane only; plain parquet
///   datasets get dictionary-or-PLAIN, which every parquet reader handles
///   (round I ruling, E2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ParquetLane {
    Iceberg,
    Plain,
}

impl ParquetLane {
    /// Whether this lane may write DELTA_BINARY_PACKED pages.
    pub(crate) const fn delta_ok(self) -> bool {
        matches!(self, ParquetLane::Iceberg)
    }
}

/// How decimal(P,_) is stored under `layout` — the one function the field
/// schema, the builder and the delete-file schema all ask.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DecPhys {
    Int32,
    Int64,
    Fixed(usize),
}

pub(crate) const fn dec_phys(precision: u32, layout: ParquetLane) -> DecPhys {
    if matches!(layout, ParquetLane::Plain) {
        DecPhys::Fixed(16)
    } else if precision <= 9 {
        DecPhys::Int32
    } else if precision <= 18 {
        DecPhys::Int64
    } else {
        // Smallest n with 10^P ≤ 2^(8n−1): every P-digit value and its
        // negation fit n signed bytes. P = 38 → 16.
        let ten = 10u128.pow(precision);
        let mut n = 1usize;
        while (1u128 << (8 * n - 1)) < ten {
            n += 1;
        }
        DecPhys::Fixed(n)
    }
}

/// Bytes handed to the fallback column writer per `write_batch` call (used only when
/// `DictMode::Always` or `int_encoding=delta` is active).
const WRITE_BATCH: usize = 8192;
const FIXED_BATCH: usize = 256;

/// Per-value resident overhead constant for variable-width columns (`u32` length prefix
/// in `PlainBytes`), kept under `Arena::PER_VALUE` for the row-group bound test oracle.
struct Arena;

impl Arena {
    const PER_VALUE: usize = PlainBytes::PER_VALUE;
}

const HEX2: [[u8; 2]; 256] = {
    const DIG: [u8; 16] = *b"0123456789abcdef";
    let mut t = [[0u8; 2]; 256];
    let mut i = 0usize;
    while i < 256 {
        t[i] = [DIG[i >> 4], DIG[i & 0x0F]];
        i += 1;
    }
    t
};

#[inline(always)]
fn format_uuid_36(b: &[u8; 16]) -> [u8; 36] {
    let mut s = [0u8; 36];
    s[0..2].copy_from_slice(&HEX2[b[0] as usize]);
    s[2..4].copy_from_slice(&HEX2[b[1] as usize]);
    s[4..6].copy_from_slice(&HEX2[b[2] as usize]);
    s[6..8].copy_from_slice(&HEX2[b[3] as usize]);
    s[8] = b'-';
    s[9..11].copy_from_slice(&HEX2[b[4] as usize]);
    s[11..13].copy_from_slice(&HEX2[b[5] as usize]);
    s[13] = b'-';
    s[14..16].copy_from_slice(&HEX2[b[6] as usize]);
    s[16..18].copy_from_slice(&HEX2[b[7] as usize]);
    s[18] = b'-';
    s[19..21].copy_from_slice(&HEX2[b[8] as usize]);
    s[21..23].copy_from_slice(&HEX2[b[9] as usize]);
    s[23] = b'-';
    s[24..26].copy_from_slice(&HEX2[b[10] as usize]);
    s[26..28].copy_from_slice(&HEX2[b[11] as usize]);
    s[28..30].copy_from_slice(&HEX2[b[12] as usize]);
    s[30..32].copy_from_slice(&HEX2[b[13] as usize]);
    s[32..34].copy_from_slice(&HEX2[b[14] as usize]);
    s[34..36].copy_from_slice(&HEX2[b[15] as usize]);
    s
}

const POW10_U64: [u64; 19] = {
    let mut t = [1u64; 19];
    let mut i = 1usize;
    while i < 19 {
        t[i] = t[i - 1] * 10;
        i += 1;
    }
    t
};

/// Fast 64-bit PG binary NUMERIC decoder for `P <= 18` (`ndigits <= 4`, `dscale == scale`),
/// falling back to [`numeric_to_scaled_i128`] + `i64::try_from` on any wider or rescaled shape.
#[inline(always)]
fn pg_numeric_to_scaled_i64_fast(f: &[u8], scale: u32) -> Result<i64> {
    if let Some(hdr) = f.get(..8) {
        let hdr = u64::from_be_bytes(hdr.try_into().unwrap());
        let ndigits = (hdr >> 48) as u16;
        let sign = (hdr >> 16) as u16;
        let dscale = (hdr & 0xFFFF) as u32;
        if ndigits <= 4 && (sign == 0x0000 || sign == 0x4000) && dscale == scale {
            let nd = ndigits as usize;
            if let Some(d) = f.get(8..8 + nd * 2) {
                if nd == 0 {
                    return Ok(0);
                }
                let weight = (hdr >> 32) as u16 as i16 as i32;
                let exp10 = (weight - nd as i32 + 1) * 4 + (scale as i32);
                if (0..=18).contains(&exp10) {
                    let mut acc: u64 = 0;
                    for ch in d.chunks_exact(2) {
                        acc = acc * 10_000 + u16::from_be_bytes([ch[0], ch[1]]) as u64;
                    }
                    if let Some(scaled) = acc.checked_mul(POW10_U64[exp10 as usize]) {
                        if sign == 0x0000 {
                            if scaled <= i64::MAX as u64 {
                                return Ok(scaled as i64);
                            }
                        } else if scaled <= i64::MAX as u64 {
                            return Ok(-(scaled as i64));
                        } else if scaled == (i64::MAX as u64) + 1 {
                            return Ok(i64::MIN);
                        }
                    }
                }
            }
        }
    }
    let x = numeric_to_scaled_i128(f, scale)?;
    i64::try_from(x).map_err(|_| dec_overflow(x))
}

/// Variable-width column state: starts in `PlainBytes` (`[HEADROOM][len: u32 LE][bytes]`)
/// for the probe row group and `PLAIN` columns, and switches permanently to inline
/// `ByteDict` once the first row group selects `RLE_DICTIONARY`.
#[derive(Default)]
struct BytesBuf {
    plain: PlainBytes,
    dict: ByteDict,
    use_dict: bool,
    last_uuid: [u8; 16],
    has_last_uuid: bool,
}

impl BytesBuf {
    #[inline(always)]
    fn push(&mut self, v: &[u8]) -> (usize, usize) {
        self.has_last_uuid = false;
        let wire = v.len() + PlainBytes::PER_VALUE;
        let res = if self.use_dict {
            self.dict.push(v)
        } else {
            self.plain.push(v)
        };
        (res, wire)
    }

    #[inline(always)]
    fn push_repeat(&mut self, v: &[u8], run: usize) -> (usize, usize) {
        self.has_last_uuid = false;
        let wire = (v.len() + PlainBytes::PER_VALUE) * run;
        let res = if self.use_dict {
            self.dict.push_repeat(v, run)
        } else {
            self.plain.push_repeat(v, run)
        };
        (res, wire)
    }

    #[inline(always)]
    fn push_uuid(&mut self, raw16: &[u8; 16]) -> (usize, usize) {
        if self.use_dict && self.has_last_uuid && &self.last_uuid == raw16 {
            let res = self.dict.append_last_id_run(1);
            return (res, 36 + PlainBytes::PER_VALUE);
        }
        let s = format_uuid_36(raw16);
        let out = self.push(&s);
        self.last_uuid = *raw16;
        self.has_last_uuid = true;
        out
    }

    #[inline(always)]
    fn push_uuid_repeat(&mut self, raw16: &[u8; 16], run: usize) -> (usize, usize) {
        if self.use_dict && self.has_last_uuid && &self.last_uuid == raw16 {
            let res = self.dict.append_last_id_run(run);
            return (res, (36 + PlainBytes::PER_VALUE) * run);
        }
        let s = format_uuid_36(raw16);
        let out = self.push_repeat(&s, run);
        self.last_uuid = *raw16;
        self.has_last_uuid = true;
        out
    }

    #[inline]
    fn resident_bytes(&self) -> usize {
        if self.use_dict {
            self.dict.resident_bytes()
        } else {
            self.plain.resident_bytes()
        }
    }

    #[inline]
    fn should_spill(&self) -> bool {
        self.use_dict && self.dict.should_spill()
    }

    fn spill_dict_to_plain(&mut self) {
        if self.use_dict {
            self.dict.spill_to_plain(&mut self.plain);
            self.use_dict = false;
            self.has_last_uuid = false;
        }
    }

    #[inline]
    fn non_null_len(&self) -> usize {
        if self.use_dict {
            self.dict.values_len()
        } else {
            self.plain.count
        }
    }

    fn clear(&mut self) {
        self.plain.clear();
        self.dict.clear();
        self.has_last_uuid = false;
    }
}

/// A column's definition levels for the open row group: its own vector
/// once a NULL materialised it, else the first `n` of the shared all-ones.
fn levels<'a>(defs: &'a [i16], ones: &'a [i16], n: usize) -> &'a [i16] {
    if defs.is_empty() {
        &ones[..n]
    } else {
        defs
    }
}

/// Fallback writer for `DictMode::Always` / `delta_text`: slices `[len: u32 LE][bytes]`
/// out of `frozen` (`PlainBytes.buf`) in `WRITE_BATCH` chunks with zero per-cell allocation.
fn write_plain_bytes_fallback(
    col: &mut ColumnWriterImpl<'_, ByteArrayType>,
    frozen: &Bytes,
    defs: &[i16],
    scratch: &mut Vec<ByteArray>,
) -> parquet::errors::Result<()> {
    let mut pos = HEADROOM;
    for d in defs.chunks(WRITE_BATCH) {
        scratch.clear();
        let n = d.iter().filter(|&&x| x != 0).count();
        for _ in 0..n {
            let len = u32::from_le_bytes(frozen[pos..pos + 4].try_into().unwrap()) as usize;
            scratch.push(ByteArray::from(frozen.slice(pos + 4..pos + 4 + len)));
            pos += 4 + len;
        }
        col.write_batch(scratch, Some(d), None)?;
    }
    scratch.clear();
    Ok(())
}

/// FIXED decimals fallback (`DictMode::Always`): `len`-byte values back to back in `data`.
fn write_fixed(
    col: &mut ColumnWriterImpl<'_, FixedLenByteArrayType>,
    data: &[u8],
    len: usize,
    defs: &[i16],
    scratch: &mut Vec<FixedLenByteArray>,
) -> parquet::errors::Result<()> {
    let mut v = 0usize;
    let mut levels = 0usize;
    while levels < defs.len() {
        let mut end = levels;
        let mut n = 0usize;
        while end < defs.len() && n < FIXED_BATCH {
            n += (defs[end] != 0) as usize;
            end += 1;
        }
        let batch = Bytes::copy_from_slice(&data[v * len..(v + n) * len]);
        scratch.clear();
        for i in 0..n {
            scratch.push(FixedLenByteArray::from(ByteArray::from(
                batch.slice(i * len..(i + 1) * len),
            )));
        }
        col.write_batch(scratch, Some(&defs[levels..end]), None)?;
        v += n;
        levels = end;
    }
    scratch.clear();
    Ok(())
}

/// Which columns get a dictionary (E2). `Always` = 0.68.0: the crate's
/// default, which on unique columns never reaches its 1 MiB fallback inside
/// a row group, so ids and timestamps were stored as incompressible RLE
/// indices (A6: two timestamp columns = 30% of the file). `Adaptive` judges
/// each column on the file's first row group (DuckDB's rule: dictionary
/// when distinct ≤ values / 5); a column without one is PLAIN, or
/// DELTA_BINARY_PACKED for int-like columns when `delta`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DictMode {
    Always,
    /// `delta`: int-like columns without a dictionary DELTA_BINARY_PACKED;
    /// `delta_text`: text without one DELTA_LENGTH_BYTE_ARRAY.
    Adaptive { delta: bool, delta_text: bool },
}

/// The shipped default: adaptive dictionary + PLAIN on every lane (round I
/// cage A/B, ice_src 10M, n=3 medians: always-dict 86.0 s / 42.6 CPU-s /
/// 497 MB; adaptive+PLAIN 73.8 / 35.3 / 311; adaptive+DELTA 72.9 / 34.2 /
/// 131). DELTA is not the default: Spark with Iceberg 1.4.3–1.9.2
/// (vectorized reads, the default) refuses DELTA_BINARY_PACKED pages; the
/// Iceberg destination's `int_encoding=delta` opts in. A dictionary on every
/// column with the crate's fallback at 64 KiB / 256 KiB / 1 MiB wrote more
/// bytes on all three data shapes and was no faster (rejected).
fn dict_mode_default() -> DictMode {
    DictMode::Adaptive {
        delta: false,
        delta_text: false,
    }
}

enum ColBuf {
    I64(PrimCol64),
    F32(PrimCol32),
    F64(PrimCol64),
    Bool(BoolCol),
    /// Unscaled decimals, P ≤ 9 (INT32) / P ≤ 18 (INT64).
    Dec32 {
        col: PrimCol32,
        scale: u32,
    },
    Dec64 {
        col: PrimCol64,
        scale: u32,
    },
    /// P ≥ 19: big-endian two's complement, `len` bytes each, back to back.
    DecFixed {
        col: FixedDecCol,
        scale: u32,
    },
    /// Days since Unix epoch (logical DATE, INT32).
    Date(PrimCol32),
    /// Micros since Unix epoch.
    Ts(PrimCol64),
    Bytes(BytesBuf),
}

impl ColBuf {
    fn new(d: &Delivered, layout: ParquetLane) -> Self {
        match d {
            Delivered::Int { bytes, .. } => ColBuf::I64(PrimCol64::with_i16_dense(*bytes <= 2)),
            Delivered::Float32 => ColBuf::F32(PrimCol32::default()),
            Delivered::Float64 => ColBuf::F64(PrimCol64::default()),
            Delivered::Bool => ColBuf::Bool(BoolCol::default()),
            Delivered::Decimal { p, s } => {
                let (precision, scale) = decimal_ps(*p, *s);
                match dec_phys(precision, layout) {
                    DecPhys::Int32 => ColBuf::Dec32 {
                        col: PrimCol32::default(),
                        scale,
                    },
                    DecPhys::Int64 => ColBuf::Dec64 {
                        col: PrimCol64::default(),
                        scale,
                    },
                    DecPhys::Fixed(len) => ColBuf::DecFixed {
                        col: FixedDecCol::new(len),
                        scale,
                    },
                }
            }
            Delivered::Date => ColBuf::Date(PrimCol32::default()),
            Delivered::DateTime { .. } => ColBuf::Ts(PrimCol64::default()),
            Delivered::Uuid | Delivered::Json | Delivered::Text | Delivered::Bytes => {
                ColBuf::Bytes(BytesBuf::default())
            }
        }
    }

    /// RESIDENT bytes, for row-group sizing: exact sum of buffered values / IDs / dictionary entries.
    fn resident_bytes(&self) -> usize {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.resident_bytes()
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => c.resident_bytes(),
            ColBuf::Bool(c) => c.resident_bytes(),
            ColBuf::DecFixed { col, .. } => col.resident_bytes(),
            ColBuf::Bytes(b) => b.resident_bytes(),
        }
    }

    #[cfg(test)]
    fn bytes(&self) -> usize {
        self.resident_bytes()
    }

    fn non_null_len(&self) -> usize {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                if c.use_dict {
                    c.values_len()
                } else {
                    c.count
                }
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                if c.use_dict {
                    c.values_len()
                } else {
                    c.count
                }
            }
            ColBuf::Bool(c) => c.count,
            ColBuf::DecFixed { col, .. } => {
                if col.use_dict {
                    col.ids.len()
                } else {
                    col.count
                }
            }
            ColBuf::Bytes(b) => b.non_null_len(),
        }
    }

    /// Whether a dictionary pays for this column, judged on the values held
    /// now (one row group): distinct ≤ values / 5. Stops counting as soon
    /// as the limit is passed, using `foldhash`.
    fn wants_dict(&self) -> bool {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.wants_dict()
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => c.wants_dict(),
            ColBuf::Bool(_) => false,
            ColBuf::DecFixed { col, .. } => col.wants_dict(),
            ColBuf::Bytes(b) => b.plain.wants_dict(),
        }
    }

    /// Int-like physical columns DELTA_BINARY_PACKED applies to.
    fn int_like(&self) -> bool {
        matches!(
            self,
            ColBuf::I64(_)
                | ColBuf::Ts(_)
                | ColBuf::Dec64 { .. }
                | ColBuf::Date(_)
                | ColBuf::Dec32 { .. }
        )
    }

    fn clear(&mut self) {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.clear()
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => c.clear(),
            ColBuf::Bool(c) => c.clear(),
            ColBuf::DecFixed { col, .. } => col.clear(),
            ColBuf::Bytes(b) => b.clear(),
        }
    }

    /// Switch this column into inline dictionary mode once `RLE_DICTIONARY` is active.
    fn enable_inline_dict(&mut self) {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                if !c.use_dict {
                    c.use_dict = true;
                    c.plain = Vec::new();
                    c.plain_len = 0;
                }
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                if !c.use_dict {
                    c.use_dict = true;
                    c.plain = Vec::new();
                    c.plain_len = 0;
                }
            }
            ColBuf::DecFixed { col, .. } => {
                if !col.use_dict {
                    col.use_dict = true;
                    col.plain = Vec::new();
                }
            }
            ColBuf::Bytes(b) => {
                if !b.use_dict {
                    b.use_dict = true;
                    b.plain = PlainBytes::default();
                }
            }
            ColBuf::Bool(_) => {}
        }
    }

    fn disable_inline_dict(&mut self) {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.use_dict = false;
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                c.use_dict = false;
            }
            ColBuf::DecFixed { col, .. } => {
                col.use_dict = false;
            }
            ColBuf::Bytes(b) => {
                b.use_dict = false;
                b.dict.disable_persist();
            }
            ColBuf::Bool(_) => {}
        }
    }

    #[inline]
    fn is_using_dict(&self) -> bool {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.use_dict
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => c.use_dict,
            ColBuf::DecFixed { col, .. } => col.use_dict,
            ColBuf::Bytes(b) => b.use_dict,
            ColBuf::Bool(_) => false,
        }
    }

    #[inline]
    fn should_spill_dict(&self) -> bool {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.should_spill()
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => c.should_spill(),
            ColBuf::DecFixed { col, .. } => col.should_spill(),
            ColBuf::Bytes(b) => b.should_spill(),
            ColBuf::Bool(_) => false,
        }
    }

    fn spill_dict_to_plain(&mut self) {
        match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.spill_dict_to_plain();
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                c.spill_dict_to_plain();
            }
            ColBuf::DecFixed { col, .. } => {
                col.spill_dict_to_plain();
            }
            ColBuf::Bytes(b) => {
                b.spill_dict_to_plain();
            }
            ColBuf::Bool(_) => {}
        }
    }

    /// True when this column either spilled mid-group (`!is_using_dict()`) or ended the
    /// row group with `dict_len > non_nulls / 5` on at least 256 non-NULL rows.
    fn dict_overflowed_group(&self) -> bool {
        if !self.is_using_dict() {
            return true;
        }
        let nn = self.non_null_len();
        if nn < 256 {
            return false;
        }
        let dlen = match self {
            ColBuf::I64(c) | ColBuf::F64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                c.dict_len()
            }
            ColBuf::F32(c) | ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => c.dict_len(),
            ColBuf::DecFixed { col, .. } => col.dict_len(),
            ColBuf::Bytes(b) => b.dict.group_dict_len(),
            ColBuf::Bool(_) => 0,
        };
        dlen * 5 > nn
    }

    /// Decode one non-NULL Postgres binary field into this builder, returning
    /// `(resident_bytes_added, plain_logical_bytes_added)`.
    #[inline]
    fn push_pg(&mut self, f: &[u8], d: &Delivered) -> Result<(usize, usize)> {
        Ok(match self {
            ColBuf::I64(c) => {
                let v = match f.len() {
                    2 => i16::from_be_bytes(f.try_into().unwrap()) as i64,
                    4 => i32::from_be_bytes(f.try_into().unwrap()) as i64,
                    8 => i64::from_be_bytes(f.try_into().unwrap()),
                    n => return Err(bad(&format!("int width {n}"))),
                };
                (c.push_i64(v), 8)
            }
            ColBuf::F32(c) => {
                let v = f32::from_be_bytes(f.try_into().map_err(|_| bad("float4"))?);
                (c.push_f32(v), 4)
            }
            ColBuf::F64(c) => {
                let v = f64::from_be_bytes(f.try_into().map_err(|_| bad("float8"))?);
                (c.push_f64(v), 8)
            }
            ColBuf::Bool(c) => {
                let v = f.first().copied().unwrap_or(0) != 0;
                (c.push(v), 1)
            }
            ColBuf::Dec32 { col, scale } => {
                let x = pg_numeric_to_scaled_i64_fast(f, *scale)?;
                let v = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?;
                (col.push_i32(v), 4)
            }
            ColBuf::Dec64 { col, scale } => {
                let v = pg_numeric_to_scaled_i64_fast(f, *scale)?;
                (col.push_i64(v), 8)
            }
            ColBuf::DecFixed { col, scale } => {
                let x = numeric_to_scaled_i128(f, *scale)?;
                let len = col.len;
                if len < 16 {
                    let lim = 1i128 << (8 * len - 1);
                    if x < -lim || x >= lim {
                        return Err(dec_overflow(x));
                    }
                }
                (col.push_i128(x), len)
            }
            ColBuf::Date(c) => {
                let days = i32::from_be_bytes(f.try_into().map_err(|_| bad("date"))?);
                if days == i32::MAX || days == i32::MIN {
                    return Err(Error::Transfer(
                        "date 'infinity' has no BigQuery representation — cast or \
                         filter it in a source view"
                            .into(),
                    ));
                }
                (c.push_i32(days + PG_EPOCH_DAYS), 4)
            }
            ColBuf::Ts(c) => {
                let us = i64::from_be_bytes(f.try_into().map_err(|_| bad("timestamp"))?);
                if us == i64::MAX || us == i64::MIN {
                    return Err(Error::Transfer(
                        "timestamp 'infinity' has no BigQuery representation — cast \
                         or filter it in a source view"
                            .into(),
                    ));
                }
                let unix_us = us
                    .checked_add(PG_EPOCH_MICROS)
                    .ok_or_else(|| bad("timestamp out of range"))?;
                (c.push_i64(unix_us), 8)
            }
            ColBuf::Bytes(a) => match d {
                Delivered::Uuid => {
                    let b: [u8; 16] = f.try_into().map_err(|_| bad("uuid"))?;
                    a.push_uuid(&b)
                }
                Delivered::Json if f.first() == Some(&1) => a.push(&f[1..]),
                _ => a.push(f),
            },
        })
    }
}

fn bad(what: &str) -> Error {
    Error::Transfer(format!("pg binary COPY: unexpected {what}"))
}

fn dec_overflow(x: i128) -> Error {
    Error::Transfer(format!(
        "pg binary COPY: numeric (unscaled {x}) exceeds the column's declared precision"
    ))
}

// ============================================================================
// Parquet schema from the delivered types
// ============================================================================

/// `id` is the 1-based column ordinal, written as the parquet field id. For
/// BigQuery/GCS/S3 it is inert metadata; for Iceberg it is load-bearing — the
/// table schema assigns the same ids, and readers resolve columns BY ID, so
/// the two assignments must never drift. Shared with the Iceberg CDC delete
/// file so both lanes spell a column's parquet schema exactly once.
pub(crate) fn parquet_field(
    name: &str,
    d: &Delivered,
    id: i32,
    layout: ParquetLane,
) -> Result<Arc<Type>> {
    use PhysicalType as P;
    let b = |p| {
        Type::primitive_type_builder(name, p)
            .with_repetition(Repetition::OPTIONAL)
            .with_id(Some(id))
    };
    let t = match d {
        Delivered::Int { .. } => b(P::INT64).build(),
        Delivered::Float32 => b(P::FLOAT).build(),
        Delivered::Float64 => b(P::DOUBLE).build(),
        Delivered::Bool => b(P::BOOLEAN).build(),
        Delivered::Decimal { p, s } => {
            // Physical width per `dec_phys` (the builder asks the same fn);
            // declared precision drives BigQuery's NUMERIC/BIGNUMERIC pick.
            let (precision, scale) = decimal_ps(*p, *s);
            let t = match dec_phys(precision, layout) {
                DecPhys::Int32 => b(P::INT32),
                DecPhys::Int64 => b(P::INT64),
                DecPhys::Fixed(len) => b(P::FIXED_LEN_BYTE_ARRAY).with_length(len as i32),
            };
            let (precision, scale) = (precision as i32, scale as i32);
            t.with_logical_type(Some(LogicalType::Decimal { scale, precision }))
                .with_precision(precision)
                .with_scale(scale)
                .build()
        }
        Delivered::Date => b(P::INT32)
            .with_logical_type(Some(LogicalType::Date))
            .build(),
        Delivered::DateTime { utc } => b(P::INT64)
            .with_logical_type(Some(LogicalType::Timestamp {
                is_adjusted_to_u_t_c: *utc,
                unit: TimeUnit::MICROS(Default::default()),
            }))
            .build(),
        Delivered::Uuid | Delivered::Json | Delivered::Text => b(P::BYTE_ARRAY)
            .with_logical_type(Some(LogicalType::String))
            .build(),
        Delivered::Bytes => b(P::BYTE_ARRAY).build(),
    };
    t.map(Arc::new)
        .map_err(|e| Error::Transfer(format!("parquet schema: {e}")))
}

const PART_BUF_CAP: usize = SEND_THRESHOLD + (6 << 20);

/// The output sink the parquet writer writes through — the loader drains
/// aligned chunks out of it between row groups and recycles the shipped
/// `12 MiB` part buffer back into `.1` once `upload_part` completes so
/// multi-part uploads pay zero `realloc` copies or kernel page-zeroing faults.
/// `.2` mirrors the current byte length atomically so `has_ready()` and `len()`
/// stay lock-free on the hot staging loop.
/// `.3` maintains an incremental `(crc32fast::Hasher, hashed_len)` over `.0` while
/// the encoded pages are still L1/L2-hot so S3 `x-amz-checksum-crc32` skips a cold-DRAM pass.
/// `.4` holds an optional ready-part byte threshold (`0` = [`SEND_THRESHOLD`]).
/// `.5` disables incremental CRC32 hashing when the sink never reads CRC32 (e.g. BigQuery).
const MAX_SPARE_PART_BUFS: usize = 2;

#[derive(Clone, Default)]
pub(crate) struct SharedBuf(
    pub(crate) Arc<Mutex<Vec<u8>>>,
    Arc<Mutex<Vec<Vec<u8>>>>,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<Mutex<(crc32fast::Hasher, usize)>>,
    Arc<std::sync::atomic::AtomicUsize>,
    Arc<std::sync::atomic::AtomicBool>,
);

impl SharedBuf {
    #[inline(always)]
    pub(crate) fn ready_threshold(&self) -> usize {
        let t = self.4.load(std::sync::atomic::Ordering::Relaxed);
        if t == 0 {
            SEND_THRESHOLD
        } else {
            t
        }
    }

    pub(crate) fn set_ready_threshold(&self, bytes: usize) {
        self.4.store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn set_crc32_enabled(&self, enabled: bool) {
        self.5
            .store(!enabled, std::sync::atomic::Ordering::Relaxed);
    }

    #[inline(always)]
    fn crc32_disabled(&self) -> bool {
        self.5.load(std::sync::atomic::Ordering::Relaxed)
    }

    #[inline]
    fn sync_crc_state(b: &[u8], c: &mut (crc32fast::Hasher, usize)) {
        if b.len() < c.1 {
            *c = (crc32fast::Hasher::new(), 0);
        }
        if b.len() > c.1 {
            c.0.update(&b[c.1..]);
            c.1 = b.len();
        }
    }

    /// Run `f` with exclusive access to the output buffer and its optional
    /// incremental CRC32 state (`None` when CRC32 tracking is disabled), syncing
    /// the atomic length automatically on exit (including early `?` errors).
    #[inline]
    pub(crate) fn with_vec_opt_crc32<R>(
        &self,
        f: impl FnOnce(&mut Vec<u8>, Option<&mut (crc32fast::Hasher, usize)>) -> R,
    ) -> R {
        if self.crc32_disabled() {
            let mut g = self.0.lock().expect("parquet buf");
            struct SyncLenOnly<'a>(&'a std::sync::atomic::AtomicUsize, &'a mut Vec<u8>);
            impl Drop for SyncLenOnly<'_> {
                fn drop(&mut self) {
                    self.0
                        .store(self.1.len(), std::sync::atomic::Ordering::Release);
                }
            }
            let s = SyncLenOnly(&self.2, &mut g);
            return f(s.1, None);
        }
        self.with_vec_crc32(|v, c| f(v, Some(c)))
    }

    /// Run `f` with exclusive access to the output buffer and its incremental
    /// CRC32 state, topping up any unhashed bytes and syncing the atomic length
    /// automatically on exit (including early `?` errors).
    #[inline]
    pub(crate) fn with_vec_crc32<R>(
        &self,
        f: impl FnOnce(&mut Vec<u8>, &mut (crc32fast::Hasher, usize)) -> R,
    ) -> R {
        let mut g = self.0.lock().expect("parquet buf");
        let mut c = self.3.lock().expect("parquet crc32");
        Self::sync_crc_state(&g, &mut c);
        struct SyncLen<'a>(
            &'a std::sync::atomic::AtomicUsize,
            &'a mut Vec<u8>,
            &'a mut (crc32fast::Hasher, usize),
        );
        impl Drop for SyncLen<'_> {
            fn drop(&mut self) {
                SharedBuf::sync_crc_state(self.1, self.2);
                self.0
                    .store(self.1.len(), std::sync::atomic::Ordering::Release);
            }
        }
        let s = SyncLen(&self.2, &mut g, &mut c);
        f(s.1, s.2)
    }

    /// Run `f` with exclusive access to the output buffer and synchronize the
    /// lock-free byte-length hint and incremental CRC32 automatically on exit.
    #[inline]
    pub(crate) fn with_vec<R>(&self, f: impl FnOnce(&mut Vec<u8>) -> R) -> R {
        self.with_vec_opt_crc32(|v, _| f(v))
    }

    /// Take the buffer once it holds a full part's worth, swapping in a
    /// recycled (or pre-sized `12 MiB`) buffer so subsequent row groups never
    /// pay geometric `Vec` regrowth.
    pub(crate) fn take_ready(&self) -> Option<Vec<u8>> {
        if self.2.load(std::sync::atomic::Ordering::Acquire) < SEND_THRESHOLD {
            return None;
        }
        let mut b = self.0.lock().expect("parquet buf");
        if b.len() < SEND_THRESHOLD {
            self.2
                .store(b.len(), std::sync::atomic::Ordering::Release);
            return None;
        }
        let mut c = self.3.lock().expect("parquet crc32");
        *c = (crc32fast::Hasher::new(), 0);
        let next = self
            .1
            .lock()
            .expect("parquet spare")
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(PART_BUF_CAP));
        let taken = std::mem::replace(&mut *b, next);
        self.2
            .store(b.len(), std::sync::atomic::Ordering::Release);
        Some(taken)
    }

    /// Like [`take_ready`], also returning the pre-computed Base64 CRC32 digest
    /// (`x-amz-checksum-crc32`) accumulated while pages were L1/L2-hot.
    pub(crate) fn take_ready_with_crc32(&self) -> Option<(Vec<u8>, String)> {
        if self.2.load(std::sync::atomic::Ordering::Acquire) < SEND_THRESHOLD {
            return None;
        }
        let (taken, hasher) = {
            let mut b = self.0.lock().expect("parquet buf");
            if b.len() < SEND_THRESHOLD {
                self.2
                    .store(b.len(), std::sync::atomic::Ordering::Release);
                return None;
            }
            let mut c = self.3.lock().expect("parquet crc32");
            Self::sync_crc_state(&b, &mut c);
            let hasher = std::mem::replace(&mut c.0, crc32fast::Hasher::new());
            c.1 = 0;
            let next = self
                .1
                .lock()
                .expect("parquet spare")
                .pop()
                .unwrap_or_else(|| Vec::with_capacity(PART_BUF_CAP));
            let taken = std::mem::replace(&mut *b, next);
            self.2
                .store(b.len(), std::sync::atomic::Ordering::Release);
            (taken, hasher)
        };
        Some((taken, crate::sink::s3::crc32_b64(hasher.finalize())))
    }

    pub(crate) fn give_back(&self, mut v: Vec<u8>) {
        if v.capacity() < SEND_THRESHOLD {
            return;
        }
        v.clear();
        if v.capacity() > PART_BUF_CAP + (12 << 20) {
            v.shrink_to(PART_BUF_CAP);
        }
        let mut sp = self.1.lock().expect("parquet spare");
        if sp.len() < MAX_SPARE_PART_BUFS {
            sp.push(v);
        }
    }

    #[inline]
    pub(crate) fn has_ready(&self) -> bool {
        self.2.load(std::sync::atomic::Ordering::Acquire) >= self.ready_threshold()
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.2.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Take the full sealed Parquet file and swap in `replacement` so the next
    /// file reuses a pre-allocated buffer with zero geometric reallocs or page faults.
    pub(crate) fn take_file_recycled(&self, replacement: Vec<u8>) -> Vec<u8> {
        let mut b = self.0.lock().expect("parquet buf");
        if !self.crc32_disabled() {
            let mut c = self.3.lock().expect("parquet crc32");
            *c = (crc32fast::Hasher::new(), 0);
        }
        let taken = std::mem::replace(&mut *b, replacement);
        self.2.store(0, std::sync::atomic::Ordering::Release);
        taken
    }

    /// Take whatever is buffered, ready or not (a file's footer tail), and
    /// release any parked spare buffer.
    pub(crate) fn take_all(&self) -> Vec<u8> {
        {
            let mut sp = self.1.lock().expect("parquet spare");
            sp.clear();
            sp.shrink_to_fit();
        }
        let mut b = self.0.lock().expect("parquet buf");
        let mut c = self.3.lock().expect("parquet crc32");
        *c = (crc32fast::Hasher::new(), 0);
        self.2.store(0, std::sync::atomic::Ordering::Release);
        std::mem::take(&mut *b)
    }

    /// Like [`take_all`], also returning the pre-computed Base64 CRC32 digest.
    pub(crate) fn take_all_with_crc32(&self) -> (Vec<u8>, String) {
        {
            let mut sp = self.1.lock().expect("parquet spare");
            sp.clear();
            sp.shrink_to_fit();
        }
        let (taken, hasher) = {
            let mut b = self.0.lock().expect("parquet buf");
            let mut c = self.3.lock().expect("parquet crc32");
            Self::sync_crc_state(&b, &mut c);
            let hasher = std::mem::replace(&mut c.0, crc32fast::Hasher::new());
            c.1 = 0;
            self.2.store(0, std::sync::atomic::Ordering::Release);
            (std::mem::take(&mut *b), hasher)
        };
        (taken, crate::sink::s3::crc32_b64(hasher.finalize()))
    }
}

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.with_vec(|v| {
            v.extend_from_slice(buf);
            Ok(buf.len())
        })
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// ============================================================================
// Streaming encoder: PG binary COPY chunks in → parquet bytes in SharedBuf
// ============================================================================

/// Every parquet lane's writer settings before the per-column dictionary
/// choice. SNAPPY is universally supported across every Iceberg/Parquet reader
/// (Spark vectorized 1.4–4.0, Trino, DuckDB, PyIceberg, PyArrow, BigQuery) and
/// avoids ZSTD(1)'s ~5.2 CPU-s + per-page CCtx churn at the 0.5-core cage.
fn base_props() -> parquet::file::properties::WriterPropertiesBuilder {
    WriterProperties::builder().set_compression(Compression::SNAPPY)
}

/// Per-reader framing state for in-place `Walsender::co_window()` decoding into
/// a (possibly shared) `ParquetEncoder`. Holds only complete-tuple staging
/// offsets, so multiple readers sharing one `ParquetEncoder` never interleave
/// partial tuples.
const ST_WORDS: usize = 4;
const PG_ST_K: usize = ST_WORDS * 64;
pub(crate) const MY_ST_K: usize = ST_WORDS * 64;
/// +64 B (1 cache line) stride padding on 256-slot column arrays so `st_i64`/`st_off`/`st_len`
/// never collide in the same 4-KiB L1d cache set across 15+ wide columns.
pub(crate) const ST_STRIDE: usize = PG_ST_K + 8;

#[inline(always)]
fn st_set_bit(words: &mut [u64; ST_WORDS], k: usize) {
    words[k >> 6] |= 1u64 << (k & 63);
}

#[inline(always)]
fn st_get_bit(words: &[u64; ST_WORDS], k: usize) -> bool {
    ((words[k >> 6] >> (k & 63)) & 1) != 0
}

#[inline(always)]
fn st_mask_words(src: &[u64; ST_WORDS], n: usize) -> [u64; ST_WORDS] {
    let mut out = [0u64; ST_WORDS];
    let full = n >> 6;
    let rem = n & 63;
    let mut i = 0usize;
    while i < full && i < ST_WORDS {
        out[i] = src[i];
        i += 1;
    }
    if rem > 0 && full < ST_WORDS {
        out[full] = src[full] & ((1u64 << rem) - 1);
    }
    out
}

#[inline(always)]
fn st_words_is_zero(w: &[u64; ST_WORDS]) -> bool {
    (w[0] | w[1] | w[2] | w[3]) == 0
}

#[inline(always)]
fn st_words_count_ones(w: &[u64; ST_WORDS]) -> usize {
    (w[0].count_ones() + w[1].count_ones() + w[2].count_ones() + w[3].count_ones()) as usize
}

#[inline(always)]
fn st_run_len_at(same: &[u64; ST_WORDS], k: usize, n: usize) -> usize {
    let mut pos = k + 1;
    if pos >= n {
        return 1;
    }
    let mut run = 1usize;
    while pos < n {
        let wi = pos >> 6;
        let bi = pos & 63;
        let shifted = same[wi] >> bi;
        let ones = shifted.trailing_ones() as usize;
        let avail = (64 - bi).min(n - pos);
        if ones >= avail {
            run += avail;
            pos += avail;
        } else {
            run += ones;
            break;
        }
    }
    run
}

#[derive(Clone, Copy)]
enum PgPqOp {
    /// Fused 5-col PG binary block `(Int8, Int2, Int4, Int8, Float64)` = 50 wire bytes.
    Fixed82488(usize),
    /// Fused 4-col PG binary block `(Int2, Int4, Int8, Float64)` = 38 wire bytes.
    Fixed2488(usize),
    /// Fused 4-col PG binary block `(Bool, Date, DateTime, DateTime)` = 37 wire bytes.
    FixedBoolDateTs2(usize),
    Int { col: usize, hint_bytes: u8 },
    F32(usize),
    F64(usize),
    Bool(usize),
    Date(usize),
    Ts(usize),
    /// Unrolled 1/2/3-col non-`st_i64` runs (avoids loop counter overhead on wide OLTP tables).
    Var1(usize),
    Var2(usize),
    Var3(usize),
    /// Contiguous run of non-`st_i64` columns (`Decimal`, `Uuid`, `Json`, `Text`, `Bytes`).
    VarRun { start: usize, count: usize },
}

/// Pre-compiled instruction tape for lock-free staging + fused fixed-block decoding of
/// Postgres binary-COPY tuples into [`PgParquetFramer`].
pub(crate) struct PgPqPlan {
    ncols: usize,
    ops: Vec<PgPqOp>,
    col_is_st_i64: Vec<bool>,
    delivered: Vec<Delivered>,
}

impl PgPqPlan {
    pub(crate) fn compile(delivered: &[Delivered]) -> Self {
        let col_is_st_i64: Vec<bool> = delivered
            .iter()
            .map(|d| {
                matches!(
                    d,
                    Delivered::Int { bytes: 2 | 4 | 8, .. }
                        | Delivered::Float32
                        | Delivered::Float64
                        | Delivered::Bool
                        | Delivered::Date
                        | Delivered::DateTime { .. }
                )
            })
            .collect();
        let mut ops = Vec::with_capacity(delivered.len());
        let mut i = 0usize;
        while i < delivered.len() {
            if i + 5 <= delivered.len()
                && matches!(delivered[i], Delivered::Int { bytes: 8, .. })
                && matches!(delivered[i + 1], Delivered::Int { bytes: 2, .. })
                && matches!(delivered[i + 2], Delivered::Int { bytes: 4, .. })
                && matches!(delivered[i + 3], Delivered::Int { bytes: 8, .. })
                && matches!(delivered[i + 4], Delivered::Float64)
            {
                ops.push(PgPqOp::Fixed82488(i));
                i += 5;
                continue;
            }
            if i + 4 <= delivered.len()
                && matches!(delivered[i], Delivered::Int { bytes: 2, .. })
                && matches!(delivered[i + 1], Delivered::Int { bytes: 4, .. })
                && matches!(delivered[i + 2], Delivered::Int { bytes: 8, .. })
                && matches!(delivered[i + 3], Delivered::Float64)
            {
                ops.push(PgPqOp::Fixed2488(i));
                i += 4;
                continue;
            }
            if i + 4 <= delivered.len()
                && matches!(delivered[i], Delivered::Bool)
                && matches!(delivered[i + 1], Delivered::Date)
                && matches!(delivered[i + 2], Delivered::DateTime { .. })
                && matches!(delivered[i + 3], Delivered::DateTime { .. })
            {
                ops.push(PgPqOp::FixedBoolDateTs2(i));
                i += 4;
                continue;
            }
            if !col_is_st_i64[i] {
                let mut j = i + 1;
                while j < delivered.len() && !col_is_st_i64[j] {
                    j += 1;
                }
                let count = j - i;
                ops.push(match count {
                    1 => PgPqOp::Var1(i),
                    2 => PgPqOp::Var2(i),
                    3 => PgPqOp::Var3(i),
                    _ => PgPqOp::VarRun { start: i, count },
                });
                i = j;
                continue;
            }
            let op = match delivered[i] {
                Delivered::Int { bytes, .. } => PgPqOp::Int {
                    col: i,
                    hint_bytes: bytes,
                },
                Delivered::Float32 => PgPqOp::F32(i),
                Delivered::Float64 => PgPqOp::F64(i),
                Delivered::Bool => PgPqOp::Bool(i),
                Delivered::Date => PgPqOp::Date(i),
                Delivered::DateTime { .. } => PgPqOp::Ts(i),
                _ => unreachable!("handled by VarRun above"),
            };
            ops.push(op);
            i += 1;
        }
        Self {
            ncols: delivered.len(),
            ops,
            col_is_st_i64,
            delivered: delivered.to_vec(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PgStageStop {
    Full,
    NeedMore,
    Control,
    Straddle(usize),
    Trailer,
}

#[inline(always)]
fn decode_pg_date_days(days: i32) -> Result<i64> {
    if days == i32::MAX || days == i32::MIN {
        return Err(Error::Transfer(
            "date 'infinity' has no BigQuery representation — cast or \
             filter it in a source view"
                .into(),
        ));
    }
    Ok((days + PG_EPOCH_DAYS) as i64)
}

#[inline(always)]
fn decode_pg_ts_micros(us: i64) -> Result<i64> {
    if us == i64::MAX || us == i64::MIN {
        return Err(Error::Transfer(
            "timestamp 'infinity' has no BigQuery representation — cast \
             or filter it in a source view"
                .into(),
        ));
    }
    us.checked_add(PG_EPOCH_MICROS)
        .ok_or_else(|| bad("timestamp out of range"))
}

#[inline(always)]
fn decode_pg_st_i64_cell(d: &Delivered, cell: &[u8]) -> Result<i64> {
    match d {
        Delivered::Int { .. } => match cell.len() {
            4 => Ok(i32::from_be_bytes(cell.try_into().unwrap()) as i64),
            8 => Ok(i64::from_be_bytes(cell.try_into().unwrap())),
            2 => Ok(i16::from_be_bytes([cell[0], cell[1]]) as i64),
            w => Err(bad(&format!("int width {w}"))),
        },
        Delivered::Float32 => {
            if cell.len() != 4 {
                return Err(bad("float4"));
            }
            Ok(u32::from_be_bytes(cell.try_into().unwrap()) as i64)
        }
        Delivered::Float64 => {
            if cell.len() != 8 {
                return Err(bad("float8"));
            }
            Ok(i64::from_be_bytes(cell.try_into().unwrap()))
        }
        Delivered::Bool => Ok((!cell.is_empty() && cell[0] != 0) as i64),
        Delivered::Date => {
            if cell.len() != 4 {
                return Err(bad("date"));
            }
            decode_pg_date_days(i32::from_be_bytes(cell.try_into().unwrap()))
        }
        Delivered::DateTime { .. } => {
            if cell.len() != 8 {
                return Err(bad("timestamp"));
            }
            decode_pg_ts_micros(i64::from_be_bytes(cell.try_into().unwrap()))
        }
        _ => unreachable!("non-st_i64 delivered type"),
    }
}

pub(crate) struct PgParquetFramer {
    pub(crate) in_span: bool,
    pub(crate) fr_left: usize,
    hdr_buf: Vec<u8>,
    st_i64: Vec<[i64; ST_STRIDE]>,
    st_off: Vec<[u32; ST_STRIDE]>,
    st_len: Vec<[u32; ST_STRIDE]>,
    col_nulls: Vec<[u64; ST_WORDS]>,
    has_nulls: bool,
    tail_same_mask: [u64; ST_WORDS],
    st_rows: usize,
}

impl PgParquetFramer {
    pub(crate) fn new(ncols: usize) -> Self {
        Self {
            in_span: false,
            fr_left: 0,
            hdr_buf: Vec::new(),
            st_i64: vec![[0; ST_STRIDE]; ncols],
            st_off: vec![[0; ST_STRIDE]; ncols],
            st_len: vec![[0; ST_STRIDE]; ncols],
            col_nulls: vec![[0; ST_WORDS]; ncols],
            has_nulls: false,
            tail_same_mask: [0; ST_WORDS],
            st_rows: 0,
        }
    }

    #[inline(always)]
    pub(crate) fn st_rows(&self) -> usize {
        self.st_rows
    }

    /// Stage up to `PG_ST_K` complete Postgres binary-COPY tuples from `win[pos..]`
    /// directly into `self` outside the shared `ParquetEncoder` mutex, fusing contiguous
    /// fixed primitive/temporal blocks into `self.st_i64` and recording byte offsets for
    /// variable-width / decimal columns.
    #[inline]
    #[inline(never)]
    pub(crate) fn stage_pg_batch(
        &mut self,
        win: &[u8],
        mut pos: usize,
        plan: &PgPqPlan,
        budget_rem: usize,
    ) -> Result<(usize, PgStageStop)> {
        self.st_rows = 0;
        self.tail_same_mask = [0; ST_WORDS];
        if self.has_nulls {
            self.col_nulls.fill([0; ST_WORDS]);
            self.has_nulls = false;
        }
        while !self.in_span {
            if self.fr_left == 0 {
                if win.len() - pos < 5 {
                    return Ok((pos, PgStageStop::NeedMore));
                }
                if win[pos] != b'd' {
                    return Ok((pos, PgStageStop::Control));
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
            let b = &win[pos..payload_end];
            if self.hdr_buf.is_empty() && b.len() >= 19 {
                if &b[..11] != b"PGCOPY\n\xff\r\n\0" {
                    return Err(Error::Transfer("pg binary COPY: bad header".into()));
                }
                let ext = u32::from_be_bytes(b[15..19].try_into().unwrap()) as usize;
                if b.len() >= 19 + ext {
                    pos += 19 + ext;
                    self.fr_left -= 19 + ext;
                    self.in_span = true;
                    break;
                }
            }
            let want = if self.hdr_buf.len() < 19 {
                19
            } else {
                if &self.hdr_buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                    return Err(Error::Transfer("pg binary COPY: bad header".into()));
                }
                19 + u32::from_be_bytes(self.hdr_buf[15..19].try_into().unwrap()) as usize
            };
            let take = (want - self.hdr_buf.len()).min(b.len());
            self.hdr_buf.extend_from_slice(&b[..take]);
            pos += take;
            self.fr_left -= take;
            if self.hdr_buf.len() < want {
                if self.fr_left > 0 {
                    return Ok((pos, PgStageStop::NeedMore));
                }
                continue;
            }
            if &self.hdr_buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                return Err(Error::Transfer("pg binary COPY: bad header".into()));
            }
            let ext = u32::from_be_bytes(self.hdr_buf[15..19].try_into().unwrap()) as usize;
            if self.hdr_buf.len() < 19 + ext {
                if self.fr_left > 0 && pos < win.len() {
                    continue;
                }
                if self.fr_left > 0 {
                    return Ok((pos, PgStageStop::NeedMore));
                }
                continue;
            }
            self.hdr_buf.clear();
            self.in_span = true;
            break;
        }

        let ncols = plan.ncols;
        assert!(
            ncols <= self.st_i64.len()
                && ncols <= self.st_off.len()
                && ncols <= self.st_len.len()
                && ncols <= self.col_nulls.len()
                && ncols <= plan.col_is_st_i64.len()
                && ncols <= plan.delivered.len()
        );

        let mut staged_wire = 0usize;
        let mut prev_tup_off = 0usize;
        let mut prev_tup_len = 0usize;
        let mut prev_c0_wire = 0usize;
        let mut prev_can_tail_match = false;
        let c0_is_i64 = ncols > 0 && plan.col_is_st_i64[0];
        let c0_is_int = ncols > 0 && matches!(plan.delivered[0], Delivered::Int { .. });
        let col_overhead = ncols * 2;

        loop {
            let mut k = self.st_rows;
            if k >= PG_ST_K || (k > 0 && staged_wire >= budget_rem) {
                return Ok((pos, PgStageStop::Full));
            }
            if prev_can_tail_match && self.fr_left == 0 {
                let frame_len = 5 + prev_tup_len;
                let tail_rel = 6 + prev_c0_wire;
                let tail_len = prev_tup_len - tail_rel;
                if win.len() - pos >= frame_len {
                    let len_be = ((prev_tup_len + 4) as u32).to_be_bytes();
                    let ph = &win[prev_tup_off..prev_tup_off + 6];
                    let expect8 = u64::from_ne_bytes([
                        b'd', len_be[0], len_be[1], len_be[2], len_be[3], ph[0], ph[1], ph[2],
                    ]);
                    let expect4 = u32::from_ne_bytes([ph[2], ph[3], ph[4], ph[5]]);
                    let prev_tail =
                        &win[prev_tup_off + tail_rel..prev_tup_off + prev_tup_len];
                    let pt_first8 = if tail_len >= 8 {
                        u64::from_ne_bytes(prev_tail[..8].try_into().unwrap())
                    } else {
                        0
                    };
                    let pt_second8 = if tail_len >= 16 {
                        u64::from_ne_bytes(prev_tail[8..16].try_into().unwrap())
                    } else {
                        0
                    };
                    let pt_last8 = if tail_len >= 16 {
                        u64::from_ne_bytes(prev_tail[tail_len - 8..].try_into().unwrap())
                    } else {
                        0
                    };
                    let step_wire = prev_tup_len + col_overhead;
                    let c0_mode: u8 = if c0_is_int && prev_c0_wire == 8 {
                        1
                    } else if c0_is_int && prev_c0_wire == 4 {
                        2
                    } else if c0_is_i64 {
                        3
                    } else {
                        0
                    };
                    if c0_mode == 2 {
                        let st0 = &mut self.st_i64[0];
                        while k < PG_ST_K
                            && staged_wire < budget_rem
                            && win.len() - pos >= frame_len
                        {
                            if u64::from_ne_bytes(win[pos..pos + 8].try_into().unwrap()) != expect8
                                || u32::from_ne_bytes(win[pos + 7..pos + 11].try_into().unwrap())
                                    != expect4
                            {
                                break;
                            }
                            let cand_tail = &win[pos + 5 + tail_rel..pos + frame_len];
                            let eq = if tail_len >= 24 {
                                ((u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) ^ pt_first8)
                                    | (u64::from_ne_bytes(cand_tail[8..16].try_into().unwrap())
                                        ^ pt_second8)
                                    | (u64::from_ne_bytes(
                                        cand_tail[tail_len - 8..].try_into().unwrap(),
                                    ) ^ pt_last8))
                                    == 0
                                    && cand_tail[16..tail_len - 8] == prev_tail[16..tail_len - 8]
                            } else if tail_len >= 16 {
                                ((u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) ^ pt_first8)
                                    | (u64::from_ne_bytes(
                                        cand_tail[tail_len - 8..].try_into().unwrap(),
                                    ) ^ pt_last8))
                                    == 0
                                    && cand_tail[8..tail_len - 8] == prev_tail[8..tail_len - 8]
                            } else if tail_len >= 8 {
                                u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) == pt_first8
                                    && cand_tail[8..] == prev_tail[8..]
                            } else {
                                cand_tail == prev_tail
                            };
                            if !eq {
                                break;
                            }
                            st0[k] = i32::from_be_bytes(
                                win[pos + 11..pos + 15].try_into().unwrap(),
                            ) as i64;
                            st_set_bit(&mut self.tail_same_mask, k);
                            pos += frame_len;
                            staged_wire += step_wire;
                            k += 1;
                        }
                    } else if c0_mode == 1 {
                        let st0 = &mut self.st_i64[0];
                        while k < PG_ST_K
                            && staged_wire < budget_rem
                            && win.len() - pos >= frame_len
                        {
                            if u64::from_ne_bytes(win[pos..pos + 8].try_into().unwrap()) != expect8
                                || u32::from_ne_bytes(win[pos + 7..pos + 11].try_into().unwrap())
                                    != expect4
                            {
                                break;
                            }
                            let cand_tail = &win[pos + 5 + tail_rel..pos + frame_len];
                            let eq = if tail_len >= 24 {
                                ((u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) ^ pt_first8)
                                    | (u64::from_ne_bytes(cand_tail[8..16].try_into().unwrap())
                                        ^ pt_second8)
                                    | (u64::from_ne_bytes(
                                        cand_tail[tail_len - 8..].try_into().unwrap(),
                                    ) ^ pt_last8))
                                    == 0
                                    && cand_tail[16..tail_len - 8] == prev_tail[16..tail_len - 8]
                            } else if tail_len >= 16 {
                                ((u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) ^ pt_first8)
                                    | (u64::from_ne_bytes(
                                        cand_tail[tail_len - 8..].try_into().unwrap(),
                                    ) ^ pt_last8))
                                    == 0
                                    && cand_tail[8..tail_len - 8] == prev_tail[8..tail_len - 8]
                            } else if tail_len >= 8 {
                                u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) == pt_first8
                                    && cand_tail[8..] == prev_tail[8..]
                            } else {
                                cand_tail == prev_tail
                            };
                            if !eq {
                                break;
                            }
                            st0[k] = i64::from_be_bytes(
                                win[pos + 11..pos + 19].try_into().unwrap(),
                            );
                            st_set_bit(&mut self.tail_same_mask, k);
                            pos += frame_len;
                            staged_wire += step_wire;
                            k += 1;
                        }
                    } else {
                        while k < PG_ST_K
                            && staged_wire < budget_rem
                            && win.len() - pos >= frame_len
                        {
                            if u64::from_ne_bytes(win[pos..pos + 8].try_into().unwrap()) != expect8
                                || u32::from_ne_bytes(win[pos + 7..pos + 11].try_into().unwrap())
                                    != expect4
                            {
                                break;
                            }
                            let cand_tail = &win[pos + 5 + tail_rel..pos + frame_len];
                            let eq = if tail_len >= 24 {
                                ((u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) ^ pt_first8)
                                    | (u64::from_ne_bytes(cand_tail[8..16].try_into().unwrap())
                                        ^ pt_second8)
                                    | (u64::from_ne_bytes(
                                        cand_tail[tail_len - 8..].try_into().unwrap(),
                                    ) ^ pt_last8))
                                    == 0
                                    && cand_tail[16..tail_len - 8] == prev_tail[16..tail_len - 8]
                            } else if tail_len >= 16 {
                                ((u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) ^ pt_first8)
                                    | (u64::from_ne_bytes(
                                        cand_tail[tail_len - 8..].try_into().unwrap(),
                                    ) ^ pt_last8))
                                    == 0
                                    && cand_tail[8..tail_len - 8] == prev_tail[8..tail_len - 8]
                            } else if tail_len >= 8 {
                                u64::from_ne_bytes(cand_tail[..8].try_into().unwrap()) == pt_first8
                                    && cand_tail[8..] == prev_tail[8..]
                            } else {
                                cand_tail == prev_tail
                            };
                            if !eq {
                                break;
                            }
                            if c0_mode == 3 {
                                self.st_i64[0][k] = decode_pg_st_i64_cell(
                                    &plan.delivered[0],
                                    &win[pos + 11..pos + 11 + prev_c0_wire],
                                )?;
                            } else {
                                self.st_off[0][k] = (pos + 11) as u32;
                                self.st_len[0][k] = prev_c0_wire as u32;
                            }
                            st_set_bit(&mut self.tail_same_mask, k);
                            pos += frame_len;
                            staged_wire += step_wire;
                            k += 1;
                        }
                    }
                    self.st_rows = k;
                    if k >= PG_ST_K || (k > 0 && staged_wire >= budget_rem) {
                        return Ok((pos, PgStageStop::Full));
                    }
                }
            }
            if self.fr_left == 0 {
                if win.len() - pos < 5 {
                    return Ok((pos, PgStageStop::NeedMore));
                }
                if win[pos] != b'd' {
                    return Ok((pos, PgStageStop::Control));
                }
                let len =
                    u32::from_be_bytes(win[pos + 1..pos + 5].try_into().unwrap()) as usize;
                if len < 4 {
                    return Err(Error::Transfer("copy_out: bad message length".into()));
                }
                pos += 5;
                self.fr_left = len - 4;
                if self.fr_left == 0 {
                    continue;
                }
            }
            let pe = (pos + self.fr_left).min(win.len());
            let rem = &win[pos..pe];
            if rem.len() < 2 {
                if pos + self.fr_left > win.len() {
                    return Ok((pos, PgStageStop::NeedMore));
                }
                let left = self.fr_left;
                self.fr_left = 0;
                self.in_span = false;
                return Ok((pos, PgStageStop::Straddle(left)));
            }
            if prev_can_tail_match && rem.len() >= prev_tup_len && self.fr_left > prev_tup_len {
                let tail_rel = 6 + prev_c0_wire;
                let tail_len = prev_tup_len - tail_rel;
                let head6_eq = u32::from_ne_bytes(rem[..4].try_into().unwrap())
                    == u32::from_ne_bytes(
                        win[prev_tup_off..prev_tup_off + 4].try_into().unwrap(),
                    )
                    && u16::from_ne_bytes([rem[4], rem[5]])
                        == u16::from_ne_bytes([win[prev_tup_off + 4], win[prev_tup_off + 5]]);
                let cand_t = &rem[tail_rel..prev_tup_len];
                let prev_t = &win[prev_tup_off + tail_rel..prev_tup_off + prev_tup_len];
                let tail_eq = if tail_len >= 24 {
                    ((u64::from_ne_bytes(cand_t[..8].try_into().unwrap())
                        ^ u64::from_ne_bytes(prev_t[..8].try_into().unwrap()))
                        | (u64::from_ne_bytes(cand_t[8..16].try_into().unwrap())
                            ^ u64::from_ne_bytes(prev_t[8..16].try_into().unwrap()))
                        | (u64::from_ne_bytes(cand_t[tail_len - 8..].try_into().unwrap())
                            ^ u64::from_ne_bytes(prev_t[tail_len - 8..].try_into().unwrap())))
                        == 0
                        && cand_t[16..tail_len - 8] == prev_t[16..tail_len - 8]
                } else {
                    cand_t == prev_t
                };
                if head6_eq && tail_eq {
                    if c0_is_i64 {
                        self.st_i64[0][k] =
                            decode_pg_st_i64_cell(&plan.delivered[0], &rem[6..6 + prev_c0_wire])?;
                    } else {
                        self.st_off[0][k] = (pos + 6) as u32;
                        self.st_len[0][k] = prev_c0_wire as u32;
                    }
                    st_set_bit(&mut self.tail_same_mask, k);
                    self.fr_left -= prev_tup_len;
                    pos += prev_tup_len;
                    staged_wire += prev_tup_len + col_overhead;
                    self.st_rows = k + 1;
                    continue;
                }
                let _ = tail_len;
            }
            let nc = i16::from_be_bytes([rem[0], rem[1]]);
            if nc == -1 {
                pos += 2;
                self.fr_left -= 2;
                self.in_span = false;
                return Ok((pos, PgStageStop::Trailer));
            }
            if nc as usize != ncols {
                return Err(Error::Transfer(format!(
                    "pg binary COPY: tuple has {nc} fields, expected {ncols}"
                )));
            }

            // Fast non-NULL fused tape pass. Any length mismatch, `-1` NULL, or short
            // remaining slice falls back cleanly to the general per-column loop below.
            let mut r = &rem[2..];
            let mut fell_back = false;
            for &op in &plan.ops {
                match op {
                    PgPqOp::Fixed82488(c) => {
                        if r.len() < 50 {
                            fell_back = true;
                            break;
                        }
                        let h0 = u32::from_be_bytes(r[0..4].try_into().unwrap());
                        let h1 = u32::from_be_bytes(r[12..16].try_into().unwrap());
                        let h2 = u32::from_be_bytes(r[18..22].try_into().unwrap());
                        let h3 = u32::from_be_bytes(r[26..30].try_into().unwrap());
                        let h4 = u32::from_be_bytes(r[38..42].try_into().unwrap());
                        if ((h0 ^ 8) | (h1 ^ 2) | (h2 ^ 4) | (h3 ^ 8) | (h4 ^ 8)) != 0 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[c][k] = i64::from_be_bytes(r[4..12].try_into().unwrap());
                        self.st_i64[c + 1][k] = i16::from_be_bytes([r[16], r[17]]) as i64;
                        self.st_i64[c + 2][k] =
                            i32::from_be_bytes(r[22..26].try_into().unwrap()) as i64;
                        self.st_i64[c + 3][k] = i64::from_be_bytes(r[30..38].try_into().unwrap());
                        self.st_i64[c + 4][k] = i64::from_be_bytes(r[42..50].try_into().unwrap());
                        r = &r[50..];
                    }
                    PgPqOp::Fixed2488(c) => {
                        if r.len() < 38 {
                            fell_back = true;
                            break;
                        }
                        let h0 = u32::from_be_bytes(r[0..4].try_into().unwrap());
                        let h1 = u32::from_be_bytes(r[6..10].try_into().unwrap());
                        let h2 = u32::from_be_bytes(r[14..18].try_into().unwrap());
                        let h3 = u32::from_be_bytes(r[26..30].try_into().unwrap());
                        if ((h0 ^ 2) | (h1 ^ 4) | (h2 ^ 8) | (h3 ^ 8)) != 0 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[c][k] = i16::from_be_bytes([r[4], r[5]]) as i64;
                        self.st_i64[c + 1][k] =
                            i32::from_be_bytes(r[10..14].try_into().unwrap()) as i64;
                        self.st_i64[c + 2][k] = i64::from_be_bytes(r[18..26].try_into().unwrap());
                        self.st_i64[c + 3][k] = i64::from_be_bytes(r[30..38].try_into().unwrap());
                        r = &r[38..];
                    }
                    PgPqOp::FixedBoolDateTs2(c) => {
                        if r.len() < 37 {
                            fell_back = true;
                            break;
                        }
                        let h0 = u32::from_be_bytes(r[0..4].try_into().unwrap());
                        let h1 = u32::from_be_bytes(r[5..9].try_into().unwrap());
                        let h2 = u32::from_be_bytes(r[13..17].try_into().unwrap());
                        let h3 = u32::from_be_bytes(r[25..29].try_into().unwrap());
                        if ((h0 ^ 1) | (h1 ^ 4) | (h2 ^ 8) | (h3 ^ 8)) != 0 {
                            fell_back = true;
                            break;
                        }
                        let days = i32::from_be_bytes(r[9..13].try_into().unwrap());
                        let d_val = decode_pg_date_days(days)?;
                        let u1 = decode_pg_ts_micros(i64::from_be_bytes(
                            r[17..25].try_into().unwrap(),
                        ))?;
                        let u2 = decode_pg_ts_micros(i64::from_be_bytes(
                            r[29..37].try_into().unwrap(),
                        ))?;
                        self.st_i64[c][k] = (r[4] != 0) as i64;
                        self.st_i64[c + 1][k] = d_val;
                        self.st_i64[c + 2][k] = u1;
                        self.st_i64[c + 3][k] = u2;
                        r = &r[37..];
                    }
                    PgPqOp::Int { col, hint_bytes } => match hint_bytes {
                        4 => {
                            if r.len() < 8 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 4 {
                                fell_back = true;
                                break;
                            }
                            self.st_i64[col][k] =
                                i32::from_be_bytes(r[4..8].try_into().unwrap()) as i64;
                            r = &r[8..];
                        }
                        8 => {
                            if r.len() < 12 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 8
                            {
                                fell_back = true;
                                break;
                            }
                            self.st_i64[col][k] = i64::from_be_bytes(r[4..12].try_into().unwrap());
                            r = &r[12..];
                        }
                        2 => {
                            if r.len() < 6 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 2 {
                                fell_back = true;
                                break;
                            }
                            self.st_i64[col][k] = i16::from_be_bytes([r[4], r[5]]) as i64;
                            r = &r[6..];
                        }
                        _ => {
                            fell_back = true;
                            break;
                        }
                    },
                    PgPqOp::F32(col) => {
                        if r.len() < 8 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 4 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[col][k] =
                            u32::from_be_bytes(r[4..8].try_into().unwrap()) as i64;
                        r = &r[8..];
                    }
                    PgPqOp::F64(col) => {
                        if r.len() < 12 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 8 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[col][k] = i64::from_be_bytes(r[4..12].try_into().unwrap());
                        r = &r[12..];
                    }
                    PgPqOp::Bool(col) => {
                        if r.len() < 5 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 1 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[col][k] = (r[4] != 0) as i64;
                        r = &r[5..];
                    }
                    PgPqOp::Date(col) => {
                        if r.len() < 8 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 4 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[col][k] =
                            decode_pg_date_days(i32::from_be_bytes(r[4..8].try_into().unwrap()))?;
                        r = &r[8..];
                    }
                    PgPqOp::Ts(col) => {
                        if r.len() < 12 || u32::from_be_bytes(r[0..4].try_into().unwrap()) != 8 {
                            fell_back = true;
                            break;
                        }
                        self.st_i64[col][k] =
                            decode_pg_ts_micros(i64::from_be_bytes(r[4..12].try_into().unwrap()))?;
                        r = &r[12..];
                    }
                    PgPqOp::Var1(c) => {
                        if let Some(rest) =
                            stage_one_pg_var(r, pe, k, &mut self.st_off[c], &mut self.st_len[c])
                        {
                            r = rest;
                        } else {
                            fell_back = true;
                            break;
                        }
                    }
                    PgPqOp::Var2(c) => {
                        if let Some(r1) =
                            stage_one_pg_var(r, pe, k, &mut self.st_off[c], &mut self.st_len[c])
                        {
                            if let Some(r2) = stage_one_pg_var(
                                r1,
                                pe,
                                k,
                                &mut self.st_off[c + 1],
                                &mut self.st_len[c + 1],
                            ) {
                                r = r2;
                            } else {
                                fell_back = true;
                                break;
                            }
                        } else {
                            fell_back = true;
                            break;
                        }
                    }
                    PgPqOp::Var3(c) => {
                        if let Some(r1) =
                            stage_one_pg_var(r, pe, k, &mut self.st_off[c], &mut self.st_len[c])
                        {
                            if let Some(r2) = stage_one_pg_var(
                                r1,
                                pe,
                                k,
                                &mut self.st_off[c + 1],
                                &mut self.st_len[c + 1],
                            ) {
                                if let Some(r3) = stage_one_pg_var(
                                    r2,
                                    pe,
                                    k,
                                    &mut self.st_off[c + 2],
                                    &mut self.st_len[c + 2],
                                ) {
                                    r = r3;
                                } else {
                                    fell_back = true;
                                    break;
                                }
                            } else {
                                fell_back = true;
                                break;
                            }
                        } else {
                            fell_back = true;
                            break;
                        }
                    }
                    PgPqOp::VarRun { start, count } => {
                        for c in start..start + count {
                            if let Some(rest) =
                                stage_one_pg_var(r, pe, k, &mut self.st_off[c], &mut self.st_len[c])
                            {
                                r = rest;
                            } else {
                                fell_back = true;
                                break;
                            }
                        }
                        if fell_back {
                            break;
                        }
                    }
                }
            }

            if !fell_back {
                let tuple_wire = (pe - pos) - r.len();
                if ncols >= 2 {
                    prev_tup_off = pos;
                    prev_tup_len = tuple_wire;
                    prev_c0_wire = u32::from_be_bytes(rem[2..6].try_into().unwrap()) as usize;
                    prev_can_tail_match = true;
                } else {
                    prev_can_tail_match = false;
                }
                self.fr_left -= tuple_wire;
                pos += tuple_wire;
                staged_wire += tuple_wire + ncols * 2;
                self.st_rows = k + 1;
                continue;
            }

            // General per-column fallback (handles NULLs, non-standard widths, errors, splits).
            let mut fr = &rem[2..];
            let mut incomplete: Option<bool> = None; // Some(true)=NeedMore, Some(false)=Straddle
            let mut row_had_null = false;
            for c in 0..ncols {
                if fr.len() < 4 {
                    incomplete = Some(pos + self.fr_left > win.len());
                    break;
                }
                let len = i32::from_be_bytes([fr[0], fr[1], fr[2], fr[3]]);
                fr = &fr[4..];
                if len < 0 {
                    if len == -1 {
                        st_set_bit(&mut self.col_nulls[c], k);
                        self.has_nulls = true;
                        row_had_null = true;
                        continue;
                    }
                    return Err(Error::Transfer(format!(
                        "pg binary COPY: corrupt field length {len}"
                    )));
                }
                let ulen = len as usize;
                if fr.len() < ulen {
                    incomplete = Some(pos + self.fr_left > win.len());
                    break;
                }
                if plan.col_is_st_i64[c] {
                    self.st_i64[c][k] = decode_pg_st_i64_cell(&plan.delivered[c], &fr[..ulen])?;
                } else {
                    let field_off = pe - fr.len();
                    self.st_off[c][k] = field_off as u32;
                    self.st_len[c][k] = ulen as u32;
                }
                fr = &fr[ulen..];
            }
            if let Some(need_more) = incomplete {
                if need_more {
                    return Ok((pos, PgStageStop::NeedMore));
                }
                let left = self.fr_left;
                self.fr_left = 0;
                self.in_span = false;
                return Ok((pos, PgStageStop::Straddle(left)));
            }
            let tuple_wire = (pe - pos) - fr.len();
            if ncols >= 2 && !row_had_null {
                prev_tup_off = pos;
                prev_tup_len = tuple_wire;
                prev_c0_wire = u32::from_be_bytes(rem[2..6].try_into().unwrap()) as usize;
                prev_can_tail_match = true;
            } else {
                prev_can_tail_match = false;
            }
            self.fr_left -= tuple_wire;
            pos += tuple_wire;
            staged_wire += tuple_wire + ncols * 2;
            self.st_rows = k + 1;
        }
    }
}

/// Per-worker 256-row column-major staging buffer for MySQL binary-protocol rows.
/// Pre-decodes packet framing, NULL bitmaps, temporals, and decimals outside the
/// shared `ParquetEncoder` mutex so each lock hold runs only tight L1 column loops.
#[inline(always)]
fn stage_one_pg_var<'a>(
    r: &'a [u8],
    pe: usize,
    k: usize,
    st_off: &mut [u32; ST_STRIDE],
    st_len: &mut [u32; ST_STRIDE],
) -> Option<&'a [u8]> {
    if r.len() < 4 {
        return None;
    }
    let len = i32::from_be_bytes([r[0], r[1], r[2], r[3]]);
    if len < 0 {
        return None;
    }
    let ulen = len as usize;
    if r.len() < 4 + ulen {
        return None;
    }
    let field_off = pe - r.len() + 4;
    st_off[k] = field_off as u32;
    st_len[k] = ulen as u32;
    Some(&r[4 + ulen..])
}

pub(crate) struct MyParquetStager {
    pub(crate) st_rows: usize,
    pub(crate) has_nulls: bool,
    pub(crate) has_wide: bool,
    pub(crate) col_nulls: Vec<[u64; ST_WORDS]>,
    pub(crate) col_wide: Vec<bool>,
    pub(crate) st_i64: Vec<[i64; ST_STRIDE]>,
    pub(crate) st_i128: Vec<Vec<i128>>,
    pub(crate) st_off: Vec<[u32; ST_STRIDE]>,
    pub(crate) st_len: Vec<[u32; ST_STRIDE]>,
}

impl MyParquetStager {
    pub(crate) fn new(ncols: usize) -> Self {
        Self {
            st_rows: 0,
            has_nulls: false,
            has_wide: false,
            col_nulls: vec![[0; ST_WORDS]; ncols],
            col_wide: vec![false; ncols],
            st_i64: vec![[0; ST_STRIDE]; ncols],
            st_i128: vec![Vec::new(); ncols],
            st_off: vec![[0; ST_STRIDE]; ncols],
            st_len: vec![[0; ST_STRIDE]; ncols],
        }
    }

    #[inline]
    pub(crate) fn set_null(&mut self, col: usize, k: usize) {
        st_set_bit(&mut self.col_nulls[col], k);
        self.has_nulls = true;
    }

    #[inline]
    pub(crate) fn ensure_wide(&mut self, col: usize, k: usize) -> &mut [i128] {
        if self.st_i128[col].len() < MY_ST_K {
            self.st_i128[col].resize(MY_ST_K, 0);
        }
        if !self.col_wide[col] {
            for prev in 0..k {
                self.st_i128[col][prev] = self.st_i64[col][prev] as i128;
            }
            self.col_wide[col] = true;
            self.has_wide = true;
        }
        &mut self.st_i128[col]
    }

    #[inline]
    pub(crate) fn reset(&mut self) {
        self.st_rows = 0;
        if self.has_nulls {
            self.col_nulls.fill([0; ST_WORDS]);
            self.has_nulls = false;
        }
        if self.has_wide {
            self.col_wide.fill(false);
            self.has_wide = false;
        }
    }
}

/// Per-loader `PGCOPY` stream cursor for [`Loader::send`] when multiple reader
/// workers share a single [`ParquetEncoder`]. Each worker owns its own header,
/// trailer and split-tuple buffer, handing only complete tuples into the shared
/// encoder under lock.
#[derive(Default)]
pub(crate) struct PgCopyCursor {
    buf: Vec<u8>,
    pos: usize,
    header_done: bool,
    finished: bool,
}

pub(crate) struct ParquetEncoder {
    delivered: Vec<Delivered>,
    pg_plan: Arc<PgPqPlan>,
    schema: Arc<Type>,
    schema_descr: SchemaDescPtr,
    props: Arc<WriterProperties>,
    pub(crate) dict_mode: DictMode,
    lane: ParquetLane,
    /// Per column: dictionary on? Decided at the first row group, with a 2-strike
    /// per-row-group overflow fallback to `PLAIN` if subsequent high-cardinality
    /// spans exceed `distinct > rows / 5`.
    dict: Option<Vec<bool>>,
    file_dict: Vec<bool>,
    dict_spill_streak: Vec<u8>,
    /// Per column: cached Snappy compressibility decision (`Some(true)` = skip Snappy).
    skip_snappy: Vec<Option<bool>>,
    writer_opened: bool,
    direct_mode: bool,
    direct_off: u64,
    direct_rows: i64,
    direct_rgs: Vec<RowGroupMetaData>,
    writer: Option<SerializedFileWriter<SharedBuf>>,
    pub(crate) out: SharedBuf,
    cols: Vec<ColBuf>,
    /// Definition levels, per column, materialised only once the column
    /// holds a NULL in this row group (until then it is empty and the writer
    /// gets a prefix of `ones`): a NOT NULL-in-practice column no longer pays
    /// a Vec<i16> push per cell (round I, profile-led).
    defs: Vec<Vec<i16>>,
    /// Rows in the open row group.
    nrows: usize,
    /// All-ones definition levels, grown to the largest row group (fallback writers).
    ones: Vec<i16>,
    // -- COPY framing state (bounds-first; see module docs)
    buf: Vec<u8>,
    pos: usize,
    header_done: bool,
    finished: bool,
    // -- cursor watermark tracking (col index, numeric compare)
    cursor: Option<(usize, bool)>,
    pub(crate) wm: Option<String>,
    // -- row-group bound, enforced per row (see `try_tuple`/`push`)
    /// The flush bound in resident bytes: the planner's rung.
    rg_bytes: usize,
    /// Logical uncompressed wire-byte safety cap (20 MiB for `Mib8`,
    /// exact `rg_bytes` for `RowGroup::Test`).
    wire_rg_cap: usize,
    /// Per-row-group row count safety cap (`1 << 19` for `Mib8`, `usize::MAX` for tests)
    /// so nullable `defs: Vec<i16>` never grows unbounded on all-constant dictionary tables.
    max_rg_rows: usize,
    group_bytes: usize,
    /// Plain logical bytes accumulated in the open row group so a highly
    /// repetitive dictionary-encoded column still cuts row groups at `rg_bytes`
    /// uncompressed logical size rather than packing millions of rows into one group.
    wire_rg_bytes: usize,
    // -- merge-key companion: a 1..K-column parquet file written in lockstep
    // with the data file, row group by row group. Nothing survives a flush,
    // so a merge's memory is flat in the delta (I4).
    pub(crate) key_file: Option<KeyFile>,
    /// Per-column file-level statistics (`value_count`, `null_count`, `nan_count`,
    /// 16-char/16-byte truncated `min_max`) accumulated once per row group in O(ncols)
    /// RAM (`< 1 KiB`) and drained by Iceberg sinks after `finish_file()`.
    file_stats: Vec<FileColStats>,
    /// Per column: the destination declares it REQUIRED, so a NULL refuses
    /// the load (empty: every column optional, the tables apitap creates).
    required: Vec<bool>,
    /// Reused per flush for fallback writers (`DictMode::Always` / `int_encoding=delta`).
    scratch: Vec<ByteArray>,
    scratch_fixed: Vec<FixedLenByteArray>,
    /// Reused Snappy + direct page assembly scratch (`pqfast`).
    fast_scratch: FastPageScratch,
    /// Arena thaws this file: (capacity reused, fresh buffer because a slice
    /// was still held). Printed per file under APITAP_DEBUG; a test asserts
    /// the fallback stays 0.
    pub(crate) thaws: (u64, u64),
    row_groups: u64,
    total_row_groups: u64,
    /// Merge only (round I F1): the rows AT the running cursor max — their
    /// count and an order-independent hash (wrapping sum of each raw COPY
    /// tuple's MD5), so an idle merge that re-reads exactly the stored
    /// boundary rows can commit nothing. Tuples wait unhashed in
    /// `tie_pending` (ends in `tie_ends`): a rising cursor replaces the max
    /// on most rows, and a superseded group is dropped without hashing.
    tie_on: bool,
    tie: (u64, u128),
    tie_pending: Vec<u8>,
    tie_ends: Vec<usize>,
}

/// Hash folded per tuple; `tie_pending` folds above this many bytes.
const TIE_FOLD: usize = 256 << 10;

/// Per-column file-level statistics accumulated once per row group during
/// Parquet encoding (O(ncols) RAM, `< 1 KiB` total), used to populate
/// Iceberg v2 manifest `DataFile` bounds & counts.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct FileColStats {
    pub(crate) value_count: u64,
    pub(crate) null_count: u64,
    pub(crate) nan_count: Option<u64>,
    pub(crate) min_max: Option<ColMinMax>,
}

/// File-level min/max bounds for a single column, already normalized and
/// truncated to Iceberg's 16-char UTF-8 / 16-byte binary bound convention.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ColMinMax {
    Bool(bool, bool),
    I32(i32, i32),
    I64(i64, i64),
    F32(f32, f32),
    F64(f64, f64),
    Dec128 {
        min: i128,
        max: i128,
        precision: u32,
        scale: u32,
    },
    Utf8 {
        min: String,
        max: Option<String>,
    },
    Binary {
        min: Vec<u8>,
        max: Option<Vec<u8>>,
    },
}

const BOUND_TRUNC_LEN: usize = 16;

#[inline]
fn norm_f32(v: f32) -> f32 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

#[inline]
fn norm_f64(v: f64) -> f64 {
    if v == 0.0 {
        0.0
    } else {
        v
    }
}

/// Truncate a UTF-8 string to at most `max_chars` Unicode scalar values for an
/// Iceberg lower bound (`<=` the original string in UTF-8 lexicographic order).
pub(crate) fn truncate_utf8_lower(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// Truncate a UTF-8 string to at most `max_chars` Unicode scalar values and,
/// when truncated, increment the rightmost scalar `< U+10FFFF` (skipping the
/// surrogate range `U+D800..=U+DFFF`) so the result is strictly `>` the
/// original string. Returns `None` if all `max_chars` code points are `U+10FFFF`.
pub(crate) fn truncate_utf8_upper(s: &str, max_chars: usize) -> Option<String> {
    let mut chars: Vec<char> = Vec::with_capacity(max_chars);
    let mut iter = s.chars();
    for _ in 0..max_chars {
        match iter.next() {
            Some(c) => chars.push(c),
            None => return Some(chars.into_iter().collect()),
        }
    }
    if iter.next().is_none() {
        return Some(chars.into_iter().collect());
    }
    while let Some(c) = chars.pop() {
        let cp = c as u32;
        if cp < 0x10_FFFF {
            let next_cp = if cp == 0xD7FF { 0xE000 } else { cp + 1 };
            if let Some(nc) = char::from_u32(next_cp) {
                chars.push(nc);
                return Some(chars.into_iter().collect());
            }
        }
    }
    None
}

/// Truncate a byte slice to at most `max_bytes` for an Iceberg binary lower bound.
pub(crate) fn truncate_binary_lower(b: &[u8], max_bytes: usize) -> Vec<u8> {
    b[..b.len().min(max_bytes)].to_vec()
}

/// Truncate a byte slice to at most `max_bytes` and, when truncated, increment
/// the rightmost byte `< 0xFF` so the result is strictly `>` the original.
/// Returns `None` if all `max_bytes` leading bytes are `0xFF`.
pub(crate) fn truncate_binary_upper(b: &[u8], max_bytes: usize) -> Option<Vec<u8>> {
    if b.len() <= max_bytes {
        return Some(b.to_vec());
    }
    let mut out = b[..max_bytes].to_vec();
    while let Some(last) = out.pop() {
        if last < 0xFF {
            out.push(last + 1);
            return Some(out);
        }
    }
    None
}

/// A 1..K-column parquet key companion written IN LOCKSTEP with the data file.
/// Every data row group is followed by a key row group built from the same
/// builders (`cols[kc]`), before the builders clear. Nothing is copied and
/// nothing survives a flush.
pub(crate) struct KeyFile {
    pub(crate) cols: Vec<usize>,
    /// `group("schema"){ parquet_field(&names[kc], &delivered[kc], id) ... }`,
    /// id = ids[kc] or kc+1 — the data column's own fn, so the two schemas
    /// cannot drift.
    schema: Arc<Type>,
    schema_descr: SchemaDescPtr,
    direct_off: u64,
    direct_rgs: Vec<RowGroupMetaData>,
    writer: Option<SerializedFileWriter<SharedBuf>>,
    pub(crate) out: SharedBuf,
    /// Rows in the OPEN key file; reset when `finish_file` closes it.
    rows: u64,
    skip_snappy: Vec<Option<bool>>,
}

impl ParquetEncoder {
    /// The Iceberg destination's `int_encoding=delta` opt-in: int-like
    /// columns that take no dictionary are written DELTA_BINARY_PACKED.
    /// Ignored on a lane that may not write DELTA and under the always-
    /// dictionary A/B mode; `false` leaves the mode as it is.
    pub(crate) fn int_delta(&mut self, on: bool) {
        if let DictMode::Adaptive { delta, .. } = &mut self.dict_mode {
            if on && self.lane.delta_ok() {
                *delta = true;
            }
        }
    }

    /// Track the tie at the cursor max (merge; see `tie`).
    pub(crate) fn track_ties(&mut self) {
        self.tie_on = true;
    }

    fn fold_tie(&mut self) {
        use md5::Digest;
        let mut start = 0;
        for &end in &self.tie_ends {
            let h = md5::Md5::digest(&self.tie_pending[start..end]);
            self.tie.1 = self
                .tie
                .1
                .wrapping_add(u128::from_be_bytes(h.into()));
            start = end;
        }
        self.tie_pending.clear();
        self.tie_ends.clear();
    }

    /// (rows at the max cursor value this encoder saw, their tuple hash).
    pub(crate) fn tie(&mut self) -> (u64, u128) {
        self.fold_tie();
        self.tie
    }

    /// The dictionary choice per column, once made (`None` before the first
    /// row group).
    #[cfg(test)]
    pub(crate) fn dict_choice(&self) -> Option<&[bool]> {
        self.dict.as_deref()
    }

    pub(crate) fn new(
        names: Vec<String>,
        delivered: Vec<Delivered>,
        cursor: Option<(usize, bool)>,
        row_group: RowGroup,
    ) -> Result<Self> {
        Self::new_ext(names, delivered, cursor, None, None, row_group, ParquetLane::Plain)
    }

    /// `ids`: explicit parquet field ids (Iceberg tables that already exist own
    /// their ids; ordinal 1..N otherwise). `key_col`: column mirrored into the
    /// streamed key companion ([`Self::key_file`]); a NULL in it is an error.
    /// `row_group`: the planner-priced bound the builders flush at (per row,
    /// not per input chunk).
    /// The destination's REQUIRED fields, by column: a NULL in one fails
    /// the load instead of landing under a NOT NULL (deep review 2, N27).
    pub(crate) fn require(&mut self, required: &[bool]) {
        self.required = required.to_vec();
    }

    pub(crate) fn new_ext(
        names: Vec<String>,
        delivered: Vec<Delivered>,
        cursor: Option<(usize, bool)>,
        ids: Option<Vec<i32>>,
        key_cols: Option<Vec<usize>>,
        row_group: RowGroup,
        layout: ParquetLane,
    ) -> Result<Self> {
        if let Some(ids) = &ids {
            if ids.len() != names.len() {
                return Err(Error::Transfer(format!(
                    "parquet schema: {} field ids for {} columns",
                    ids.len(),
                    names.len()
                )));
            }
        }
        let key_file = match key_cols {
            None => None,
            Some(kcols) => {
                if kcols.is_empty() {
                    return Err(Error::InvalidInput(
                        "merge key column list cannot be empty".into(),
                    ));
                }
                let mut key_fields = Vec::with_capacity(kcols.len());
                for &i in &kcols {
                    // The type gate is shared with the Iceberg CDC delete file.
                    merge_key_ok(&delivered[i])?;
                    let id = ids.as_ref().map_or(i as i32 + 1, |v| v[i]);
                    key_fields.push(parquet_field(&names[i], &delivered[i], id, layout)?);
                }
                let schema = Arc::new(
                    Type::group_type_builder("schema")
                        .with_fields(key_fields)
                        .build()
                        .map_err(|e| Error::Transfer(format!("parquet key schema: {e}")))?,
                );
                let schema_descr = Arc::new(SchemaDescriptor::new(schema.clone()));
                let klen = kcols.len();
                Some(KeyFile {
                    cols: kcols,
                    schema,
                    schema_descr,
                    direct_off: 0,
                    direct_rgs: Vec::new(),
                    writer: None,
                    out: SharedBuf::default(),
                    rows: 0,
                    skip_snappy: vec![None; klen],
                })
            }
        };
        let fields: Vec<Arc<Type>> = names
            .iter()
            .zip(delivered.iter())
            .enumerate()
            .map(|(i, (n, d))| {
                let id = ids.as_ref().map_or(i as i32 + 1, |v| v[i]);
                parquet_field(n, d, id, layout)
            })
            .collect::<Result<_>>()?;
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .map_err(|e| Error::Transfer(format!("parquet schema: {e}")))?,
        );
        let schema_descr = Arc::new(SchemaDescriptor::new(schema.clone()));
        let props = Arc::new(base_props().build());
        let ncols = delivered.len();
        let pg_plan = Arc::new(PgPqPlan::compile(&delivered));
        let cols = delivered.iter().map(|d| ColBuf::new(d, layout)).collect();
        let defs = vec![Vec::new(); ncols];
        let enc = Self {
            delivered,
            pg_plan,
            schema,
            schema_descr,
            props,
            lane: layout,
            dict_mode: match dict_mode_default() {
                DictMode::Adaptive { delta, delta_text } => DictMode::Adaptive {
                    delta: delta && layout.delta_ok(),
                    delta_text: delta_text && layout.delta_ok(),
                },
                always => always,
            },
            dict: None,
            file_dict: vec![false; ncols],
            dict_spill_streak: vec![0; ncols],
            skip_snappy: vec![None; ncols],
            writer_opened: false,
            direct_mode: false,
            direct_off: 0,
            direct_rows: 0,
            direct_rgs: Vec::new(),
            writer: None,
            out: SharedBuf::default(),
            cols,
            defs,
            nrows: 0,
            ones: Vec::new(),
            buf: Vec::new(),
            pos: 0,
            header_done: false,
            finished: false,
            cursor,
            wm: None,
            rg_bytes: row_group.bytes(),
            wire_rg_cap: row_group.wire_cap_bytes(),
            max_rg_rows: row_group.max_rows(),
            group_bytes: 0,
            wire_rg_bytes: 0,
            key_file,
            file_stats: vec![FileColStats::default(); ncols],
            required: Vec::new(),
            scratch: Vec::new(),
            scratch_fixed: Vec::new(),
            fast_scratch: FastPageScratch::new_snappy()?,
            thaws: (0, 0),
            row_groups: 0,
            total_row_groups: 0,
            tie_on: false,
            tie: (0, 0),
            tie_pending: Vec::new(),
            tie_ends: Vec::new(),
        };
        Ok(enc)
    }

    #[inline]
    pub(crate) fn ncols(&self) -> usize {
        self.cols.len()
    }

    #[inline]
    fn is_key_col(&self, i: usize) -> bool {
        self.key_file.as_ref().is_some_and(|k| k.cols.contains(&i))
    }

    /// Drain and reset the per-column file statistics accumulated across all
    /// row groups of the just-finished file. Call right after `finish_file()`.
    pub(crate) fn take_file_stats(&mut self) -> Vec<FileColStats> {
        let n = self.cols.len();
        std::mem::replace(&mut self.file_stats, vec![FileColStats::default(); n])
    }

    #[inline]
    pub(crate) fn can_direct_mysql(&self) -> bool {
        !self.tie_on
    }

    #[inline]
    pub(crate) fn can_batch_mysql(&self) -> bool {
        self.cursor.is_none() && !self.tie_on
    }

    #[inline]
    pub(crate) fn can_batch_pg(&self) -> bool {
        self.cursor.is_none() && !self.tie_on
    }

    #[inline]
    pub(crate) fn pg_plan(&self) -> Arc<PgPqPlan> {
        self.pg_plan.clone()
    }

    #[inline(always)]
    fn wire_rg_cap(&self) -> usize {
        self.wire_rg_cap
    }

    #[inline]
    pub(crate) fn rg_budget_rem(&self) -> usize {
        let res_rem = self.rg_bytes.saturating_sub(self.group_bytes);
        let wire_rem = self.wire_rg_cap().saturating_sub(self.wire_rg_bytes);
        res_rem.min(wire_rem)
    }

    #[inline]
    pub(crate) fn nrows_buffered(&self) -> usize {
        self.nrows
    }

    #[inline]
    pub(crate) fn cursor_info(&self) -> Option<(usize, bool, &Delivered)> {
        self.cursor.map(|(i, num)| (i, num, &self.delivered[i]))
    }

    #[inline]
    pub(crate) fn update_watermark_str(&mut self, v: String, numeric: bool) {
        let replace = match &self.wm {
            None => true,
            Some(cur) => crate::plan::wm_cmp(&v, cur, numeric) == std::cmp::Ordering::Greater,
        };
        if replace {
            self.wm = Some(v);
        }
    }

    /// Writers open lazily, at a file's first row group, so the adaptive
    /// dictionary choice (made once per encoder, on its first row group)
    /// is in the properties before a column chunk exists. A first file that
    /// closed with 0 rows would decide PLAIN for every later file (empty
    /// buffers want no dictionary); no loader reaches that today — each one
    /// stops after a 0-row file — so do not open a writer on empty buffers.
    fn open_writer(&mut self) -> Result<()> {
        if self.dict.is_none() {
            let dict: Vec<bool> = match self.dict_mode {
                DictMode::Always => vec![true; self.cols.len()],
                DictMode::Adaptive { .. } => self.cols.iter().map(ColBuf::wants_dict).collect(),
            };
            self.dict = Some(dict);
        }
        let dict = self.dict.as_ref().expect("dict initialized");
        let mut b = base_props();
        if let DictMode::Adaptive { delta, delta_text } = self.dict_mode {
            for (i, f) in self.schema.get_fields().iter().enumerate() {
                if dict[i] {
                    continue;
                }
                let path = ColumnPath::from(f.name());
                b = b.set_column_dictionary_enabled(path.clone(), false);
                if delta && self.cols[i].int_like() {
                    b = b.set_column_encoding(path, Encoding::DELTA_BINARY_PACKED);
                } else if delta_text && matches!(self.cols[i], ColBuf::Bytes(_)) {
                    b = b.set_column_encoding(path, Encoding::DELTA_LENGTH_BYTE_ARRAY);
                }
            }
        }
        self.file_dict.clone_from(dict);
        self.props = Arc::new(b.build());
        self.direct_mode = matches!(
            self.dict_mode,
            DictMode::Adaptive {
                delta: false,
                delta_text: false
            }
        );
        if self.direct_mode {
            self.writer = None;
            self.direct_off = 0;
            self.direct_rows = 0;
            self.direct_rgs.clear();
            if let Some(k) = &mut self.key_file {
                k.writer = None;
                k.direct_off = 0;
                k.direct_rgs.clear();
            }
        } else {
            self.writer = Some(
                SerializedFileWriter::new(self.out.clone(), self.schema.clone(), self.props.clone())
                    .map_err(|e| Error::Transfer(format!("parquet writer: {e}")))?,
            );
            if let Some(k) = &mut self.key_file {
                k.writer = Some(
                    SerializedFileWriter::new(k.out.clone(), k.schema.clone(), self.props.clone())
                        .map_err(|e| Error::Transfer(format!("parquet key writer: {e}")))?,
                );
            }
        }
        self.writer_opened = true;
        Ok(())
    }

    /// Feed COPY bytes; returns rows completed in this call. Flushes a row
    /// group into `out` whenever the builders reach the priced bound — checked
    /// per ROW, so one wide input chunk cannot build a group many times over.
    ///
    /// Tuples are decoded straight from `input`; only a tuple split across
    /// two chunks (and the stream header) passes through `buf`, completed
    /// from the next chunk's head in growing steps. 0.68.0 copied every chunk
    /// into `buf` first: ~4 GB of memcpy per 10M-row replace (round I, E1
    /// profile: memmove ~10% of the cage CPU).
    pub(crate) fn push(&mut self, input: &[u8]) -> Result<u64> {
        let mut input = input;
        let mut rows = 0u64;
        if !self.header_done {
            // Only the header's own bytes pass through `buf` (19 + the
            // extension area); the tuples behind it decode from `input`.
            loop {
                let want = if self.buf.len() < 19 {
                    19
                } else {
                    if &self.buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                        return Err(Error::Transfer("pg binary COPY: bad header".into()));
                    }
                    19 + u32::from_be_bytes(self.buf[15..19].try_into().unwrap()) as usize
                };
                if self.buf.len() >= want {
                    break;
                }
                let take = (want - self.buf.len()).min(input.len());
                if take == 0 {
                    return Ok(0);
                }
                self.buf.extend_from_slice(&input[..take]);
                input = &input[take..];
            }
            self.buf.clear();
            self.pos = 0;
            self.header_done = true;
        }
        if self.pos == self.buf.len() {
            self.buf.clear();
            self.pos = 0;
        }
        if self.pos < self.buf.len() {
            // Bytes held over (the header's chunk, or a split tuple): parse
            // them with just enough of `input` appended to finish the tuple.
            self.buf.drain(..self.pos);
            self.pos = 0;
            // Invariant: buf = `prior` held bytes ++ input[..fed].
            let mut prior = self.buf.len();
            let mut fed = 0usize;
            let mut step = 64usize << 10;
            loop {
                let buf = std::mem::take(&mut self.buf);
                let r = self.parse(&buf);
                self.buf = buf;
                let (used, n) = r?;
                rows += n;
                if used >= prior {
                    // The held tuple completed: resume `input` where the
                    // last whole tuple ended.
                    input = &input[used - prior..];
                    self.buf.clear();
                    break;
                }
                self.buf.drain(..used);
                prior -= used;
                if self.finished {
                    // The trailer was in the held bytes: whatever is left
                    // is past it (checked below).
                    input = &input[fed..];
                    break;
                }
                if fed == input.len() {
                    return Ok(rows); // all of `input` is held; wait for more
                }
                let to = (fed + step).min(input.len());
                self.buf.extend_from_slice(&input[fed..to]);
                fed = to;
                step = step.saturating_mul(2);
            }
        }
        // Bytes past the trailer were never parsed: rows after a stray
        // mid-stream trailer vanished, and the row count agreed with the loss
        // (P2). No producer sends them; refuse if one ever does.
        let trailing = |n: usize| {
            Err(Error::Transfer(format!(
                "pg binary COPY: {n} bytes after the trailer"
            )))
        };
        if self.finished {
            let n = input.len() + self.buf.len();
            return if n > 0 { trailing(n) } else { Ok(rows) };
        }
        if !input.is_empty() {
            let (used, n) = self.parse(input)?;
            rows += n;
            if self.finished && used < input.len() {
                return trailing(input.len() - used);
            }
            if used < input.len() {
                if self.buf.capacity() == 0 {
                    self.buf.reserve(64 << 10);
                }
                self.buf.extend_from_slice(&input[used..]);
            }
        }
        Ok(rows)
    }

    /// Per-loader twin of [`Self::push`] using `cur` instead of `self`'s stream
    /// state so multiple readers sharing one `ParquetEncoder` never mix split
    /// tuples or trip over each other's stream header/trailer.
    pub(crate) fn push_via_cursor(&mut self, cur: &mut PgCopyCursor, mut input: &[u8]) -> Result<u64> {
        let mut rows = 0u64;
        if !cur.header_done {
            loop {
                let want = if cur.buf.len() < 19 {
                    19
                } else {
                    if &cur.buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                        return Err(Error::Transfer("pg binary COPY: bad header".into()));
                    }
                    19 + u32::from_be_bytes(cur.buf[15..19].try_into().unwrap()) as usize
                };
                if cur.buf.len() >= want {
                    break;
                }
                let take = (want - cur.buf.len()).min(input.len());
                if take == 0 {
                    return Ok(0);
                }
                cur.buf.extend_from_slice(&input[..take]);
                input = &input[take..];
            }
            cur.buf.clear();
            cur.pos = 0;
            cur.header_done = true;
        }
        if cur.pos == cur.buf.len() {
            cur.buf.clear();
            cur.pos = 0;
        }
        if cur.pos < cur.buf.len() {
            cur.buf.drain(..cur.pos);
            cur.pos = 0;
            let mut prior = cur.buf.len();
            let mut fed = 0usize;
            let mut step = 64usize << 10;
            loop {
                let (used, n) = self.parse_with_fin(&cur.buf, &mut cur.finished)?;
                rows += n;
                if used >= prior {
                    input = &input[used - prior..];
                    cur.buf.clear();
                    break;
                }
                cur.buf.drain(..used);
                prior -= used;
                if cur.finished {
                    input = &input[fed..];
                    break;
                }
                if fed == input.len() {
                    return Ok(rows);
                }
                let to = (fed + step).min(input.len());
                cur.buf.extend_from_slice(&input[fed..to]);
                fed = to;
                step = step.saturating_mul(2);
            }
        }
        let trailing = |n: usize| {
            Err(Error::Transfer(format!(
                "pg binary COPY: {n} bytes after the trailer"
            )))
        };
        if cur.finished {
            let n = input.len() + cur.buf.len();
            return if n > 0 { trailing(n) } else { Ok(rows) };
        }
        if !input.is_empty() {
            let (used, n) = self.parse_with_fin(input, &mut cur.finished)?;
            rows += n;
            if cur.finished && used < input.len() {
                return trailing(input.len() - used);
            }
            cur.buf.extend_from_slice(&input[used..]);
        }
        Ok(rows)
    }

    fn parse_with_fin(&mut self, b: &[u8], finished: &mut bool) -> Result<(usize, u64)> {
        let (mut off, mut rows) = (0usize, 0u64);
        let wire_cap = self.wire_rg_cap();
        while !*finished {
            match self.try_tuple(&b[off..])? {
                Some((consumed, trailer)) => {
                    off += consumed;
                    if trailer {
                        *finished = true;
                    } else {
                        rows += 1;
                        if self.group_bytes >= self.rg_bytes
                            || self.wire_rg_bytes >= wire_cap
                            || self.nrows >= self.max_rg_rows
                        {
                            self.flush_row_group()?;
                        }
                    }
                }
                None => break,
            }
        }
        Ok((off, rows))
    }

    /// Decode every whole tuple at the head of `b`; returns (bytes consumed,
    /// rows). Stops at an incomplete tuple or the trailer.
    fn parse(&mut self, b: &[u8]) -> Result<(usize, u64)> {
        let (mut off, mut rows) = (0usize, 0u64);
        let wire_cap = self.wire_rg_cap();
        while !self.finished {
            match self.try_tuple(&b[off..])? {
                Some((consumed, trailer)) => {
                    off += consumed;
                    if trailer {
                        self.finished = true;
                    } else {
                        rows += 1;
                        // Per ROW: `try_tuple` already added this row's
                        // resident bytes, so the bound holds no matter how
                        // many rows one input chunk carries.
                        if self.group_bytes >= self.rg_bytes
                            || self.wire_rg_bytes >= wire_cap
                            || self.nrows >= self.max_rg_rows
                        {
                            self.flush_row_group()?;
                        }
                    }
                }
                None => break,
            }
        }
        Ok((off, rows))
    }

    /// Bounds-first: prove the tuple complete, then decode. `Ok(None)` =
    /// incomplete (wait for more input, nothing consumed or emitted).
    fn try_tuple(&mut self, b: &[u8]) -> Result<Option<(usize, bool)>> {
        if b.len() < 2 {
            return Ok(None);
        }
        let ncols = i16::from_be_bytes(b[..2].try_into().unwrap());
        if ncols == -1 {
            return Ok(Some((2, true)));
        }
        if ncols as usize != self.cols.len() {
            return Err(Error::Transfer(format!(
                "pg binary COPY: tuple has {ncols} fields, expected {}",
                self.cols.len()
            )));
        }
        // Pass 1: bounds walk.
        let mut off = 2usize;
        for _ in 0..self.cols.len() {
            if b.len() < off + 4 {
                return Ok(None);
            }
            let len = i32::from_be_bytes(b[off..off + 4].try_into().unwrap());
            off += 4;
            if len < -1 {
                return Err(Error::Transfer(format!(
                    "pg binary COPY: corrupt field length {len}"
                )));
            }
            if len > 0 {
                if b.len() < off + len as usize {
                    return Ok(None);
                }
                off += len as usize;
            }
        }
        // Pass 2: decode (complete by construction).
        let mut o = 2usize;
        // Where this row's cursor stands against the running max.
        let mut at_max: Option<std::cmp::Ordering> = None;
        for i in 0..self.cols.len() {
            let len = i32::from_be_bytes(b[o..o + 4].try_into().unwrap());
            o += 4;
            if len == -1 {
                if self.is_key_col(i) {
                    return Err(Error::Transfer(
                        "merge key column contains NULL — a merge key must \
                         identify its row"
                            .into(),
                    ));
                }
                if self.required.get(i).copied().unwrap_or(false) {
                    return Err(Error::InvalidInput(format!(
                        "column '{}' is REQUIRED in the destination table and a source row \
                         holds NULL in it — written anyway, readers would trust a NOT NULL \
                         that does not hold. Fill the NULLs in a source view (COALESCE), or \
                         make the column optional in the destination",
                        self.schema.get_fields()[i].name()
                    )));
                }
                if self.defs[i].is_empty() {
                    // First NULL in this row group: the rows before were set.
                    self.defs[i].resize(self.nrows, 1);
                }
                self.defs[i].push(0);
                self.group_bytes += 2; // the definition level vector's entry
                self.wire_rg_bytes += 2;
                continue;
            }
            let f = &b[o..o + len as usize];
            o += len as usize;
            // +2: a definition level, charged whether or not it is
            // materialised (the model stays on the safe side).
            let (res_add, wire_add) = self.cols[i].push_pg(f, &self.delivered[i])?;
            self.group_bytes += res_add + 2;
            self.wire_rg_bytes += wire_add + 2;
            if !self.defs[i].is_empty() {
                self.defs[i].push(1);
            }
            if let Some((idx, numeric)) = self.cursor {
                if i == idx {
                    let v = render_cursor(&self.delivered[i], f)?;
                    // Same order as `wm_max`: a new value replaces the max
                    // only when strictly greater.
                    let ord = match &self.wm {
                        None => std::cmp::Ordering::Greater,
                        Some(cur) => crate::plan::wm_cmp(&v, cur, numeric),
                    };
                    if ord == std::cmp::Ordering::Greater {
                        self.wm = Some(v);
                    }
                    at_max = Some(ord);
                }
            }
        }
        let prev_rows = self.nrows;
        self.nrows += 1;
        if self.total_row_groups > 0 && (prev_rows >> 11) != (self.nrows >> 11) {
            self.check_mid_group_dict_spills();
        }
        if self.tie_on {
            match at_max {
                Some(std::cmp::Ordering::Greater) => {
                    self.tie = (0, 0);
                    self.tie_pending.clear();
                    self.tie_ends.clear();
                }
                Some(std::cmp::Ordering::Equal) => {}
                // Below the max, or a NULL cursor: not a boundary row.
                _ => return Ok(Some((off, false))),
            }
            self.tie.0 += 1;
            self.tie_pending.extend_from_slice(&b[..off]);
            self.tie_ends.push(self.tie_pending.len());
            if self.tie_pending.len() > TIE_FOLD {
                self.fold_tie();
            }
        }
        Ok(Some((off, false)))
    }

    /// Stage one binary-mode Postgres CDC `Tuple` (`pgoutput` `binary 'true'`,
    /// send-format bytes) directly into the columnar builders without building
    /// an intermediate `PGCOPY` buffer. Flushes a row group whenever the
    /// configured row-group memory/row bound is reached.
    pub(crate) fn push_pg_tuple(&mut self, row: &crate::wire::pgoutput::Tuple) -> Result<()> {
        use crate::wire::pgoutput::Cellv;
        if row.len() != self.cols.len() {
            return Err(Error::Transfer(format!(
                "log_based: parquet encoder expected {} columns, got {}",
                self.cols.len(),
                row.len()
            )));
        }
        for (i, cell) in row.views().enumerate() {
            match cell {
                Cellv::Null => {
                    if self.is_key_col(i) {
                        return Err(Error::Transfer(
                            "merge key column contains NULL — a merge key must \
                             identify its row"
                                .into(),
                        ));
                    }
                    if self.required.get(i).copied().unwrap_or(false) {
                        return Err(Error::InvalidInput(format!(
                            "column '{}' is REQUIRED in the destination table and a source row \
                             holds NULL in it — written anyway, readers would trust a NOT NULL \
                             that does not hold. Fill the NULLs in a source view (COALESCE), or \
                             make the column optional in the destination",
                            self.schema.get_fields()[i].name()
                        )));
                    }
                    if self.defs[i].is_empty() {
                        self.defs[i].resize(self.nrows, 1);
                    }
                    self.defs[i].push(0);
                    self.group_bytes += 2;
                    self.wire_rg_bytes += 2;
                }
                Cellv::Text(f) => {
                    let (res_add, wire_add) = self.cols[i].push_pg(f, &self.delivered[i])?;
                    self.group_bytes += res_add + 2;
                    self.wire_rg_bytes += wire_add + 2;
                    if !self.defs[i].is_empty() {
                        self.defs[i].push(1);
                    }
                }
                Cellv::UnchangedToast => {
                    return Err(Error::Transfer(
                        "log_based: unchanged-TOAST cell reached the parquet encoder — bug".into(),
                    ));
                }
            }
        }
        let prev_rows = self.nrows;
        self.nrows += 1;
        if self.total_row_groups > 0 && (prev_rows >> 11) != (self.nrows >> 11) {
            self.check_mid_group_dict_spills();
        }
        let wire_cap = self.wire_rg_cap();
        if self.group_bytes >= self.rg_bytes
            || self.wire_rg_bytes >= wire_cap
            || self.nrows >= self.max_rg_rows
        {
            self.flush_row_group()?;
        }
        Ok(())
    }

    /// Decode and push one non-NULL text-encoded CDC cell directly into
    /// `self.cols[i]` without building an intermediate `PgCopyBinary` buffer
    /// or Postgres base-10000 `NUMERIC` wire representation.
    fn push_text_cell_inner(&mut self, i: usize, t: &[u8], is_mysql: bool) -> Result<()> {
        let bad_cell = |what: &str| {
            Error::Transfer(format!(
                "log_based: {what} value '{}' didn't parse for the iceberg lane",
                String::from_utf8_lossy(t)
            ))
        };
        let as_str = || {
            std::str::from_utf8(t)
                .map_err(|_| Error::Transfer("log_based: non-UTF8 text cell".into()))
        };
        let d = &self.delivered[i];
        let (res_add, wire_add) = match &mut self.cols[i] {
            ColBuf::I64(c) => {
                let v: i64 = as_str()?.parse().map_err(|_| bad_cell("integer"))?;
                (c.push_i64(v), 8)
            }
            ColBuf::F32(c) => {
                let v: f32 = as_str()?.parse().map_err(|_| bad_cell("float4"))?;
                (c.push_f32(v), 4)
            }
            ColBuf::F64(c) => {
                let v: f64 = as_str()?.parse().map_err(|_| bad_cell("float8"))?;
                (c.push_f64(v), 8)
            }
            ColBuf::Bool(c) => {
                let v = match t {
                    b"t" | b"true" => true,
                    b"f" | b"false" => false,
                    b"1" if is_mysql => true,
                    b"0" if is_mysql => false,
                    _ => return Err(bad_cell("bool")),
                };
                (c.push(v), 1)
            }
            ColBuf::Dec32 { col, scale } => {
                let x = parse_decimal_scaled_i128(as_str()?, *scale)?;
                let v = i32::try_from(x).map_err(|_| dec_overflow(x))?;
                (col.push_i32(v), 4)
            }
            ColBuf::Dec64 { col, scale } => {
                let x = parse_decimal_scaled_i128(as_str()?, *scale)?;
                let v = i64::try_from(x).map_err(|_| dec_overflow(x))?;
                (col.push_i64(v), 8)
            }
            ColBuf::DecFixed { col, scale } => {
                let x = parse_decimal_scaled_i128(as_str()?, *scale)?;
                let len = col.len;
                if len < 16 {
                    let lim = 1i128 << (8 * len - 1);
                    if x < -lim || x >= lim {
                        return Err(dec_overflow(x));
                    }
                }
                (col.push_i128(x), len)
            }
            ColBuf::Date(c) => {
                let unix_days = if let Some(days) = parse_iso_date_days_fast(t) {
                    days
                } else {
                    let nd = chrono::NaiveDate::parse_from_str(as_str()?, "%Y-%m-%d")
                        .map_err(|_| bad_cell("date"))?;
                    nd.signed_duration_since(
                        chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch"),
                    )
                    .num_days() as i32
                };
                (c.push_i32(unix_days), 4)
            }
            ColBuf::Ts(c) => {
                let utc = matches!(d, Delivered::DateTime { utc: true });
                let s = if utc {
                    if is_mysql {
                        t.strip_suffix(b"+00:00")
                            .or_else(|| t.strip_suffix(b"+00"))
                            .or_else(|| t.strip_suffix(b"Z"))
                            .unwrap_or(t)
                    } else {
                        crate::logbased::rowtext::strip_utc_offset(t)?
                    }
                } else {
                    t
                };
                let unix_us = if let Some(us) = parse_iso_ts_micros_fast(s) {
                    us
                } else {
                    let s_str = std::str::from_utf8(s)
                        .map_err(|_| Error::Transfer("log_based: non-UTF8 text cell".into()))?;
                    let dt = chrono::NaiveDateTime::parse_from_str(s_str, "%Y-%m-%d %H:%M:%S%.f")
                        .map_err(|_| bad_cell("timestamp"))?;
                    dt.and_utc().timestamp_micros()
                };
                (c.push_i64(unix_us), 8)
            }
            ColBuf::Bytes(b) => match d {
                Delivered::Uuid => {
                    let u = uuid::Uuid::parse_str(as_str()?).map_err(|_| bad_cell("uuid"))?;
                    b.push_uuid(u.as_bytes())
                }
                Delivered::Bytes => {
                    if is_mysql {
                        b.push(t)
                    } else {
                        let raw = crate::logbased::rowtext::decode_bytea(t)?;
                        b.push(&raw)
                    }
                }
                _ => b.push(t),
            },
        };
        self.group_bytes += res_add + 2;
        self.wire_rg_bytes += wire_add + 2;
        if !self.defs[i].is_empty() {
            self.defs[i].push(1);
        }
        Ok(())
    }

    /// Stage one text-mode CDC `Tuple` (MySQL binlog or Postgres text-mode WAL)
    /// directly into the columnar builders, skipping intermediate `PgCopyBinary`
    /// serialization and Postgres base-10000 `NUMERIC` encoding.
    pub(crate) fn push_text_tuple(
        &mut self,
        row: &crate::wire::pgoutput::Tuple,
        is_mysql: bool,
    ) -> Result<()> {
        use crate::wire::pgoutput::Cellv;
        if row.len() != self.cols.len() {
            return Err(Error::Transfer(format!(
                "log_based: parquet encoder expected {} columns, got {}",
                self.cols.len(),
                row.len()
            )));
        }
        for (i, cell) in row.views().enumerate() {
            match cell {
                Cellv::Null => self.push_direct_null(i)?,
                Cellv::Text(t) => self.push_text_cell_inner(i, t, is_mysql)?,
                Cellv::UnchangedToast => {
                    return Err(Error::Transfer(
                        "log_based: unchanged-TOAST cell reached the parquet encoder — bug".into(),
                    ));
                }
            }
        }
        self.finish_direct_row()
    }

    /// Owned-`Cell` twin of [`Self::push_text_tuple`] for the TOAST residue path.
    pub(crate) fn push_text_cells(
        &mut self,
        row: &[crate::wire::pgoutput::Cell],
        is_mysql: bool,
    ) -> Result<()> {
        use crate::wire::pgoutput::Cell;
        if row.len() != self.cols.len() {
            return Err(Error::Transfer(format!(
                "log_based: parquet encoder expected {} columns, got {}",
                self.cols.len(),
                row.len()
            )));
        }
        for (i, cell) in row.iter().enumerate() {
            match cell {
                Cell::Null => self.push_direct_null(i)?,
                Cell::Text(t) => self.push_text_cell_inner(i, t, is_mysql)?,
                Cell::UnchangedToast => {
                    return Err(Error::Transfer(
                        "log_based: unchanged-TOAST cell reached the parquet encoder — bug".into(),
                    ));
                }
            }
        }
        self.finish_direct_row()
    }

    pub(crate) fn rows_buffered(&self) -> usize {
        self.nrows
    }

    /// Mid-row-group high-cardinality bailout (`>= 2,048` rows with `> 33%` distinct):
    /// converts buffered dictionary IDs back to `PLAIN` in L1 cache and adjusts
    /// `self.group_bytes` by the exact resident byte delta so `T4b` stays exact.
    fn check_mid_group_dict_spills(&mut self) {
        if self.total_row_groups == 0 || !matches!(self.dict_mode, DictMode::Adaptive { .. }) {
            return;
        }
        for i in 0..self.cols.len() {
            let want_dict = self.dict.as_ref().is_some_and(|d| d[i]);
            if !want_dict || self.col_uses_fallback_writer(i, true) {
                continue;
            }
            if self.cols[i].should_spill_dict() {
                let before = self.cols[i].resident_bytes();
                self.cols[i].spill_dict_to_plain();
                let after = self.cols[i].resident_bytes();
                self.group_bytes =
                    ((self.group_bytes as isize) + (after as isize - before as isize)) as usize;
            }
        }
    }

    /// Write the buffered rows as one row group into `out`.
    pub(crate) fn flush_row_group(&mut self) -> Result<()> {
        if self.rows_buffered() == 0 {
            return Ok(());
        }
        if !self.writer_opened {
            self.open_writer()?;
        }
        self.write_row_group()?;
        if matches!(self.dict_mode, DictMode::Adaptive { .. }) {
            let is_first = self.total_row_groups == 0;
            for i in 0..self.cols.len() {
                if matches!(self.cols[i], ColBuf::Bytes(_)) {
                    self.thaws.0 += 1;
                }
                let want_dict = self.dict.as_ref().is_some_and(|d| d[i]);
                if !want_dict {
                    self.cols[i].disable_inline_dict();
                    continue;
                }
                if is_first || self.col_uses_fallback_writer(i, true) {
                    self.cols[i].enable_inline_dict();
                } else if self.cols[i].dict_overflowed_group() {
                    self.dict_spill_streak[i] = self.dict_spill_streak[i].saturating_add(1);
                    let strike_limit = if self.total_row_groups < 16 { 2 } else { 6 };
                    if self.dict_spill_streak[i] >= strike_limit {
                        if let Some(d) = self.dict.as_mut() {
                            d[i] = false;
                        }
                        self.cols[i].disable_inline_dict();
                    } else {
                        self.cols[i].enable_inline_dict();
                    }
                } else {
                    self.dict_spill_streak[i] = 0;
                    self.cols[i].enable_inline_dict();
                }
            }
        } else {
            for c in &self.cols {
                if matches!(c, ColBuf::Bytes(_)) {
                    self.thaws.0 += 1;
                }
            }
        }
        self.row_groups += 1;
        self.total_row_groups += 1;
        // Re-probe skipped (`Some(true)`) columns at RG #2 and periodically every 32 RGs.
        // Compressible (`Some(false)`) columns already evaluate their real ratio every RG,
        // so leaving `Some(false)` intact keeps L2-hot `seal_hot_pages` on 100% of RGs.
        if self.total_row_groups == 2 || (self.total_row_groups & 31) == 0 {
            for s in &mut self.skip_snappy {
                if *s == Some(true) {
                    *s = None;
                }
            }
            if let Some(k) = &mut self.key_file {
                for s in &mut k.skip_snappy {
                    if *s == Some(true) {
                        *s = None;
                    }
                }
            }
        }
        for c in &mut self.cols {
            c.clear();
        }
        for d in &mut self.defs {
            d.clear();
        }
        self.nrows = 0;
        self.group_bytes = self.cols.iter().map(|c| c.resident_bytes()).sum();
        self.wire_rg_bytes = 0;
        Ok(())
    }

    fn col_uses_fallback_writer(&self, i: usize, want_dict: bool) -> bool {
        match self.dict_mode {
            DictMode::Always => true,
            DictMode::Adaptive { delta, delta_text } => {
                (!want_dict && delta && self.cols[i].int_like())
                    || (!want_dict && delta_text && matches!(self.cols[i], ColBuf::Bytes(_)))
            }
        }
    }

    /// Accumulate one row group's counts and min/max bounds into `self.file_stats`
    /// before builders are drained or cleared. Runs once per row group in O(ncols).
    fn accumulate_rg_file_stats(&mut self, nrows: usize) {
        if self.file_stats.len() != self.cols.len() {
            self.file_stats = vec![FileColStats::default(); self.cols.len()];
        }
        for i in 0..self.cols.len() {
            if let ColBuf::Bytes(b) = &mut self.cols[i] {
                if b.use_dict {
                    b.dict.prepare_rg_minmax();
                }
            }
            let nulls = (nrows - self.cols[i].non_null_len()) as u64;
            let st = &mut self.file_stats[i];
            st.value_count += nrows as u64;
            st.null_count += nulls;
            let d = &self.delivered[i];
            match &self.cols[i] {
                ColBuf::I64(c) | ColBuf::Ts(c) => {
                    if let Some((lo, hi)) = c.min_max_i64() {
                        match &mut st.min_max {
                            Some(ColMinMax::I64(a, b)) => {
                                if lo < *a {
                                    *a = lo;
                                }
                                if hi > *b {
                                    *b = hi;
                                }
                            }
                            None => st.min_max = Some(ColMinMax::I64(lo, hi)),
                            _ => {}
                        }
                    }
                }
                ColBuf::Date(c) => {
                    if let Some((lo, hi)) = c.min_max_i32() {
                        match &mut st.min_max {
                            Some(ColMinMax::I32(a, b)) => {
                                if lo < *a {
                                    *a = lo;
                                }
                                if hi > *b {
                                    *b = hi;
                                }
                            }
                            None => st.min_max = Some(ColMinMax::I32(lo, hi)),
                            _ => {}
                        }
                    }
                }
                ColBuf::Dec32 { col: c, .. } => {
                    if let Some((lo, hi)) = c.min_max_i32() {
                        let (precision, scale) = match d {
                            Delivered::Decimal { p, s } => decimal_ps(*p, *s),
                            _ => (9, 0),
                        };
                        let (lo, hi) = (lo as i128, hi as i128);
                        match &mut st.min_max {
                            Some(ColMinMax::Dec128 { min, max, .. }) => {
                                if lo < *min {
                                    *min = lo;
                                }
                                if hi > *max {
                                    *max = hi;
                                }
                            }
                            None => {
                                st.min_max = Some(ColMinMax::Dec128 {
                                    min: lo,
                                    max: hi,
                                    precision,
                                    scale,
                                })
                            }
                            _ => {}
                        }
                    }
                }
                ColBuf::Dec64 { col: c, .. } => {
                    if let Some((lo, hi)) = c.min_max_i64() {
                        let (precision, scale) = match d {
                            Delivered::Decimal { p, s } => decimal_ps(*p, *s),
                            _ => (18, 0),
                        };
                        let (lo, hi) = (lo as i128, hi as i128);
                        match &mut st.min_max {
                            Some(ColMinMax::Dec128 { min, max, .. }) => {
                                if lo < *min {
                                    *min = lo;
                                }
                                if hi > *max {
                                    *max = hi;
                                }
                            }
                            None => {
                                st.min_max = Some(ColMinMax::Dec128 {
                                    min: lo,
                                    max: hi,
                                    precision,
                                    scale,
                                })
                            }
                            _ => {}
                        }
                    }
                }
                ColBuf::DecFixed { col: c, .. } => {
                    if let Some((lo_be, hi_be)) = c.min_max_be() {
                        let (precision, scale) = match d {
                            Delivered::Decimal { p, s } => decimal_ps(*p, *s),
                            _ => (38, 0),
                        };
                        let (lo, hi) = (i128::from_be_bytes(lo_be), i128::from_be_bytes(hi_be));
                        match &mut st.min_max {
                            Some(ColMinMax::Dec128 { min, max, .. }) => {
                                if lo < *min {
                                    *min = lo;
                                }
                                if hi > *max {
                                    *max = hi;
                                }
                            }
                            None => {
                                st.min_max = Some(ColMinMax::Dec128 {
                                    min: lo,
                                    max: hi,
                                    precision,
                                    scale,
                                })
                            }
                            _ => {}
                        }
                    }
                }
                ColBuf::F32(c) => {
                    let nans = c.count_nans_f32();
                    st.nan_count = Some(st.nan_count.unwrap_or(0) + nans);
                    if let Some((lo, hi)) = c.min_max_f32() {
                        if !lo.is_nan() && !hi.is_nan() {
                            let (lo, hi) = (norm_f32(lo), norm_f32(hi));
                            match &mut st.min_max {
                                Some(ColMinMax::F32(a, b)) => {
                                    if lo < *a {
                                        *a = lo;
                                    }
                                    if hi > *b {
                                        *b = hi;
                                    }
                                }
                                None => st.min_max = Some(ColMinMax::F32(lo, hi)),
                                _ => {}
                            }
                        }
                    }
                }
                ColBuf::F64(c) => {
                    let nans = c.count_nans_f64();
                    st.nan_count = Some(st.nan_count.unwrap_or(0) + nans);
                    if let Some((lo, hi)) = c.min_max_f64() {
                        if !lo.is_nan() && !hi.is_nan() {
                            let (lo, hi) = (norm_f64(lo), norm_f64(hi));
                            match &mut st.min_max {
                                Some(ColMinMax::F64(a, b)) => {
                                    if lo < *a {
                                        *a = lo;
                                    }
                                    if hi > *b {
                                        *b = hi;
                                    }
                                }
                                None => st.min_max = Some(ColMinMax::F64(lo, hi)),
                                _ => {}
                            }
                        }
                    }
                }
                ColBuf::Bool(c) => {
                    if let Some((lo, hi)) = c.min_max() {
                        match &mut st.min_max {
                            Some(ColMinMax::Bool(a, b)) => {
                                *a = *a && lo;
                                *b = *b || hi;
                            }
                            None => st.min_max = Some(ColMinMax::Bool(lo, hi)),
                            _ => {}
                        }
                    }
                }
                ColBuf::Bytes(b) => {
                    let mm = if b.use_dict {
                        b.dict.min_max()
                    } else {
                        b.plain.min_max()
                    };
                    if let Some((lo, hi)) = mm {
                        if matches!(d, Delivered::Bytes) {
                            let lo_t = truncate_binary_lower(lo, BOUND_TRUNC_LEN);
                            let hi_t = truncate_binary_upper(hi, BOUND_TRUNC_LEN);
                            match &mut st.min_max {
                                Some(ColMinMax::Binary { min, max }) => {
                                    if lo_t < *min {
                                        *min = lo_t;
                                    }
                                    match (max, hi_t) {
                                        (Some(cur), Some(cand)) => {
                                            if cand > *cur {
                                                *cur = cand;
                                            }
                                        }
                                        (slot, None) => *slot = None,
                                        (None, Some(_)) => {}
                                    }
                                }
                                None => {
                                    st.min_max = Some(ColMinMax::Binary {
                                        min: lo_t,
                                        max: hi_t,
                                    })
                                }
                                _ => {}
                            }
                        } else if let (Ok(lo_s), Ok(hi_s)) =
                            (std::str::from_utf8(lo), std::str::from_utf8(hi))
                        {
                            let lo_t = truncate_utf8_lower(lo_s, BOUND_TRUNC_LEN);
                            let hi_t = truncate_utf8_upper(hi_s, BOUND_TRUNC_LEN);
                            match &mut st.min_max {
                                Some(ColMinMax::Utf8 { min, max }) => {
                                    if lo_t < *min {
                                        *min = lo_t;
                                    }
                                    match (max, hi_t) {
                                        (Some(cur), Some(cand)) => {
                                            if cand > *cur {
                                                *cur = cand;
                                            }
                                        }
                                        (slot, None) => *slot = None,
                                        (None, Some(_)) => {}
                                    }
                                }
                                None => {
                                    st.min_max = Some(ColMinMax::Utf8 {
                                        min: lo_t,
                                        max: hi_t,
                                    })
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
        }
    }

    /// Write the data row group, then its key companion row group.
    fn write_row_group(&mut self) -> Result<()> {
        let nrows = self.nrows;
        let dict_flags: Vec<bool> = self.dict.clone().expect("open_writer set dict");

        // Pre-populate inline dictionaries on Row Group #0 for adaptive dictionary columns
        // before opening the row group borrow (reused by KeyFile as well if key_col is dict).
        if self.total_row_groups == 0 && matches!(self.dict_mode, DictMode::Adaptive { .. }) {
            for (i, c) in self.cols.iter_mut().enumerate() {
                if !dict_flags[i] || matches!(self.dict_mode, DictMode::Always) {
                    continue;
                }
                match c {
                    ColBuf::I64(p) | ColBuf::F64(p) | ColBuf::Ts(p) | ColBuf::Dec64 { col: p, .. } => {
                        if !p.use_dict {
                            p.populate_dict_from_plain();
                        }
                    }
                    ColBuf::F32(p) | ColBuf::Date(p) | ColBuf::Dec32 { col: p, .. } => {
                        if !p.use_dict {
                            p.populate_dict_from_plain();
                        }
                    }
                    ColBuf::DecFixed { col, .. } => {
                        if !col.use_dict {
                            col.populate_dict_from_plain();
                        }
                    }
                    ColBuf::Bytes(b) => {
                        if !b.use_dict {
                            if self.direct_mode {
                                b.dict.enable_persist();
                            }
                            b.dict.populate_from_plain(&b.plain);
                            b.use_dict = true;
                            b.plain = PlainBytes::default();
                        }
                    }
                    ColBuf::Bool(_) => {}
                }
            }
        }
        self.accumulate_rg_file_stats(nrows);

        if self.direct_mode {
            self.out.with_vec_opt_crc32(|out_vec, mut crc_state| -> Result<()> {
                if nrows >= 4096 && out_vec.capacity() < (4 << 20) {
                    let target = if self.group_bytes >= (4 << 20) {
                        PART_BUF_CAP
                    } else {
                        (self.group_bytes + (256 << 10)).clamp(512 << 10, PART_BUF_CAP)
                    };
                    if target > out_vec.capacity() {
                        out_vec.reserve(target - out_vec.len());
                    }
                }
                if self.direct_off == 0 {
                    out_vec.extend_from_slice(b"PAR1");
                    if let Some(c) = crc_state.as_deref_mut() {
                        c.0.update(b"PAR1");
                        c.1 += 4;
                    }
                    self.direct_off = 4;
                }
                let rg_file_off = self.direct_off as i64;
                let col_descrs = self.schema_descr.columns();
                let mut col_mds = Vec::with_capacity(self.cols.len());
                let mut total_uncomp: i64 = 0;
                for i in 0..self.cols.len() {
                    let want_dict = self.cols[i].is_using_dict();
                    let descr = col_descrs[i].clone();
                    let defs = self.defs[i].as_slice();
                    let nulls = (nrows - self.cols[i].non_null_len()) as u64;
                    let md = match &mut self.cols[i] {
                        ColBuf::I64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                            let st = stats_i64(&descr, c.min_max_i64(), nulls);
                            if want_dict {
                                self.fast_scratch.write_dict_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.dict_plain_bytes(),
                                    c.dict_len(),
                                    c.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            } else {
                                self.fast_scratch.write_plain_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.active_plain_mut(),
                                    &[],
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            }
                        }
                        ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                            let st = stats_i32(&descr, c.min_max_i32(), nulls);
                            if want_dict {
                                self.fast_scratch.write_dict_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    &c.dict_plain,
                                    c.dict_len(),
                                    c.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            } else {
                                self.fast_scratch.write_plain_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.active_plain_mut(),
                                    &[],
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            }
                        }
                        ColBuf::F32(c) => {
                            let st = stats_f32(&descr, c.min_max_f32(), nulls);
                            if want_dict {
                                self.fast_scratch.write_dict_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    &c.dict_plain,
                                    c.dict_len(),
                                    c.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            } else {
                                self.fast_scratch.write_plain_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.active_plain_mut(),
                                    &[],
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            }
                        }
                        ColBuf::F64(c) => {
                            let st = stats_f64(&descr, c.min_max_f64(), nulls);
                            if want_dict {
                                self.fast_scratch.write_dict_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.dict_plain_bytes(),
                                    c.dict_len(),
                                    c.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            } else {
                                self.fast_scratch.write_plain_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.active_plain_mut(),
                                    &[],
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            }
                        }
                        ColBuf::Bool(c) => {
                            let st = stats_bool(&descr, c.min_max(), nulls);
                            self.fast_scratch.write_plain_column_direct(
                                out_vec,
                                &mut self.direct_off,
                                descr,
                                c.active_plain_mut(),
                                &[],
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                                crc_state.as_deref_mut(),
                            )?
                        }
                        ColBuf::DecFixed { col: c, .. } => {
                            let mm = c.min_max_be();
                            let st = stats_fixed(
                                &descr,
                                mm.as_ref()
                                    .map(|(a, b)| (&a[16 - c.len..], &b[16 - c.len..])),
                                nulls,
                            );
                            if want_dict {
                                self.fast_scratch.write_dict_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    &c.dict_plain,
                                    c.dict_len(),
                                    DictIds::Slice(&c.ids),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            } else {
                                self.fast_scratch.write_plain_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    c.active_plain_mut(),
                                    &[],
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            }
                        }
                        ColBuf::Bytes(b) => {
                            if want_dict {
                                b.dict.prepare_rg_minmax();
                                let st = stats_bytes(&descr, b.dict.min_max(), nulls);
                                self.fast_scratch.write_byte_dict_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    &mut b.dict,
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            } else {
                                let st = stats_bytes(&descr, b.plain.min_max(), nulls);
                                self.fast_scratch.write_plain_bytes_column_direct(
                                    out_vec,
                                    &mut self.direct_off,
                                    descr,
                                    &mut b.plain,
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut self.skip_snappy[i],
                                    crc_state.as_deref_mut(),
                                )?
                            }
                        }
                    };
                    total_uncomp += md.uncompressed_size();
                    col_mds.push(md);
                }
                let rg_ord = self.direct_rgs.len() as i16;
                let rg_md = RowGroupMetaData::builder(self.schema_descr.clone())
                    .set_num_rows(nrows as i64)
                    .set_total_byte_size(total_uncomp)
                    .set_column_metadata(col_mds)
                    .set_file_offset(rg_file_off)
                    .set_ordinal(rg_ord)
                    .build()
                    .map_err(|e| Error::Transfer(format!("parquet direct row group: {e}")))?;
                self.direct_rgs.push(rg_md);
                self.direct_rows += nrows as i64;
                Ok(())
            })?;

            let buffered = nrows as u64;
            if let Some(k) = &mut self.key_file {
                let kmds = k.out.with_vec_crc32(|k_vec, k_crc| -> Result<Vec<parquet::file::metadata::ColumnChunkMetaData>> {
                    if k.direct_off == 0 {
                        k_vec.extend_from_slice(b"PAR1");
                        k_crc.0.update(b"PAR1");
                        k_crc.1 += 4;
                        k.direct_off = 4;
                    }
                    let mut mds = Vec::with_capacity(k.cols.len());
                    for (ki, &kc) in k.cols.iter().enumerate() {
                        let want_dict = self.cols[kc].is_using_dict();
                        let kdescr = k.schema_descr.column(ki);
                        let defs = self.defs[kc].as_slice();
                        let nulls = (nrows - self.cols[kc].non_null_len()) as u64;
                        let md = match &mut self.cols[kc] {
                            ColBuf::I64(c) | ColBuf::Dec64 { col: c, .. } => {
                                let st = stats_i64(&kdescr, c.min_max_i64(), nulls);
                                if want_dict {
                                    self.fast_scratch.write_dict_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        c.dict_plain_bytes(),
                                        c.dict_len(),
                                        c.dict_ids(),
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                } else {
                                    self.fast_scratch.write_plain_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        c.active_plain_mut(),
                                        &[],
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                }
                            }
                            ColBuf::Dec32 { col: c, .. } => {
                                let st = stats_i32(&kdescr, c.min_max_i32(), nulls);
                                if want_dict {
                                    self.fast_scratch.write_dict_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        &c.dict_plain,
                                        c.dict_len(),
                                        c.dict_ids(),
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                } else {
                                    self.fast_scratch.write_plain_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        c.active_plain_mut(),
                                        &[],
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                }
                            }
                            ColBuf::DecFixed { col: c, .. } => {
                                let mm = c.min_max_be();
                                let st = stats_fixed(
                                    &kdescr,
                                    mm.as_ref()
                                        .map(|(a, b)| (&a[16 - c.len..], &b[16 - c.len..])),
                                    nulls,
                                );
                                if want_dict {
                                    self.fast_scratch.write_dict_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        &c.dict_plain,
                                        c.dict_len(),
                                        DictIds::Slice(&c.ids),
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                } else {
                                    self.fast_scratch.write_plain_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        c.active_plain_mut(),
                                        &[],
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                }
                            }
                            ColBuf::Bytes(b) => {
                                if want_dict {
                                    let st = stats_bytes(&kdescr, b.dict.min_max(), nulls);
                                    self.fast_scratch.write_dict_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        b.dict.dict_plain_bytes(),
                                        b.dict.dict_len(),
                                        b.dict.dict_ids(),
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                } else {
                                    let st = stats_bytes(&kdescr, b.plain.min_max(), nulls);
                                    let (plain_slice, splits) = b.plain.active_slice_and_splits_mut();
                                    self.fast_scratch.write_plain_column_direct(
                                        k_vec,
                                        &mut k.direct_off,
                                        kdescr,
                                        plain_slice,
                                        splits,
                                        defs,
                                        nrows,
                                        nulls,
                                        st,
                                        &mut k.skip_snappy[ki],
                                        Some(k_crc),
                                    )?
                                }
                            }
                            _ => {
                                return Err(Error::Transfer(
                                    "merge key builder is not I64/Dec/Bytes: gate bypassed".into(),
                                ))
                            }
                        };
                        mds.push(md);
                    }
                    Ok(mds)
                })?;
                let k_file_off = kmds[0]
                    .dictionary_page_offset()
                    .unwrap_or_else(|| kmds[0].data_page_offset());
                let k_uncomp: i64 = kmds.iter().map(|m| m.uncompressed_size()).sum();
                let k_ord = k.direct_rgs.len() as i16;
                let k_rg = RowGroupMetaData::builder(k.schema_descr.clone())
                    .set_num_rows(nrows as i64)
                    .set_total_byte_size(k_uncomp)
                    .set_column_metadata(kmds)
                    .set_file_offset(k_file_off)
                    .set_ordinal(k_ord)
                    .build()
                    .map_err(|e| Error::Transfer(format!("parquet direct key row group: {e}")))?;
                k.direct_rgs.push(k_rg);
                k.rows += buffered;
            }
            return Ok(());
        }

        let fallback_flags: Vec<bool> = (0..self.cols.len())
            .map(|i| self.col_uses_fallback_writer(i, self.file_dict[i]))
            .collect();
        let any_fallback = fallback_flags.iter().copied().any(|f| f);
        if any_fallback && self.ones.len() < nrows {
            self.ones.resize(nrows, 1);
        }

        {
            let writer = self.writer.as_mut().expect("writer open");
            let col_descrs = writer.schema_descr().columns().to_vec();
            let mut rg = writer
                .next_row_group()
                .map_err(|e| Error::Transfer(format!("parquet row group: {e}")))?;

            for i in 0..self.cols.len() {
                let want_dict = self.cols[i].is_using_dict();
                if fallback_flags[i] {
                    let mut col = rg
                        .next_column()
                        .map_err(|e| Error::Transfer(format!("parquet column: {e}")))?
                        .expect("column matches schema");
                    let defs = levels(&self.defs[i], &self.ones, nrows);
                    let err = |e| Error::Transfer(format!("parquet write: {e}"));
                    match &mut self.cols[i] {
                        ColBuf::I64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                            let vals = c.to_i64_vec();
                            col.typed::<Int64Type>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(err)?;
                        }
                        ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                            let vals = c.to_i32_vec();
                            col.typed::<Int32Type>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(err)?;
                        }
                        ColBuf::F32(c) => {
                            let vals = c.to_f32_vec();
                            col.typed::<FloatType>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(err)?;
                        }
                        ColBuf::F64(c) => {
                            let vals = c.to_f64_vec();
                            col.typed::<DoubleType>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(err)?;
                        }
                        ColBuf::Bool(c) => {
                            let vals = c.to_bool_vec();
                            col.typed::<BoolType>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(err)?;
                        }
                        ColBuf::DecFixed { col: fcol, .. } => {
                            write_fixed(
                                col.typed::<FixedLenByteArrayType>(),
                                fcol.plain.get(HEADROOM..).unwrap_or(&[]),
                                fcol.len,
                                defs,
                                &mut self.scratch_fixed,
                            )
                            .map_err(err)?;
                        }
                        ColBuf::Bytes(b) => {
                            b.plain.buf.truncate(b.plain.len);
                            let frozen = Bytes::from(std::mem::take(&mut b.plain.buf));
                            let r = write_plain_bytes_fallback(
                                col.typed::<ByteArrayType>(),
                                &frozen,
                                defs,
                                &mut self.scratch,
                            )
                            .map_err(err);
                            let close_r = col.close().map_err(err);
                            match frozen.try_into_mut() {
                                Ok(m) => b.plain.buf = Vec::from(m),
                                Err(_) => {
                                    b.plain.buf = Vec::new();
                                    b.plain.len = 0;
                                    self.thaws.1 += 1;
                                }
                            }
                            r?;
                            close_r?;
                            continue;
                        }
                    }
                    col.close().map_err(err)?;
                    continue;
                }

                // Fast direct Snappy page writer path (PLAIN or RLE_DICTIONARY).
                let descr = col_descrs[i].clone();
                let defs = self.defs[i].as_slice();
                let nulls = (nrows - self.cols[i].non_null_len()) as u64;
                match &mut self.cols[i] {
                    ColBuf::I64(c) | ColBuf::Ts(c) | ColBuf::Dec64 { col: c, .. } => {
                        let st = stats_i64(&descr, c.min_max_i64(), nulls);
                        if want_dict {
                            self.fast_scratch.append_dict_column(
                                &mut rg,
                                descr,
                                c.dict_plain_bytes(),
                                c.dict_len(),
                                c.dict_ids(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        } else {
                            self.fast_scratch.append_plain_column(
                                &mut rg,
                                descr,
                                c.active_plain_mut(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        }
                    }
                    ColBuf::Date(c) | ColBuf::Dec32 { col: c, .. } => {
                        let st = stats_i32(&descr, c.min_max_i32(), nulls);
                        if want_dict {
                            self.fast_scratch.append_dict_column(
                                &mut rg,
                                descr,
                                &c.dict_plain,
                                c.dict_len(),
                                c.dict_ids(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        } else {
                            self.fast_scratch.append_plain_column(
                                &mut rg,
                                descr,
                                c.active_plain_mut(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        }
                    }
                    ColBuf::F32(c) => {
                        let st = stats_f32(&descr, c.min_max_f32(), nulls);
                        if want_dict {
                            self.fast_scratch.append_dict_column(
                                &mut rg,
                                descr,
                                &c.dict_plain,
                                c.dict_len(),
                                c.dict_ids(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        } else {
                            self.fast_scratch.append_plain_column(
                                &mut rg,
                                descr,
                                c.active_plain_mut(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        }
                    }
                    ColBuf::F64(c) => {
                        let st = stats_f64(&descr, c.min_max_f64(), nulls);
                        if want_dict {
                            self.fast_scratch.append_dict_column(
                                &mut rg,
                                descr,
                                c.dict_plain_bytes(),
                                c.dict_len(),
                                c.dict_ids(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        } else {
                            self.fast_scratch.append_plain_column(
                                &mut rg,
                                descr,
                                c.active_plain_mut(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        }
                    }
                    ColBuf::Bool(c) => {
                        let st = stats_bool(&descr, c.min_max(), nulls);
                        self.fast_scratch.append_plain_column(
                            &mut rg,
                            descr,
                            c.active_plain_mut(),
                            defs,
                            nrows,
                            nulls,
                            st,
                            &mut self.skip_snappy[i],
                        )?;
                    }
                    ColBuf::DecFixed { col: c, .. } => {
                        let mm = c.min_max_be();
                        let st = stats_fixed(
                            &descr,
                            mm.as_ref()
                                .map(|(a, b)| (&a[16 - c.len..], &b[16 - c.len..])),
                            nulls,
                        );
                        if want_dict {
                            self.fast_scratch.append_dict_column(
                                &mut rg,
                                descr,
                                &c.dict_plain,
                                c.dict_len(),
                                DictIds::Slice(&c.ids),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        } else {
                            self.fast_scratch.append_plain_column(
                                &mut rg,
                                descr,
                                c.active_plain_mut(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        }
                    }
                    ColBuf::Bytes(b) => {
                        if want_dict {
                            let st = stats_bytes(&descr, b.dict.min_max(), nulls);
                            self.fast_scratch.append_dict_column(
                                &mut rg,
                                descr,
                                b.dict.dict_plain_bytes(),
                                b.dict.dict_len(),
                                b.dict.dict_ids(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        } else {
                            let st = stats_bytes(&descr, b.plain.min_max(), nulls);
                            self.fast_scratch.append_plain_column(
                                &mut rg,
                                descr,
                                b.plain.active_slice_mut(),
                                defs,
                                nrows,
                                nulls,
                                st,
                                &mut self.skip_snappy[i],
                            )?;
                        }
                    }
                }
            }
            rg.close()
                .map_err(|e| Error::Transfer(format!("parquet row group close: {e}")))?;
        }

        let buffered = nrows as u64;
        if let Some(k) = &mut self.key_file {
            let pe = |e| Error::Transfer(format!("parquet key file: {e}"));
            let kw = k.writer.as_mut().expect("key writer open");
            let kdescrs = kw.schema_descr().columns().to_vec();
            let mut krg = kw.next_row_group().map_err(pe)?;
            for (ki, &kc) in k.cols.iter().enumerate() {
                let want_dict = self.cols[kc].is_using_dict();
                let fallback = fallback_flags[kc];
                if fallback {
                    if self.ones.len() < nrows {
                        self.ones.resize(nrows, 1);
                    }
                    let mut col = krg.next_column().map_err(pe)?.expect("key column");
                    let defs = levels(&self.defs[kc], &self.ones, nrows);
                    match &mut self.cols[kc] {
                        ColBuf::I64(c) | ColBuf::Dec64 { col: c, .. } => {
                            let vals = c.to_i64_vec();
                            col.typed::<Int64Type>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(pe)?;
                            col.close().map_err(pe)?;
                        }
                        ColBuf::Dec32 { col: c, .. } => {
                            let vals = c.to_i32_vec();
                            col.typed::<Int32Type>()
                                .write_batch(&vals, Some(defs), None)
                                .map_err(pe)?;
                            col.close().map_err(pe)?;
                        }
                        ColBuf::DecFixed { col: fcol, .. } => {
                            write_fixed(
                                col.typed::<FixedLenByteArrayType>(),
                                fcol.plain.get(HEADROOM..).unwrap_or(&[]),
                                fcol.len,
                                defs,
                                &mut self.scratch_fixed,
                            )
                            .map_err(pe)?;
                            col.close().map_err(pe)?;
                        }
                        ColBuf::Bytes(b) => {
                            b.plain.buf.truncate(b.plain.len);
                            let frozen = Bytes::from(std::mem::take(&mut b.plain.buf));
                            let r = write_plain_bytes_fallback(
                                col.typed::<ByteArrayType>(),
                                &frozen,
                                defs,
                                &mut self.scratch,
                            )
                            .map_err(pe);
                            let cr = col.close().map_err(pe);
                            match frozen.try_into_mut() {
                                Ok(m) => b.plain.buf = Vec::from(m),
                                Err(_) => {
                                    b.plain.buf = Vec::new();
                                    b.plain.len = 0;
                                }
                            }
                            r?;
                            cr?;
                        }
                        _ => {
                            return Err(Error::Transfer(
                                "merge key builder is not I64/Dec/Bytes: gate bypassed".into(),
                            ))
                        }
                    }
                } else {
                    let kdescr = kdescrs[ki].clone();
                    let defs = self.defs[kc].as_slice();
                    let nulls = (nrows - self.cols[kc].non_null_len()) as u64;
                    match &mut self.cols[kc] {
                        ColBuf::I64(c) | ColBuf::Dec64 { col: c, .. } => {
                            let st = stats_i64(&kdescr, c.min_max_i64(), nulls);
                            if want_dict {
                                self.fast_scratch.append_dict_column(
                                    &mut krg,
                                    kdescr,
                                    c.dict_plain_bytes(),
                                    c.dict_len(),
                                    c.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            } else {
                                self.fast_scratch.append_plain_column(
                                    &mut krg,
                                    kdescr,
                                    c.active_plain_mut(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            }
                        }
                        ColBuf::Dec32 { col: c, .. } => {
                            let st = stats_i32(&kdescr, c.min_max_i32(), nulls);
                            if want_dict {
                                self.fast_scratch.append_dict_column(
                                    &mut krg,
                                    kdescr,
                                    &c.dict_plain,
                                    c.dict_len(),
                                    c.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            } else {
                                self.fast_scratch.append_plain_column(
                                    &mut krg,
                                    kdescr,
                                    c.active_plain_mut(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            }
                        }
                        ColBuf::DecFixed { col: c, .. } => {
                            let mm = c.min_max_be();
                            let st = stats_fixed(
                                &kdescr,
                                mm.as_ref()
                                    .map(|(a, b)| (&a[16 - c.len..], &b[16 - c.len..])),
                                nulls,
                            );
                            if want_dict {
                                self.fast_scratch.append_dict_column(
                                    &mut krg,
                                    kdescr,
                                    &c.dict_plain,
                                    c.dict_len(),
                                    DictIds::Slice(&c.ids),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            } else {
                                self.fast_scratch.append_plain_column(
                                    &mut krg,
                                    kdescr,
                                    c.active_plain_mut(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            }
                        }
                        ColBuf::Bytes(b) => {
                            if want_dict {
                                let st = stats_bytes(&kdescr, b.dict.min_max(), nulls);
                                self.fast_scratch.append_dict_column(
                                    &mut krg,
                                    kdescr,
                                    b.dict.dict_plain_bytes(),
                                    b.dict.dict_len(),
                                    b.dict.dict_ids(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            } else {
                                let st = stats_bytes(&kdescr, b.plain.min_max(), nulls);
                                self.fast_scratch.append_plain_column(
                                    &mut krg,
                                    kdescr,
                                    b.plain.active_slice_mut(),
                                    defs,
                                    nrows,
                                    nulls,
                                    st,
                                    &mut k.skip_snappy[ki],
                                )?;
                            }
                        }
                        _ => {
                            return Err(Error::Transfer(
                                "merge key builder is not I64/Dec/Bytes: gate bypassed".into(),
                            ))
                        }
                    }
                }
            }
            krg.close().map_err(pe)?;
            k.rows += buffered;
        }
        Ok(())
    }

    // ========================================================================
    // Direct framed Postgres Walsender COPY decoder (in-place off co_window)
    // ========================================================================

    pub(crate) fn push_pg_framed(
        &mut self,
        framer: &mut PgParquetFramer,
        win: &[u8],
    ) -> Result<(usize, crate::wire::arrowcol::FramedPush, u64)> {
        use crate::wire::arrowcol::FramedPush;
        if self.can_batch_pg() {
            let plan = self.pg_plan.clone();
            let mut pos = 0usize;
            let mut rows = 0u64;
            loop {
                let (next_pos, stop) =
                    framer.stage_pg_batch(win, pos, &plan, self.rg_budget_rem())?;
                pos = next_pos;
                if framer.st_rows > 0 {
                    let batch_n = framer.st_rows as u64;
                    self.push_pg_staged(win, framer)?;
                    rows += batch_n;
                }
                match stop {
                    PgStageStop::Full | PgStageStop::Trailer => {}
                    PgStageStop::NeedMore => return Ok((pos, FramedPush::NeedMore, rows)),
                    PgStageStop::Control => return Ok((pos, FramedPush::Control, rows)),
                    PgStageStop::Straddle(left) => {
                        return Ok((pos, FramedPush::Straddle(left), rows));
                    }
                }
            }
        }
        let mut pos = 0usize;
        let mut rows = 0u64;

        loop {
            if framer.fr_left == 0 {
                if win.len() - pos < 5 {
                    return Ok((pos, FramedPush::NeedMore, rows));
                }
                if win[pos] != b'd' {
                    return Ok((pos, FramedPush::Control, rows));
                }
                let len = u32::from_be_bytes(win[pos + 1..pos + 5].try_into().unwrap()) as usize;
                if len < 4 {
                    return Err(Error::Transfer("copy_out: bad message length".into()));
                }
                pos += 5;
                framer.fr_left = len - 4;
                continue;
            }
            let payload_end = (pos + framer.fr_left).min(win.len());
            if !framer.in_span {
                let b = &win[pos..payload_end];
                if framer.hdr_buf.is_empty() && b.len() >= 19 {
                    if &b[..11] != b"PGCOPY\n\xff\r\n\0" {
                        return Err(Error::Transfer("pg binary COPY: bad header".into()));
                    }
                    let ext = u32::from_be_bytes(b[15..19].try_into().unwrap()) as usize;
                    if b.len() >= 19 + ext {
                        pos += 19 + ext;
                        framer.fr_left -= 19 + ext;
                        framer.in_span = true;
                        continue;
                    }
                }
                let want = if framer.hdr_buf.len() < 19 {
                    19
                } else {
                    if &framer.hdr_buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                        return Err(Error::Transfer("pg binary COPY: bad header".into()));
                    }
                    19 + u32::from_be_bytes(framer.hdr_buf[15..19].try_into().unwrap()) as usize
                };
                let take = (want - framer.hdr_buf.len()).min(b.len());
                framer.hdr_buf.extend_from_slice(&b[..take]);
                pos += take;
                framer.fr_left -= take;
                if framer.hdr_buf.len() < want {
                    if framer.fr_left > 0 {
                        return Ok((pos, FramedPush::NeedMore, rows));
                    }
                    continue;
                }
                if &framer.hdr_buf[..11] != b"PGCOPY\n\xff\r\n\0" {
                    return Err(Error::Transfer("pg binary COPY: bad header".into()));
                }
                let ext = u32::from_be_bytes(framer.hdr_buf[15..19].try_into().unwrap()) as usize;
                if framer.hdr_buf.len() < 19 + ext {
                    if framer.fr_left > 0 && pos < win.len() {
                        continue;
                    }
                    if framer.fr_left > 0 {
                        return Ok((pos, FramedPush::NeedMore, rows));
                    }
                    continue;
                }
                framer.hdr_buf.clear();
                framer.in_span = true;
                continue;
            }

            // Incremental / merge path: decode tuple-by-tuple in place so
            // cursor watermark and raw-tuple tie MD5 remain byte-exact.
            let b = &win[pos..payload_end];
            match self.try_tuple(b)? {
                Some((consumed, trailer)) => {
                    pos += consumed;
                    framer.fr_left -= consumed;
                    if trailer {
                        framer.in_span = false;
                    } else {
                        rows += 1;
                        if self.group_bytes >= self.rg_bytes
                            || self.wire_rg_bytes >= self.wire_rg_cap()
                            || self.nrows >= self.max_rg_rows
                        {
                            self.flush_row_group()?;
                        }
                    }
                }
                None => {
                    if pos + framer.fr_left > win.len() {
                        return Ok((pos, FramedPush::NeedMore, rows));
                    }
                    let left = framer.fr_left;
                    framer.fr_left = 0;
                    framer.in_span = false;
                    return Ok((pos, FramedPush::Straddle(left), rows));
                }
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn prepare_nullable_col_defs(&mut self, i: usize, row0: usize) -> Result<()> {
        if self.is_key_col(i) {
            return Err(Error::Transfer(
                "merge key column contains NULL — a merge key must identify its row".into(),
            ));
        }
        if self.required.get(i).copied().unwrap_or(false) {
            return Err(Error::InvalidInput(format!(
                "column '{}' is REQUIRED in the destination table and a source row \
                 holds NULL in it — written anyway, readers would trust a NOT NULL \
                 that does not hold. Fill the NULLs in a source view (COALESCE), or \
                 make the column optional in the destination",
                self.schema.get_fields()[i].name()
            )));
        }
        if self.defs[i].is_empty() {
            self.defs[i].resize(row0, 1);
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn push_pg_col_nullable(
        &mut self,
        i: usize,
        n: usize,
        row0: usize,
        tail_any: bool,
        tail_same: &[u64; ST_WORDS],
        null_bits: &[u64; ST_WORDS],
        win: &[u8],
        framer: &mut PgParquetFramer,
    ) -> Result<(usize, usize)> {
        let is_st_i64 = self.pg_plan.col_is_st_i64[i];
        if i > 0 && tail_any {
            for k in 1..n {
                if st_get_bit(tail_same, k) {
                    if is_st_i64 {
                        framer.st_i64[i][k] = framer.st_i64[i][k - 1];
                    } else {
                        framer.st_off[i][k] = framer.st_off[i][k - 1];
                        framer.st_len[i][k] = framer.st_len[i][k - 1];
                    }
                }
            }
        }
        self.prepare_nullable_col_defs(i, row0)?;
        let non_nulls = n - st_words_count_ones(null_bits);
        let defs = &mut self.defs[i];
        let defs_before = defs.len();
        let d = &self.delivered[i];
        let mut group_add = 0usize;
        let mut wire_add = 0usize;
        match &mut self.cols[i] {
            ColBuf::I64(c) => {
                if is_st_i64 {
                    let vals = &framer.st_i64[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            group_add += c.push_i64(vals[k]);
                        }
                    }
                } else {
                    let offs = &framer.st_off[i][..n];
                    let lens = &framer.st_len[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            let off = offs[k] as usize;
                            let v = decode_pg_st_i64_cell(d, &win[off..off + lens[k] as usize])?;
                            group_add += c.push_i64(v);
                        }
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::F32(c) => {
                let vals = &framer.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_f32(f32::from_bits(vals[k] as u32));
                    }
                }
                wire_add += non_nulls * 4;
            }
            ColBuf::F64(c) => {
                let vals = &framer.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_f64(f64::from_bits(vals[k] as u64));
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::Bool(c) => {
                let vals = &framer.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push(vals[k] != 0);
                    }
                }
                wire_add += non_nulls;
            }
            ColBuf::Dec32 { col, scale } => {
                let sc = *scale;
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                let mut last_raw: &[u8] = &[];
                let mut last_v: i32 = 0;
                let mut has_last = false;
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        let off = offs[k] as usize;
                        let f = &win[off..off + lens[k] as usize];
                        let v = if has_last && eq_bytes_fast(f, last_raw) {
                            last_v
                        } else {
                            let x = pg_numeric_to_scaled_i64_fast(f, sc)?;
                            let val = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?;
                            last_raw = f;
                            last_v = val;
                            has_last = true;
                            val
                        };
                        group_add += col.push_i32(v);
                    }
                }
                wire_add += non_nulls * 4;
            }
            ColBuf::Dec64 { col, scale } => {
                let sc = *scale;
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                let mut last_raw: &[u8] = &[];
                let mut last_v: i64 = 0;
                let mut has_last = false;
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        let off = offs[k] as usize;
                        let f = &win[off..off + lens[k] as usize];
                        let v = if has_last && eq_bytes_fast(f, last_raw) {
                            last_v
                        } else {
                            let val = pg_numeric_to_scaled_i64_fast(f, sc)?;
                            last_raw = f;
                            last_v = val;
                            has_last = true;
                            val
                        };
                        group_add += col.push_i64(v);
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::DecFixed { col, scale } => {
                let sc = *scale;
                let len = col.len;
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                let mut last_raw: &[u8] = &[];
                let mut last_v: i128 = 0;
                let mut has_last = false;
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        let off = offs[k] as usize;
                        let f = &win[off..off + lens[k] as usize];
                        let x = if has_last && eq_bytes_fast(f, last_raw) {
                            last_v
                        } else {
                            let val = numeric_to_scaled_i128(f, sc)?;
                            if len < 16 {
                                let lim = 1i128 << (8 * len - 1);
                                if val < -lim || val >= lim {
                                    return Err(dec_overflow(val));
                                }
                            }
                            last_raw = f;
                            last_v = val;
                            has_last = true;
                            val
                        };
                        group_add += col.push_i128(x);
                    }
                }
                wire_add += non_nulls * len;
            }
            ColBuf::Date(c) => {
                let vals = &framer.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_i32(vals[k] as i32);
                    }
                }
                wire_add += non_nulls * 4;
            }
            ColBuf::Ts(c) => {
                let vals = &framer.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_i64(vals[k]);
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::Bytes(b) => {
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                if b.use_dict {
                    b.dict.reserve_ids(non_nulls);
                }
                match d {
                    Delivered::Uuid => {
                        for k in 0..n {
                            if st_get_bit(null_bits, k) {
                                defs.push(0);
                            } else {
                                defs.push(1);
                                if lens[k] != 16 {
                                    return Err(bad("uuid"));
                                }
                                let off = offs[k] as usize;
                                let raw16: &[u8; 16] = win[off..off + 16].try_into().unwrap();
                                let (ra, wa) = b.push_uuid(raw16);
                                group_add += ra;
                                wire_add += wa;
                            }
                        }
                    }
                    Delivered::Json => {
                        for k in 0..n {
                            if st_get_bit(null_bits, k) {
                                defs.push(0);
                            } else {
                                defs.push(1);
                                let off = offs[k] as usize;
                                let f = &win[off..off + lens[k] as usize];
                                let s = if f.first() == Some(&1) { &f[1..] } else { f };
                                let (ra, wa) = b.push(s);
                                group_add += ra;
                                wire_add += wa;
                            }
                        }
                    }
                    _ => {
                        for k in 0..n {
                            if st_get_bit(null_bits, k) {
                                defs.push(0);
                            } else {
                                defs.push(1);
                                let off = offs[k] as usize;
                                let f = &win[off..off + lens[k] as usize];
                                let (ra, wa) = b.push(f);
                                group_add += ra;
                                wire_add += wa;
                            }
                        }
                    }
                }
            }
        }
        group_add += (defs.len() - defs_before) * 2;
        Ok((group_add, wire_add))
    }

    #[inline(never)]
    fn push_pg_col_flat(
        &mut self,
        i: usize,
        n: usize,
        row0: usize,
        any_nulls: bool,
        win: &[u8],
        framer: &mut PgParquetFramer,
    ) -> Result<(usize, usize)> {
        if any_nulls {
            let null_bits = st_mask_words(&framer.col_nulls[i], n);
            if !st_words_is_zero(&null_bits) {
                let zero_mask = [0u64; ST_WORDS];
                return self.push_pg_col_nullable(
                    i, n, row0, false, &zero_mask, &null_bits, win, framer,
                );
            }
        }
        let mut group_add = 0usize;
        let mut wire_add = 0usize;
        let is_st_i64 = self.pg_plan.col_is_st_i64[i];
        let d = &self.delivered[i];
        match &mut self.cols[i] {
            ColBuf::I64(c) => {
                if is_st_i64 {
                    group_add += c.push_i64_batch(&framer.st_i64[i][..n]);
                } else {
                    let offs = &framer.st_off[i][..n];
                    let lens = &framer.st_len[i][..n];
                    for k in 0..n {
                        let off = offs[k] as usize;
                        let v = decode_pg_st_i64_cell(d, &win[off..off + lens[k] as usize])?;
                        group_add += c.push_i64(v);
                    }
                }
                wire_add += n * 8;
            }
            ColBuf::F32(c) => {
                group_add += c.push_f32_bits_from_i64_batch(&framer.st_i64[i][..n]);
                wire_add += n * 4;
            }
            ColBuf::F64(c) => {
                group_add += c.push_f64_bits_batch(&framer.st_i64[i][..n]);
                wire_add += n * 8;
            }
            ColBuf::Bool(c) => {
                group_add += c.push_batch_my(&framer.st_i64[i][..n]);
                wire_add += n;
            }
            ColBuf::Dec32 { col, scale } => {
                let sc = *scale;
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                let mut tmp = [0i32; PG_ST_K];
                for k in 0..n {
                    let off = offs[k] as usize;
                    let f = &win[off..off + lens[k] as usize];
                    let x = pg_numeric_to_scaled_i64_fast(f, sc)?;
                    tmp[k] = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?;
                }
                group_add += col.push_i32_batch(&tmp[..n]);
                wire_add += n * 4;
            }
            ColBuf::Dec64 { col, scale } => {
                let sc = *scale;
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                let mut tmp = [0i64; PG_ST_K];
                for k in 0..n {
                    let off = offs[k] as usize;
                    let f = &win[off..off + lens[k] as usize];
                    tmp[k] = pg_numeric_to_scaled_i64_fast(f, sc)?;
                }
                group_add += col.push_i64_batch(&tmp[..n]);
                wire_add += n * 8;
            }
            ColBuf::DecFixed { col, scale } => {
                let sc = *scale;
                let len = col.len;
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                for k in 0..n {
                    let off = offs[k] as usize;
                    let f = &win[off..off + lens[k] as usize];
                    let val = numeric_to_scaled_i128(f, sc)?;
                    if len < 16 {
                        let lim = 1i128 << (8 * len - 1);
                        if val < -lim || val >= lim {
                            return Err(dec_overflow(val));
                        }
                    }
                    group_add += col.push_i128(val);
                }
                wire_add += n * len;
            }
            ColBuf::Date(c) => {
                group_add += c.push_i32_from_i64_batch(&framer.st_i64[i][..n]);
                wire_add += n * 4;
            }
            ColBuf::Ts(c) => {
                group_add += c.push_i64_batch(&framer.st_i64[i][..n]);
                wire_add += n * 8;
            }
            ColBuf::Bytes(b) => {
                let offs = &framer.st_off[i][..n];
                let lens = &framer.st_len[i][..n];
                match d {
                    Delivered::Uuid => {
                        if b.use_dict {
                            b.dict.reserve_ids(n);
                        }
                        for k in 0..n {
                            if lens[k] != 16 {
                                return Err(bad("uuid"));
                            }
                            let off = offs[k] as usize;
                            let raw16: &[u8; 16] = win[off..off + 16].try_into().unwrap();
                            let (ra, wa) = b.push_uuid(raw16);
                            group_add += ra;
                            wire_add += wa;
                        }
                    }
                    Delivered::Json => {
                        b.has_last_uuid = false;
                        if b.use_dict {
                            let (ga, wa) = b.dict.push_staged_json_slices(win, offs, lens);
                            group_add += ga;
                            wire_add += wa;
                        } else {
                            let added = b.plain.push_staged_json_slices(win, offs, lens);
                            group_add += added;
                            wire_add += added;
                        }
                    }
                    _ => {
                        b.has_last_uuid = false;
                        if b.use_dict {
                            let (ga, wa) = b.dict.push_staged_slices(win, offs, lens);
                            group_add += ga;
                            wire_add += wa;
                        } else {
                            let added = b.plain.push_staged_slices(win, offs, lens);
                            group_add += added;
                            wire_add += added;
                        }
                    }
                }
            }
        }
        let defs = &mut self.defs[i];
        if !defs.is_empty() {
            defs.resize(defs.len() + n, 1);
            group_add += n * 2;
        }
        Ok((group_add, wire_add))
    }

    #[inline(never)]
    fn push_pg_staged_tail_runs(
        &mut self,
        win: &[u8],
        framer: &mut PgParquetFramer,
        tail_same: &[u64; ST_WORDS],
    ) -> Result<(isize, usize)> {
        let n = framer.st_rows;
        let row0 = self.nrows;
        let ncols = self.cols.len();
        let can_seal_cols = self.total_row_groups > 0 && self.direct_mode;
        let mut tail_runs = [(0u16, 0u16); PG_ST_K];
        let mut n_tail_runs = 0usize;
        let mut k = 0usize;
        while k < n {
            let run = st_run_len_at(tail_same, k, n);
            tail_runs[n_tail_runs] = (k as u16, run as u16);
            n_tail_runs += 1;
            k += run;
        }
        let runs = &tail_runs[..n_tail_runs];
        let any_nulls = framer.has_nulls;
        let mut group_add = 0usize;
        let mut seal_delta = 0isize;
        let mut wire_add = ncols * n * 2;

        if ncols > 0 {
            let (ga, wa) = self.push_pg_col_flat(0, n, row0, any_nulls, win, framer)?;
            group_add += ga;
            wire_add += wa;
        }

        for i in 1..ncols {
            if any_nulls {
                let null_bits = st_mask_words(&framer.col_nulls[i], n);
                if !st_words_is_zero(&null_bits) {
                    let (ga, wa) = self.push_pg_col_nullable(
                        i, n, row0, true, tail_same, &null_bits, win, framer,
                    )?;
                    group_add += ga;
                    wire_add += wa;
                    continue;
                }
            }
            let is_st_i64 = self.pg_plan.col_is_st_i64[i];
            let is_key = self.is_key_col(i);
            let d = &self.delivered[i];
            match &mut self.cols[i] {
                ColBuf::I64(c) => {
                    if is_st_i64 {
                        group_add += c.push_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    } else {
                        {
                            let offs = &framer.st_off[i][..n];
                            let lens = &framer.st_len[i][..n];
                            let dst_vals = &mut framer.st_i64[i][..n];
                            for &(k16, _) in runs {
                                let k = k16 as usize;
                                let off = offs[k] as usize;
                                dst_vals[k] =
                                    decode_pg_st_i64_cell(d, &win[off..off + lens[k] as usize])?;
                            }
                        }
                        group_add += c.push_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    }
                    wire_add += n * 8;
                }
                ColBuf::F32(c) => {
                    group_add +=
                        c.push_f32_bits_from_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    wire_add += n * 4;
                }
                ColBuf::F64(c) => {
                    group_add += c.push_f64_bits_tail_runs(&framer.st_i64[i][..n], runs, n);
                    wire_add += n * 8;
                }
                ColBuf::Bool(c) => {
                    let vals = &framer.st_i64[i][..n];
                    let mut words = [0u64; ST_WORDS];
                    for &(k16, run16) in runs {
                        let k = k16 as usize;
                        let run = run16 as usize;
                        if vals[k] != 0 {
                            let mut pos = k;
                            let end = k + run;
                            while pos < end {
                                let w = pos >> 6;
                                let bit = pos & 63;
                                let take = (64 - bit).min(end - pos);
                                let mask = if take == 64 {
                                    u64::MAX
                                } else {
                                    ((1u64 << take) - 1) << bit
                                };
                                words[w] |= mask;
                                pos += take;
                            }
                        }
                    }
                    let mut rem = n;
                    let mut wi = 0usize;
                    while rem > 0 {
                        let take = rem.min(64);
                        group_add += c.push_word64(words[wi], take);
                        rem -= take;
                        wi += 1;
                    }
                    wire_add += n;
                }
                ColBuf::Dec32 { col, scale } => {
                    let sc = *scale;
                    {
                        let offs = &framer.st_off[i][..n];
                        let lens = &framer.st_len[i][..n];
                        let dst_vals = &mut framer.st_i64[i][..n];
                        for &(k16, _) in runs {
                            let k = k16 as usize;
                            let off = offs[k] as usize;
                            let f = &win[off..off + lens[k] as usize];
                            let x = pg_numeric_to_scaled_i64_fast(f, sc)?;
                            let val = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?;
                            dst_vals[k] = val as i64;
                        }
                    }
                    group_add += col.push_i32_from_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    wire_add += n * 4;
                }
                ColBuf::Dec64 { col, scale } => {
                    let sc = *scale;
                    {
                        let offs = &framer.st_off[i][..n];
                        let lens = &framer.st_len[i][..n];
                        let dst_vals = &mut framer.st_i64[i][..n];
                        for &(k16, _) in runs {
                            let k = k16 as usize;
                            let off = offs[k] as usize;
                            let f = &win[off..off + lens[k] as usize];
                            dst_vals[k] = pg_numeric_to_scaled_i64_fast(f, sc)?;
                        }
                    }
                    group_add += col.push_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    wire_add += n * 8;
                }
                ColBuf::DecFixed { col, scale } => {
                    let sc = *scale;
                    let len = col.len;
                    let offs = &framer.st_off[i][..n];
                    let lens = &framer.st_len[i][..n];
                    col.reserve_ids(n);
                    for &(k16, run16) in runs {
                        let k = k16 as usize;
                        let off = offs[k] as usize;
                        let f = &win[off..off + lens[k] as usize];
                        let val = numeric_to_scaled_i128(f, sc)?;
                        if len < 16 {
                            let lim = 1i128 << (8 * len - 1);
                            if val < -lim || val >= lim {
                                return Err(dec_overflow(val));
                            }
                        }
                        group_add += col.push_i128_repeat(val, run16 as usize);
                    }
                    wire_add += n * len;
                }
                ColBuf::Date(c) => {
                    group_add += c.push_i32_from_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    wire_add += n * 4;
                }
                ColBuf::Ts(c) => {
                    group_add += c.push_i64_tail_runs(&framer.st_i64[i][..n], runs, n);
                    wire_add += n * 8;
                }
                ColBuf::Bytes(b) => {
                    let offs = &framer.st_off[i][..n];
                    let lens = &framer.st_len[i][..n];
                    match d {
                        Delivered::Uuid => {
                            if b.use_dict {
                                b.dict.reserve_ids(n);
                                b.dict.reserve_run_only(n_tail_runs, n_tail_runs * 64);
                            }
                            for &(k16, run16) in runs {
                                let k = k16 as usize;
                                if lens[k] != 16 {
                                    return Err(bad("uuid"));
                                }
                                let off = offs[k] as usize;
                                let raw16: &[u8; 16] = win[off..off + 16].try_into().unwrap();
                                let (ra, wa) = b.push_uuid_repeat(raw16, run16 as usize);
                                group_add += ra;
                                wire_add += wa;
                            }
                        }
                        Delivered::Json => {
                            b.has_last_uuid = false;
                            if b.use_dict {
                                let (ga, wa) =
                                    b.dict.push_tail_runs(win, offs, lens, runs, true, n);
                                group_add += ga;
                                wire_add += wa;
                            } else {
                                let added = b.plain.push_tail_runs(win, offs, lens, runs, true);
                                group_add += added;
                                wire_add += added;
                                if can_seal_cols
                                    && self.defs[i].is_empty()
                                    && self.skip_snappy[i] == Some(false)
                                    && !is_key
                                    && b.plain.len >= HEADROOM + (128 << 10)
                                {
                                    seal_delta +=
                                        b.plain.seal_hot_pages(&mut self.fast_scratch)?;
                                }
                            }
                        }
                        _ => {
                            b.has_last_uuid = false;
                            if b.use_dict {
                                let (ga, wa) =
                                    b.dict.push_tail_runs(win, offs, lens, runs, false, n);
                                group_add += ga;
                                wire_add += wa;
                            } else {
                                let added = b.plain.push_tail_runs(win, offs, lens, runs, false);
                                group_add += added;
                                wire_add += added;
                                if can_seal_cols
                                    && self.defs[i].is_empty()
                                    && self.skip_snappy[i] == Some(false)
                                    && !is_key
                                    && b.plain.len >= HEADROOM + (128 << 10)
                                {
                                    seal_delta +=
                                        b.plain.seal_hot_pages(&mut self.fast_scratch)?;
                                }
                            }
                        }
                    }
                }
            }
            let defs = &mut self.defs[i];
            if !defs.is_empty() {
                defs.resize(defs.len() + n, 1);
                group_add += n * 2;
            }
        }
        Ok(((group_add as isize) + seal_delta, wire_add))
    }

    #[inline(never)]
    fn push_pg_staged_flat(
        &mut self,
        win: &[u8],
        framer: &mut PgParquetFramer,
    ) -> Result<(isize, usize)> {
        let n = framer.st_rows;
        let row0 = self.nrows;
        let ncols = self.cols.len();
        let can_seal_cols = self.total_row_groups > 0 && self.direct_mode;
        let any_nulls = framer.has_nulls;
        let zero_mask = [0u64; ST_WORDS];
        let mut group_add = 0usize;
        let mut seal_delta = 0isize;
        let mut wire_add = ncols * n * 2;

        for i in 0..ncols {
            if any_nulls {
                let null_bits = st_mask_words(&framer.col_nulls[i], n);
                if !st_words_is_zero(&null_bits) {
                    let (ga, wa) = self.push_pg_col_nullable(
                        i, n, row0, false, &zero_mask, &null_bits, win, framer,
                    )?;
                    group_add += ga;
                    wire_add += wa;
                    continue;
                }
            }
            let is_st_i64 = self.pg_plan.col_is_st_i64[i];
            let is_key = self.is_key_col(i);
            let d = &self.delivered[i];
            match &mut self.cols[i] {
                ColBuf::I64(c) => {
                    if is_st_i64 {
                        group_add += c.push_i64_batch(&framer.st_i64[i][..n]);
                    } else {
                        let offs = &framer.st_off[i][..n];
                        let lens = &framer.st_len[i][..n];
                        for k in 0..n {
                            let off = offs[k] as usize;
                            let v = decode_pg_st_i64_cell(d, &win[off..off + lens[k] as usize])?;
                            group_add += c.push_i64(v);
                        }
                    }
                    wire_add += n * 8;
                }
                ColBuf::F32(c) => {
                    group_add += c.push_f32_bits_from_i64_batch(&framer.st_i64[i][..n]);
                    wire_add += n * 4;
                }
                ColBuf::F64(c) => {
                    group_add += c.push_f64_bits_batch(&framer.st_i64[i][..n]);
                    wire_add += n * 8;
                }
                ColBuf::Bool(c) => {
                    group_add += c.push_batch_my(&framer.st_i64[i][..n]);
                    wire_add += n;
                }
                ColBuf::Dec32 { col, scale } => {
                    let sc = *scale;
                    {
                        let offs = &framer.st_off[i][..n];
                        let lens = &framer.st_len[i][..n];
                        let dst_vals = &mut framer.st_i64[i][..n];
                        let mut last_raw: &[u8] = &[];
                        let mut last_v: i64 = 0;
                        let mut has_last = false;
                        for k in 0..n {
                            let off = offs[k] as usize;
                            let f = &win[off..off + lens[k] as usize];
                            dst_vals[k] = if has_last && eq_bytes_fast(f, last_raw) {
                                last_v
                            } else {
                                let x = pg_numeric_to_scaled_i64_fast(f, sc)?;
                                let val = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?
                                    as i64;
                                last_raw = f;
                                last_v = val;
                                has_last = true;
                                val
                            };
                        }
                    }
                    group_add += col.push_i32_from_i64_batch(&framer.st_i64[i][..n]);
                    wire_add += n * 4;
                }
                ColBuf::Dec64 { col, scale } => {
                    let sc = *scale;
                    {
                        let offs = &framer.st_off[i][..n];
                        let lens = &framer.st_len[i][..n];
                        let dst_vals = &mut framer.st_i64[i][..n];
                        let mut last_raw: &[u8] = &[];
                        let mut last_v: i64 = 0;
                        let mut has_last = false;
                        for k in 0..n {
                            let off = offs[k] as usize;
                            let f = &win[off..off + lens[k] as usize];
                            dst_vals[k] = if has_last && eq_bytes_fast(f, last_raw) {
                                last_v
                            } else {
                                let val = pg_numeric_to_scaled_i64_fast(f, sc)?;
                                last_raw = f;
                                last_v = val;
                                has_last = true;
                                val
                            };
                        }
                    }
                    group_add += col.push_i64_batch(&framer.st_i64[i][..n]);
                    wire_add += n * 8;
                }
                ColBuf::DecFixed { col, scale } => {
                    let sc = *scale;
                    let len = col.len;
                    let offs = &framer.st_off[i][..n];
                    let lens = &framer.st_len[i][..n];
                    let mut last_raw: &[u8] = &[];
                    let mut last_v: i128 = 0;
                    let mut has_last = false;
                    for k in 0..n {
                        let off = offs[k] as usize;
                        let f = &win[off..off + lens[k] as usize];
                        let x = if has_last && eq_bytes_fast(f, last_raw) {
                            last_v
                        } else {
                            let val = numeric_to_scaled_i128(f, sc)?;
                            if len < 16 {
                                let lim = 1i128 << (8 * len - 1);
                                if val < -lim || val >= lim {
                                    return Err(dec_overflow(val));
                                }
                            }
                            last_raw = f;
                            last_v = val;
                            has_last = true;
                            val
                        };
                        group_add += col.push_i128(x);
                    }
                    wire_add += n * len;
                }
                ColBuf::Date(c) => {
                    group_add += c.push_i32_from_i64_batch(&framer.st_i64[i][..n]);
                    wire_add += n * 4;
                }
                ColBuf::Ts(c) => {
                    group_add += c.push_i64_batch(&framer.st_i64[i][..n]);
                    wire_add += n * 8;
                }
                ColBuf::Bytes(b) => {
                    let offs = &framer.st_off[i][..n];
                    let lens = &framer.st_len[i][..n];
                    match d {
                        Delivered::Uuid => {
                            if b.use_dict {
                                b.dict.reserve_ids(n);
                            }
                            for k in 0..n {
                                if lens[k] != 16 {
                                    return Err(bad("uuid"));
                                }
                                let off = offs[k] as usize;
                                let raw16: &[u8; 16] = win[off..off + 16].try_into().unwrap();
                                let (ra, wa) = b.push_uuid(raw16);
                                group_add += ra;
                                wire_add += wa;
                            }
                        }
                        Delivered::Json => {
                            b.has_last_uuid = false;
                            if b.use_dict {
                                let (ga, wa) = b.dict.push_staged_json_slices(win, offs, lens);
                                group_add += ga;
                                wire_add += wa;
                            } else {
                                let added = b.plain.push_staged_json_slices(win, offs, lens);
                                group_add += added;
                                wire_add += added;
                                if can_seal_cols
                                    && self.defs[i].is_empty()
                                    && self.skip_snappy[i] == Some(false)
                                    && !is_key
                                    && b.plain.len >= HEADROOM + (128 << 10)
                                {
                                    seal_delta +=
                                        b.plain.seal_hot_pages(&mut self.fast_scratch)?;
                                }
                            }
                        }
                        _ => {
                            b.has_last_uuid = false;
                            if b.use_dict {
                                let (ga, wa) = b.dict.push_staged_slices(win, offs, lens);
                                group_add += ga;
                                wire_add += wa;
                            } else {
                                let added = b.plain.push_staged_slices(win, offs, lens);
                                group_add += added;
                                wire_add += added;
                                if can_seal_cols
                                    && self.defs[i].is_empty()
                                    && self.skip_snappy[i] == Some(false)
                                    && !is_key
                                    && b.plain.len >= HEADROOM + (128 << 10)
                                {
                                    seal_delta +=
                                        b.plain.seal_hot_pages(&mut self.fast_scratch)?;
                                }
                            }
                        }
                    }
                }
            }
            let defs = &mut self.defs[i];
            if !defs.is_empty() {
                defs.resize(defs.len() + n, 1);
                group_add += n * 2;
            }
        }
        Ok(((group_add as isize) + seal_delta, wire_add))
    }

    pub(crate) fn push_pg_staged(
        &mut self,
        win: &[u8],
        framer: &mut PgParquetFramer,
    ) -> Result<()> {
        let n = framer.st_rows;
        if n == 0 {
            return Ok(());
        }
        let row0 = self.nrows;
        let tail_same = st_mask_words(&framer.tail_same_mask, n);
        let (group_delta, wire_add) = if !st_words_is_zero(&tail_same) {
            self.push_pg_staged_tail_runs(win, framer, &tail_same)?
        } else {
            self.push_pg_staged_flat(win, framer)?
        };
        self.group_bytes = ((self.group_bytes as isize) + group_delta).max(0) as usize;
        self.wire_rg_bytes += wire_add;
        self.nrows += n;
        if self.total_row_groups > 0 && (row0 >> 11) != (self.nrows >> 11) {
            self.check_mid_group_dict_spills();
        }
        framer.st_rows = 0;
        framer.tail_same_mask = [0; ST_WORDS];
        if self.group_bytes >= self.rg_bytes
            || self.wire_rg_bytes >= self.wire_rg_cap()
            || self.nrows >= self.max_rg_rows
        {
            self.flush_row_group()?;
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn push_my_col_nullable(
        &mut self,
        i: usize,
        n: usize,
        row0: usize,
        any_wide: bool,
        null_bits: &[u64; ST_WORDS],
        stager: &MyParquetStager,
        buf: &[u8],
    ) -> Result<(usize, usize)> {
        self.prepare_nullable_col_defs(i, row0)?;
        let non_nulls = n - st_words_count_ones(null_bits);
        let defs = &mut self.defs[i];
        let defs_before = defs.len();
        let mut group_add = 0usize;
        let mut wire_add = 0usize;
        match &mut self.cols[i] {
            ColBuf::I64(c) | ColBuf::Ts(c) => {
                let vals = &stager.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_i64(vals[k]);
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::Date(c) => {
                let vals = &stager.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_i32(vals[k] as i32);
                    }
                }
                wire_add += non_nulls * 4;
            }
            ColBuf::F32(c) => {
                let vals = &stager.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_f32(f32::from_bits(vals[k] as u32));
                    }
                }
                wire_add += non_nulls * 4;
            }
            ColBuf::F64(c) => {
                let vals = &stager.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push_f64(f64::from_bits(vals[k] as u64));
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::Bool(c) => {
                let vals = &stager.st_i64[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        group_add += c.push(vals[k] != 0);
                    }
                }
                wire_add += non_nulls;
            }
            ColBuf::Dec64 { col, .. } => {
                if any_wide && stager.col_wide[i] {
                    let vals = &stager.st_i128[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            let x = vals[k];
                            let v = i64::try_from(x).map_err(|_| dec_overflow(x))?;
                            group_add += col.push_i64(v);
                        }
                    }
                } else {
                    let vals = &stager.st_i64[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            group_add += col.push_i64(vals[k]);
                        }
                    }
                }
                wire_add += non_nulls * 8;
            }
            ColBuf::Dec32 { col, .. } => {
                if any_wide && stager.col_wide[i] {
                    let vals = &stager.st_i128[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            let x = vals[k];
                            let v = i32::try_from(x).map_err(|_| dec_overflow(x))?;
                            group_add += col.push_i32(v);
                        }
                    }
                } else {
                    let vals = &stager.st_i64[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            let x = vals[k];
                            let v = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?;
                            group_add += col.push_i32(v);
                        }
                    }
                }
                wire_add += non_nulls * 4;
            }
            ColBuf::DecFixed { col, .. } => {
                let len = col.len;
                if any_wide && stager.col_wide[i] {
                    let vals = &stager.st_i128[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            let x = vals[k];
                            if len < 16 {
                                let lim = 1i128 << (8 * len - 1);
                                if x < -lim || x >= lim {
                                    return Err(dec_overflow(x));
                                }
                            }
                            group_add += col.push_i128(x);
                        }
                    }
                } else {
                    let vals = &stager.st_i64[i][..n];
                    for k in 0..n {
                        if st_get_bit(null_bits, k) {
                            defs.push(0);
                        } else {
                            defs.push(1);
                            let x = vals[k] as i128;
                            if len < 16 {
                                let lim = 1i128 << (8 * len - 1);
                                if x < -lim || x >= lim {
                                    return Err(dec_overflow(x));
                                }
                            }
                            group_add += col.push_i128(x);
                        }
                    }
                }
                wire_add += non_nulls * len;
            }
            ColBuf::Bytes(b) => {
                if b.use_dict {
                    b.dict.reserve_ids(non_nulls);
                }
                let offs = &stager.st_off[i][..n];
                let lens = &stager.st_len[i][..n];
                for k in 0..n {
                    if st_get_bit(null_bits, k) {
                        defs.push(0);
                    } else {
                        defs.push(1);
                        let off = offs[k] as usize;
                        let raw = &buf[off..off + lens[k] as usize];
                        let (ra, wa) = b.push(raw);
                        group_add += ra;
                        wire_add += wa;
                    }
                }
            }
        }
        group_add += (defs.len() - defs_before) * 2;
        Ok((group_add, wire_add))
    }

    /// Column-major batch push for MySQL `MyParquetStager`: keeps the hot NULL-free path
    /// straight-line and L1i-compact while outlining cold nullable columns to `push_my_col_nullable`.
    pub(crate) fn push_my_staged(&mut self, stager: &MyParquetStager, buf: &[u8]) -> Result<()> {
        let n = stager.st_rows;
        if n == 0 {
            return Ok(());
        }
        let row0 = self.nrows;
        let ncols = self.cols.len();
        let can_seal_cols = self.total_row_groups > 0 && self.direct_mode;
        let any_nulls = stager.has_nulls;
        let any_wide = stager.has_wide;
        let def_charge = ncols * n * 2;
        let mut group_add = 0usize;
        let mut seal_delta = 0isize;
        let mut wire_add = def_charge;

        for i in 0..ncols {
            if any_nulls {
                let null_bits = st_mask_words(&stager.col_nulls[i], n);
                if !st_words_is_zero(&null_bits) {
                    let (ga, wa) =
                        self.push_my_col_nullable(i, n, row0, any_wide, &null_bits, stager, buf)?;
                    group_add += ga;
                    wire_add += wa;
                    continue;
                }
            }
            let is_key = self.is_key_col(i);
            match &mut self.cols[i] {
                ColBuf::I64(c) | ColBuf::Ts(c) => {
                    group_add += c.push_i64_batch(&stager.st_i64[i][..n]);
                    wire_add += n * 8;
                }
                ColBuf::Date(c) => {
                    group_add += c.push_i32_from_i64_batch(&stager.st_i64[i][..n]);
                    wire_add += n * 4;
                }
                ColBuf::F32(c) => {
                    group_add += c.push_f32_bits_from_i64_batch(&stager.st_i64[i][..n]);
                    wire_add += n * 4;
                }
                ColBuf::F64(c) => {
                    group_add += c.push_f64_bits_batch(&stager.st_i64[i][..n]);
                    wire_add += n * 8;
                }
                ColBuf::Bool(c) => {
                    group_add += c.push_batch_my(&stager.st_i64[i][..n]);
                    wire_add += n;
                }
                ColBuf::Dec64 { col, .. } => {
                    if any_wide && stager.col_wide[i] {
                        let vals = &stager.st_i128[i][..n];
                        for &x in vals {
                            let v = i64::try_from(x).map_err(|_| dec_overflow(x))?;
                            group_add += col.push_i64(v);
                        }
                    } else {
                        group_add += col.push_i64_batch(&stager.st_i64[i][..n]);
                    }
                    wire_add += n * 8;
                }
                ColBuf::Dec32 { col, .. } => {
                    if any_wide && stager.col_wide[i] {
                        let vals = &stager.st_i128[i][..n];
                        for &x in vals {
                            let v = i32::try_from(x).map_err(|_| dec_overflow(x))?;
                            group_add += col.push_i32(v);
                        }
                    } else {
                        let vals = &stager.st_i64[i][..n];
                        let mut tmp = [0i32; MY_ST_K];
                        for k in 0..n {
                            let x = vals[k];
                            tmp[k] = i32::try_from(x).map_err(|_| dec_overflow(x as i128))?;
                        }
                        group_add += col.push_i32_batch(&tmp[..n]);
                    }
                    wire_add += n * 4;
                }
                ColBuf::DecFixed { col, .. } => {
                    let len = col.len;
                    if any_wide && stager.col_wide[i] {
                        let vals = &stager.st_i128[i][..n];
                        for &x in vals {
                            if len < 16 {
                                let lim = 1i128 << (8 * len - 1);
                                if x < -lim || x >= lim {
                                    return Err(dec_overflow(x));
                                }
                            }
                            group_add += col.push_i128(x);
                        }
                    } else {
                        let vals = &stager.st_i64[i][..n];
                        for &v in vals {
                            let x = v as i128;
                            if len < 16 {
                                let lim = 1i128 << (8 * len - 1);
                                if x < -lim || x >= lim {
                                    return Err(dec_overflow(x));
                                }
                            }
                            group_add += col.push_i128(x);
                        }
                    }
                    wire_add += n * len;
                }
                ColBuf::Bytes(b) => {
                    let offs = &stager.st_off[i][..n];
                    let lens = &stager.st_len[i][..n];
                    b.has_last_uuid = false;
                    if b.use_dict {
                        let (ga, wa) = b.dict.push_staged_slices(buf, offs, lens);
                        group_add += ga;
                        wire_add += wa;
                    } else {
                        let added = b.plain.push_staged_slices(buf, offs, lens);
                        group_add += added;
                        wire_add += added;
                        if can_seal_cols
                            && self.defs[i].is_empty()
                            && self.skip_snappy[i] == Some(false)
                            && !is_key
                            && b.plain.len >= HEADROOM + (128 << 10)
                        {
                            seal_delta += b.plain.seal_hot_pages(&mut self.fast_scratch)?;
                        }
                    }
                }
            }
            let defs = &mut self.defs[i];
            if !defs.is_empty() {
                defs.resize(defs.len() + n, 1);
                group_add += n * 2;
            }
        }
        self.group_bytes =
            ((self.group_bytes as isize) + (group_add as isize) + seal_delta).max(0) as usize;
        self.wire_rg_bytes += wire_add;
        self.nrows += n;
        if self.total_row_groups > 0 && (row0 >> 11) != (self.nrows >> 11) {
            self.check_mid_group_dict_spills();
        }
        if self.group_bytes >= self.rg_bytes
            || self.wire_rg_bytes >= self.wire_rg_cap()
            || self.nrows >= self.max_rg_rows
        {
            self.flush_row_group()?;
        }
        Ok(())
    }

    // ========================================================================
    // Direct typed cell pushers (for MySQL MyWire binary protocol bypass)
    // ========================================================================

    #[inline]
    pub(crate) fn push_direct_null(&mut self, i: usize) -> Result<()> {
        if self.is_key_col(i) {
            return Err(Error::Transfer(
                "merge key column contains NULL — a merge key must identify its row".into(),
            ));
        }
        if self.required.get(i).copied().unwrap_or(false) {
            return Err(Error::InvalidInput(format!(
                "column '{}' is REQUIRED in the destination table and a source row \
                 holds NULL in it — written anyway, readers would trust a NOT NULL \
                 that does not hold. Fill the NULLs in a source view (COALESCE), or \
                 make the column optional in the destination",
                self.schema.get_fields()[i].name()
            )));
        }
        if self.defs[i].is_empty() {
            self.defs[i].resize(self.nrows, 1);
        }
        self.defs[i].push(0);
        self.group_bytes += 2;
        self.wire_rg_bytes += 2;
        Ok(())
    }

    #[inline(always)]
    fn note_direct_non_null(&mut self, i: usize, res_add: usize, wire_add: usize) {
        self.group_bytes += res_add + 2;
        self.wire_rg_bytes += wire_add + 2;
        if !self.defs[i].is_empty() {
            self.defs[i].push(1);
        }
    }

    fn update_wm(&mut self, v: String, numeric: bool) {
        let ord = match &self.wm {
            None => std::cmp::Ordering::Greater,
            Some(cur) => crate::plan::wm_cmp(&v, cur, numeric),
        };
        if ord == std::cmp::Ordering::Greater {
            self.wm = Some(v);
        }
    }

    fn render_scaled_decimal(scaled: i128, scale: u32) -> String {
        if scale == 0 {
            scaled.to_string()
        } else {
            let neg = scaled < 0;
            let abs = scaled.unsigned_abs().to_string();
            let abs = if abs.len() <= scale as usize {
                format!("{}{}", "0".repeat(scale as usize + 1 - abs.len()), abs)
            } else {
                abs
            };
            let (int, frac) = abs.split_at(abs.len() - scale as usize);
            format!("{}{int}.{frac}", if neg { "-" } else { "" })
        }
    }

    #[inline(always)]
    pub(crate) fn push_direct_i64(&mut self, i: usize, v: i64) -> Result<()> {
        let res = match &mut self.cols[i] {
            ColBuf::I64(c) => c.push_i64(v),
            _ => return Err(Error::Transfer("parquet direct push: expected I64".into())),
        };
        self.note_direct_non_null(i, res, 8);
        if let Some((idx, numeric)) = self.cursor {
            if idx == i {
                self.update_wm(v.to_string(), numeric);
            }
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_bool(&mut self, i: usize, v: bool) -> Result<()> {
        let res = match &mut self.cols[i] {
            ColBuf::Bool(c) => c.push(v),
            _ => return Err(Error::Transfer("parquet direct push: expected Bool".into())),
        };
        self.note_direct_non_null(i, res, 1);
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_f32(&mut self, i: usize, v: f32) -> Result<()> {
        let res = match &mut self.cols[i] {
            ColBuf::F32(c) => c.push_f32(v),
            _ => return Err(Error::Transfer("parquet direct push: expected F32".into())),
        };
        self.note_direct_non_null(i, res, 4);
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_f64(&mut self, i: usize, v: f64) -> Result<()> {
        let res = match &mut self.cols[i] {
            ColBuf::F64(c) => c.push_f64(v),
            _ => return Err(Error::Transfer("parquet direct push: expected F64".into())),
        };
        self.note_direct_non_null(i, res, 8);
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_date_days(&mut self, i: usize, unix_days: i32) -> Result<()> {
        let res = match &mut self.cols[i] {
            ColBuf::Date(c) => c.push_i32(unix_days),
            _ => return Err(Error::Transfer("parquet direct push: expected Date".into())),
        };
        self.note_direct_non_null(i, res, 4);
        if let Some((idx, numeric)) = self.cursor {
            if idx == i {
                let s = render_date_days(unix_days as i64)?;
                self.update_wm(s, numeric);
            }
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_ts_micros(&mut self, i: usize, unix_us: i64) -> Result<()> {
        let res = match &mut self.cols[i] {
            ColBuf::Ts(c) => c.push_i64(unix_us),
            _ => return Err(Error::Transfer("parquet direct push: expected Ts".into())),
        };
        self.note_direct_non_null(i, res, 8);
        if let Some((idx, numeric)) = self.cursor {
            if idx == i {
                let utc = matches!(self.delivered[i], Delivered::DateTime { utc: true });
                let s = render_ts_micros(unix_us, utc)?;
                self.update_wm(s, numeric);
            }
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_dec_i64(&mut self, i: usize, scaled: i64) -> Result<()> {
        let (res, wire, scale) = match &mut self.cols[i] {
            ColBuf::Dec64 { col, scale } => (col.push_i64(scaled), 8, *scale),
            ColBuf::Dec32 { col, scale } => {
                let v = i32::try_from(scaled).map_err(|_| dec_overflow(scaled as i128))?;
                (col.push_i32(v), 4, *scale)
            }
            ColBuf::DecFixed { col, scale } => {
                let x = scaled as i128;
                let len = col.len;
                if len < 16 {
                    let lim = 1i128 << (8 * len - 1);
                    if x < -lim || x >= lim {
                        return Err(dec_overflow(x));
                    }
                }
                (col.push_i128(x), len, *scale)
            }
            _ => return Err(Error::Transfer("parquet direct push: expected Decimal".into())),
        };
        self.note_direct_non_null(i, res, wire);
        if let Some((idx, numeric)) = self.cursor {
            if idx == i {
                let s = Self::render_scaled_decimal(scaled as i128, scale);
                self.update_wm(s, numeric);
            }
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn push_direct_dec_i128(&mut self, i: usize, x: i128) -> Result<()> {
        let (res, wire, scale) = match &mut self.cols[i] {
            ColBuf::Dec32 { col, scale } => {
                let v = i32::try_from(x).map_err(|_| dec_overflow(x))?;
                (col.push_i32(v), 4, *scale)
            }
            ColBuf::Dec64 { col, scale } => {
                let v = i64::try_from(x).map_err(|_| dec_overflow(x))?;
                (col.push_i64(v), 8, *scale)
            }
            ColBuf::DecFixed { col, scale } => {
                let len = col.len;
                if len < 16 {
                    let lim = 1i128 << (8 * len - 1);
                    if x < -lim || x >= lim {
                        return Err(dec_overflow(x));
                    }
                }
                (col.push_i128(x), len, *scale)
            }
            _ => return Err(Error::Transfer("parquet direct push: expected Decimal".into())),
        };
        self.note_direct_non_null(i, res, wire);
        if let Some((idx, numeric)) = self.cursor {
            if idx == i {
                let s = Self::render_scaled_decimal(x, scale);
                self.update_wm(s, numeric);
            }
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn push_direct_bytes(&mut self, i: usize, raw: &[u8]) -> Result<()> {
        let (res, wire) = match &mut self.cols[i] {
            ColBuf::Bytes(b) => b.push(raw),
            _ => return Err(Error::Transfer("parquet direct push: expected Bytes".into())),
        };
        self.note_direct_non_null(i, res, wire);
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn finish_direct_row(&mut self) -> Result<()> {
        let prev = self.nrows;
        self.nrows += 1;
        if self.total_row_groups > 0 && (prev >> 11) != (self.nrows >> 11) {
            self.check_mid_group_dict_spills();
        }
        if self.group_bytes >= self.rg_bytes
            || self.wire_rg_bytes >= self.wire_rg_cap()
            || self.nrows >= self.max_rg_rows
        {
            self.flush_row_group()?;
        }
        Ok(())
    }

    /// Close the CURRENT parquet file (footer lands in `out`) and open a
    /// fresh writer for the next file. Returns the closed key file's rows when
    /// a key companion is open — S3, GCS, BigQuery and dest_ice ignore it;
    /// the Iceberg merge checks it against its own row count.
    pub(crate) fn finish_file(&mut self) -> Result<Option<u64>> {
        self.flush_row_group()?;
        if !self.writer_opened {
            // A file with no row group still closes as valid parquet.
            self.open_writer()?;
        }
        let key_rows = if self.direct_mode {
            let rgs = std::mem::take(&mut self.direct_rgs);
            self.out.with_vec(|out_vec| {
                finish_direct_parquet_file(
                    out_vec,
                    &mut self.direct_off,
                    self.schema_descr.clone(),
                    &self.props,
                    self.direct_rows,
                    rgs,
                )
            })?;
            self.direct_off = 0;
            self.direct_rows = 0;
            if let Some(k) = &mut self.key_file {
                let krgs = std::mem::take(&mut k.direct_rgs);
                k.out.with_vec(|k_vec| {
                    finish_direct_parquet_file(
                        k_vec,
                        &mut k.direct_off,
                        k.schema_descr.clone(),
                        &self.props,
                        k.rows as i64,
                        krgs,
                    )
                })?;
                k.direct_off = 0;
                let n = k.rows;
                k.rows = 0;
                Some(n)
            } else {
                None
            }
        } else {
            let writer = self.writer.take().expect("writer open");
            writer
                .close()
                .map_err(|e| Error::Transfer(format!("parquet close: {e}")))?;
            if let Some(k) = &mut self.key_file {
                let kw = k.writer.take().expect("key writer open");
                kw.close()
                    .map_err(|e| Error::Transfer(format!("parquet key close: {e}")))?;
                let n = k.rows;
                k.rows = 0;
                Some(n)
            } else {
                None
            }
        };
        self.writer_opened = false;
        if std::env::var_os("APITAP_DEBUG").is_some() {
            let dict: String = self
                .dict
                .iter()
                .flatten()
                .map(|&d| if d { 'D' } else { '-' })
                .collect();
            eprintln!(
                "[parquet] file row_groups={} encoder arena thaws: reused={} fresh={} \
                 dict={dict} mode={:?}",
                self.row_groups, self.thaws.0, self.thaws.1, self.dict_mode
            );
        }
        self.row_groups = 0;
        Ok(key_rows)
    }
}

/// Parse a decimal ASCII literal (`"-1234.5678"`) directly into an `i128`
/// scaled to `scale` decimal places (matching `numeric_field_from_str` +
/// `numeric_to_scaled_i128` truncation semantics without Postgres base-10000
/// round-tripping).
pub(crate) fn parse_decimal_scaled_i128(s: &str, scale: u32) -> Result<i128> {
    let bad_dec = || Error::Transfer(format!("malformed decimal '{s}'"));
    let (neg, rest) = match s.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int_part, frac_part) = match rest.split_once('.') {
        Some((i, f)) => (i, f),
        None => (rest, ""),
    };
    if int_part.is_empty() && frac_part.is_empty() {
        return Err(bad_dec());
    }
    let mut acc: u128 = 0;
    for &b in int_part.as_bytes() {
        let d = b.wrapping_sub(b'0');
        if d > 9 {
            return Err(bad_dec());
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(d as u128))
            .ok_or_else(|| bad("numeric overflow"))?;
    }
    let frac = frac_part.as_bytes();
    for &b in frac {
        if !b.is_ascii_digit() {
            return Err(bad_dec());
        }
    }
    let sc = scale as usize;
    let take = frac.len().min(sc);
    for &b in &frac[..take] {
        let d = (b - b'0') as u128;
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(d))
            .ok_or_else(|| bad("numeric overflow"))?;
    }
    for _ in take..sc {
        acc = acc
            .checked_mul(10)
            .ok_or_else(|| bad("numeric overflow"))?;
    }
    if neg {
        let max_neg = (i128::MAX as u128) + 1;
        if acc > max_neg {
            return Err(bad("numeric overflow"));
        }
        if acc == max_neg {
            Ok(i128::MIN)
        } else {
            Ok(-(acc as i128))
        }
    } else {
        i128::try_from(acc).map_err(|_| bad("numeric overflow"))
    }
}

#[inline]
fn days_from_civil_fast(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m64 = m as u64;
    let doy = (153 * (if m64 > 2 { m64 - 3 } else { m64 + 9 }) + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

#[inline]
fn parse_u32_ascii(b: &[u8]) -> Option<u32> {
    let mut v = 0u32;
    for &c in b {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        v = v * 10 + d as u32;
    }
    Some(v)
}

#[inline]
fn parse_iso_date_days_fast(b: &[u8]) -> Option<i32> {
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let y = parse_u32_ascii(&b[0..4])? as i64;
    let m = parse_u32_ascii(&b[5..7])?;
    let d = parse_u32_ascii(&b[8..10])?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    i32::try_from(days_from_civil_fast(y, m, d)).ok()
}

#[inline]
fn parse_iso_ts_micros_fast(b: &[u8]) -> Option<i64> {
    if b.len() < 19
        || b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b' ' && b[10] != b'T')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let y = parse_u32_ascii(&b[0..4])? as i64;
    let m = parse_u32_ascii(&b[5..7])?;
    let d = parse_u32_ascii(&b[8..10])?;
    let hh = parse_u32_ascii(&b[11..13])?;
    let mm = parse_u32_ascii(&b[14..16])?;
    let ss = parse_u32_ascii(&b[17..19])?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) || hh >= 24 || mm >= 60 || ss >= 60 {
        return None;
    }
    let mut micros = 0i64;
    let rest = &b[19..];
    if !rest.is_empty() {
        let frac = rest.strip_prefix(b".")?;
        if frac.is_empty() || frac.len() > 6 {
            return None;
        }
        let mut mul = 100_000i64;
        for &c in frac {
            let dig = c.wrapping_sub(b'0');
            if dig > 9 {
                return None;
            }
            micros += dig as i64 * mul;
            mul /= 10;
        }
    }
    let days = days_from_civil_fast(y, m, d);
    let secs = hh as i64 * 3600 + mm as i64 * 60 + ss as i64;
    days.checked_mul(86_400)?
        .checked_add(secs)?
        .checked_mul(1_000_000)?
        .checked_add(micros)
}

/// Render UNIX-epoch microseconds the way `render_cursor` renders a pgcopy
/// timestamp — the Iceberg sink derives watermarks from parquet footer stats
/// (already unix-based) and those strings must compare against state written
/// from the wire path.
pub(crate) fn render_ts_micros(unix_us: i64, utc: bool) -> Result<String> {
    let secs = unix_us.div_euclid(1_000_000);
    let micros = unix_us.rem_euclid(1_000_000) as u32;
    let dt = chrono::DateTime::from_timestamp(secs, micros * 1000)
        .ok_or_else(|| bad("cursor ts range"))?;
    let base = dt.format("%Y-%m-%d %H:%M:%S").to_string();
    let frac = if micros == 0 {
        String::new()
    } else {
        format!(".{}", format!("{micros:06}").trim_end_matches('0'))
    };
    Ok(if utc {
        format!("{base}{frac}+00")
    } else {
        format!("{base}{frac}")
    })
}

/// UNIX-epoch days → `YYYY-MM-DD` (same rendering as the wire path).
pub(crate) fn render_date_days(unix_days: i64) -> Result<String> {
    chrono::DateTime::from_timestamp(unix_days * 86_400, 0)
        .ok_or_else(|| bad("cursor date range"))
        .map(|d| d.format("%Y-%m-%d").to_string())
}

/// Render a cursor value the way the TEXT lane would (PG's own style), so
/// state rows stay comparable across lanes and runs.
fn render_cursor(d: &Delivered, f: &[u8]) -> Result<String> {
    Ok(match d {
        Delivered::Int { .. } => match f.len() {
            2 => i16::from_be_bytes(f.try_into().unwrap()).to_string(),
            4 => i32::from_be_bytes(f.try_into().unwrap()).to_string(),
            _ => i64::from_be_bytes(f.try_into().map_err(|_| bad("cursor int"))?).to_string(),
        },
        Delivered::DateTime { utc } => {
            let us =
                i64::from_be_bytes(f.try_into().map_err(|_| bad("cursor ts"))?) + PG_EPOCH_MICROS;
            render_ts_micros(us, *utc)?
        }
        Delivered::Date => {
            let days = i32::from_be_bytes(f.try_into().map_err(|_| bad("cursor date"))?);
            render_date_days(days as i64 + PG_EPOCH_DAYS as i64)?
        }
        Delivered::Decimal { s, .. } => {
            // BIGINT UNSIGNED rides as Decimal{20,0} on MySQL sources — an
            // unsigned auto-increment PK is the default cursor idiom there.
            let scale = *s as u32;
            let scaled = crate::wire::pgcopy::numeric_to_scaled_i128(f, scale)?;
            if scale == 0 {
                scaled.to_string()
            } else {
                let neg = scaled < 0;
                let abs = scaled.unsigned_abs().to_string();
                let abs = if abs.len() <= scale as usize {
                    format!("{}{}", "0".repeat(scale as usize + 1 - abs.len()), abs)
                } else {
                    abs
                };
                let (int, frac) = abs.split_at(abs.len() - scale as usize);
                format!("{}{int}.{frac}", if neg { "-" } else { "" })
            }
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "cursor column type {other:?} isn't supported on the binary lane"
            )))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    fn field(payload: &[u8]) -> Vec<u8> {
        let mut f = (payload.len() as i32).to_be_bytes().to_vec();
        f.extend_from_slice(payload);
        f
    }

    pub(super) fn copy_stream(rows: &[Vec<Option<Vec<u8>>>]) -> Vec<u8> {
        let mut s = b"PGCOPY\n\xff\r\n\0".to_vec();
        s.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]); // flags + ext len
        for row in rows {
            s.extend_from_slice(&(row.len() as i16).to_be_bytes());
            for f in row {
                match f {
                    Some(p) => s.extend_from_slice(&field(p)),
                    None => s.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
        }
        s.extend_from_slice(&(-1i16).to_be_bytes());
        s
    }

    /// P2-10: a timestamp too large to move to the Unix epoch is an error.
    #[test]
    fn a_timestamp_past_the_unix_range_is_an_error() {
        let names = vec!["ts".into()];
        let delivered = vec![Delivered::DateTime { utc: true }];
        let mut enc = ParquetEncoder::new(names, delivered, None, RowGroup::Mib24).unwrap();
        let stream = copy_stream(&[vec![Some((i64::MAX - 1).to_be_bytes().to_vec())]]);
        assert!(enc.push(&stream).is_err());
    }

    /// P2: a tuple after the trailer is an error, not a silently dropped row.
    #[test]
    fn bytes_after_the_trailer_are_refused() {
        let names = vec!["id".into()];
        let delivered = vec![Delivered::Int {
            bytes: 8,
            unsigned: false,
        }];
        let mut enc = ParquetEncoder::new(names, delivered, None, RowGroup::Mib24).unwrap();
        let row = |v: i64| vec![Some(v.to_be_bytes().to_vec())];
        let mut stream = copy_stream(&[row(1), row(2)]);
        stream.extend_from_slice(&1i16.to_be_bytes());
        stream.extend_from_slice(&field(&3i64.to_be_bytes()));
        let e = enc.push(&stream).unwrap_err().to_string();
        assert!(e.contains("after the trailer"), "{e}");
    }

    #[test]
    fn roundtrips_typed_rows_through_a_real_parquet_reader() {
        let names = vec!["id".into(), "name".into(), "ok".into(), "ts".into()];
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Text,
            Delivered::Bool,
            Delivered::DateTime { utc: true },
        ];
        let mut enc =
            ParquetEncoder::new(names, delivered, Some((0, true)), RowGroup::Mib24).unwrap();
        let stream = copy_stream(&[
            vec![
                Some(7i64.to_be_bytes().to_vec()),
                Some(b"hello".to_vec()),
                Some(vec![1]),
                Some(0i64.to_be_bytes().to_vec()), // PG epoch = 2000-01-01
            ],
            vec![
                Some(42i64.to_be_bytes().to_vec()),
                None,
                Some(vec![0]),
                None,
            ],
        ]);
        // Feed byte-by-byte: chunk boundaries anywhere must be safe.
        let mut rows = 0;
        for b in &stream {
            rows += enc.push(std::slice::from_ref(b)).unwrap();
        }
        assert_eq!(rows, 2);
        assert_eq!(enc.wm.as_deref(), Some("42"));
        enc.finish_file().unwrap();

        let bytes = enc.out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let mut it = reader.get_row_iter(None).unwrap();
        let r1 = it.next().unwrap().unwrap().to_string();
        let r2 = it.next().unwrap().unwrap().to_string();
        assert!(r1.contains("id: 7") && r1.contains("hello"), "{r1}");
        assert!(r1.contains("2000-01-01"), "{r1}");
        assert!(r2.contains("id: 42") && r2.contains("name: null"), "{r2}");
        assert!(it.next().is_none());
    }

    #[test]
    fn decimal_and_date_encode_exactly() {
        // numeric 1234.5678 (from rowbinary's own test vector), scale 4.
        let pg_numeric: Vec<u8> = {
            let mut f = Vec::new();
            f.extend_from_slice(&2i16.to_be_bytes()); // ndigits
            f.extend_from_slice(&0i16.to_be_bytes()); // weight
            f.extend_from_slice(&0i16.to_be_bytes()); // sign +
            f.extend_from_slice(&4i16.to_be_bytes()); // dscale
            f.extend_from_slice(&1234i16.to_be_bytes());
            f.extend_from_slice(&5678i16.to_be_bytes());
            f
        };
        let names = vec!["d".into(), "day".into()];
        let delivered = vec![Delivered::Decimal { p: 18, s: 4 }, Delivered::Date];
        let mut enc = ParquetEncoder::new(names, delivered, None, RowGroup::Mib24).unwrap();
        let stream = copy_stream(&[vec![
            Some(pg_numeric),
            Some(0i32.to_be_bytes().to_vec()), // 2000-01-01
        ]]);
        assert_eq!(enc.push(&stream).unwrap(), 1);
        enc.finish_file().unwrap();
        let bytes = enc.out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let row = reader
            .get_row_iter(None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .to_string();
        assert!(row.contains("1234.5678"), "{row}");
        assert!(row.contains("2000-01-01"), "{row}");
    }

    #[test]
    fn lane_gate_rejects_inexact_columns() {
        assert!(parquet_col_ok("postgres", "int8", None));
        assert!(parquet_col_ok("postgres", "numeric", Some(18)));
        assert!(!parquet_col_ok("postgres", "numeric", None)); // unconstrained -> Float64 bytes
        assert!(!parquet_col_ok("postgres", "numeric", Some(50))); // > i128 digits
        assert!(parquet_col_ok("postgres", "bytea", None)); // Parquet BYTE_ARRAY (no STRING logical type)
        assert!(parquet_col_ok("mysql", "blob", None));
        assert!(!parquet_col_ok("postgres", "inet", None));
        // N18: the MySQL spellings belong to a MySQL source only. A Postgres
        // `time` is int64 micros and `"char"` one raw byte on the wire.
        assert!(!parquet_col_ok("postgres", "time", None));
        assert!(!parquet_col_ok("postgres", "char", None));
        assert!(!parquet_col_ok("github+api", "datetime", None));
        assert!(parquet_col_ok("mysql", "time", None));
        assert!(parquet_col_ok("mysql", "char", None));
        assert!(parquet_col_ok("mysql", "varchar", None));
    }

    #[test]
    fn validate_parquet_cols_reports_all_rejected_columns_with_types_and_limits() {
        let mk = |name: &str, udt: &str, p: Option<i32>, s: Option<i32>| crate::plan::ColumnPlan {
            name: name.into(),
            nullable: true,
            int_pk: false,
            native_ddl: None,
            udt: udt.into(),
            precision: p,
            scale: s,
            base: None,
        };
        let accepted = crate::plan::TablePlan {
            engine: "mysql",
            cols: vec![
                mk("id", "bigint", None, None),
                mk("ok_num", "decimal", Some(38), Some(9)),
                mk("ok_big", "decimal", Some(38), Some(10)),
                mk("raw", "blob", None, None),
            ],
            cursor: None,
            pk_cols: vec!["id".into()],
            cursor_col: None,
            pg_rel: None,
        };
        assert!(validate_parquet_cols("Iceberg", &accepted, "").is_ok());

        let single = crate::plan::TablePlan {
            engine: "mysql",
            cols: vec![mk("amt", "decimal", Some(40), Some(2))],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let err_one = validate_parquet_cols("BigQuery", &single, "")
            .unwrap_err()
            .to_string();
        assert!(err_one.contains("Columns its wire format can't carry: amt (decimal(40,2)) — cast them"), "{err_one}");
        assert!(err_one.contains("Limits: BigQuery DECIMAL/NUMERIC precision is up to 38 digits."), "{err_one}");
        assert!(!err_one.contains("9 fractional"), "{err_one}");

        let multi = crate::plan::TablePlan {
            engine: "mysql",
            cols: vec![
                mk("id", "bigint", None, None),
                mk("amt", "decimal", Some(40), Some(2)),
                mk("rate", "decimal", Some(65), Some(30)),
                mk("shape", "geometry", None, None),
            ],
            cursor: None,
            pk_cols: vec!["id".into()],
            cursor_col: None,
            pg_rel: None,
        };
        let err_multi = validate_parquet_cols("Iceberg", &multi, "")
            .unwrap_err()
            .to_string();
        assert!(err_multi.contains("Columns its wire format can't carry: amt (decimal(40,2)), rate (decimal(65,30)), shape (geometry) — cast them"), "{err_multi}");
        assert_eq!(err_multi.matches("precision is up to 38 digits").count(), 1, "{err_multi}");
        assert!(err_multi.contains("geometry is not supported on Iceberg Parquet"), "{err_multi}");

        let pg_uncon = crate::plan::TablePlan {
            engine: "postgres",
            cols: vec![
                mk("u", "numeric", None, None),
                mk("ip", "inet", None, None),
            ],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let err_pg = validate_parquet_cols("GCS", &pg_uncon, " or use format=csv")
            .unwrap_err()
            .to_string();
        assert!(err_pg.contains("Columns its wire format can't carry: u (unconstrained numeric), ip (inet) — cast them"), "{err_pg}");
        assert!(err_pg.contains("or use format=csv"), "{err_pg}");
    }

    #[test]
    fn b321_ten_realistic_columns_fit_in_600_chars_with_cdc_prefix() {
        let mk = |name: &str, udt: &str, p: Option<i32>, s: Option<i32>| crate::plan::ColumnPlan {
            name: name.into(),
            nullable: true,
            int_pk: false,
            native_ddl: None,
            udt: udt.into(),
            precision: p,
            scale: s,
            base: None,
        };
        let cols: Vec<crate::plan::ColumnPlan> = [
            ("total_amount_usd", "decimal", Some(40), Some(2)),
            ("net_tax_rate", "decimal", Some(50), Some(6)),
            ("gross_revenue_amt", "decimal", Some(45), Some(4)),
            ("unit_cost_price", "decimal", Some(39), Some(2)),
            ("discount_amount", "decimal", Some(42), Some(3)),
            ("freight_charge", "decimal", Some(48), Some(2)),
            ("handling_fee_usd", "decimal", Some(44), Some(4)),
            ("invoice_balance", "decimal", Some(55), Some(8)),
            ("credit_limit_amt", "decimal", Some(60), Some(2)),
            ("settlement_total", "decimal", Some(65), Some(10)),
        ]
        .into_iter()
        .map(|(n, u, p, s)| mk(n, u, p, s))
        .collect();
        let cdc_prefix = "slot group 1/2 (public.orders_1) failed: invalid input: log_based: bootstrap of 'public.financial_transactions' failed (no state written; retry re-bootstraps): ";
        assert_eq!(cdc_prefix.chars().count(), 160);
        for dest in ["BigQuery", "Iceberg", "S3", "GCS"] {
            let plan = crate::plan::TablePlan {
                engine: "mysql",
                cols: cols.clone(),
                cursor: None,
                pk_cols: Vec::new(),
                cursor_col: None,
                pg_rel: None,
            };
            let msg = validate_parquet_cols(dest, &plan, "").unwrap_err().to_string();
            let full = format!("{cdc_prefix}{msg}");
            assert!(full.chars().count() <= 600, "{dest} len={}: {full}", full.chars().count());
            assert!(full.contains(" — cast them"), "{dest}: {full}");
            assert!(full.contains(" more — cast them"), "{dest}: {full}");
            assert!(full.contains("in a source view (for CDC, alter the column type at the source instead of a view)."), "{dest}: {full}");
            assert!(full.contains("Limits: ") && full.contains("up to 38 digits."), "{dest}: {full}");
            for c in &cols[..5] {
                assert!(full.contains(&c.name), "{dest} missing {}: {full}", c.name);
            }
        }
        let ice_pf = crate::logbased::dest_ice::preflight_table_schema(
            "postgres",
            "public.financial_transactions",
            &["id".into()],
            std::iter::once(("id", "int8", None, Some("bigint"))).chain(
                cols.iter()
                    .map(|c| (c.name.as_str(), "numeric", c.precision, None)),
            ),
        )
        .unwrap_err()
        .to_string();
        let pf_full = format!("{cdc_prefix}{ice_pf}");
        assert!(pf_full.chars().count() <= 600, "iceberg preflight len={}: {pf_full}", pf_full.chars().count());
        assert!(pf_full.contains(" — cast them"), "iceberg preflight: {pf_full}");
        assert!(pf_full.contains(" more — cast them"), "iceberg preflight: {pf_full}");
        assert!(pf_full.contains("in a source view (for CDC, alter the column type at the source instead of a view)."), "iceberg preflight: {pf_full}");
        assert!(pf_full.contains("Limits: ") && pf_full.contains("up to 38 digits."), "iceberg preflight: {pf_full}");
        for c in &cols[..5] {
            assert!(pf_full.contains(&c.name), "iceberg preflight missing {}: {pf_full}", c.name);
        }
    }

    #[test]
    fn qa10_accept_reject_parity_table_matches_07520_rules() {
        let mk = |name: &str, udt: &str, p: Option<i32>, s: Option<i32>, ddl: Option<&str>| {
            crate::plan::ColumnPlan {
                name: name.into(),
                nullable: true,
                int_pk: false,
                native_ddl: ddl.map(str::to_string),
                udt: udt.into(),
                precision: p,
                scale: s,
                base: None,
            }
        };

        // 1. BigQuery / Iceberg / S3 / GCS Parquet column parity (PG & MySQL).
        for (udt, p, ok) in [
            ("int2", None, true),
            ("int4", None, true),
            ("int8", None, true),
            ("float4", None, true),
            ("float8", None, true),
            ("bool", None, true),
            ("date", None, true),
            ("timestamp", None, true),
            ("timestamptz", None, true),
            ("uuid", None, true),
            ("json", None, true),
            ("jsonb", None, true),
            ("text", None, true),
            ("varchar", None, true),
            ("bpchar", None, true),
            ("name", None, true),
            ("bytea", None, true),
            ("numeric", Some(1), true),
            ("numeric", Some(38), true),
            ("numeric", None, false),
            ("numeric", Some(39), false),
            ("numeric", Some(65), false),
            ("inet", None, false),
            ("cidr", None, false),
            ("interval", None, false),
            ("time", None, false),
            ("timetz", None, false),
            ("macaddr", None, false),
            ("money", None, false),
            ("xml", None, false),
            ("_int4", None, false),
            ("point", None, false),
        ] {
            assert_eq!(parquet_col_ok("postgres", udt, p), ok, "pg {udt}({p:?})");
            let plan = crate::plan::TablePlan {
                engine: "postgres",
                cols: vec![mk("c", udt, p, p.map(|_| 0), None)],
                cursor: None,
                pk_cols: Vec::new(),
                cursor_col: None,
                pg_rel: None,
            };
            for dest in ["BigQuery", "Iceberg", "S3", "GCS"] {
                assert_eq!(validate_parquet_cols(dest, &plan, "").is_ok(), ok, "{dest} pg {udt}({p:?})");
            }
        }
        assert!(parquet_col_ok("postgres", "numeric", Some(38))); // decimal(38,10) accepted

        for (udt, p, ok) in [
            ("tinyint", None, true),
            ("smallint", None, true),
            ("mediumint", None, true),
            ("int", None, true),
            ("bigint", None, true),
            ("float", None, true),
            ("double", None, true),
            ("decimal", Some(10), true),
            ("decimal", Some(38), true),
            ("date", None, true),
            ("datetime", None, true),
            ("timestamp", None, true),
            ("time", None, true),
            ("year", None, true),
            ("char", None, true),
            ("varchar", None, true),
            ("tinytext", None, true),
            ("text", None, true),
            ("mediumtext", None, true),
            ("longtext", None, true),
            ("json", None, true),
            ("enum", None, true),
            ("set", None, true),
            ("binary", None, true),
            ("varbinary", None, true),
            ("tinyblob", None, true),
            ("blob", None, true),
            ("mediumblob", None, true),
            ("longblob", None, true),
            ("bit", None, true),
            ("decimal", None, false),
            ("decimal", Some(39), false),
            ("decimal", Some(65), false),
            ("geometry", None, false),
            ("point", None, false),
            ("linestring", None, false),
            ("polygon", None, false),
            ("multipoint", None, false),
            ("multilinestring", None, false),
            ("multipolygon", None, false),
            ("geometrycollection", None, false),
        ] {
            assert_eq!(parquet_col_ok("mysql", udt, p), ok, "mysql {udt}({p:?})");
            let plan = crate::plan::TablePlan {
                engine: "mysql",
                cols: vec![mk("c", udt, p, p.map(|_| 0), None)],
                cursor: None,
                pk_cols: Vec::new(),
                cursor_col: None,
                pg_rel: None,
            };
            for dest in ["BigQuery", "Iceberg", "S3", "GCS"] {
                assert_eq!(validate_parquet_cols(dest, &plan, "").is_ok(), ok, "{dest} mysql {udt}({p:?})");
            }
        }

        // 2. Iceberg CDC equality-delete PK parity.
        for (engine, udt, p, ddl, ok) in [
            ("postgres", "int2", None, None, true),
            ("postgres", "int4", None, None, true),
            ("postgres", "int8", None, None, true),
            ("postgres", "text", None, None, true),
            ("postgres", "varchar", None, None, true),
            ("postgres", "bpchar", None, None, true),
            ("postgres", "name", None, None, true),
            ("postgres", "uuid", None, None, true),
            ("postgres", "float4", None, None, false),
            ("postgres", "float8", None, None, false),
            ("postgres", "bool", None, None, false),
            ("postgres", "date", None, None, false),
            ("postgres", "timestamp", None, None, false),
            ("postgres", "timestamptz", None, None, false),
            ("postgres", "numeric", Some(10), None, false),
            ("postgres", "bytea", None, None, false),
            ("mysql", "tinyint", None, None, true),
            ("mysql", "smallint", None, None, true),
            ("mysql", "mediumint", None, None, true),
            ("mysql", "int", None, None, true),
            ("mysql", "bigint", None, Some("bigint unsigned"), true),
            ("mysql", "year", None, None, true),
            ("mysql", "char", None, None, true),
            ("mysql", "varchar", None, None, true),
            ("mysql", "tinytext", None, None, true),
            ("mysql", "text", None, None, true),
            ("mysql", "mediumtext", None, None, true),
            ("mysql", "longtext", None, None, true),
            ("mysql", "enum", None, None, true),
            ("mysql", "set", None, None, true),
            ("mysql", "time", None, None, true),
            ("mysql", "float", None, None, false),
            ("mysql", "double", None, None, false),
            ("mysql", "decimal", Some(10), None, false),
            ("mysql", "date", None, None, false),
            ("mysql", "datetime", None, None, false),
            ("mysql", "timestamp", None, None, false),
            ("mysql", "blob", None, None, false),
            ("mysql", "binary", None, None, false),
            ("mysql", "json", None, None, false),
        ] {
            let res = crate::logbased::dest_ice::preflight_table_schema(
                engine,
                "t",
                &["k".into()],
                [("k", udt, p, ddl)],
            );
            assert_eq!(res.is_ok(), ok, "iceberg pk {engine} {udt}: {res:?}");
        }

        // 3. Postgres uncovered_cols parity (`MyTsv` and `RowBinary`).
        for (udt, p, s, ok) in [
            ("numeric", None, None, true),
            ("numeric", Some(65), Some(30), true),
            ("numeric", Some(38), Some(10), true),
            ("bytea", None, None, true),
            ("jsonb", None, None, true),
            ("uuid", None, None, true),
            ("numeric", Some(66), Some(2), false),
            ("numeric", Some(40), Some(31), false),
            ("numeric", Some(5), Some(6), false),
            ("numeric", Some(10), Some(-1), false),
            ("inet", None, None, false),
            ("interval", None, None, false),
            ("_int4", None, None, false),
        ] {
            assert_eq!(
                crate::wire::pgmytsv::my_tsv_type(udt, p, s).is_some(),
                ok,
                "my_tsv {udt}({p:?},{s:?})"
            );
        }
        for (udt, p, s, ok) in [
            ("numeric", None, None, true),
            ("numeric", Some(38), Some(9), true),
            ("numeric", Some(38), Some(10), true),
            ("json", None, None, true),
            ("jsonb", None, None, true),
            ("uuid", None, None, true),
            ("date", None, None, true),
            ("timestamptz", None, None, true),
            ("numeric", Some(39), Some(2), false),
            ("numeric", Some(39), None, false),
            ("bytea", None, None, false),
            ("inet", None, None, false),
            ("interval", None, None, false),
            ("_int4", None, None, false),
        ] {
            assert_eq!(
                crate::wire::rowbinary::rb_type(udt, p, s).is_some(),
                ok,
                "rb {udt}({p:?},{s:?})"
            );
        }

        // 4. MySQL probe (`my_rb`) parity.
        for (udt, p, s, ok) in [
            ("tinyint", None, None, true),
            ("smallint", None, None, true),
            ("mediumint", None, None, true),
            ("int", None, None, true),
            ("bigint", None, None, true),
            ("float", None, None, true),
            ("double", None, None, true),
            ("decimal", Some(65), Some(30), true),
            ("date", None, None, true),
            ("datetime", None, None, true),
            ("timestamp", None, None, true),
            ("year", None, None, true),
            ("char", None, None, true),
            ("varchar", None, None, true),
            ("tinytext", None, None, true),
            ("text", None, None, true),
            ("mediumtext", None, None, true),
            ("longtext", None, None, true),
            ("enum", None, None, true),
            ("set", None, None, true),
            ("json", None, None, true),
            ("time", None, None, true),
            ("binary", None, None, true),
            ("varbinary", None, None, true),
            ("tinyblob", None, None, true),
            ("blob", None, None, true),
            ("mediumblob", None, None, true),
            ("longblob", None, None, true),
            ("bit", None, None, true),
            ("geometry", None, None, false),
            ("point", None, None, false),
            ("linestring", None, None, false),
            ("polygon", None, None, false),
            ("multipoint", None, None, false),
            ("multilinestring", None, None, false),
            ("multipolygon", None, None, false),
            ("geometrycollection", None, None, false),
            ("vector", None, None, false),
        ] {
            let c = mk("x", udt, p, s, None);
            assert_eq!(crate::source::mysql::my_rb_ok_for_test(&c), ok, "mysql probe {udt}");
        }
    }

    #[test]
    fn binary_columns_encode_as_raw_parquet_byte_array_for_pg_and_mysql() {
        assert!(parquet_col_ok("postgres", "bytea", None));
        assert!(!parquet_col_ok("postgres", "bit", None));
        for udt in [
            "binary",
            "varbinary",
            "tinyblob",
            "blob",
            "mediumblob",
            "longblob",
            "bit",
        ] {
            assert!(parquet_col_ok("mysql", udt, None), "mysql {udt}");
        }
        assert!(!parquet_col_ok("mysql", "geometry", None));

        // Raw Parquet BYTE_ARRAY must carry NO UTF-8 String logical type.
        let field = parquet_field("blob", &Delivered::Bytes, 2, ParquetLane::Iceberg).unwrap();
        assert!(
            field.get_basic_info().logical_type().is_none(),
            "Delivered::Bytes must not set LogicalType::String"
        );

        let raw_non_utf8: Vec<u8> = vec![0x00, 0xff, 0xfe, 0x80, 0x42];
        let names = vec!["id".into(), "blob".into()];
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Bytes,
        ];
        let plan = PgPqPlan::compile(&delivered);
        let mut enc = ParquetEncoder::new(names, delivered, None, RowGroup::Mib24).unwrap();
        let stream = copy_stream(&[
            vec![Some(1i64.to_be_bytes().to_vec()), Some(raw_non_utf8.clone())],
            vec![Some(2i64.to_be_bytes().to_vec()), Some(Vec::new())],
            vec![Some(3i64.to_be_bytes().to_vec()), None],
        ]);
        // Wrap stream in one Postgres CopyData ('d') frame to exercise PgPqPlan staged path.
        let mut framed = Vec::with_capacity(stream.len() + 10);
        framed.push(b'd');
        framed.extend_from_slice(&((stream.len() + 4) as u32).to_be_bytes());
        framed.extend_from_slice(&stream);
        framed.push(b'c');
        framed.extend_from_slice(&4u32.to_be_bytes());

        let mut framer = PgParquetFramer::new(2);
        let mut pos = 0usize;
        let mut total = 0u64;
        loop {
            let (next_pos, stop) = framer
                .stage_pg_batch(&framed, pos, &plan, enc.rg_budget_rem())
                .unwrap();
            pos = next_pos;
            if framer.st_rows() > 0 {
                total += framer.st_rows() as u64;
                enc.push_pg_staged(&framed, &mut framer).unwrap();
            }
            if matches!(stop, PgStageStop::Control | PgStageStop::NeedMore) {
                break;
            }
        }
        assert_eq!(total, 3);
        enc.finish_file().unwrap();

        let bytes = enc.out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let rows: Vec<_> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert_eq!(rows.len(), 3);
        use parquet::record::Field;
        assert_eq!(rows[0].get_column_iter().nth(1).unwrap().1, &Field::Bytes(raw_non_utf8.into()));
        assert_eq!(rows[1].get_column_iter().nth(1).unwrap().1, &Field::Bytes(Vec::<u8>::new().into()));
        assert_eq!(rows[2].get_column_iter().nth(1).unwrap().1, &Field::Null);
    }

    #[test]
    fn cursor_renders_pg_style() {
        assert_eq!(
            render_cursor(&Delivered::DateTime { utc: true }, &0i64.to_be_bytes()).unwrap(),
            "2000-01-01 00:00:00+00"
        );
        assert_eq!(
            render_cursor(
                &Delivered::DateTime { utc: false },
                &1_500_000i64.to_be_bytes()
            )
            .unwrap(),
            "2000-01-01 00:00:01.5"
        );
    }

    /// numeric 1.23 (ndigits 1, weight 0, sign +, dscale 2).
    fn pg_numeric() -> Vec<u8> {
        let mut f = Vec::new();
        f.extend_from_slice(&1i16.to_be_bytes());
        f.extend_from_slice(&0i16.to_be_bytes());
        f.extend_from_slice(&0i16.to_be_bytes());
        f.extend_from_slice(&2i16.to_be_bytes());
        f.extend_from_slice(&123i16.to_be_bytes());
        f
    }

    /// T4b. The running counter is the only thing between the builders and an
    /// out-of-memory kill, so it must equal the resident sum after every push
    /// — the `ColBuf::bytes` re-sum is the oracle. A uuid's resident bytes are
    /// its fixed 36-byte hyphenated text plus the ByteArray overhead, never
    /// the 16 wire bytes.
    #[test]
    fn running_group_bytes_equals_the_resident_sum() {
        let names: Vec<String> = ["i", "f4", "f8", "b", "d", "day", "ts", "u", "j", "t", "raw"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Float32,
            Delivered::Float64,
            Delivered::Bool,
            Delivered::Decimal { p: 18, s: 2 },
            Delivered::Date,
            Delivered::DateTime { utc: true },
            Delivered::Uuid,
            Delivered::Json,
            Delivered::Text,
            Delivered::Bytes,
        ];
        let mut enc =
            ParquetEncoder::new(names, delivered.clone(), None, RowGroup::Test(64 << 10)).unwrap();
        // xorshift64: random shapes, one fixed seed.
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut stream = b"PGCOPY\n\xff\r\n\0".to_vec();
        stream.extend_from_slice(&[0u8; 8]);
        for _ in 0..500 {
            stream.extend_from_slice(&(delivered.len() as i16).to_be_bytes());
            for (i, d) in delivered.iter().enumerate() {
                if next() % 5 == 0 {
                    stream.extend_from_slice(&(-1i32).to_be_bytes());
                    continue;
                }
                let f: Vec<u8> = match (i, d) {
                    (0, _) => next().to_be_bytes().to_vec(),
                    (1, _) => (next() as u32).to_be_bytes().to_vec(),
                    (2, _) => next().to_be_bytes().to_vec(),
                    (3, _) => vec![(next() & 1) as u8],
                    (4, _) => pg_numeric(),
                    (5, _) => ((next() % 10_000) as i32).to_be_bytes().to_vec(),
                    (6, _) => ((next() % (1 << 40)) as i64).to_be_bytes().to_vec(),
                    (7, _) => (0..16).map(|_| next() as u8).collect(),
                    (8, _) => {
                        let mut v = vec![1u8]; // jsonb version byte
                        v.extend_from_slice(b"{}");
                        v
                    }
                    (9, _) => b"hello".to_vec(),
                    (10, _) => (0..4).map(|_| next() as u8).collect(),
                    _ => unreachable!(),
                };
                stream.extend_from_slice(&(f.len() as i32).to_be_bytes());
                stream.extend_from_slice(&f);
            }
        }
        stream.extend_from_slice(&(-1i16).to_be_bytes());
        // Irregular slices: tuple boundaries and flushes land inside a push.
        for part in stream.chunks(997) {
            enc.push(part).unwrap();
            let oracle = enc.cols.iter().map(|c| c.bytes()).sum::<usize>()
                + enc.cols.len() * enc.rows_buffered() * 2;
            assert_eq!(enc.group_bytes, oracle);
        }
    }

    /// T4c. A wide-text row's resident bytes run up to ~2× its wire bytes
    /// (the arena's end offset per cell), so a per-chunk flush would build a
    /// row group dozens of times the priced bound from one 4 MiB chunk. The
    /// per-row check cannot: every written row group fits the bound, and one
    /// chunk yields many of them.
    #[test]
    fn short_wide_rows_cannot_overshoot_the_row_group() {
        const RG: usize = 256 << 10;
        let names: Vec<String> = (0..12).map(|i| format!("c{i}")).collect();
        let mut enc =
            ParquetEncoder::new(names, vec![Delivered::Text; 12], None, RowGroup::Test(RG))
                .unwrap();
        // ~4 MiB of COPY bytes: 70 000 rows × (2 + 12×(4+1)) wire bytes.
        let rows: Vec<Vec<Option<Vec<u8>>>> = (0..70_000)
            .map(|_| (0..12).map(|_| Some(b"x".to_vec())).collect())
            .collect();
        let stream = copy_stream(&rows);
        assert_eq!(enc.push(&stream).unwrap(), 70_000);
        // 12 × (1 stored byte + 8 end offset + 2 definition bytes) resident
        // per row (0.68.0 charged 48 B per cell for a ByteArray + allocation).
        let per_row = 12 * (1 + Arena::PER_VALUE + 2);
        assert!(enc.group_bytes < RG + per_row, "{}", enc.group_bytes);
        enc.finish_file().unwrap();
        let bytes = enc.out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let groups = reader.metadata().row_groups();
        assert!(
            groups.len() > 1,
            "one input chunk built one {} MiB row group",
            groups.iter().map(|g| g.num_rows()).sum::<i64>() as usize * per_row >> 20
        );
        for g in groups {
            assert!(
                g.num_rows() as usize * per_row <= RG + per_row,
                "row group holds {} resident bytes",
                g.num_rows() as usize * per_row
            );
        }
    }

    /// T4. A merge's key companion is written row group by row group from the
    /// same builders, so nothing about it grows with the delta — the 0.56.0
    /// `KeyCap` retained every key until commit (~150 MB for the 2.1M keys of
    /// E2's OOM). The key file must mirror the data file: same row groups,
    /// same rows, and the key column's own schema.
    /// N27: a NULL in a column the destination declares REQUIRED fails the
    /// load and names the column; an optional one takes it.
    #[test]
    fn a_null_in_a_required_column_is_refused() {
        let enc = || {
            ParquetEncoder::new_ext(
                vec!["id".into(), "amount".into()],
                vec![
                    Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    Delivered::Text,
                ],
                None,
                None,
                None,
                RowGroup::Mib24,
                ParquetLane::Iceberg,
            )
            .unwrap()
        };
        let stream = copy_stream(&[vec![Some(1i64.to_be_bytes().to_vec()), None]]);
        let mut e = enc();
        e.require(&[true, true]);
        let err = e.push(&stream).unwrap_err().to_string();
        assert!(err.contains("'amount' is REQUIRED"), "{err}");
        let mut e = enc();
        e.require(&[true, false]);
        e.push(&stream).unwrap();
    }

    #[test]
    fn merge_key_file_streams_per_row_group_and_retains_nothing() {
        use parquet::record::Field;
        const RG: usize = 64 << 10;
        let mut enc = ParquetEncoder::new_ext(
            vec!["id".into()],
            vec![Delivered::Int {
                bytes: 8,
                unsigned: false,
            }],
            None,
            None,
            Some(vec![0]),
            RowGroup::Test(RG),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let rows: Vec<Vec<Option<Vec<u8>>>> = (0..20_000i64)
            .map(|i| vec![Some(i.to_be_bytes().to_vec())])
            .collect();
        let stream = copy_stream(&rows);
        // Fed in 1 KiB slices: flushes land inside a push, and the running
        // counter must never hold more than one row over the priced bound.
        for part in stream.chunks(1024) {
            enc.push(part).unwrap();
            assert!(enc.group_bytes < RG + 10, "{}", enc.group_bytes);
        }
        assert_eq!(enc.finish_file().unwrap(), Some(20_000));
        assert_eq!(enc.key_file.as_ref().unwrap().rows, 0);

        let data_bytes = enc.out.0.lock().unwrap().clone();
        let key_bytes = enc.key_file.as_ref().unwrap().out.0.lock().unwrap().clone();
        let data = SerializedFileReader::new(bytes::Bytes::from(data_bytes)).unwrap();
        let key = SerializedFileReader::new(bytes::Bytes::from(key_bytes)).unwrap();
        let groups = data.metadata().row_groups().len();
        assert!(groups > 1, "one row group for 20k rows: bound never fired");
        assert_eq!(key.metadata().row_groups().len(), groups);
        let vals: Vec<i64> = key
            .get_row_iter(None)
            .unwrap()
            .map(|r| match r.unwrap().get_column_iter().next().unwrap().1 {
                Field::Long(v) => *v,
                other => panic!("key value {other:?}"),
            })
            .collect();
        assert_eq!(vals, (0..20_000).collect::<Vec<i64>>());
        let dcol = data.metadata().file_metadata().schema_descr().column(0);
        let kcol = key.metadata().file_metadata().schema_descr().column(0);
        assert_eq!(kcol.physical_type(), dcol.physical_type());
        assert_eq!(
            kcol.self_type().get_basic_info().id(),
            dcol.self_type().get_basic_info().id()
        );

        // A uuid key is mirrored as the data column's own 36-byte hyphenated
        // strings (never the 16 wire bytes).
        let mut enc = ParquetEncoder::new_ext(
            vec!["uid".into()],
            vec![Delivered::Uuid],
            None,
            None,
            Some(vec![0]),
            RowGroup::Test(RG),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let rows: Vec<Vec<Option<Vec<u8>>>> = (0..500u16)
            .map(|i| {
                let mut b = [0u8; 16];
                b[0] = i as u8;
                b[15] = (i >> 8) as u8;
                vec![Some(b.to_vec())]
            })
            .collect();
        enc.push(&copy_stream(&rows)).unwrap();
        assert_eq!(enc.finish_file().unwrap(), Some(500));
        let data_bytes = enc.out.0.lock().unwrap().clone();
        let key_bytes = enc.key_file.as_ref().unwrap().out.0.lock().unwrap().clone();
        let values = |b: Vec<u8>| -> Vec<String> {
            SerializedFileReader::new(bytes::Bytes::from(b))
                .unwrap()
                .get_row_iter(None)
                .unwrap()
                .map(|r| match r.unwrap().get_column_iter().next().unwrap().1 {
                    Field::Str(s) => s.clone(),
                    Field::Bytes(b) => String::from_utf8(b.data().to_vec()).unwrap(),
                    other => panic!("uuid key value {other:?}"),
                })
                .collect()
        };
        let data_vals = values(data_bytes);
        assert_eq!(values(key_bytes), data_vals);
        assert!(data_vals
            .iter()
            .all(|s| s.len() == 36 && s.as_bytes()[8] == b'-'));
    }

    /// One row of the E1 fixture, typed, so the COPY stream and the
    /// reference (0.68.0-style) writer are both rendered from it.
    struct E1Row {
        id: i64,
        t: Option<Vec<u8>>,
        u: Option<[u8; 16]>,
        j: Option<Vec<u8>>,
        e: Option<Vec<u8>>,
        ts: Option<i64>,
        day: Option<i32>,
        f: Option<f64>,
        b: Option<bool>,
    }

    fn e1_names() -> Vec<String> {
        ["id", "t", "u", "j", "e", "ts", "day", "f", "b"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    }

    fn e1_delivered() -> Vec<Delivered> {
        vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Text,
            Delivered::Uuid,
            Delivered::Json,
            Delivered::Text,
            Delivered::DateTime { utc: true },
            Delivered::Date,
            Delivered::Float64,
            Delivered::Bool,
        ]
    }

    /// Unique text past the 1 MiB dictionary limit (fallback fires), '' vs
    /// NULL, a 250 KB value, uuids, jsonb with its version byte.
    fn e1_rows(n: i64) -> Vec<E1Row> {
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        (0..n)
            .map(|i| {
                let r = next();
                E1Row {
                    id: i,
                    t: match r % 11 {
                        0 => None,
                        1 => Some(Vec::new()),
                        _ if i == 777 => Some(vec![b'x'; 250_000]),
                        k => Some(format!("row-{i}-{}", "ä😀".repeat(k as usize)).into_bytes()),
                    },
                    u: (r % 7 != 0).then(|| {
                        let mut b = [0u8; 16];
                        b[..8].copy_from_slice(&next().to_be_bytes());
                        b[8..].copy_from_slice(&r.to_be_bytes());
                        b
                    }),
                    j: (r % 5 != 0).then(|| format!("{{\"k\": {}}}", r % 1000).into_bytes()),
                    e: match r % 3 {
                        0 => None,
                        1 => Some(Vec::new()),
                        _ => Some(b"low-cardinality".to_vec()),
                    },
                    ts: (r % 13 != 0).then_some(i * 1_000_003),
                    day: (r % 17 != 0).then_some((i % 5000) as i32),
                    f: (r % 19 != 0).then_some(i as f64 / 7.0),
                    b: (r % 23 != 0).then_some(r & 1 == 1),
                }
            })
            .collect()
    }

    fn e1_stream(rows: &[E1Row]) -> Vec<u8> {
        use crate::wire::pgcopy as pgc;
        let mut s = Vec::new();
        pgc::header(&mut s);
        let opt = |v: Option<&[u8]>, s: &mut Vec<u8>| match v {
            Some(p) => pgc::field(p, s),
            None => pgc::null_field(s),
        };
        for r in rows {
            pgc::tuple_start(9, &mut s);
            pgc::field(&r.id.to_be_bytes(), &mut s);
            opt(r.t.as_deref(), &mut s);
            opt(r.u.as_ref().map(|u| &u[..]), &mut s);
            let jb = r.j.as_ref().map(|j| {
                let mut v = vec![1u8];
                v.extend_from_slice(j);
                v
            });
            opt(jb.as_deref(), &mut s);
            opt(r.e.as_deref(), &mut s);
            let ts = r.ts.map(|t| (t - PG_EPOCH_MICROS).to_be_bytes());
            opt(ts.as_ref().map(|t| &t[..]), &mut s);
            let day = r.day.map(|d| (d - PG_EPOCH_DAYS).to_be_bytes());
            opt(day.as_ref().map(|d| &d[..]), &mut s);
            let f = r.f.map(|f| f.to_be_bytes());
            opt(f.as_ref().map(|f| &f[..]), &mut s);
            let b = r.b.map(|b| [b as u8]);
            opt(b.as_ref().map(|b| &b[..]), &mut s);
        }
        pgc::trailer(&mut s);
        s
    }

    /// E1. Under `DictMode::Always` (fallback `SerializedFileWriter` + arena thaw),
    /// the arena path writes the exact same FILE, byte for byte, as one-allocation-per-cell
    /// `SerializedFileWriter`. Under default `DictMode::Adaptive` (`pqfast` direct Snappy
    /// page encoder), every row group chooses the same dictionary flags, writes identical
    /// exact min/max/null_count footer statistics, and decodes identically row for row
    /// across all 140,000 rows.
    #[test]
    fn arena_columns_write_the_same_file_as_one_allocation_per_cell() {
        let rows = e1_rows(140_000);
        let stream = e1_stream(&rows);

        // Part 1: DictMode::Always exercises the fallback arena thaw path byte-for-byte.
        let mut enc =
            ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(6 << 20))
                .unwrap();
        enc.dict_mode = DictMode::Always;
        for part in stream.chunks(64 << 10) {
            enc.push(part).unwrap();
        }
        enc.finish_file().unwrap();
        let got = enc.out.take_all();
        let cuts: Vec<usize> = SerializedFileReader::new(bytes::Bytes::from(got.clone()))
            .unwrap()
            .metadata()
            .row_groups()
            .iter()
            .map(|g| g.num_rows() as usize)
            .collect();
        assert!(cuts.len() > 3, "fixture must span row groups: {cuts:?}");
        assert_eq!(enc.thaws.1, 0, "an arena was still referenced after its flush");
        assert_eq!(enc.thaws.0, 4 * cuts.len() as u64);

        let write_ref = |props: Arc<WriterProperties>, cuts: &[usize]| -> Vec<u8> {
            let mut want = Vec::new();
            let mut w = SerializedFileWriter::new(&mut want, enc.schema.clone(), props).unwrap();
            let mut at = 0usize;
            for &n in cuts {
                let g = &rows[at..at + n];
                at += n;
                let defs = |f: &dyn Fn(&E1Row) -> bool| -> Vec<i16> {
                    g.iter().map(|r| f(r) as i16).collect()
                };
                let bytes_col = |f: &dyn Fn(&E1Row) -> Option<Vec<u8>>| -> Vec<ByteArray> {
                    g.iter()
                        .filter_map(f)
                        .map(|v| ByteArray::from(v.to_vec()))
                        .collect()
                };
                let mut rg = w.next_row_group().unwrap();
                let mut c = 0;
                while let Some(mut col) = rg.next_column().unwrap() {
                    match c {
                        0 => {
                            let v: Vec<i64> = g.iter().map(|r| r.id).collect();
                            col.typed::<Int64Type>()
                                .write_batch(&v, Some(&defs(&|_| true)), None)
                                .unwrap();
                        }
                        1 | 2 | 3 | 4 => {
                            let get: &dyn Fn(&E1Row) -> Option<Vec<u8>> = match c {
                                1 => &|r| r.t.clone(),
                                2 => &|r| {
                                    r.u.map(|b| {
                                        let mut s = String::new();
                                        for (i, byte) in b.iter().enumerate() {
                                            if matches!(i, 4 | 6 | 8 | 10) {
                                                s.push('-');
                                            }
                                            s.push_str(&format!("{byte:02x}"));
                                        }
                                        s.into_bytes()
                                    })
                                },
                                3 => &|r| r.j.clone(),
                                _ => &|r| r.e.clone(),
                            };
                            col.typed::<ByteArrayType>()
                                .write_batch(
                                    &bytes_col(get),
                                    Some(&defs(&|r| get(r).is_some())),
                                    None,
                                )
                                .unwrap();
                        }
                        5 => {
                            let v: Vec<i64> = g.iter().filter_map(|r| r.ts).collect();
                            col.typed::<Int64Type>()
                                .write_batch(&v, Some(&defs(&|r| r.ts.is_some())), None)
                                .unwrap();
                        }
                        6 => {
                            let v: Vec<i32> = g.iter().filter_map(|r| r.day).collect();
                            col.typed::<Int32Type>()
                                .write_batch(&v, Some(&defs(&|r| r.day.is_some())), None)
                                .unwrap();
                        }
                        7 => {
                            let v: Vec<f64> = g.iter().filter_map(|r| r.f).collect();
                            col.typed::<DoubleType>()
                                .write_batch(&v, Some(&defs(&|r| r.f.is_some())), None)
                                .unwrap();
                        }
                        _ => {
                            let v: Vec<bool> = g.iter().filter_map(|r| r.b).collect();
                            col.typed::<BoolType>()
                                .write_batch(&v, Some(&defs(&|r| r.b.is_some())), None)
                                .unwrap();
                        }
                    }
                    col.close().unwrap();
                    c += 1;
                }
                rg.close().unwrap();
            }
            w.close().unwrap();
            want
        };

        let want = write_ref(enc.props.clone(), &cuts);
        assert_eq!(got.len(), want.len(), "DictMode::Always file sizes differ");
        assert!(got == want, "DictMode::Always wrote different bytes");

        // Part 2: Default DictMode::Adaptive (`pqfast` direct Snappy page writer)
        // matches reference statistics, dictionary choices, and every decoded cell.
        let mut fast_enc =
            ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(6 << 20))
                .unwrap();
        for part in stream.chunks(64 << 10) {
            fast_enc.push(part).unwrap();
        }
        fast_enc.finish_file().unwrap();
        let fast_bytes = fast_enc.out.take_all();
        let fast_r = SerializedFileReader::new(bytes::Bytes::from(fast_bytes)).unwrap();
        let fast_cuts: Vec<usize> = fast_r
            .metadata()
            .row_groups()
            .iter()
            .map(|g| g.num_rows() as usize)
            .collect();
        assert!(fast_cuts.len() > 3, "fast fixture must span row groups: {fast_cuts:?}");
        assert_eq!(fast_enc.thaws.1, 0);

        let ref_bytes = write_ref(fast_enc.props.clone(), &fast_cuts);
        let ref_r = SerializedFileReader::new(bytes::Bytes::from(ref_bytes)).unwrap();
        let dict_choice = fast_enc.dict_choice().unwrap();
        for rg_idx in 0..fast_cuts.len() {
            let fg = fast_r.metadata().row_group(rg_idx);
            let wg = ref_r.metadata().row_group(rg_idx);
            assert_eq!(fg.num_rows(), wg.num_rows(), "rg {rg_idx} rows");
            for col_idx in 0..9 {
                let fc = fg.column(col_idx);
                let wc = wg.column(col_idx);
                assert_eq!(
                    dict_choice[col_idx],
                    wc.dictionary_page_offset().is_some(),
                    "rg {rg_idx} col {col_idx} dict_choice"
                );
                assert_eq!(
                    fc.dictionary_page_offset().is_some(),
                    wc.dictionary_page_offset().is_some(),
                    "rg {rg_idx} col {col_idx} dict"
                );
                let fs = fc.statistics().expect("fast stats");
                let ws = wc.statistics().expect("ref stats");
                assert_eq!(fs.null_count_opt(), ws.null_count_opt(), "rg {rg_idx} col {col_idx} nulls");
                assert_eq!(fs.min_bytes_opt(), ws.min_bytes_opt(), "rg {rg_idx} col {col_idx} min");
                assert_eq!(fs.max_bytes_opt(), ws.max_bytes_opt(), "rg {rg_idx} col {col_idx} max");
            }
        }
        let mut count = 0usize;
        for (fr, wr) in fast_r
            .get_row_iter(None)
            .unwrap()
            .zip(ref_r.get_row_iter(None).unwrap())
        {
            assert_eq!(fr.unwrap(), wr.unwrap(), "row {count} mismatch");
            count += 1;
        }
        assert_eq!(count, 140_000);
    }

    #[test]
    fn framed_pg_copy_data_decodes_identically_across_frame_splits() {
        use crate::wire::arrowcol::FramedPush;
        let rows = e1_rows(15_000);
        let raw = e1_stream(&rows);

        // Reference via `push`.
        let mut want_enc =
            ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(1 << 20))
                .unwrap();
        assert_eq!(want_enc.push(&raw).unwrap(), 15_000);
        want_enc.finish_file().unwrap();
        let want_r = SerializedFileReader::new(bytes::Bytes::from(want_enc.out.take_all())).unwrap();

        // Build Postgres CopyData ('d' + u32 len + payload) frames: header + tuple chunks + trailer + 'c'.
        // Split raw into realistic Postgres CopyOut frames (19-byte header, ~8 KiB frames, 2-byte trailer).
        let mut wire = Vec::new();
        let emit_d = |payload: &[u8], out: &mut Vec<u8>| {
            out.push(b'd');
            out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(payload);
        };
        emit_d(&raw[..19], &mut wire);
        let body = &raw[19..raw.len() - 2];
        let mut off = 0usize;
        while off < body.len() {
            // Cut only at complete tuple boundaries just like PostgreSQL's CopySendEndOfRow!
            let mut end = off;
            while end < body.len() && end - off < 8192 {
                let nc = i16::from_be_bytes([body[end], body[end + 1]]) as usize;
                let mut o = end + 2;
                for _ in 0..nc {
                    let len = i32::from_be_bytes(body[o..o + 4].try_into().unwrap());
                    o += 4;
                    if len > 0 {
                        o += len as usize;
                    }
                }
                end = o;
            }
            emit_d(&body[off..end], &mut wire);
            off = end;
        }
        emit_d(&raw[raw.len() - 2..], &mut wire);
        wire.extend_from_slice(&[b'c', 0, 0, 0, 4]);

        // Feed through a sliding TCP window of prime size (13_337 bytes) to exercise NeedMore + Control.
        let mut got_enc =
            ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(1 << 20))
                .unwrap();
        let mut framer = PgParquetFramer::new(9);
        let mut win = Vec::new();
        let mut wpos = 0usize;
        let mut total_rows = 0u64;
        loop {
            if wpos < wire.len() {
                let end = (wpos + 13_337).min(wire.len());
                win.extend_from_slice(&wire[wpos..end]);
                wpos = end;
            }
            let (consumed, state, n) = got_enc.push_pg_framed(&mut framer, &win).unwrap();
            win.drain(..consumed);
            total_rows += n;
            match state {
                FramedPush::NeedMore => {
                    assert!(wpos < wire.len(), "unexpected EOF while NeedMore");
                }
                FramedPush::Control => {
                    assert_eq!(&win[..5], &[b'c', 0, 0, 0, 4]);
                    break;
                }
                FramedPush::Straddle(left) => panic!("unexpected straddle {left} on row-aligned PG frames"),
            }
        }
        assert_eq!(total_rows, 15_000);
        got_enc.finish_file().unwrap();
        let got_r = SerializedFileReader::new(bytes::Bytes::from(got_enc.out.take_all())).unwrap();
        for (gr, wr) in got_r
            .get_row_iter(None)
            .unwrap()
            .zip(want_r.get_row_iter(None).unwrap())
        {
            assert_eq!(gr.unwrap(), wr.unwrap());
        }
    }

    #[test]
    fn direct_push_methods_match_pg_copy_across_all_types() {
        let names = vec![
            "id".into(),
            "d32".into(),
            "d64".into(),
            "d128".into(),
            "dt".into(),
            "ts".into(),
            "f32".into(),
            "f64".into(),
            "b".into(),
            "txt".into(),
        ];
        let delivered = vec![
            Delivered::Int { bytes: 8, unsigned: false },
            Delivered::Decimal { p: 9, s: 2 },
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Decimal { p: 30, s: 2 },
            Delivered::Date,
            Delivered::DateTime { utc: true },
            Delivered::Float32,
            Delivered::Float64,
            Delivered::Bool,
            Delivered::Text,
        ];
        let mut direct = ParquetEncoder::new_ext(
            names.clone(),
            delivered.clone(),
            Some((5, false)),
            Some((1..=10).collect()),
            None,
            RowGroup::Test(64 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let mut copy_enc = ParquetEncoder::new_ext(
            names,
            delivered,
            Some((5, false)),
            Some((1..=10).collect()),
            None,
            RowGroup::Test(64 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();

        let mut pg_rows = Vec::new();
        for i in 0..2500i64 {
            if i % 7 == 0 {
                direct.push_direct_null(0).unwrap();
                direct.push_direct_null(1).unwrap();
                direct.push_direct_null(2).unwrap();
                direct.push_direct_null(3).unwrap();
                direct.push_direct_null(4).unwrap();
                direct.push_direct_null(5).unwrap();
                direct.push_direct_null(6).unwrap();
                direct.push_direct_null(7).unwrap();
                direct.push_direct_null(8).unwrap();
                direct.push_direct_null(9).unwrap();
                direct.finish_direct_row().unwrap();
                pg_rows.push(vec![None; 10]);
            } else {
                let d32 = (i * 123) as i128;
                let d64 = (i * -456_789) as i128;
                let d128 = (i as i128) * 1_000_000_000_000_000_000i128;
                let days = 18_500 + (i % 400) as i32;
                let unix_us = 1_700_000_000_000_000i64 + i * 1_000_000;
                let f32v = i as f32 * 0.25;
                let f64v = i as f64 / 3.0;
                let bv = i % 2 == 0;
                let tv = format!("val-{}", i % 23);

                direct.push_direct_i64(0, i).unwrap();
                direct.push_direct_dec_i128(1, d32).unwrap();
                direct.push_direct_dec_i128(2, d64).unwrap();
                direct.push_direct_dec_i128(3, d128).unwrap();
                direct.push_direct_date_days(4, days).unwrap();
                direct.push_direct_ts_micros(5, unix_us).unwrap();
                direct.push_direct_f32(6, f32v).unwrap();
                direct.push_direct_f64(7, f64v).unwrap();
                direct.push_direct_bool(8, bv).unwrap();
                direct.push_direct_bytes(9, tv.as_bytes()).unwrap();
                direct.finish_direct_row().unwrap();

                pg_rows.push(vec![
                    Some(i.to_be_bytes().to_vec()),
                    Some(pg_num(d32, 2)),
                    Some(pg_num(d64, 4)),
                    Some(pg_num(d128, 2)),
                    Some((days - PG_EPOCH_DAYS).to_be_bytes().to_vec()),
                    Some((unix_us - PG_EPOCH_MICROS).to_be_bytes().to_vec()),
                    Some(f32v.to_be_bytes().to_vec()),
                    Some(f64v.to_be_bytes().to_vec()),
                    Some(vec![bv as u8]),
                    Some(tv.into_bytes()),
                ]);
            }
        }
        assert_eq!(copy_enc.push(&copy_stream(&pg_rows)).unwrap(), 2500);
        direct.finish_file().unwrap();
        copy_enc.finish_file().unwrap();
        assert_eq!(direct.wm, copy_enc.wm);
        assert_eq!(direct.out.take_all(), copy_enc.out.take_all());
    }

    #[test]
    fn staged_mysql_batches_match_pg_copy_byte_for_byte_across_all_types() {
        let names = vec![
            "id".into(),
            "d32".into(),
            "d64".into(),
            "d128".into(),
            "dt".into(),
            "ts".into(),
            "f32".into(),
            "f64".into(),
            "b".into(),
            "txt".into(),
        ];
        let delivered = vec![
            Delivered::Int { bytes: 8, unsigned: false },
            Delivered::Decimal { p: 9, s: 2 },
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Decimal { p: 30, s: 2 },
            Delivered::Date,
            Delivered::DateTime { utc: true },
            Delivered::Float32,
            Delivered::Float64,
            Delivered::Bool,
            Delivered::Text,
        ];
        let mut staged = ParquetEncoder::new_ext(
            names.clone(),
            delivered.clone(),
            None,
            Some((1..=10).collect()),
            None,
            RowGroup::Test(64 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let mut copy_enc = ParquetEncoder::new_ext(
            names,
            delivered,
            None,
            Some((1..=10).collect()),
            None,
            RowGroup::Test(64 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();

        let mut st = MyParquetStager::new(10);
        let mut raw_buf = Vec::new();
        let mut pg_rows = Vec::new();
        for i in 0..2507i64 {
            let k = st.st_rows;
            // Deliberately include 5-row consecutive value runs + scattered NULLs!
            let run_key = i / 5;
            let d32 = (run_key * 123) as i64;
            let d64 = run_key * -456_789;
            let d128 = (run_key as i128) * 1_000_000_000_000_000_000i128;
            let days = 18_500 + (run_key % 400) as i32;
            let unix_us = 1_700_000_000_000_000i64 + run_key * 1_000_000;
            let f32v = (i as f32) * 0.25;
            let f64v = (i as f64) / 3.0;
            let bv = (run_key % 2) == 0;
            let tv = format!("val-{}", run_key % 17);

            // Column 0 (id): always non-null
            st.st_i64[0][k] = i;
            // Column 1..9: scattered per-column NULLs across batch boundaries
            let mut row = vec![Some(i.to_be_bytes().to_vec())];
            if i % 11 == 0 {
                st.set_null(1, k);
                row.push(None);
            } else {
                st.st_i64[1][k] = d32;
                row.push(Some(pg_num(d32 as i128, 2)));
            }
            if i % 13 == 3 {
                st.set_null(2, k);
                row.push(None);
            } else {
                st.st_i64[2][k] = d64;
                row.push(Some(pg_num(d64 as i128, 4)));
            }
            st.ensure_wide(3, k);
            if i % 17 == 5 {
                st.set_null(3, k);
                row.push(None);
            } else {
                st.ensure_wide(3, k)[k] = d128;
                row.push(Some(pg_num(d128, 2)));
            }
            st.st_i64[4][k] = days as i64;
            row.push(Some((days - PG_EPOCH_DAYS).to_be_bytes().to_vec()));
            st.st_i64[5][k] = unix_us;
            row.push(Some((unix_us - PG_EPOCH_MICROS).to_be_bytes().to_vec()));
            st.st_i64[6][k] = f32v.to_bits() as i64;
            row.push(Some(f32v.to_be_bytes().to_vec()));
            st.st_i64[7][k] = f64v.to_bits() as i64;
            row.push(Some(f64v.to_be_bytes().to_vec()));
            st.st_i64[8][k] = bv as i64;
            row.push(Some(vec![bv as u8]));
            if i % 7 == 2 {
                st.set_null(9, k);
                row.push(None);
            } else {
                let off = raw_buf.len() as u32;
                raw_buf.extend_from_slice(tv.as_bytes());
                st.st_off[9][k] = off;
                st.st_len[9][k] = tv.len() as u32;
                row.push(Some(tv.into_bytes()));
            }
            pg_rows.push(row);
            st.st_rows += 1;
            if st.st_rows == MY_ST_K {
                staged.push_my_staged(&st, &raw_buf).unwrap();
                let oracle = staged.cols.iter().map(|c| c.bytes()).sum::<usize>()
                    + staged.defs.iter().map(|d| d.len() * 2).sum::<usize>();
                assert_eq!(staged.group_bytes, oracle);
                st.reset();
                raw_buf.clear();
            }
        }
        if st.st_rows > 0 {
            staged.push_my_staged(&st, &raw_buf).unwrap();
        }
        assert_eq!(copy_enc.push(&copy_stream(&pg_rows)).unwrap(), 2507);
        staged.finish_file().unwrap();
        copy_enc.finish_file().unwrap();
        assert_eq!(staged.dict_choice(), copy_enc.dict_choice());
        let got_r = SerializedFileReader::new(bytes::Bytes::from(staged.out.take_all())).unwrap();
        let want_r =
            SerializedFileReader::new(bytes::Bytes::from(copy_enc.out.take_all())).unwrap();
        assert_eq!(
            got_r.metadata().file_metadata().num_rows(),
            want_r.metadata().file_metadata().num_rows()
        );
        let mut count = 0usize;
        for (gr, wr) in got_r
            .get_row_iter(None)
            .unwrap()
            .zip(want_r.get_row_iter(None).unwrap())
        {
            assert_eq!(gr.unwrap(), wr.unwrap(), "row {count}");
            count += 1;
        }
        assert_eq!(count, 2507);
    }

    /// Round I (framing copy): tuples are decoded straight from the input
    /// chunk, so a 4 MiB chunk never lands in `buf` (0.68.0 copied every
    /// chunk there first: RED, capacity grew past the chunk). And any
    /// chunking — 1 byte, odd sizes, megabytes, a tuple split anywhere —
    /// writes the same file as one push.
    #[test]
    fn tuples_decode_from_the_chunk_and_any_chunking_writes_the_same_file() {
        let rows = e1_rows(20_000);
        let stream = e1_stream(&rows);
        let one = |chunks: &mut dyn Iterator<Item = &[u8]>| {
            let mut enc =
                ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(1 << 20))
                    .unwrap();
            let mut n = 0;
            let mut max_cap = 0;
            for c in chunks {
                n += enc.push(c).unwrap();
                max_cap = max_cap.max(enc.buf.capacity());
            }
            enc.finish_file().unwrap();
            (n, enc.out.take_all(), max_cap)
        };
        let (n0, want, cap) = one(&mut std::iter::once(&stream[..]));
        assert_eq!(n0, 20_000);
        assert!(stream.len() > 2 * FRAME_BUF, "(rig) one chunk past 2 MiB: {}", stream.len());
        assert!(cap <= FRAME_BUF, "a whole chunk was copied into buf: capacity {cap}");
        let mut seed = 0x1234_5678_9ABC_DEF1u64;
        for round in 0..4 {
            let mut cuts = Vec::new();
            let mut at = 0usize;
            while at < stream.len() {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                let len = match round {
                    0 => 1 + (seed % 7) as usize,
                    1 => 1 + (seed % 3000) as usize,
                    2 => 1 + (seed % 300_000) as usize,
                    _ => 1 + (seed % (2 << 20)) as usize,
                };
                let end = (at + len).min(stream.len());
                cuts.push(&stream[at..end]);
                at = end;
            }
            let (n, got, _) = one(&mut cuts.into_iter());
            assert_eq!(n, 20_000, "round {round}");
            assert!(got == want, "round {round}: a different file");
        }
    }

    /// Every split position of a two-chunk feed — inside the header, a
    /// tuple's field count, a length word, a value, the trailer — yields the
    /// same rows and file; and bytes after the trailer are refused wherever
    /// the split falls (before or after the trailer).
    #[test]
    fn every_split_position_is_safe_and_trailing_bytes_are_refused() {
        let rows = e1_rows(3);
        let stream = e1_stream(&rows[..2]);
        let run = |parts: &[&[u8]]| -> Result<(u64, Vec<u8>)> {
            let mut enc =
                ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Mib24).unwrap();
            let mut n = 0;
            for p in parts {
                n += enc.push(p)?;
            }
            enc.finish_file()?;
            Ok((n, enc.out.take_all()))
        };
        let (n0, want) = run(&[&stream]).unwrap();
        assert_eq!(n0, 2);
        for k in 0..=stream.len() {
            let (n, got) = run(&[&stream[..k], &stream[k..]]).unwrap();
            assert_eq!(n, 2, "split at {k}");
            assert!(got == want, "split at {k}: a different file");
        }
        let mut bad = stream.clone();
        bad.extend_from_slice(&[0, 1, 0, 0]);
        for k in 0..=bad.len() {
            let e = run(&[&bad[..k], &bad[k..]]).unwrap_err().to_string();
            assert!(e.contains("after the trailer"), "split at {k}: {e}");
        }
    }

    /// Lazy definition levels: a column whose first NULL arrives mid row
    /// group, at its last row, in a LATER row group after all-non-NULL ones
    /// (row 1234 lands in group 3 of ~585-row groups), or never, reads back
    /// exactly, row for row. A REQUIRED column (declared by the destination)
    /// takes all-set levels and still refuses a NULL.
    #[test]
    fn a_first_null_anywhere_in_a_row_group_reads_back() {
        use parquet::record::Field;
        let n = 3000i64;
        let rows: Vec<Vec<Option<Vec<u8>>>> = (0..n)
            .map(|i| {
                vec![
                    Some(i.to_be_bytes().to_vec()),
                    (i != 1234 && i != 2999).then(|| i.to_be_bytes().to_vec()),
                    (i % 1000 != 999).then(|| format!("t{i}").into_bytes()),
                ]
            })
            .collect();
        let mut enc = ParquetEncoder::new(
            vec!["id".into(), "late".into(), "t".into()],
            vec![
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Text,
            ],
            None,
            RowGroup::Test(20 << 10),
        )
        .unwrap();
        enc.require(&[true, false, false]);
        assert_eq!(enc.push(&copy_stream(&rows)).unwrap(), n as u64);
        enc.finish_file().unwrap();
        let r = SerializedFileReader::new(bytes::Bytes::from(enc.out.take_all())).unwrap();
        assert!(r.metadata().num_row_groups() > 2);
        let late = r.metadata().row_groups().iter().position(|g| g.column(1).statistics()
            .and_then(|s| s.null_count_opt()).unwrap_or(0) > 0).unwrap();
        assert!(late >= 1, "(rig) the first NULL must land after an all-non-NULL row group");
        // REQUIRED + a NULL: still refused with lazy levels.
        let mut enc2 = ParquetEncoder::new(
            vec!["id".into()],
            vec![Delivered::Int { bytes: 8, unsigned: false }],
            None,
            RowGroup::Test(20 << 10),
        )
        .unwrap();
        enc2.require(&[true]);
        let bad = copy_stream(&[vec![Some(1i64.to_be_bytes().to_vec())], vec![None]]);
        assert!(enc2.push(&bad).unwrap_err().to_string().contains("REQUIRED"));
        for (i, row) in r.get_row_iter(None).unwrap().enumerate() {
            let row = row.unwrap();
            let v: Vec<&Field> = row.get_column_iter().map(|(_, f)| f).collect();
            let i = i as i64;
            assert_eq!(v[0], &Field::Long(i));
            let late = if i == 1234 || i == 2999 { Field::Null } else { Field::Long(i) };
            assert_eq!(v[1], &late, "row {i}");
            let t = if i % 1000 == 999 { Field::Null } else { Field::Str(format!("t{i}")) };
            assert_eq!(v[2], &t, "row {i}");
        }
    }

    /// pg binary numeric for an unscaled integer at `scale`.
    pub(super) fn pg_num(unscaled: i128, scale: u32) -> Vec<u8> {
        let neg = unscaled < 0;
        let digits = unscaled.unsigned_abs().to_string();
        let s = scale as usize;
        let padded = format!("{digits:0>width$}", width = s + 1);
        let (int, frac) = padded.split_at(padded.len() - s);
        let lit = if s == 0 {
            format!("{}{int}", if neg { "-" } else { "" })
        } else {
            format!("{}{int}.{frac}", if neg { "-" } else { "" })
        };
        let mut out = Vec::new();
        crate::wire::pgcopy::numeric_field_from_str(&lit, &mut out).unwrap();
        out[4..].to_vec() // strip the field's length prefix
    }

    /// E1 / QA D2. decimal(P,S) lands as INT32 (P ≤ 9), INT64 (P ≤ 18), or
    /// FIXED of the minimum width for P — at every boundary, with the
    /// extremes ±(10^P − 1), ±1, 0 and NULL read back exactly. 0.68.0 wrote
    /// FIXED(16) for every P (RED). P = 38 runs at scale 0: a full-precision
    /// scaled 38-digit value is QA D1 (the shared decoder), its own item.
    #[test]
    fn decimal_physical_width_follows_precision_and_values_survive() {
        use parquet::record::Field;
        // Iceberg: the spec layout. Every other lane (ParquetEncoder::new):
        // FIXED(16) at every precision, values identical (round I ruling 5).
        for layout in [ParquetLane::Iceberg, ParquetLane::Plain] {
        for (p, s, phys, len) in [
            (9u16, 2u16, PhysicalType::INT32, 0),
            (10, 4, PhysicalType::INT64, 0),
            (18, 4, PhysicalType::INT64, 0),
            (19, 0, PhysicalType::FIXED_LEN_BYTE_ARRAY, 9),
            (20, 0, PhysicalType::FIXED_LEN_BYTE_ARRAY, 9),
            (38, 0, PhysicalType::FIXED_LEN_BYTE_ARRAY, 16),
        ] {
            let max = 10i128.pow(p as u32) - 1;
            let vals = [Some(max), Some(-max), Some(1), Some(-1), Some(0), None];
            let rows: Vec<Vec<Option<Vec<u8>>>> = vals
                .iter()
                .map(|v| vec![v.map(|x| pg_num(x, s as u32))])
                .collect();
            let mut enc = ParquetEncoder::new_ext(
                vec!["d".into()],
                vec![Delivered::Decimal { p, s }],
                None,
                None,
                None,
                RowGroup::Mib24,
                layout,
            )
            .unwrap();
            let (phys, len) = match layout {
                ParquetLane::Iceberg => (phys, len),
                ParquetLane::Plain => (PhysicalType::FIXED_LEN_BYTE_ARRAY, 16),
            };
            assert_eq!(enc.push(&copy_stream(&rows)).unwrap(), 6, "p={p}");
            enc.finish_file().unwrap();
            let r = SerializedFileReader::new(bytes::Bytes::from(enc.out.take_all())).unwrap();
            let col = r.metadata().file_metadata().schema_descr().column(0);
            assert_eq!(col.physical_type(), phys, "p={p}");
            if len > 0 {
                assert_eq!(col.type_length(), len, "p={p}");
            }
            assert_eq!(
                col.logical_type(),
                Some(LogicalType::Decimal {
                    scale: s as i32,
                    precision: p as i32
                }),
                "p={p}"
            );
            let back: Vec<Option<i128>> = r
                .get_row_iter(None)
                .unwrap()
                .map(|row| match row.unwrap().get_column_iter().next().unwrap().1 {
                    Field::Decimal(d) => {
                        let b = d.data();
                        let mut buf = if b[0] & 0x80 != 0 { [0xff; 16] } else { [0; 16] };
                        buf[16 - b.len()..].copy_from_slice(b);
                        Some(i128::from_be_bytes(buf))
                    }
                    Field::Null => None,
                    other => panic!("p={p}: {other:?}"),
                })
                .collect();
            assert_eq!(back, vals.to_vec(), "p={p} {layout:?}");
        }
        }
        // The width table itself, every precision: minimum bytes that hold
        // ±(10^P − 1) as signed two's complement.
        for p in 19..=38u32 {
            let DecPhys::Fixed(n) = dec_phys(p, ParquetLane::Iceberg) else {
                panic!("p={p}")
            };
            let need = 10u128.pow(p) - 1;
            assert!(need < 1u128 << (8 * n - 1), "p={p} n={n} too narrow");
            assert!(need >= 1u128 << (8 * (n - 1) - 1), "p={p} n={n} not minimal");
        }
    }

    /// A value past the declared precision is refused, never truncated to
    /// the narrower width.
    #[test]
    fn a_decimal_past_its_precision_is_refused_not_truncated() {
        for (p, x) in [(9u16, 10i128.pow(10)), (18, 10i128.pow(19)), (20, 10i128.pow(25))] {
            let mut enc = ParquetEncoder::new_ext(
                vec!["d".into()],
                vec![Delivered::Decimal { p, s: 0 }],
                None,
                None,
                None,
                RowGroup::Mib24,
                ParquetLane::Iceberg,
            )
            .unwrap();
            let e = enc
                .push(&copy_stream(&[vec![Some(pg_num(x, 0))]]))
                .unwrap_err()
                .to_string();
            assert!(e.contains("declared precision"), "p={p}: {e}");
        }
    }

    /// E1, the prize itself. 0.68.0 made one heap allocation per text /
    /// json / uuid / decimal cell (plus a `Bytes` promotion on the writer's
    /// clone): A3 measured malloc+free at 41.7% of the cage CPU. The arena
    /// path allocates per row GROUP, not per row: 50k rows × 6 such cells
    /// must cost far fewer than 50k allocations in total. Counted on this
    /// thread only (tests run in parallel).
    #[test]
    fn variable_width_cells_cost_no_allocation_per_cell() {
        let rows = e1_rows(50_000);
        let stream = e1_stream(&rows);
        let mut enc =
            ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(4 << 20))
                .unwrap();
        let before = alloc_count::allocs();
        for part in stream.chunks(256 << 10) {
            enc.push(part).unwrap();
        }
        enc.finish_file().unwrap();
        let n = alloc_count::allocs() - before;
        assert!(
            n < 50_000,
            "{n} allocations for 50k rows × 4 variable-width cells: per-cell allocation is back"
        );
    }
}

#[cfg(test)]
mod e2_tests {
    use super::tests::{copy_stream, pg_num};
    use super::*;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::record::Field;

    /// `int_encoding=delta` (Iceberg opt-in): the int-like columns that take
    /// no dictionary become DELTA_BINARY_PACKED and nothing else changes —
    /// same dictionary choices, same encodings on every other column, same
    /// values. On the plain lane the opt-in is ignored.
    #[test]
    fn int_delta_opt_in_changes_only_non_dictionary_int_columns() {
        use crate::wire::pgcopy as pgc;
        let names: Vec<String> = ["id", "ts", "day", "t", "low", "f"].iter().map(|s| s.to_string()).collect();
        let delivered = vec![
            Delivered::Int { bytes: 8, unsigned: false },
            Delivered::DateTime { utc: true },
            Delivered::Date,
            Delivered::Text,
            Delivered::Int { bytes: 4, unsigned: false },
            Delivered::Float64,
        ];
        let mut st = Vec::new();
        pgc::header(&mut st);
        for i in 0..20_000i64 {
            pgc::tuple_start(6, &mut st);
            pgc::field(&i.to_be_bytes(), &mut st);
            pgc::field(&(i * 1_000_000).to_be_bytes(), &mut st);
            pgc::field(&((i % 3) as i32).to_be_bytes(), &mut st);
            pgc::field(format!("u{i}").as_bytes(), &mut st);
            pgc::field(&((i % 7) as i32).to_be_bytes(), &mut st);
            pgc::field(&(i as f64 / 3.0).to_be_bytes(), &mut st);
        }
        pgc::trailer(&mut st);
        let run = |lane: ParquetLane, delta: bool| {
            let mut e = ParquetEncoder::new_ext(
                names.clone(), delivered.clone(), None, Some((1..=6).collect()), None,
                RowGroup::Mib24, lane,
            )
            .unwrap();
            e.dict_mode = DictMode::Adaptive { delta: false, delta_text: false };
            e.int_delta(delta);
            e.push(&st).unwrap();
            e.finish_file().unwrap();
            let r = SerializedFileReader::new(bytes::Bytes::from(e.out.take_all())).unwrap();
            let encs: Vec<Vec<Encoding>> = (0..6)
                .map(|c| r.metadata().row_group(0).column(c).encodings().clone())
                .collect();
            let rows: Vec<String> = r.get_row_iter(None).unwrap().map(|x| x.unwrap().to_string()).collect();
            (encs, rows)
        };
        let (plain, rows_p) = run(ParquetLane::Iceberg, false);
        let (delta, rows_d) = run(ParquetLane::Iceberg, true);
        assert_eq!(rows_p, rows_d, "values changed");
        for c in 0..6 {
            let d = Encoding::DELTA_BINARY_PACKED;
            // id, ts: unique ints -> no dictionary -> DELTA with the opt-in.
            // day, low: low cardinality -> dictionary either way. t, f: not int-like.
            let want = c < 2;
            assert_eq!(delta[c].contains(&d), want, "col {c}: {:?}", delta[c]);
            assert!(!plain[c].contains(&d), "col {c} without the opt-in: {:?}", plain[c]);
            if !want {
                assert_eq!(plain[c], delta[c], "col {c} changed encoding");
            }
        }
        let (plain_lane, _) = run(ParquetLane::Plain, true);
        assert!(plain_lane.iter().all(|e| !e.contains(&Encoding::DELTA_BINARY_PACKED)));
    }

    /// E2 lane ruling: DELTA only on the Iceberg lane. A plain parquet lane
    /// (ParquetEncoder::new: s3/gs/BigQuery/to_parquet) writes a unique int
    /// column PLAIN, no DELTA page, whatever the Iceberg default is.
    #[test]
    fn delta_pages_only_on_the_iceberg_lane() {
        let stream = {
            use crate::wire::pgcopy as pgc;
            let mut s = Vec::new();
            pgc::header(&mut s);
            for i in 0..20_000i64 {
                pgc::tuple_start(1, &mut s);
                pgc::field(&i.to_be_bytes(), &mut s);
            }
            pgc::trailer(&mut s);
            s
        };
        let int = || vec![Delivered::Int { bytes: 8, unsigned: false }];
        let encs = |e: ParquetEncoder| -> Vec<Encoding> {
            let mut e = e;
            e.push(&stream).unwrap();
            e.finish_file().unwrap();
            let r = SerializedFileReader::new(bytes::Bytes::from(e.out.take_all())).unwrap();
            r.metadata().row_group(0).column(0).encodings().clone()
        };
        let plain = ParquetEncoder::new(vec!["id".into()], int(), None, RowGroup::Mib24).unwrap();
        assert!(matches!(plain.dict_mode, DictMode::Always | DictMode::Adaptive { delta: false, .. }));
        let e = encs(plain);
        assert!(!e.contains(&Encoding::DELTA_BINARY_PACKED), "plain lane wrote DELTA: {e:?}");
        let mut ice = ParquetEncoder::new_ext(
            vec!["id".into()], int(), None, Some(vec![1]), None, RowGroup::Mib24, ParquetLane::Iceberg,
        )
        .unwrap();
        ice.dict_mode = DictMode::Adaptive { delta: true, delta_text: false };
        let e = encs(ice);
        assert!(e.contains(&Encoding::DELTA_BINARY_PACKED), "iceberg lane: {e:?}");
    }

    /// E2. Adaptive dictionary: a unique id/timestamp/text column drops the
    /// dictionary (PLAIN, or DELTA for int-like), a low-cardinality one keeps
    /// it, footer min/max survive on every column (the watermark bootstrap
    /// reads them), and every value reads back. RED on 0.68.0: every column
    /// carried a dictionary page.
    #[test]
    fn adaptive_dictionary_keeps_it_only_where_it_pays() {
        for delta in [false, true] {
            let names: Vec<String> = ["id", "ts", "t", "low", "lowt"].iter().map(|s| s.to_string()).collect();
            let delivered = vec![
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::DateTime { utc: false },
                Delivered::Text,
                Delivered::Int { bytes: 4, unsigned: false },
                Delivered::Text,
            ];
            let mut enc =
                ParquetEncoder::new(names, delivered, None, RowGroup::Test(512 << 10)).unwrap();
            enc.dict_mode = DictMode::Adaptive { delta, delta_text: delta };
            use crate::wire::pgcopy as pgc;
            let mut s = Vec::new();
            pgc::header(&mut s);
            let n = 30_000i64;
            for i in 0..n {
                pgc::tuple_start(5, &mut s);
                pgc::field(&i.to_be_bytes(), &mut s);
                pgc::field(&(i * 1_000_000).to_be_bytes(), &mut s);
                pgc::field(format!("unique-{i}").as_bytes(), &mut s);
                pgc::field(&((i % 7) as i32).to_be_bytes(), &mut s);
                pgc::field(["red", "green", "blue"][(i % 3) as usize].as_bytes(), &mut s);
            }
            pgc::trailer(&mut s);
            assert_eq!(enc.push(&s).unwrap(), n as u64);
            enc.finish_file().unwrap();
            assert_eq!(enc.dict_choice(), Some(&[false, false, false, true, true][..]));
            let r = SerializedFileReader::new(bytes::Bytes::from(enc.out.take_all())).unwrap();
            assert!(r.metadata().num_row_groups() > 1);
            for g in r.metadata().row_groups() {
                for (c, want_dict) in [false, false, false, true, true].iter().enumerate() {
                    let cc = g.column(c);
                    assert_eq!(cc.dictionary_page_offset().is_some(), *want_dict, "col {c}");
                    let st = cc.statistics().expect("footer statistics");
                    assert!(st.min_bytes_opt().is_some() && st.max_bytes_opt().is_some(), "col {c}");
                    if delta && c < 2 {
                        assert!(cc.encodings().contains(&Encoding::DELTA_BINARY_PACKED), "col {c}");
                    }
                    if delta && c == 2 {
                        assert!(cc.encodings().contains(&Encoding::DELTA_LENGTH_BYTE_ARRAY), "col {c}");
                    }
                }
            }
            let mut i = 0i64;
            for row in r.get_row_iter(None).unwrap() {
                let row = row.unwrap();
                let v: Vec<&Field> = row.get_column_iter().map(|(_, f)| f).collect();
                assert_eq!(v[0], &Field::Long(i));
                match v[1] {
                    Field::TimestampMicros(t) => assert_eq!(*t, i * 1_000_000 + PG_EPOCH_MICROS),
                    other => panic!("{other:?}"),
                }
                assert_eq!(v[2], &Field::Str(format!("unique-{i}")));
                assert_eq!(v[3], &Field::Long(i % 7));
                i += 1;
            }
            assert_eq!(i, n);
        }
    }

    /// Round II (r2cand4): when a multi-worker load flushes a low-cardinality Row Group #0
    /// (picking `RLE_DICTIONARY`), and subsequent row groups carry high-cardinality spans
    /// (`> 2,048` rows with `> 33%` distinct), mid-group `spill_dict_to_plain` converts
    /// buffered dictionary IDs back to `PLAIN` without breaking the `T4b` `group_bytes`
    /// accounting invariant, `KeyFile` stays in sync, and 2 consecutive overflowed groups
    /// flip `dict[i]` permanently to `PLAIN`.
    #[test]
    fn mid_group_dict_spill_and_two_strike_fallback_keep_oracle_and_values_exact() {
        for delta in [false, true] {
            let names: Vec<String> = ["k", "day", "big_dec", "txt"]
                .iter()
                .map(|s| s.to_string())
                .collect();
            let delivered = vec![
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Date,
                Delivered::Decimal { p: 38, s: 2 },
                Delivered::Text,
            ];
            let mut enc = ParquetEncoder::new_ext(
                names,
                delivered,
                None,
                Some(vec![1, 2, 3, 4]),
                Some(vec![0]),
                RowGroup::Test(8 << 20),
                ParquetLane::Iceberg,
            )
            .unwrap();
            enc.dict_mode = DictMode::Adaptive {
                delta,
                delta_text: false,
            };

            let mut expected: Vec<(i64, i32, i128, String)> = Vec::new();
            let push_one = |enc: &mut ParquetEncoder,
                            expected: &mut Vec<(i64, i32, i128, String)>,
                            k: i64,
                            day_pg: i32,
                            dec_unscaled: i128,
                            txt: String| {
                let mut s = Vec::new();
                crate::wire::pgcopy::tuple_start(4, &mut s);
                crate::wire::pgcopy::field(&k.to_be_bytes(), &mut s);
                crate::wire::pgcopy::field(&day_pg.to_be_bytes(), &mut s);
                crate::wire::pgcopy::field(&pg_num(dec_unscaled, 2), &mut s);
                crate::wire::pgcopy::field(txt.as_bytes(), &mut s);
                assert_eq!(enc.push(&s).unwrap(), 1);
                let oracle = enc.cols.iter().map(|c| c.bytes()).sum::<usize>()
                    + enc.cols.len() * enc.rows_buffered() * 2;
                assert_eq!(enc.group_bytes, oracle, "T4b oracle drifted at row {}", expected.len());
                expected.push((k, day_pg + PG_EPOCH_DAYS, dec_unscaled, txt));
            };

            let mut hdr = Vec::new();
            crate::wire::pgcopy::header(&mut hdr);
            assert_eq!(enc.push(&hdr).unwrap(), 0);

            // Row Group #0: 1,000 low-cardinality rows (4 distinct values) -> force flush.
            for i in 0..1000i64 {
                let m = i % 4;
                push_one(
                    &mut enc,
                    &mut expected,
                    m,
                    (m as i32) * 10,
                    (m as i128) * 100_000_000_000_000_000i128,
                    format!("low-prefix-shared-value-{m}"),
                );
            }
            enc.flush_row_group().unwrap();
            assert_eq!(enc.dict_choice(), Some(&[true, true, true, true][..]));

            // Row Groups #1 and #2: 17,000 unique rows each -> crosses 16,384 / 256 KiB
            // mid-group bailout threshold (while preserving <= 5,000-cardinality cyclic date
            // columns!), spills mid-group to PLAIN, and after RG #2 permanently flips
            // dict_choice() to all-false!
            for rg_idx in 0..2i64 {
                let base = 100_000 + rg_idx * 100_000;
                for j in 0..17_000i64 {
                    let v = base + j;
                    push_one(
                        &mut enc,
                        &mut expected,
                        v,
                        v as i32,
                        (v as i128) * 123_456_789_012_345i128,
                        format!("shared-24byte-prefix-row-payload-{v:06}"),
                    );
                }
                assert!(
                    enc.cols.iter().all(|c| !c.is_using_dict()),
                    "RG #{}: columns should have spilled mid-group before flush",
                    rg_idx + 1
                );
                enc.flush_row_group().unwrap();
            }
            assert_eq!(
                enc.dict_choice(),
                Some(&[false, false, false, false][..]),
                "2 consecutive overflowed row groups must flip dict permanently to false"
            );

            // Row Group #3: 500 more unique rows now stream directly in PLAIN mode.
            for j in 0..500i64 {
                let v = 90_000 + j;
                push_one(
                    &mut enc,
                    &mut expected,
                    v,
                    (v % 50_000) as i32,
                    -(v as i128) * 987_654_321_000i128,
                    format!("shared-24byte-prefix-row-payload-{v:06}"),
                );
            }
            let mut tr = Vec::new();
            crate::wire::pgcopy::trailer(&mut tr);
            assert_eq!(enc.push(&tr).unwrap(), 0);
            let key_rows = enc.finish_file().unwrap().expect("key companion file");
            assert_eq!(key_rows, expected.len() as u64);
            let key_bytes = enc.key_file.as_mut().unwrap().out.take_all();

            let r = SerializedFileReader::new(bytes::Bytes::from(enc.out.take_all())).unwrap();
            assert_eq!(r.metadata().num_row_groups(), 4);
            assert!(r.metadata().row_group(0).column(0).dictionary_page_offset().is_some());
            for g_idx in 1..4 {
                for c_idx in 0..4 {
                    assert!(
                        r.metadata().row_group(g_idx).column(c_idx).dictionary_page_offset().is_none(),
                        "rg {g_idx} col {c_idx} must not carry a dictionary page after spill"
                    );
                }
            }
            for (idx, row) in r.get_row_iter(None).unwrap().enumerate() {
                let row = row.unwrap();
                let cols: Vec<&Field> = row.get_column_iter().map(|(_, f)| f).collect();
                let (ek, eday, _edec, etxt) = &expected[idx];
                assert_eq!(cols[0], &Field::Long(*ek), "row {idx} col 0");
                assert_eq!(cols[1], &Field::Date(*eday), "row {idx} col 1");
                assert_eq!(cols[3], &Field::Str(etxt.clone()), "row {idx} col 3");
            }

            let kr = SerializedFileReader::new(bytes::Bytes::from(key_bytes)).unwrap();
            assert_eq!(kr.metadata().file_metadata().num_rows(), expected.len() as i64);
            for (idx, row) in kr.get_row_iter(None).unwrap().enumerate() {
                let row = row.unwrap();
                let cols: Vec<&Field> = row.get_column_iter().map(|(_, f)| f).collect();
                assert_eq!(cols[0], &Field::Long(expected[idx].0), "key row {idx}");
            }
        }
    }

    /// Round II (r2cand4): `push_pg_framed` whole-tuple `tail_same_mask` run collapsing
    /// produces row-for-row identical Parquet output to `ParquetEncoder::push` across
    /// every column type (`I64`, `F32`, `F64`, `Bool`, `Dec32`, `Dec64`, `DecFixed`,
    /// `Date`, `Ts`, `Uuid`, `Json`, `Text`), mixed with non-matching rows and NULL rows.
    #[test]
    fn pg_framed_whole_tuple_tail_runs_match_row_by_row_copy_across_all_types() {
        let names: Vec<String> = [
            "id", "i64_c", "f32_c", "f64_c", "b_c", "d32", "d64", "dfix", "dt", "ts", "uu", "js", "tx",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect();
        let delivered = vec![
            Delivered::Int { bytes: 8, unsigned: false },
            Delivered::Int { bytes: 4, unsigned: false },
            Delivered::Float32,
            Delivered::Float64,
            Delivered::Bool,
            Delivered::Decimal { p: 9, s: 2 },
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Decimal { p: 30, s: 2 },
            Delivered::Date,
            Delivered::DateTime { utc: true },
            Delivered::Uuid,
            Delivered::Json,
            Delivered::Text,
        ];
        let mut rows: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
        for i in 0..750i64 {
            // 10-row identical tail blocks, broken every 37th row by NULLs and every 23rd row by unique tail
            let grp = if i % 23 == 0 { i + 10_000 } else { i / 10 };
            if i % 37 == 15 {
                rows.push(vec![
                    Some(i.to_be_bytes().to_vec()),
                    None,
                    Some(((grp as f32) * 1.5).to_be_bytes().to_vec()),
                    None,
                    Some(vec![(grp & 1) as u8]),
                    None,
                    Some(pg_num(grp as i128 * -12345, 4)),
                    None,
                    Some(((grp % 300) as i32).to_be_bytes().to_vec()),
                    None,
                    Some([grp as u8; 16].to_vec()),
                    None,
                    Some(format!("shared-prefix-row-text-{grp}").into_bytes()),
                ]);
            } else {
                let mut js = vec![1u8];
                js.extend_from_slice(format!("{{\"k\":\"val_{grp}\"}}").as_bytes());
                rows.push(vec![
                    Some(i.to_be_bytes().to_vec()),
                    Some(((grp * 7) as i32).to_be_bytes().to_vec()),
                    Some(((grp as f32) * 1.5).to_be_bytes().to_vec()),
                    Some(((grp as f64) * 2.25).to_be_bytes().to_vec()),
                    Some(vec![(grp & 1) as u8]),
                    Some(pg_num(grp as i128 * 99, 2)),
                    Some(pg_num(grp as i128 * -12345, 4)),
                    Some(pg_num(grp as i128 * 1_000_000_000_000_000_000i128, 2)),
                    Some(((grp % 300) as i32).to_be_bytes().to_vec()),
                    Some((grp * 1_000_000).to_be_bytes().to_vec()),
                    Some([grp as u8; 16].to_vec()),
                    Some(js),
                    Some(format!("shared-prefix-row-text-{grp}").into_bytes()),
                ]);
            }
        }
        let raw_copy = copy_stream(&rows);
        // Frame raw_copy exactly as Postgres `CopyOneRowTo` emits it on the wire:
        // one CopyData ('d' + be32(len + 4) + payload) for the PGCOPY header, one per
        // complete binary tuple, and one for the -1i16 trailer, followed by CopyDone ('c').
        let mut framed_wire = Vec::new();
        let push_d = |payload: &[u8], out: &mut Vec<u8>| {
            out.push(b'd');
            out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(payload);
        };
        push_d(&raw_copy[..19], &mut framed_wire);
        let mut cur = 19usize;
        for row in &rows {
            let start = cur;
            cur += 2; // ncols i16
            for cell in row {
                cur += 4 + cell.as_ref().map_or(0, |v| v.len());
            }
            push_d(&raw_copy[start..cur], &mut framed_wire);
        }
        push_d(&raw_copy[cur..], &mut framed_wire);
        framed_wire.extend_from_slice(b"c\0\0\0\x04"); // CopyDone ('c' + len=4)

        let mut want_enc = ParquetEncoder::new_ext(
            names.clone(),
            delivered.clone(),
            None,
            Some((1..=13).collect()),
            None,
            RowGroup::Test(48 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        assert_eq!(want_enc.push(&raw_copy).unwrap(), rows.len() as u64);
        want_enc.finish_file().unwrap();

        let mut got_enc = ParquetEncoder::new_ext(
            names,
            delivered,
            None,
            Some((1..=13).collect()),
            None,
            RowGroup::Test(48 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let mut framer = PgParquetFramer::new(13);
        // Feed through a rolling 4096-byte TCP read window (splitting CopyData frames
        // at arbitrary byte boundaries, exactly like `walsender::co_window`).
        let mut win = Vec::new();
        let mut src_off = 0usize;
        let mut got_rows = 0u64;
        loop {
            if src_off < framed_wire.len() {
                let end = (src_off + 4096).min(framed_wire.len());
                win.extend_from_slice(&framed_wire[src_off..end]);
                src_off = end;
            }
            let (consumed, status, r) = got_enc.push_pg_framed(&mut framer, &win).unwrap();
            got_rows += r;
            win.drain(..consumed);
            match status {
                crate::wire::arrowcol::FramedPush::NeedMore => {
                    assert!(src_off < framed_wire.len(), "unexpected EOF waiting for more bytes");
                }
                crate::wire::arrowcol::FramedPush::Control => {
                    assert_eq!(win.first().copied(), Some(b'c'));
                    break;
                }
                crate::wire::arrowcol::FramedPush::Straddle(left) => {
                    panic!("unexpected straddle({left}) on per-tuple CopyData frames");
                }
            }
        }
        assert_eq!(got_rows, rows.len() as u64);
        got_enc.finish_file().unwrap();

        let want_r = SerializedFileReader::new(bytes::Bytes::from(want_enc.out.take_all())).unwrap();
        let got_r = SerializedFileReader::new(bytes::Bytes::from(got_enc.out.take_all())).unwrap();
        assert_eq!(
            want_r.metadata().file_metadata().num_rows(),
            got_r.metadata().file_metadata().num_rows()
        );
        let mut n = 0usize;
        for (wr, gr) in want_r.get_row_iter(None).unwrap().zip(got_r.get_row_iter(None).unwrap()) {
            assert_eq!(gr.unwrap(), wr.unwrap(), "mismatch at row {n}");
            n += 1;
        }
        assert_eq!(n, rows.len());
    }

    #[test]
    fn pg_pq_plan_fused_fixed_blocks_match_push_with_nulls_runs_and_splits() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        // Exact 15-col `ice_src` / `bench_data_10m_cap` schema:
        // 0:id(i32), 1..4:str, 4..8:Fixed2488(i16,i32,i64,f64), 8:dec(18,4),
        // 9..13:FixedBoolDateTs2(bool,date,ts,tstz), 13:jsonb, 14:extra_text.
        let names: Vec<String> = vec![
            "id",
            "small_str",
            "medium_str",
            "large_str",
            "tiny_int",
            "regular_int",
            "big_int",
            "float_val",
            "decimal_val",
            "bool_val",
            "date_val",
            "ts_val",
            "ts_tz_val",
            "json_val",
            "extra_text",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let delivered = vec![
            Delivered::Int {
                bytes: 4,
                unsigned: false,
            },
            Delivered::Text,
            Delivered::Text,
            Delivered::Text,
            Delivered::Int {
                bytes: 2,
                unsigned: false,
            },
            Delivered::Int {
                bytes: 4,
                unsigned: false,
            },
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Float64,
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Bool,
            Delivered::Date,
            Delivered::DateTime { utc: false },
            Delivered::DateTime { utc: true },
            Delivered::Json,
            Delivered::Text,
        ];
        let plan = PgPqPlan::compile(&delivered);
        assert!(
            plan.ops.iter().any(|op| matches!(op, PgPqOp::Fixed2488(4))),
            "expected Fixed2488(4)"
        );
        assert!(
            plan.ops
                .iter()
                .any(|op| matches!(op, PgPqOp::FixedBoolDateTs2(9))),
            "expected FixedBoolDateTs2(9)"
        );

        let mut rows: Vec<Vec<Option<Vec<u8>>>> = Vec::new();
        for i in 0..380i32 {
            // Mix unique rows (i < 120), 10-row `tail_same` blocks (120..320), and scattered
            // single-column NULLs on every column 0..15 (320..380, plus inside tail_same blocks).
            let grp = if i < 120 { i } else { 120 + (i - 120) / 10 };
            let mut js = vec![1u8];
            js.extend_from_slice(format!("{{\"id\":{grp},\"flag\":true}}").as_bytes());
            let mut row: Vec<Option<Vec<u8>>> = vec![
                Some(i.to_be_bytes().to_vec()),
                Some(format!("name_{grp}").into_bytes()),
                Some(format!("user_{grp}@example-1.com").into_bytes()),
                Some("B".repeat(55 + (grp as usize % 60)).into_bytes()),
                Some(((grp % 200 - 100) as i16).to_be_bytes().to_vec()),
                Some((grp * 100).to_be_bytes().to_vec()),
                Some((grp as i64 * 1_000_000).to_be_bytes().to_vec()),
                Some(((grp as f64) * 3.125).to_be_bytes().to_vec()),
                Some(pg_num(grp as i128 * 123_456, 4)),
                Some(vec![(grp & 1) as u8]),
                Some((grp % 500).to_be_bytes().to_vec()),
                Some((grp as i64 * 1_000_000).to_be_bytes().to_vec()),
                Some((grp as i64 * 2_000_000 + 500).to_be_bytes().to_vec()),
                Some(js),
                Some(format!("extra_text_row_{grp}_{}", "x".repeat(64)).into_bytes()),
            ];
            if i >= 320 {
                let null_col = ((i - 320) as usize) % 15;
                row[null_col] = None;
            } else if i == 155 || i == 205 {
                // Inject a NULL mid-batch alongside `tail_same` rows!
                row[(i as usize) % 15] = None;
            }
            rows.push(row);
        }

        let raw_copy = copy_stream(&rows);
        let mut framed_wire = Vec::new();
        let push_d = |payload: &[u8], out: &mut Vec<u8>| {
            out.push(b'd');
            out.extend_from_slice(&((payload.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(payload);
        };
        push_d(&raw_copy[..19], &mut framed_wire);
        let mut cur = 19usize;
        for row in &rows {
            let start = cur;
            cur += 2;
            for cell in row {
                cur += 4 + cell.as_ref().map_or(0, |v| v.len());
            }
            push_d(&raw_copy[start..cur], &mut framed_wire);
        }
        push_d(&raw_copy[cur..], &mut framed_wire);
        framed_wire.extend_from_slice(b"c\0\0\0\x04");

        let mut want_enc = ParquetEncoder::new_ext(
            names.clone(),
            delivered.clone(),
            None,
            Some((1..=15).collect()),
            None,
            RowGroup::Test(32 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        assert_eq!(want_enc.push(&raw_copy).unwrap(), rows.len() as u64);
        want_enc.finish_file().unwrap();

        let mut got_enc = ParquetEncoder::new_ext(
            names.clone(),
            delivered.clone(),
            None,
            Some((1..=15).collect()),
            None,
            RowGroup::Test(32 << 10),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let mut framer = PgParquetFramer::new(15);
        // Feed in odd 137-byte TCP chunks exercising every header, tuple, and CopyData split!
        let mut win = Vec::new();
        let mut src_off = 0usize;
        let mut got_rows = 0u64;
        loop {
            if src_off < framed_wire.len() {
                let end = (src_off + 137).min(framed_wire.len());
                win.extend_from_slice(&framed_wire[src_off..end]);
                src_off = end;
            }
            let (consumed, status, r) = got_enc.push_pg_framed(&mut framer, &win).unwrap();
            got_rows += r;
            win.drain(..consumed);
            match status {
                crate::wire::arrowcol::FramedPush::NeedMore => {
                    assert!(src_off < framed_wire.len(), "unexpected EOF");
                }
                crate::wire::arrowcol::FramedPush::Control => {
                    assert_eq!(win.first().copied(), Some(b'c'));
                    break;
                }
                crate::wire::arrowcol::FramedPush::Straddle(left) => {
                    panic!("unexpected straddle({left})");
                }
            }
        }
        assert_eq!(got_rows, rows.len() as u64);
        got_enc.finish_file().unwrap();

        let want_r = SerializedFileReader::new(bytes::Bytes::from(want_enc.out.take_all())).unwrap();
        let got_r = SerializedFileReader::new(bytes::Bytes::from(got_enc.out.take_all())).unwrap();
        assert_eq!(
            want_r.metadata().file_metadata().num_rows(),
            got_r.metadata().file_metadata().num_rows()
        );
        let mut n = 0usize;
        for (wr, gr) in want_r
            .get_row_iter(None)
            .unwrap()
            .zip(got_r.get_row_iter(None).unwrap())
        {
            assert_eq!(gr.unwrap(), wr.unwrap(), "row {n} mismatch");
            n += 1;
        }
        assert_eq!(n, rows.len());

        // Verify date 'infinity' and timestamp 'infinity' errors on the fused FixedBoolDateTs2 path.
        for (bad_col, bad_bytes, needle) in [
            (10usize, i32::MAX.to_be_bytes().to_vec(), "date 'infinity'"),
            (
                11usize,
                i64::MIN.to_be_bytes().to_vec(),
                "timestamp 'infinity'",
            ),
        ] {
            let mut bad_row = rows[0].clone();
            bad_row[bad_col] = Some(bad_bytes);
            let bad_raw = copy_stream(&[bad_row]);
            let mut bad_framed = Vec::new();
            push_d(&bad_raw[..19], &mut bad_framed);
            push_d(&bad_raw[19..bad_raw.len() - 2], &mut bad_framed);
            push_d(&bad_raw[bad_raw.len() - 2..], &mut bad_framed);
            let mut enc = ParquetEncoder::new_ext(
                names.clone(),
                delivered.clone(),
                None,
                Some((1..=15).collect()),
                None,
                RowGroup::Test(32 << 10),
                ParquetLane::Iceberg,
            )
            .unwrap();
            let mut fr = PgParquetFramer::new(15);
            let err = enc
                .push_pg_framed(&mut fr, &bad_framed)
                .err()
                .expect("infinity must fail");
            assert!(
                err.to_string().contains(needle),
                "expected {needle:?} in {err}"
            );
        }
    }

    #[test]
    fn shared_buf_streaming_crc32_matches_crc32fast_across_multipart_recycle() {
        let buf = SharedBuf::default();
        // Part 1: > SEND_THRESHOLD across mixed with_vec_crc32 (direct hash),
        // with_vec (lazy top-up), and Write trait.
        let chunk_a = vec![0xA5u8; 3 << 20];
        let chunk_b = vec![0x5Au8; 3 << 20];
        let chunk_c = vec![0x3Cu8; (2 << 20) + 123];
        buf.with_vec_crc32(|v, c| {
            v.extend_from_slice(&chunk_a);
            c.0.update(&chunk_a);
            c.1 += chunk_a.len();
        });
        buf.with_vec(|v| {
            v.extend_from_slice(&chunk_b);
        });
        let mut w = buf.clone();
        std::io::Write::write_all(&mut w, &chunk_c).unwrap();
        assert!(buf.has_ready());

        let (part1, crc_1) = buf.take_ready_with_crc32().expect("part 1 ready");
        assert_eq!(part1.len(), chunk_a.len() + chunk_b.len() + chunk_c.len());
        assert_eq!(crc_1, crate::sink::s3::crc32_b64(crc32fast::hash(&part1)));
        assert_eq!(buf.len(), 0);

        // Recycle buffer and write a second part + footer tail, verifying clean CRC32 reset
        buf.give_back(part1);
        let tail_1 = b"PAR1_part2_header_and_pages_1234567890";
        let tail_2 = b"_parquet_footer_tail_PAR1";
        buf.with_vec_crc32(|v, c| {
            v.extend_from_slice(tail_1);
            c.0.update(tail_1);
            c.1 += tail_1.len();
        });
        buf.with_vec(|v| {
            v.extend_from_slice(tail_2);
        });
        let (part2, crc_2) = buf.take_all_with_crc32();
        assert_eq!(part2.len(), tail_1.len() + tail_2.len());
        assert_eq!(crc_2, crate::sink::s3::crc32_b64(crc32fast::hash(&part2)));
        assert_eq!(buf.len(), 0);
    }

    #[test]
    fn finish_file_preserves_presized_6mib_buffer_and_skip_snappy_across_rollovers() {
        let mut enc = ParquetEncoder::new_ext(
            vec!["id".into(), "rnd".into()],
            vec![
                Delivered::Int {
                    bytes: 8,
                    unsigned: false,
                },
                Delivered::Float64,
            ],
            None,
            Some(vec![1, 2]),
            None,
            RowGroup::Mib8,
            ParquetLane::Iceberg,
        )
        .unwrap();
        enc.out.set_crc32_enabled(false);
        enc.out.with_vec(|v| v.reserve_exact(6 << 20));
        let cap0 = enc.out.with_vec(|v| v.capacity());
        assert!(cap0 >= (6 << 20) && cap0 < PART_BUF_CAP, "cap0={cap0}");

        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        for file_idx in 0..3 {
            for rg_idx in 0..2 {
                for r in 0..5_000i64 {
                    rng ^= rng << 13;
                    rng ^= rng >> 7;
                    rng ^= rng << 17;
                    let f = f64::from_bits(
                        0x3FF0_0000_0000_0000 | (rng & 0x000F_FFFF_FFFF_FFFF),
                    );
                    enc.push_direct_i64(0, file_idx * 20_000 + rg_idx * 5_000 + r)
                        .unwrap();
                    enc.push_direct_f64(1, f).unwrap();
                    enc.finish_direct_row().unwrap();
                }
                enc.flush_row_group().unwrap();
            }
            enc.finish_file().unwrap();
            let cap_after = enc.out.with_vec(|v| v.capacity());
            assert_eq!(
                cap_after, cap0,
                "file {file_idx}: pre-sized 6 MiB output buffer grew to {cap_after} (cap0={cap0})"
            );
            if file_idx >= 1 {
                assert_eq!(
                    enc.skip_snappy[1],
                    Some(true),
                    "file {file_idx}: skip_snappy hint was wiped across rollover"
                );
            }
            let _taken = enc.out.take_file_recycled(Vec::with_capacity(6 << 20));
        }
    }

    #[test]
    fn shared_buf_retains_two_recycled_part_buffers() {
        let sb = SharedBuf::default();
        let b1 = Vec::with_capacity(PART_BUF_CAP);
        let b2 = Vec::with_capacity(PART_BUF_CAP);
        let p1 = b1.as_ptr() as usize;
        let p2 = b2.as_ptr() as usize;
        assert_ne!(p1, p2);
        sb.give_back(b1);
        sb.give_back(b2);

        // First ready take swaps in one recycled buffer; second ready take swaps in the other.
        sb.with_vec(|v| v.resize(SEND_THRESHOLD, 1));
        let _first_taken = sb.take_ready().expect("first ready");
        let active_after_1 = sb.with_vec(|v| v.as_ptr() as usize);
        assert!(
            active_after_1 == p1 || active_after_1 == p2,
            "first take_ready did not reuse a recycled buffer"
        );

        sb.with_vec(|v| v.resize(SEND_THRESHOLD, 2));
        let _second_taken = sb.take_ready().expect("second ready");
        let active_after_2 = sb.with_vec(|v| v.as_ptr() as usize);
        assert!(
            (active_after_2 == p1 || active_after_2 == p2) && active_after_2 != active_after_1,
            "second take_ready allocated a fresh buffer instead of reusing the 2nd recycled spare (p1={p1:#x}, p2={p2:#x}, a1={active_after_1:#x}, a2={active_after_2:#x})"
        );

        // Returning two spares and sealing via take_all must drop parked spares cleanly.
        sb.give_back(Vec::with_capacity(PART_BUF_CAP));
        sb.give_back(Vec::with_capacity(PART_BUF_CAP));
        let _ = sb.take_all();
        sb.with_vec(|v| v.resize(SEND_THRESHOLD, 3));
        let _after_all = sb.take_ready().expect("after take_all");
    }

    #[test]
    fn composite_key_file_streams_multi_col_and_refuses_null_on_second_key() {
        use parquet::record::Field;
        const RG: usize = 32 << 10;
        let mut enc = ParquetEncoder::new_ext(
            vec!["tenant_id".into(), "order_id".into(), "amt".into()],
            vec![
                Delivered::Text,
                Delivered::Int {
                    bytes: 8,
                    unsigned: false,
                },
                Delivered::Float64,
            ],
            None,
            Some(vec![10, 20, 30]),
            Some(vec![0, 1]),
            RowGroup::Test(RG),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let rows: Vec<Vec<Option<Vec<u8>>>> = (0..4000i64)
            .map(|i| {
                vec![
                    Some(format!("t{}", i % 7).into_bytes()),
                    Some(i.to_be_bytes().to_vec()),
                    Some((i as f64 * 0.5).to_be_bytes().to_vec()),
                ]
            })
            .collect();
        let stream = copy_stream(&rows);
        assert_eq!(enc.push(&stream).unwrap(), 4000);
        assert_eq!(enc.finish_file().unwrap(), Some(4000));

        let key_bytes = enc.key_file.as_ref().unwrap().out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(key_bytes)).unwrap();
        let sdescr = reader.metadata().file_metadata().schema_descr();
        assert_eq!(sdescr.num_columns(), 2);
        assert_eq!(sdescr.column(0).self_type().get_basic_info().id(), 10);
        assert_eq!(sdescr.column(1).self_type().get_basic_info().id(), 20);
        assert!(reader.metadata().row_groups().len() > 1);
        let got: Vec<(String, i64)> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| {
                let r = r.unwrap();
                let mut it = r.get_column_iter();
                let t = match it.next().unwrap().1 {
                    Field::Str(s) => s.clone(),
                    other => panic!("unexpected col0 {other:?}"),
                };
                let id = match it.next().unwrap().1 {
                    Field::Long(v) => *v,
                    other => panic!("unexpected col1 {other:?}"),
                };
                (t, id)
            })
            .collect();
        assert_eq!(got.len(), 4000);
        assert_eq!(got[0], ("t0".to_string(), 0));
        assert_eq!(got[3999], (format!("t{}", 3999 % 7), 3999));

        // NULL in the 2nd key column is refused.
        let mut enc_null = ParquetEncoder::new_ext(
            vec!["tenant_id".into(), "order_id".into()],
            vec![
                Delivered::Text,
                Delivered::Int {
                    bytes: 8,
                    unsigned: false,
                },
            ],
            None,
            Some(vec![10, 20]),
            Some(vec![0, 1]),
            RowGroup::Mib24,
            ParquetLane::Iceberg,
        )
        .unwrap();
        let bad = copy_stream(&[vec![Some(b"t1".to_vec()), None]]);
        let err = enc_null.push(&bad).unwrap_err().to_string();
        assert!(err.contains("merge key column contains NULL"), "{err}");
    }

    #[test]
    fn merge_key_decimal_scale_zero_and_u64_boundary_key_file() {
        use parquet::record::Field;

        // 1. Gate checks: whole-number decimals (1..=38, s=0) pass; non-zero scale or unconstrained fail.
        assert!(merge_key_ok(&Delivered::Decimal { p: 20, s: 0 }).is_ok());
        assert!(merge_key_ok(&Delivered::Decimal { p: 9, s: 0 }).is_ok());
        assert!(merge_key_ok(&Delivered::Decimal { p: 18, s: 0 }).is_ok());
        assert!(merge_key_ok(&Delivered::Decimal { p: 18, s: 2 }).is_err());
        assert!(merge_key_ok(&Delivered::Decimal { p: 0, s: 0 }).is_err());

        // 2. End-to-end ParquetEncoder Merge key_file for composite (Text, BIGINT UNSIGNED -> Decimal(20,0))
        //    covering 0, i64::MAX, 2^63, and u64::MAX (18446744073709551615).
        let mut enc = ParquetEncoder::new_ext(
            vec!["tenant_id".into(), "id".into(), "note".into()],
            vec![
                Delivered::Text,
                Delivered::Decimal { p: 20, s: 0 },
                Delivered::Text,
            ],
            None,
            Some(vec![10, 20, 30]),
            Some(vec![0, 1]),
            RowGroup::Mib24,
            ParquetLane::Iceberg,
        )
        .unwrap();

        let vals: [u64; 5] = [
            0,
            1,
            i64::MAX as u64,
            (i64::MAX as u64) + 1, // 2^63 = 9223372036854775808
            u64::MAX,              // 18446744073709551615
        ];
        let mut pg_rows = Vec::new();
        for (i, &v) in vals.iter().enumerate() {
            let mut num_buf = Vec::new();
            crate::wire::pgcopy::numeric_field_from_str(&v.to_string(), &mut num_buf).unwrap();
            // Strip the 4-byte PG length prefix from numeric_field_from_str for copy_stream.
            let num_payload = num_buf[4..].to_vec();
            pg_rows.push(vec![
                Some(format!("t{i}").into_bytes()),
                Some(num_payload),
                Some(format!("row-{i}").into_bytes()),
            ]);
        }
        let stream = copy_stream(&pg_rows);
        assert_eq!(enc.push(&stream).unwrap(), 5);
        assert_eq!(enc.finish_file().unwrap(), Some(5));

        let key_bytes = enc.key_file.as_ref().unwrap().out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(key_bytes)).unwrap();
        let sdescr = reader.metadata().file_metadata().schema_descr();
        assert_eq!(sdescr.num_columns(), 2);
        assert_eq!(sdescr.column(0).self_type().get_basic_info().id(), 10);
        assert_eq!(sdescr.column(1).self_type().get_basic_info().id(), 20);
        assert_eq!(sdescr.column(1).physical_type(), PhysicalType::FIXED_LEN_BYTE_ARRAY);
        assert_eq!(sdescr.column(1).type_length(), 9);

        let decoded: Vec<(String, i128)> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| {
                let r = r.unwrap();
                let mut it = r.get_column_iter();
                let t = match it.next().unwrap().1 {
                    Field::Str(s) => s.clone(),
                    other => panic!("unexpected col0 {other:?}"),
                };
                let id_val = match it.next().unwrap().1 {
                    Field::Decimal(dec) => {
                        let bs = dec.data();
                        assert_eq!(bs.len(), 9);
                        let mut full = [if bs[0] & 0x80 != 0 { 0xFF } else { 0x00 }; 16];
                        full[16 - bs.len()..].copy_from_slice(bs);
                        i128::from_be_bytes(full)
                    }
                    other => panic!("unexpected col1 {other:?}"),
                };
                (t, id_val)
            })
            .collect();
        let expected: Vec<(String, i128)> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| (format!("t{i}"), v as i128))
            .collect();
        assert_eq!(decoded, expected);
    }

    #[test]
    fn file_col_stats_truncation_nan_null_and_38_digit_decimal() {
        // UTF-8 truncation: surrogate skip & all-max-codepoint overflow -> None.
        let sur_prefix: String = std::iter::repeat_n('a', 15)
            .chain(std::iter::once('\u{D7FF}'))
            .chain(std::iter::once('z'))
            .collect();
        let expected_sur: String = std::iter::repeat_n('a', 15)
            .chain(std::iter::once('\u{E000}'))
            .collect();
        assert_eq!(truncate_utf8_upper(&sur_prefix, 16), Some(expected_sur));
        let all_max: String = std::iter::repeat_n('\u{10FFFF}', 17).collect();
        assert_eq!(truncate_utf8_upper(&all_max, 16), None);

        // Binary truncation: carry & all-0xFF overflow -> None.
        let mut bin_carry = vec![0x01u8; 15];
        bin_carry.push(0xFF);
        bin_carry.push(0x42);
        let mut exp_bin = vec![0x01u8; 14];
        exp_bin.push(0x02);
        assert_eq!(truncate_binary_upper(&bin_carry, 16), Some(exp_bin));
        assert_eq!(truncate_binary_upper(&[0xFFu8; 17], 16), None);

        // End-to-end FileColStats across multiple row groups: -0.0, NaN, all-NULL, 38-digit decimal, long UTF-8 & binary.
        let names = vec![
            "id".into(),
            "f".into(),
            "all_null".into(),
            "dec38".into(),
            "txt".into(),
            "bin".into(),
        ];
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Float64,
            Delivered::Text,
            Delivered::Decimal { p: 38, s: 2 },
            Delivered::Text,
            Delivered::Bytes,
        ];
        let mut enc = ParquetEncoder::new_ext(
            names,
            delivered,
            None,
            Some((1..=6).collect()),
            None,
            RowGroup::Test(256),
            ParquetLane::Iceberg,
        )
        .unwrap();
        let rows = [
            vec![
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"10")),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"-0.0")),
                crate::wire::pgoutput::Cell::Null,
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(
                    b"-999999999999999999999999999999999999.99",
                )),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from(
                    "alpha-0123456789-suffix".to_string(),
                )),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from(vec![0x10u8; 20])),
            ],
            vec![
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"5")),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"NaN")),
                crate::wire::pgoutput::Cell::Null,
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(
                    b"999999999999999999999999999999999999.99",
                )),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from(
                    "omega-0123456789-suffix".to_string(),
                )),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from(vec![0xFFu8; 20])),
            ],
            vec![
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"25")),
                crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"3.5")),
                crate::wire::pgoutput::Cell::Null,
                crate::wire::pgoutput::Cell::Null,
                crate::wire::pgoutput::Cell::Null,
                crate::wire::pgoutput::Cell::Null,
            ],
        ];
        for r in &rows {
            enc.push_text_cells(r, true).unwrap();
        }
        enc.finish_file().unwrap();
        let stats = enc.take_file_stats();
        assert_eq!(stats.len(), 6);
        assert_eq!(stats[0].value_count, 3);
        assert_eq!(stats[0].null_count, 0);
        assert_eq!(stats[0].min_max, Some(ColMinMax::I64(5, 25)));
        assert_eq!(stats[1].nan_count, Some(1));
        match stats[1].min_max {
            Some(ColMinMax::F64(lo, hi)) => {
                assert_eq!(lo.to_bits(), 0.0f64.to_bits(), "-0.0 must normalize to +0.0");
                assert_eq!(hi, 3.5);
            }
            ref other => panic!("unexpected float stats {other:?}"),
        }
        assert_eq!(stats[2].null_count, 3);
        assert_eq!(stats[2].min_max, None);
        assert_eq!(
            stats[3].min_max,
            Some(ColMinMax::Dec128 {
                min: -99_999_999_999_999_999_999_999_999_999_999_999_999i128,
                max: 99_999_999_999_999_999_999_999_999_999_999_999_999i128,
                precision: 38,
                scale: 2,
            })
        );
        assert_eq!(
            stats[4].min_max,
            Some(ColMinMax::Utf8 {
                min: "alpha-0123456789".to_string(),
                max: Some("omega-012345678:".to_string()),
            })
        );
        assert_eq!(
            stats[5].min_max,
            Some(ColMinMax::Binary {
                min: vec![0x10u8; 16],
                max: None, // 20x 0xFF overflows 16-byte upper bound -> None
            })
        );
    }

    #[test]
    fn push_text_tuple_matches_pgcopy_across_mysql_and_pg_types() {
        let names = vec![
            "id".into(),
            "flag".into(),
            "dec".into(),
            "day".into(),
            "ts".into(),
            "bin".into(),
        ];
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Bool,
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Date,
            Delivered::DateTime { utc: true },
            Delivered::Bytes,
        ];
        let mut enc = ParquetEncoder::new_ext(
            names,
            delivered,
            None,
            Some((1..=6).collect()),
            None,
            RowGroup::Mib24,
            ParquetLane::Iceberg,
        )
        .unwrap();
        let tup = crate::wire::pgoutput::Tuple::from_cells(&[
            crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"-42")),
            crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"1")),
            crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"-1234.5678")),
            crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"2026-06-15")),
            crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(b"2026-06-15 12:34:56.25")),
            crate::wire::pgoutput::Cell::Text(bytes::Bytes::from_static(&[0x00, 0xFE, 0xFF])),
        ]);
        enc.push_text_tuple(&tup, true).unwrap();
        enc.finish_file().unwrap();
        let bytes = enc.out.take_all();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let row = reader.get_row_iter(None).unwrap().next().unwrap().unwrap();
        let s = row.to_string();
        assert!(s.contains("id: -42"), "{s}");
        assert!(s.contains("flag: true"), "{s}");
        assert!(s.contains("-1234.5678"), "{s}");
        assert!(s.contains("2026-06-15"), "{s}");
        use parquet::record::Field;
        assert_eq!(
            row.get_column_iter().nth(5).unwrap().1,
            &Field::Bytes(vec![0x00, 0xFE, 0xFF].into())
        );
    }
}

/// Test-only allocation counter (per thread), for the E1 allocation test.
#[cfg(test)]
pub(crate) mod alloc_count {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        static N: Cell<u64> = const { Cell::new(0) };
    }

    pub(crate) struct Counting;

    fn bump() {
        // try_with: never panic inside the allocator during TLS teardown.
        let _ = N.try_with(|n| n.set(n.get() + 1));
    }

    // SAFETY: every call forwards to `System` with the caller's own
    // arguments; the counter is a const-initialized thread-local (no lazy
    // allocation, no destructor), so counting cannot re-enter the allocator.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            bump();
            unsafe { System.alloc(l) }
        }
        unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
            bump();
            unsafe { System.alloc_zeroed(l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            bump();
            unsafe { System.realloc(p, l, n) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
    }

    #[global_allocator]
    static A: Counting = Counting;

    pub(crate) fn allocs() -> u64 {
        N.with(|n| n.get())
    }
}
