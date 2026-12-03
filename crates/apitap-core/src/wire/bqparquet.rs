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
use parquet::basic::{
    Compression, Encoding, LogicalType, Repetition, TimeUnit, Type as PhysicalType,
};
use parquet::schema::types::ColumnPath;
use bytes::Bytes;
use parquet::column::writer::ColumnWriterImpl;
use parquet::data_type::{
    BoolType, ByteArray, ByteArrayType, DoubleType, FixedLenByteArray, FixedLenByteArrayType,
    FloatType, Int32Type, Int64Type,
};
use parquet::file::properties::WriterProperties;
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::Type;
use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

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
pub(crate) fn merge_key_ok(d: &Delivered) -> Result<()> {
    match d {
        Delivered::Int { .. } | Delivered::Uuid | Delivered::Text => Ok(()),
        other => Err(Error::InvalidInput(format!(
            "merge key column has type {other:?} — supported merge \
             key types on this destination: integer, text, uuid"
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
    );
    pg || (engine == "mysql"
        && matches!(
            udt,
            // MySQL DATA_TYPE vocabulary — the delivered types are the same
            // standard set (the MySQL reader encodes typed PgCopyBinary); only
            // the udt SPELLINGS differ. binary/blob stay excluded.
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

/// Bytes handed to the column writer per `write_batch` call. A multiple of
/// the writer's internal mini-batch (`write_batch_size`, 1024 by default), so
/// page and dictionary-fallback decisions land exactly where one big call
/// would put them: the file is byte-identical to writing the whole column at
/// once, and the transient `Vec<ByteArray>` stays 8192 × 32 B.
const WRITE_BATCH: usize = 8192;
/// FIXED decimals are copied into a fresh `Bytes` per this many values: the
/// writer keeps its chunk min/max FLBA clones until the FILE closes (decimal
/// stats are never truncated, so never re-copied — parquet 54.3.1
/// `can_truncate_value`), so a slice of a whole-row-group arena would pin
/// that arena per row group. 256 values bound the pin to ≤ 2 × 4 KiB per
/// column per row group.
const FIXED_BATCH: usize = 256;

/// Variable-width values of one column for one row group, back to back: one
/// growing buffer instead of one heap allocation per cell. 0.68.0's
/// `Vec<ByteArray>` spent ~58% of the cage CPU in malloc/free/memcpy (A3).
#[derive(Default)]
struct Arena {
    data: Vec<u8>,
    /// End offset of value i in `data` (start = end of i−1, or 0).
    ends: Vec<usize>,
}

impl Arena {
    /// Resident bytes per value beyond its own bytes: the end offset.
    const PER_VALUE: usize = std::mem::size_of::<usize>();

    fn push(&mut self, v: &[u8]) -> usize {
        self.data.extend_from_slice(v);
        self.ends.push(self.data.len());
        v.len() + Self::PER_VALUE
    }

    fn clear(&mut self) {
        self.data.clear();
        self.ends.clear();
    }

    /// Freeze the bytes for the writers (one move, no copy).
    fn freeze(&mut self) -> Bytes {
        Bytes::from(std::mem::take(&mut self.data))
    }

    /// Take the buffer back once the writers dropped every slice, keeping its
    /// capacity for the next row group. `false` = something still held a
    /// slice and a fresh buffer starts (correct either way; counted so a
    /// silent 100% fallback cannot pass as "works").
    fn thaw(&mut self, frozen: Bytes) -> bool {
        let ok = match frozen.try_into_mut() {
            Ok(m) => {
                self.data = Vec::from(m);
                true
            }
            Err(_) => false,
        };
        self.clear();
        ok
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

/// Hand the column writer `ByteArray`s that are slices of `frozen` (a
/// refcount bump each: no allocation, no copy), [`WRITE_BATCH`] levels at a
/// time. The BYTE_ARRAY chunk statistics and column index copy their min/max
/// out (`to_vec`, parquet 54.3.1 `build_column_metadata`/`update_column_offset_index`),
/// and the dictionary interner dies with the column, so after `close()`
/// nothing references `frozen`.
fn write_arena(
    col: &mut ColumnWriterImpl<'_, ByteArrayType>,
    frozen: &Bytes,
    ends: &[usize],
    defs: &[i16],
    scratch: &mut Vec<ByteArray>,
) -> parquet::errors::Result<()> {
    let mut v = 0usize;
    for d in defs.chunks(WRITE_BATCH) {
        scratch.clear();
        let n = d.iter().filter(|&&x| x != 0).count();
        for i in v..v + n {
            let start = if i == 0 { 0 } else { ends[i - 1] };
            scratch.push(ByteArray::from(frozen.slice(start..ends[i])));
        }
        v += n;
        col.write_batch(scratch, Some(d), None)?;
    }
    scratch.clear();
    Ok(())
}

/// FIXED decimals: `len`-byte values back to back in `data`, copied
/// [`FIXED_BATCH`] values per fresh `Bytes` (see the constant for why not
/// one slice of the whole arena).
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
        // Take levels until FIXED_BATCH values are covered (or the end).
        let mut end = levels;
        let mut n = 0usize;
        while end < defs.len() && n < FIXED_BATCH {
            n += (defs[end] != 0) as usize;
            end += 1;
        }
        // (Page cuts may land a few values off one big call's; the layout
        // is new in this build anyway — FIXED(16) became the minimum width.)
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
    /// A/B (round I (A)): dictionary on every column, and the crate's own
    /// per-chunk fallback to PLAIN once a chunk's dictionary passes `limit`
    /// bytes — judged per column chunk, not once per file.
    Fallback { limit: usize },
}

/// Test knob for the E2 A/B, read once: `APITAP_TEST_DICT=always|adaptive`,
/// `APITAP_TEST_NODICT_ENC=plain|delta`. Unset = the shipped default.
fn dict_mode_knob() -> DictMode {
    static M: OnceLock<DictMode> = OnceLock::new();
    *M.get_or_init(|| {
        let enc = std::env::var("APITAP_TEST_NODICT_ENC").unwrap_or_default();
        // Unset = PLAIN (the shipped default below); `delta` is the A/B side.
        let delta = enc == "delta" || enc == "delta_all";
        let delta_text = enc == "delta_all";
        match std::env::var("APITAP_TEST_DICT").as_deref() {
            Ok("always") => DictMode::Always,
            Ok("fallback") => DictMode::Fallback {
                limit: std::env::var("APITAP_TEST_DICT_LIMIT")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(256 << 10),
            },
            Ok("adaptive") => DictMode::Adaptive { delta, delta_text },
            // Shipped default: adaptive dictionary + PLAIN on every lane.
            // Round I cage A/B (ice_src 10M, n=3 medians): always-dict 86.0 s
            // / 42.6 CPU-s / 497 MB; adaptive+PLAIN 73.8 / 35.3 / 311;
            // adaptive+DELTA_BINARY_PACKED 72.9 / 34.2 / 131. DELTA is NOT
            // the default: Spark with Iceberg 1.4.3–1.9.2 (vectorized reads,
            // the default) refuses DELTA_BINARY_PACKED pages; only 1.10+
            // reads them (QA reader matrix, work order §10). It stays an
            // opt-in for the Iceberg lane.
            // (`APITAP_TEST_NODICT_ENC` still applies here: the A/B side of
            // the default arm. cand3 ignored it whenever APITAP_TEST_DICT was
            // unset, which silently measured DELTA as "plain".)
            _ => DictMode::Adaptive { delta, delta_text },
        }
    })
}

enum ColBuf {
    I64(Vec<i64>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    Bool(Vec<bool>),
    /// Unscaled decimals, P ≤ 9 (INT32) / P ≤ 18 (INT64).
    Dec32 {
        vals: Vec<i32>,
        scale: u32,
    },
    Dec64 {
        vals: Vec<i64>,
        scale: u32,
    },
    /// P ≥ 19: big-endian two's complement, `len` bytes each, back to back.
    DecFixed {
        data: Vec<u8>,
        len: usize,
        scale: u32,
    },
    /// Days since Unix epoch (logical DATE, INT32).
    Date(Vec<i32>),
    /// Micros since Unix epoch.
    Ts(Vec<i64>),
    Bytes(Arena),
}

impl ColBuf {
    fn new(d: &Delivered, layout: ParquetLane) -> Self {
        match d {
            Delivered::Int { .. } => ColBuf::I64(Vec::new()),
            Delivered::Float32 => ColBuf::F32(Vec::new()),
            Delivered::Float64 => ColBuf::F64(Vec::new()),
            Delivered::Bool => ColBuf::Bool(Vec::new()),
            Delivered::Decimal { p, s } => {
                let (precision, scale) = decimal_ps(*p, *s);
                match dec_phys(precision, layout) {
                    DecPhys::Int32 => ColBuf::Dec32 {
                        vals: Vec::new(),
                        scale,
                    },
                    DecPhys::Int64 => ColBuf::Dec64 {
                        vals: Vec::new(),
                        scale,
                    },
                    DecPhys::Fixed(len) => ColBuf::DecFixed {
                        data: Vec::new(),
                        len,
                        scale,
                    },
                }
            }
            Delivered::Date => ColBuf::Date(Vec::new()),
            Delivered::DateTime { .. } => ColBuf::Ts(Vec::new()),
            Delivered::Uuid | Delivered::Json | Delivered::Text | Delivered::Bytes => {
                ColBuf::Bytes(Arena::default())
            }
        }
    }

    /// RESIDENT bytes, for row-group sizing: the values themselves plus an
    /// arena's end offset per value. (0.68.0 charged 48 B per cell for the
    /// ByteArray struct + its own allocation; that overhead is gone.)
    /// `#[cfg(test)]`: the live path carries a running counter, and this
    /// re-sum is its oracle (T4b).
    #[cfg(test)]
    fn bytes(&self) -> usize {
        match self {
            ColBuf::I64(v) => v.len() * 8,
            ColBuf::F32(v) => v.len() * 4,
            ColBuf::F64(v) => v.len() * 8,
            ColBuf::Bool(v) => v.len(),
            ColBuf::Dec32 { vals, .. } => vals.len() * 4,
            ColBuf::Dec64 { vals, .. } => vals.len() * 8,
            ColBuf::DecFixed { data, .. } => data.len(),
            ColBuf::Date(v) => v.len() * 4,
            ColBuf::Ts(v) => v.len() * 8,
            ColBuf::Bytes(a) => a.data.len() + a.ends.len() * Arena::PER_VALUE,
        }
    }

    /// Whether a dictionary pays for this column, judged on the values held
    /// now (one row group): distinct ≤ values / 5. Stops counting as soon
    /// as the limit is passed, so a unique column costs ~values/5 inserts.
    fn wants_dict(&self) -> bool {
        use std::collections::HashSet;
        fn few<T: std::hash::Hash + Eq>(n: usize, it: impl Iterator<Item = T>) -> bool {
            let limit = n / 5;
            let mut seen = HashSet::with_capacity(limit.min(1 << 16) + 1);
            for v in it {
                if seen.insert(v) && seen.len() > limit {
                    return false;
                }
            }
            true
        }
        match self {
            ColBuf::I64(v) | ColBuf::Ts(v) | ColBuf::Dec64 { vals: v, .. } => few(v.len(), v.iter()),
            ColBuf::Date(v) | ColBuf::Dec32 { vals: v, .. } => few(v.len(), v.iter()),
            ColBuf::F32(v) => few(v.len(), v.iter().map(|x| x.to_bits())),
            ColBuf::F64(v) => few(v.len(), v.iter().map(|x| x.to_bits())),
            ColBuf::Bool(_) => true,
            ColBuf::DecFixed { data, len, .. } => few(data.len() / len, data.chunks(*len)),
            ColBuf::Bytes(a) => few(
                a.ends.len(),
                (0..a.ends.len()).map(|i| {
                    let start = if i == 0 { 0 } else { a.ends[i - 1] };
                    &a.data[start..a.ends[i]]
                }),
            ),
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
            ColBuf::I64(v) => v.clear(),
            ColBuf::F32(v) => v.clear(),
            ColBuf::F64(v) => v.clear(),
            ColBuf::Bool(v) => v.clear(),
            ColBuf::Dec32 { vals, .. } => vals.clear(),
            ColBuf::Dec64 { vals, .. } => vals.clear(),
            ColBuf::DecFixed { data, .. } => data.clear(),
            ColBuf::Date(v) => v.clear(),
            ColBuf::Ts(v) => v.clear(),
            ColBuf::Bytes(a) => a.clear(),
        }
    }

    /// Decode one non-NULL Postgres binary field into this builder, returning
    /// the RESIDENT bytes that push added — the same unit costs `bytes()`
    /// sums. Undercounting here is how a 24 MiB gate turns into a 256 MB OOM
    /// at 4 pipes.
    fn push_pg(&mut self, f: &[u8], d: &Delivered) -> Result<usize> {
        Ok(match self {
            ColBuf::I64(v) => {
                v.push(match f.len() {
                    2 => i16::from_be_bytes(f.try_into().unwrap()) as i64,
                    4 => i32::from_be_bytes(f.try_into().unwrap()) as i64,
                    8 => i64::from_be_bytes(f.try_into().unwrap()),
                    n => return Err(bad(&format!("int width {n}"))),
                });
                8
            }
            ColBuf::F32(v) => {
                v.push(f32::from_be_bytes(f.try_into().map_err(|_| bad("float4"))?));
                4
            }
            ColBuf::F64(v) => {
                v.push(f64::from_be_bytes(f.try_into().map_err(|_| bad("float8"))?));
                8
            }
            ColBuf::Bool(v) => {
                v.push(f.first().copied().unwrap_or(0) != 0);
                1
            }
            ColBuf::Dec32 { vals, scale } => {
                let x = numeric_to_scaled_i128(f, *scale)?;
                vals.push(i32::try_from(x).map_err(|_| dec_overflow(x))?);
                4
            }
            ColBuf::Dec64 { vals, scale } => {
                let x = numeric_to_scaled_i128(f, *scale)?;
                vals.push(i64::try_from(x).map_err(|_| dec_overflow(x))?);
                8
            }
            ColBuf::DecFixed { data, len, scale } => {
                let x = numeric_to_scaled_i128(f, *scale)?;
                // Checked like the narrower widths: a value past the declared
                // precision must not lose its high bytes.
                if *len < 16 {
                    let lim = 1i128 << (8 * *len - 1);
                    if x < -lim || x >= lim {
                        return Err(dec_overflow(x));
                    }
                }
                data.extend_from_slice(&x.to_be_bytes()[16 - *len..]);
                *len
            }
            ColBuf::Date(v) => {
                let days = i32::from_be_bytes(f.try_into().map_err(|_| bad("date"))?);
                if days == i32::MAX || days == i32::MIN {
                    return Err(Error::Transfer(
                        "date 'infinity' has no BigQuery representation — cast or \
                         filter it in a source view"
                            .into(),
                    ));
                }
                v.push(days + PG_EPOCH_DAYS);
                4
            }
            ColBuf::Ts(v) => {
                let us = i64::from_be_bytes(f.try_into().map_err(|_| bad("timestamp"))?);
                if us == i64::MAX || us == i64::MIN {
                    return Err(Error::Transfer(
                        "timestamp 'infinity' has no BigQuery representation — cast \
                         or filter it in a source view"
                            .into(),
                    ));
                }
                // Checked: a timestamp past ~294 246 AD wrapped to a huge
                // negative and was stored silently (P2-10).
                v.push(
                    us.checked_add(PG_EPOCH_MICROS)
                        .ok_or_else(|| bad("timestamp out of range"))?,
                );
                8
            }
            ColBuf::Bytes(a) => match d {
                Delivered::Uuid => {
                    const HEX: &[u8; 16] = b"0123456789abcdef";
                    let b: [u8; 16] = f.try_into().map_err(|_| bad("uuid"))?;
                    // Hyphenated lowercase text straight into the arena (it
                    // was 16 `format!` strings per value).
                    let mut s = [0u8; 36];
                    let mut o = 0;
                    for (i, byte) in b.iter().enumerate() {
                        if matches!(i, 4 | 6 | 8 | 10) {
                            s[o] = b'-';
                            o += 1;
                        }
                        s[o] = HEX[(byte >> 4) as usize];
                        s[o + 1] = HEX[(byte & 15) as usize];
                        o += 2;
                    }
                    a.push(&s) // the fixed 36-byte text, not `f.len()`
                }
                // jsonb = version byte then text; json/text/bytea = raw.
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

/// The output sink the parquet writer writes through — the loader drains
/// aligned chunks out of it between row groups.
#[derive(Clone, Default)]
pub(crate) struct SharedBuf(pub(crate) Arc<Mutex<Vec<u8>>>);

impl SharedBuf {
    /// Take the buffer once it holds a full part's worth. The threshold lives
    /// HERE so every loader drains at the same price it declared.
    pub(crate) fn take_ready(&self) -> Option<Vec<u8>> {
        let mut b = self.0.lock().expect("parquet buf");
        (b.len() >= SEND_THRESHOLD).then(|| std::mem::take(&mut *b))
    }

    /// Take whatever is buffered, ready or not (a file's footer tail).
    pub(crate) fn take_all(&self) -> Vec<u8> {
        std::mem::take(&mut *self.0.lock().expect("parquet buf"))
    }
}

impl Write for SharedBuf {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("parquet buf").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

// ============================================================================
// Streaming encoder: PG binary COPY chunks in → parquet bytes in SharedBuf
// ============================================================================

/// Every parquet lane's writer settings before the per-column dictionary
/// choice.
fn base_props() -> parquet::file::properties::WriterPropertiesBuilder {
    let (level, page) = page_knobs();
    let mut b = WriterProperties::builder();
    if stats_chunk_knob() {
        // A/B (round I R2): chunk-level min/max only — no page statistics
        // and no column index. Chunk min/max stay (the watermark bootstrap
        // and reader pruning read them).
        b = b.set_statistics_enabled(parquet::file::properties::EnabledStatistics::Chunk);
    }
    let b = b
        // ZSTD-1: gzip-class ratio at snappy-class speed — upload bytes
        // halve vs SNAPPY (measured: capped boxes are upload-bound).
        .set_compression(Compression::ZSTD(
            parquet::basic::ZstdLevel::try_new(level).expect("zstd level checked by the knob"),
        ));
    match page {
        Some(p) => b.set_data_page_size_limit(p),
        None => b,
    }
}

/// A/B knob, read once: `APITAP_TEST_STATS=chunk` drops page-level
/// statistics (and so the column index); unset = the crate's Page level.
fn stats_chunk_knob() -> bool {
    static K: OnceLock<bool> = OnceLock::new();
    *K.get_or_init(|| std::env::var("APITAP_TEST_STATS").as_deref() == Ok("chunk"))
}

/// Test-only knob, read once: `APITAP_TEST_RG_BYTES` = the row-group flush
/// bound in bytes, bypassing the planner's priced rung.
fn rg_bytes_knob() -> Option<usize> {
    static K: OnceLock<Option<usize>> = OnceLock::new();
    *K.get_or_init(|| std::env::var("APITAP_TEST_RG_BYTES").ok().and_then(|v| v.parse().ok()))
}

/// A/B knobs for the cage profile, read once: `APITAP_TEST_ZSTD` (level,
/// default 1) and `APITAP_TEST_PAGE` (data page size limit in bytes, default
/// the crate's 1 MiB). Unset = today's writer.
fn page_knobs() -> (i32, Option<usize>) {
    static K: OnceLock<(i32, Option<usize>)> = OnceLock::new();
    *K.get_or_init(|| {
        let level = std::env::var("APITAP_TEST_ZSTD")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|l| parquet::basic::ZstdLevel::try_new(*l).is_ok())
            .unwrap_or(1);
        let page = std::env::var("APITAP_TEST_PAGE").ok().and_then(|v| v.parse().ok());
        (level, page)
    })
}

pub(crate) struct ParquetEncoder {
    delivered: Vec<Delivered>,
    schema: Arc<Type>,
    props: Arc<WriterProperties>,
    pub(crate) dict_mode: DictMode,
    lane: ParquetLane,
    /// Per column: dictionary on? Decided at the first row group, then kept
    /// for every file this encoder writes.
    dict: Option<Vec<bool>>,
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
    /// All-ones definition levels, grown to the largest row group.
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
    row_group: RowGroup,
    /// The flush bound in resident bytes: the planner's rung, unless the
    /// test knob `APITAP_TEST_RG_BYTES` overrides it (sizing the prize of
    /// larger row groups at a roomy memory; never a shipped setting).
    rg_bytes: usize,
    group_bytes: usize,
    // -- merge-key companion: a one-column parquet file written in lockstep
    // with the data file, row group by row group. Nothing survives a flush,
    // so a merge's memory is flat in the delta (I4).
    pub(crate) key_file: Option<KeyFile>,
    /// Per column: the destination declares it REQUIRED, so a NULL refuses
    /// the load (empty: every column optional, the tables apitap creates).
    required: Vec<bool>,
    /// Reused per flush: the `ByteArray` slices handed to the writer.
    scratch: Vec<ByteArray>,
    scratch_fixed: Vec<FixedLenByteArray>,
    /// Arena thaws this file: (capacity reused, fresh buffer because a slice
    /// was still held). Printed per file under APITAP_DEBUG; a test asserts
    /// the fallback stays 0.
    pub(crate) thaws: (u64, u64),
    row_groups: u64,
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

/// A one-column parquet file written IN LOCKSTEP with the data file. Every
/// data row group is followed by a key row group built from the same builder
/// (`cols[col]`), before the builders clear. Nothing is copied and nothing
/// survives a flush.
pub(crate) struct KeyFile {
    pub(crate) col: usize,
    /// `group("schema"){ parquet_field(&names[col], &delivered[col], id) }`,
    /// id = ids[col] or col+1 — the data column's own fn, so the two schemas
    /// cannot drift.
    schema: Arc<Type>,
    writer: Option<SerializedFileWriter<SharedBuf>>,
    pub(crate) out: SharedBuf,
    /// Rows in the OPEN key file; reset when `finish_file` closes it.
    rows: u64,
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
        key_col: Option<usize>,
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
        let key_file = match key_col {
            None => None,
            Some(i) => {
                // The type gate is shared with the Iceberg CDC delete file.
                merge_key_ok(&delivered[i])?;
                let id = ids.as_ref().map_or(i as i32 + 1, |v| v[i]);
                let field = parquet_field(&names[i], &delivered[i], id, layout)?;
                let schema = Arc::new(
                    Type::group_type_builder("schema")
                        .with_fields(vec![field])
                        .build()
                        .map_err(|e| Error::Transfer(format!("parquet key schema: {e}")))?,
                );
                Some(KeyFile {
                    col: i,
                    schema,
                    writer: None,
                    out: SharedBuf::default(),
                    rows: 0,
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
        let props = Arc::new(base_props().build());
        let cols = delivered.iter().map(|d| ColBuf::new(d, layout)).collect();
        let defs = vec![Vec::new(); delivered.len()];
        let enc = Self {
            delivered,
            schema,
            props,
            lane: layout,
            dict_mode: match dict_mode_knob() {
                DictMode::Adaptive { delta, delta_text } => DictMode::Adaptive {
                    delta: delta && layout.delta_ok(),
                    delta_text: delta_text && layout.delta_ok(),
                },
                always => always,
            },
            dict: None,
            writer: None,
            out: SharedBuf::default(),
            cols,
            defs,
            nrows: 0,
            ones: Vec::new(),
            buf: Vec::with_capacity(FRAME_BUF),
            pos: 0,
            header_done: false,
            finished: false,
            cursor,
            wm: None,
            row_group,
            rg_bytes: rg_bytes_knob().unwrap_or(row_group.bytes()),
            group_bytes: 0,
            key_file,
            required: Vec::new(),
            scratch: Vec::with_capacity(WRITE_BATCH),
            scratch_fixed: Vec::new(),
            thaws: (0, 0),
            row_groups: 0,
            tie_on: false,
            tie: (0, 0),
            tie_pending: Vec::new(),
            tie_ends: Vec::new(),
        };
        Ok(enc)
    }

    /// Writers open lazily, at a file's first row group, so the adaptive
    /// dictionary choice (made once per encoder, on its first row group)
    /// is in the properties before a column chunk exists.
    fn open_writer(&mut self) -> Result<()> {
        if self.dict.is_none() {
            let dict: Vec<bool> = match self.dict_mode {
                DictMode::Always | DictMode::Fallback { .. } => vec![true; self.cols.len()],
                DictMode::Adaptive { .. } => self.cols.iter().map(ColBuf::wants_dict).collect(),
            };
            let mut b = base_props();
            if let DictMode::Fallback { limit } = self.dict_mode {
                b = b.set_dictionary_page_size_limit(limit);
            }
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
            self.props = Arc::new(b.build());
            self.dict = Some(dict);
        }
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
            self.buf.extend_from_slice(&input[used..]);
        }
        Ok(rows)
    }

    /// Decode every whole tuple at the head of `b`; returns (bytes consumed,
    /// rows). Stops at an incomplete tuple or the trailer.
    fn parse(&mut self, b: &[u8]) -> Result<(usize, u64)> {
        let (mut off, mut rows) = (0usize, 0u64);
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
                        if self.group_bytes >= self.rg_bytes {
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
                if self.key_file.as_ref().is_some_and(|k| k.col == i) {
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
                continue;
            }
            let f = &b[o..o + len as usize];
            o += len as usize;
            // +2: a definition level, charged whether or not it is
            // materialised (the model stays on the safe side).
            self.group_bytes += self.cols[i].push_pg(f, &self.delivered[i])? + 2;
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
        self.nrows += 1;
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

    pub(crate) fn rows_buffered(&self) -> usize {
        self.nrows
    }

    /// Write the buffered rows as one row group into `out`.
    pub(crate) fn flush_row_group(&mut self) -> Result<()> {
        if self.rows_buffered() == 0 {
            return Ok(());
        }
        if self.writer.is_none() {
            self.open_writer()?;
        }
        if self.ones.len() < self.nrows {
            self.ones.resize(self.nrows, 1);
        }
        // Freeze every arena once for the whole flush: the data file and the
        // key companion both write slices of it; thawed after both close.
        let mut frozen: Vec<Option<Bytes>> = self
            .cols
            .iter_mut()
            .map(|c| match c {
                ColBuf::Bytes(a) => Some(a.freeze()),
                _ => None,
            })
            .collect();
        let written = self.write_row_group(&frozen);
        for (c, f) in self.cols.iter_mut().zip(frozen.iter_mut()) {
            if let (ColBuf::Bytes(a), Some(f)) = (c, f.take()) {
                if a.thaw(f) {
                    self.thaws.0 += 1;
                } else {
                    self.thaws.1 += 1;
                }
            }
        }
        written?;
        self.row_groups += 1;
        for c in &mut self.cols {
            c.clear();
        }
        for d in &mut self.defs {
            d.clear();
        }
        self.nrows = 0;
        self.group_bytes = 0;
        Ok(())
    }

    /// The data row group, then its key companion row group; `frozen[i]` is
    /// column i's arena for a Bytes column.
    fn write_row_group(&mut self, frozen: &[Option<Bytes>]) -> Result<()> {
        let writer = self.writer.as_mut().expect("writer open");
        let mut rg = writer
            .next_row_group()
            .map_err(|e| Error::Transfer(format!("parquet row group: {e}")))?;
        let mut i = 0usize;
        while let Some(mut col) = rg
            .next_column()
            .map_err(|e| Error::Transfer(format!("parquet column: {e}")))?
        {
            let defs = levels(&self.defs[i], &self.ones, self.nrows);
            let err = |e| Error::Transfer(format!("parquet write: {e}"));
            match &self.cols[i] {
                ColBuf::I64(v) | ColBuf::Ts(v) | ColBuf::Dec64 { vals: v, .. } => {
                    col.typed::<Int64Type>()
                        .write_batch(v, Some(defs), None)
                        .map_err(err)?;
                }
                ColBuf::Date(v) | ColBuf::Dec32 { vals: v, .. } => {
                    col.typed::<Int32Type>()
                        .write_batch(v, Some(defs), None)
                        .map_err(err)?;
                }
                ColBuf::F32(v) => {
                    col.typed::<FloatType>()
                        .write_batch(v, Some(defs), None)
                        .map_err(err)?;
                }
                ColBuf::F64(v) => {
                    col.typed::<DoubleType>()
                        .write_batch(v, Some(defs), None)
                        .map_err(err)?;
                }
                ColBuf::Bool(v) => {
                    col.typed::<BoolType>()
                        .write_batch(v, Some(defs), None)
                        .map_err(err)?;
                }
                ColBuf::DecFixed { data, len, .. } => {
                    write_fixed(
                        col.typed::<FixedLenByteArrayType>(),
                        data,
                        *len,
                        defs,
                        &mut self.scratch_fixed,
                    )
                    .map_err(err)?;
                }
                ColBuf::Bytes(a) => {
                    let f = frozen[i].as_ref().expect("arena frozen");
                    write_arena(
                        col.typed::<ByteArrayType>(),
                        f,
                        &a.ends,
                        defs,
                        &mut self.scratch,
                    )
                    .map_err(err)?;
                }
            }
            col.close().map_err(err)?;
            i += 1;
        }
        rg.close()
            .map_err(|e| Error::Transfer(format!("parquet row group close: {e}")))?;
        // Read the row count BEFORE borrowing `key_file`: `rows_buffered` is a
        // `&self` method and the mutable borrow below is live through it.
        let buffered = self.rows_buffered() as u64;
        if let Some(k) = &mut self.key_file {
            // The companion mirrors the data row groups one-for-one: built
            // from the same builder, written in the same flush, before the
            // builders clear. `k.rows` counts the OPEN key file only.
            let pe = |e| Error::Transfer(format!("parquet key file: {e}"));
            let mut krg = k
                .writer
                .as_mut()
                .expect("key writer open")
                .next_row_group()
                .map_err(pe)?;
            let mut col = krg.next_column().map_err(pe)?.expect("one column");
            match &self.cols[k.col] {
                ColBuf::I64(v) => {
                    col.typed::<Int64Type>()
                        .write_batch(v, Some(levels(&self.defs[k.col], &self.ones, self.nrows)), None)
                        .map_err(pe)?;
                }
                // uuid already hyphenated at push_pg: byte-identical by
                // construction — the same frozen arena the data column wrote.
                ColBuf::Bytes(a) => {
                    let f = frozen[k.col].as_ref().expect("arena frozen");
                    write_arena(
                        col.typed::<ByteArrayType>(),
                        f,
                        &a.ends,
                        levels(&self.defs[k.col], &self.ones, self.nrows),
                        &mut self.scratch,
                    )
                    .map_err(pe)?;
                }
                _ => {
                    return Err(Error::Transfer(
                        "merge key builder is not I64/Bytes: gate bypassed".into(),
                    ))
                }
            }
            col.close().map_err(pe)?;
            krg.close().map_err(pe)?;
            k.rows += buffered;
        }
        Ok(())
    }

    /// Close the CURRENT parquet file (footer lands in `out`) and open a
    /// fresh writer for the next file. Returns the closed key file's rows when
    /// a key companion is open — S3, GCS, BigQuery and dest_ice ignore it;
    /// the Iceberg merge checks it against its own row count.
    pub(crate) fn finish_file(&mut self) -> Result<Option<u64>> {
        self.flush_row_group()?;
        if self.writer.is_none() {
            // A file with no row group still closes as valid parquet.
            self.open_writer()?;
        }
        let writer = self.writer.take().expect("writer open");
        writer
            .close()
            .map_err(|e| Error::Transfer(format!("parquet close: {e}")))?;
        let key_rows = if let Some(k) = &mut self.key_file {
            let kw = k.writer.take().expect("key writer open");
            kw.close()
                .map_err(|e| Error::Transfer(format!("parquet key close: {e}")))?;
            let n = k.rows;
            k.rows = 0;
            Some(n)
        } else {
            None
        };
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

    fn copy_stream(rows: &[Vec<Option<Vec<u8>>>]) -> Vec<u8> {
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
        assert!(!parquet_col_ok("postgres", "bytea", None)); // raw bytes into STRING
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
            Some(0),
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
            Some(0),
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

    /// E1. The arena path writes the same FILE, byte for byte, as 0.68.0's
    /// one-allocation-per-cell path (a `Vec<ByteArray>` per column, one
    /// `write_batch` per column) given the same row-group cuts: slicing,
    /// batching and the thaw change nothing a reader can see. RED control:
    /// WRITE_BATCH = 1000 (mini-batches misaligned) or an off-by-one start.
    /// Also: every arena thaw reused its buffer (nothing held a slice).
    #[test]
    fn arena_columns_write_the_same_file_as_one_allocation_per_cell() {
        // 140k rows in ~6 MiB groups: each text chunk spans several 1 MiB
        // data pages and its dictionary falls back mid-chunk, so a batch
        // misaligned with the writer's 1024-level mini-batches would move a
        // page cut (seen RED at WRITE_BATCH = 1000 with this size only).
        let rows = e1_rows(140_000);
        let mut enc =
            ParquetEncoder::new(e1_names(), e1_delivered(), None, RowGroup::Test(6 << 20))
                .unwrap();
        for part in e1_stream(&rows).chunks(64 << 10) {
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

        // Reference: 0.68.0's builders, written the 0.68.0 way.
        let mut want = Vec::new();
        {
            let mut w =
                SerializedFileWriter::new(&mut want, enc.schema.clone(), enc.props.clone())
                    .unwrap();
            let mut at = 0usize;
            for &n in &cuts {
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
        }
        assert_eq!(got.len(), want.len(), "file sizes differ");
        assert!(got == want, "the arena path wrote different bytes");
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
    fn pg_num(unscaled: i128, scale: u32) -> Vec<u8> {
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
