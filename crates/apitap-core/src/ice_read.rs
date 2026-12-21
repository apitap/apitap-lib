//! Streaming 256 MB-safe Apache Iceberg v1/v2 reader for `apitap.read()` and `apitap.sql()`.
//!
//! Features:
//! - Sparse HTTP `Range` GETs: fetches only the Parquet footer and the projected column chunks
//!   (coalescing nearby ranges `<= 64 KiB` up to 8 MiB per GET), downloading 0 bytes for
//!   unprojected columns.
//! - Manifest-level `lower_bounds` / `upper_bounds` and all-NULL file pruning when
//!   `ReadOptions::key_range_hint` is supplied (plus row-group statistics pruning).
//! - Exact Iceberg v2 merge-on-read delete semantics:
//!   - `EqualityDeletes`: applies to data files with `data_seq < del_seq` (strict `<`, so
//!     same-sequence upsert replacement rows in `Mode::Merge` and batched CDC windows survive).
//!   - `PositionDeletes`: applies to `(file_path, pos)` rows with `data_seq <= del_seq`.
//! - Schema evolution safety: matches columns by Iceberg Parquet `field_id` first (falling back
//!   to column name only on legacy files lacking field IDs), filling NULLs for `ADD COLUMN` /
//!   dropped-and-readded fields, and widening `Int -> Long`, `Float -> Double`, and
//!   `INT32`/`INT64`/`FIXED_LEN_BYTE_ARRAY` decimals into `Dec128`.
//! - Strict bounded memory: `BatchTx` byte gate (`<= 16 MiB` in-flight) and bounded concurrency
//!   so large tables stream cleanly inside a `0.5 vCPU / 256 MB` container.

use crate::error::{Error, Result};
use crate::read::{ArrowField, BatchTx, ReadHandle, ReadOptions, TClass, TypeOrder};
use crate::sink::iceberg::{object_key_for_uri, open_for_read, IceStorage};
use crate::wire::arrowcol::{ArrowBatch, ArrowKind, FinishedCol, KeyGate};
use bytes::{Buf, Bytes};
use foldhash::HashMap as FoldMap;
use futures::stream::{self, StreamExt};
use iceberg::spec::{
    DataContentType, DataFile, Datum, Manifest, ManifestList, NestedField, PrimitiveLiteral,
    PrimitiveType, Type as IceType,
};
use parquet::basic::{ConvertedType, LogicalType, TimeUnit};
use parquet::column::reader::ColumnReader;
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData};
use parquet::file::reader::{ChunkReader, FileReader, Length, SerializedFileReader};
use parquet::file::statistics::Statistics;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Maximum gap between adjacent column chunks to coalesce into a single HTTP Range GET.
const RANGE_COALESCE_GAP: u64 = 64 * 1024;
/// Maximum size of one coalesced HTTP Range GET buffer (protects 256 MB cages).
const RANGE_COALESCE_MAX_BYTES: u64 = 8 * 1024 * 1024;
/// Initial tail Range GET size for Parquet footer decoding.
const FOOTER_TAIL_BYTES: u64 = 128 * 1024;
/// Rows decoded per streaming batch per row group.
const DECODE_BATCH_ROWS: usize = 4096;
/// Byte gate cap for in-flight `ArrowBatch`es on `BatchTx` (`<= 16 MiB`).
const MAX_INFLIGHT_BATCH_BYTES: u64 = 16 << 20;

/// Returns `true` for `iceberg://`, `iceberg+http://`, and `iceberg+https://`.
pub(crate) fn is_iceberg_url(url: &str) -> bool {
    url.starts_with("iceberg://")
        || url.starts_with("iceberg+http://")
        || url.starts_with("iceberg+https://")
}

/// Map an Iceberg `NestedField` to apitap's `ArrowField`.
fn iceberg_field_to_arrow(field: &NestedField) -> ArrowField {
    let (kind, rewritten, tord) = match field.field_type.as_ref() {
        IceType::Primitive(p) => match p {
            PrimitiveType::Boolean => (ArrowKind::Bool, false, TypeOrder::default()),
            PrimitiveType::Int => (ArrowKind::Int32, false, TypeOrder::default()),
            PrimitiveType::Long => (ArrowKind::Int64, false, TypeOrder::default()),
            PrimitiveType::Float => (ArrowKind::Float32, false, TypeOrder::default()),
            PrimitiveType::Double => (ArrowKind::Float64, false, TypeOrder::default()),
            PrimitiveType::Decimal { precision, scale } => {
                if *precision <= 38 {
                    (
                        ArrowKind::Decimal {
                            p: *precision as u8,
                            s: *scale as i8,
                        },
                        false,
                        TypeOrder::default(),
                    )
                } else {
                    (
                        ArrowKind::Utf8,
                        true,
                        TypeOrder::new(TClass::Decimal, "decimal"),
                    )
                }
            }
            PrimitiveType::Date => (ArrowKind::Date32, false, TypeOrder::default()),
            PrimitiveType::Timestamp | PrimitiveType::TimestampNs => {
                (ArrowKind::TimestampNaive, false, TypeOrder::default())
            }
            PrimitiveType::Timestamptz | PrimitiveType::TimestamptzNs => {
                (ArrowKind::TimestampUtc, false, TypeOrder::default())
            }
            PrimitiveType::String => (ArrowKind::Utf8, false, TypeOrder::default()),
            PrimitiveType::Uuid => (ArrowKind::Utf8, true, TypeOrder::new(TClass::Byte, "uuid")),
            PrimitiveType::Time => (
                ArrowKind::Utf8,
                true,
                TypeOrder::new(TClass::ByteMinMax, "time"),
            ),
            PrimitiveType::Binary | PrimitiveType::Fixed(_) => {
                (ArrowKind::Binary, false, TypeOrder::default())
            }
        },
        _ => (
            ArrowKind::Utf8,
            true,
            TypeOrder::new(TClass::Opaque, "complex"),
        ),
    };
    ArrowField {
        name: field.name.clone(),
        kind,
        nullable: !field.required,
        rewritten,
        padded: false,
        ci: false,
        ai: false,
        locale: None,
        nulls_low: false,
        origin: None,
        tord,
    }
}

/// Probe an Iceberg table's current schema without reading manifests or Parquet files.
pub(crate) async fn schema(src_url: &str, table: &str) -> Result<Vec<ArrowField>> {
    let (_conn, loaded, _storage, _bucket) = open_for_read(src_url, table).await?;
    Ok(loaded
        .metadata
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .map(|f| iceberg_field_to_arrow(f))
        .collect())
}

/// Check whether a list of `[lo, hi]` key intervals is clustered enough that per-range
/// join passes will prune at least half of files/row-groups on average (avoiding disk spill).
pub(crate) fn spans_prune_passes(bounds: &[(i64, i64)]) -> bool {
    if bounds.len() < 2 {
        return false;
    }
    let g_min = bounds.iter().map(|b| b.0).min().unwrap_or(0);
    let g_max = bounds.iter().map(|b| b.1).max().unwrap_or(0);
    let global_span = g_max as i128 - g_min as i128 + 1;
    if global_span <= 1 {
        return false;
    }
    let total_span: i128 = bounds
        .iter()
        .map(|&(a, b)| (b as i128 - a as i128 + 1).max(1))
        .sum();
    total_span <= (global_span * bounds.len() as i128) / 2
}

/// Extract integer min/max bounds from Parquet row-group statistics for `pq_idx`.
/// Returns `None` if any non-empty, non-all-NULL row group lacks integer statistics.
fn parquet_file_int_bounds(md: &ParquetMetaData, pq_idx: usize) -> Option<(Option<i64>, Option<i64>)> {
    let mut lo: Option<i64> = None;
    let mut hi: Option<i64> = None;
    for rg in md.row_groups() {
        if rg.num_rows() == 0 {
            continue;
        }
        let stats = rg.column(pq_idx).statistics()?;
        if let Some(nc) = stats.null_count_opt() {
            if nc as i64 >= rg.num_rows() {
                continue;
            }
        }
        let (mn, mx) = match stats {
            Statistics::Int32(s) => (i64::from(*s.min_opt()?), i64::from(*s.max_opt()?)),
            Statistics::Int64(s) => (*s.min_opt()?, *s.max_opt()?),
            _ => return None,
        };
        lo = Some(lo.map_or(mn, |cur| cur.min(mn)));
        hi = Some(hi.map_or(mx, |cur| cur.max(mx)));
    }
    Some((lo, hi))
}

/// Fetch and parse all alive `DataContentType::Data` manifest entries for the current snapshot.
async fn load_alive_data_files(
    meta: &iceberg::spec::TableMetadata,
    storage: &IceStorage,
    bucket: &str,
) -> Result<Option<Vec<DataFile>>> {
    let Some(snap) = meta.current_snapshot() else {
        return Ok(None);
    };
    let list_key = object_key_for_uri(bucket, snap.manifest_list())?;
    let list_bytes = storage.get_object(&list_key).await?;
    let list = ManifestList::parse_with_version(&list_bytes, meta.format_version())
        .map_err(|e| Error::Transfer(format!("iceberg read: manifest list: {e}")))?;

    let manifest_paths: Vec<String> = list
        .entries()
        .iter()
        .map(|mf| mf.manifest_path.clone())
        .collect();
    let parsed_manifests: Vec<Manifest> = stream::iter(manifest_paths)
        .map(|mf_path| {
            let st = storage.clone();
            let bkt = bucket.to_string();
            async move {
                let key = object_key_for_uri(&bkt, &mf_path)?;
                let bytes = st.get_object(&key).await?;
                Manifest::parse_avro(&bytes).map_err(|e| {
                    Error::Transfer(format!("iceberg read: manifest '{mf_path}': {e}"))
                })
            }
        })
        .buffered(4)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>>>()?;

    let mut out = Vec::new();
    for manifest in parsed_manifests {
        for entry in manifest.entries() {
            if !entry.is_alive() {
                continue;
            }
            let df = entry.data_file();
            if df.content_type() == DataContentType::Data && df.record_count() > 0 {
                out.push(df.clone());
            }
        }
    }
    Ok(Some(out))
}

/// Resolve an integer column's `ColSpec` from an Iceberg table's current schema.
fn resolve_int_col_spec(meta: &iceberg::spec::TableMetadata, col: &str) -> Option<ColSpec> {
    let clean = col.trim().trim_matches(|c| c == '"' || c == '`');
    let f = meta
        .current_schema()
        .as_struct()
        .fields()
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(clean))?;
    let af = iceberg_field_to_arrow(f);
    if !matches!(
        af.kind,
        ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64
    ) {
        return None;
    }
    Some(ColSpec {
        field_id: f.id,
        name: f.name.clone(),
        kind: af.kind,
        is_uuid: false,
    })
}

/// Metadata-only integer `[min, max]` key range from Iceberg v2 manifest bounds
/// (0 Parquet data files fetched when manifests carry `lower_bounds`/`upper_bounds`;
/// falls back to 64 KiB Parquet footer statistics if a file lacks manifest bounds).
/// Returns:
/// - `Ok(Some((Some(lo), Some(hi))))` when bounds are known,
/// - `Ok(Some((None, None)))` when the table has 0 alive non-NULL rows,
/// - `Ok(None)` when column is non-integer or any non-empty row group lacks stats.
pub(crate) async fn key_range(
    src_url: &str,
    table: &str,
    col: &str,
) -> Result<Option<(Option<i64>, Option<i64>)>> {
    let (_conn, loaded, storage, bucket) = open_for_read(src_url, table).await?;
    let Some(col_spec) = resolve_int_col_spec(&loaded.metadata, col) else {
        return Ok(None);
    };
    let Some(data_files) = load_alive_data_files(&loaded.metadata, &storage, &bucket).await? else {
        return Ok(Some((None, None)));
    };
    let fid = col_spec.field_id;
    let mut global_min: Option<i64> = None;
    let mut global_max: Option<i64> = None;

    for df in &data_files {
        if let (Some(&vc), Some(&nc)) = (
            df.value_counts().get(&fid),
            df.null_value_counts().get(&fid),
        ) {
            if vc > 0 && nc >= vc {
                continue;
            }
        }
        if let (Some(lo_v), Some(hi_v)) = (
            df.lower_bounds().get(&fid).and_then(datum_as_i64),
            df.upper_bounds().get(&fid).and_then(datum_as_i64),
        ) {
            if lo_v <= hi_v {
                global_min = Some(global_min.map_or(lo_v, |cur| cur.min(lo_v)));
                global_max = Some(global_max.map_or(hi_v, |cur| cur.max(hi_v)));
                continue;
            }
        }
        // Fallback: fetch only the Parquet footer to inspect row-group min/max stats.
        let uri = df.file_path();
        let key = object_key_for_uri(&bucket, uri)?;
        let (md, _, _) =
            fetch_parquet_footer(&storage, &key, uri, df.file_size_in_bytes()).await?;
        let resolved = resolve_parquet_columns(&md, std::slice::from_ref(&col_spec));
        let Some(pq_idx) = resolved[0] else {
            // Pre-evolution file missing this column -> all NULL for this file.
            continue;
        };
        let Some((lo_opt, hi_opt)) = parquet_file_int_bounds(&md, pq_idx) else {
            return Ok(None);
        };
        if let (Some(lo_v), Some(hi_v)) = (lo_opt, hi_opt) {
            if lo_v <= hi_v {
                global_min = Some(global_min.map_or(lo_v, |cur| cur.min(lo_v)));
                global_max = Some(global_max.map_or(hi_v, |cur| cur.max(hi_v)));
            }
        }
    }

    Ok(Some((global_min, global_max)))
}

/// Returns `true` if multi-pass join key ranges over `col` will prune >= 50% of this
/// Iceberg probe table's files (or row groups in a single-file table), avoiding disk spill.
pub(crate) async fn probe_prunes_passes(src_url: &str, table: &str, col: &str) -> bool {
    let Ok((_conn, loaded, storage, bucket)) = open_for_read(src_url, table).await else {
        return false;
    };
    let Some(col_spec) = resolve_int_col_spec(&loaded.metadata, col) else {
        return false;
    };
    let Ok(Some(data_files)) = load_alive_data_files(&loaded.metadata, &storage, &bucket).await
    else {
        return false;
    };
    let fid = col_spec.field_id;
    let non_null_files: Vec<&DataFile> = data_files
        .iter()
        .filter(|df| {
            !matches!(
                (df.value_counts().get(&fid), df.null_value_counts().get(&fid)),
                (Some(&vc), Some(&nc)) if vc > 0 && nc >= vc
            )
        })
        .collect();

    if non_null_files.len() >= 2 {
        let mut bounds = Vec::with_capacity(non_null_files.len());
        for df in &non_null_files {
            match (
                df.lower_bounds().get(&fid).and_then(datum_as_i64),
                df.upper_bounds().get(&fid).and_then(datum_as_i64),
            ) {
                (Some(lo), Some(hi)) if lo <= hi => bounds.push((lo, hi)),
                _ => return false,
            }
        }
        return spans_prune_passes(&bounds);
    }

    if let [df] = non_null_files.as_slice() {
        let Ok(key) = object_key_for_uri(&bucket, df.file_path()) else {
            return false;
        };
        let Ok((md, _, _)) =
            fetch_parquet_footer(&storage, &key, df.file_path(), df.file_size_in_bytes()).await
        else {
            return false;
        };
        let Some(pq_idx) = resolve_parquet_columns(&md, std::slice::from_ref(&col_spec))[0] else {
            return false;
        };
        let mut rg_bounds = Vec::new();
        for rg in md.row_groups() {
            if rg.num_rows() == 0 {
                continue;
            }
            let Some(stats) = rg.column(pq_idx).statistics() else {
                return false;
            };
            if let Some(nc) = stats.null_count_opt() {
                if nc as i64 >= rg.num_rows() {
                    continue;
                }
            }
            match stats {
                Statistics::Int32(s) => match (s.min_opt(), s.max_opt()) {
                    (Some(&mn), Some(&mx)) if mn <= mx => {
                        rg_bounds.push((i64::from(mn), i64::from(mx)))
                    }
                    _ => return false,
                },
                Statistics::Int64(s) => match (s.min_opt(), s.max_opt()) {
                    (Some(&mn), Some(&mx)) if mn <= mx => rg_bounds.push((mn, mx)),
                    _ => return false,
                },
                _ => return false,
            }
        }
        return spans_prune_passes(&rg_bounds);
    }

    false
}

/// Fast row-count estimate from Iceberg snapshot summary (`total-records`) — 0 data/manifest I/O.
pub(crate) async fn row_estimate(src_url: &str, table: &str) -> Option<f64> {
    let (_conn, loaded, _storage, _bucket) = open_for_read(src_url, table).await.ok()?;
    let snap = loaded.metadata.current_snapshot()?;
    let total = snap
        .summary()
        .additional_properties
        .get("total-records")?
        .parse::<f64>()
        .ok()?;
    let eq_dels = snap
        .summary()
        .additional_properties
        .get("total-equality-deletes")
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    let pos_dels = snap
        .summary()
        .additional_properties
        .get("total-position-deletes")
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    Some((total - eq_dels - pos_dels).max(0.0))
}

#[derive(Clone, Debug)]
struct ColSpec {
    field_id: i32,
    name: String,
    kind: ArrowKind,
    is_uuid: bool,
}

#[derive(Clone)]
struct PlannedDataFile {
    uri: String,
    key: String,
    file_size: u64,
    seq: i64,
}

#[derive(Clone)]
struct PlannedEqDeleteFile {
    uri: String,
    key: String,
    file_size: u64,
    seq: i64,
    equality_ids: Vec<i32>,
}

#[derive(Clone)]
struct PlannedPosDeleteFile {
    uri: String,
    key: String,
    file_size: u64,
    seq: i64,
}

struct EqDeleteIndex {
    equality_ids: Vec<i32>,
    /// Canonical encoded key bytes -> max `del_seq` that deleted that key.
    /// A data row at `data_seq` is deleted iff `data_seq < max_del_seq`.
    max_del_seq_by_key: FoldMap<Vec<u8>, i64>,
    max_seq: i64,
}

/// Sparse in-memory Parquet `ChunkReader` holding only the fetched HTTP `Range` segments.
/// Any read outside those segments returns an error, proving 0 unprojected bytes are touched.
struct SparseChunkReader {
    file_size: u64,
    segments: Vec<(u64, Bytes)>,
}

impl SparseChunkReader {
    fn new(file_size: u64, mut segments: Vec<(u64, Bytes)>) -> Self {
        segments.sort_by_key(|(start, _)| *start);
        Self {
            file_size,
            segments,
        }
    }

    fn find_slice(&self, start: u64, len: Option<usize>) -> parquet::errors::Result<Bytes> {
        let want_end = len.map(|l| start.saturating_add(l as u64));
        for (seg_start, seg_bytes) in &self.segments {
            let seg_end = seg_start.saturating_add(seg_bytes.len() as u64);
            if start >= *seg_start && start <= seg_end {
                let rel = (start - *seg_start) as usize;
                match want_end {
                    Some(end) if end <= seg_end => {
                        let l = len.unwrap_or(0);
                        return Ok(seg_bytes.slice(rel..rel + l));
                    }
                    None if start < seg_end => {
                        return Ok(seg_bytes.slice(rel..));
                    }
                    _ => {}
                }
            }
        }
        Err(ParquetError::General(format!(
            "iceberg sparse range miss: offset={start} len={len:?} (file_size={})",
            self.file_size
        )))
    }
}

impl Length for SparseChunkReader {
    fn len(&self) -> u64 {
        self.file_size
    }
}

impl ChunkReader for SparseChunkReader {
    type T = bytes::buf::Reader<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(self.find_slice(start, None)?.reader())
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.find_slice(start, Some(length))
    }
}

/// Coalesce sorted `(offset, len)` byte ranges, skipping ranges already inside
/// `[covered_start, covered_end)`, merging gaps `<= RANGE_COALESCE_GAP`, and capping
/// each coalesced range at `RANGE_COALESCE_MAX_BYTES`.
fn coalesce_ranges(
    raw: &[(u64, u64)],
    covered_start: u64,
    covered_end: u64,
) -> Vec<(u64, u64)> {
    let mut pending: Vec<(u64, u64)> = raw
        .iter()
        .copied()
        .filter(|&(s, l)| l > 0 && !(s >= covered_start && s.saturating_add(l) <= covered_end))
        .map(|(s, l)| (s, s.saturating_add(l)))
        .collect();
    if pending.is_empty() {
        return Vec::new();
    }
    pending.sort_unstable_by_key(|&(s, _)| s);
    let mut merged: Vec<(u64, u64)> = Vec::with_capacity(pending.len());
    let (mut cur_s, mut cur_e) = pending[0];
    for (s, e) in pending.into_iter().skip(1) {
        let cand_e = cur_e.max(e);
        if s <= cur_e.saturating_add(RANGE_COALESCE_GAP)
            && cand_e.saturating_sub(cur_s) <= RANGE_COALESCE_MAX_BYTES
        {
            cur_e = cand_e;
        } else {
            merged.push((cur_s, cur_e - cur_s));
            cur_s = s;
            cur_e = e;
        }
    }
    merged.push((cur_s, cur_e - cur_s));
    merged
}

/// Extract an integer bound from an Iceberg `Datum` for manifest file pruning.
fn datum_as_i64(d: &Datum) -> Option<i64> {
    match d.literal() {
        PrimitiveLiteral::Int(v) => Some(i64::from(*v)),
        PrimitiveLiteral::Long(v) => Some(*v),
        _ => None,
    }
}

/// Check whether a manifest `DataFile` can possibly contain rows with `field_id` in `[lo, hi]`.
fn data_file_matches_key_range(df: &DataFile, field_id: i32, lo: i64, hi: i64) -> bool {
    if lo > hi {
        return false;
    }
    if let (Some(&vc), Some(&nc)) = (
        df.value_counts().get(&field_id),
        df.null_value_counts().get(&field_id),
    ) {
        if vc > 0 && nc >= vc {
            return false;
        }
    }
    if let Some(min_v) = df.lower_bounds().get(&field_id).and_then(datum_as_i64) {
        if min_v > hi {
            return false;
        }
    }
    if let Some(max_v) = df.upper_bounds().get(&field_id).and_then(datum_as_i64) {
        if max_v < lo {
            return false;
        }
    }
    true
}

/// Check whether a Parquet row group can possibly contain rows for `pq_col_idx` in `[lo, hi]`.
fn row_group_matches_key_range(rg: &RowGroupMetaData, pq_col_idx: usize, lo: i64, hi: i64) -> bool {
    let Some(stats) = rg.column(pq_col_idx).statistics() else {
        return true;
    };
    if let Some(nc) = stats.null_count_opt() {
        if rg.num_rows() > 0 && nc as i64 >= rg.num_rows() {
            return false;
        }
    }
    match stats {
        Statistics::Int32(s) => {
            if let (Some(&mn), Some(&mx)) = (s.min_opt(), s.max_opt()) {
                if i64::from(mn) > hi || i64::from(mx) < lo {
                    return false;
                }
            }
        }
        Statistics::Int64(s) => {
            if let (Some(&mn), Some(&mx)) = (s.min_opt(), s.max_opt()) {
                if mn > hi || mx < lo {
                    return false;
                }
            }
        }
        _ => {}
    }
    true
}

/// Decode a Parquet file's footer via a single tail HTTP `Range` GET (widening if footer > 128 KiB).
/// Returns `(metadata, tail_start_offset, tail_bytes)` so small files already reside in memory.
async fn fetch_parquet_footer(
    storage: &IceStorage,
    key: &str,
    uri: &str,
    file_size: u64,
) -> Result<(ParquetMetaData, u64, Bytes)> {
    if file_size < 12 {
        return Err(Error::Transfer(format!(
            "iceberg read: parquet file '{uri}' too small ({file_size} bytes)"
        )));
    }
    let tail_len = file_size.min(FOOTER_TAIL_BYTES);
    let mut tail_start = file_size - tail_len;
    let mut tail = storage.get_range(key, tail_start, tail_len).await?;
    if tail.len() < 8 || &tail[tail.len() - 4..] != b"PAR1" {
        return Err(Error::Transfer(format!(
            "iceberg read: '{uri}' is not a valid parquet file"
        )));
    }
    let flen =
        u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into().unwrap()) as u64;
    if flen + 8 > file_size {
        return Err(Error::Transfer(format!(
            "iceberg read: '{uri}' corrupt parquet footer length ({flen} > {file_size})"
        )));
    }
    if flen + 8 > tail.len() as u64 {
        let need = flen + 8;
        tail_start = file_size - need;
        tail = storage.get_range(key, tail_start, need).await?;
    }
    let meta_slice = &tail[tail.len() - 8 - flen as usize..tail.len() - 8];
    let md = ParquetMetaDataReader::decode_metadata(meta_slice)
        .map_err(|e| Error::Transfer(format!("iceberg read: '{uri}' footer decode: {e}")))?;
    Ok((md, tail_start, Bytes::from(tail)))
}

/// Map requested Iceberg columns to Parquet leaf column indices.
/// Matches by Parquet `field_id` whenever the Parquet schema carries field IDs (never falling
/// back to name in that case, so `DROP COLUMN x` + `ADD COLUMN x` with a fresh `field_id`
/// correctly yields `None` -> NULL on pre-evolution files). Falls back to case-insensitive
/// name matching only for legacy external Parquet files without field IDs.
fn resolve_parquet_columns(md: &ParquetMetaData, cols: &[ColSpec]) -> Vec<Option<usize>> {
    let descr = md.file_metadata().schema_descr();
    let ncols = descr.num_columns();
    let any_has_id = (0..ncols).any(|i| descr.column(i).self_type().get_basic_info().has_id());
    cols.iter()
        .map(|spec| {
            if any_has_id {
                (0..ncols).find(|&i| {
                    let col = descr.column(i);
                    let bi = col.self_type().get_basic_info();
                    bi.has_id() && bi.id() == spec.field_id
                })
            } else {
                (0..ncols).find(|&i| descr.column(i).name().eq_ignore_ascii_case(&spec.name))
            }
        })
        .collect()
}

/// Sign-extend a big-endian two's complement byte slice (`1..=16` bytes) into `i128`.
#[inline]
fn be_twos_complement_to_i128(bytes: &[u8]) -> Result<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return Err(Error::Transfer(format!(
            "iceberg read: unsupported decimal byte width {}",
            bytes.len()
        )));
    }
    let fill = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut buf = [fill; 16];
    buf[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(buf))
}

#[inline]
fn pow10_i128(exp: u32) -> i128 {
    let mut v = 1i128;
    for _ in 0..exp {
        v = v.saturating_mul(10);
    }
    v
}

#[inline]
fn build_validity_from_defs(defs: &[i16], max_def: i16, n: usize) -> Option<Vec<u8>> {
    if max_def == 0 || defs.is_empty() {
        return None;
    }
    let all_valid = defs.iter().take(n).all(|&d| d == max_def);
    if all_valid {
        return None;
    }
    let mut bm = vec![0u8; n.div_ceil(8)];
    for (i, &d) in defs.iter().take(n).enumerate() {
        if d == max_def {
            bm[i >> 3] |= 1u8 << (i & 7);
        }
    }
    Some(bm)
}

#[inline]
fn is_valid_bit(validity: &Option<Vec<u8>>, r: usize) -> bool {
    match validity {
        None => true,
        Some(bm) => (bm[r >> 3] >> (r & 7)) & 1 == 1,
    }
}

/// Build an all-NULL `FinishedCol` of length `nrows` for a schema-evolved (`ADD COLUMN`) field.
fn make_null_col(kind: ArrowKind, nrows: usize) -> FinishedCol {
    let validity = Some(vec![0u8; nrows.div_ceil(8)]);
    match kind {
        ArrowKind::Int16 => FinishedCol::I16 {
            validity,
            data: vec![0; nrows],
        },
        ArrowKind::Int32 | ArrowKind::Date32 => FinishedCol::I32 {
            validity,
            data: vec![0; nrows],
        },
        ArrowKind::Int64 | ArrowKind::TimestampUtc | ArrowKind::TimestampNaive => {
            FinishedCol::I64 {
                validity,
                data: vec![0; nrows],
            }
        }
        ArrowKind::Float32 => FinishedCol::F32 {
            validity,
            data: vec![0.0; nrows],
        },
        ArrowKind::Float64 => FinishedCol::F64 {
            validity,
            data: vec![0.0; nrows],
        },
        ArrowKind::Bool => FinishedCol::Bool {
            validity,
            data: vec![0u8; nrows.div_ceil(8)],
        },
        ArrowKind::Decimal { .. } => FinishedCol::Dec128 {
            validity,
            data: vec![0; nrows],
        },
        ArrowKind::Utf8 => FinishedCol::Utf8 {
            validity,
            offsets: vec![0i32; nrows + 1],
            data: Vec::new(),
        },
        ArrowKind::Binary => FinishedCol::Bin {
            validity,
            offsets: vec![0i32; nrows + 1],
            data: Vec::new(),
        },
    }
}

/// Convert Parquet timestamp physical `i64` into microseconds since Unix epoch.
#[inline]
fn scale_ts_to_micros(v: i64, logical: Option<&LogicalType>, converted: ConvertedType) -> i64 {
    match logical {
        Some(LogicalType::Timestamp {
            unit: TimeUnit::MILLIS(_),
            ..
        }) => v.saturating_mul(1_000),
        Some(LogicalType::Timestamp {
            unit: TimeUnit::NANOS(_),
            ..
        }) => v.div_euclid(1_000),
        Some(LogicalType::Timestamp {
            unit: TimeUnit::MICROS(_),
            ..
        }) => v,
        _ => match converted {
            ConvertedType::TIMESTAMP_MILLIS => v.saturating_mul(1_000),
            _ => v,
        },
    }
}

/// Convert legacy Parquet INT96 timestamp to microseconds since Unix epoch.
#[inline]
fn int96_to_micros(v: &parquet::data_type::Int96) -> i64 {
    let raw = v.data();
    let nanos = (u64::from(raw[1]) << 32) | u64::from(raw[0]);
    let julian_days = i64::from(raw[2]);
    let unix_days = julian_days - 2_440_588;
    unix_days
        .saturating_mul(86_400_000_000)
        .saturating_add((nanos / 1_000) as i64)
}

/// Decode `nrows` logical rows from one open Parquet `ColumnReader` into a `FinishedCol`.
fn read_parquet_col_batch(
    reader: &mut ColumnReader,
    col_desc: &parquet::schema::types::ColumnDescPtr,
    spec: &ColSpec,
    nrows: usize,
) -> Result<FinishedCol> {
    let max_def = col_desc.max_def_level();
    let max_rep = col_desc.max_rep_level();
    if max_rep > 0 {
        return Err(Error::Transfer(format!(
            "iceberg read: repeated/nested column '{}' is not yet supported in flat scan",
            spec.name
        )));
    }
    let mut defs: Vec<i16> = if max_def > 0 {
        Vec::with_capacity(nrows)
    } else {
        Vec::new()
    };

    macro_rules! read_typed {
        ($typed:expr, $vals:expr) => {{
            let mut got = 0usize;
            while got < nrows {
                let rem = nrows - got;
                let (rec, _vals_n, _lvl_n) = if max_def > 0 {
                    $typed.read_records(rem, Some(&mut defs), None, &mut $vals)
                } else {
                    $typed.read_records(rem, None, None, &mut $vals)
                }
                .map_err(|e| {
                    Error::Transfer(format!("iceberg read column '{}': {e}", spec.name))
                })?;
                if rec == 0 {
                    break;
                }
                got += rec;
            }
            if got != nrows {
                return Err(Error::Transfer(format!(
                    "iceberg read column '{}': short read ({got} < {nrows} rows)",
                    spec.name
                )));
            }
        }};
    }

    let logical = col_desc.logical_type();
    let converted = col_desc.converted_type();

    match (spec.kind, reader) {
        (ArrowKind::Bool, ColumnReader::BoolColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut bits = vec![0u8; nrows.div_ceil(8)];
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    if vals[vi] {
                        bits[i >> 3] |= 1u8 << (i & 7);
                    }
                    vi += 1;
                }
            }
            Ok(FinishedCol::Bool {
                validity,
                data: bits,
            })
        }
        (ArrowKind::Int16, ColumnReader::Int32ColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut out = vec![0i16; nrows];
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    out[i] = vals[vi] as i16;
                    vi += 1;
                }
            }
            Ok(FinishedCol::I16 {
                validity,
                data: out,
            })
        }
        (ArrowKind::Int32 | ArrowKind::Date32, ColumnReader::Int32ColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let out = if validity.is_none() {
                vals
            } else {
                let mut dense = vec![0i32; nrows];
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        dense[i] = vals[vi];
                        vi += 1;
                    }
                }
                dense
            };
            Ok(FinishedCol::I32 {
                validity,
                data: out,
            })
        }
        (ArrowKind::Int64, ColumnReader::Int64ColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let out = if validity.is_none() {
                vals
            } else {
                let mut dense = vec![0i64; nrows];
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        dense[i] = vals[vi];
                        vi += 1;
                    }
                }
                dense
            };
            Ok(FinishedCol::I64 {
                validity,
                data: out,
            })
        }
        // Safe Iceberg v2 widening: older file Int32 -> evolved Long (Int64)
        (ArrowKind::Int64, ColumnReader::Int32ColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut out = vec![0i64; nrows];
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    out[i] = i64::from(vals[vi]);
                    vi += 1;
                }
            }
            Ok(FinishedCol::I64 {
                validity,
                data: out,
            })
        }
        (
            ArrowKind::TimestampUtc | ArrowKind::TimestampNaive,
            ColumnReader::Int64ColumnReader(r),
        ) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut out = vec![0i64; nrows];
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    out[i] = scale_ts_to_micros(vals[vi], logical.as_ref(), converted);
                    vi += 1;
                }
            }
            Ok(FinishedCol::I64 {
                validity,
                data: out,
            })
        }
        (
            ArrowKind::TimestampUtc | ArrowKind::TimestampNaive,
            ColumnReader::Int96ColumnReader(r),
        ) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut out = vec![0i64; nrows];
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    out[i] = int96_to_micros(&vals[vi]);
                    vi += 1;
                }
            }
            Ok(FinishedCol::I64 {
                validity,
                data: out,
            })
        }
        (ArrowKind::Float32, ColumnReader::FloatColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let out = if validity.is_none() {
                vals
            } else {
                let mut dense = vec![0.0f32; nrows];
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        dense[i] = vals[vi];
                        vi += 1;
                    }
                }
                dense
            };
            Ok(FinishedCol::F32 {
                validity,
                data: out,
            })
        }
        (ArrowKind::Float64, ColumnReader::DoubleColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let out = if validity.is_none() {
                vals
            } else {
                let mut dense = vec![0.0f64; nrows];
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        dense[i] = vals[vi];
                        vi += 1;
                    }
                }
                dense
            };
            Ok(FinishedCol::F64 {
                validity,
                data: out,
            })
        }
        // Safe Iceberg v2 widening: older file Float32 -> evolved Double (Float64)
        (ArrowKind::Float64, ColumnReader::FloatColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut out = vec![0.0f64; nrows];
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    out[i] = f64::from(vals[vi]);
                    vi += 1;
                }
            }
            Ok(FinishedCol::F64 {
                validity,
                data: out,
            })
        }
        (ArrowKind::Decimal { s, .. }, reader_dec) => {
            let file_scale = match logical {
                Some(LogicalType::Decimal { scale, .. }) => scale as i8,
                _ => col_desc.type_scale() as i8,
            };
            let rescale = if s > file_scale {
                Some(pow10_i128((s - file_scale) as u32))
            } else {
                None
            };
            let mut out = vec![0i128; nrows];
            match reader_dec {
                ColumnReader::Int32ColumnReader(r) => {
                    let mut vals = Vec::with_capacity(nrows);
                    read_typed!(r, vals);
                    let validity = build_validity_from_defs(&defs, max_def, nrows);
                    let mut vi = 0usize;
                    for i in 0..nrows {
                        if max_def == 0 || defs[i] == max_def {
                            let mut v = i128::from(vals[vi]);
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            out[i] = v;
                            vi += 1;
                        }
                    }
                    Ok(FinishedCol::Dec128 {
                        validity,
                        data: out,
                    })
                }
                ColumnReader::Int64ColumnReader(r) => {
                    let mut vals = Vec::with_capacity(nrows);
                    read_typed!(r, vals);
                    let validity = build_validity_from_defs(&defs, max_def, nrows);
                    let mut vi = 0usize;
                    for i in 0..nrows {
                        if max_def == 0 || defs[i] == max_def {
                            let mut v = i128::from(vals[vi]);
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            out[i] = v;
                            vi += 1;
                        }
                    }
                    Ok(FinishedCol::Dec128 {
                        validity,
                        data: out,
                    })
                }
                ColumnReader::FixedLenByteArrayColumnReader(r) => {
                    let mut vals = Vec::with_capacity(nrows);
                    read_typed!(r, vals);
                    let validity = build_validity_from_defs(&defs, max_def, nrows);
                    let mut vi = 0usize;
                    for i in 0..nrows {
                        if max_def == 0 || defs[i] == max_def {
                            let mut v = be_twos_complement_to_i128(vals[vi].data())?;
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            out[i] = v;
                            vi += 1;
                        }
                    }
                    Ok(FinishedCol::Dec128 {
                        validity,
                        data: out,
                    })
                }
                ColumnReader::ByteArrayColumnReader(r) => {
                    let mut vals = Vec::with_capacity(nrows);
                    read_typed!(r, vals);
                    let validity = build_validity_from_defs(&defs, max_def, nrows);
                    let mut vi = 0usize;
                    for i in 0..nrows {
                        if max_def == 0 || defs[i] == max_def {
                            let mut v = be_twos_complement_to_i128(vals[vi].data())?;
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            out[i] = v;
                            vi += 1;
                        }
                    }
                    Ok(FinishedCol::Dec128 {
                        validity,
                        data: out,
                    })
                }
                _ => Err(Error::Transfer(format!(
                    "iceberg read: unsupported physical parquet type for decimal column '{}'",
                    spec.name
                ))),
            }
        }
        (ArrowKind::Utf8, ColumnReader::ByteArrayColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut offsets = Vec::with_capacity(nrows + 1);
            let mut data = Vec::new();
            offsets.push(0i32);
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    let b = vals[vi].data();
                    if spec.is_uuid && b.len() == 16 {
                        if let Ok(u) = uuid::Uuid::from_slice(b) {
                            data.extend_from_slice(u.hyphenated().to_string().as_bytes());
                        } else {
                            data.extend_from_slice(b);
                        }
                    } else {
                        data.extend_from_slice(b);
                    }
                    vi += 1;
                }
                offsets.push(i32::try_from(data.len()).map_err(|_| {
                    Error::Transfer(format!(
                        "iceberg read: column '{}' batch exceeds 2 GiB",
                        spec.name
                    ))
                })?);
            }
            Ok(FinishedCol::Utf8 {
                validity,
                offsets,
                data,
            })
        }
        (ArrowKind::Utf8, ColumnReader::FixedLenByteArrayColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut offsets = Vec::with_capacity(nrows + 1);
            let mut data = Vec::new();
            offsets.push(0i32);
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    let b = vals[vi].data();
                    if spec.is_uuid && b.len() == 16 {
                        if let Ok(u) = uuid::Uuid::from_slice(b) {
                            data.extend_from_slice(u.hyphenated().to_string().as_bytes());
                        } else {
                            data.extend_from_slice(b);
                        }
                    } else {
                        data.extend_from_slice(b);
                    }
                    vi += 1;
                }
                offsets.push(i32::try_from(data.len()).map_err(|_| {
                    Error::Transfer(format!(
                        "iceberg read: column '{}' batch exceeds 2 GiB",
                        spec.name
                    ))
                })?);
            }
            Ok(FinishedCol::Utf8 {
                validity,
                offsets,
                data,
            })
        }
        (ArrowKind::Binary, ColumnReader::ByteArrayColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut offsets = Vec::with_capacity(nrows + 1);
            let mut data = Vec::new();
            offsets.push(0i32);
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    data.extend_from_slice(vals[vi].data());
                    vi += 1;
                }
                offsets.push(i32::try_from(data.len()).map_err(|_| {
                    Error::Transfer(format!(
                        "iceberg read: column '{}' batch exceeds 2 GiB",
                        spec.name
                    ))
                })?);
            }
            Ok(FinishedCol::Bin {
                validity,
                offsets,
                data,
            })
        }
        (ArrowKind::Binary, ColumnReader::FixedLenByteArrayColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut offsets = Vec::with_capacity(nrows + 1);
            let mut data = Vec::new();
            offsets.push(0i32);
            let mut vi = 0usize;
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    data.extend_from_slice(vals[vi].data());
                    vi += 1;
                }
                offsets.push(i32::try_from(data.len()).map_err(|_| {
                    Error::Transfer(format!(
                        "iceberg read: column '{}' batch exceeds 2 GiB",
                        spec.name
                    ))
                })?);
            }
            Ok(FinishedCol::Bin {
                validity,
                offsets,
                data,
            })
        }
        (other_kind, _) => Err(Error::Transfer(format!(
            "iceberg read: parquet physical type mismatch for column '{}' ({other_kind:?})",
            spec.name
        ))),
    }
}

/// Encode one column's value at row `r` into canonical equality-delete key bytes.
fn encode_eq_key_col(col: &FinishedCol, r: usize, out: &mut Vec<u8>) {
    match col {
        FinishedCol::I16 { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(1);
                out.extend_from_slice(&i64::from(data[r]).to_le_bytes());
            }
        }
        FinishedCol::I32 { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(1);
                out.extend_from_slice(&i64::from(data[r]).to_le_bytes());
            }
        }
        FinishedCol::I64 { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(1);
                out.extend_from_slice(&data[r].to_le_bytes());
            }
        }
        FinishedCol::Bool { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(2);
                out.push((data[r >> 3] >> (r & 7)) & 1);
            }
        }
        FinishedCol::Dec128 { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(3);
                out.extend_from_slice(&data[r].to_le_bytes());
            }
        }
        FinishedCol::F32 { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(4);
                out.extend_from_slice(&f64::from(data[r]).to_bits().to_le_bytes());
            }
        }
        FinishedCol::F64 { validity, data } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                out.push(4);
                out.extend_from_slice(&data[r].to_bits().to_le_bytes());
            }
        }
        FinishedCol::Utf8 {
            validity,
            offsets,
            data,
        }
        | FinishedCol::Bin {
            validity,
            offsets,
            data,
        } => {
            if !is_valid_bit(validity, r) {
                out.push(0);
            } else {
                let s = &data[offsets[r] as usize..offsets[r + 1] as usize];
                out.push(5);
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s);
            }
        }
    }
}

/// Extract an integer key value for `KeyGate` testing.
#[inline]
fn col_i64_at(col: &FinishedCol, r: usize) -> Option<i64> {
    match col {
        FinishedCol::I16 { validity, data } => {
            is_valid_bit(validity, r).then(|| i64::from(data[r]))
        }
        FinishedCol::I32 { validity, data } => {
            is_valid_bit(validity, r).then(|| i64::from(data[r]))
        }
        FinishedCol::I64 { validity, data } => is_valid_bit(validity, r).then(|| data[r]),
        _ => None,
    }
}

/// Compact a `FinishedCol` keeping only the row indices in `kept`.
fn take_rows_col(col: &FinishedCol, kept: &[usize]) -> FinishedCol {
    let n = kept.len();
    let take_validity = |src: &Option<Vec<u8>>| -> Option<Vec<u8>> {
        let bm = src.as_ref()?;
        let mut out = vec![0u8; n.div_ceil(8)];
        let mut all_valid = true;
        for (dst_i, &src_i) in kept.iter().enumerate() {
            if (bm[src_i >> 3] >> (src_i & 7)) & 1 == 1 {
                out[dst_i >> 3] |= 1u8 << (dst_i & 7);
            } else {
                all_valid = false;
            }
        }
        if all_valid {
            None
        } else {
            Some(out)
        }
    };
    match col {
        FinishedCol::I16 { validity, data } => FinishedCol::I16 {
            validity: take_validity(validity),
            data: kept.iter().map(|&i| data[i]).collect(),
        },
        FinishedCol::I32 { validity, data } => FinishedCol::I32 {
            validity: take_validity(validity),
            data: kept.iter().map(|&i| data[i]).collect(),
        },
        FinishedCol::I64 { validity, data } => FinishedCol::I64 {
            validity: take_validity(validity),
            data: kept.iter().map(|&i| data[i]).collect(),
        },
        FinishedCol::F32 { validity, data } => FinishedCol::F32 {
            validity: take_validity(validity),
            data: kept.iter().map(|&i| data[i]).collect(),
        },
        FinishedCol::F64 { validity, data } => FinishedCol::F64 {
            validity: take_validity(validity),
            data: kept.iter().map(|&i| data[i]).collect(),
        },
        FinishedCol::Dec128 { validity, data } => FinishedCol::Dec128 {
            validity: take_validity(validity),
            data: kept.iter().map(|&i| data[i]).collect(),
        },
        FinishedCol::Bool { validity, data } => {
            let mut bits = vec![0u8; n.div_ceil(8)];
            for (dst_i, &src_i) in kept.iter().enumerate() {
                if (data[src_i >> 3] >> (src_i & 7)) & 1 == 1 {
                    bits[dst_i >> 3] |= 1u8 << (dst_i & 7);
                }
            }
            FinishedCol::Bool {
                validity: take_validity(validity),
                data: bits,
            }
        }
        FinishedCol::Utf8 {
            validity,
            offsets,
            data,
        } => {
            let mut out_off = Vec::with_capacity(n + 1);
            let mut out_data = Vec::new();
            out_off.push(0i32);
            for &src_i in kept {
                let s = &data[offsets[src_i] as usize..offsets[src_i + 1] as usize];
                out_data.extend_from_slice(s);
                out_off.push(out_data.len() as i32);
            }
            FinishedCol::Utf8 {
                validity: take_validity(validity),
                offsets: out_off,
                data: out_data,
            }
        }
        FinishedCol::Bin {
            validity,
            offsets,
            data,
        } => {
            let mut out_off = Vec::with_capacity(n + 1);
            let mut out_data = Vec::new();
            out_off.push(0i32);
            for &src_i in kept {
                let s = &data[offsets[src_i] as usize..offsets[src_i + 1] as usize];
                out_data.extend_from_slice(s);
                out_off.push(out_data.len() as i32);
            }
            FinishedCol::Bin {
                validity: take_validity(validity),
                offsets: out_off,
                data: out_data,
            }
        }
    }
}

/// Read all requested columns of a Parquet file via sparse HTTP `Range` GETs,
/// invoking `on_batch(file_row_offset, batch_rows, cols)` for every decoded batch.
async fn read_parquet_sparse_with<F, Fut, M>(
    file_size: u64,
    md: &ParquetMetaData,
    tail_start: u64,
    tail_bytes: Bytes,
    cols: &[ColSpec],
    rg_key_filter: Option<(i32, i64, i64)>,
    mut fetch_range: F,
    mut on_batch: M,
) -> Result<()>
where
    F: FnMut(u64, u64) -> Fut,
    Fut: std::future::Future<Output = Result<Bytes>>,
    M: FnMut(i64, usize, Vec<FinishedCol>) -> Result<bool>,
{
    let resolved = resolve_parquet_columns(md, cols);
    let descr = md.file_metadata().schema_descr();
    let rg_filter_pq_idx = rg_key_filter.and_then(|(fid, _, _)| {
        let any_has_id =
            (0..descr.num_columns()).any(|i| descr.column(i).self_type().get_basic_info().has_id());
        if any_has_id {
            (0..descr.num_columns()).find(|&i| {
                let col = descr.column(i);
                let bi = col.self_type().get_basic_info();
                bi.has_id() && bi.id() == fid
            })
        } else {
            cols.iter()
                .find(|c| c.field_id == fid)
                .and_then(|spec| {
                    (0..descr.num_columns())
                        .find(|&i| descr.column(i).name().eq_ignore_ascii_case(&spec.name))
                })
        }
    });

    let mut file_row_offset: i64 = 0;
    for (rg_idx, rg) in md.row_groups().iter().enumerate() {
        let rg_rows = rg.num_rows() as usize;
        if rg_rows == 0 {
            continue;
        }
        if let (Some(pq_idx), Some((_, lo, hi))) = (rg_filter_pq_idx, rg_key_filter) {
            if !row_group_matches_key_range(rg, pq_idx, lo, hi) {
                file_row_offset += rg_rows as i64;
                continue;
            }
        }

        // Collect ONLY byte ranges of columns present in this file and needed by this scan.
        let mut needed_ranges: Vec<(u64, u64)> = Vec::new();
        for &pq_opt in &resolved {
            if let Some(pq_idx) = pq_opt {
                let (off, len) = rg.column(pq_idx).byte_range();
                needed_ranges.push((off, len));
            }
        }
        let coalesced = coalesce_ranges(&needed_ranges, tail_start, file_size);
        let mut segments = Vec::with_capacity(coalesced.len() + 1);
        segments.push((tail_start, tail_bytes.clone()));
        for (start, len) in coalesced {
            let chunk = fetch_range(start, len).await?;
            segments.push((start, chunk));
        }

        let sparse_reader = SparseChunkReader::new(file_size, segments);
        let file_reader = SerializedFileReader::new(sparse_reader).map_err(|e| {
            Error::Transfer(format!("iceberg read: open parquet reader: {e}"))
        })?;
        let rg_reader = file_reader.get_row_group(rg_idx).map_err(|e| {
            Error::Transfer(format!("iceberg read: open parquet row group {rg_idx}: {e}"))
        })?;

        let mut col_readers: Vec<Option<ColumnReader>> = Vec::with_capacity(cols.len());
        for &pq_opt in &resolved {
            match pq_opt {
                Some(pq_idx) => {
                    let cr = rg_reader.get_column_reader(pq_idx).map_err(|e| {
                        Error::Transfer(format!("iceberg read: column reader {pq_idx}: {e}"))
                    })?;
                    col_readers.push(Some(cr));
                }
                None => col_readers.push(None),
            }
        }

        let mut done_in_rg = 0usize;
        while done_in_rg < rg_rows {
            let take = (rg_rows - done_in_rg).min(DECODE_BATCH_ROWS);
            let mut batch_cols = Vec::with_capacity(cols.len());
            for (ci, spec) in cols.iter().enumerate() {
                match (&mut col_readers[ci], resolved[ci]) {
                    (Some(cr), Some(pq_idx)) => {
                        let col_desc = descr.column(pq_idx);
                        batch_cols.push(read_parquet_col_batch(cr, &col_desc, spec, take)?);
                    }
                    _ => {
                        batch_cols.push(make_null_col(spec.kind, take));
                    }
                }
            }
            let keep_going = on_batch(file_row_offset + done_in_rg as i64, take, batch_cols)?;
            done_in_rg += take;
            if !keep_going {
                return Ok(());
            }
        }
        file_row_offset += rg_rows as i64;
    }
    Ok(())
}

/// Load all applicable Iceberg v2 `EqualityDeletes` files (`del_seq > min_data_seq`) into
/// per-`equality_ids` hash maps mapping `encoded_key -> max_del_seq`.
async fn load_equality_deletes(
    storage: &IceStorage,
    eq_files: &[PlannedEqDeleteFile],
    schema_by_id: &HashMap<i32, ColSpec>,
    min_data_seq: i64,
) -> Result<Vec<EqDeleteIndex>> {
    let mut by_ids: HashMap<Vec<i32>, EqDeleteIndex> = HashMap::new();
    for f in eq_files {
        if f.seq <= min_data_seq || f.equality_ids.is_empty() {
            continue;
        }
        let mut col_specs = Vec::with_capacity(f.equality_ids.len());
        for &fid in &f.equality_ids {
            let spec = schema_by_id.get(&fid).ok_or_else(|| {
                Error::Transfer(format!(
                    "iceberg read: equality-delete file '{}' references unknown field_id {fid}",
                    f.uri
                ))
            })?;
            col_specs.push(spec.clone());
        }
        let (md, tail_start, tail_bytes) =
            fetch_parquet_footer(storage, &f.key, &f.uri, f.file_size).await?;
        let entry = by_ids
            .entry(f.equality_ids.clone())
            .or_insert_with(|| EqDeleteIndex {
                equality_ids: f.equality_ids.clone(),
                max_del_seq_by_key: FoldMap::default(),
                max_seq: f.seq,
            });
        entry.max_seq = entry.max_seq.max(f.seq);
        let del_seq = f.seq;
        let key_str = f.key.clone();
        let mut kbuf = Vec::with_capacity(32);
        read_parquet_sparse_with(
            f.file_size,
            &md,
            tail_start,
            tail_bytes,
            &col_specs,
            None,
            |start, len| {
                let st = storage.clone();
                let k = key_str.clone();
                async move { Ok(Bytes::from(st.get_range(&k, start, len).await?)) }
            },
            |_row_off, nrows, cols| {
                for r in 0..nrows {
                    kbuf.clear();
                    for c in &cols {
                        encode_eq_key_col(c, r, &mut kbuf);
                    }
                    if let Some(prev) = entry.max_del_seq_by_key.get_mut(&kbuf) {
                        if del_seq > *prev {
                            *prev = del_seq;
                        }
                    } else {
                        entry.max_del_seq_by_key.insert(kbuf.clone(), del_seq);
                    }
                }
                Ok(true)
            },
        )
        .await?;
    }
    Ok(by_ids.into_values().collect())
}

/// Load all applicable Iceberg v2 `PositionDeletes` files (`del_seq >= min_data_seq`) into
/// `target_file_uri -> (row_pos -> max_del_seq)`.
async fn load_position_deletes(
    storage: &IceStorage,
    pos_files: &[PlannedPosDeleteFile],
    surviving_uris: &FoldMap<String, i64>,
    min_data_seq: i64,
) -> Result<FoldMap<String, FoldMap<i64, i64>>> {
    let mut out: FoldMap<String, FoldMap<i64, i64>> = FoldMap::default();
    let specs = vec![
        ColSpec {
            field_id: 2147483546,
            name: "file_path".to_string(),
            kind: ArrowKind::Utf8,
            is_uuid: false,
        },
        ColSpec {
            field_id: 2147483545,
            name: "pos".to_string(),
            kind: ArrowKind::Int64,
            is_uuid: false,
        },
    ];
    for f in pos_files {
        if f.seq < min_data_seq {
            continue;
        }
        let (md, tail_start, tail_bytes) =
            fetch_parquet_footer(storage, &f.key, &f.uri, f.file_size).await?;
        let del_seq = f.seq;
        let key_str = f.key.clone();
        read_parquet_sparse_with(
            f.file_size,
            &md,
            tail_start,
            tail_bytes,
            &specs,
            None,
            |start, len| {
                let st = storage.clone();
                let k = key_str.clone();
                async move { Ok(Bytes::from(st.get_range(&k, start, len).await?)) }
            },
            |_row_off, nrows, cols| {
                if let (
                    FinishedCol::Utf8 {
                        validity: v_path,
                        offsets,
                        data,
                    },
                    FinishedCol::I64 {
                        validity: v_pos,
                        data: positions,
                    },
                ) = (&cols[0], &cols[1])
                {
                    for r in 0..nrows {
                        if !is_valid_bit(v_path, r) || !is_valid_bit(v_pos, r) {
                            continue;
                        }
                        let path_bytes = &data[offsets[r] as usize..offsets[r + 1] as usize];
                        let Ok(path_str) = std::str::from_utf8(path_bytes) else {
                            continue;
                        };
                        let Some(&data_seq) = surviving_uris.get(path_str) else {
                            continue;
                        };
                        if data_seq <= del_seq {
                            let pos_map = out.entry(path_str.to_string()).or_default();
                            pos_map
                                .entry(positions[r])
                                .and_modify(|s| *s = (*s).max(del_seq))
                                .or_insert(del_seq);
                        }
                    }
                }
                Ok(true)
            },
        )
        .await?;
    }
    Ok(out)
}

/// Filter one decoded batch against `PositionDeletes` (`data_seq <= del_seq`),
/// `EqualityDeletes` (`data_seq < del_seq`), `KeyGate`s, and optional exact `[lo, hi]`
/// `key_range_col`, returning ONLY the first `num_projected` columns compacted to the
/// surviving rows.
#[allow(clippy::too_many_arguments)]
fn filter_and_project_batch(
    file_row_offset: i64,
    nrows: usize,
    all_cols: Vec<FinishedCol>,
    num_projected: usize,
    data_seq: i64,
    pos_del_map: Option<&FoldMap<i64, i64>>,
    eq_indices: &[(&EqDeleteIndex, Vec<usize>)],
    gates: &[Arc<KeyGate>],
    key_range_col: Option<(usize, i64, i64)>,
    kbuf: &mut Vec<u8>,
) -> Option<ArrowBatch> {
    if nrows == 0 {
        return None;
    }
    let has_pos = pos_del_map.is_some_and(|m| !m.is_empty());
    let has_eq = !eq_indices.is_empty();
    let has_gates = !gates.is_empty();

    if !has_pos && !has_eq && !has_gates {
        let all_in_range = match key_range_col {
            None => true,
            Some((kpos, lo, hi)) => (0..nrows)
                .all(|r| matches!(col_i64_at(&all_cols[kpos], r), Some(k) if k >= lo && k <= hi)),
        };
        if all_in_range {
            let mut proj = all_cols;
            proj.truncate(num_projected);
            return Some(ArrowBatch {
                rows: nrows,
                cols: proj,
            });
        }
    }

    let mut kept = Vec::with_capacity(nrows);
    'row: for r in 0..nrows {
        if let Some((kpos, lo, hi)) = key_range_col {
            match col_i64_at(&all_cols[kpos], r) {
                Some(k) if k >= lo && k <= hi => {}
                _ => continue 'row,
            }
        }
        if let Some(pm) = pos_del_map {
            let pos = file_row_offset + r as i64;
            if pm.get(&pos).is_some_and(|&del_seq| data_seq <= del_seq) {
                continue 'row;
            }
        }
        for (eq_idx, col_positions) in eq_indices {
            kbuf.clear();
            for &cp in col_positions {
                encode_eq_key_col(&all_cols[cp], r, kbuf);
            }
            if eq_idx
                .max_del_seq_by_key
                .get(kbuf)
                .is_some_and(|&del_seq| data_seq < del_seq)
            {
                continue 'row;
            }
        }
        for g in gates {
            if g.col < num_projected {
                match col_i64_at(&all_cols[g.col], r) {
                    Some(k) if g.has(k) => {}
                    _ => continue 'row,
                }
            }
        }
        kept.push(r);
    }

    if kept.is_empty() {
        return None;
    }
    if kept.len() == nrows {
        let mut proj = all_cols;
        proj.truncate(num_projected);
        return Some(ArrowBatch {
            rows: nrows,
            cols: proj,
        });
    }
    let proj_cols = all_cols[..num_projected]
        .iter()
        .map(|c| take_rows_col(c, &kept))
        .collect();
    Some(ArrowBatch {
        rows: kept.len(),
        cols: proj_cols,
    })
}

/// Start a streaming, bounded-memory Iceberg scan returning a `ReadHandle`.
pub(crate) async fn start(
    src_url: &str,
    table: &str,
    opts: &ReadOptions,
    planned: Option<crate::read_impl::ReadPlanned>,
) -> Result<ReadHandle> {
    if opts.where_sql.is_some() {
        return Err(Error::InvalidInput(
            "read: where= SQL predicate pushdown is not supported on iceberg:// directly — \
             use apitap.sql() or filter the returned Arrow/Polars stream"
                .into(),
        ));
    }

    let (_conn, loaded, storage, bucket) = open_for_read(src_url, table).await?;
    let ice_schema = loaded.metadata.current_schema();
    let all_fields = ice_schema.as_struct().fields();

    let mut all_specs_by_id: HashMap<i32, ColSpec> = HashMap::with_capacity(all_fields.len());
    let mut all_arrow_by_id: HashMap<i32, ArrowField> = HashMap::with_capacity(all_fields.len());
    let mut ordered_all: Vec<(ColSpec, ArrowField)> = Vec::with_capacity(all_fields.len());
    for f in all_fields {
        let af = iceberg_field_to_arrow(f);
        let is_uuid = matches!(f.field_type.as_ref(), IceType::Primitive(PrimitiveType::Uuid));
        let spec = ColSpec {
            field_id: f.id,
            name: f.name.clone(),
            kind: af.kind,
            is_uuid,
        };
        all_specs_by_id.insert(f.id, spec.clone());
        all_arrow_by_id.insert(f.id, af.clone());
        ordered_all.push((spec, af));
    }
    // Also index historical schemas so equality-delete files referencing dropped/evolved
    // field IDs still resolve cleanly.
    for hist in loaded.metadata.schemas_iter() {
        for f in hist.as_struct().fields() {
            all_specs_by_id.entry(f.id).or_insert_with(|| {
                let af = iceberg_field_to_arrow(f);
                ColSpec {
                    field_id: f.id,
                    name: f.name.clone(),
                    kind: af.kind,
                    is_uuid: matches!(
                        f.field_type.as_ref(),
                        IceType::Primitive(PrimitiveType::Uuid)
                    ),
                }
            });
        }
    }

    let (projected_specs, out_schema): (Vec<ColSpec>, Vec<ArrowField>) = match &opts.columns {
        Some(want_cols) => {
            let mut specs = Vec::with_capacity(want_cols.len());
            let mut fields = Vec::with_capacity(want_cols.len());
            for want in want_cols {
                let (spec, af) = ordered_all
                    .iter()
                    .find(|(s, _)| s.name == *want)
                    .or_else(|| {
                        ordered_all
                            .iter()
                            .find(|(s, _)| s.name.eq_ignore_ascii_case(want))
                    })
                    .ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "iceberg read: column '{want}' not found in table '{table}'"
                        ))
                    })?;
                specs.push(spec.clone());
                fields.push(af.clone());
            }
            (specs, fields)
        }
        None => ordered_all.into_iter().unzip(),
    };

    // Resolve optional integer range hint for manifest, row-group, and exact row-level pruning.
    let key_range_fid: Option<(i32, i64, i64)> = opts.key_range_hint.as_ref().and_then(|(col, lo, hi)| {
        let clean = col.trim().trim_matches(|c| c == '"' || c == '`');
        all_fields
            .iter()
            .find(|f| {
                f.name.eq_ignore_ascii_case(clean)
                    && matches!(
                        iceberg_field_to_arrow(f).kind,
                        ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64
                    )
            })
            .map(|f| (f.id, *lo, *hi))
    });

    // Bounded worker concurrency & byte-gated BatchTx (<= 16 MiB in-flight).
    let low_mem = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let default_pipes = if low_mem { 1 } else { 2 };
    let pipes = opts
        .parallel
        .unwrap_or(default_pipes)
        .clamp(1, if low_mem { 2 } else { 4 });
    let gate_bytes = crate::pipeline::mem_limit_bytes()
        .map(|m| (m / 16).clamp(4 << 20, MAX_INFLIGHT_BATCH_BYTES))
        .unwrap_or(MAX_INFLIGHT_BATCH_BYTES);

    let (tx_raw, rx) = mpsc::channel::<Result<ArrowBatch>>(pipes * 2 + 2);
    let tx = BatchTx::new(tx_raw, Some(gate_bytes));
    let gate = tx.gate();
    let completed = Arc::new(AtomicBool::new(false));
    let completed_bg = Arc::clone(&completed);

    let gates = opts.gates.clone();
    let meta = loaded.metadata;
    let supervisor = tokio::spawn(async move {
        let run_res: Result<()> = async {
            let Some(snap) = meta.current_snapshot() else {
                return Ok(());
            };
            let list_key = object_key_for_uri(&bucket, snap.manifest_list())?;
            let list_bytes = storage.get_object(&list_key).await?;
            let list = ManifestList::parse_with_version(&list_bytes, meta.format_version())
                .map_err(|e| Error::Transfer(format!("iceberg read: manifest list: {e}")))?;

            // Fetch manifests with bounded concurrency (<= 4).
            let manifest_entries: Vec<(i64, String)> = list
                .entries()
                .iter()
                .map(|mf| (mf.sequence_number, mf.manifest_path.clone()))
                .collect();
            let parsed_manifests: Vec<(i64, Manifest)> = stream::iter(manifest_entries)
                .map(|(mf_seq, mf_path)| {
                    let st = storage.clone();
                    let bkt = bucket.clone();
                    async move {
                        let key = object_key_for_uri(&bkt, &mf_path)?;
                        let bytes = st.get_object(&key).await?;
                        let m = Manifest::parse_avro(&bytes).map_err(|e| {
                            Error::Transfer(format!("iceberg read: manifest '{mf_path}': {e}"))
                        })?;
                        Ok::<(i64, Manifest), Error>((mf_seq, m))
                    }
                })
                .buffered(4)
                .collect::<Vec<_>>()
                .await
                .into_iter()
                .collect::<Result<Vec<_>>>()?;

            let mut data_files = Vec::new();
            let mut eq_delete_files = Vec::new();
            let mut pos_delete_files = Vec::new();

            for (mf_seq, manifest) in parsed_manifests {
                for entry in manifest.entries() {
                    if !entry.is_alive() {
                        continue;
                    }
                    let seq = entry.sequence_number().unwrap_or(mf_seq);
                    let df = entry.data_file();
                    let uri = df.file_path().to_string();
                    let key = object_key_for_uri(&bucket, &uri)?;
                    let file_size = df.file_size_in_bytes();
                    match df.content_type() {
                        DataContentType::Data => {
                            if let Some((fid, lo, hi)) = key_range_fid {
                                if !data_file_matches_key_range(df, fid, lo, hi) {
                                    continue;
                                }
                            }
                            data_files.push(PlannedDataFile {
                                uri,
                                key,
                                file_size,
                                seq,
                            });
                        }
                        DataContentType::EqualityDeletes => {
                            let eq_ids = df.equality_ids().map(|s| s.to_vec()).unwrap_or_default();
                            eq_delete_files.push(PlannedEqDeleteFile {
                                uri,
                                key,
                                file_size,
                                seq,
                                equality_ids: eq_ids,
                            });
                        }
                        DataContentType::PositionDeletes => {
                            pos_delete_files.push(PlannedPosDeleteFile {
                                uri,
                                key,
                                file_size,
                                seq,
                            });
                        }
                    }
                }
            }

            if data_files.is_empty() {
                return Ok(());
            }

            let min_data_seq = data_files.iter().map(|f| f.seq).min().unwrap_or(0);
            let mut surviving_uris: FoldMap<String, i64> = FoldMap::default();
            for df in &data_files {
                surviving_uris.insert(df.uri.clone(), df.seq);
            }

            let eq_indices = Arc::new(
                load_equality_deletes(&storage, &eq_delete_files, &all_specs_by_id, min_data_seq)
                    .await?,
            );
            let pos_deletes = Arc::new(
                load_position_deletes(&storage, &pos_delete_files, &surviving_uris, min_data_seq)
                    .await?,
            );

            let projected_specs = Arc::new(projected_specs);
            let all_specs_by_id = Arc::new(all_specs_by_id);
            let gates = Arc::new(gates);

            // Stream data files with bounded concurrency (`pipes`), pushing filtered batches to `tx`.
            let results: Vec<Result<()>> = stream::iter(data_files)
                .map(|df| {
                    let st = storage.clone();
                    let tx = tx.clone();
                    let proj = Arc::clone(&projected_specs);
                    let specs_map = Arc::clone(&all_specs_by_id);
                    let eqs = Arc::clone(&eq_indices);
                    let pds = Arc::clone(&pos_deletes);
                    let gs = Arc::clone(&gates);
                    async move {
                        let (md, tail_start, tail_bytes) =
                            fetch_parquet_footer(&st, &df.key, &df.uri, df.file_size).await?;

                        // Assemble file column list: projected columns first, followed by any
                        // extra equality-delete key columns required when `eq.max_seq > df.seq`.
                        let mut file_cols: Vec<ColSpec> = (*proj).clone();
                        let num_proj = file_cols.len();
                        let mut applicable_eq: Vec<(&EqDeleteIndex, Vec<usize>)> = Vec::new();
                        for eq in eqs.iter() {
                            if eq.max_seq <= df.seq {
                                continue;
                            }
                            let mut positions = Vec::with_capacity(eq.equality_ids.len());
                            for &fid in &eq.equality_ids {
                                if let Some(pos) = file_cols.iter().position(|c| c.field_id == fid) {
                                    positions.push(pos);
                                } else {
                                    let spec = specs_map.get(&fid).ok_or_else(|| {
                                        Error::Transfer(format!(
                                            "iceberg read: missing equality field_id {fid}"
                                        ))
                                    })?;
                                    let pos = file_cols.len();
                                    file_cols.push(spec.clone());
                                    positions.push(pos);
                                }
                            }
                            applicable_eq.push((eq, positions));
                        }

                        let mut key_range_col: Option<(usize, i64, i64)> = None;
                        if let Some((fid, lo, hi)) = key_range_fid {
                            if let Some(pos) = file_cols.iter().position(|c| c.field_id == fid) {
                                key_range_col = Some((pos, lo, hi));
                            } else if let Some(spec) = specs_map.get(&fid) {
                                let pos = file_cols.len();
                                file_cols.push(spec.clone());
                                key_range_col = Some((pos, lo, hi));
                            }
                        }

                        let pos_del_for_file = pds.get(&df.uri);
                        let mut kbuf = Vec::with_capacity(32);
                        let mut batches_to_send: Vec<ArrowBatch> = Vec::new();
                        let key_str = df.key.clone();

                        // Decode row groups and push filtered batches through the byte-gated channel.
                        // Because `on_batch` is sync, we accumulate at most 1 batch per row-group step
                        // by streaming row group by row group below.
                        let resolved = resolve_parquet_columns(&md, &file_cols);
                        let descr = md.file_metadata().schema_descr();
                        let rg_filter_pq_idx = key_range_col.and_then(|(pos, _, _)| resolved[pos]);

                        let mut file_row_offset: i64 = 0;
                        for (rg_idx, rg) in md.row_groups().iter().enumerate() {
                            let rg_rows = rg.num_rows() as usize;
                            if rg_rows == 0 {
                                continue;
                            }
                            if let (Some(pq_idx), Some((_, lo, hi))) =
                                (rg_filter_pq_idx, key_range_fid)
                            {
                                if !row_group_matches_key_range(rg, pq_idx, lo, hi) {
                                    file_row_offset += rg_rows as i64;
                                    continue;
                                }
                            }

                            let mut needed_ranges: Vec<(u64, u64)> = Vec::new();
                            for &pq_opt in &resolved {
                                if let Some(pq_idx) = pq_opt {
                                    let (off, len) = rg.column(pq_idx).byte_range();
                                    needed_ranges.push((off, len));
                                }
                            }
                            let coalesced =
                                coalesce_ranges(&needed_ranges, tail_start, df.file_size);
                            let mut segments = Vec::with_capacity(coalesced.len() + 1);
                            segments.push((tail_start, tail_bytes.clone()));
                            for (start, len) in coalesced {
                                let chunk = st.get_range(&key_str, start, len).await?;
                                segments.push((start, Bytes::from(chunk)));
                            }

                            let sparse_reader = SparseChunkReader::new(df.file_size, segments);
                            let file_reader =
                                SerializedFileReader::new(sparse_reader).map_err(|e| {
                                    Error::Transfer(format!(
                                        "iceberg read: open parquet reader: {e}"
                                    ))
                                })?;
                            let rg_reader =
                                file_reader.get_row_group(rg_idx).map_err(|e| {
                                    Error::Transfer(format!(
                                        "iceberg read: open parquet row group {rg_idx}: {e}"
                                    ))
                                })?;

                            let mut col_readers: Vec<Option<ColumnReader>> =
                                Vec::with_capacity(file_cols.len());
                            for &pq_opt in &resolved {
                                match pq_opt {
                                    Some(pq_idx) => {
                                        let cr =
                                            rg_reader.get_column_reader(pq_idx).map_err(|e| {
                                                Error::Transfer(format!(
                                                    "iceberg read: column reader {pq_idx}: {e}"
                                                ))
                                            })?;
                                        col_readers.push(Some(cr));
                                    }
                                    None => col_readers.push(None),
                                }
                            }

                            let mut done_in_rg = 0usize;
                            while done_in_rg < rg_rows {
                                let take = (rg_rows - done_in_rg).min(DECODE_BATCH_ROWS);
                                let mut decoded = Vec::with_capacity(file_cols.len());
                                for (ci, spec) in file_cols.iter().enumerate() {
                                    match (&mut col_readers[ci], resolved[ci]) {
                                        (Some(cr), Some(pq_idx)) => {
                                            let col_desc = descr.column(pq_idx);
                                            decoded.push(read_parquet_col_batch(
                                                cr, &col_desc, spec, take,
                                            )?);
                                        }
                                        _ => decoded.push(make_null_col(spec.kind, take)),
                                    }
                                }
                                if let Some(batch) = filter_and_project_batch(
                                    file_row_offset + done_in_rg as i64,
                                    take,
                                    decoded,
                                    num_proj,
                                    df.seq,
                                    pos_del_for_file,
                                    &applicable_eq,
                                    &gs,
                                    key_range_col,
                                    &mut kbuf,
                                ) {
                                    batches_to_send.push(batch);
                                }
                                done_in_rg += take;
                                for b in batches_to_send.drain(..) {
                                    if tx.send(Ok(b)).await.is_err() {
                                        return Ok(());
                                    }
                                }
                            }
                            file_row_offset += rg_rows as i64;
                        }
                        Ok(())
                    }
                })
                .buffer_unordered(pipes)
                .collect()
                .await;

            for r in results {
                r?;
            }
            Ok(())
        }
        .await;

        match run_res {
            Ok(()) => {
                completed_bg.store(true, Ordering::Release);
            }
            Err(e) => {
                let _ = tx.send(Err(e)).await;
            }
        }
    });

    Ok(ReadHandle::new(out_schema, rx, supervisor, completed)
        .with_pipes(pipes)
        .with_gate(gate)
        .with_planned(planned))
}

#[cfg(test)]
mod tests {
    use super::*;
    use iceberg::spec::{DataFileBuilder, DataFileFormat, Struct};
    use parquet::basic::{Compression, Type as PhysicalType};
    use parquet::data_type::{ByteArray, FixedLenByteArray};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type as PqType;
    use std::sync::atomic::AtomicU64;

    /// Build a realistic 15-column Parquet file in memory with Parquet field IDs 1..=15
    /// where columns 4..=15 carry heavy strings (so sparse projection proves 0 bytes read for them).
    fn build_15col_parquet_with_field_ids(nrows: usize) -> Vec<u8> {
        let mut fields: Vec<Arc<PqType>> = vec![
            Arc::new(
                PqType::primitive_type_builder("id", PhysicalType::INT32)
                    .with_id(Some(1))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                PqType::primitive_type_builder("amount", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                    .with_id(Some(2))
                    .with_length(8)
                    .with_precision(12)
                    .with_scale(2)
                    .with_logical_type(Some(LogicalType::Decimal {
                        scale: 2,
                        precision: 12,
                    }))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                PqType::primitive_type_builder("tag", PhysicalType::BYTE_ARRAY)
                    .with_id(Some(3))
                    .with_logical_type(Some(LogicalType::String))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
        ];
        for c in 4..=15 {
            fields.push(Arc::new(
                PqType::primitive_type_builder(&format!("heavy_{c}"), PhysicalType::BYTE_ARRAY)
                    .with_id(Some(c))
                    .with_logical_type(Some(LogicalType::String))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ));
        }
        let schema = Arc::new(
            PqType::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .build(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        // Col 1: id (Int32)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let ids: Vec<i32> = (1..=nrows as i32).collect();
            let defs = vec![1i16; nrows];
            cw.typed::<parquet::data_type::Int32Type>()
                .write_batch(&ids, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        // Col 2: amount (Decimal(12,2) as 8-byte BE two's complement)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let amts: Vec<FixedLenByteArray> = (1..=nrows as i64)
                .map(|i| FixedLenByteArray::from((i * 100 + 25).to_be_bytes().to_vec()))
                .collect();
            let defs = vec![1i16; nrows];
            cw.typed::<parquet::data_type::FixedLenByteArrayType>()
                .write_batch(&amts, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        // Col 3: tag (String, every 3rd row NULL)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 1..=nrows {
                if i % 3 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    vals.push(ByteArray::from(format!("t{i}").as_bytes()));
                }
            }
            cw.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        // Cols 4..=15: 256-byte heavy strings (~3 MiB total across 1000 rows)
        for c in 4..=15 {
            let mut cw = rg.next_column().unwrap().unwrap();
            let payload = vec![b'X'; 256];
            let vals: Vec<ByteArray> = (0..nrows)
                .map(|_| ByteArray::from(payload.as_slice()))
                .collect();
            let defs = vec![1i16; nrows];
            let _ = c;
            cw.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        buf
    }

    #[tokio::test]
    async fn ice_read_sparse_range_downloads_zero_unprojected_bytes_and_handles_evolution() {
        let pq_bytes = build_15col_parquet_with_field_ids(1000);
        let file_size = pq_bytes.len() as u64;
        assert!(
            file_size > 2_500_000,
            "test file should be >2.5 MiB so heavy cols sit outside 128 KiB footer tail (got {file_size})"
        );
        let tail_len = file_size.min(FOOTER_TAIL_BYTES);
        let tail_start = file_size - tail_len;
        let tail_bytes = Bytes::copy_from_slice(&pq_bytes[tail_start as usize..]);
        let flen = u32::from_le_bytes(
            tail_bytes[tail_bytes.len() - 8..tail_bytes.len() - 4]
                .try_into()
                .unwrap(),
        ) as usize;
        let md = ParquetMetaDataReader::decode_metadata(
            &tail_bytes[tail_bytes.len() - 8 - flen..tail_bytes.len() - 8],
        )
        .unwrap();

        // Project ONLY:
        // - id (field_id=1, widened Int32 -> Int64!)
        // - amount (field_id=2, Decimal(12,2) FIXED(8) -> Dec128!)
        // - evolved_col (field_id=99, absent -> NULL fill!)
        // - tag (field_id=100, DROPPED old id=3 and RE-ADDED as id=100 -> MUST be NULL, NOT id=3!)
        let specs = vec![
            ColSpec {
                field_id: 1,
                name: "id".into(),
                kind: ArrowKind::Int64,
                is_uuid: false,
            },
            ColSpec {
                field_id: 2,
                name: "amount".into(),
                kind: ArrowKind::Decimal { p: 18, s: 2 },
                is_uuid: false,
            },
            ColSpec {
                field_id: 99,
                name: "evolved_col".into(),
                kind: ArrowKind::Utf8,
                is_uuid: false,
            },
            ColSpec {
                field_id: 100,
                name: "tag".into(),
                kind: ArrowKind::Utf8,
                is_uuid: false,
            },
        ];

        // Track every byte fetched outside the footer tail; assert ZERO overlap with cols 3..=15!
        let heavy_start = md.row_groups()[0].column(3).byte_range().0;
        let fetched_bytes = Arc::new(AtomicU64::new(0));
        let fb = Arc::clone(&fetched_bytes);
        let mut total_rows = 0usize;
        let mut sum_id = 0i64;
        let mut sum_amt = 0i128;

        read_parquet_sparse_with(
            file_size,
            &md,
            tail_start,
            tail_bytes,
            &specs,
            None,
            |start, len| {
                let end = start + len;
                assert!(
                    end <= heavy_start,
                    "sparse reader MUST NOT fetch heavy unprojected column bytes ({start}..{end} overlaps heavy_start={heavy_start})"
                );
                fb.fetch_add(len, Ordering::SeqCst);
                let slice = Bytes::copy_from_slice(&pq_bytes[start as usize..end as usize]);
                async move { Ok(slice) }
            },
            |_off, nrows, cols| {
                total_rows += nrows;
                if let FinishedCol::I64 { data, .. } = &cols[0] {
                    sum_id += data.iter().sum::<i64>();
                }
                if let FinishedCol::Dec128 { data, .. } = &cols[1] {
                    sum_amt += data.iter().sum::<i128>();
                }
                // Evolved col (field_id=99) AND dropped+readded col ("tag" field_id=100) must be all-NULL!
                for null_ci in [2usize, 3usize] {
                    if let FinishedCol::Utf8 { validity, .. } = &cols[null_ci] {
                        for r in 0..nrows {
                            assert!(
                                !is_valid_bit(validity, r),
                                "col {null_ci} row {r} must be NULL"
                            );
                        }
                    } else {
                        panic!("expected Utf8 null col");
                    }
                }
                Ok(true)
            },
        )
        .await
        .unwrap();

        assert_eq!(total_rows, 1000);
        assert_eq!(sum_id, (1..=1000i64).sum::<i64>());
        assert_eq!(sum_amt, (1..=1000i128).map(|i| i * 100 + 25).sum::<i128>());
        // Fetched column chunk bytes must be tiny (< 64 KiB vs > 2.5 MiB file!)
        assert!(
            fetched_bytes.load(Ordering::SeqCst) < 65_536,
            "fetched too many bytes: {}",
            fetched_bytes.load(Ordering::SeqCst)
        );
    }

    #[test]
    fn ice_read_equality_and_position_delete_seq_semantics() {
        // 4 rows: ids [10, 20, 30, 40], values ["a", "b", "c", "d"]
        let make_cols = || {
            vec![
                FinishedCol::I64 {
                    validity: None,
                    data: vec![10, 20, 30, 40],
                },
                FinishedCol::Utf8 {
                    validity: None,
                    offsets: vec![0, 1, 2, 3, 4],
                    data: b"abcd".to_vec(),
                },
            ]
        };

        // Equality delete at seq=5 deletes id=20; pos delete at seq=5 deletes pos=2 (id=30).
        let mut eq_map = FoldMap::default();
        let mut k = Vec::new();
        encode_eq_key_col(
            &FinishedCol::I64 {
                validity: None,
                data: vec![20],
            },
            0,
            &mut k,
        );
        eq_map.insert(k, 5i64);
        let eq_idx = EqDeleteIndex {
            equality_ids: vec![1],
            max_del_seq_by_key: eq_map,
            max_seq: 5,
        };

        let mut pos_map = FoldMap::default();
        pos_map.insert(2i64, 5i64);

        let mut kbuf = Vec::new();
        // Data file at seq=4 (< 5): BOTH id=20 (eq delete) AND pos=2/id=30 (pos delete) are deleted!
        let b_old = filter_and_project_batch(
            0,
            4,
            make_cols(),
            2,
            4,
            Some(&pos_map),
            &[(&eq_idx, vec![0])],
            &[],
            None,
            &mut kbuf,
        )
        .unwrap();
        assert_eq!(b_old.rows, 2);
        assert_eq!(
            b_old.cols[0],
            FinishedCol::I64 {
                validity: None,
                data: vec![10, 40],
            }
        );

        // Data file at seq=5 (== 5, same-sequence upsert!):
        // - Equality delete MUST NOT delete id=20 (`5 < 5` is false -> upsert survives!)
        // - Position delete DOES delete pos=2/id=30 (`5 <= 5` is true!)
        let b_same = filter_and_project_batch(
            0,
            4,
            make_cols(),
            2,
            5,
            Some(&pos_map),
            &[(&eq_idx, vec![0])],
            &[],
            None,
            &mut kbuf,
        )
        .unwrap();
        assert_eq!(b_same.rows, 3);
        assert_eq!(
            b_same.cols[0],
            FinishedCol::I64 {
                validity: None,
                data: vec![10, 20, 40],
            }
        );
    }

    #[test]
    fn ice_read_manifest_bounds_pruning() {
        let mut b = DataFileBuilder::default();
        b.content(DataContentType::Data)
            .file_path("s3://b/part1.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(100)
            .file_size_in_bytes(1024)
            .value_counts(HashMap::from([(1, 100)]))
            .null_value_counts(HashMap::from([(1, 0)]))
            .lower_bounds(HashMap::from([(1, Datum::long(100))]))
            .upper_bounds(HashMap::from([(1, Datum::long(200))]));
        let df = b.build().unwrap();

        assert!(data_file_matches_key_range(&df, 1, 50, 100));
        assert!(data_file_matches_key_range(&df, 1, 150, 180));
        assert!(data_file_matches_key_range(&df, 1, 200, 300));
        assert!(!data_file_matches_key_range(&df, 1, 1, 99));
        assert!(!data_file_matches_key_range(&df, 1, 201, 500));

        // All-NULL key file must be pruned!
        let mut b_null = DataFileBuilder::default();
        b_null
            .content(DataContentType::Data)
            .file_path("s3://b/nulls.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(50)
            .file_size_in_bytes(512)
            .value_counts(HashMap::from([(1, 50)]))
            .null_value_counts(HashMap::from([(1, 50)]));
        let df_null = b_null.build().unwrap();
        assert!(!data_file_matches_key_range(&df_null, 1, 0, 1_000_000));
    }

    #[test]
    fn ice_read_filter_and_project_batch_exact_key_range_and_spans() {
        assert!(spans_prune_passes(&[(1, 100), (101, 200), (201, 300)]));
        assert!(!spans_prune_passes(&[(1, 300), (1, 300)]));
        assert!(!spans_prune_passes(&[(1, 300)]));

        let mut kbuf = Vec::new();
        // Projected col 0 = val, hidden key col 1 = id (with a NULL at row 2).
        let make_cols = || {
            vec![
                FinishedCol::I64 {
                    validity: None,
                    data: vec![100, 200, 300, 400, 500],
                },
                FinishedCol::I64 {
                    validity: Some(vec![0b11011]), // row 2 is NULL
                    data: vec![10, 20, 30, 40, 50],
                },
            ]
        };

        // Boundary filter [15, 45] keeps id=20 (row 1) and id=40 (row 3); skips NULL row 2.
        let b = filter_and_project_batch(
            0,
            5,
            make_cols(),
            1, // only project col 0 (val), truncate hidden key col 1
            1,
            None,
            &[],
            &[],
            Some((1, 15, 45)),
            &mut kbuf,
        )
        .unwrap();
        assert_eq!(b.rows, 2);
        assert_eq!(b.cols.len(), 1);
        assert_eq!(
            b.cols[0],
            FinishedCol::I64 {
                validity: None,
                data: vec![200, 400],
            }
        );

        // Interior fast path: all rows valid & in [1, 100] -> zero-copy truncation.
        let interior_cols = vec![
            FinishedCol::I64 {
                validity: None,
                data: vec![100, 200],
            },
            FinishedCol::I64 {
                validity: None,
                data: vec![10, 20],
            },
        ];
        let bi = filter_and_project_batch(
            0,
            2,
            interior_cols,
            1,
            1,
            None,
            &[],
            &[],
            Some((1, 1, 100)),
            &mut kbuf,
        )
        .unwrap();
        assert_eq!(bi.rows, 2);
        assert_eq!(bi.cols.len(), 1);
    }

    fn build_id_grp_val_parquet(ids: &[i64], grp_mod: i64, val_mult: i64) -> Vec<u8> {
        let fields: Vec<Arc<PqType>> = vec![
            Arc::new(
                PqType::primitive_type_builder("id", PhysicalType::INT64)
                    .with_id(Some(1))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                PqType::primitive_type_builder("grp", PhysicalType::INT64)
                    .with_id(Some(2))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                PqType::primitive_type_builder("val", PhysicalType::INT64)
                    .with_id(Some(3))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
        ];
        let schema = Arc::new(
            PqType::group_type_builder("schema")
                .with_fields(fields)
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(false)
                .build(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        let defs = vec![1i16; ids.len()];
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            cw.typed::<parquet::data_type::Int64Type>()
                .write_batch(ids, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        {
            let grps: Vec<i64> = ids.iter().map(|&id| id % grp_mod).collect();
            let mut cw = rg.next_column().unwrap().unwrap();
            cw.typed::<parquet::data_type::Int64Type>()
                .write_batch(&grps, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        {
            let vals: Vec<i64> = ids.iter().map(|&id| id * val_mult).collect();
            let mut cw = rg.next_column().unwrap().unwrap();
            cw.typed::<parquet::data_type::Int64Type>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        buf
    }

    async fn build_mock_iceberg_table(
        bucket: &str,
        table: &str,
        parts: &[(String, i64, i64, Vec<u8>)],
    ) -> (String, Vec<(String, Vec<u8>)>) {
        use iceberg::io::FileIO;
        use iceberg::spec::{
            ManifestListWriter, ManifestWriterBuilder, NestedField, PartitionSpec, PrimitiveType,
            Schema, Type,
        };
        let ice_schema = Arc::new(
            Schema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(2, "grp", Type::Primitive(PrimitiveType::Long)).into(),
                    NestedField::optional(3, "val", Type::Primitive(PrimitiveType::Long)).into(),
                ])
                .build()
                .unwrap(),
        );
        let pspec = PartitionSpec::builder(ice_schema.clone())
            .with_spec_id(0)
            .build()
            .unwrap();
        let mem_io = FileIO::new_with_memory();
        let mf_mem = format!("memory:/{table}-mf.avro");
        let mf_out = mem_io.new_output(&mf_mem).unwrap();
        let mut mw = ManifestWriterBuilder::new(mf_out, Some(1), ice_schema.clone(), pspec)
            .build_v2_data();
        let mut objects: Vec<(String, Vec<u8>)> = Vec::new();
        let mut total_records = 0u64;
        for (fname, lo, hi, bytes) in parts {
            let key = format!("{table}/data/{fname}");
            let uri = format!("s3://{bucket}/{key}");
            let n = (*hi - *lo + 1) as u64;
            total_records += n;
            let mut b = DataFileBuilder::default();
            b.content(DataContentType::Data)
                .file_path(uri)
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::empty())
                .record_count(n)
                .file_size_in_bytes(bytes.len() as u64)
                .value_counts(HashMap::from([(1, n), (2, n), (3, n)]))
                .null_value_counts(HashMap::from([(1, 0), (2, 0), (3, 0)]))
                .lower_bounds(HashMap::from([(1, Datum::long(*lo))]))
                .upper_bounds(HashMap::from([(1, Datum::long(*hi))]));
            mw.add_file(b.build().unwrap(), 1).unwrap();
            objects.push((key, bytes.clone()));
        }
        let mut mf = mw.write_manifest_file().await.unwrap();
        let mf_key = format!("{table}/metadata/mf-1.avro");
        mf.manifest_path = format!("s3://{bucket}/{mf_key}");
        mf.sequence_number = 1;
        mf.min_sequence_number = 1;
        let mf_bytes = mem_io.new_input(&mf_mem).unwrap().read().await.unwrap().to_vec();
        objects.push((mf_key, mf_bytes));

        let ml_mem = format!("memory:/{table}-ml.avro");
        let ml_out = mem_io.new_output(&ml_mem).unwrap().writer().await.unwrap();
        let mut mlw = ManifestListWriter::v2(ml_out, 1, None, 1);
        mlw.add_manifests(vec![mf].into_iter()).unwrap();
        mlw.close().await.unwrap();
        let ml_key = format!("{table}/metadata/snap-1.avro");
        let ml_uri = format!("s3://{bucket}/{ml_key}");
        let ml_bytes = mem_io.new_input(&ml_mem).unwrap().read().await.unwrap().to_vec();
        objects.push((ml_key, ml_bytes));

        let meta_json = serde_json::json!({
            "metadata": {
                "format-version": 2,
                "table-uuid": format!("00000000-0000-0000-0000-{:012}", table.len()),
                "location": format!("s3://{bucket}/{table}"),
                "last-sequence-number": 1,
                "last-updated-ms": 1700000000000i64,
                "last-column-id": 3,
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "id", "required": false, "type": "long"},
                        {"id": 2, "name": "grp", "required": false, "type": "long"},
                        {"id": 3, "name": "val", "required": false, "type": "long"}
                    ]
                }],
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 999,
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}],
                "current-snapshot-id": 1,
                "snapshots": [{
                    "snapshot-id": 1,
                    "sequence-number": 1,
                    "timestamp-ms": 1700000000000i64,
                    "manifest-list": ml_uri,
                    "summary": {
                        "operation": "append",
                        "total-records": total_records.to_string()
                    },
                    "schema-id": 0
                }],
                "snapshot-log": [{"timestamp-ms": 1700000000000i64, "snapshot-id": 1}]
            }
        })
        .to_string();
        (meta_json, objects)
    }

    async fn start_mock_iceberg_env(
        tables: HashMap<String, String>,
        objects: HashMap<String, Vec<u8>>,
    ) -> (String, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let cat_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cat_port = cat_ln.local_addr().unwrap().port();
        let s3_ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_port = s3_ln.local_addr().unwrap().port();

        let tables_arc = Arc::new(tables);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = cat_ln.accept().await else {
                    break;
                };
                let tbls = Arc::clone(&tables_arc);
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let Ok(n) = sock.read(&mut buf).await else {
                        return;
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let _method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");
                    let (status, body) = if path == "/v1/config" {
                        ("200 OK", r#"{"defaults":{},"overrides":{}}"#.to_string())
                    } else if let Some(tname) = path.strip_prefix("/v1/namespaces/ns/tables/") {
                        if let Some(m) = tbls.get(tname) {
                            ("200 OK", m.clone())
                        } else {
                            ("404 Not Found", "{}".to_string())
                        }
                    } else {
                        ("404 Not Found", "{}".to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let objs_arc = Arc::new(objects);
        let gets_log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let gets_srv = Arc::clone(&gets_log);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = s3_ln.accept().await else {
                    break;
                };
                let objs = Arc::clone(&objs_arc);
                let glog = Arc::clone(&gets_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 8192];
                    let Ok(n) = sock.read(&mut buf).await else {
                        return;
                    };
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let mut lines = req.lines();
                    let first = lines.next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let _method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");
                    let key = path.trim_start_matches('/').split_once('/').map(|(_, k)| k).unwrap_or("");
                    let mut range_hdr: Option<(usize, usize)> = None;
                    for ln in lines {
                        if let Some(v) = ln.strip_prefix("range:").or_else(|| ln.strip_prefix("Range:")) {
                            if let Some(spec) = v.trim().strip_prefix("bytes=") {
                                if let Some((a, b)) = spec.split_once('-') {
                                    if let (Ok(s), Ok(e)) = (a.parse::<usize>(), b.parse::<usize>()) {
                                        range_hdr = Some((s, e));
                                    }
                                }
                            }
                        }
                    }
                    glog.lock().unwrap().push(key.to_string());
                    if let Some(data) = objs.get(key) {
                        let (status, slice): (&str, &[u8]) = match range_hdr {
                            Some((s, e)) if s < data.len() => {
                                ("206 Partial Content", &data[s..=(e.min(data.len() - 1))])
                            }
                            _ => ("200 OK", data.as_slice()),
                        };
                        let hdr = format!(
                            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            slice.len()
                        );
                        let _ = sock.write_all(hdr.as_bytes()).await;
                        let _ = sock.write_all(slice).await;
                    } else {
                        let _ = sock
                            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                    }
                });
            }
        });

        let url = format!(
            "iceberg://127.0.0.1:{cat_port}/ns?tls=false&endpoint=http://127.0.0.1:{s3_port}&access_key_id=AK&secret_access_key=SK"
        );
        (url, gets_log)
    }

    fn run_big_stack<F>(fut_fn: impl FnOnce() -> F + Send + 'static)
    where
        F: std::future::Future<Output = ()>,
    {
        std::thread::Builder::new()
            .stack_size(16 << 20)
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(fut_fn());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn ice_read_sql_where_prunes_non_overlapping_manifests_zero_gets() {
        run_big_stack(|| async {
        let p1 = build_id_grp_val_parquet(&(1..=100).collect::<Vec<_>>(), 10, 10);
        let p2 = build_id_grp_val_parquet(&(101..=200).collect::<Vec<_>>(), 10, 10);
        let p3 = build_id_grp_val_parquet(&(201..=300).collect::<Vec<_>>(), 10, 10);
        let (meta, objs) = build_mock_iceberg_table(
            "bkt",
            "events",
            &[
                ("part1.parquet".into(), 1, 100, p1),
                ("part2.parquet".into(), 101, 200, p2),
                ("part3.parquet".into(), 201, 300, p3),
            ],
        )
        .await;
        let (url, gets) = start_mock_iceberg_env(
            HashMap::from([("events".into(), meta)]),
            objs.into_iter().collect(),
        )
        .await;

        // 1. Metadata-only key_range: 0 Parquet GETs!
        let kr = key_range(&url, "events", "id").await.unwrap();
        assert_eq!(kr, Some((Some(1), Some(300))));
        assert!(
            gets.lock().unwrap().iter().all(|k| !k.ends_with(".parquet")),
            "key_range must not download Parquet files when manifest bounds exist"
        );
        assert!(probe_prunes_passes(&url, "events", "id").await);

        // 2. Single-table SQL WHERE pushdown: must prune part1 & part3 completely (0 GETs)!
        gets.lock().unwrap().clear();
        let sources = HashMap::from([("ice".to_string(), url.clone())]);
        let res = Box::pin(crate::sql::run(
            "SELECT COUNT(*) AS n, SUM(val) AS s FROM ice.events WHERE id BETWEEN 125 AND 175",
            &sources,
        ))
        .await
        .unwrap();
        assert_eq!(res.batch.rows, 1);
        let got_n = col_i64_at(&res.batch.cols[0], 0).unwrap();
        let got_s = col_i64_at(&res.batch.cols[1], 0).unwrap();
        assert_eq!(got_n, 51);
        assert_eq!(got_s, (125..=175i64).sum::<i64>() * 10);
        let pq_gets: Vec<String> = gets
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.ends_with(".parquet"))
            .cloned()
            .collect();
        assert!(
            !pq_gets.is_empty() && pq_gets.iter().all(|k| k.ends_with("part2.parquet")),
            "expected ONLY part2.parquet to be fetched, got: {pq_gets:?}"
        );
        });
    }

    #[test]
    fn ice_read_sql_multipass_fact_to_fact_join_bit_exact() {
        run_big_stack(|| async {
        let mut parts_a = Vec::new();
        let mut parts_b = Vec::new();
        for chunk in 0..3i64 {
            let lo = chunk * 1000 + 1;
            let hi = (chunk + 1) * 1000;
            let ids: Vec<i64> = (lo..=hi).collect();
            parts_a.push((
                format!("a{chunk}.parquet"),
                lo,
                hi,
                build_id_grp_val_parquet(&ids, 2, 1),
            ));
            parts_b.push((
                format!("b{chunk}.parquet"),
                lo,
                hi,
                build_id_grp_val_parquet(&ids, 2, 2),
            ));
        }
        let (meta_a, objs_a) = build_mock_iceberg_table("bkt", "fact_a", &parts_a).await;
        let (meta_b, objs_b) = build_mock_iceberg_table("bkt", "fact_b", &parts_b).await;
        let mut all_objs: HashMap<String, Vec<u8>> = objs_a.into_iter().collect();
        all_objs.extend(objs_b);
        let (url, _gets) = start_mock_iceberg_env(
            HashMap::from([("fact_a".into(), meta_a), ("fact_b".into(), meta_b)]),
            all_objs,
        )
        .await;

        let sources = HashMap::from([("ice".to_string(), url)]);
        // 1. Non-key low-cardinality GROUP BY (grp_mod=2 -> 1,500 rows/group, so modulo
        // partitioning cannot shrink below budget) under 1 KiB build budget forces multi-pass
        // key-range splitting across Iceberg build & probe sides!
        let res = crate::sql::TEST_BUILD_BYTES
            .scope(
                1024,
                Box::pin(crate::sql::run(
                    "SELECT a.grp, COUNT(*) AS c, SUM(b.val) AS s \
                     FROM ice.fact_a a JOIN ice.fact_b b ON a.id = b.id \
                     GROUP BY a.grp ORDER BY a.grp",
                    &sources,
                )),
            )
            .await
            .unwrap();
        assert_eq!(res.batch.rows, 2);
        let mut total_c = 0i64;
        let mut total_s = 0i64;
        for r in 0..res.batch.rows {
            total_c += col_i64_at(&res.batch.cols[1], r).unwrap();
            total_s += col_i64_at(&res.batch.cols[2], r).unwrap();
        }
        assert_eq!(total_c, 3000);
        assert_eq!(total_s, (1..=3000i64).sum::<i64>() * 2);

        // 2. High-cardinality GROUP BY a.id (key_groups=true, 3000 groups) under 16 KiB
        // forces multi-pass key-range splitting on pairs + key_groups retention!
        let res_id = crate::sql::TEST_BUILD_BYTES
            .scope(
                16 * 1024,
                Box::pin(crate::sql::run(
                    "SELECT a.id, SUM(b.val) AS s \
                     FROM ice.fact_a a JOIN ice.fact_b b ON a.id = b.id \
                     GROUP BY a.id ORDER BY a.id",
                    &sources,
                )),
            )
            .await
            .unwrap();
        assert_eq!(res_id.batch.rows, 3000);
        let mut sum_s = 0i64;
        for r in 0..res_id.batch.rows {
            sum_s += col_i64_at(&res_id.batch.cols[1], r).unwrap();
        }
        assert_eq!(sum_s, (1..=3000i64).sum::<i64>() * 2);
        });
    }
}
