//! Streaming 256 MB-safe Apache Iceberg v1/v2 reader for `apitap.read()` and `apitap.sql()`.
//!
//! Features:
//! - Sparse HTTP `Range` GETs: fetches only the Parquet footer and the projected column chunks
//!   (coalescing nearby ranges `<= 64 KiB` up to 8 MiB per GET), downloading 0 bytes for
//!   unprojected columns, with zero-copy `Bytes`, byte-budgeted concurrent file + row-group
//!   pipelining, and slow-start on file 0 so `LIMIT` queries never over-fetch.
//! - Direct `SerializedPageReader` (zero Thrift footer re-parsing per row group) and a pure
//!   safe-Rust fast-path page decoder for `PLAIN` / `RLE_DICTIONARY` (`INT32`, `INT64`, `FLOAT`,
//!   `DOUBLE`, and `Decimal` over `INT32`/`INT64`/`FIXED_LEN_BYTE_ARRAY`) with O(1) all-non-null
//!   definition-level detection, dictionary conversion once per column chunk, and late
//!   materialization (evaluating `KeyGate` / `key_range_hint` BEFORE decoding payload columns).
//! - Manifest-level and row-group-level `lower_bounds`/`upper_bounds` pruning for both
//!   `ReadOptions::key_range_hint` and `KeyGate::any_in_range` (skipping dead files & row groups
//!   with zero HTTP I/O).
//! - Exact Iceberg v2 merge-on-read delete semantics (`EqualityDeletes` `data_seq < del_seq`,
//!   `PositionDeletes` `data_seq <= del_seq`) and full schema evolution safety (`field_id`-first).
//! - Strict bounded memory: shared compressed-chunk byte semaphore + `BatchTx` byte gate so
//!   even billion-row joins stream cleanly inside a `0.5 vCPU / 256 MB` container.

use crate::error::{Error, Result};
use crate::read::{ArrowField, BatchTx, ReadHandle, ReadOptions, TClass, TypeOrder};
use crate::sink::iceberg::{object_key_for_uri, open_for_read, IceStorage};
use crate::wire::arrowcol::{ArrowBatch, ArrowKind, FinishedCol, GateView, KeyGate};
use std::collections::VecDeque;
use bytes::{Buf, Bytes};
use foldhash::HashMap as FoldMap;
use futures::stream::{self, FuturesUnordered, StreamExt};
use iceberg::spec::{
    DataContentType, DataFile, Datum, Manifest, ManifestList, NestedField, PrimitiveLiteral,
    PrimitiveType, Type as IceType,
};
use parquet::basic::{Compression, ConvertedType, Encoding, LogicalType, TimeUnit, Type as PhysicalType};
use parquet::column::page::{Page, PageReader};
use parquet::compression::{create_codec, Codec, CodecOptions};
use parquet::column::reader::{get_column_reader, ColumnReader};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, ParquetMetaData, ParquetMetaDataReader, RowGroupMetaData,
};
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescPtr;
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, Semaphore};

/// Maximum gap between adjacent column chunks to coalesce into a single HTTP Range GET.
/// 64 KiB merges tiny adjacent decimal columns (e.g. fee+tax) while NEVER downloading unused
/// 200+ KiB column gaps across thousands of row groups over TLS!
const RANGE_COALESCE_GAP: u64 = 64 * 1024;
/// Maximum size of one coalesced HTTP Range GET buffer (protects 256 MB cages).
const RANGE_COALESCE_MAX_BYTES: u64 = 8 * 1024 * 1024;
/// Initial tail Range GET size for Parquet footer decoding.
const FOOTER_TAIL_BYTES: u64 = 128 * 1024;
/// Rows decoded per streaming batch when wide variable-length columns (`Utf8`/`Binary`) are projected.
const DECODE_BATCH_ROWS_WIDE: usize = 4096;
/// Rows decoded per streaming batch when `Decimal` (16 B/row) is projected (`7680 * 16 = 120 KiB < 128 KiB` glibc mmap threshold!).
const DECODE_BATCH_ROWS_DEC: usize = 7_680;
/// Rows decoded per streaming batch when narrow `<= 8 B` columns are projected (`15360 * 8 = 120 KiB < 128 KiB` glibc mmap threshold!).
const DECODE_BATCH_ROWS_NARROW: usize = 15_360;
/// Byte gate cap for in-flight `ArrowBatch`es on `BatchTx` (`<= 16 MiB`).
const MAX_INFLIGHT_BATCH_BYTES: u64 = 16 << 20;
/// Raw compressed range-buffer byte budget under low-memory (`<= 384 MiB`) cages (when `!tight_mem`).
const LOW_MEM_RAW_BUDGET_BYTES: usize = 14 << 20;
/// Raw compressed range-buffer byte budget when memory is not tightly capped.
const HIGH_MEM_RAW_BUDGET_BYTES: usize = 32 << 20;

/// Returns `true` for `iceberg://`, `iceberg+http://`, and `iceberg+https://`.
pub(crate) fn is_iceberg_url(url: &str) -> bool {
    url.starts_with("iceberg://")
        || url.starts_with("iceberg+http://")
        || url.starts_with("iceberg+https://")
}

/// Choose a zero-`mmap` adaptive decode batch size based on projected columns and RG average compressed row size.
#[inline]
fn adaptive_decode_batch_rows(cols: &[ColSpec], rg_avg_bytes_per_row: u64) -> usize {
    let has_varlen = cols
        .iter()
        .any(|c| matches!(c.kind, ArrowKind::Utf8 | ArrowKind::Binary));
    if has_varlen && rg_avg_bytes_per_row > 24 {
        return DECODE_BATCH_ROWS_WIDE;
    }
    let has_dec = cols
        .iter()
        .any(|c| matches!(c.kind, ArrowKind::Decimal { .. }));
    if has_dec {
        DECODE_BATCH_ROWS_DEC
    } else {
        DECODE_BATCH_ROWS_NARROW
    }
}

/// Cached Iceberg table metadata (no manifest I/O yet).
struct CachedTableMeta {
    storage: IceStorage,
    bucket: String,
    metadata: iceberg::spec::TableMetadata,
}

/// Cached Iceberg table snapshot + parsed manifest entries for the lifetime of a single SQL statement.
struct CachedFullPlan {
    storage: IceStorage,
    bucket: String,
    metadata: iceberg::spec::TableMetadata,
    data_entries: Vec<(i64, DataFile)>,
    eq_delete_files: Vec<PlannedEqDeleteFile>,
    pos_delete_files: Vec<PlannedPosDeleteFile>,
}

enum PlanCacheEntry {
    MetaOnly(Arc<CachedTableMeta>),
    Full(Arc<CachedFullPlan>),
}

tokio::task_local! {
    static PLAN_CACHE: RefCell<HashMap<(String, String), PlanCacheEntry>>;
}

/// Scope a per-statement Iceberg metadata & manifest cache so multi-pass joins fetch
/// each table's snapshot and Avro manifests exactly once and drop all state on exit.
pub(crate) async fn scope_plan_cache<F: Future>(f: F) -> F::Output {
    PLAN_CACHE.scope(RefCell::new(HashMap::new()), f).await
}

async fn load_cached_meta(src_url: &str, table: &str) -> Result<Arc<CachedTableMeta>> {
    let key = (src_url.to_string(), table.to_string());
    if let Ok(Some(hit)) = PLAN_CACHE.try_with(|c| {
        c.borrow().get(&key).map(|e| match e {
            PlanCacheEntry::MetaOnly(m) => Arc::clone(m),
            PlanCacheEntry::Full(f) => Arc::new(CachedTableMeta {
                storage: f.storage.clone(),
                bucket: f.bucket.clone(),
                metadata: f.metadata.clone(),
            }),
        })
    }) {
        return Ok(hit);
    }
    let (_conn, loaded, storage, bucket) = open_for_read(src_url, table).await?;
    let meta = Arc::new(CachedTableMeta {
        storage,
        bucket,
        metadata: loaded.metadata,
    });
    let _ = PLAN_CACHE.try_with(|c| {
        c.borrow_mut()
            .entry(key)
            .or_insert_with(|| PlanCacheEntry::MetaOnly(Arc::clone(&meta)));
    });
    Ok(meta)
}

async fn load_cached_full_plan(src_url: &str, table: &str) -> Result<Arc<CachedFullPlan>> {
    let key = (src_url.to_string(), table.to_string());
    if let Ok(Some(hit)) = PLAN_CACHE.try_with(|c| match c.borrow().get(&key) {
        Some(PlanCacheEntry::Full(f)) => Some(Arc::clone(f)),
        _ => None,
    }) {
        return Ok(hit);
    }
    let base = load_cached_meta(src_url, table).await?;
    let storage = base.storage.clone();
    let bucket = base.bucket.clone();
    let metadata = base.metadata.clone();

    let mut data_entries = Vec::new();
    let mut eq_delete_files = Vec::new();
    let mut pos_delete_files = Vec::new();

    if let Some(snap) = metadata.current_snapshot() {
        let list_key = object_key_for_uri(&bucket, snap.manifest_list())?;
        let list_bytes = storage.get_object(&list_key).await?;
        let list = ManifestList::parse_with_version(&list_bytes, metadata.format_version())
            .map_err(|e| Error::Transfer(format!("iceberg read: manifest list: {e}")))?;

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
            .buffered(8)
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        for (mf_seq, manifest) in parsed_manifests {
            for entry in manifest.entries() {
                if !entry.is_alive() {
                    continue;
                }
                let seq = entry.sequence_number().unwrap_or(mf_seq);
                let df = entry.data_file();
                match df.content_type() {
                    DataContentType::Data => {
                        if df.record_count() > 0 {
                            data_entries.push((seq, df.clone()));
                        }
                    }
                    DataContentType::EqualityDeletes => {
                        let uri = df.file_path().to_string();
                        let obj_key = object_key_for_uri(&bucket, &uri)?;
                        let eq_ids = df.equality_ids().map(|s| s.to_vec()).unwrap_or_default();
                        eq_delete_files.push(PlannedEqDeleteFile {
                            uri,
                            key: obj_key,
                            file_size: df.file_size_in_bytes(),
                            seq,
                            equality_ids: eq_ids,
                        });
                    }
                    DataContentType::PositionDeletes => {
                        let uri = df.file_path().to_string();
                        let obj_key = object_key_for_uri(&bucket, &uri)?;
                        pos_delete_files.push(PlannedPosDeleteFile {
                            uri,
                            key: obj_key,
                            file_size: df.file_size_in_bytes(),
                            seq,
                        });
                    }
                }
            }
        }
    }

    let full = Arc::new(CachedFullPlan {
        storage,
        bucket,
        metadata,
        data_entries,
        eq_delete_files,
        pos_delete_files,
    });
    let _ = PLAN_CACHE.try_with(|c| {
        c.borrow_mut().insert(key, PlanCacheEntry::Full(Arc::clone(&full)));
    });
    Ok(full)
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
    let cached = load_cached_meta(src_url, table).await?;
    Ok(cached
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
/// falls back to Parquet footer statistics if a file lacks manifest bounds).
pub(crate) async fn key_range(
    src_url: &str,
    table: &str,
    col: &str,
) -> Result<Option<(Option<i64>, Option<i64>)>> {
    let plan = load_cached_full_plan(src_url, table).await?;
    let Some(col_spec) = resolve_int_col_spec(&plan.metadata, col) else {
        return Ok(None);
    };
    if plan.metadata.current_snapshot().is_none() {
        return Ok(Some((None, None)));
    }
    let fid = col_spec.field_id;
    let mut global_min: Option<i64> = None;
    let mut global_max: Option<i64> = None;

    for (_, df) in &plan.data_entries {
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
        let uri = df.file_path();
        let key = object_key_for_uri(&plan.bucket, uri)?;
        let (md, _, _) =
            fetch_parquet_footer(&plan.storage, &key, uri, df.file_size_in_bytes()).await?;
        let resolved = resolve_parquet_columns(&md, std::slice::from_ref(&col_spec));
        let Some(pq_idx) = resolved[0] else {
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
    let Ok(plan) = load_cached_full_plan(src_url, table).await else {
        return false;
    };
    let Some(col_spec) = resolve_int_col_spec(&plan.metadata, col) else {
        return false;
    };
    if plan.metadata.current_snapshot().is_none() {
        return false;
    }
    let fid = col_spec.field_id;
    let non_null_files: Vec<&DataFile> = plan
        .data_entries
        .iter()
        .map(|(_, df)| df)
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
        let Ok(key) = object_key_for_uri(&plan.bucket, df.file_path()) else {
            return false;
        };
        let Ok((md, _, _)) =
            fetch_parquet_footer(&plan.storage, &key, df.file_path(), df.file_size_in_bytes()).await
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

/// Fast row-count estimate from Iceberg snapshot summary (`total-records`), falling back to
/// cached manifest `record_count` sums when an append snapshot omits `total-records`.
pub(crate) async fn row_estimate(src_url: &str, table: &str) -> Option<f64> {
    let cached = load_cached_meta(src_url, table).await.ok()?;
    let snap = cached.metadata.current_snapshot()?;
    if let Some(total) = snap
        .summary()
        .additional_properties
        .get("total-records")
        .and_then(|v| v.parse::<f64>().ok())
    {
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
        return Some((total - eq_dels - pos_dels).max(0.0));
    }
    let full = load_cached_full_plan(src_url, table).await.ok()?;
    let sum: u64 = full.data_entries.iter().map(|(_, df)| df.record_count()).sum();
    Some(sum as f64)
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

const RANGE_BUF_POOL_MAX_SLOTS: usize = 8;
const RANGE_BUF_POOL_MAX_CAP: usize = (RANGE_COALESCE_MAX_BYTES as usize) + (256 << 10);
const RANGE_BUF_SMALL_MAX: usize = 256 << 10;
const RANGE_BUF_MED_MAX: usize = 2300 << 10;

struct RangeBufPools {
    small: Vec<Vec<u8>>,
    med: Vec<Vec<u8>>,
    large: Vec<Vec<u8>>,
}

fn range_buf_pool() -> &'static std::sync::Mutex<RangeBufPools> {
    static POOL: std::sync::OnceLock<std::sync::Mutex<RangeBufPools>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        std::sync::Mutex::new(RangeBufPools {
            small: Vec::with_capacity(24),
            med: Vec::with_capacity(20),
            large: Vec::with_capacity(4),
        })
    })
}

fn checkout_range_buf(min_cap: usize) -> Vec<u8> {
    let mut pools = range_buf_pool().lock().unwrap_or_else(|e| e.into_inner());
    let bucket = if min_cap <= RANGE_BUF_SMALL_MAX {
        &mut pools.small
    } else if min_cap <= RANGE_BUF_MED_MAX {
        &mut pools.med
    } else {
        &mut pools.large
    };
    let mut best_pos: Option<usize> = None;
    let mut best_cap: usize = usize::MAX;
    for (idx, v) in bucket.iter().enumerate() {
        let c = v.capacity();
        if c >= min_cap && c < best_cap {
            best_cap = c;
            best_pos = Some(idx);
        }
    }
    if let Some(pos) = best_pos {
        return bucket.swap_remove(pos);
    }
    if let Some(mut v) = bucket.pop() {
        if v.capacity() < min_cap {
            v.reserve_exact(min_cap - v.len());
        }
        return v;
    }
    Vec::with_capacity(min_cap)
}

/// Preserve `v.len()` intact on checkin so subsequent `S3FastRangePool` `read_exact`
/// calls NEVER repeat `Vec::resize(1.1 MiB, 0)` (`15.3 GB` of `memset(0)` eliminated!).
fn checkin_range_buf(v: Vec<u8>) {
    let cap = v.capacity();
    if cap == 0 || cap > RANGE_BUF_POOL_MAX_CAP {
        return;
    }
    let low_mem = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let mut pools = range_buf_pool().lock().unwrap_or_else(|e| e.into_inner());
    let (bucket, max_slots) = if cap <= RANGE_BUF_SMALL_MAX {
        (&mut pools.small, 16)
    } else if cap <= RANGE_BUF_MED_MAX {
        (&mut pools.med, if low_mem { 12 } else { 16 })
    } else {
        (&mut pools.large, if low_mem { 4 } else { 8 })
    };
    if bucket.len() < max_slots {
        bucket.push(v);
    }
}

fn trim_range_buf_pool(keep: usize) {
    let mut pools = range_buf_pool().lock().unwrap_or_else(|e| e.into_inner());
    pools.small.truncate(keep);
    pools.med.truncate(keep);
    pools.large.truncate(keep.min(2));
}

struct PooledRangeBuf {
    buf: Vec<u8>,
    len: usize,
}

impl PooledRangeBuf {
    #[inline]
    fn new(buf: Vec<u8>, len: usize) -> Self {
        Self { buf, len }
    }
}

impl Drop for PooledRangeBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.buf);
        checkin_range_buf(v);
    }
}

#[derive(Clone)]
enum ChunkBacking {
    Shared(Bytes),
    Pooled(Arc<PooledRangeBuf>),
}

impl ChunkBacking {
    #[inline]
    fn len(&self) -> usize {
        match self {
            ChunkBacking::Shared(b) => b.len(),
            ChunkBacking::Pooled(p) => p.len,
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            ChunkBacking::Shared(b) => b.as_ref(),
            ChunkBacking::Pooled(p) => &p.buf[..p.len],
        }
    }

    fn slice_page_buf(&self, off: usize, len: usize) -> PageBuf {
        match self {
            ChunkBacking::Shared(b) => PageBuf::Shared(b.slice(off..off + len)),
            ChunkBacking::Pooled(p) => PageBuf::Pooled {
                buf: Arc::clone(p),
                off,
                len,
            },
        }
    }

    fn to_bytes_slice(&self, off: usize, len: Option<usize>) -> Bytes {
        match self {
            ChunkBacking::Shared(b) => match len {
                Some(l) => b.slice(off..off + l),
                None => b.slice(off..),
            },
            ChunkBacking::Pooled(p) => match len {
                Some(l) => Bytes::copy_from_slice(&p.buf[off..off + l]),
                None => Bytes::copy_from_slice(&p.buf[off..p.len]),
            },
        }
    }
}

/// Sparse in-memory Parquet `ChunkReader` holding only the fetched HTTP `Range` segments.
/// Any read outside those segments returns an error, proving 0 unprojected bytes are touched.
struct SparseChunkReader {
    file_size: u64,
    segments: Vec<(u64, ChunkBacking)>,
}

impl SparseChunkReader {
    fn new(file_size: u64, segments: Vec<(u64, Bytes)>) -> Self {
        Self::new_backed(
            file_size,
            segments
                .into_iter()
                .map(|(s, b)| (s, ChunkBacking::Shared(b)))
                .collect(),
        )
    }

    fn new_backed(file_size: u64, mut segments: Vec<(u64, ChunkBacking)>) -> Self {
        segments.sort_by_key(|(start, _)| *start);
        Self {
            file_size,
            segments,
        }
    }

    fn find_page_buf(&self, start: u64, len: usize) -> parquet::errors::Result<PageBuf> {
        let want_end = start.saturating_add(len as u64);
        for (seg_start, seg_bytes) in &self.segments {
            let seg_end = seg_start.saturating_add(seg_bytes.len() as u64);
            if start >= *seg_start && want_end <= seg_end {
                let rel = (start - *seg_start) as usize;
                return Ok(seg_bytes.slice_page_buf(rel, len));
            }
        }
        Err(ParquetError::General(format!(
            "iceberg sparse range miss: offset={start} len={len} (file_size={})",
            self.file_size
        )))
    }

    fn find_slice(&self, start: u64, len: Option<usize>) -> parquet::errors::Result<Bytes> {
        let want_end = len.map(|l| start.saturating_add(l as u64));
        for (seg_start, seg_bytes) in &self.segments {
            let seg_end = seg_start.saturating_add(seg_bytes.len() as u64);
            if start >= *seg_start && start <= seg_end {
                let rel = (start - *seg_start) as usize;
                match want_end {
                    Some(end) if end <= seg_end => {
                        return Ok(seg_bytes.to_bytes_slice(rel, Some(len.unwrap_or(0))));
                    }
                    None if start < seg_end => {
                        return Ok(seg_bytes.to_bytes_slice(rel, None));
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
    coalesce_ranges_with_gap(raw, covered_start, covered_end, RANGE_COALESCE_GAP)
}

#[inline]
fn adaptive_coalesce_gap(_raw_rg_bytes: u64) -> u64 {
    RANGE_COALESCE_GAP
}

fn coalesce_ranges_with_gap(
    raw: &[(u64, u64)],
    covered_start: u64,
    covered_end: u64,
    gap: u64,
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
        if s <= cur_e.saturating_add(gap)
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

/// Pack file `[min, max]` key intervals overlapping `[a, b]` into contiguous non-overlapping
/// pass ranges each `<= max_span` aligned to manifest file cluster boundaries.
fn pack_intervals_into_passes(
    intervals: &[(i64, i64)],
    a: i64,
    b: i64,
    max_span: u64,
) -> Option<Vec<(i64, i64)>> {
    if a > b || max_span == 0 || intervals.is_empty() {
        return None;
    }
    let mut clipped: Vec<(i64, i64)> = intervals
        .iter()
        .filter_map(|&(lo, hi)| {
            if lo > hi || hi < a || lo > b {
                None
            } else {
                Some((lo.max(a), hi.min(b)))
            }
        })
        .collect();
    if clipped.is_empty() {
        return None;
    }
    clipped.sort_unstable_by_key(|&(lo, hi)| (lo, hi));
    // Merge overlapping file intervals into disjoint sorted snapshot clusters.
    let mut clusters: Vec<(i64, i64)> = Vec::with_capacity(clipped.len());
    for (lo, hi) in clipped {
        if let Some(last) = clusters.last_mut() {
            if lo <= last.1.saturating_add(1) && lo <= last.1 {
                if hi > last.1 {
                    last.1 = hi;
                }
                continue;
            }
        }
        clusters.push((lo, hi));
    }
    if clusters.len() < 2 {
        return None;
    }
    let max_sp = max_span as i128;
    let mut passes: Vec<(i64, i64)> = Vec::new();
    let mut cur_lo = a;
    let mut cur_hi: Option<i64> = None;
    for (c_lo, c_hi) in clusters {
        let cand_hi = c_hi;
        if let Some(prev_hi) = cur_hi {
            if (cand_hi as i128 - cur_lo as i128 + 1) <= max_sp {
                cur_hi = Some(cand_hi);
                continue;
            }
            // Close previous pass right at `prev_hi` (before `c_lo`) so no cluster straddles!
            let split_end = if prev_hi < c_lo - 1 { c_lo - 1 } else { prev_hi };
            passes.push((cur_lo, split_end));
            cur_lo = split_end + 1;
        }
        // Single cluster wider than `max_sp`: split evenly across sub-passes.
        if (cand_hi as i128 - cur_lo as i128 + 1) > max_sp {
            let sp = cand_hi as i128 - cur_lo as i128 + 1;
            let k = (sp + max_sp - 1) / max_sp;
            for j in 0..k {
                let x = cur_lo as i128 + sp * j / k;
                let y = cur_lo as i128 + sp * (j + 1) / k - 1;
                passes.push((x as i64, y as i64));
            }
            if cand_hi < b {
                cur_lo = cand_hi + 1;
            } else {
                cur_lo = b.saturating_add(1);
            }
            cur_hi = None;
        } else {
            cur_hi = Some(cand_hi);
        }
    }
    if cur_hi.is_some() {
        passes.push((cur_lo, b));
    } else if let Some(&(l0, l1)) = passes.last() {
        if l1 < b {
            if (b as i128 - l0 as i128 + 1) <= max_sp {
                passes.last_mut().unwrap().1 = b;
            } else {
                passes.push((l1 + 1, b));
            }
        }
    }
    if passes.len() < 2 {
        return None;
    }
    Some(passes)
}

/// Snap multi-pass `[a, b]` join split boundaries to cached Iceberg manifest `DataFile` key
/// clusters so zero snapshot files straddle two passes (1.00x S3 reads instead of 2.00x).
pub(crate) async fn snap_pass_ranges(
    src_url: &str,
    table: &str,
    key_col: &str,
    a: i64,
    b: i64,
    max_span: u64,
) -> Option<Vec<(i64, i64)>> {
    let full = load_cached_full_plan(src_url, table).await.ok()?;
    let schema = full.metadata.current_schema();
    let fid = schema
        .as_struct()
        .fields()
        .iter()
        .find(|f| f.name.eq_ignore_ascii_case(key_col))?
        .id;
    let mut intervals = Vec::with_capacity(full.data_entries.len());
    for (_, df) in &full.data_entries {
        let min_v = df.lower_bounds().get(&fid).and_then(datum_as_i64)?;
        let max_v = df.upper_bounds().get(&fid).and_then(datum_as_i64)?;
        if max_v >= a && min_v <= b {
            intervals.push((min_v, max_v));
        }
    }
    pack_intervals_into_passes(&intervals, a, b, max_span)
}

/// Check whether a manifest `DataFile` can possibly contain any key matching `gate` for `field_id`.
fn data_file_matches_gate(df: &DataFile, field_id: i32, gate: &KeyGate) -> bool {
    if let (Some(&vc), Some(&nc)) = (
        df.value_counts().get(&field_id),
        df.null_value_counts().get(&field_id),
    ) {
        if vc > 0 && nc >= vc {
            return false;
        }
    }
    if let (Some(min_v), Some(max_v)) = (
        df.lower_bounds().get(&field_id).and_then(datum_as_i64),
        df.upper_bounds().get(&field_id).and_then(datum_as_i64),
    ) {
        if min_v <= max_v && !gate.any_in_range(min_v, max_v) {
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

/// Check whether a Parquet row group can possibly contain any key matching `gate` for `pq_col_idx`.
fn row_group_matches_gate(rg: &RowGroupMetaData, pq_col_idx: usize, gate: &KeyGate) -> bool {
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
                if mn <= mx && !gate.any_in_range(i64::from(mn), i64::from(mx)) {
                    return false;
                }
            }
        }
        Statistics::Int64(s) => {
            if let (Some(&mn), Some(&mx)) = (s.min_opt(), s.max_opt()) {
                if mn <= mx && !gate.any_in_range(mn, mx) {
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
const FOOTER_CACHE_MAX_ENTRIES: usize = 96;
const FOOTER_CACHE_MAX_TAIL_BYTES: usize = 4 << 20;

struct FooterCache {
    order: VecDeque<(String, u64)>,
    map: HashMap<(String, u64), (Arc<ParquetMetaData>, u64, Bytes)>,
    tail_bytes: usize,
}

fn footer_cache() -> &'static std::sync::Mutex<FooterCache> {
    static FC: std::sync::OnceLock<std::sync::Mutex<FooterCache>> = std::sync::OnceLock::new();
    FC.get_or_init(|| {
        std::sync::Mutex::new(FooterCache {
            order: VecDeque::with_capacity(FOOTER_CACHE_MAX_ENTRIES),
            map: HashMap::with_capacity(FOOTER_CACHE_MAX_ENTRIES),
            tail_bytes: 0,
        })
    })
}

async fn fetch_parquet_footer(
    storage: &IceStorage,
    key: &str,
    uri: &str,
    file_size: u64,
) -> Result<(Arc<ParquetMetaData>, u64, Bytes)> {
    if file_size < 12 {
        return Err(Error::Transfer(format!(
            "iceberg read: parquet file '{uri}' too small ({file_size} bytes)"
        )));
    }
    let cache_key = (uri.to_string(), file_size);
    if let Some(hit) = footer_cache()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .map
        .get(&cache_key)
        .cloned()
    {
        return Ok(hit);
    }
    let tail_len = file_size.min(FOOTER_TAIL_BYTES);
    let mut tail_start = file_size - tail_len;
    let buf0 = checkout_range_buf(tail_len as usize);
    let mut got0 = storage
        .get_ranges_into_vecs(&[(key, tail_start, tail_len)], vec![buf0])
        .await?;
    let (mut tail_vec, mut tail_got) = got0.pop().unwrap();
    if tail_got < 8 || &tail_vec[tail_got - 4..tail_got] != b"PAR1" {
        checkin_range_buf(tail_vec);
        return Err(Error::Transfer(format!(
            "iceberg read: '{uri}' is not a valid parquet file"
        )));
    }
    let flen =
        u32::from_le_bytes(tail_vec[tail_got - 8..tail_got - 4].try_into().unwrap()) as u64;
    if flen + 8 > file_size {
        checkin_range_buf(tail_vec);
        return Err(Error::Transfer(format!(
            "iceberg read: '{uri}' corrupt parquet footer length ({flen} > {file_size})"
        )));
    }
    if flen + 8 > tail_got as u64 {
        checkin_range_buf(tail_vec);
        let need = flen + 8;
        tail_start = file_size - need;
        let buf1 = checkout_range_buf(need as usize);
        let mut got1 = storage
            .get_ranges_into_vecs(&[(key, tail_start, need)], vec![buf1])
            .await?;
        let pair = got1.pop().unwrap();
        tail_vec = pair.0;
        tail_got = pair.1;
    }
    let meta_slice = &tail_vec[tail_got - 8 - flen as usize..tail_got - 8];
    let md_res = ParquetMetaDataReader::decode_metadata(meta_slice)
        .map_err(|e| Error::Transfer(format!("iceberg read: '{uri}' footer decode: {e}")));
    let cached_tail = if file_size <= FOOTER_TAIL_BYTES * 2 {
        Bytes::copy_from_slice(&tail_vec[..tail_got])
    } else {
        Bytes::new()
    };
    checkin_range_buf(tail_vec);
    let md = Arc::new(md_res?);
    let cached_tail_start = if cached_tail.is_empty() { file_size } else { tail_start };
    {
        let mut fc = footer_cache().lock().unwrap_or_else(|e| e.into_inner());
        if !fc.map.contains_key(&cache_key) {
            let max_entries = if crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20)) {
                64
            } else {
                FOOTER_CACHE_MAX_ENTRIES
            };
            let add_bytes = cached_tail.len();
            while fc.order.len() >= max_entries
                || (add_bytes > 0 && fc.tail_bytes + add_bytes > FOOTER_CACHE_MAX_TAIL_BYTES)
            {
                let Some(old_k) = fc.order.pop_front() else {
                    break;
                };
                if let Some((_, _, old_t)) = fc.map.remove(&old_k) {
                    fc.tail_bytes = fc.tail_bytes.saturating_sub(old_t.len());
                }
            }
            fc.tail_bytes += add_bytes;
            fc.order.push_back(cache_key.clone());
            fc.map.insert(cache_key, (Arc::clone(&md), cached_tail_start, cached_tail.clone()));
        }
    }
    Ok((md, cached_tail_start, cached_tail))
}



/// Map requested Iceberg columns to Parquet leaf column indices.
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

// ============================================================================
// Pure safe-Rust fast-path Parquet page decoder (PLAIN & RLE_DICTIONARY)
// ============================================================================

#[inline(always)]
fn read_uleb128(data: &[u8], pos: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    while *pos < data.len() {
        let b = data[*pos];
        *pos += 1;
        val |= u64::from(b & 0x7F) << shift;
        if b & 0x80 == 0 {
            return Some(val);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
    None
}

/// Decode 1-bit Parquet RLE/bit-packed definition levels (`max_def = 1`) for `num_values` rows.
/// Returns `Ok((all_valid, valid_bits_if_any, non_null_count))`.
/// O(1) zero-allocation fast path when the stream is a single all-1s RLE run (the common case!).
fn decode_def1_stream(stream: &[u8], num_values: usize) -> Result<(bool, Vec<u8>, usize)> {
    if num_values == 0 {
        return Ok((true, Vec::new(), 0));
    }
    // O(1) check: single RLE run of 1s covering all values.
    {
        let mut p = 0usize;
        if let Some(hdr) = read_uleb128(stream, &mut p) {
            if (hdr & 1) == 0 && (hdr >> 1) >= num_values as u64 && p < stream.len() && stream[p] == 1
            {
                return Ok((true, Vec::new(), num_values));
            }
        }
    }

    let mut bits = vec![0u8; num_values.div_ceil(8)];
    let mut out_row = 0usize;
    let mut valid_cnt = 0usize;
    let mut p = 0usize;
    while out_row < num_values {
        let hdr = read_uleb128(stream, &mut p).ok_or_else(|| {
            Error::Transfer("iceberg fast read: truncated RLE def-level header".into())
        })?;
        if (hdr & 1) == 0 {
            let run = ((hdr >> 1) as usize).min(num_values - out_row);
            if p >= stream.len() {
                return Err(Error::Transfer(
                    "iceberg fast read: truncated RLE def-level value".into(),
                ));
            }
            let val = stream[p];
            p += 1;
            if val != 0 {
                // Set `run` bits starting at `out_row`.
                let mut i = out_row;
                let end = out_row + run;
                while i < end && (i & 7) != 0 {
                    bits[i >> 3] |= 1u8 << (i & 7);
                    i += 1;
                }
                while i + 8 <= end {
                    bits[i >> 3] = 0xFF;
                    i += 8;
                }
                while i < end {
                    bits[i >> 3] |= 1u8 << (i & 7);
                    i += 1;
                }
                valid_cnt += run;
            }
            out_row += run;
        } else {
            let groups = (hdr >> 1) as usize;
            let bytes_avail = groups;
            if p + bytes_avail > stream.len() {
                return Err(Error::Transfer(
                    "iceberg fast read: truncated bit-packed def-level bytes".into(),
                ));
            }
            for g in 0..groups {
                if out_row >= num_values {
                    break;
                }
                let byte = stream[p + g];
                let rem = num_values - out_row;
                if (out_row & 7) == 0 && rem >= 8 {
                    bits[out_row >> 3] = byte;
                    valid_cnt += byte.count_ones() as usize;
                    out_row += 8;
                } else {
                    let take = rem.min(8);
                    for bit in 0..take {
                        if (byte >> bit) & 1 == 1 {
                            bits[out_row >> 3] |= 1u8 << (out_row & 7);
                            valid_cnt += 1;
                        }
                        out_row += 1;
                    }
                }
            }
            p += bytes_avail;
        }
    }
    if valid_cnt == num_values {
        Ok((true, Vec::new(), num_values))
    } else {
        Ok((false, bits, valid_cnt))
    }
}

/// Unpack `n_values` dictionary indices from a Parquet RLE/bit-packed hybrid stream
/// (after the 1-byte `bit_width` prefix) into `out` (`out.clear()` is called first).
fn decode_rle_dict_indices(
    stream: &[u8],
    bw: u8,
    n_values: usize,
    out: &mut Vec<u32>,
) -> Result<()> {
    out.clear();
    out.reserve(n_values);
    if n_values == 0 {
        return Ok(());
    }
    if bw == 0 {
        out.resize(n_values, 0);
        return Ok(());
    }
    let bw_usize = bw as usize;
    if bw_usize > 32 {
        return Err(Error::Transfer(format!(
            "iceberg fast read: invalid RLE bit width {bw}"
        )));
    }
    let byte_width = (bw_usize + 7) >> 3;
    let mask: u64 = if bw_usize == 32 {
        0xFFFF_FFFF
    } else {
        (1u64 << bw_usize) - 1
    };
    let mut p = 0usize;
    while out.len() < n_values {
        let hdr = read_uleb128(stream, &mut p).ok_or_else(|| {
            Error::Transfer("iceberg fast read: truncated RLE dict header".into())
        })?;
        if (hdr & 1) == 0 {
            let run = ((hdr >> 1) as usize).min(n_values - out.len());
            if p + byte_width > stream.len() {
                return Err(Error::Transfer(
                    "iceberg fast read: truncated RLE dict value".into(),
                ));
            }
            let mut v = 0u32;
            for b in 0..byte_width {
                v |= u32::from(stream[p + b]) << (b * 8);
            }
            p += byte_width;
            out.resize(out.len() + run, v);
        } else {
            let groups = (hdr >> 1) as usize;
            let total_bytes = groups * bw_usize;
            if p + total_bytes > stream.len() {
                return Err(Error::Transfer(
                    "iceberg fast read: truncated bit-packed dict bytes".into(),
                ));
            }
            let base_p = p;
            p += total_bytes;
            let want_total = (groups * 8).min(n_values - out.len());
            let full_groups = want_total >> 3;
            let rem_tail = want_total & 7;

            if bw_usize == 8 {
                let slice = &stream[base_p..base_p + want_total];
                for &b in slice {
                    out.push(u32::from(b));
                }
            } else if bw_usize == 16 {
                let slice = &stream[base_p..base_p + want_total * 2];
                for ch in slice.chunks_exact(2) {
                    out.push(u32::from(u16::from_le_bytes([ch[0], ch[1]])));
                }
            } else if bw_usize <= 7 {
                let cur = out.len();
                out.resize(cur + want_total, 0);
                let dst = &mut out[cur..cur + want_total];
                let bw2 = bw_usize * 2;
                let bw3 = bw_usize * 3;
                let bw4 = bw_usize * 4;
                let bw5 = bw_usize * 5;
                let bw6 = bw_usize * 6;
                let bw7 = bw_usize * 7;
                for g in 0..full_groups {
                    let off = base_p + g * bw_usize;
                    let w = if off + 8 <= stream.len() {
                        u64::from_le_bytes(stream[off..off + 8].try_into().unwrap())
                    } else {
                        let mut acc = 0u64;
                        for (bi, &byte) in stream[off..off + bw_usize].iter().enumerate() {
                            acc |= u64::from(byte) << (bi * 8);
                        }
                        acc
                    };
                    let d = &mut dst[g * 8..g * 8 + 8];
                    d[0] = (w & mask) as u32;
                    d[1] = ((w >> bw_usize) & mask) as u32;
                    d[2] = ((w >> bw2) & mask) as u32;
                    d[3] = ((w >> bw3) & mask) as u32;
                    d[4] = ((w >> bw4) & mask) as u32;
                    d[5] = ((w >> bw5) & mask) as u32;
                    d[6] = ((w >> bw6) & mask) as u32;
                    d[7] = ((w >> bw7) & mask) as u32;
                }
                if rem_tail > 0 {
                    let off = base_p + full_groups * bw_usize;
                    let mut w = 0u64;
                    for (bi, &byte) in stream[off..off + bw_usize].iter().enumerate() {
                        w |= u64::from(byte) << (bi * 8);
                    }
                    let d = &mut dst[full_groups * 8..];
                    for j in 0..rem_tail {
                        d[j] = ((w >> (bw_usize * j)) & mask) as u32;
                    }
                }
            } else if bw_usize <= 15 {
                let cur = out.len();
                out.resize(cur + want_total, 0);
                let dst = &mut out[cur..cur + want_total];
                let mask128 = (1u128 << bw_usize) - 1;
                let bw2 = bw_usize * 2;
                let bw3 = bw_usize * 3;
                let bw4 = bw_usize * 4;
                let bw5 = bw_usize * 5;
                let bw6 = bw_usize * 6;
                let bw7 = bw_usize * 7;
                for g in 0..full_groups {
                    let off = base_p + g * bw_usize;
                    let w = if off + 16 <= stream.len() {
                        u128::from_le_bytes(stream[off..off + 16].try_into().unwrap())
                    } else {
                        let mut acc = 0u128;
                        for (bi, &byte) in stream[off..off + bw_usize].iter().enumerate() {
                            acc |= u128::from(byte) << (bi * 8);
                        }
                        acc
                    };
                    let d = &mut dst[g * 8..g * 8 + 8];
                    d[0] = (w & mask128) as u32;
                    d[1] = ((w >> bw_usize) & mask128) as u32;
                    d[2] = ((w >> bw2) & mask128) as u32;
                    d[3] = ((w >> bw3) & mask128) as u32;
                    d[4] = ((w >> bw4) & mask128) as u32;
                    d[5] = ((w >> bw5) & mask128) as u32;
                    d[6] = ((w >> bw6) & mask128) as u32;
                    d[7] = ((w >> bw7) & mask128) as u32;
                }
                if rem_tail > 0 {
                    let off = base_p + full_groups * bw_usize;
                    let mut w = 0u128;
                    for (bi, &byte) in stream[off..off + bw_usize].iter().enumerate() {
                        w |= u128::from(byte) << (bi * 8);
                    }
                    let d = &mut dst[full_groups * 8..];
                    for j in 0..rem_tail {
                        d[j] = ((w >> (bw_usize * j)) & mask128) as u32;
                    }
                }
            } else {
                // Generic 17..=32-bit unpacker
                let mut bit_buf = 0u64;
                let mut bit_cnt = 0usize;
                let mut bp = base_p;
                for _ in 0..want_total {
                    while bit_cnt < bw_usize {
                        bit_buf |= u64::from(stream[bp]) << bit_cnt;
                        bp += 1;
                        bit_cnt += 8;
                    }
                    out.push((bit_buf & mask) as u32);
                    bit_buf >>= bw_usize;
                    bit_cnt -= bw_usize;
                }
            }
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum FastKind {
    Bool,
    I32,
    I64 {
        from_i32: bool,
        ts_mul: i64,
        ts_div: i64,
    },
    F32,
    F64 {
        from_f32: bool,
    },
    Dec128 {
        phys: DecPhys,
        rescale: Option<i128>,
    },
    Utf8,
    Bin,
}

#[derive(Clone, Copy)]
enum DecPhys {
    I32,
    I64,
    Flba(usize),
}

enum FastDict {
    None,
    I32(Vec<i32>),
    I64(Vec<i64>),
    F32(Vec<f32>),
    F64(Vec<f64>),
    Dec128(Vec<i128>),
    Bytes { offsets: Vec<u32>, data: Vec<u8> },
}

/// Backing byte buffer for a decoded Parquet page: zero-copy `Bytes` for uncompressed pages,
/// or a warm reusable `Vec<u8>` checked out from `DECOMP_BUF_POOL` for Snappy/Zstd pages
/// (eliminates 24,000+ fresh `675 KiB` `mmap`/`clear_page_erms`/`munmap` syscalls per query!).
enum PageBuf {
    Shared(Bytes),
    Pooled {
        buf: Arc<PooledRangeBuf>,
        off: usize,
        len: usize,
    },
    Owned {
        buf: Vec<u8>,
        len: usize,
    },
}

impl PageBuf {
    #[inline]
    fn slice_sub(&self, rel_start: usize, rel_len: usize) -> PageBuf {
        match self {
            PageBuf::Shared(b) => PageBuf::Shared(b.slice(rel_start..rel_start + rel_len)),
            PageBuf::Pooled { buf, off, .. } => PageBuf::Pooled {
                buf: Arc::clone(buf),
                off: *off + rel_start,
                len: rel_len,
            },
            PageBuf::Owned { buf, len } => {
                let end = (rel_start + rel_len).min(*len);
                PageBuf::Shared(Bytes::copy_from_slice(&buf[rel_start..end]))
            }
        }
    }
}

impl std::ops::Deref for PageBuf {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &[u8] {
        match self {
            PageBuf::Shared(b) => b.as_ref(),
            PageBuf::Pooled { buf, off, len } => &buf.buf[*off..*off + *len],
            PageBuf::Owned { buf, len } => &buf[..*len],
        }
    }
}

const DECOMP_POOL_MAX_SLOTS: usize = 10;
const DECOMP_POOL_MAX_CAP: usize = 2 << 20;

fn decomp_pool() -> &'static std::sync::Mutex<Vec<Vec<u8>>> {
    static POOL: std::sync::OnceLock<std::sync::Mutex<Vec<Vec<u8>>>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| std::sync::Mutex::new(Vec::with_capacity(DECOMP_POOL_MAX_SLOTS)))
}

fn checkout_decomp_buf() -> Vec<u8> {
    decomp_pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .pop()
        .unwrap_or_default()
}

/// Keep `v`'s initialized `len` intact on checkin so subsequent Snappy decompressions
/// NEVER repeat `Vec::resize(131_072, 0)` (`18.9 GB` of `memset(0)` eliminated!).
fn checkin_decomp_buf(v: Vec<u8>) {
    if v.capacity() == 0 || v.capacity() > DECOMP_POOL_MAX_CAP {
        return;
    }
    let max_slots = if crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20)) {
        if v.capacity() <= (256 << 10) { 16 } else { 4 }
    } else {
        DECOMP_POOL_MAX_SLOTS
    };
    let mut pool = decomp_pool().lock().unwrap_or_else(|e| e.into_inner());
    if pool.len() < max_slots {
        pool.push(v);
    }
}

fn trim_decomp_buf_pool(keep: usize) {
    let mut pool = decomp_pool().lock().unwrap_or_else(|e| e.into_inner());
    pool.truncate(keep);
}

const ID_SCRATCH_POOL_MAX_SLOTS: usize = 10;
const ID_SCRATCH_POOL_MAX_CAP: usize = 131_072;

fn id_scratch_pool() -> &'static std::sync::Mutex<Vec<Vec<u32>>> {
    static POOL: std::sync::OnceLock<std::sync::Mutex<Vec<Vec<u32>>>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| std::sync::Mutex::new(Vec::with_capacity(ID_SCRATCH_POOL_MAX_SLOTS)))
}

fn checkout_id_scratch() -> Vec<u32> {
    id_scratch_pool()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .pop()
        .unwrap_or_default()
}

fn checkin_id_scratch(mut v: Vec<u32>) {
    if v.capacity() == 0 || v.capacity() > ID_SCRATCH_POOL_MAX_CAP {
        return;
    }
    v.clear();
    let mut pool = id_scratch_pool().lock().unwrap_or_else(|e| e.into_inner());
    if pool.len() < ID_SCRATCH_POOL_MAX_SLOTS {
        pool.push(v);
    }
}

/// Pure safe-Rust (`#![forbid(unsafe_code)]`) raw Snappy block decompressor writing directly
/// into an already-initialized slice `out` (zero `memset(0)`, zero `Box<dyn Codec>` heap alloc!).
#[allow(dead_code)]
fn decompress_snappy_raw(input: &[u8], out: &mut [u8]) -> Result<usize> {
    let mut ip = 0usize;
    let mut ulen = 0usize;
    let mut shift = 0u32;
    loop {
        if ip >= input.len() || shift >= 35 {
            return Err(Error::Transfer("iceberg fast read: truncated snappy varint".into()));
        }
        let b = input[ip];
        ip += 1;
        ulen |= ((b & 0x7F) as usize) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
    }
    if ulen > out.len() {
        return Err(Error::Transfer(format!(
            "iceberg fast read: snappy uncompressed len {ulen} > dst {}",
            out.len()
        )));
    }
    let in_len = input.len();
    let mut op = 0usize;
    while ip < in_len {
        let tag = input[ip];
        ip += 1;
        match tag & 0b11 {
            0 => {
                // Literal
                let mut len = (tag >> 2) as usize;
                if len < 60 {
                    len += 1;
                } else {
                    let extra = len - 59;
                    if ip + extra > in_len {
                        return Err(Error::Transfer("iceberg fast read: truncated snappy literal len".into()));
                    }
                    let mut v = 0usize;
                    for j in 0..extra {
                        v |= (input[ip + j] as usize) << (j * 8);
                    }
                    ip += extra;
                    len = v + 1;
                }
                if ip + len > in_len || op + len > ulen {
                    return Err(Error::Transfer("iceberg fast read: snappy literal out of bounds".into()));
                }
                if len <= 16 && ip + 16 <= in_len && op + 16 <= ulen {
                    out[op..op + 16].copy_from_slice(&input[ip..ip + 16]);
                } else {
                    out[op..op + len].copy_from_slice(&input[ip..ip + len]);
                }
                ip += len;
                op += len;
            }
            1 => {
                // Copy with 1-byte offset (len 4..=11)
                if ip >= in_len {
                    return Err(Error::Transfer("iceberg fast read: truncated snappy copy1".into()));
                }
                let len = 4 + (((tag >> 2) & 0x07) as usize);
                let offset = (((tag & 0xE0) as usize) << 3) | (input[ip] as usize);
                ip += 1;
                if offset == 0 || offset > op || op + len > ulen {
                    return Err(Error::Transfer("iceberg fast read: snappy copy1 out of bounds".into()));
                }
                let src = op - offset;
                if offset >= 16 && op + 16 <= ulen {
                    out.copy_within(src..src + 16, op);
                } else if offset >= len {
                    out.copy_within(src..src + len, op);
                } else if offset == 1 {
                    let b = out[src];
                    out[op..op + len].fill(b);
                } else {
                    let mut done = 0usize;
                    while done < len {
                        if done == 0 {
                            let step = offset.min(len);
                            out.copy_within(src..src + step, op);
                            done = step;
                        } else {
                            let step = done.min(len - done);
                            out.copy_within(op..op + step, op + done);
                            done += step;
                        }
                    }
                }
                op += len;
            }
            2 => {
                // Copy with 2-byte offset (len 1..=64)
                if ip + 2 > in_len {
                    return Err(Error::Transfer("iceberg fast read: truncated snappy copy2".into()));
                }
                let len = 1 + ((tag >> 2) as usize);
                let offset = u16::from_le_bytes([input[ip], input[ip + 1]]) as usize;
                ip += 2;
                if offset == 0 || offset > op || op + len > ulen {
                    return Err(Error::Transfer("iceberg fast read: snappy copy2 out of bounds".into()));
                }
                let src = op - offset;
                if offset >= len {
                    out.copy_within(src..src + len, op);
                } else if offset == 1 {
                    let b = out[src];
                    out[op..op + len].fill(b);
                } else {
                    let mut done = offset.min(len);
                    out.copy_within(src..src + done, op);
                    while done < len {
                        let step = done.min(len - done);
                        out.copy_within(op..op + step, op + done);
                        done += step;
                    }
                }
                op += len;
            }
            _ => {
                // Copy with 4-byte offset (len 1..=64)
                if ip + 4 > in_len {
                    return Err(Error::Transfer("iceberg fast read: truncated snappy copy4".into()));
                }
                let len = 1 + ((tag >> 2) as usize);
                let offset =
                    u32::from_le_bytes([input[ip], input[ip + 1], input[ip + 2], input[ip + 3]])
                        as usize;
                ip += 4;
                if offset == 0 || offset > op || op + len > ulen {
                    return Err(Error::Transfer("iceberg fast read: snappy copy4 out of bounds".into()));
                }
                let src = op - offset;
                if offset >= len {
                    out.copy_within(src..src + len, op);
                } else if offset == 1 {
                    let b = out[src];
                    out[op..op + len].fill(b);
                } else {
                    let mut done = offset.min(len);
                    out.copy_within(src..src + done, op);
                    while done < len {
                        let step = done.min(len - done);
                        out.copy_within(op..op + step, op + done);
                        done += step;
                    }
                }
                op += len;
            }
        }
    }
    if op != ulen {
        return Err(Error::Transfer(format!(
            "iceberg fast read: snappy short output ({op} != {ulen})"
        )));
    }
    Ok(ulen)
}

#[inline]
fn try_single_bitpacked_dict(stream: &[u8], bw: u8, n_values: usize) -> Option<usize> {
    if n_values == 0 || bw == 0 || bw > 25 {
        return None;
    }
    let mut p = 0usize;
    let hdr = read_uleb128(stream, &mut p)?;
    if (hdr & 1) == 0 {
        return None;
    }
    let groups = (hdr >> 1) as usize;
    let total_bytes = groups.checked_mul(bw as usize)?;
    if groups.saturating_mul(8) >= n_values && p.checked_add(total_bytes)? <= stream.len() {
        Some(p)
    } else {
        None
    }
}

/// Recognizes Arrow-rs's standard 504-value-per-block pure bit-packed RLE dictionary stream
/// (`0x7F` header = 63 groups of 8 values, constant byte stride `1 + 63 * bw`, plus optional
/// final tail block). Verification scans ~260 header bytes (~80 ns per 131K page) and enables
/// O(1) random access for sparse gated probes and zero-`Vec<u32>` dense decoding.
#[inline]
fn try_chunked_bitpacked_dict(stream: &[u8], bw: u8, n_values: usize) -> Option<(u16, u8, u8, u16)> {
    if n_values == 0 || bw == 0 || bw > 25 || stream.is_empty() {
        return None;
    }
    if stream.len() >= 2 && stream[0] == 0x81 && stream[1] == 0x01 {
        let stride = 2usize + 64 * (bw as usize);
        let full_blocks = n_values / 512;
        if full_blocks == 0 {
            return None;
        }
        let rem = n_values % 512;
        let tail_groups = rem.div_ceil(8);
        let tail_hdr_len: usize = if rem == 0 {
            0
        } else if tail_groups <= 63 {
            1
        } else {
            2
        };
        let need_len = full_blocks
            .checked_mul(stride)?
            .checked_add(if rem > 0 { tail_hdr_len + tail_groups * (bw as usize) } else { 0 })?;
        if need_len > stream.len() {
            return None;
        }
        for b in 0..full_blocks {
            let off = b * stride;
            if stream[off] != 0x81 || stream[off + 1] != 0x01 {
                return None;
            }
        }
        if rem > 0 {
            let toff = full_blocks * stride;
            if tail_hdr_len == 1 {
                let expect_tail = ((tail_groups as u8) << 1) | 1;
                if stream[toff] != expect_tail {
                    return None;
                }
            } else if stream[toff] != 0x81 || stream[toff + 1] != 0x01 {
                return None;
            }
        }
        let st = u16::try_from(stride).ok()?;
        Some((512, 2, tail_hdr_len as u8, st))
    } else if stream[0] == 0x7F {
        let st = try_chunked_504_bitpacked_dict(stream, bw, n_values)?;
        let tail_hdr_len: u8 = if n_values % 504 > 0 { 1 } else { 0 };
        Some((504, 1, tail_hdr_len, st))
    } else {
        None
    }
}

#[inline]
fn try_chunked_504_bitpacked_dict(stream: &[u8], bw: u8, n_values: usize) -> Option<u16> {
    if n_values == 0 || bw == 0 || bw > 25 {
        return None;
    }
    let stride = 1usize + 63 * (bw as usize);
    let full_blocks = n_values / 504;
    let rem = n_values % 504;
    let tail_groups = rem.div_ceil(8);
    let need_len = full_blocks
        .checked_mul(stride)?
        .checked_add(if rem > 0 { 1 + tail_groups * (bw as usize) } else { 0 })?;
    if need_len > stream.len() {
        return None;
    }
    for b in 0..full_blocks {
        if stream[b * stride] != 0x7F {
            return None;
        }
    }
    if rem > 0 {
        let expect_tail = ((tail_groups as u8) << 1) | 1;
        if stream[full_blocks * stride] != expect_tail {
            return None;
        }
    }
    u16::try_from(stride).ok()
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn extract_chunked_id(
    stream: &[u8],
    bw: usize,
    mask: u64,
    block_vals: usize,
    full_blocks: usize,
    hdr_len: usize,
    tail_hdr_len: usize,
    stride: usize,
    idx: usize,
) -> usize {
    let (blk, in_blk) = if block_vals == 512 {
        (idx >> 9, idx & 511)
    } else {
        (idx / block_vals, idx % block_vals)
    };
    let hlen = if blk < full_blocks { hdr_len } else { tail_hdr_len };
    extract_bitpacked_id(&stream[blk * stride + hlen..], bw, mask, in_blk)
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn decode_chunked_bitpacked_to_slice<T: Copy>(
    stream: &[u8],
    bw: usize,
    block_vals: usize,
    full_blocks: usize,
    hdr_len: usize,
    tail_hdr_len: usize,
    stride: usize,
    dict: &[T],
    start_idx: usize,
    count: usize,
    out: &mut Vec<T>,
) {
    out.reserve(count);
    let mut cur = start_idx;
    let mut rem = count;
    while rem > 0 {
        let (blk, in_blk) = if block_vals == 512 {
            (cur >> 9, cur & 511)
        } else {
            (cur / block_vals, cur % block_vals)
        };
        let take = rem.min(block_vals - in_blk);
        let hlen = if blk < full_blocks { hdr_len } else { tail_hdr_len };
        decode_bitpacked_to_slice(&stream[blk * stride + hlen..], bw, dict, in_blk, take, out);
        cur += take;
        rem -= take;
    }
}

#[inline(always)]
fn extract_bitpacked_id(pack: &[u8], bw: usize, mask: u64, idx: usize) -> usize {
    let bit_off = idx * bw;
    let byte_off = bit_off >> 3;
    let bit_shift = bit_off & 7;
    if byte_off + 8 <= pack.len() {
        let w = u64::from_le_bytes(pack[byte_off..byte_off + 8].try_into().unwrap());
        ((w >> bit_shift) & mask) as usize
    } else {
        let mut w = 0u64;
        for (i, &b) in pack[byte_off..].iter().enumerate() {
            w |= u64::from(b) << (i * 8);
        }
        ((w >> bit_shift) & mask) as usize
    }
}

#[inline]
fn decode_bitpacked_to_slice<T: Copy>(
    pack: &[u8],
    bw: usize,
    dict: &[T],
    start_idx: usize,
    count: usize,
    out: &mut Vec<T>,
) {
    if count == 0 {
        return;
    }
    let mask: u64 = (1u64 << bw) - 1;
    let mut idx = start_idx;
    let end = start_idx + count;
    // Align to multiple of 8 for 8-wide unrolled u64/u128 decode
    while idx < end && (idx & 7) != 0 {
        let id = extract_bitpacked_id(pack, bw, mask, idx);
        out.push(dict[id]);
        idx += 1;
    }
    if bw <= 15 && idx + 8 <= end {
        let mask128 = mask as u128;
        let (bw2, bw3, bw4, bw5, bw6, bw7) = (bw * 2, bw * 3, bw * 4, bw * 5, bw * 6, bw * 7);
        while idx + 8 <= end {
            let off = (idx >> 3) * bw;
            if off + 16 <= pack.len() {
                let w = u128::from_le_bytes(pack[off..off + 16].try_into().unwrap());
                out.extend_from_slice(&[
                    dict[(w & mask128) as usize],
                    dict[((w >> bw) & mask128) as usize],
                    dict[((w >> bw2) & mask128) as usize],
                    dict[((w >> bw3) & mask128) as usize],
                    dict[((w >> bw4) & mask128) as usize],
                    dict[((w >> bw5) & mask128) as usize],
                    dict[((w >> bw6) & mask128) as usize],
                    dict[((w >> bw7) & mask128) as usize],
                ]);
                idx += 8;
            } else {
                break;
            }
        }
    }
    while idx < end {
        let id = extract_bitpacked_id(pack, bw, mask, idx);
        out.push(dict[id]);
        idx += 1;
    }
}

#[derive(Debug, Clone, Copy)]
enum RawPageKind {
    DataV1 { num_values: usize, encoding: Encoding },
    Dict { num_values: usize },
    DataV2 {
        num_values: usize,
        num_nulls: usize,
        encoding: Encoding,
        def_len: usize,
        rep_len: usize,
        is_compressed: bool,
    },
    Index,
}

#[derive(Debug, Clone, Copy)]
struct RawPageHeader {
    kind: RawPageKind,
    uncompressed_size: usize,
    compressed_size: usize,
}

fn ct_read_uvarint(data: &[u8], pos: &mut usize) -> Result<u64> {
    read_uleb128(data, pos)
        .ok_or_else(|| Error::Transfer("iceberg fast read: truncated compact thrift varint".into()))
}

fn ct_read_zigzag_i32(data: &[u8], pos: &mut usize) -> Result<i32> {
    let u = ct_read_uvarint(data, pos)? as u32;
    Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
}

fn ct_read_zigzag_i16(data: &[u8], pos: &mut usize) -> Result<i16> {
    let u = ct_read_uvarint(data, pos)? as u16;
    Ok(((u >> 1) as i16) ^ -((u & 1) as i16))
}

fn ct_skip_value(data: &[u8], pos: &mut usize, ttype: u8, in_struct: bool, depth: u8) -> Result<()> {
    if depth > 16 {
        return Err(Error::Transfer("iceberg fast read: thrift nesting too deep".into()));
    }
    match ttype {
        1 | 2 => {
            if !in_struct {
                if *pos >= data.len() {
                    return Err(Error::Transfer("iceberg fast read: truncated thrift bool".into()));
                }
                *pos += 1;
            }
        }
        3 => {
            if *pos >= data.len() {
                return Err(Error::Transfer("iceberg fast read: truncated thrift byte".into()));
            }
            *pos += 1;
        }
        4 | 5 | 6 => {
            let _ = ct_read_uvarint(data, pos)?;
        }
        7 => {
            if *pos + 8 > data.len() {
                return Err(Error::Transfer("iceberg fast read: truncated thrift double".into()));
            }
            *pos += 8;
        }
        8 => {
            let len = ct_read_uvarint(data, pos)? as usize;
            if *pos + len > data.len() {
                return Err(Error::Transfer("iceberg fast read: truncated thrift binary".into()));
            }
            *pos += len;
        }
        9 | 10 => {
            if *pos >= data.len() {
                return Err(Error::Transfer("iceberg fast read: truncated thrift list".into()));
            }
            let h = data[*pos];
            *pos += 1;
            let elem_type = h & 0x0F;
            let size = if (h >> 4) == 15 {
                ct_read_uvarint(data, pos)? as usize
            } else {
                (h >> 4) as usize
            };
            for _ in 0..size {
                ct_skip_value(data, pos, elem_type, false, depth + 1)?;
            }
        }
        11 => {
            let size = ct_read_uvarint(data, pos)? as usize;
            if size > 0 {
                if *pos >= data.len() {
                    return Err(Error::Transfer("iceberg fast read: truncated thrift map".into()));
                }
                let kv = data[*pos];
                *pos += 1;
                let kt = kv >> 4;
                let vt = kv & 0x0F;
                for _ in 0..size {
                    ct_skip_value(data, pos, kt, false, depth + 1)?;
                    ct_skip_value(data, pos, vt, false, depth + 1)?;
                }
            }
        }
        12 => {
            let mut last_fid = 0i16;
            loop {
                if *pos >= data.len() {
                    return Err(Error::Transfer("iceberg fast read: truncated thrift struct".into()));
                }
                let b = data[*pos];
                *pos += 1;
                if b == 0 {
                    break;
                }
                let ftype = b & 0x0F;
                let delta = (b >> 4) as i16;
                last_fid = if delta != 0 {
                    last_fid + delta
                } else {
                    ct_read_zigzag_i16(data, pos)?
                };
                let _ = last_fid;
                ct_skip_value(data, pos, ftype, true, depth + 1)?;
            }
        }
        other => {
            return Err(Error::Transfer(format!(
                "iceberg fast read: unknown compact thrift type {other}"
            )));
        }
    }
    Ok(())
}

fn ct_encoding(v: i32) -> Result<Encoding> {
    match v {
        0 => Ok(Encoding::PLAIN),
        2 => Ok(Encoding::PLAIN_DICTIONARY),
        3 => Ok(Encoding::RLE),
        4 => {
            #[allow(deprecated)]
            Ok(Encoding::BIT_PACKED)
        }
        5 => Ok(Encoding::DELTA_BINARY_PACKED),
        6 => Ok(Encoding::DELTA_LENGTH_BYTE_ARRAY),
        7 => Ok(Encoding::DELTA_BYTE_ARRAY),
        8 => Ok(Encoding::RLE_DICTIONARY),
        9 => Ok(Encoding::BYTE_STREAM_SPLIT),
        other => Err(Error::Transfer(format!(
            "iceberg fast read: unknown parquet encoding {other}"
        ))),
    }
}

/// Zero-allocation Parquet Compact Thrift `PageHeader` parser (skips `statistics` in-place!).
fn parse_compact_thrift_page_header(data: &[u8]) -> Result<(usize, RawPageHeader)> {
    let mut pos = 0usize;
    let mut last_fid = 0i16;
    let mut page_type: Option<i32> = None;
    let mut uncomp_sz: Option<i32> = None;
    let mut comp_sz: Option<i32> = None;
    let mut v1_hdr: Option<(usize, Encoding)> = None;
    let mut dict_hdr: Option<usize> = None;
    let mut v2_hdr: Option<(usize, usize, Encoding, usize, usize, bool)> = None;

    loop {
        if pos >= data.len() {
            return Err(Error::Transfer("iceberg fast read: truncated PageHeader".into()));
        }
        let b = data[pos];
        pos += 1;
        if b == 0 {
            break;
        }
        let ftype = b & 0x0F;
        let delta = (b >> 4) as i16;
        let fid = if delta != 0 {
            last_fid + delta
        } else {
            ct_read_zigzag_i16(data, &mut pos)?
        };
        last_fid = fid;
        match (fid, ftype) {
            (1, 5) => page_type = Some(ct_read_zigzag_i32(data, &mut pos)?),
            (2, 5) => uncomp_sz = Some(ct_read_zigzag_i32(data, &mut pos)?),
            (3, 5) => comp_sz = Some(ct_read_zigzag_i32(data, &mut pos)?),
            (5, 12) => {
                // DataPageHeader: 1:num_values, 2:encoding, 3:def_enc, 4:rep_enc, 5:stats
                let mut l2 = 0i16;
                let mut nv = 0i32;
                let mut enc = 0i32;
                loop {
                    if pos >= data.len() {
                        return Err(Error::Transfer("iceberg fast read: truncated DataPageHeader".into()));
                    }
                    let sb = data[pos];
                    pos += 1;
                    if sb == 0 {
                        break;
                    }
                    let st = sb & 0x0F;
                    let sd = (sb >> 4) as i16;
                    let sf = if sd != 0 { l2 + sd } else { ct_read_zigzag_i16(data, &mut pos)? };
                    l2 = sf;
                    match (sf, st) {
                        (1, 5) => nv = ct_read_zigzag_i32(data, &mut pos)?,
                        (2, 5) => enc = ct_read_zigzag_i32(data, &mut pos)?,
                        _ => ct_skip_value(data, &mut pos, st, true, 1)?,
                    }
                }
                v1_hdr = Some((nv.max(0) as usize, ct_encoding(enc)?));
            }
            (7, 12) => {
                // DictionaryPageHeader: 1:num_values, 2:encoding, 3:is_sorted
                let mut l2 = 0i16;
                let mut nv = 0i32;
                loop {
                    if pos >= data.len() {
                        return Err(Error::Transfer("iceberg fast read: truncated DictPageHeader".into()));
                    }
                    let sb = data[pos];
                    pos += 1;
                    if sb == 0 {
                        break;
                    }
                    let st = sb & 0x0F;
                    let sd = (sb >> 4) as i16;
                    let sf = if sd != 0 { l2 + sd } else { ct_read_zigzag_i16(data, &mut pos)? };
                    l2 = sf;
                    match (sf, st) {
                        (1, 5) => nv = ct_read_zigzag_i32(data, &mut pos)?,
                        _ => ct_skip_value(data, &mut pos, st, true, 1)?,
                    }
                }
                dict_hdr = Some(nv.max(0) as usize);
            }
            (8, 12) => {
                // DataPageHeaderV2: 1:num_values, 2:num_nulls, 3:num_rows, 4:encoding, 5:def_len, 6:rep_len, 7:is_compressed
                let mut l2 = 0i16;
                let mut nv = 0i32;
                let mut nn = 0i32;
                let mut enc = 0i32;
                let mut dlen = 0i32;
                let mut rlen = 0i32;
                let mut is_comp = true;
                loop {
                    if pos >= data.len() {
                        return Err(Error::Transfer("iceberg fast read: truncated DataPageHeaderV2".into()));
                    }
                    let sb = data[pos];
                    pos += 1;
                    if sb == 0 {
                        break;
                    }
                    let st = sb & 0x0F;
                    let sd = (sb >> 4) as i16;
                    let sf = if sd != 0 { l2 + sd } else { ct_read_zigzag_i16(data, &mut pos)? };
                    l2 = sf;
                    match (sf, st) {
                        (1, 5) => nv = ct_read_zigzag_i32(data, &mut pos)?,
                        (2, 5) => nn = ct_read_zigzag_i32(data, &mut pos)?,
                        (4, 5) => enc = ct_read_zigzag_i32(data, &mut pos)?,
                        (5, 5) => dlen = ct_read_zigzag_i32(data, &mut pos)?,
                        (6, 5) => rlen = ct_read_zigzag_i32(data, &mut pos)?,
                        (7, 1) => is_comp = true,
                        (7, 2) => is_comp = false,
                        _ => ct_skip_value(data, &mut pos, st, true, 1)?,
                    }
                }
                v2_hdr = Some((
                    nv.max(0) as usize,
                    nn.max(0) as usize,
                    ct_encoding(enc)?,
                    dlen.max(0) as usize,
                    rlen.max(0) as usize,
                    is_comp,
                ));
            }
            _ => ct_skip_value(data, &mut pos, ftype, true, 1)?,
        }
    }

    let ulen = uncomp_sz
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| Error::Transfer("iceberg fast read: invalid uncompressed_page_size".into()))?;
    let clen = comp_sz
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| Error::Transfer("iceberg fast read: invalid compressed_page_size".into()))?;
    let kind = match page_type {
        Some(0) => {
            let (num_values, encoding) = v1_hdr.ok_or_else(|| {
                Error::Transfer("iceberg fast read: missing DataPageHeader".into())
            })?;
            RawPageKind::DataV1 { num_values, encoding }
        }
        Some(1) => RawPageKind::Index,
        Some(2) => {
            let num_values = dict_hdr.ok_or_else(|| {
                Error::Transfer("iceberg fast read: missing DictionaryPageHeader".into())
            })?;
            RawPageKind::Dict { num_values }
        }
        Some(3) => {
            let (num_values, num_nulls, encoding, def_len, rep_len, is_compressed) = v2_hdr
                .ok_or_else(|| {
                    Error::Transfer("iceberg fast read: missing DataPageHeaderV2".into())
                })?;
            RawPageKind::DataV2 {
                num_values,
                num_nulls,
                encoding,
                def_len,
                rep_len,
                is_compressed,
            }
        }
        other => {
            return Err(Error::Transfer(format!(
                "iceberg fast read: unsupported PageType {other:?}"
            )));
        }
    };
    Ok((
        pos,
        RawPageHeader {
            kind,
            uncompressed_size: ulen,
            compressed_size: clen,
        },
    ))
}

enum FastPage {
    Dict {
        buf: PageBuf,
        num_values: usize,
    },
    DataV1 {
        buf: PageBuf,
        num_values: usize,
        encoding: Encoding,
    },
    DataV2 {
        buf: PageBuf,
        num_values: usize,
        num_nulls: usize,
        encoding: Encoding,
        def_len: usize,
        rep_len: usize,
    },
}

struct SlicePageCursor {
    chunk: PageBuf,
    pos: usize,
    compression: Compression,
    decompressor: Option<Box<dyn Codec>>,
    peeked: Option<(usize, RawPageHeader)>,
    pages_skipped: usize,
}

impl SlicePageCursor {
    fn try_new(chunk: Bytes, compression: Compression) -> Result<Self> {
        Self::try_new_buf(PageBuf::Shared(chunk), compression)
    }

    fn try_new_buf(chunk: PageBuf, compression: Compression) -> Result<Self> {
        let decompressor = match compression {
            Compression::UNCOMPRESSED | Compression::SNAPPY => None,
            other => create_codec(other, &CodecOptions::default())
                .map_err(|e| Error::Transfer(format!("iceberg fast read codec {other:?}: {e}")))?,
        };
        Ok(Self {
            chunk,
            pos: 0,
            compression,
            decompressor,
            peeked: None,
            pages_skipped: 0,
        })
    }

    fn peek_header(&mut self) -> Result<Option<(usize, RawPageHeader)>> {
        loop {
            if let Some(p) = self.peeked {
                return Ok(Some(p));
            }
            if self.pos >= self.chunk.len() {
                return Ok(None);
            }
            let (hdr_len, hdr) = parse_compact_thrift_page_header(&self.chunk[self.pos..])?;
            if matches!(hdr.kind, RawPageKind::Index) {
                let end = self.pos + hdr_len + hdr.compressed_size;
                if end > self.chunk.len() {
                    return Err(Error::Transfer("iceberg fast read: truncated IndexPage".into()));
                }
                self.pos = end;
                continue;
            }
            self.peeked = Some((hdr_len, hdr));
            return Ok(Some((hdr_len, hdr)));
        }
    }

    /// If the next unread page is a data page (NOT a dictionary page!) and has `num_values <= max_rows`,
    /// skip it in O(1) without decompressing or decoding RLE indices!
    fn try_skip_data_page(&mut self, max_rows: usize) -> Result<Option<usize>> {
        let Some((hdr_len, hdr)) = self.peek_header()? else {
            return Ok(None);
        };
        let nv = match hdr.kind {
            RawPageKind::DataV1 { num_values, .. } | RawPageKind::DataV2 { num_values, .. } => {
                num_values
            }
            RawPageKind::Dict { .. } | RawPageKind::Index => return Ok(None),
        };
        if nv > max_rows {
            return Ok(None);
        }
        let end = self.pos + hdr_len + hdr.compressed_size;
        if end > self.chunk.len() {
            return Err(Error::Transfer("iceberg fast read: truncated skipped page".into()));
        }
        self.pos = end;
        self.peeked = None;
        self.pages_skipped += 1;
        Ok(Some(nv))
    }

    fn next_page(&mut self, scratch: &mut Vec<u8>) -> Result<Option<FastPage>> {
        let Some((hdr_len, hdr)) = self.peek_header()? else {
            return Ok(None);
        };
        self.peeked = None;
        let payload_start = self.pos + hdr_len;
        let payload_end = payload_start + hdr.compressed_size;
        if payload_end > self.chunk.len() {
            return Err(Error::Transfer("iceberg fast read: truncated page payload".into()));
        }
        self.pos = payload_end;

        let uncomp_prefix = match hdr.kind {
            RawPageKind::DataV2 { def_len, rep_len, .. } => rep_len + def_len,
            _ => 0,
        };
        let has_comp = !matches!(self.compression, Compression::UNCOMPRESSED);
        let needs_decomp = match hdr.kind {
            RawPageKind::DataV2 { is_compressed, .. } => is_compressed && has_comp,
            _ => has_comp,
        };
        let buf = if needs_decomp {
            let raw = &self.chunk[payload_start..payload_end];
            if uncomp_prefix > raw.len() || uncomp_prefix > hdr.uncompressed_size {
                return Err(Error::Transfer("iceberg fast read: corrupt v2 prefix length".into()));
            }
            if matches!(self.compression, Compression::SNAPPY) {
                if scratch.len() < hdr.uncompressed_size {
                    let target = hdr.uncompressed_size.max(256 * 1024);
                    scratch.resize(target, 0);
                }
                if uncomp_prefix > 0 {
                    scratch[..uncomp_prefix].copy_from_slice(&raw[..uncomp_prefix]);
                }
                let got = snappy_raw_decompress_into(
                    &raw[uncomp_prefix..],
                    &mut scratch[uncomp_prefix..hdr.uncompressed_size],
                )?;
                if uncomp_prefix + got != hdr.uncompressed_size {
                    return Err(Error::Transfer(format!(
                        "iceberg fast read: decompressed size mismatch ({} != {})",
                        uncomp_prefix + got,
                        hdr.uncompressed_size
                    )));
                }
                PageBuf::Owned {
                    buf: std::mem::take(scratch),
                    len: hdr.uncompressed_size,
                }
            } else {
                scratch.clear();
                if scratch.capacity() < hdr.uncompressed_size {
                    let target = hdr.uncompressed_size.max(164 * 1024);
                    scratch.reserve_exact(target - scratch.len());
                }
                if uncomp_prefix > 0 {
                    scratch.extend_from_slice(&raw[..uncomp_prefix]);
                }
                let codec = self.decompressor.as_mut().unwrap();
                codec
                    .decompress(
                        &raw[uncomp_prefix..],
                        scratch,
                        Some(hdr.uncompressed_size - uncomp_prefix),
                    )
                    .map_err(|e| Error::Transfer(format!("iceberg fast read decompress: {e}")))?;
                if scratch.len() != hdr.uncompressed_size {
                    return Err(Error::Transfer(format!(
                        "iceberg fast read: decompressed size mismatch ({} != {})",
                        scratch.len(),
                        hdr.uncompressed_size
                    )));
                }
                PageBuf::Owned {
                    buf: std::mem::take(scratch),
                    len: hdr.uncompressed_size,
                }
            }
        } else {
            self.chunk.slice_sub(payload_start, payload_end - payload_start)
        };

        Ok(Some(match hdr.kind {
            RawPageKind::Dict { num_values } => FastPage::Dict { buf, num_values },
            RawPageKind::DataV1 { num_values, encoding } => FastPage::DataV1 {
                buf,
                num_values,
                encoding,
            },
            RawPageKind::DataV2 {
                num_values,
                num_nulls,
                encoding,
                def_len,
                rep_len,
                ..
            } => FastPage::DataV2 {
                buf,
                num_values,
                num_nulls,
                encoding,
                def_len,
                rep_len,
            },
            RawPageKind::Index => unreachable!(),
        }))
    }
}

enum PageSource {
    Slice(SlicePageCursor),
    Generic(Box<dyn PageReader>),
}

enum PagePayload {
    Plain { buf: PageBuf, start: usize },
    DictIds { ids: Vec<u32> },
    BitPackedDict { buf: PageBuf, pack_start: usize, bw: u8 },
    ChunkedBitPackedDict { buf: PageBuf, stream_start: usize, bw: u8, block_vals: u16, full_blocks: u32, hdr_len: u8, tail_hdr_len: u8, stride: u16 },
    RawRleDict { buf: PageBuf, stream_start: usize, bw: u8, n_values: usize },
    BoolBits { bits: Vec<u8> },
}

struct ActivePage {
    total_rows: usize,
    row_pos: usize,
    /// When `None`, every row in this page is non-NULL (`non_null_pos == row_pos`).
    valid_bits: Option<Vec<u8>>,
    /// Index of the next non-NULL value corresponding to `row_pos`.
    non_null_pos: usize,
    /// Byte offset inside `PagePayload::Plain::buf` for sequential `BYTE_ARRAY` reads/skips.
    plain_byte_pos: usize,
    payload: PagePayload,
}

impl ActivePage {
    #[inline]
    fn remaining(&self) -> usize {
        self.total_rows - self.row_pos
    }

    #[inline]
    fn is_row_valid(&self, r: usize) -> bool {
        match &self.valid_bits {
            None => true,
            Some(bm) => (bm[r >> 3] >> (r & 7)) & 1 == 1,
        }
    }

    fn advance(&mut self, n: usize, is_varlen_plain: bool) -> Result<()> {
        let cnt = if let Some(bm) = &self.valid_bits {
            let mut cnt = 0usize;
            let end = self.row_pos + n;
            let mut i = self.row_pos;
            while i < end && (i & 7) != 0 {
                cnt += usize::from((bm[i >> 3] >> (i & 7)) & 1);
                i += 1;
            }
            while i + 8 <= end {
                cnt += bm[i >> 3].count_ones() as usize;
                i += 8;
            }
            while i < end {
                cnt += usize::from((bm[i >> 3] >> (i & 7)) & 1);
                i += 1;
            }
            cnt
        } else {
            n
        };
        if is_varlen_plain {
            if let PagePayload::Plain { buf, .. } = &self.payload {
                let mut pos = self.plain_byte_pos;
                for _ in 0..cnt {
                    if pos + 4 > buf.len() {
                        return Err(Error::Transfer(
                            "iceberg fast read: short PLAIN BYTE_ARRAY skip".into(),
                        ));
                    }
                    let len = u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]])
                        as usize;
                    pos += 4 + len;
                    if pos > buf.len() {
                        return Err(Error::Transfer(
                            "iceberg fast read: corrupt PLAIN BYTE_ARRAY skip".into(),
                        ));
                    }
                }
                self.plain_byte_pos = pos;
            }
        }
        self.non_null_pos += cnt;
        self.row_pos += n;
        Ok(())
    }
}

struct FastPageColReader {
    pages: PageSource,
    kind: FastKind,
    max_def: i16,
    chunk_no_nulls: bool,
    selective_rle: bool,
    col_name: String,
    dict: FastDict,
    cur: Option<ActivePage>,
    id_scratch: Vec<u32>,
    buf_scratch: Vec<u8>,
}

impl Drop for FastPageColReader {
    fn drop(&mut self) {
        if let Some(old) = self.cur.take() {
            match old.payload {
                PagePayload::Plain { buf: PageBuf::Owned { buf: v, .. }, .. }
                | PagePayload::BitPackedDict { buf: PageBuf::Owned { buf: v, .. }, .. }
                | PagePayload::ChunkedBitPackedDict { buf: PageBuf::Owned { buf: v, .. }, .. }
                | PagePayload::RawRleDict { buf: PageBuf::Owned { buf: v, .. }, .. } => checkin_decomp_buf(v),
                PagePayload::DictIds { ids } => checkin_id_scratch(ids),
                _ => {}
            }
        }
        let v = std::mem::take(&mut self.buf_scratch);
        checkin_decomp_buf(v);
        let ids = std::mem::take(&mut self.id_scratch);
        checkin_id_scratch(ids);
    }
}

impl FastPageColReader {
    fn try_new(
        col_desc: &ColumnDescPtr,
        meta: &ColumnChunkMetaData,
        spec: &ColSpec,
        pages: PageSource,
    ) -> std::result::Result<Self, PageSource> {
        let buf_scratch = if matches!(pages, PageSource::Slice(_)) {
            checkout_decomp_buf()
        } else {
            Vec::new()
        };
        let id_scratch = checkout_id_scratch();
        match Self::try_new_with_scratch(col_desc, meta, spec, pages, buf_scratch, id_scratch) {
            Ok(r) => Ok(r),
            Err((pages, buf_scratch, id_scratch)) => {
                checkin_decomp_buf(buf_scratch);
                checkin_id_scratch(id_scratch);
                Err(pages)
            }
        }
    }

    fn try_new_with_scratch(
        col_desc: &ColumnDescPtr,
        meta: &ColumnChunkMetaData,
        spec: &ColSpec,
        pages: PageSource,
        buf_scratch: Vec<u8>,
        id_scratch: Vec<u32>,
    ) -> std::result::Result<Self, (PageSource, Vec<u8>, Vec<u32>)> {
        if col_desc.max_rep_level() != 0 || col_desc.max_def_level() > 1 {
            return Err((pages, buf_scratch, id_scratch));
        }
        // Only engage fast path when all encodings in this column chunk are PLAIN / RLE / DICT.
        for enc in meta.encodings() {
            if !matches!(
                enc,
                Encoding::PLAIN
                    | Encoding::PLAIN_DICTIONARY
                    | Encoding::RLE_DICTIONARY
                    | Encoding::RLE
                    | Encoding::BIT_PACKED
            ) {
                return Err((pages, buf_scratch, id_scratch));
            }
        }
        let phys = col_desc.physical_type();
        let logical = col_desc.logical_type();
        let converted = col_desc.converted_type();
        let kind = match (spec.kind, phys) {
            (ArrowKind::Bool, PhysicalType::BOOLEAN) => {
                if meta.encodings().iter().any(|e| {
                    matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY)
                }) {
                    return Err((pages, buf_scratch, id_scratch));
                }
                FastKind::Bool
            }
            (ArrowKind::Utf8, PhysicalType::BYTE_ARRAY) if !spec.is_uuid => FastKind::Utf8,
            (ArrowKind::Binary, PhysicalType::BYTE_ARRAY) if !spec.is_uuid => FastKind::Bin,
            (ArrowKind::Int32 | ArrowKind::Date32, PhysicalType::INT32) => FastKind::I32,
            (ArrowKind::Int64, PhysicalType::INT64) => FastKind::I64 {
                from_i32: false,
                ts_mul: 1,
                ts_div: 1,
            },
            (ArrowKind::Int64, PhysicalType::INT32) => FastKind::I64 {
                from_i32: true,
                ts_mul: 1,
                ts_div: 1,
            },
            (ArrowKind::TimestampUtc | ArrowKind::TimestampNaive, PhysicalType::INT64) => {
                let (ts_mul, ts_div) = match logical {
                    Some(LogicalType::Timestamp {
                        unit: TimeUnit::MILLIS(_),
                        ..
                    }) => (1_000, 1),
                    Some(LogicalType::Timestamp {
                        unit: TimeUnit::NANOS(_),
                        ..
                    }) => (1, 1_000),
                    Some(LogicalType::Timestamp {
                        unit: TimeUnit::MICROS(_),
                        ..
                    }) => (1, 1),
                    _ if converted == ConvertedType::TIMESTAMP_MILLIS => (1_000, 1),
                    _ => (1, 1),
                };
                FastKind::I64 {
                    from_i32: false,
                    ts_mul,
                    ts_div,
                }
            }
            (ArrowKind::Float32, PhysicalType::FLOAT) => FastKind::F32,
            (ArrowKind::Float64, PhysicalType::DOUBLE) => FastKind::F64 { from_f32: false },
            (ArrowKind::Float64, PhysicalType::FLOAT) => FastKind::F64 { from_f32: true },
            (ArrowKind::Decimal { s, .. }, p) => {
                let dp = match p {
                    PhysicalType::INT32 => DecPhys::I32,
                    PhysicalType::INT64 => DecPhys::I64,
                    PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                        let w = col_desc.type_length();
                        if !(1..=16).contains(&w) {
                            return Err((pages, buf_scratch, id_scratch));
                        }
                        DecPhys::Flba(w as usize)
                    }
                    _ => return Err((pages, buf_scratch, id_scratch)),
                };
                let file_scale = match logical {
                    Some(LogicalType::Decimal { scale, .. }) => scale as i8,
                    _ => col_desc.type_scale() as i8,
                };
                let rescale = if s > file_scale {
                    Some(pow10_i128((s - file_scale) as u32))
                } else {
                    None
                };
                FastKind::Dec128 { phys: dp, rescale }
            }
            _ => return Err((pages, buf_scratch, id_scratch)),
        };

        let chunk_no_nulls = meta
            .statistics()
            .and_then(|s| s.null_count_opt())
            == Some(0);
        Ok(Self {
            pages,
            kind,
            max_def: col_desc.max_def_level(),
            chunk_no_nulls,
            selective_rle: false,
            col_name: spec.name.clone(),
            dict: FastDict::None,
            cur: None,
            id_scratch,
            buf_scratch,
        })
    }

    fn parse_dictionary(&mut self, buf: &[u8], n: usize) -> Result<()> {
        match self.kind {
            FastKind::I32 => {
                if buf.len() < n * 4 {
                    return Err(Error::Transfer(format!(
                        "iceberg fast read '{}': short INT32 dictionary",
                        self.col_name
                    )));
                }
                let mut v = Vec::with_capacity(n);
                for ch in buf[..n * 4].chunks_exact(4) {
                    v.push(i32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]));
                }
                self.dict = FastDict::I32(v);
            }
            FastKind::I64 {
                from_i32,
                ts_mul,
                ts_div,
            } => {
                let mut v = Vec::with_capacity(n);
                if from_i32 {
                    if buf.len() < n * 4 {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short INT32->I64 dictionary",
                            self.col_name
                        )));
                    }
                    for ch in buf[..n * 4].chunks_exact(4) {
                        v.push(i64::from(i32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]])));
                    }
                } else {
                    if buf.len() < n * 8 {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short INT64 dictionary",
                            self.col_name
                        )));
                    }
                    for ch in buf[..n * 8].chunks_exact(8) {
                        let mut x = i64::from_le_bytes(ch.try_into().unwrap());
                        if ts_mul != 1 {
                            x = x.saturating_mul(ts_mul);
                        } else if ts_div != 1 {
                            x = x.div_euclid(ts_div);
                        }
                        v.push(x);
                    }
                }
                self.dict = FastDict::I64(v);
            }
            FastKind::F32 => {
                if buf.len() < n * 4 {
                    return Err(Error::Transfer(format!(
                        "iceberg fast read '{}': short F32 dictionary",
                        self.col_name
                    )));
                }
                let mut v = Vec::with_capacity(n);
                for ch in buf[..n * 4].chunks_exact(4) {
                    v.push(f32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]));
                }
                self.dict = FastDict::F32(v);
            }
            FastKind::F64 { from_f32 } => {
                let mut v = Vec::with_capacity(n);
                if from_f32 {
                    if buf.len() < n * 4 {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short F32->F64 dictionary",
                            self.col_name
                        )));
                    }
                    for ch in buf[..n * 4].chunks_exact(4) {
                        v.push(f64::from(f32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]])));
                    }
                } else {
                    if buf.len() < n * 8 {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short F64 dictionary",
                            self.col_name
                        )));
                    }
                    for ch in buf[..n * 8].chunks_exact(8) {
                        v.push(f64::from_le_bytes(ch.try_into().unwrap()));
                    }
                }
                self.dict = FastDict::F64(v);
            }
            FastKind::Dec128 { phys, rescale } => {
                let mut v = Vec::with_capacity(n);
                match phys {
                    DecPhys::I32 => {
                        if buf.len() < n * 4 {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': short Dec(I32) dictionary",
                                self.col_name
                            )));
                        }
                        for ch in buf[..n * 4].chunks_exact(4) {
                            let mut d = i128::from(i32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]));
                            if let Some(m) = rescale {
                                d = d.saturating_mul(m);
                            }
                            v.push(d);
                        }
                    }
                    DecPhys::I64 => {
                        if buf.len() < n * 8 {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': short Dec(I64) dictionary",
                                self.col_name
                            )));
                        }
                        for ch in buf[..n * 8].chunks_exact(8) {
                            let mut d = i128::from(i64::from_le_bytes(ch.try_into().unwrap()));
                            if let Some(m) = rescale {
                                d = d.saturating_mul(m);
                            }
                            v.push(d);
                        }
                    }
                    DecPhys::Flba(w) => {
                        if buf.len() < n * w {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': short Dec(FLBA) dictionary",
                                self.col_name
                            )));
                        }
                        for ch in buf[..n * w].chunks_exact(w) {
                            let mut d = be_twos_complement_to_i128(ch)?;
                            if let Some(m) = rescale {
                                d = d.saturating_mul(m);
                            }
                            v.push(d);
                        }
                    }
                }
                self.dict = FastDict::Dec128(v);
            }
            FastKind::Utf8 | FastKind::Bin => {
                let mut offsets = Vec::with_capacity(n + 1);
                offsets.push(0u32);
                let mut data = Vec::with_capacity(buf.len().saturating_sub(n * 4));
                let mut pos = 0usize;
                for _ in 0..n {
                    if pos + 4 > buf.len() {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short BYTE_ARRAY dictionary header",
                            self.col_name
                        )));
                    }
                    let len = u32::from_le_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]])
                        as usize;
                    pos += 4;
                    if pos + len > buf.len() {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short BYTE_ARRAY dictionary body",
                            self.col_name
                        )));
                    }
                    data.extend_from_slice(&buf[pos..pos + len]);
                    pos += len;
                    offsets.push(data.len() as u32);
                }
                self.dict = FastDict::Bytes { offsets, data };
            }
            FastKind::Bool => {
                return Err(Error::Transfer(format!(
                    "iceberg fast read '{}': unexpected dictionary page for BOOLEAN",
                    self.col_name
                )));
            }
        }
        Ok(())
    }

    fn recycle_cur(&mut self) {
        if let Some(old) = self.cur.take() {
            match old.payload {
                PagePayload::DictIds { ids } => self.id_scratch = ids,
                PagePayload::Plain { buf: PageBuf::Owned { buf: v, .. }, .. }
                | PagePayload::BitPackedDict { buf: PageBuf::Owned { buf: v, .. }, .. }
                | PagePayload::ChunkedBitPackedDict { buf: PageBuf::Owned { buf: v, .. }, .. }
                | PagePayload::RawRleDict { buf: PageBuf::Owned { buf: v, .. }, .. } => self.buf_scratch = v,
                _ => {}
            }
        }
    }

    fn next_fast_page(&mut self) -> Result<Option<FastPage>> {
        match &mut self.pages {
            PageSource::Slice(cur) => cur.next_page(&mut self.buf_scratch),
            PageSource::Generic(pr) => {
                let Some(page) = pr
                    .get_next_page()
                    .map_err(|e| Error::Transfer(format!("iceberg read '{}': {e}", self.col_name)))?
                else {
                    return Ok(None);
                };
                Ok(Some(match page {
                    Page::DictionaryPage { buf, num_values, .. } => FastPage::Dict {
                        buf: PageBuf::Shared(buf),
                        num_values: num_values as usize,
                    },
                    Page::DataPage { buf, num_values, encoding, .. } => FastPage::DataV1 {
                        buf: PageBuf::Shared(buf),
                        num_values: num_values as usize,
                        encoding,
                    },
                    Page::DataPageV2 {
                        buf,
                        num_values,
                        encoding,
                        num_nulls,
                        def_levels_byte_len,
                        rep_levels_byte_len,
                        ..
                    } => FastPage::DataV2 {
                        buf: PageBuf::Shared(buf),
                        num_values: num_values as usize,
                        num_nulls: num_nulls as usize,
                        encoding,
                        def_len: def_levels_byte_len as usize,
                        rep_len: rep_levels_byte_len as usize,
                    },
                }))
            }
        }
    }

    fn ensure_page(&mut self) -> Result<bool> {
        if self.cur.as_ref().is_some_and(|p| p.remaining() > 0) {
            return Ok(true);
        }
        self.recycle_cur();
        loop {
            let Some(page) = self.next_fast_page()? else {
                return Ok(false);
            };
            match page {
                FastPage::Dict { buf, num_values } => {
                    self.parse_dictionary(&buf, num_values)?;
                    if let PageBuf::Owned { buf: v, .. } = buf {
                        self.buf_scratch = v;
                    }
                }
                FastPage::DataV1 {
                    buf,
                    num_values,
                    encoding,
                } => {
                    let mut buf_opt = Some(buf);
                    let n = num_values;
                    if n == 0 {
                        if let Some(PageBuf::Owned { buf: v, .. }) = buf_opt {
                            self.buf_scratch = v;
                        }
                        continue;
                    }
                    let (valid_bits, non_null_cnt, val_start) = {
                        let buf = buf_opt.as_ref().unwrap();
                        if self.max_def > 0 {
                            if buf.len() < 4 {
                                return Err(Error::Transfer(format!(
                                    "iceberg fast read '{}': short v1 def length",
                                    self.col_name
                                )));
                            }
                            let def_len =
                                u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
                            if 4 + def_len > buf.len() {
                                return Err(Error::Transfer(format!(
                                    "iceberg fast read '{}': corrupt v1 def length",
                                    self.col_name
                                )));
                            }
                            if self.chunk_no_nulls {
                                (None, n, 4 + def_len)
                            } else {
                                let (all_v, bm, cnt) = decode_def1_stream(&buf[4..4 + def_len], n)?;
                                (if all_v { None } else { Some(bm) }, cnt, 4 + def_len)
                            }
                        } else {
                            (None, n, 0)
                        }
                    };
                    let payload = match encoding {
                        Encoding::PLAIN => PagePayload::Plain {
                            buf: buf_opt.take().unwrap(),
                            start: val_start,
                        },
                        Encoding::RLE if matches!(self.kind, FastKind::Bool) => {
                            let buf = buf_opt.as_ref().unwrap();
                            let bits = if non_null_cnt == 0 {
                                Vec::new()
                            } else {
                                if val_start + 4 > buf.len() {
                                    return Err(Error::Transfer(format!(
                                        "iceberg fast read '{}': short v1 RLE bool length",
                                        self.col_name
                                    )));
                                }
                                let rle_len = u32::from_le_bytes([
                                    buf[val_start],
                                    buf[val_start + 1],
                                    buf[val_start + 2],
                                    buf[val_start + 3],
                                ]) as usize;
                                if val_start + 4 + rle_len > buf.len() {
                                    return Err(Error::Transfer(format!(
                                        "iceberg fast read '{}': corrupt v1 RLE bool length",
                                        self.col_name
                                    )));
                                }
                                let (all_ones, bm, _) = decode_def1_stream(
                                    &buf[val_start + 4..val_start + 4 + rle_len],
                                    non_null_cnt,
                                )?;
                                if all_ones {
                                    vec![0xFFu8; non_null_cnt.div_ceil(8)]
                                } else {
                                    bm
                                }
                            };
                            PagePayload::BoolBits { bits }
                        }
                        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                            if non_null_cnt == 0 {
                                let mut ids = std::mem::take(&mut self.id_scratch);
                                ids.clear();
                                PagePayload::DictIds { ids }
                            } else {
                                let (bw, bp_off, ch_stride) = {
                                    let buf = buf_opt.as_ref().unwrap();
                                    if val_start >= buf.len() {
                                        return Err(Error::Transfer(format!(
                                            "iceberg fast read '{}': missing dict bit-width byte",
                                            self.col_name
                                        )));
                                    }
                                    let bw = buf[val_start];
                                    let stream = &buf[val_start + 1..];
                                    let off = try_single_bitpacked_dict(stream, bw, non_null_cnt);
                                    let ch = if off.is_none() {
                                        try_chunked_bitpacked_dict(stream, bw, non_null_cnt)
                                    } else {
                                        None
                                    };
                                    (bw, off, ch)
                                };
                                if let Some(rel) = bp_off {
                                    PagePayload::BitPackedDict {
                                        buf: buf_opt.take().unwrap(),
                                        pack_start: val_start + 1 + rel,
                                        bw,
                                    }
                                } else if let Some((block_vals, hdr_len, tail_hdr_len, stride)) = ch_stride {
                                    PagePayload::ChunkedBitPackedDict {
                                        buf: buf_opt.take().unwrap(),
                                        stream_start: val_start + 1,
                                        bw,
                                        block_vals,
                                        full_blocks: (non_null_cnt / (block_vals as usize)) as u32,
                                        hdr_len,
                                        tail_hdr_len,
                                        stride,
                                    }
                                } else if self.selective_rle {
                                    PagePayload::RawRleDict {
                                        buf: buf_opt.take().unwrap(),
                                        stream_start: val_start + 1,
                                        bw,
                                        n_values: non_null_cnt,
                                    }
                                } else {
                                    let buf = buf_opt.as_ref().unwrap();
                                    let mut ids = std::mem::take(&mut self.id_scratch);
                                    decode_rle_dict_indices(
                                        &buf[val_start + 1..],
                                        bw,
                                        non_null_cnt,
                                        &mut ids,
                                    )?;
                                    PagePayload::DictIds { ids }
                                }
                            }
                        }
                        other => {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': unexpected page encoding {other:?}",
                                self.col_name
                            )));
                        }
                    };
                    if let Some(PageBuf::Owned { buf: v, .. }) = buf_opt {
                        self.buf_scratch = v;
                    }
                    self.cur = Some(ActivePage {
                        total_rows: n,
                        row_pos: 0,
                        valid_bits,
                        non_null_pos: 0,
                        plain_byte_pos: val_start,
                        payload,
                    });
                    return Ok(true);
                }
                FastPage::DataV2 {
                    buf,
                    num_values,
                    num_nulls,
                    encoding,
                    def_len,
                    rep_len,
                } => {
                    let mut buf_opt = Some(buf);
                    let n = num_values;
                    if n == 0 {
                        if let Some(PageBuf::Owned { buf: v, .. }) = buf_opt {
                            self.buf_scratch = v;
                        }
                        continue;
                    }
                    let def_off = rep_len;
                    let def_end = def_off + def_len;
                    let (valid_bits, non_null_cnt) = {
                        let buf = buf_opt.as_ref().unwrap();
                        if def_end > buf.len() {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': corrupt v2 def length",
                                self.col_name
                            )));
                        }
                        if self.max_def == 0 || num_nulls == 0 || self.chunk_no_nulls {
                            (None, n)
                        } else {
                            let (all_v, bm, cnt) = decode_def1_stream(&buf[def_off..def_end], n)?;
                            (if all_v { None } else { Some(bm) }, cnt)
                        }
                    };
                    let payload = match encoding {
                        Encoding::PLAIN => PagePayload::Plain {
                            buf: buf_opt.take().unwrap(),
                            start: def_end,
                        },
                        Encoding::RLE if matches!(self.kind, FastKind::Bool) => {
                            let buf = buf_opt.as_ref().unwrap();
                            let bits = if non_null_cnt == 0 {
                                Vec::new()
                            } else {
                                if def_end + 4 > buf.len() {
                                    return Err(Error::Transfer(format!(
                                        "iceberg fast read '{}': short v2 RLE bool length",
                                        self.col_name
                                    )));
                                }
                                let rle_len = u32::from_le_bytes([
                                    buf[def_end],
                                    buf[def_end + 1],
                                    buf[def_end + 2],
                                    buf[def_end + 3],
                                ]) as usize;
                                if def_end + 4 + rle_len > buf.len() {
                                    return Err(Error::Transfer(format!(
                                        "iceberg fast read '{}': corrupt v2 RLE bool length",
                                        self.col_name
                                    )));
                                }
                                let (all_ones, bm, _) = decode_def1_stream(
                                    &buf[def_end + 4..def_end + 4 + rle_len],
                                    non_null_cnt,
                                )?;
                                if all_ones {
                                    vec![0xFFu8; non_null_cnt.div_ceil(8)]
                                } else {
                                    bm
                                }
                            };
                            PagePayload::BoolBits { bits }
                        }
                        Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                            if non_null_cnt == 0 {
                                let mut ids = std::mem::take(&mut self.id_scratch);
                                ids.clear();
                                PagePayload::DictIds { ids }
                            } else {
                                let (bw, bp_off, ch_stride) = {
                                    let buf = buf_opt.as_ref().unwrap();
                                    if def_end >= buf.len() {
                                        return Err(Error::Transfer(format!(
                                            "iceberg fast read '{}': missing v2 dict bit-width",
                                            self.col_name
                                        )));
                                    }
                                    let bw = buf[def_end];
                                    let stream = &buf[def_end + 1..];
                                    let off = try_single_bitpacked_dict(stream, bw, non_null_cnt);
                                    let ch = if off.is_none() {
                                        try_chunked_bitpacked_dict(stream, bw, non_null_cnt)
                                    } else {
                                        None
                                    };
                                    (bw, off, ch)
                                };
                                if let Some(rel) = bp_off {
                                    PagePayload::BitPackedDict {
                                        buf: buf_opt.take().unwrap(),
                                        pack_start: def_end + 1 + rel,
                                        bw,
                                    }
                                } else if let Some((block_vals, hdr_len, tail_hdr_len, stride)) = ch_stride {
                                    PagePayload::ChunkedBitPackedDict {
                                        buf: buf_opt.take().unwrap(),
                                        stream_start: def_end + 1,
                                        bw,
                                        block_vals,
                                        full_blocks: (non_null_cnt / (block_vals as usize)) as u32,
                                        hdr_len,
                                        tail_hdr_len,
                                        stride,
                                    }
                                } else if self.selective_rle {
                                    PagePayload::RawRleDict {
                                        buf: buf_opt.take().unwrap(),
                                        stream_start: def_end + 1,
                                        bw,
                                        n_values: non_null_cnt,
                                    }
                                } else {
                                    let buf = buf_opt.as_ref().unwrap();
                                    let mut ids = std::mem::take(&mut self.id_scratch);
                                    decode_rle_dict_indices(
                                        &buf[def_end + 1..],
                                        bw,
                                        non_null_cnt,
                                        &mut ids,
                                    )?;
                                    PagePayload::DictIds { ids }
                                }
                            }
                        }
                        other => {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': unexpected v2 encoding {other:?}",
                                self.col_name
                            )));
                        }
                    };
                    if let Some(PageBuf::Owned { buf: v, .. }) = buf_opt {
                        self.buf_scratch = v;
                    }
                    self.cur = Some(ActivePage {
                        total_rows: n,
                        row_pos: 0,
                        valid_bits,
                        non_null_pos: 0,
                        plain_byte_pos: def_end,
                        payload,
                    });
                    return Ok(true);
                }
            }
        }
    }

    #[inline]
    fn is_unscaled_i64(&self) -> bool {
        matches!(
            self.kind,
            FastKind::I64 {
                from_i32: false,
                ts_mul: 1,
                ts_div: 1,
            }
        )
    }

    fn skip(&mut self, mut n: usize) -> Result<()> {
        let is_varlen = matches!(self.kind, FastKind::Utf8 | FastKind::Bin);
        while n > 0 {
            if let Some(page) = self.cur.as_mut() {
                if page.remaining() > 0 {
                    let step = n.min(page.remaining());
                    page.advance(step, is_varlen)?;
                    n -= step;
                    continue;
                }
            }
            self.recycle_cur();
            if let PageSource::Slice(cur) = &mut self.pages {
                if let Some(skipped) = cur.try_skip_data_page(n)? {
                    n -= skipped;
                    continue;
                }
            }
            if !self.ensure_page()? {
                return Err(Error::Transfer(format!(
                    "iceberg fast read '{}': short skip",
                    self.col_name
                )));
            }
            let page = self.cur.as_mut().unwrap();
            let step = n.min(page.remaining());
            page.advance(step, is_varlen)?;
            n -= step;
        }
        Ok(())
    }

    /// Fused in-place `KeyGate` scan directly over `INT64` page bytes (`PLAIN` or `RLE_DICTIONARY`):
    /// appends ONLY surviving `(row_idx, key)` pairs into `(kept, out)` — eliminating the full-batch
    /// `Vec<i64>` write + scan + `take_rows_col` copy on billion-row joins (`B6`/`B7`/`B8`)!
    fn read_batch_gated_i64(
        &mut self,
        nrows: usize,
        gate: &KeyGate,
        kept: &mut Vec<usize>,
    ) -> Result<FinishedCol> {
        self.read_batch_gated_i64_recycled(nrows, gate, None, kept, None, None)
    }

    fn read_batch_gated_i64_recycled(
        &mut self,
        nrows: usize,
        gate: &KeyGate,
        clamp_bounds: Option<(i64, i64)>,
        kept: &mut Vec<usize>,
        recycle: Option<FinishedCol>,
        mut pre_gids: Option<&mut Vec<u16>>,
    ) -> Result<FinishedCol> {
        kept.clear();
        if let Some(pg) = pre_gids.as_deref_mut() {
            pg.clear();
        }
        let mut pre_gids_ok = pre_gids.is_some();
        let mut out: Vec<i64> = match recycle {
            Some(FinishedCol::I64 { mut data, .. }) => {
                data.clear();
                data
            }
            _ => Vec::with_capacity(nrows / 8 + 16),
        };
        let (glo_all, ghi_all) = gate.key_bounds();
        let (clip_lo, clip_hi) = match clamp_bounds {
            Some((klo, khi)) => (glo_all.max(klo), ghi_all.min(khi)),
            None => (glo_all, ghi_all),
        };
        if clip_lo > clip_hi {
            self.skip(nrows)?;
            return Ok(FinishedCol::I64 {
                validity: None,
                data: out,
            });
        }
        let has_clip = clip_lo > glo_all || clip_hi < ghi_all;
        let clip_span = (clip_hi as u64).wrapping_sub(clip_lo as u64);
        let mut row_base = 0usize;
        while row_base < nrows {
            if !self.ensure_page()? {
                return Err(Error::Transfer(format!(
                    "iceberg fast read '{}': short gated i64 read ({row_base} < {nrows})",
                    self.col_name
                )));
            }
            let page = self.cur.as_mut().unwrap();
            let step = (nrows - row_base).min(page.remaining());
            if page.valid_bits.is_none() {
                match &page.payload {
                    PagePayload::Plain { buf, start } => {
                        let b0 = *start + page.non_null_pos * 8;
                        let b1 = b0 + step * 8;
                        if b1 > buf.len() {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': short PLAIN INT64 page",
                                self.col_name
                            )));
                        }
                        let (glo, ghi, view) = gate.view();
                        let gspan = (ghi as u64).wrapping_sub(glo as u64);
                        let est = (step / 4).max(256);
                        kept.reserve(est);
                        out.reserve(est);
                        let mut k_blk = [0usize; 256];
                        let mut o_blk = [0i64; 256];
                        let mut g_blk = [0u16; 256];
                        let src = &buf[b0..b1];
                        match view {
                            GateView::Bitmap(gbits) => {
                                pre_gids_ok = false;
                                let nwords = gbits.len();
                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                    let chunk_row = row_base + blk_i * 256;
                                    let mut w = 0usize;
                                    for (off, ch) in blk.chunks_exact(8).enumerate() {
                                        let k = i64::from_le_bytes(ch.try_into().unwrap());
                                        let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                        let hit = if k >= clip_lo && cd <= clip_span {
                                            let d = (k as u64).wrapping_sub(glo as u64);
                                            let wi = (d >> 6) as usize;
                                            usize::from(wi < nwords && ((gbits[wi] >> (d & 63)) & 1) != 0)
                                        } else {
                                            0
                                        };
                                        k_blk[w] = chunk_row + off;
                                        o_blk[w] = k;
                                        w += hit;
                                    }
                                    kept.extend_from_slice(&k_blk[..w]);
                                    out.extend_from_slice(&o_blk[..w]);
                                }
                            }
                            GateView::Direct4(bytes, nkeys) => {
                                let lim = (nkeys as u64).min(gspan.saturating_add(1));
                                if pre_gids_ok {
                                    if let Some(pg) = pre_gids.as_deref_mut() {
                                        pg.reserve(est);
                                    }
                                }
                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                    let chunk_row = row_base + blk_i * 256;
                                    let mut w = 0usize;
                                    for (off, ch) in blk.chunks_exact(8).enumerate() {
                                        let k = i64::from_le_bytes(ch.try_into().unwrap());
                                        let g = if !has_clip {
                                            let d = (k as u64).wrapping_sub(glo as u64);
                                            if k >= glo && d < lim {
                                                let idx = d as usize;
                                                (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F
                                            } else {
                                                0x0F
                                            }
                                        } else {
                                            let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                            if k >= clip_lo && cd <= clip_span {
                                                let d = (k as u64).wrapping_sub(glo as u64);
                                                if d < lim {
                                                    let idx = d as usize;
                                                    (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F
                                                } else {
                                                    0x0F
                                                }
                                            } else {
                                                0x0F
                                            }
                                        };
                                        let hit = usize::from(g != 0x0F);
                                        k_blk[w] = chunk_row + off;
                                        o_blk[w] = k;
                                        g_blk[w] = u16::from(g);
                                        w += hit;
                                    }
                                    kept.extend_from_slice(&k_blk[..w]);
                                    out.extend_from_slice(&o_blk[..w]);
                                    if pre_gids_ok {
                                        if let Some(pg) = pre_gids.as_deref_mut() {
                                            pg.extend_from_slice(&g_blk[..w]);
                                        }
                                    }
                                }
                            }
                            GateView::Direct8(bytes) => {
                                let lim = (bytes.len() as u64).min(gspan.saturating_add(1));
                                if pre_gids_ok {
                                    if let Some(pg) = pre_gids.as_deref_mut() {
                                        pg.reserve(est);
                                    }
                                }
                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                    let chunk_row = row_base + blk_i * 256;
                                    let mut w = 0usize;
                                    for (off, ch) in blk.chunks_exact(8).enumerate() {
                                        let k = i64::from_le_bytes(ch.try_into().unwrap());
                                        let g = if !has_clip {
                                            let d = (k as u64).wrapping_sub(glo as u64);
                                            if k >= glo && d < lim { bytes[d as usize] } else { u8::MAX }
                                        } else {
                                            let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                            if k >= clip_lo && cd <= clip_span {
                                                let d = (k as u64).wrapping_sub(glo as u64);
                                                if d < lim { bytes[d as usize] } else { u8::MAX }
                                            } else {
                                                u8::MAX
                                            }
                                        };
                                        let hit = usize::from(g != u8::MAX);
                                        k_blk[w] = chunk_row + off;
                                        o_blk[w] = k;
                                        g_blk[w] = u16::from(g);
                                        w += hit;
                                    }
                                    kept.extend_from_slice(&k_blk[..w]);
                                    out.extend_from_slice(&o_blk[..w]);
                                    if pre_gids_ok {
                                        if let Some(pg) = pre_gids.as_deref_mut() {
                                            pg.extend_from_slice(&g_blk[..w]);
                                        }
                                    }
                                }
                            }
                            GateView::Direct16(words) => {
                                let lim = (words.len() as u64).min(gspan.saturating_add(1));
                                if pre_gids_ok {
                                    if let Some(pg) = pre_gids.as_deref_mut() {
                                        pg.reserve(est);
                                    }
                                }
                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                    let chunk_row = row_base + blk_i * 256;
                                    let mut w = 0usize;
                                    for (off, ch) in blk.chunks_exact(8).enumerate() {
                                        let k = i64::from_le_bytes(ch.try_into().unwrap());
                                        let g = if !has_clip {
                                            let d = (k as u64).wrapping_sub(glo as u64);
                                            if k >= glo && d < lim { words[d as usize] } else { u16::MAX }
                                        } else {
                                            let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                            if k >= clip_lo && cd <= clip_span {
                                                let d = (k as u64).wrapping_sub(glo as u64);
                                                if d < lim { words[d as usize] } else { u16::MAX }
                                            } else {
                                                u16::MAX
                                            }
                                        };
                                        let hit = usize::from(g != u16::MAX);
                                        k_blk[w] = chunk_row + off;
                                        o_blk[w] = k;
                                        g_blk[w] = g;
                                        w += hit;
                                    }
                                    kept.extend_from_slice(&k_blk[..w]);
                                    out.extend_from_slice(&o_blk[..w]);
                                    if pre_gids_ok {
                                        if let Some(pg) = pre_gids.as_deref_mut() {
                                            pg.extend_from_slice(&g_blk[..w]);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    PagePayload::DictIds { ids } => {
                        pre_gids_ok = false;
                        let FastDict::I64(d) = &self.dict else {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': missing I64 dictionary",
                                self.col_name
                            )));
                        };
                        let slice = &ids[page.non_null_pos..page.non_null_pos + step];
                        for (off, &id) in slice.iter().enumerate() {
                            let k = d[id as usize];
                            if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                kept.push(row_base + off);
                                out.push(k);
                            }
                        }
                    }
                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                        pre_gids_ok = false;
                        let FastDict::I64(d) = &self.dict else {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': missing I64 dictionary",
                                self.col_name
                            )));
                        };
                        let pack = &buf[*pack_start..];
                        let bw_u = *bw as usize;
                        let mask = (1u64 << bw_u) - 1;
                        let base_nn = page.non_null_pos;
                        for off in 0..step {
                            let id = extract_bitpacked_id(pack, bw_u, mask, base_nn + off);
                            let k = d[id];
                            if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                kept.push(row_base + off);
                                out.push(k);
                            }
                        }
                    }
                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                        pre_gids_ok = false;
                        let FastDict::I64(d) = &self.dict else {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': missing I64 dictionary",
                                self.col_name
                            )));
                        };
                        let stream = &buf[*stream_start..];
                        let bw_u = *bw as usize;
                        let mask = (1u64 << bw_u) - 1;
                        let st_u = *stride as usize;
                        let base_nn = page.non_null_pos;
                        for off in 0..step {
                            let id = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, base_nn + off);
                            let k = d[id];
                            if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                kept.push(row_base + off);
                                out.push(k);
                            }
                        }
                    }
                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                }
                page.row_pos += step;
                page.non_null_pos += step;
            } else {
                pre_gids_ok = false;
                let mut nn = page.non_null_pos;
                match &page.payload {
                    PagePayload::Plain { buf, start } => {
                        for off in 0..step {
                            let r = page.row_pos + off;
                            if page.is_row_valid(r) {
                                let bo = *start + nn * 8;
                                if bo + 8 > buf.len() {
                                    return Err(Error::Transfer(format!(
                                        "iceberg fast read '{}': short PLAIN INT64 page",
                                        self.col_name
                                    )));
                                }
                                let k = i64::from_le_bytes(buf[bo..bo + 8].try_into().unwrap());
                                if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                    kept.push(row_base + off);
                                    out.push(k);
                                }
                                nn += 1;
                            }
                        }
                    }
                    PagePayload::DictIds { ids } => {
                        pre_gids_ok = false;
                        let FastDict::I64(d) = &self.dict else {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': missing I64 dictionary",
                                self.col_name
                            )));
                        };
                        for off in 0..step {
                            let r = page.row_pos + off;
                            if page.is_row_valid(r) {
                                let k = d[ids[nn] as usize];
                                if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                    kept.push(row_base + off);
                                    out.push(k);
                                }
                                nn += 1;
                            }
                        }
                    }
                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                        pre_gids_ok = false;
                        let FastDict::I64(d) = &self.dict else {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': missing I64 dictionary",
                                self.col_name
                            )));
                        };
                        let pack = &buf[*pack_start..];
                        let bw_u = *bw as usize;
                        let mask = (1u64 << bw_u) - 1;
                        for off in 0..step {
                            let r = page.row_pos + off;
                            if page.is_row_valid(r) {
                                let id = extract_bitpacked_id(pack, bw_u, mask, nn);
                                let k = d[id];
                                if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                    kept.push(row_base + off);
                                    out.push(k);
                                }
                                nn += 1;
                            }
                        }
                    }
                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                        pre_gids_ok = false;
                        let FastDict::I64(d) = &self.dict else {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': missing I64 dictionary",
                                self.col_name
                            )));
                        };
                        let stream = &buf[*stream_start..];
                        let bw_u = *bw as usize;
                        let mask = (1u64 << bw_u) - 1;
                        let st_u = *stride as usize;
                        for off in 0..step {
                            let r = page.row_pos + off;
                            if page.is_row_valid(r) {
                                let id = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, nn);
                                let k = d[id];
                                if k >= clip_lo && k <= clip_hi && gate.has(k) {
                                    kept.push(row_base + off);
                                    out.push(k);
                                }
                                nn += 1;
                            }
                        }
                    }
                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                }
                page.row_pos += step;
                page.non_null_pos = nn;
            }
            row_base += step;
        }
        if !pre_gids_ok {
            if let Some(pg) = pre_gids {
                pg.clear();
            }
        }
        Ok(FinishedCol::I64 {
            validity: None,
            data: out,
        })
    }

    /// Decode `nrows` logical rows into a `FinishedCol`, optionally keeping ONLY the sorted
    /// relative row indices `kept` (`0..nrows`) — avoiding decoding/writing unkept rows!
    fn read_batch(&mut self, nrows: usize, kept: Option<&[usize]>) -> Result<FinishedCol> {
        self.read_batch_recycled(nrows, kept, None)
    }

    fn read_batch_recycled(
        &mut self,
        nrows: usize,
        kept: Option<&[usize]>,
        mut recycle: Option<FinishedCol>,
    ) -> Result<FinishedCol> {
        let out_n = kept.map_or(nrows, |k| k.len());
        let mut validity: Option<Vec<u8>> = None;

        macro_rules! ensure_validity {
            ($filled_so_far:expr) => {{
                if validity.is_none() {
                    let mut bm = vec![0u8; out_n.div_ceil(8)];
                    let mut i = 0usize;
                    while i + 8 <= $filled_so_far {
                        bm[i >> 3] = 0xFF;
                        i += 8;
                    }
                    while i < $filled_so_far {
                        bm[i >> 3] |= 1u8 << (i & 7);
                        i += 1;
                    }
                    validity = Some(bm);
                }
                validity.as_mut().unwrap()
            }};
        }

        macro_rules! read_typed_fast {
            ($ty:ty, $zero:expr, $init_vec:expr, $dict_arm:pat => $dict_var:ident, $plain_width:expr, $decode_plain:expr) => {{
                let mut out: Vec<$ty> = $init_vec;
                let mut row_base = 0usize;
                let mut kept_cursor = 0usize;
                while row_base < nrows {
                    if let Some(ks) = kept {
                        if self.cur.as_ref().is_none_or(|p| p.remaining() == 0) {
                            let next_want = ks.get(kept_cursor).copied().unwrap_or(nrows);
                            if next_want > row_base {
                                self.recycle_cur();
                                if let PageSource::Slice(cur) = &mut self.pages {
                                    if let Some(skipped) = cur.try_skip_data_page(next_want - row_base)? {
                                        row_base += skipped;
                                        continue;
                                    }
                                }
                            }
                        }
                    }
                    if !self.ensure_page()? {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short read ({row_base} < {nrows})",
                            self.col_name
                        )));
                    }
                    let page = self.cur.as_mut().unwrap();
                    let step = (nrows - row_base).min(page.remaining());
                    let step_end = row_base + step;
                    match kept {
                        None => {
                            let start_out = out.len();
                            if page.valid_bits.is_none() {
                                if let Some(bm) = validity.as_mut() {
                                    for j in start_out..start_out + step {
                                        bm[j >> 3] |= 1u8 << (j & 7);
                                    }
                                }
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let slice = &ids[page.non_null_pos..page.non_null_pos + step];
                                        for &id in slice {
                                            out.push($dict_var[id as usize]);
                                        }
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        decode_bitpacked_to_slice(
                                            &buf[*pack_start..],
                                            *bw as usize,
                                            $dict_var,
                                            page.non_null_pos,
                                            step,
                                            &mut out,
                                        );
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        decode_chunked_bitpacked_to_slice(
                                            &buf[*stream_start..],
                                            *bw as usize,
                                            *block_vals as usize,
                                            *full_blocks as usize,
                                            *hdr_len as usize,
                                            *tail_hdr_len as usize,
                                            *stride as usize,
                                            $dict_var,
                                            page.non_null_pos,
                                            step,
                                            &mut out,
                                        );
                                    }
                                    PagePayload::Plain { buf, start } => {
                                        let w: usize = $plain_width;
                                        let b0 = *start + page.non_null_pos * w;
                                        let b1 = b0 + step * w;
                                        if b1 > buf.len() {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': short PLAIN page",
                                                self.col_name
                                            )));
                                        }
                                        let dec = $decode_plain;
                                        out.reserve(step);
                                        for ch in buf[b0..b1].chunks_exact(w) {
                                            out.push(dec(ch)?);
                                        }
                                    }
                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                }
                                page.row_pos += step;
                                page.non_null_pos += step;
                            } else {
                                let bm = ensure_validity!(start_out);
                                let mut nn = page.non_null_pos;
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                out.push($dict_var[ids[nn] as usize]);
                                                nn += 1;
                                            } else {
                                                out.push($zero);
                                            }
                                        }
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let pack = &buf[*pack_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                let id = extract_bitpacked_id(pack, bw_u, mask, nn);
                                                out.push($dict_var[id]);
                                                nn += 1;
                                            } else {
                                                out.push($zero);
                                            }
                                        }
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let stream = &buf[*stream_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let st_u = *stride as usize;
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                let id = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, nn);
                                                out.push($dict_var[id]);
                                                nn += 1;
                                            } else {
                                                out.push($zero);
                                            }
                                        }
                                    }
                                    PagePayload::Plain { buf, start } => {
                                        let w: usize = $plain_width;
                                        let dec = $decode_plain;
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                let bo = *start + nn * w;
                                                out.push(dec(&buf[bo..bo + w])?);
                                                nn += 1;
                                            } else {
                                                out.push($zero);
                                            }
                                        }
                                    }
                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                }
                                page.row_pos += step;
                                page.non_null_pos = nn;
                            }
                        }
                        Some(ks) => {
                            // Find subslice of `ks` falling in `[row_base, step_end)`.
                            let k_start = kept_cursor;
                            while kept_cursor < ks.len() && ks[kept_cursor] < step_end {
                                kept_cursor += 1;
                            }
                            let k_slice = &ks[k_start..kept_cursor];
                            if k_slice.is_empty() {
                                page.advance(step, false)?;
                            } else if page.valid_bits.is_none() {
                                let start_out = out.len();
                                if let Some(bm) = validity.as_mut() {
                                    for j in start_out..start_out + k_slice.len() {
                                        bm[j >> 3] |= 1u8 << (j & 7);
                                    }
                                }
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let base_nn = page.non_null_pos;
                                        for &kr in k_slice {
                                            let idx = base_nn + (kr - row_base);
                                            out.push($dict_var[ids[idx] as usize]);
                                        }
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let pack = &buf[*pack_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let base_nn = page.non_null_pos;
                                        out.reserve(k_slice.len());
                                        for &kr in k_slice {
                                            let idx = base_nn + (kr - row_base);
                                            let id = extract_bitpacked_id(pack, bw_u, mask, idx);
                                            out.push($dict_var[id]);
                                        }
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                        let $dict_arm = &self.dict else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let stream = &buf[*stream_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let st_u = *stride as usize;
                                        let base_nn = page.non_null_pos;
                                        out.reserve(k_slice.len());
                                        for &kr in k_slice {
                                            let idx = base_nn + (kr - row_base);
                                            let id = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, idx);
                                            out.push($dict_var[id]);
                                        }
                                    }
                                    PagePayload::Plain { buf, start } => {
                                        let w: usize = $plain_width;
                                        let dec = $decode_plain;
                                        let base_nn = page.non_null_pos;
                                        let b_end = *start + (base_nn + step) * w;
                                        if b_end > buf.len() {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': short PLAIN page",
                                                self.col_name
                                            )));
                                        }
                                        let src = &buf[*start..b_end];
                                        out.reserve(k_slice.len());
                                        for &kr in k_slice {
                                            let bo = (base_nn + (kr - row_base)) * w;
                                            out.push(dec(&src[bo..bo + w])?);
                                        }
                                    }
                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                }
                                page.row_pos += step;
                                page.non_null_pos += step;
                            } else {
                                let mut ki = 0usize;
                                let mut nn = page.non_null_pos;
                                for off in 0..step {
                                    let r = page.row_pos + off;
                                    let valid = page.is_row_valid(r);
                                    let want = ki < k_slice.len() && k_slice[ki] == row_base + off;
                                    if want {
                                        let dst = out.len();
                                        if valid {
                                            if let Some(bm) = validity.as_mut() {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                            }
                                            match &page.payload {
                                                PagePayload::DictIds { ids } => {
                                                    let $dict_arm = &self.dict else {
                                                        return Err(Error::Transfer(format!(
                                                            "iceberg fast read '{}': missing dictionary",
                                                            self.col_name
                                                        )));
                                                    };
                                                    out.push($dict_var[ids[nn] as usize]);
                                                }
                                                PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                                    let $dict_arm = &self.dict else {
                                                        return Err(Error::Transfer(format!(
                                                            "iceberg fast read '{}': missing dictionary",
                                                            self.col_name
                                                        )));
                                                    };
                                                    let bw_u = *bw as usize;
                                                    let id = extract_bitpacked_id(&buf[*pack_start..], bw_u, (1u64 << bw_u) - 1, nn);
                                                    out.push($dict_var[id]);
                                                }
                                                PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                                    let $dict_arm = &self.dict else {
                                                        return Err(Error::Transfer(format!(
                                                            "iceberg fast read '{}': missing dictionary",
                                                            self.col_name
                                                        )));
                                                    };
                                                    let bw_u = *bw as usize;
                                                    let id = extract_chunked_id(&buf[*stream_start..], bw_u, (1u64 << bw_u) - 1, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, *stride as usize, nn);
                                                    out.push($dict_var[id]);
                                                }
                                                PagePayload::Plain { buf, start } => {
                                                    let w: usize = $plain_width;
                                                    let dec = $decode_plain;
                                                    let bo = *start + nn * w;
                                                    out.push(dec(&buf[bo..bo + w])?);
                                                }
                                                PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                            }
                                        } else {
                                            let _ = ensure_validity!(dst);
                                            out.push($zero);
                                        }
                                        ki += 1;
                                    }
                                    if valid {
                                        nn += 1;
                                    }
                                }
                                page.row_pos += step;
                                page.non_null_pos = nn;
                            }
                        }
                    }
                    row_base = step_end;
                }
                (out, validity)
            }};
        }

        match self.kind {
            FastKind::I32 => {
                let init = match recycle.take() {
                    Some(FinishedCol::I32 { mut data, .. }) => {
                        data.clear();
                        if data.capacity() < out_n { data.reserve(out_n); }
                        data
                    }
                    _ => Vec::with_capacity(out_n),
                };
                let (data, validity) = read_typed_fast!(
                    i32,
                    0i32,
                    init,
                    FastDict::I32(d) => d,
                    4,
                    |ch: &[u8]| Ok::<i32, Error>(i32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]))
                );
                Ok(FinishedCol::I32 { validity, data })
            }
            FastKind::I64 {
                from_i32,
                ts_mul,
                ts_div,
            } => {
                let init = match recycle.take() {
                    Some(FinishedCol::I64 { mut data, .. }) => {
                        data.clear();
                        if data.capacity() < out_n { data.reserve(out_n); }
                        data
                    }
                    _ => Vec::with_capacity(out_n),
                };
                if !from_i32 && ts_mul == 1 && ts_div == 1 {
                    let mut out: Vec<i64> = init;
                    let mut row_base = 0usize;
                    let mut kept_cursor = 0usize;
                    while row_base < nrows {
                        if let Some(ks) = kept {
                            if self.cur.as_ref().is_none_or(|p| p.remaining() == 0) {
                                let next_want = ks.get(kept_cursor).copied().unwrap_or(nrows);
                                if next_want > row_base {
                                    self.recycle_cur();
                                    if let PageSource::Slice(cur) = &mut self.pages {
                                        if let Some(skipped) = cur.try_skip_data_page(next_want - row_base)? {
                                            row_base += skipped;
                                            continue;
                                        }
                                    }
                                }
                            }
                        }
                        if !self.ensure_page()? {
                            return Err(Error::Transfer(format!(
                                "iceberg fast read '{}': short read ({row_base} < {nrows})",
                                self.col_name
                            )));
                        }
                        let page = self.cur.as_mut().unwrap();
                        let step = (nrows - row_base).min(page.remaining());
                        let step_end = row_base + step;
                        match kept {
                            None => {
                                let start_out = out.len();
                                if page.valid_bits.is_none() {
                                    if let Some(bm) = validity.as_mut() {
                                        for j in start_out..start_out + step {
                                            bm[j >> 3] |= 1u8 << (j & 7);
                                        }
                                    }
                                    match &page.payload {
                                        PagePayload::DictIds { ids } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            let slice = &ids[page.non_null_pos..page.non_null_pos + step];
                                            out.extend(slice.iter().map(|&id| d[id as usize]));
                                        }
                                        PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            decode_bitpacked_to_slice(
                                                &buf[*pack_start..],
                                                *bw as usize,
                                                d,
                                                page.non_null_pos,
                                                step,
                                                &mut out,
                                            );
                                        }
                                        PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            decode_chunked_bitpacked_to_slice(
                                                &buf[*stream_start..],
                                                *bw as usize,
                                                *block_vals as usize,
                                                *full_blocks as usize,
                                                *hdr_len as usize,
                                                *tail_hdr_len as usize,
                                                *stride as usize,
                                                d,
                                                page.non_null_pos,
                                                step,
                                                &mut out,
                                            );
                                        }
                                        PagePayload::Plain { buf, start } => {
                                            let b0 = *start + page.non_null_pos * 8;
                                            let b1 = b0 + step * 8;
                                            if b1 > buf.len() {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': short PLAIN page",
                                                    self.col_name
                                                )));
                                            }
                                            out.extend(buf[b0..b1].chunks_exact(8).map(|ch| {
                                                i64::from_le_bytes(ch.try_into().unwrap())
                                            }));
                                        }
                                        PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                    }
                                    page.row_pos += step;
                                    page.non_null_pos += step;
                                } else {
                                    let bm = ensure_validity!(start_out);
                                    let mut nn = page.non_null_pos;
                                    match &page.payload {
                                        PagePayload::DictIds { ids } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            for off in 0..step {
                                                let r = page.row_pos + off;
                                                let dst = start_out + off;
                                                if page.is_row_valid(r) {
                                                    bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    out.push(d[ids[nn] as usize]);
                                                    nn += 1;
                                                } else {
                                                    out.push(0);
                                                }
                                            }
                                        }
                                        PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            let pack = &buf[*pack_start..];
                                            let bw_u = *bw as usize;
                                            let mask = (1u64 << bw_u) - 1;
                                            for off in 0..step {
                                                let r = page.row_pos + off;
                                                let dst = start_out + off;
                                                if page.is_row_valid(r) {
                                                    bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    let id = extract_bitpacked_id(pack, bw_u, mask, nn);
                                                    out.push(d[id]);
                                                    nn += 1;
                                                } else {
                                                    out.push(0);
                                                }
                                            }
                                        }
                                        PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            let stream = &buf[*stream_start..];
                                            let bw_u = *bw as usize;
                                            let mask = (1u64 << bw_u) - 1;
                                            let st_u = *stride as usize;
                                            for off in 0..step {
                                                let r = page.row_pos + off;
                                                let dst = start_out + off;
                                                if page.is_row_valid(r) {
                                                    bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    let id = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, nn);
                                                    out.push(d[id]);
                                                    nn += 1;
                                                } else {
                                                    out.push(0);
                                                }
                                            }
                                        }
                                        PagePayload::Plain { buf, start } => {
                                            for off in 0..step {
                                                let r = page.row_pos + off;
                                                let dst = start_out + off;
                                                if page.is_row_valid(r) {
                                                    bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    let bo = *start + nn * 8;
                                                    out.push(i64::from_le_bytes(buf[bo..bo + 8].try_into().unwrap()));
                                                    nn += 1;
                                                } else {
                                                    out.push(0);
                                                }
                                            }
                                        }
                                        PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                    }
                                    page.row_pos += step;
                                    page.non_null_pos = nn;
                                }
                            }
                            Some(ks) => {
                                let k_start = kept_cursor;
                                while kept_cursor < ks.len() && ks[kept_cursor] < step_end {
                                    kept_cursor += 1;
                                }
                                let k_slice = &ks[k_start..kept_cursor];
                                if k_slice.is_empty() {
                                    page.advance(step, false)?;
                                } else if page.valid_bits.is_none() {
                                    let start_out = out.len();
                                    if let Some(bm) = validity.as_mut() {
                                        for j in start_out..start_out + k_slice.len() {
                                            bm[j >> 3] |= 1u8 << (j & 7);
                                        }
                                    }
                                    match &page.payload {
                                        PagePayload::DictIds { ids } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            let base_nn = page.non_null_pos;
                                            out.extend(k_slice.iter().map(|&kr| {
                                                d[ids[base_nn + (kr - row_base)] as usize]
                                            }));
                                        }
                                        PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            let pack = &buf[*pack_start..];
                                            let bw_u = *bw as usize;
                                            let mask = (1u64 << bw_u) - 1;
                                            let base_nn = page.non_null_pos;
                                            out.extend(k_slice.iter().map(|&kr| {
                                                let idx = base_nn + (kr - row_base);
                                                d[extract_bitpacked_id(pack, bw_u, mask, idx)]
                                            }));
                                        }
                                        PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                            let FastDict::I64(d) = &self.dict else {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': missing dictionary",
                                                    self.col_name
                                                )));
                                            };
                                            let stream = &buf[*stream_start..];
                                            let bw_u = *bw as usize;
                                            let mask = (1u64 << bw_u) - 1;
                                            let st_u = *stride as usize;
                                            let base_nn = page.non_null_pos;
                                            out.extend(k_slice.iter().map(|&kr| {
                                                let idx = base_nn + (kr - row_base);
                                                d[extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, idx)]
                                            }));
                                        }
                                        PagePayload::Plain { buf, start } => {
                                            let base_nn = page.non_null_pos;
                                            let b_end = *start + (base_nn + step) * 8;
                                            if b_end > buf.len() {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': short PLAIN page",
                                                    self.col_name
                                                )));
                                            }
                                            let src = &buf[*start..b_end];
                                            out.extend(k_slice.iter().map(|&kr| {
                                                let bo = (base_nn + (kr - row_base)) * 8;
                                                i64::from_le_bytes(src[bo..bo + 8].try_into().unwrap())
                                            }));
                                        }
                                        PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                    }
                                    page.row_pos += step;
                                    page.non_null_pos += step;
                                } else {
                                    let mut ki = 0usize;
                                    let mut nn = page.non_null_pos;
                                    for off in 0..step {
                                        let r = page.row_pos + off;
                                        let valid = page.is_row_valid(r);
                                        let want = ki < k_slice.len() && k_slice[ki] == row_base + off;
                                        if want {
                                            let dst = out.len();
                                            if valid {
                                                if let Some(bm) = validity.as_mut() {
                                                    bm[dst >> 3] |= 1u8 << (dst & 7);
                                                }
                                                match &page.payload {
                                                    PagePayload::DictIds { ids } => {
                                                        let FastDict::I64(d) = &self.dict else {
                                                            return Err(Error::Transfer(format!(
                                                                "iceberg fast read '{}': missing dictionary",
                                                                self.col_name
                                                            )));
                                                        };
                                                        out.push(d[ids[nn] as usize]);
                                                    }
                                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                                        let FastDict::I64(d) = &self.dict else {
                                                            return Err(Error::Transfer(format!(
                                                                "iceberg fast read '{}': missing dictionary",
                                                                self.col_name
                                                            )));
                                                        };
                                                        let bw_u = *bw as usize;
                                                        let id = extract_bitpacked_id(&buf[*pack_start..], bw_u, (1u64 << bw_u) - 1, nn);
                                                        out.push(d[id]);
                                                    }
                                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                                        let FastDict::I64(d) = &self.dict else {
                                                            return Err(Error::Transfer(format!(
                                                                "iceberg fast read '{}': missing dictionary",
                                                                self.col_name
                                                            )));
                                                        };
                                                        let bw_u = *bw as usize;
                                                        let id = extract_chunked_id(&buf[*stream_start..], bw_u, (1u64 << bw_u) - 1, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, *stride as usize, nn);
                                                        out.push(d[id]);
                                                    }
                                                    PagePayload::Plain { buf, start } => {
                                                        let bo = *start + nn * 8;
                                                        out.push(i64::from_le_bytes(buf[bo..bo + 8].try_into().unwrap()));
                                                    }
                                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                                }
                                            } else {
                                                let _ = ensure_validity!(dst);
                                                out.push(0);
                                            }
                                            ki += 1;
                                        }
                                        if valid {
                                            nn += 1;
                                        }
                                    }
                                    page.row_pos += step;
                                    page.non_null_pos = nn;
                                }
                            }
                        }
                        row_base = step_end;
                    }
                    return Ok(FinishedCol::I64 { validity, data: out });
                }
                let (data, validity) = if from_i32 {
                    read_typed_fast!(
                        i64,
                        0i64,
                        init,
                        FastDict::I64(d) => d,
                        4,
                        |ch: &[u8]| Ok::<i64, Error>(i64::from(i32::from_le_bytes([
                            ch[0], ch[1], ch[2], ch[3]
                        ])))
                    )
                } else {
                    read_typed_fast!(
                        i64,
                        0i64,
                        init,
                        FastDict::I64(d) => d,
                        8,
                        |ch: &[u8]| {
                            let mut v = i64::from_le_bytes(ch.try_into().unwrap());
                            if ts_mul != 1 {
                                v = v.saturating_mul(ts_mul);
                            } else if ts_div != 1 {
                                v = v.div_euclid(ts_div);
                            }
                            Ok::<i64, Error>(v)
                        }
                    )
                };
                Ok(FinishedCol::I64 { validity, data })
            }
            FastKind::F32 => {
                let init = match recycle.take() {
                    Some(FinishedCol::F32 { mut data, .. }) => {
                        data.clear();
                        if data.capacity() < out_n { data.reserve(out_n); }
                        data
                    }
                    _ => Vec::with_capacity(out_n),
                };
                let (data, validity) = read_typed_fast!(
                    f32,
                    0.0f32,
                    init,
                    FastDict::F32(d) => d,
                    4,
                    |ch: &[u8]| Ok::<f32, Error>(f32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]))
                );
                Ok(FinishedCol::F32 { validity, data })
            }
            FastKind::F64 { from_f32 } => {
                let init = match recycle.take() {
                    Some(FinishedCol::F64 { mut data, .. }) => {
                        data.clear();
                        if data.capacity() < out_n { data.reserve(out_n); }
                        data
                    }
                    _ => Vec::with_capacity(out_n),
                };
                let (data, validity) = if from_f32 {
                    read_typed_fast!(
                        f64,
                        0.0f64,
                        init,
                        FastDict::F64(d) => d,
                        4,
                        |ch: &[u8]| Ok::<f64, Error>(f64::from(f32::from_le_bytes([
                            ch[0], ch[1], ch[2], ch[3]
                        ])))
                    )
                } else {
                    read_typed_fast!(
                        f64,
                        0.0f64,
                        init,
                        FastDict::F64(d) => d,
                        8,
                        |ch: &[u8]| Ok::<f64, Error>(f64::from_le_bytes(ch.try_into().unwrap()))
                    )
                };
                Ok(FinishedCol::F64 { validity, data })
            }
            FastKind::Dec128 { phys, rescale } => {
                let init = match recycle.take() {
                    Some(FinishedCol::Dec128 { mut data, .. }) => {
                        data.clear();
                        if data.capacity() < out_n { data.reserve(out_n); }
                        data
                    }
                    _ => Vec::with_capacity(out_n),
                };
                let (data, validity) = match phys {
                    DecPhys::I32 => read_typed_fast!(
                        i128,
                        0i128,
                        init,
                        FastDict::Dec128(d) => d,
                        4,
                        |ch: &[u8]| {
                            let mut v = i128::from(i32::from_le_bytes([ch[0], ch[1], ch[2], ch[3]]));
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            Ok::<i128, Error>(v)
                        }
                    ),
                    DecPhys::I64 => read_typed_fast!(
                        i128,
                        0i128,
                        init,
                        FastDict::Dec128(d) => d,
                        8,
                        |ch: &[u8]| {
                            let mut v = i128::from(i64::from_le_bytes(ch.try_into().unwrap()));
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            Ok::<i128, Error>(v)
                        }
                    ),
                    DecPhys::Flba(w) => read_typed_fast!(
                        i128,
                        0i128,
                        init,
                        FastDict::Dec128(d) => d,
                        w,
                        |ch: &[u8]| {
                            let mut v = be_twos_complement_to_i128(ch)?;
                            if let Some(m) = rescale {
                                v = v.saturating_mul(m);
                            }
                            Ok::<i128, Error>(v)
                        }
                    ),
                };
                Ok(FinishedCol::Dec128 { validity, data })
            }
            FastKind::Bool => {
                let mut data = vec![0u8; out_n.div_ceil(8)];
                let mut out_len = 0usize;
                let mut row_base = 0usize;
                let mut kept_cursor = 0usize;
                while row_base < nrows {
                    if !self.ensure_page()? {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short bool read ({row_base} < {nrows})",
                            self.col_name
                        )));
                    }
                    let page = self.cur.as_mut().unwrap();
                    let step = (nrows - row_base).min(page.remaining());
                    let step_end = row_base + step;
                    let src_bits: &[u8] = match &page.payload {
                        PagePayload::Plain { buf, start } => &buf[*start..],
                        PagePayload::BoolBits { bits } => bits.as_slice(),
                        PagePayload::DictIds { .. } | PagePayload::BitPackedDict { .. } | PagePayload::ChunkedBitPackedDict { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                    };
                    match kept {
                        None => {
                            let start_out = out_len;
                            if page.valid_bits.is_none() {
                                if let Some(bm) = validity.as_mut() {
                                    for j in start_out..start_out + step {
                                        bm[j >> 3] |= 1u8 << (j & 7);
                                    }
                                }
                                let nn0 = page.non_null_pos;
                                if (start_out & 7) == 0 && (nn0 & 7) == 0 {
                                    let full_bytes = step >> 3;
                                    data[start_out >> 3..(start_out >> 3) + full_bytes]
                                        .copy_from_slice(&src_bits[nn0 >> 3..(nn0 >> 3) + full_bytes]);
                                    for off in (full_bytes << 3)..step {
                                        let s = nn0 + off;
                                        if (src_bits[s >> 3] >> (s & 7)) & 1 == 1 {
                                            let d = start_out + off;
                                            data[d >> 3] |= 1u8 << (d & 7);
                                        }
                                    }
                                } else {
                                    for off in 0..step {
                                        let s = nn0 + off;
                                        if (src_bits[s >> 3] >> (s & 7)) & 1 == 1 {
                                            let d = start_out + off;
                                            data[d >> 3] |= 1u8 << (d & 7);
                                        }
                                    }
                                }
                                out_len += step;
                                page.row_pos += step;
                                page.non_null_pos += step;
                            } else {
                                let bm = ensure_validity!(start_out);
                                let mut nn = page.non_null_pos;
                                for off in 0..step {
                                    let r = page.row_pos + off;
                                    let dst = start_out + off;
                                    if page.is_row_valid(r) {
                                        bm[dst >> 3] |= 1u8 << (dst & 7);
                                        if (src_bits[nn >> 3] >> (nn & 7)) & 1 == 1 {
                                            data[dst >> 3] |= 1u8 << (dst & 7);
                                        }
                                        nn += 1;
                                    }
                                }
                                out_len += step;
                                page.row_pos += step;
                                page.non_null_pos = nn;
                            }
                        }
                        Some(k_all) => {
                            let k_start = kept_cursor;
                            while kept_cursor < k_all.len() && k_all[kept_cursor] < step_end {
                                kept_cursor += 1;
                            }
                            let k_slice = &k_all[k_start..kept_cursor];
                            if k_slice.is_empty() {
                                page.advance(step, false)?;
                            } else if page.valid_bits.is_none() {
                                let start_out = out_len;
                                if let Some(bm) = validity.as_mut() {
                                    for j in start_out..start_out + k_slice.len() {
                                        bm[j >> 3] |= 1u8 << (j & 7);
                                    }
                                }
                                let base_nn = page.non_null_pos;
                                for &kr in k_slice {
                                    let s = base_nn + (kr - row_base);
                                    if (src_bits[s >> 3] >> (s & 7)) & 1 == 1 {
                                        data[out_len >> 3] |= 1u8 << (out_len & 7);
                                    }
                                    out_len += 1;
                                }
                                page.row_pos += step;
                                page.non_null_pos += step;
                            } else {
                                let mut ki = 0usize;
                                let mut nn = page.non_null_pos;
                                for off in 0..step {
                                    let r = page.row_pos + off;
                                    let valid = page.is_row_valid(r);
                                    let want = ki < k_slice.len() && k_slice[ki] == row_base + off;
                                    if want {
                                        let dst = out_len;
                                        if valid {
                                            if let Some(bm) = validity.as_mut() {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                            }
                                            if (src_bits[nn >> 3] >> (nn & 7)) & 1 == 1 {
                                                data[dst >> 3] |= 1u8 << (dst & 7);
                                            }
                                        } else {
                                            let _ = ensure_validity!(dst);
                                        }
                                        out_len += 1;
                                        ki += 1;
                                    }
                                    if valid {
                                        nn += 1;
                                    }
                                }
                                page.row_pos += step;
                                page.non_null_pos = nn;
                            }
                        }
                    }
                    row_base = step_end;
                }
                Ok(FinishedCol::Bool { validity, data })
            }
            FastKind::Utf8 | FastKind::Bin => {
                let mut offsets: Vec<i32> = Vec::with_capacity(out_n + 1);
                offsets.push(0i32);
                let mut data: Vec<u8> = Vec::new();
                let mut row_base = 0usize;
                let mut kept_cursor = 0usize;
                while row_base < nrows {
                    if !self.ensure_page()? {
                        return Err(Error::Transfer(format!(
                            "iceberg fast read '{}': short bytes read ({row_base} < {nrows})",
                            self.col_name
                        )));
                    }
                    let page = self.cur.as_mut().unwrap();
                    let step = (nrows - row_base).min(page.remaining());
                    let step_end = row_base + step;
                    match kept {
                        None => {
                            let start_out = offsets.len() - 1;
                            if page.valid_bits.is_none() {
                                if let Some(bm) = validity.as_mut() {
                                    for j in start_out..start_out + step {
                                        bm[j >> 3] |= 1u8 << (j & 7);
                                    }
                                }
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let slice = &ids[page.non_null_pos..page.non_null_pos + step];
                                        let mut add_bytes = 0usize;
                                        for &id in slice {
                                            let u = id as usize;
                                            add_bytes += (d_off[u + 1] - d_off[u]) as usize;
                                        }
                                        data.reserve(add_bytes);
                                        for &id in slice {
                                            let u = id as usize;
                                            data.extend_from_slice(
                                                &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                            );
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let pack = &buf[*pack_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let base_nn = page.non_null_pos;
                                        for off in 0..step {
                                            let u = extract_bitpacked_id(pack, bw_u, mask, base_nn + off);
                                            data.extend_from_slice(
                                                &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                            );
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let stream = &buf[*stream_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let st_u = *stride as usize;
                                        let base_nn = page.non_null_pos;
                                        for off in 0..step {
                                            let u = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, base_nn + off);
                                            data.extend_from_slice(
                                                &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                            );
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::Plain { buf, .. } => {
                                        let mut pos = page.plain_byte_pos;
                                        for _ in 0..step {
                                            if pos + 4 > buf.len() {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': short PLAIN BYTE_ARRAY header",
                                                    self.col_name
                                                )));
                                            }
                                            let len = u32::from_le_bytes([
                                                buf[pos],
                                                buf[pos + 1],
                                                buf[pos + 2],
                                                buf[pos + 3],
                                            ]) as usize;
                                            pos += 4;
                                            if pos + len > buf.len() {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': short PLAIN BYTE_ARRAY body",
                                                    self.col_name
                                                )));
                                            }
                                            data.extend_from_slice(&buf[pos..pos + len]);
                                            pos += len;
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                        page.plain_byte_pos = pos;
                                    }
                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                }
                                page.row_pos += step;
                                page.non_null_pos += step;
                            } else {
                                let bm = ensure_validity!(start_out);
                                let mut nn = page.non_null_pos;
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                let u = ids[nn] as usize;
                                                data.extend_from_slice(
                                                    &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                                );
                                                nn += 1;
                                            }
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let pack = &buf[*pack_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                let u = extract_bitpacked_id(pack, bw_u, mask, nn);
                                                data.extend_from_slice(
                                                    &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                                );
                                                nn += 1;
                                            }
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let stream = &buf[*stream_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let st_u = *stride as usize;
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                let u = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, nn);
                                                data.extend_from_slice(
                                                    &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                                );
                                                nn += 1;
                                            }
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::Plain { buf, .. } => {
                                        let mut pos = page.plain_byte_pos;
                                        for off in 0..step {
                                            let r = page.row_pos + off;
                                            let dst = start_out + off;
                                            if page.is_row_valid(r) {
                                                bm[dst >> 3] |= 1u8 << (dst & 7);
                                                if pos + 4 > buf.len() {
                                                    return Err(Error::Transfer(format!(
                                                        "iceberg fast read '{}': short PLAIN BYTE_ARRAY",
                                                        self.col_name
                                                    )));
                                                }
                                                let len = u32::from_le_bytes([
                                                    buf[pos],
                                                    buf[pos + 1],
                                                    buf[pos + 2],
                                                    buf[pos + 3],
                                                ]) as usize;
                                                pos += 4;
                                                if pos + len > buf.len() {
                                                    return Err(Error::Transfer(format!(
                                                        "iceberg fast read '{}': short PLAIN BYTE_ARRAY body",
                                                        self.col_name
                                                    )));
                                                }
                                                data.extend_from_slice(&buf[pos..pos + len]);
                                                pos += len;
                                                nn += 1;
                                            }
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                        page.plain_byte_pos = pos;
                                    }
                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                }
                                page.row_pos += step;
                                page.non_null_pos = nn;
                            }
                        }
                        Some(k_all) => {
                            let k_start = kept_cursor;
                            while kept_cursor < k_all.len() && k_all[kept_cursor] < step_end {
                                kept_cursor += 1;
                            }
                            let k_slice = &k_all[k_start..kept_cursor];
                            if k_slice.is_empty() {
                                page.advance(step, true)?;
                            } else if page.valid_bits.is_none() {
                                let start_out = offsets.len() - 1;
                                if let Some(bm) = validity.as_mut() {
                                    for j in start_out..start_out + k_slice.len() {
                                        bm[j >> 3] |= 1u8 << (j & 7);
                                    }
                                }
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let base_nn = page.non_null_pos;
                                        for &kr in k_slice {
                                            let u = ids[base_nn + (kr - row_base)] as usize;
                                            data.extend_from_slice(
                                                &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                            );
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let pack = &buf[*pack_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let base_nn = page.non_null_pos;
                                        for &kr in k_slice {
                                            let u = extract_bitpacked_id(pack, bw_u, mask, base_nn + (kr - row_base));
                                            data.extend_from_slice(
                                                &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                            );
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                        let FastDict::Bytes {
                                            offsets: d_off,
                                            data: d_dat,
                                        } = &self.dict
                                        else {
                                            return Err(Error::Transfer(format!(
                                                "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                self.col_name
                                            )));
                                        };
                                        let stream = &buf[*stream_start..];
                                        let bw_u = *bw as usize;
                                        let mask = (1u64 << bw_u) - 1;
                                        let st_u = *stride as usize;
                                        let base_nn = page.non_null_pos;
                                        for &kr in k_slice {
                                            let u = extract_chunked_id(stream, bw_u, mask, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, st_u, base_nn + (kr - row_base));
                                            data.extend_from_slice(
                                                &d_dat[d_off[u] as usize..d_off[u + 1] as usize],
                                            );
                                            offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        }
                                    }
                                    PagePayload::Plain { buf, .. } => {
                                        let mut pos = page.plain_byte_pos;
                                        let mut ki = 0usize;
                                        for off in 0..step {
                                            if pos + 4 > buf.len() {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': short PLAIN BYTE_ARRAY",
                                                    self.col_name
                                                )));
                                            }
                                            let len = u32::from_le_bytes([
                                                buf[pos],
                                                buf[pos + 1],
                                                buf[pos + 2],
                                                buf[pos + 3],
                                            ]) as usize;
                                            pos += 4;
                                            if pos + len > buf.len() {
                                                return Err(Error::Transfer(format!(
                                                    "iceberg fast read '{}': short PLAIN BYTE_ARRAY body",
                                                    self.col_name
                                                )));
                                            }
                                            if ki < k_slice.len() && k_slice[ki] == row_base + off {
                                                data.extend_from_slice(&buf[pos..pos + len]);
                                                offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                                ki += 1;
                                            }
                                            pos += len;
                                        }
                                        page.plain_byte_pos = pos;
                                    }
                                    PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                }
                                page.row_pos += step;
                                page.non_null_pos += step;
                            } else {
                                let mut ki = 0usize;
                                let mut nn = page.non_null_pos;
                                let mut pos = page.plain_byte_pos;
                                for off in 0..step {
                                    let r = page.row_pos + off;
                                    let valid = page.is_row_valid(r);
                                    let want = ki < k_slice.len() && k_slice[ki] == row_base + off;
                                    if valid {
                                        match &page.payload {
                                            PagePayload::DictIds { ids } => {
                                                if want {
                                                    let dst = offsets.len() - 1;
                                                    if let Some(bm) = validity.as_mut() {
                                                        bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    }
                                                    let FastDict::Bytes {
                                                        offsets: d_off,
                                                        data: d_dat,
                                                    } = &self.dict
                                                    else {
                                                        return Err(Error::Transfer(format!(
                                                            "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                            self.col_name
                                                        )));
                                                    };
                                                    let u = ids[nn] as usize;
                                                    data.extend_from_slice(
                                                        &d_dat[d_off[u] as usize
                                                            ..d_off[u + 1] as usize],
                                                    );
                                                    offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                                    ki += 1;
                                                }
                                            }
                                            PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                                if want {
                                                    let dst = offsets.len() - 1;
                                                    if let Some(bm) = validity.as_mut() {
                                                        bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    }
                                                    let FastDict::Bytes {
                                                        offsets: d_off,
                                                        data: d_dat,
                                                    } = &self.dict
                                                    else {
                                                        return Err(Error::Transfer(format!(
                                                            "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                            self.col_name
                                                        )));
                                                    };
                                                    let bw_u = *bw as usize;
                                                    let u = extract_bitpacked_id(&buf[*pack_start..], bw_u, (1u64 << bw_u) - 1, nn);
                                                    data.extend_from_slice(
                                                        &d_dat[d_off[u] as usize
                                                            ..d_off[u + 1] as usize],
                                                    );
                                                    offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                                    ki += 1;
                                                }
                                            }
                                            PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } => {
                                                if want {
                                                    let dst = offsets.len() - 1;
                                                    if let Some(bm) = validity.as_mut() {
                                                        bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    }
                                                    let FastDict::Bytes {
                                                        offsets: d_off,
                                                        data: d_dat,
                                                    } = &self.dict
                                                    else {
                                                        return Err(Error::Transfer(format!(
                                                            "iceberg fast read '{}': missing BYTE_ARRAY dictionary",
                                                            self.col_name
                                                        )));
                                                    };
                                                    let bw_u = *bw as usize;
                                                    let u = extract_chunked_id(&buf[*stream_start..], bw_u, (1u64 << bw_u) - 1, *block_vals as usize, *full_blocks as usize, *hdr_len as usize, *tail_hdr_len as usize, *stride as usize, nn);
                                                    data.extend_from_slice(
                                                        &d_dat[d_off[u] as usize
                                                            ..d_off[u + 1] as usize],
                                                    );
                                                    offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                                    ki += 1;
                                                }
                                            }
                                            PagePayload::Plain { buf, .. } => {
                                                if pos + 4 > buf.len() {
                                                    return Err(Error::Transfer(format!(
                                                        "iceberg fast read '{}': short PLAIN BYTE_ARRAY",
                                                        self.col_name
                                                    )));
                                                }
                                                let len = u32::from_le_bytes([
                                                    buf[pos],
                                                    buf[pos + 1],
                                                    buf[pos + 2],
                                                    buf[pos + 3],
                                                ]) as usize;
                                                pos += 4;
                                                if pos + len > buf.len() {
                                                    return Err(Error::Transfer(format!(
                                                        "iceberg fast read '{}': short PLAIN BYTE_ARRAY body",
                                                        self.col_name
                                                    )));
                                                }
                                                if want {
                                                    let dst = offsets.len() - 1;
                                                    if let Some(bm) = validity.as_mut() {
                                                        bm[dst >> 3] |= 1u8 << (dst & 7);
                                                    }
                                                    data.extend_from_slice(&buf[pos..pos + len]);
                                                    offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                                    ki += 1;
                                                }
                                                pos += len;
                                            }
                                            PagePayload::BoolBits { .. } | PagePayload::RawRleDict { .. } => unreachable!(),
                                        }
                                        nn += 1;
                                    } else if want {
                                        let dst = offsets.len() - 1;
                                        let _ = ensure_validity!(dst);
                                        offsets.push(i32::try_from(data.len()).map_err(|_| Error::Transfer("iceberg fast read: byte array batch > 2 GiB".into()))?);
                                        ki += 1;
                                    }
                                }
                                page.row_pos += step;
                                page.non_null_pos = nn;
                                page.plain_byte_pos = pos;
                            }
                        }
                    }
                    row_base = step_end;
                }
                Ok(match self.kind {
                    FastKind::Utf8 => FinishedCol::Utf8 {
                        validity,
                        offsets,
                        data,
                    },
                    _ => FinishedCol::Bin {
                        validity,
                        offsets,
                        data,
                    },
                })
            }
        }
    }
}

enum IceColReader {
    Fast(FastPageColReader),
    Generic {
        reader: ColumnReader,
        col_desc: ColumnDescPtr,
        spec: ColSpec,
    },
    Null {
        kind: ArrowKind,
    },
}

impl IceColReader {
    fn open(
        sparse: &Arc<SparseChunkReader>,
        rg: &RowGroupMetaData,
        rg_rows: usize,
        col_desc: ColumnDescPtr,
        pq_idx: usize,
        spec: &ColSpec,
    ) -> Result<Self> {
        let meta = rg.column(pq_idx);
        let (col_start, col_len) = meta.byte_range();
        let can_slice = matches!(
            meta.compression(),
            Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
        );
        if can_slice {
            if let Ok(chunk) = sparse.find_page_buf(col_start, col_len as usize) {
                if let Ok(cursor) = SlicePageCursor::try_new_buf(chunk, meta.compression()) {
                    if let Ok(fast) =
                        FastPageColReader::try_new(&col_desc, meta, spec, PageSource::Slice(cursor))
                    {
                        return Ok(IceColReader::Fast(fast));
                    }
                }
            }
        }
        let pr = SerializedPageReader::new(Arc::clone(sparse), meta, rg_rows, None).map_err(
            |e| Error::Transfer(format!("iceberg read: page reader {pq_idx}: {e}")),
        )?;
        let boxed: Box<dyn PageReader> = Box::new(pr);
        match FastPageColReader::try_new(&col_desc, meta, spec, PageSource::Generic(boxed)) {
            Ok(fast) => Ok(IceColReader::Fast(fast)),
            Err(PageSource::Generic(fallback_pr)) => Ok(IceColReader::Generic {
                reader: get_column_reader(col_desc.clone(), fallback_pr),
                col_desc,
                spec: spec.clone(),
            }),
            Err(PageSource::Slice(_)) => unreachable!(),
        }
    }

    fn is_compressed(&self) -> bool {
        match self {
            IceColReader::Fast(f) => match &f.pages {
                PageSource::Slice(c) => !matches!(c.compression, Compression::UNCOMPRESSED),
                PageSource::Generic(_) => true,
            },
            IceColReader::Generic { .. } => true,
            IceColReader::Null { .. } => false,
        }
    }

    fn read_batch(&mut self, nrows: usize, kept: Option<&[usize]>) -> Result<FinishedCol> {
        self.read_batch_recycled(nrows, kept, None)
    }

    fn read_batch_recycled(
        &mut self,
        nrows: usize,
        kept: Option<&[usize]>,
        recycle: Option<FinishedCol>,
    ) -> Result<FinishedCol> {
        match self {
            IceColReader::Fast(f) => f.read_batch_recycled(nrows, kept, recycle),
            IceColReader::Generic {
                reader,
                col_desc,
                spec,
            } => {
                let col = read_parquet_col_batch(reader, col_desc, spec, nrows)?;
                Ok(match kept {
                    Some(k) if k.len() < nrows => take_rows_col(&col, k),
                    _ => col,
                })
            }
            IceColReader::Null { kind } => Ok(make_null_col(*kind, kept.map_or(nrows, |k| k.len()))),
        }
    }

    fn skip(&mut self, nrows: usize) -> Result<()> {
        match self {
            IceColReader::Fast(f) => f.skip(nrows),
            IceColReader::Generic { reader, spec, .. } => {
                let mut rem = nrows;
                while rem > 0 {
                    let skipped = match reader {
                        ColumnReader::BoolColumnReader(r) => r.skip_records(rem),
                        ColumnReader::Int32ColumnReader(r) => r.skip_records(rem),
                        ColumnReader::Int64ColumnReader(r) => r.skip_records(rem),
                        ColumnReader::Int96ColumnReader(r) => r.skip_records(rem),
                        ColumnReader::FloatColumnReader(r) => r.skip_records(rem),
                        ColumnReader::DoubleColumnReader(r) => r.skip_records(rem),
                        ColumnReader::ByteArrayColumnReader(r) => r.skip_records(rem),
                        ColumnReader::FixedLenByteArrayColumnReader(r) => r.skip_records(rem),
                    }
                    .map_err(|e| {
                        Error::Transfer(format!("iceberg read skip '{}': {e}", spec.name))
                    })?;
                    if skipped == 0 {
                        break;
                    }
                    rem -= skipped;
                }
                Ok(())
            }
            IceColReader::Null { .. } => Ok(()),
        }
    }
}

/// Decode `nrows` logical rows from one open Parquet `ColumnReader` into a `FinishedCol` (fallback).
fn read_parquet_col_batch(
    reader: &mut ColumnReader,
    col_desc: &ColumnDescPtr,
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
            if validity.is_none() {
                for (i, &b) in vals.iter().enumerate() {
                    if b {
                        bits[i >> 3] |= 1u8 << (i & 7);
                    }
                }
            } else {
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        if vals[vi] {
                            bits[i >> 3] |= 1u8 << (i & 7);
                        }
                        vi += 1;
                    }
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
            if validity.is_none() {
                for (o, &v) in out.iter_mut().zip(vals.iter()) {
                    *o = v as i16;
                }
            } else {
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        out[i] = vals[vi] as i16;
                        vi += 1;
                    }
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
        (ArrowKind::Int64, ColumnReader::Int32ColumnReader(r)) => {
            let mut vals = Vec::with_capacity(nrows);
            read_typed!(r, vals);
            let validity = build_validity_from_defs(&defs, max_def, nrows);
            let mut out = vec![0i64; nrows];
            if validity.is_none() {
                for (o, &v) in out.iter_mut().zip(vals.iter()) {
                    *o = i64::from(v);
                }
            } else {
                let mut vi = 0usize;
                for i in 0..nrows {
                    if defs[i] == max_def {
                        out[i] = i64::from(vals[vi]);
                        vi += 1;
                    }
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
            let est_bytes: usize = vals.iter().map(|v| v.len()).sum();
            let mut data = Vec::with_capacity(if spec.is_uuid { nrows * 36 } else { est_bytes });
            offsets.push(0i32);
            if validity.is_none() && !spec.is_uuid {
                for v in &vals {
                    data.extend_from_slice(v.data());
                    offsets.push(i32::try_from(data.len()).map_err(|_| {
                        Error::Transfer(format!(
                            "iceberg read: column '{}' batch exceeds 2 GiB",
                            spec.name
                        ))
                    })?);
                }
            } else {
                let mut vi = 0usize;
                let mut ubuf = [0u8; 36];
                for i in 0..nrows {
                    if max_def == 0 || defs[i] == max_def {
                        let b = vals[vi].data();
                        if spec.is_uuid && b.len() == 16 {
                            if let Ok(u) = uuid::Uuid::from_slice(b) {
                                data.extend_from_slice(u.hyphenated().encode_lower(&mut ubuf).as_bytes());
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
            let mut data = Vec::with_capacity(if spec.is_uuid { nrows * 36 } else { nrows * 16 });
            offsets.push(0i32);
            let mut vi = 0usize;
            let mut ubuf = [0u8; 36];
            for i in 0..nrows {
                if max_def == 0 || defs[i] == max_def {
                    let b = vals[vi].data();
                    if spec.is_uuid && b.len() == 16 {
                        if let Ok(u) = uuid::Uuid::from_slice(b) {
                            data.extend_from_slice(u.hyphenated().encode_lower(&mut ubuf).as_bytes());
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
            let est_bytes: usize = vals.iter().map(|v| v.len()).sum();
            let mut data = Vec::with_capacity(est_bytes);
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
            let mut data = Vec::with_capacity(nrows * 16);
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
/// using direct `SerializedPageReader` (zero Thrift footer re-parse) and `IceColReader`,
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
    let batch_rows = adaptive_decode_batch_rows(cols, 32);

    let mut file_row_offset: i64 = 0;
    for rg in md.row_groups() {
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

        let sparse_reader = Arc::new(SparseChunkReader::new(file_size, segments));
        let mut col_readers: Vec<IceColReader> = Vec::with_capacity(cols.len());
        for (ci, spec) in cols.iter().enumerate() {
            match resolved[ci] {
                Some(pq_idx) => col_readers.push(IceColReader::open(
                    &sparse_reader,
                    rg,
                    rg_rows,
                    descr.column(pq_idx),
                    pq_idx,
                    spec,
                )?),
                None => col_readers.push(IceColReader::Null { kind: spec.kind }),
            }
        }

        let mut done_in_rg = 0usize;
        while done_in_rg < rg_rows {
            let take = (rg_rows - done_in_rg).min(batch_rows);
            let mut batch_cols = Vec::with_capacity(cols.len());
            for cr in &mut col_readers {
                batch_cols.push(cr.read_batch(take, None)?);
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

/// Load all applicable Iceberg v2 `EqualityDeletes` files (`del_seq > min_data_seq`).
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
                async move { st.get_range_bytes(&k, start, len).await }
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

/// Load all applicable Iceberg v2 `PositionDeletes` files (`del_seq >= min_data_seq`).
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
                async move { st.get_range_bytes(&k, start, len).await }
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

/// Filter one decoded batch against `PositionDeletes`, `EqualityDeletes`, `KeyGate`s, and
/// optional exact `[lo, hi]` `key_range_col`, returning ONLY the first `num_projected` columns.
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
             pre_gids: None });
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
         pre_gids: None });
    }
    let proj_cols = all_cols[..num_projected]
        .iter()
        .map(|c| take_rows_col(c, &kept))
        .collect();
    Some(ArrowBatch {
        rows: kept.len(),
        cols: proj_cols,
     pre_gids: None })
}

/// Evaluate `key_range_col`, `pos_del_map`, and `gates` against ONLY the pre-decoded filter columns,
/// returning `kept` row indices (`0..nrows`). Fast-pathed for the common single-gate I64/I32 case!
fn compute_kept_rows(
    file_row_offset: i64,
    nrows: usize,
    decoded: &[Option<FinishedCol>],
    num_proj: usize,
    data_seq: i64,
    pos_del_map: Option<&FoldMap<i64, i64>>,
    gates: &[Arc<KeyGate>],
    key_range_col: Option<(usize, i64, i64)>,
    kept: &mut Vec<usize>,
) {
    kept.clear();
    let has_pos = pos_del_map.is_some_and(|m| !m.is_empty());

    // Ultra-fast lane: single non-null I64/I32 gate (e.g. `B6`/`B7`/`B8` 1B x 100M join), no pos deletes,
    // including when `key_range_col` is subsumed by the gate's `[lo, hi]` bounds!
    if !has_pos
        && gates.len() == 1
        && gates[0].col < num_proj
        && key_range_col.is_none_or(|(kc, _, _)| kc == gates[0].col)
    {
        let g = &gates[0];
        let (glo, ghi) = g.key_bounds();
        let (clip_lo, clip_hi) = match key_range_col {
            Some((_, klo, khi)) => (glo.max(klo), ghi.min(khi)),
            None => (glo, ghi),
        };
        if clip_lo > clip_hi {
            return;
        }
        match decoded[g.col].as_ref() {
            Some(FinishedCol::I64 {
                validity: None,
                data,
            }) => {
                for (r, &k) in data.iter().enumerate() {
                    if k >= clip_lo && k <= clip_hi && g.has(k) {
                        kept.push(r);
                    }
                }
                return;
            }
            Some(FinishedCol::I32 {
                validity: None,
                data,
            }) => {
                for (r, &k) in data.iter().enumerate() {
                    let k64 = i64::from(k);
                    if k64 >= clip_lo && k64 <= clip_hi && g.has(k64) {
                        kept.push(r);
                    }
                }
                return;
            }
            _ => {}
        }
    }

    // Fast lane: single key_range_col on non-null I64/I32, no gates or pos deletes.
    if !has_pos && gates.is_empty() {
        if let Some((kpos, lo, hi)) = key_range_col {
            match decoded[kpos].as_ref() {
                Some(FinishedCol::I64 {
                    validity: None,
                    data,
                }) => {
                    for (r, &k) in data.iter().enumerate() {
                        if k >= lo && k <= hi {
                            kept.push(r);
                        }
                    }
                    return;
                }
                Some(FinishedCol::I32 {
                    validity: None,
                    data,
                }) => {
                    for (r, &k) in data.iter().enumerate() {
                        let k64 = i64::from(k);
                        if k64 >= lo && k64 <= hi {
                            kept.push(r);
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
    }

    'row: for r in 0..nrows {
        if let Some((kpos, lo, hi)) = key_range_col {
            let col = decoded[kpos].as_ref().unwrap();
            match col_i64_at(col, r) {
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
        for g in gates {
            if g.col < num_proj {
                let col = decoded[g.col].as_ref().unwrap();
                match col_i64_at(col, r) {
                    Some(k) if g.has(k) => {}
                    _ => continue 'row,
                }
            }
        }
        kept.push(r);
    }
}

/// Stream one Iceberg Parquet data file with byte-budgeted row-group prefetching,
/// direct `SerializedPageReader`, fast-path page decoding, and late materialization.
#[allow(clippy::too_many_arguments)]
struct AbortOnDropHandle<T>(Option<tokio::task::JoinHandle<T>>);
impl<T> AbortOnDropHandle<T> {
    fn spawn<F>(fut: F) -> Self
    where
        F: std::future::Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        Self(Some(tokio::spawn(fut)))
    }
    async fn join(&mut self) -> std::result::Result<T, tokio::task::JoinError> {
        self.0.take().expect("joined once").await
    }
}
impl<T> std::future::Future for AbortOnDropHandle<T> {
    type Output = std::result::Result<T, tokio::task::JoinError>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let h = self.0.as_mut().expect("polled after completion");
        match std::pin::Pin::new(h).poll(cx) {
            std::task::Poll::Ready(res) => {
                self.0 = None;
                std::task::Poll::Ready(res)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

impl<T> Drop for AbortOnDropHandle<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort();
        }
    }
}

struct RgPrefetchStream<T> {
    rx: mpsc::Receiver<AbortOnDropHandle<Result<Option<(T, tokio::sync::OwnedSemaphorePermit)>>>>,
    _guard: AbortOnDropHandle<()>,
    preserve_order: bool,
    rx_done: bool,
    inflight: FuturesUnordered<AbortOnDropHandle<Result<Option<(T, tokio::sync::OwnedSemaphorePermit)>>>>,
}

impl<T: Send + 'static> RgPrefetchStream<T> {
    async fn next(&mut self) -> Option<Result<Option<(T, tokio::sync::OwnedSemaphorePermit)>>> {
        if self.preserve_order {
            let mut h = self.rx.recv().await?;
            return match h.join().await {
                Ok(res) => Some(res),
                Err(e) => Some(Err(Error::Transfer(format!("iceberg read: rg prefetch join: {e}")))),
            };
        }
        loop {
            while let Ok(h) = self.rx.try_recv() {
                self.inflight.push(h);
            }
            if self.inflight.is_empty() {
                if self.rx_done {
                    return None;
                }
                match self.rx.recv().await {
                    Some(h) => {
                        self.inflight.push(h);
                        while let Ok(h2) = self.rx.try_recv() {
                            self.inflight.push(h2);
                        }
                    }
                    None => {
                        self.rx_done = true;
                        return None;
                    }
                }
            }
            tokio::select! {
                Some(joined) = self.inflight.next() => {
                    return match joined {
                        Ok(res) => Some(res),
                        Err(e) => Some(Err(Error::Transfer(format!("iceberg read: rg prefetch join: {e}")))),
                    };
                }
                maybe_h = self.rx.recv(), if !self.rx_done => {
                    match maybe_h {
                        Some(h) => self.inflight.push(h),
                        None => self.rx_done = true,
                    }
                }
            }
        }
    }
}

/// Deadlock-free background row-group prefetcher:
/// 1. Reserves an `mpsc` slot FIRST (bounding in-flight handles to `rg_prefetch`).
/// 2. Acquires `raw_sem` permits IN STRICT SEQUENTIAL RG ORDER (`RG 0 -> RG 1 -> RG 2`),
///    making semaphore-order inversion impossible even when `need_bytes >= raw_budget`.
/// 3. Spawns each S3 Range GET via `AbortOnDropHandle::spawn` and hands the handle into
///    `chan_slot.send` (non-blocking), so the consumer can immediately await `RG 0` while
///    the producer prefetches `RG 1..k` on Tokio's reactor.
/// Dropping `RgPrefetchStream` (e.g. `LIMIT 101` early exit) aborts the producer AND all
/// queued/in-flight fetch tasks immediately, releasing every semaphore permit.
fn spawn_rg_prefetcher<In, Out, C, F, Fut>(
    items: Vec<(In, u64)>,
    rg_prefetch: usize,
    raw_sem: Arc<Semaphore>,
    raw_budget: usize,
    preserve_order: bool,
    is_closed: C,
    mut fetch: F,
) -> RgPrefetchStream<Out>
where
    In: Send + 'static,
    Out: Send + 'static,
    C: Fn() -> bool + Send + Sync + 'static,
    F: FnMut(In) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<Out>> + Send + 'static,
{
    let (rg_tx, rg_rx) = mpsc::channel(rg_prefetch.max(1));
    let guard = AbortOnDropHandle::spawn(async move {
        for (item, need_bytes) in items {
            if is_closed() || rg_tx.is_closed() {
                break;
            }
            let Ok(chan_slot) = rg_tx.reserve().await else {
                break;
            };
            if is_closed() {
                break;
            }
            let permits = (need_bytes as usize).clamp(1, raw_budget) as u32;
            let permit = match raw_sem.clone().acquire_many_owned(permits).await {
                Ok(p) => p,
                Err(_) => {
                    chan_slot.send(AbortOnDropHandle::spawn(async {
                        Err(Error::Transfer("iceberg read: raw budget semaphore closed".into()))
                    }));
                    break;
                }
            };
            if is_closed() {
                break;
            }
            let fut = fetch(item);
            let h = AbortOnDropHandle::spawn(async move {
                let out = fut.await?;
                Ok(Some((out, permit)))
            });
            chan_slot.send(h);
        }
    });
    RgPrefetchStream {
        rx: rg_rx,
        _guard: guard,
        preserve_order,
        rx_done: false,
        inflight: FuturesUnordered::new(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn stream_one_data_file(
    df: PlannedDataFile,
    st: IceStorage,
    tx: BatchTx,
    proj: Arc<Vec<ColSpec>>,
    specs_map: Arc<HashMap<i32, ColSpec>>,
    eqs: Arc<Vec<EqDeleteIndex>>,
    pds: Arc<FoldMap<String, FoldMap<i64, i64>>>,
    gs: Arc<Vec<Arc<KeyGate>>>,
    key_range_fid: Option<(i32, i64, i64)>,
    raw_sem: Arc<Semaphore>,
    raw_budget: usize,
    rg_prefetch: usize,
    preserve_order: bool,
    recycle_pool: Arc<std::sync::Mutex<Vec<ArrowBatch>>>,
) -> Result<()> {
    if tx.is_closed() {
        return Ok(());
    }
    let footer = fetch_parquet_footer(&st, &df.key, &df.uri, df.file_size).await?;
    stream_one_data_file_with_footer(
        df,
        footer,
        st,
        tx,
        proj,
        specs_map,
        eqs,
        pds,
        gs,
        key_range_fid,
        raw_sem,
        raw_budget,
        rg_prefetch,
        preserve_order,
        recycle_pool,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn stream_one_data_file_with_footer(
    df: PlannedDataFile,
    footer: (Arc<ParquetMetaData>, u64, Bytes),
    st: IceStorage,
    tx: BatchTx,
    proj: Arc<Vec<ColSpec>>,
    specs_map: Arc<HashMap<i32, ColSpec>>,
    eqs: Arc<Vec<EqDeleteIndex>>,
    pds: Arc<FoldMap<String, FoldMap<i64, i64>>>,
    gs: Arc<Vec<Arc<KeyGate>>>,
    key_range_fid: Option<(i32, i64, i64)>,
    raw_sem: Arc<Semaphore>,
    raw_budget: usize,
    rg_prefetch: usize,
    preserve_order: bool,
    recycle_pool: Arc<std::sync::Mutex<Vec<ArrowBatch>>>,
) -> Result<()> {
    if tx.is_closed() {
        return Ok(());
    }
    let (md, tail_start, tail_bytes) = footer;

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
                    Error::Transfer(format!("iceberg read: missing equality field_id {fid}"))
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
    let resolved = resolve_parquet_columns(&md, &file_cols);
    let descr = md.file_metadata().schema_descr();
    let rg_filter_pq_idx = key_range_col.and_then(|(pos, _, _)| resolved[pos]);
    let gate_pq_checks: Vec<(usize, Arc<KeyGate>)> = gs
        .iter()
        .filter_map(|g| {
            if g.col < num_proj {
                resolved[g.col].map(|pq_idx| (pq_idx, Arc::clone(g)))
            } else {
                None
            }
        })
        .collect();

    fn rg_col_fully_within_i64_range(rg: &RowGroupMetaData, pq_idx: usize, lo: i64, hi: i64) -> bool {
        let Some(stats) = rg.column(pq_idx).statistics() else {
            return false;
        };
        if stats.null_count_opt() != Some(0) {
            return false;
        }
        match stats {
            Statistics::Int64(s) => s.min_opt().is_some_and(|&mn| mn >= lo) && s.max_opt().is_some_and(|&mx| mx <= hi),
            Statistics::Int32(s) => s.min_opt().is_some_and(|&mn| i64::from(mn) >= lo) && s.max_opt().is_some_and(|&mx| i64::from(mx) <= hi),
            _ => false,
        }
    }

    // Identify surviving row groups and their byte ranges upfront (0 I/O for pruned RGs).
    let mut surviving_rgs: Vec<(usize, i64, usize, Vec<(u64, u64)>, u64, bool, bool)> = Vec::new();
    let mut file_row_offset: i64 = 0;
    for (rg_idx, rg) in md.row_groups().iter().enumerate() {
        let rg_rows = rg.num_rows() as usize;
        if rg_rows == 0 {
            continue;
        }
        let mut keep = true;
        let mut rg_fully_in_range = false;
        if let (Some(pq_idx), Some((_, lo, hi))) = (rg_filter_pq_idx, key_range_fid) {
            if !row_group_matches_key_range(rg, pq_idx, lo, hi) {
                keep = false;
            } else {
                rg_fully_in_range = rg_col_fully_within_i64_range(rg, pq_idx, lo, hi);
            }
        }
        if keep {
            for (pq_idx, g) in &gate_pq_checks {
                if !row_group_matches_gate(rg, *pq_idx, g) {
                    keep = false;
                    break;
                }
            }
        }
        if keep {
            let skip_extra_key_col = rg_fully_in_range
                && key_range_col.is_some_and(|(kpos, _, _)| kpos >= num_proj);
            let mut needed_ranges: Vec<(u64, u64)> = Vec::with_capacity(resolved.len());
            for (ci, &pq_opt) in resolved.iter().enumerate() {
                if skip_extra_key_col && key_range_col.is_some_and(|(kpos, _, _)| ci == kpos) {
                    continue;
                }
                if let Some(pq_idx) = pq_opt {
                    let (off, len) = rg.column(pq_idx).byte_range();
                    needed_ranges.push((off, len));
                }
            }
            let needs_tail = !tail_bytes.is_empty()
                && needed_ranges
                    .iter()
                    .any(|&(s, l)| l > 0 && s >= tail_start && s.saturating_add(l) <= df.file_size);
            let raw_rg_bytes: u64 = needed_ranges.iter().map(|&(_, l)| l).sum();
            let eff_gap: u64 = adaptive_coalesce_gap(raw_rg_bytes);
            let coalesced = if tail_bytes.is_empty() {
                coalesce_ranges_with_gap(&needed_ranges, df.file_size, df.file_size, eff_gap)
            } else {
                coalesce_ranges_with_gap(&needed_ranges, tail_start, df.file_size, eff_gap)
            };
            let need_bytes: u64 = coalesced.iter().map(|&(_, l)| l).sum();
            surviving_rgs.push((rg_idx, file_row_offset, rg_rows, coalesced, need_bytes, needs_tail, rg_fully_in_range));
        }
        file_row_offset += rg_rows as i64;
    }

    if surviving_rgs.is_empty() {
        return Ok(());
    }

    let can_late_materialize =
        applicable_eq.is_empty() && (key_range_col.is_some() || !gs.is_empty());
    let single_fused_gate: Option<usize> = if can_late_materialize
        && pos_del_for_file.is_none_or(|m| m.is_empty())
        && gs.len() == 1
        && gs[0].col < num_proj
        && key_range_col.is_none_or(|(kc, _, _)| kc == gs[0].col)
    {
        Some(gs[0].col)
    } else {
        None
    };
    let mut filter_col_flags = vec![false; file_cols.len()];
    if can_late_materialize {
        if let Some((kpos, _, _)) = key_range_col {
            filter_col_flags[kpos] = true;
        }
        for g in gs.iter() {
            if g.col < num_proj {
                filter_col_flags[g.col] = true;
            }
        }
    }

    let key_arc = Arc::new(df.key);
    let file_size = df.file_size;

    // Background S3 row-group prefetcher: drives up to `rg_prefetch` Range GETs continuously
    // on Tokio's reactor EVEN while this task decodes or awaits `tx.send`.
    let rg_items: Vec<_> = surviving_rgs
        .into_iter()
        .map(|(rg_idx, rg_row_off, rg_rows, coalesced, need_bytes, needs_tail, rg_fully_in_range)| {
            ((rg_idx, rg_row_off, rg_rows, coalesced, need_bytes, needs_tail, rg_fully_in_range), need_bytes)
        })
        .collect();
    let tx_bg = tx.clone();
    let mut rg_stream = spawn_rg_prefetcher(
        rg_items,
        rg_prefetch,
        Arc::clone(&raw_sem),
        raw_budget,
        preserve_order,
        move || tx_bg.is_closed(),
        move |(rg_idx, rg_row_off, rg_rows, coalesced, need_bytes, needs_tail, rg_fully_in_range)| {
            let st_c = st.clone();
            let k_c = Arc::clone(&key_arc);
            let tb_c = if needs_tail { tail_bytes.clone() } else { Bytes::new() };
            async move {
                let mut segments: Vec<(u64, ChunkBacking)> =
                    Vec::with_capacity(coalesced.len() + usize::from(!tb_c.is_empty()));
                if !tb_c.is_empty() {
                    segments.push((tail_start, ChunkBacking::Shared(tb_c)));
                }
                if !coalesced.is_empty() {
                    let reqs: Vec<(&str, u64, u64)> = coalesced
                        .iter()
                        .map(|&(s, l)| (k_c.as_str(), s, l))
                        .collect();
                    let bufs: Vec<Vec<u8>> = coalesced
                        .iter()
                        .map(|&(_, l)| checkout_range_buf(l as usize))
                        .collect();
                    let fetched = st_c.get_ranges_into_vecs(&reqs, bufs).await?;
                    for ((start, _), (filled, n)) in coalesced.into_iter().zip(fetched.into_iter()) {
                        segments.push((
                            start,
                            ChunkBacking::Pooled(Arc::new(PooledRangeBuf::new(filled, n))),
                        ));
                    }
                }
                let sparse = Arc::new(SparseChunkReader::new_backed(file_size, segments));
                Ok((rg_idx, rg_row_off, rg_rows, need_bytes, sparse, rg_fully_in_range))
            }
        },
    );

    let mut kbuf = Vec::with_capacity(32);
    let mut kept_buf: Vec<usize> = Vec::new();

    while let Some(item) = rg_stream.next().await {
        let Some(((rg_idx, rg_row_off, rg_rows, need_bytes, sparse_reader, rg_fully_in_range), permit)) = item? else {
            return Ok(());
        };
        if tx.is_closed() {
            return Ok(());
        }
        let mut permit_opt = Some(permit);
        let mut sparse_opt = Some(sparse_reader);
        let rg = md.row_group(rg_idx);
        let avg_bpr = need_bytes / (rg_rows.max(1) as u64);
        let mut batch_rows = adaptive_decode_batch_rows(&file_cols, avg_bpr);
        if !file_cols.iter().any(|c| matches!(c.kind, ArrowKind::Utf8 | ArrowKind::Binary))
            && gs.len() == 1
            && gs[0].density() <= 0.35
        {
            batch_rows = batch_rows.max(DECODE_BATCH_ROWS_NARROW);
        }
        let eff_key_range_col = if rg_fully_in_range { None } else { key_range_col };
        let skip_extra_key_col = rg_fully_in_range
            && key_range_col.is_some_and(|(kpos, _, _)| kpos >= num_proj);
        let eff_late_materialize =
            applicable_eq.is_empty() && (eff_key_range_col.is_some() || !gs.is_empty());
        let mut col_readers: Vec<IceColReader> = Vec::with_capacity(file_cols.len());
        {
            let sr = sparse_opt.as_ref().unwrap();
            for (ci, spec) in file_cols.iter().enumerate() {
                if skip_extra_key_col && key_range_col.is_some_and(|(kpos, _, _)| ci == kpos) {
                    col_readers.push(IceColReader::Null { kind: spec.kind });
                    continue;
                }
                match resolved[ci] {
                    Some(pq_idx) => col_readers.push(IceColReader::open(
                        sr,
                        rg,
                        rg_rows,
                        descr.column(pq_idx),
                        pq_idx,
                        spec,
                    )?),
                    None => col_readers.push(IceColReader::Null { kind: spec.kind }),
                }
            }
        }
        let use_fused_i64_gate = single_fused_gate.filter(|&fci| {
            matches!(&col_readers[fci], IceColReader::Fast(fr) if fr.is_unscaled_i64())
        });
        // On selective fused-gate scans (e.g. 10% match on 84K-row RGs = ~8.4K output rows),
        // decode the whole RG in one batch so compressed RG bytes & `raw_sem` permit release
        // BEFORE `tx.send().await` (zero prefetch stalls!).
        if use_fused_i64_gate.is_some() && gs[0].density() <= 0.25 && rg_rows <= 131_072 {
            batch_rows = rg_rows;
        }
        let mut readers_opt = Some(col_readers);

        let mut done_in_rg = 0usize;
        while done_in_rg < rg_rows {
            let take = (rg_rows - done_in_rg).min(batch_rows);
            let is_last = done_in_rg + take >= rg_rows;
            let (mut rec_cols, mut rec_pre_gids): (Vec<Option<FinishedCol>>, Option<Vec<u16>>) = recycle_pool
                .lock()
                .ok()
                .and_then(|mut g| g.pop())
                .filter(|b| b.cols.len() == num_proj)
                .map(|b| (b.cols.into_iter().map(Some).collect(), b.pre_gids))
                .unwrap_or_default();
            let col_readers = readers_opt.as_mut().unwrap();
            let batch_opt = if let Some(fci) = use_fused_i64_gate {
                // Ultra-fast fused in-place `KeyGate` scan directly on INT64 page bytes:
                // zero full-batch `Vec<i64>` allocation, zero `take_rows_col` copy!
                let key_rec = rec_cols.get_mut(fci).and_then(|o| o.take());
                let mut pg_opt = if gs[0].is_build_map {
                    Some(rec_pre_gids.take().unwrap_or_else(|| Vec::with_capacity(take / 8 + 16)))
                } else {
                    None
                };
                let fused_clamp = eff_key_range_col.and_then(|(_, klo, khi)| {
                    let (glo, ghi) = gs[0].key_bounds();
                    (glo < klo || ghi > khi).then_some((klo, khi))
                });
                let key_col = match &mut col_readers[fci] {
                    IceColReader::Fast(fr) => {
                        fr.read_batch_gated_i64_recycled(take, &gs[0], fused_clamp, &mut kept_buf, key_rec, pg_opt.as_mut())?
                    }
                    _ => unreachable!(),
                };
                if kept_buf.is_empty() {
                    for ci in 0..num_proj {
                        if ci != fci {
                            col_readers[ci].skip(take)?;
                        }
                    }
                    None
                } else {
                    let sparse = if kept_buf.len() == take {
                        None
                    } else {
                        Some(kept_buf.as_slice())
                    };
                    let mut proj_cols = Vec::with_capacity(num_proj);
                    let mut key_opt = Some(key_col);
                    for ci in 0..num_proj {
                        if ci == fci {
                            proj_cols.push(key_opt.take().unwrap());
                        } else {
                            let rc = rec_cols.get_mut(ci).and_then(|o| o.take());
                            proj_cols.push(col_readers[ci].read_batch_recycled(take, sparse, rc)?);
                        }
                    }
                    let pre_gids = pg_opt.filter(|pg| pg.len() == kept_buf.len());
                    Some(ArrowBatch {
                        rows: kept_buf.len(),
                        cols: proj_cols,
                        pre_gids,
                    })
                }
            } else if eff_late_materialize {
                // Stage 1: Decode ONLY gated/ranged filter column(s) first.
                let mut decoded: Vec<Option<FinishedCol>> =
                    (0..file_cols.len()).map(|_| None).collect();
                for ci in 0..file_cols.len() {
                    if filter_col_flags[ci] {
                        let rc = rec_cols.get_mut(ci).and_then(|o| o.take());
                        decoded[ci] = Some(col_readers[ci].read_batch_recycled(take, None, rc)?);
                    }
                }
                compute_kept_rows(
                    rg_row_off + done_in_rg as i64,
                    take,
                    &decoded,
                    num_proj,
                    df.seq,
                    pos_del_for_file,
                    &gs,
                    eff_key_range_col,
                    &mut kept_buf,
                );
                if kept_buf.is_empty() {
                    // 0 surviving rows -> skip payload columns without decoding or allocating!
                    for ci in 0..num_proj {
                        if !filter_col_flags[ci] {
                            col_readers[ci].skip(take)?;
                        }
                    }
                    None
                } else if kept_buf.len() == take {
                    let mut proj_cols = Vec::with_capacity(num_proj);
                    for ci in 0..num_proj {
                        if let Some(c) = decoded[ci].take() {
                            proj_cols.push(c);
                        } else {
                            let rc = rec_cols.get_mut(ci).and_then(|o| o.take());
                            proj_cols.push(col_readers[ci].read_batch_recycled(take, None, rc)?);
                        }
                    }
                    Some(ArrowBatch {
                        rows: take,
                        cols: proj_cols,
                     pre_gids: None })
                } else {
                    // Sparse match (e.g. 10% in 1B x 100M join): decode ONLY the kept rows of payload cols!
                    let mut proj_cols = Vec::with_capacity(num_proj);
                    for ci in 0..num_proj {
                        if let Some(c) = decoded[ci].take() {
                            proj_cols.push(take_rows_col(&c, &kept_buf));
                        } else {
                            let rc = rec_cols.get_mut(ci).and_then(|o| o.take());
                            proj_cols.push(col_readers[ci].read_batch_recycled(take, Some(&kept_buf), rc)?);
                        }
                    }
                    Some(ArrowBatch {
                        rows: kept_buf.len(),
                        cols: proj_cols,
                     pre_gids: None })
                }
            } else {
                let mut decoded = Vec::with_capacity(num_proj);
                if applicable_eq.is_empty()
                    && pos_del_for_file.is_none_or(|m| m.is_empty())
                    && gs.is_empty()
                    && eff_key_range_col.is_none()
                {
                    for ci in 0..num_proj {
                        let rc = rec_cols.get_mut(ci).and_then(|o| o.take());
                        decoded.push(col_readers[ci].read_batch_recycled(take, None, rc)?);
                    }
                    Some(ArrowBatch {
                        rows: take,
                        cols: decoded,
                     pre_gids: None })
                } else {
                    let mut all_dec = Vec::with_capacity(file_cols.len());
                    for (ci, cr) in col_readers.iter_mut().enumerate() {
                        let rc = rec_cols.get_mut(ci).and_then(|o| o.take());
                        all_dec.push(cr.read_batch_recycled(take, None, rc)?);
                    }
                    filter_and_project_batch(
                        rg_row_off + done_in_rg as i64,
                        take,
                        all_dec,
                        num_proj,
                        df.seq,
                        pos_del_for_file,
                        &applicable_eq,
                        &gs,
                        eff_key_range_col,
                        &mut kbuf,
                    )
                }
            };

            done_in_rg += take;
            if is_last {
                // Free compressed RG buffer & return `raw_sem` permit BEFORE awaiting `tx.send`
                // and yield once so the background S3 prefetcher dispatches the next Range GET
                // onto the wire immediately even on a 1-thread half-core Tokio runtime!
                drop(readers_opt.take());
                drop(sparse_opt.take());
                drop(permit_opt.take());
            }
            if let Some(b) = batch_opt {
                if tx.send(Ok(b)).await.is_err() {
                    return Ok(());
                }
            }
        }
    }
    Ok(())
}

const IDENTITY_U16: [u16; 4096] = {
    let mut a = [0u16; 4096];
    let mut i = 0usize;
    while i < 4096 {
        a[i] = i as u16;
        i += 1;
    }
    a
};

fn try_peek_rg0_dict_from_col_chunk<FMap>(
    descr: &ColumnDescPtr,
    gmeta: &ColumnChunkMetaData,
    grp_spec: &ColSpec,
    gbuf: PageBuf,
    mut map_dict: FMap,
) -> Result<bool>
where
    FMap: FnMut(BuildDictEntry<'_>) -> Result<()>,
{
    let g_is_dict = gmeta
        .encodings()
        .iter()
        .any(|e| matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY));
    let comp_ok = matches!(
        gmeta.compression(),
        Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
    );
    if !g_is_dict || !comp_ok {
        return Ok(false);
    }
    let gcur = SlicePageCursor::try_new_buf(gbuf, gmeta.compression())?;
    let Ok(mut greader) =
        FastPageColReader::try_new(descr, gmeta, grp_spec, PageSource::Slice(gcur))
    else {
        return Ok(false);
    };
    if !greader.ensure_page()? {
        return Ok(false);
    }
    match &greader.dict {
        FastDict::Bytes { offsets, data } if offsets.len() >= 2 && offsets.len() <= 4097 => {
            for i in 0..offsets.len() - 1 {
                map_dict(BuildDictEntry::Utf8(
                    &data[offsets[i] as usize..offsets[i + 1] as usize],
                ))?;
            }
            Ok(true)
        }
        FastDict::I64(v) if !v.is_empty() && v.len() <= 4096 => {
            for &x in v {
                map_dict(BuildDictEntry::I64(x))?;
            }
            Ok(true)
        }
        FastDict::I32(v) if !v.is_empty() && v.len() <= 4096 => {
            for &x in v {
                map_dict(BuildDictEntry::I32(x))?;
            }
            Ok(true)
        }
        _ => Ok(false),
    }
}

/// Instant Pass-0 group-cardinality peek: fetches ONLY File 0's Parquet footer and RG 0's
/// group-column dictionary chunk (`~4-20 KiB`) instead of opening a full multi-RG reader,
/// seeding `groups` before Pass 0 splits into manifest-snapped passes.
pub(crate) async fn try_peek_dict_groups_from_iceberg<FMap>(
    src_url: &str,
    table: &str,
    key_col: &str,
    grp_col: &str,
    lo: i64,
    hi: i64,
    map_dict: FMap,
) -> Result<bool>
where
    FMap: FnMut(BuildDictEntry<'_>) -> Result<()>,
{
    let cached_plan = load_cached_full_plan(src_url, table).await?;
    if !cached_plan.eq_delete_files.is_empty() || !cached_plan.pos_delete_files.is_empty() {
        return Ok(false);
    }
    let all_fields = cached_plan.metadata.current_schema().as_struct().fields();
    let find_spec = |name: &str| -> Option<ColSpec> {
        let clean = name.trim().trim_matches(|c| c == '"' || c == '`');
        all_fields.iter().find(|f| f.name.eq_ignore_ascii_case(clean)).map(|f| {
            let af = iceberg_field_to_arrow(f);
            ColSpec {
                field_id: f.id,
                name: f.name.clone(),
                kind: af.kind,
                is_uuid: matches!(f.field_type.as_ref(), IceType::Primitive(PrimitiveType::Uuid)),
            }
        })
    };
    let (Some(key_spec), Some(grp_spec)) = (find_spec(key_col), find_spec(grp_col)) else {
        return Ok(false);
    };
    if key_spec.kind != ArrowKind::Int64
        || !matches!(grp_spec.kind, ArrowKind::Utf8 | ArrowKind::Int64 | ArrowKind::Int32)
        || grp_spec.is_uuid
    {
        return Ok(false);
    }
    let storage = cached_plan.storage.clone();
    let bucket = &cached_plan.bucket;
    let Some((_, df)) = cached_plan
        .data_entries
        .iter()
        .find(|(_, df)| data_file_matches_key_range(df, key_spec.field_id, lo, hi))
    else {
        return Ok(false);
    };
    let uri = df.file_path().to_string();
    let key = object_key_for_uri(bucket, &uri)?;
    let file_size = df.file_size_in_bytes();
    let (md, tail_start, tail_bytes) = fetch_parquet_footer(&storage, &key, &uri, file_size).await?;
    let specs = vec![key_spec, grp_spec];
    let resolved = resolve_parquet_columns(&md, &specs);
    let (Some(pq_k), Some(pq_g)) = (resolved[0], resolved[1]) else {
        return Ok(false);
    };
    let Some(rg) = md
        .row_groups()
        .iter()
        .find(|rg| rg.num_rows() > 0 && row_group_matches_key_range(rg, pq_k, lo, hi))
    else {
        return Ok(false);
    };
    let gmeta = rg.column(pq_g);
    let (gs_off, gl) = gmeta.byte_range();
    if gl == 0 || gl > (2 << 20) {
        return Ok(false);
    }
    let gbuf = if !tail_bytes.is_empty()
        && gs_off >= tail_start
        && gs_off.saturating_add(gl) <= file_size
    {
        let rel = (gs_off - tail_start) as usize;
        PageBuf::Shared(tail_bytes.slice(rel..rel + gl as usize))
    } else {
        let buf = checkout_range_buf(gl as usize);
        let mut got = storage
            .get_ranges_into_vecs(&[(key.as_str(), gs_off, gl)], vec![buf])
            .await?;
        let (filled, n) = got.pop().unwrap();
        PageBuf::Pooled {
            buf: Arc::new(PooledRangeBuf::new(filled, n)),
            off: 0,
            len: n,
        }
    };
    try_peek_rg0_dict_from_col_chunk(
        &md.file_metadata().schema_descr().column(pq_g),
        gmeta,
        &specs[1],
        gbuf,
        map_dict,
    )
}

/// Encoded dictionary entry emitted per row group by `try_build_direct_from_iceberg`.
pub(crate) enum BuildDictEntry<'a> {
    Utf8(&'a [u8]),
    I64(i64),
    I32(i32),
}

/// Fast dictionary-fused Iceberg 2-column `(key, group_col)` direct build scanner:
/// For tables with no active Iceberg v2 delete files, reads `(key, group_col)` row groups
/// concurrently using `PooledRangeBuf`, maps each RG's Parquet dictionary (`<= 4096` entries)
/// ONCE via `map_dict` instead of materializing 100M UTF-8 strings (`1.55 GiB`) through `BatchTx`,
/// and feeds `(key, gid)` straight into `on_pair`!
/// Returns `Ok(true)` if the entire range was built via the fast path, or `Ok(false)` BEFORE
/// inserting any keys if the table has deletes or non-dictionary/nullable columns (clean fallback).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_build_direct_from_iceberg<FMap, FPair>(
    src_url: &str,
    table: &str,
    key_col: &str,
    grp_col: &str,
    lo: i64,
    hi: i64,
    consumer_reserve: u64,
    mut map_dict: FMap,
    mut on_pair: FPair,
) -> Result<bool>
where
    FMap: FnMut(BuildDictEntry<'_>) -> Result<u32>,
    FPair: FnMut(&[i64], &[u16], &[u32], bool) -> Result<bool>,
{
    let cached_plan = load_cached_full_plan(src_url, table).await?;
    if !cached_plan.eq_delete_files.is_empty() || !cached_plan.pos_delete_files.is_empty() {
        return Ok(false);
    }
    if cached_plan.metadata.current_snapshot().is_none() {
        return Ok(true);
    }
    let schema = cached_plan.metadata.current_schema();
    let fields = schema.as_struct().fields();
    let find_spec = |name: &str| -> Option<ColSpec> {
        let f = fields
            .iter()
            .find(|f| f.name == name)
            .or_else(|| fields.iter().find(|f| f.name.eq_ignore_ascii_case(name)))?;
        let af = iceberg_field_to_arrow(f);
        Some(ColSpec {
            field_id: f.id,
            name: f.name.clone(),
            kind: af.kind,
            is_uuid: matches!(f.field_type.as_ref(), IceType::Primitive(PrimitiveType::Uuid)),
        })
    };
    let (Some(key_spec), Some(grp_spec)) = (find_spec(key_col), find_spec(grp_col)) else {
        return Ok(false);
    };
    if key_spec.kind != ArrowKind::Int64
        || !matches!(grp_spec.kind, ArrowKind::Utf8 | ArrowKind::Int64 | ArrowKind::Int32)
        || grp_spec.is_uuid
    {
        return Ok(false);
    }

    let storage = cached_plan.storage.clone();
    let bucket = &cached_plan.bucket;
    let mut files = Vec::new();
    for (seq, df) in &cached_plan.data_entries {
        if !data_file_matches_key_range(df, key_spec.field_id, lo, hi) {
            continue;
        }
        let uri = df.file_path().to_string();
        let key = object_key_for_uri(bucket, &uri)?;
        files.push(PlannedDataFile {
            uri,
            key,
            file_size: df.file_size_in_bytes(),
            seq: *seq,
        });
    }
    if files.is_empty() {
        return Ok(true);
    }

    let low_mem = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let tight = low_mem && consumer_reserve >= (64 << 20);
    if tight {
        trim_range_buf_pool(2);
    }
    let pipes = if low_mem { 4 } else { 8 };
    let raw_budget: usize = if tight { 8 << 20 } else if low_mem { 16 << 20 } else { 28 << 20 };
    let raw_sem = Arc::new(Semaphore::new(raw_budget));
    let specs = Arc::new(vec![key_spec, grp_spec]);

    // Channel of decoded compact `(keys_plain_or_vec, dict_ids, rg_dict)` chunks per RG.
    enum RgGroupData {
        DictBytes { offsets: Vec<u32>, data: Vec<u8> },
        DictI64(Vec<i64>),
        DictI32(Vec<i32>),
    }
    struct RgBuildChunk {
        keys: Vec<i64>,
        ids: Vec<u16>,
        dict: RgGroupData,
        in_range: bool,
    }

    let (tx, mut rx) = mpsc::channel::<Result<Option<RgBuildChunk>>>(pipes * 2);
    let chunk_pool: Arc<std::sync::Mutex<Vec<(Vec<i64>, Vec<u16>)>>> =
        Arc::new(std::sync::Mutex::new(Vec::with_capacity(pipes + 4)));
    let chunk_pool_bg = Arc::clone(&chunk_pool);
    let cancel = Arc::new(AtomicBool::new(false));
    let cancel_bg = Arc::clone(&cancel);

    let producer = tokio::spawn(async move {
        let prefetched = stream::iter(files.into_iter())
            .map(|df| {
                let st = storage.clone();
                let cancel_f = Arc::clone(&cancel_bg);
                let tx_f = tx.clone();
                async move {
                    if cancel_f.load(Ordering::Relaxed) || tx_f.is_closed() {
                        return Ok(None);
                    }
                    let footer = fetch_parquet_footer(&st, &df.key, &df.uri, df.file_size).await?;
                    Ok::<Option<(PlannedDataFile, (Arc<ParquetMetaData>, u64, Bytes))>, Error>(Some((df, footer)))
                }
            })
            .buffered(pipes + 2);
        let futs = prefetched.map(|item| {
            let st = storage.clone();
            let tx = tx.clone();
            let specs = Arc::clone(&specs);
            let raw_sem = Arc::clone(&raw_sem);
            let chunk_pool_f = Arc::clone(&chunk_pool_bg);
            let cancel_f = Arc::clone(&cancel_bg);
            async move {
                let Some((df, (md, tail_start, tail_bytes))) = item? else {
                    return Ok(());
                };
                if cancel_f.load(Ordering::Relaxed) || tx.is_closed() {
                    return Ok(());
                }
                let resolved = resolve_parquet_columns(&md, &specs);
                let (Some(pq_k), Some(pq_g)) = (resolved[0], resolved[1]) else {
                    let _ = tx.send(Ok(None)).await;
                    cancel_f.store(true, Ordering::Relaxed);
                    return Ok(());
                };
                let md = Arc::new(md);
                let df_key = Arc::new(df.key);
                let file_size = df.file_size;
                let rg_indices: Vec<usize> = (0..md.num_row_groups())
                    .filter(|&i| {
                        let rg = md.row_group(i);
                        rg.num_rows() > 0 && row_group_matches_key_range(rg, pq_k, lo, hi)
                    })
                    .collect();
                let rg_results: Vec<Result<()>> = stream::iter(rg_indices)
                    .map(|rg_idx| {
                        let md = Arc::clone(&md);
                        let st = st.clone();
                        let df_key = Arc::clone(&df_key);
                        let tail_bytes = tail_bytes.clone();
                        let specs = Arc::clone(&specs);
                        let raw_sem = Arc::clone(&raw_sem);
                        let chunk_pool_rg = Arc::clone(&chunk_pool_f);
                        let tx = tx.clone();
                        let cancel_f = Arc::clone(&cancel_f);
                        async move {
                            if cancel_f.load(Ordering::Relaxed) || tx.is_closed() {
                                return Ok(());
                            }
                            let rg = md.row_group(rg_idx);
                            let descr = md.file_metadata().schema_descr();
                            let rg_rows = rg.num_rows() as usize;
                            let kmeta = rg.column(pq_k);
                            let gmeta = rg.column(pq_g);
                            let g_is_dict = gmeta.encodings().iter().any(|e| {
                                matches!(e, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY)
                            });
                            let comps_ok = matches!(
                                kmeta.compression(),
                                Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
                            ) && matches!(
                                gmeta.compression(),
                                Compression::UNCOMPRESSED | Compression::SNAPPY | Compression::ZSTD(_)
                            );
                            if !g_is_dict || !comps_ok {
                                let _ = tx.send(Ok(None)).await;
                                cancel_f.store(true, Ordering::Relaxed);
                                return Ok(());
                            }
                            let ranges = [kmeta.byte_range(), gmeta.byte_range()];
                            let coalesced = if tail_bytes.is_empty() {
                                coalesce_ranges(&ranges, file_size, file_size)
                            } else {
                                coalesce_ranges(&ranges, tail_start, file_size)
                            };
                            let need_bytes: u64 = coalesced.iter().map(|&(_, l)| l).sum();
                            let permits = (need_bytes as usize).clamp(1, raw_budget) as u32;
                            let Ok(permit) = raw_sem.clone().acquire_many_owned(permits).await else {
                                return Ok(());
                            };
                            if cancel_f.load(Ordering::Relaxed) || tx.is_closed() {
                                drop(permit);
                                return Ok(());
                            }
                            let mut segments: Vec<(u64, ChunkBacking)> = Vec::with_capacity(coalesced.len() + 1);
                            if !tail_bytes.is_empty() {
                                segments.push((tail_start, ChunkBacking::Shared(tail_bytes)));
                            }
                            if !coalesced.is_empty() {
                                let reqs: Vec<(&str, u64, u64)> = coalesced
                                    .iter()
                                    .map(|&(s, l)| (df_key.as_str(), s, l))
                                    .collect();
                                let bufs: Vec<Vec<u8>> = coalesced
                                    .iter()
                                    .map(|&(_, l)| checkout_range_buf(l as usize))
                                    .collect();
                                let fetched = st.get_ranges_into_vecs(&reqs, bufs).await?;
                                for ((start, _), (filled, n)) in coalesced.into_iter().zip(fetched.into_iter()) {
                                    segments.push((
                                        start,
                                        ChunkBacking::Pooled(Arc::new(PooledRangeBuf::new(filled, n))),
                                    ));
                                }
                            }
                            let sparse = SparseChunkReader::new_backed(file_size, segments);
                            let (ks, kl) = kmeta.byte_range();
                            let (gs_off, gl) = gmeta.byte_range();
                            let kbuf = sparse.find_page_buf(ks, kl as usize).map_err(|e| Error::Transfer(e.to_string()))?;
                            let gbuf = sparse.find_page_buf(gs_off, gl as usize).map_err(|e| Error::Transfer(e.to_string()))?;
                            let kcur = SlicePageCursor::try_new_buf(kbuf, kmeta.compression())?;
                            let gcur = SlicePageCursor::try_new_buf(gbuf, gmeta.compression())?;
                            let Ok(mut kreader) = FastPageColReader::try_new(&descr.column(pq_k), kmeta, &specs[0], PageSource::Slice(kcur)) else {
                                drop(permit);
                                let _ = tx.send(Ok(None)).await;
                                cancel_f.store(true, Ordering::Relaxed);
                                return Ok(());
                            };
                            let Ok(mut greader) = FastPageColReader::try_new(&descr.column(pq_g), gmeta, &specs[1], PageSource::Slice(gcur)) else {
                                drop(permit);
                                let _ = tx.send(Ok(None)).await;
                                cancel_f.store(true, Ordering::Relaxed);
                                return Ok(());
                            };
                            let (rec_keys, mut all_ids) = chunk_pool_rg
                                .lock()
                                .ok()
                                .and_then(|mut g| g.pop())
                                .unwrap_or_else(|| (Vec::new(), Vec::with_capacity(rg_rows)));
                            all_ids.clear();
                            if all_ids.capacity() < rg_rows {
                                all_ids.reserve_exact(rg_rows - all_ids.len());
                            }
                            let mut ok_dict = true;
                            let mut g_seen = 0usize;
                            while g_seen < rg_rows {
                                if !greader.ensure_page()? {
                                    ok_dict = false;
                                    break;
                                }
                                let dict_len_ok = match &greader.dict {
                                    FastDict::Bytes { offsets, .. } => offsets.len() <= 4097,
                                    FastDict::I64(v) => v.len() <= 4096,
                                    FastDict::I32(v) => v.len() <= 4096,
                                    _ => false,
                                };
                                if !dict_len_ok {
                                    ok_dict = false;
                                    break;
                                }
                                let page = greader.cur.as_ref().unwrap();
                                if page.valid_bits.is_some() {
                                    ok_dict = false;
                                    break;
                                }
                                let step = (rg_rows - g_seen).min(page.remaining());
                                match &page.payload {
                                    PagePayload::DictIds { ids } => {
                                        all_ids.extend(
                                            ids[page.non_null_pos..page.non_null_pos + step]
                                                .iter()
                                                .map(|&id| id as u16),
                                        );
                                    }
                                    PagePayload::BitPackedDict { buf, pack_start, bw } if *bw <= 12 => {
                                        decode_bitpacked_to_slice(
                                            &buf[*pack_start..],
                                            *bw as usize,
                                            &IDENTITY_U16,
                                            page.non_null_pos,
                                            step,
                                            &mut all_ids,
                                        );
                                    }
                                    PagePayload::ChunkedBitPackedDict { buf, stream_start, bw, block_vals, full_blocks, hdr_len, tail_hdr_len, stride } if *bw <= 12 => {
                                        decode_chunked_bitpacked_to_slice(
                                            &buf[*stream_start..],
                                            *bw as usize,
                                            *block_vals as usize,
                                            *full_blocks as usize,
                                            *hdr_len as usize,
                                            *tail_hdr_len as usize,
                                            *stride as usize,
                                            &IDENTITY_U16,
                                            page.non_null_pos,
                                            step,
                                            &mut all_ids,
                                        );
                                    }
                                    _ => {
                                        ok_dict = false;
                                        break;
                                    }
                                }
                                let pmut = greader.cur.as_mut().unwrap();
                                pmut.row_pos += step;
                                pmut.non_null_pos += step;
                                g_seen += step;
                            }
                            let dict_out = if ok_dict {
                                match &greader.dict {
                                    FastDict::Bytes { offsets, data } if offsets.len() <= 4097 => {
                                        Some(RgGroupData::DictBytes { offsets: offsets.clone(), data: data.clone() })
                                    }
                                    FastDict::I64(v) if v.len() <= 4096 => Some(RgGroupData::DictI64(v.clone())),
                                    FastDict::I32(v) if v.len() <= 4096 => Some(RgGroupData::DictI32(v.clone())),
                                    _ => None,
                                }
                            } else {
                                None
                            };
                            let Some(dict) = dict_out else {
                                drop(greader);
                                drop(kreader);
                                drop(sparse);
                                drop(permit);
                                let _ = tx.send(Ok(None)).await;
                                cancel_f.store(true, Ordering::Relaxed);
                                return Ok(());
                            };
                            let FinishedCol::I64 { validity: None, data: keys } = kreader.read_batch_recycled(
                                rg_rows,
                                None,
                                Some(FinishedCol::I64 { validity: None, data: rec_keys }),
                            )? else {
                                drop(greader);
                                drop(kreader);
                                drop(sparse);
                                drop(permit);
                                let _ = tx.send(Ok(None)).await;
                                cancel_f.store(true, Ordering::Relaxed);
                                return Ok(());
                            };
                            let in_range = match kmeta.statistics() {
                                Some(Statistics::Int64(s)) => {
                                    s.min_opt().is_some_and(|&mn| mn >= lo)
                                        && s.max_opt().is_some_and(|&mx| mx <= hi)
                                }
                                _ => false,
                            };
                            drop(greader);
                            drop(kreader);
                            drop(sparse);
                            drop(permit);
                            let _ = tx.send(Ok(Some(RgBuildChunk { keys, ids: all_ids, dict, in_range }))).await;
                            Ok::<(), Error>(())
                        }
                    })
                    .buffer_unordered(if low_mem { 2 } else { 3 })
                    .collect()
                    .await;
                for rr in rg_results {
                    rr?;
                }
                Ok::<(), Error>(())
            }
        });
        let res: Vec<Result<()>> = futs.buffer_unordered(pipes).collect().await;
        for r in res {
            if let Err(e) = r {
                let _ = tx.send(Err(e)).await;
                break;
            }
        }
    });

    let mut any_inserted = false;
    let mut fallback = false;
    let mut dict_to_gid: Vec<u32> = Vec::with_capacity(64);
    while let Some(item) = rx.recv().await {
        let Some(chunk) = item? else {
            fallback = true;
            cancel.store(true, Ordering::Relaxed);
            break;
        };
        dict_to_gid.clear();
        match &chunk.dict {
            RgGroupData::DictBytes { offsets, data } => {
                for i in 0..offsets.len().saturating_sub(1) {
                    let slice = &data[offsets[i] as usize..offsets[i + 1] as usize];
                    dict_to_gid.push(map_dict(BuildDictEntry::Utf8(slice))?);
                }
            }
            RgGroupData::DictI64(v) => {
                for &x in v {
                    dict_to_gid.push(map_dict(BuildDictEntry::I64(x))?);
                }
            }
            RgGroupData::DictI32(v) => {
                for &x in v {
                    dict_to_gid.push(map_dict(BuildDictEntry::I32(x))?);
                }
            }
        }
        if !on_pair(&chunk.keys, &chunk.ids, &dict_to_gid, chunk.in_range)? {
            fallback = true;
            cancel.store(true, Ordering::Relaxed);
        } else if !chunk.keys.is_empty() {
            any_inserted = true;
        }
        if let Ok(mut pool) = chunk_pool.lock() {
            if pool.len() < pipes + 4 {
                pool.push((chunk.keys, chunk.ids));
            }
        }
        if fallback {
            break;
        }
    }
    drop(rx);
    let _ = producer.await;
    if low_mem {
        trim_range_buf_pool(if tight { 4 } else { 10 });
        crate::sink::s3::trim_s3_fast_pool(if tight { 8 } else { 12 });
        trim_decomp_buf_pool(if tight { 2 } else { 8 });
    }
    if fallback {
        let _ = any_inserted;
        return Ok(false);
    }
    Ok(true)
}

/// Zero-`memset` pure safe-Rust raw Snappy decoder using a compile-time tag table +
/// fixed 16-byte XMM / 8-byte register copies (zero `memcpy`/`memmove` calls in the hot loop!).
fn snappy_raw_decompress_into(src: &[u8], dst: &mut [u8]) -> Result<usize> {
    let mut si = 0usize;
    let mut uncomp_len = 0usize;
    let mut shift = 0u32;
    loop {
        if si >= src.len() || shift > 28 {
            return Err(Error::Transfer("snappy: truncated or invalid varint header".into()));
        }
        let b = src[si];
        si += 1;
        uncomp_len |= ((b & 0x7F) as usize) << shift;
        if (b & 0x80) == 0 {
            break;
        }
        shift += 7;
    }
    if uncomp_len > dst.len() {
        return Err(Error::Transfer(format!(
            "snappy: uncompressed len {uncomp_len} exceeds dst {}",
            dst.len()
        )));
    }
    if uncomp_len == 0 {
        if si != src.len() {
            return Err(Error::Transfer("snappy: trailing bytes after 0-length header".into()));
        }
        return Ok(0);
    }

    let mut di = 0usize;
    let src_len = src.len();
    let dst = &mut dst[..uncomp_len];

    // Fast loop: guaranteed >= 20 bytes src headroom and >= 32 bytes dst headroom so
    // 16-byte XMM / 8-byte u64 register copies run without per-token tail checks or memmove!
    let src_fast = src_len.saturating_sub(20);
    let dst_fast = uncomp_len.saturating_sub(32);

    while si < src_fast && di < dst_fast {
        let tag = src[si];
        si += 1;
        let kind = tag & 0x03;
        if kind == 0x00 {
            let len_tag = (tag >> 2) as usize;
            if len_tag < 16 {
                let lit_len = len_tag + 1;
                let v: [u8; 16] = src[si..si + 16].try_into().unwrap();
                dst[di..di + 16].copy_from_slice(&v);
                si += lit_len;
                di += lit_len;
            } else {
                let lit_len = if len_tag < 60 {
                    len_tag + 1
                } else {
                    let nbytes = len_tag - 59;
                    if si + nbytes > src_len {
                        return Err(Error::Transfer("snappy: truncated literal length".into()));
                    }
                    let mut v = 0usize;
                    for i in 0..nbytes {
                        v |= (src[si + i] as usize) << (i * 8);
                    }
                    si += nbytes;
                    v + 1
                };
                if si + lit_len > src_len || di + lit_len > uncomp_len {
                    return Err(Error::Transfer("snappy: literal out of bounds".into()));
                }
                dst[di..di + lit_len].copy_from_slice(&src[si..si + lit_len]);
                si += lit_len;
                di += lit_len;
            }
        } else if kind == 0x01 {
            // 1-byte copy: len in 4..=11 (always <= 16!)
            let copy_len = (((tag >> 2) & 0x07) as usize) + 4;
            let offset = (((tag & 0xE0) as usize) << 3) | (src[si] as usize);
            si += 1;
            if offset == 0 || offset > di {
                return Err(Error::Transfer("snappy: invalid copy offset".into()));
            }
            let src_start = di - offset;
            if offset >= 16 {
                let v: [u8; 16] = dst[src_start..src_start + 16].try_into().unwrap();
                dst[di..di + 16].copy_from_slice(&v);
            } else if offset >= 8 {
                let w0: [u8; 8] = dst[src_start..src_start + 8].try_into().unwrap();
                dst[di..di + 8].copy_from_slice(&w0);
                let w1: [u8; 8] = dst[src_start + 8..src_start + 16].try_into().unwrap();
                dst[di + 8..di + 16].copy_from_slice(&w1);
            } else if offset == 1 {
                let b = dst[src_start];
                dst[di..di + copy_len].fill(b);
            } else {
                let mut written = 0usize;
                let mut span = offset;
                while written < copy_len {
                    let step = span.min(copy_len - written);
                    dst.copy_within(src_start..src_start + step, di + written);
                    written += step;
                    span = span.saturating_mul(2);
                }
            }
            di += copy_len;
        } else {
            let (copy_len, offset) = if kind == 0x02 {
                let len = ((tag >> 2) as usize) + 1;
                let off = u16::from_le_bytes([src[si], src[si + 1]]) as usize;
                si += 2;
                (len, off)
            } else {
                let len = ((tag >> 2) as usize) + 1;
                let off = u32::from_le_bytes([src[si], src[si + 1], src[si + 2], src[si + 3]]) as usize;
                si += 4;
                (len, off)
            };
            if offset == 0 || offset > di || di + copy_len > uncomp_len {
                return Err(Error::Transfer("snappy: invalid copy offset or length".into()));
            }
            let src_start = di - offset;
            if copy_len <= 16 && offset >= 16 {
                let v: [u8; 16] = dst[src_start..src_start + 16].try_into().unwrap();
                dst[di..di + 16].copy_from_slice(&v);
            } else if copy_len <= 32 && offset >= 32 {
                let v0: [u8; 16] = dst[src_start..src_start + 16].try_into().unwrap();
                let v1: [u8; 16] = dst[src_start + 16..src_start + 32].try_into().unwrap();
                dst[di..di + 16].copy_from_slice(&v0);
                dst[di + 16..di + 32].copy_from_slice(&v1);
            } else if copy_len <= 32 && offset >= 16 {
                let v0: [u8; 16] = dst[src_start..src_start + 16].try_into().unwrap();
                dst[di..di + 16].copy_from_slice(&v0);
                let v1: [u8; 16] = dst[src_start + 16..src_start + 32].try_into().unwrap();
                dst[di + 16..di + 32].copy_from_slice(&v1);
            } else if copy_len <= 16 && offset >= 8 {
                let w0: [u8; 8] = dst[src_start..src_start + 8].try_into().unwrap();
                dst[di..di + 8].copy_from_slice(&w0);
                let w1: [u8; 8] = dst[src_start + 8..src_start + 16].try_into().unwrap();
                dst[di + 8..di + 16].copy_from_slice(&w1);
            } else if offset >= copy_len {
                dst.copy_within(src_start..src_start + copy_len, di);
            } else if offset == 1 {
                let b = dst[src_start];
                dst[di..di + copy_len].fill(b);
            } else {
                let mut written = 0usize;
                let mut span = offset;
                while written < copy_len {
                    let step = span.min(copy_len - written);
                    dst.copy_within(src_start..src_start + step, di + written);
                    written += step;
                    span = span.saturating_mul(2);
                }
            }
            di += copy_len;
        }
    }

    // Exact tail loop for the final <= 32 bytes
    while si < src_len {
        let tag = src[si];
        si += 1;
        match tag & 0x03 {
            0x00 => {
                let len_tag = (tag >> 2) as usize;
                let lit_len = if len_tag < 60 {
                    len_tag + 1
                } else {
                    let nbytes = len_tag - 59;
                    if si + nbytes > src_len {
                        return Err(Error::Transfer("snappy: truncated literal length".into()));
                    }
                    let mut v = 0usize;
                    for i in 0..nbytes {
                        v |= (src[si + i] as usize) << (i * 8);
                    }
                    si += nbytes;
                    v + 1
                };
                if si + lit_len > src_len || di + lit_len > uncomp_len {
                    return Err(Error::Transfer("snappy: literal out of bounds".into()));
                }
                dst[di..di + lit_len].copy_from_slice(&src[si..si + lit_len]);
                si += lit_len;
                di += lit_len;
            }
            kind => {
                let (copy_len, offset) = match kind {
                    0x01 => {
                        if si >= src_len {
                            return Err(Error::Transfer("snappy: truncated 1-byte copy".into()));
                        }
                        let len = (((tag >> 2) & 0x07) as usize) + 4;
                        let off = (((tag & 0xE0) as usize) << 3) | (src[si] as usize);
                        si += 1;
                        (len, off)
                    }
                    0x02 => {
                        if si + 2 > src_len {
                            return Err(Error::Transfer("snappy: truncated 2-byte copy".into()));
                        }
                        let len = ((tag >> 2) as usize) + 1;
                        let off = u16::from_le_bytes([src[si], src[si + 1]]) as usize;
                        si += 2;
                        (len, off)
                    }
                    _ => {
                        if si + 4 > src_len {
                            return Err(Error::Transfer("snappy: truncated 4-byte copy".into()));
                        }
                        let len = ((tag >> 2) as usize) + 1;
                        let off = u32::from_le_bytes([
                            src[si],
                            src[si + 1],
                            src[si + 2],
                            src[si + 3],
                        ]) as usize;
                        si += 4;
                        (len, off)
                    }
                };
                if offset == 0 || offset > di || di + copy_len > uncomp_len {
                    return Err(Error::Transfer("snappy: invalid copy offset or length".into()));
                }
                let src_start = di - offset;
                if offset >= copy_len {
                    dst.copy_within(src_start..src_start + copy_len, di);
                } else if offset == 1 {
                    let b = dst[src_start];
                    dst[di..di + copy_len].fill(b);
                } else {
                    let mut written = 0usize;
                    let mut span = offset;
                    while written < copy_len {
                        let step = span.min(copy_len - written);
                        dst.copy_within(src_start..src_start + step, di + written);
                        written += step;
                        span = span.saturating_mul(2);
                    }
                }
                di += copy_len;
            }
        }
    }
    if di != uncomp_len {
        return Err(Error::Transfer(format!(
            "snappy: decoded {di} bytes, expected {uncomp_len}"
        )));
    }
    Ok(di)
}

/// Selective forward-pass RLE/bit-packed dictionary fold over sorted surviving row indices
/// (zero `Vec<u32>` materialization!). Returns the updated `rd_k` cursor after `page_end`.
#[allow(clippy::too_many_arguments)]
fn fold_rle_dict_i64_selected(
    stream: &[u8],
    bw: u8,
    n_values: usize,
    row_idx: &[u32],
    gids: &[u16],
    rd_start: usize,
    page_base: usize,
    page_end: usize,
    off0: usize,
    dict_i64: &[i64],
    sum_acc: &mut [i128],
) -> Result<usize> {
    let m = row_idx.len();
    let mut k = rd_start;
    if k >= m || (row_idx[k] as usize) >= page_end {
        return Ok(k);
    }
    if bw == 0 {
        if dict_i64.is_empty() {
            return Err(Error::Transfer("iceberg fast read: empty dict for bw=0".into()));
        }
        let val = i128::from(dict_i64[0]);
        while k < m && (row_idx[k] as usize) < page_end {
            sum_acc[gids[k] as usize] += val;
            k += 1;
        }
        return Ok(k);
    }
    let bw_usize = bw as usize;
    if bw_usize > 32 {
        return Err(Error::Transfer(format!("iceberg fast read: invalid RLE bit width {bw}")));
    }
    let byte_width = (bw_usize + 7) >> 3;
    let mask: u64 = if bw_usize == 32 {
        0xFFFF_FFFF
    } else {
        (1u64 << bw_usize) - 1
    };
    let mut p = 0usize;
    let mut pos = 0usize;
    while pos < n_values && k < m {
        let r_cur = row_idx[k] as usize;
        if r_cur >= page_end {
            break;
        }
        let target_cur = off0 + (r_cur - page_base);
        let hdr = read_uleb128(stream, &mut p)
            .ok_or_else(|| Error::Transfer("iceberg fast read: truncated RLE dict header".into()))?;
        if (hdr & 1) == 0 {
            let run = ((hdr >> 1) as usize).min(n_values - pos);
            if p + byte_width > stream.len() {
                return Err(Error::Transfer("iceberg fast read: truncated RLE dict value".into()));
            }
            let end_pos = pos + run;
            if target_cur >= end_pos {
                p += byte_width;
                pos = end_pos;
                continue;
            }
            let mut v = 0usize;
            for b in 0..byte_width {
                v |= (stream[p + b] as usize) << (b * 8);
            }
            p += byte_width;
            if v >= dict_i64.len() {
                return Err(Error::Transfer("iceberg fast read: RLE dict id out of bounds".into()));
            }
            let val = i128::from(dict_i64[v]);
            while k < m {
                let r = row_idx[k] as usize;
                if r >= page_end {
                    break;
                }
                let t = off0 + (r - page_base);
                if t >= end_pos {
                    break;
                }
                sum_acc[gids[k] as usize] += val;
                k += 1;
            }
            pos = end_pos;
        } else {
            let groups = (hdr >> 1) as usize;
            let total_bytes = groups * bw_usize;
            if p + total_bytes > stream.len() {
                return Err(Error::Transfer("iceberg fast read: truncated bit-packed dict bytes".into()));
            }
            let base_p = p;
            p += total_bytes;
            let want = (groups * 8).min(n_values - pos);
            let end_pos = pos + want;
            if target_cur >= end_pos {
                pos = end_pos;
                continue;
            }
            let pack = &stream[base_p..p];
            while k < m {
                let r = row_idx[k] as usize;
                if r >= page_end {
                    break;
                }
                let t = off0 + (r - page_base);
                if t >= end_pos {
                    break;
                }
                let id = extract_bitpacked_id(pack, bw_usize, mask, t - pos);
                if id >= dict_i64.len() {
                    return Err(Error::Transfer("iceberg fast read: bit-packed dict id out of bounds".into()));
                }
                sum_acc[gids[k] as usize] += i128::from(dict_i64[id]);
                k += 1;
            }
            pos = end_pos;
        }
    }
    Ok(k)
}

#[allow(clippy::too_many_arguments)]
fn fold_rle_dict_i128_selected(
    stream: &[u8],
    bw: u8,
    n_values: usize,
    row_idx: &[u32],
    gids: &[u16],
    rd_start: usize,
    page_base: usize,
    page_end: usize,
    off0: usize,
    dict_i128: &[i128],
    sum_acc: &mut [i128],
) -> Result<Option<usize>> {
    let m = row_idx.len();
    let mut k = rd_start;
    if k >= m || (row_idx[k] as usize) >= page_end {
        return Ok(Some(k));
    }
    if bw == 0 {
        if dict_i128.is_empty() {
            return Ok(None);
        }
        let val = dict_i128[0];
        while k < m && (row_idx[k] as usize) < page_end {
            let fl = gids[k] as usize;
            let Some(ns) = sum_acc[fl].checked_add(val) else {
                return Ok(None);
            };
            sum_acc[fl] = ns;
            k += 1;
        }
        return Ok(Some(k));
    }
    let bw_usize = bw as usize;
    if bw_usize > 32 {
        return Ok(None);
    }
    let byte_width = (bw_usize + 7) >> 3;
    let mask: u64 = if bw_usize == 32 {
        0xFFFF_FFFF
    } else {
        (1u64 << bw_usize) - 1
    };
    let mut p = 0usize;
    let mut pos = 0usize;
    while pos < n_values && k < m {
        let r_cur = row_idx[k] as usize;
        if r_cur >= page_end {
            break;
        }
        let target_cur = off0 + (r_cur - page_base);
        let Some(hdr) = read_uleb128(stream, &mut p) else {
            return Ok(None);
        };
        if (hdr & 1) == 0 {
            let run = ((hdr >> 1) as usize).min(n_values - pos);
            if p + byte_width > stream.len() {
                return Ok(None);
            }
            let end_pos = pos + run;
            if target_cur >= end_pos {
                p += byte_width;
                pos = end_pos;
                continue;
            }
            let mut v = 0usize;
            for b in 0..byte_width {
                v |= (stream[p + b] as usize) << (b * 8);
            }
            p += byte_width;
            if v >= dict_i128.len() {
                return Ok(None);
            }
            let val = dict_i128[v];
            while k < m {
                let r = row_idx[k] as usize;
                if r >= page_end {
                    break;
                }
                let t = off0 + (r - page_base);
                if t >= end_pos {
                    break;
                }
                let fl = gids[k] as usize;
                let Some(ns) = sum_acc[fl].checked_add(val) else {
                    return Ok(None);
                };
                sum_acc[fl] = ns;
                k += 1;
            }
            pos = end_pos;
        } else {
            let groups = (hdr >> 1) as usize;
            let total_bytes = groups * bw_usize;
            if p + total_bytes > stream.len() {
                return Ok(None);
            }
            let base_p = p;
            p += total_bytes;
            let want = (groups * 8).min(n_values - pos);
            let end_pos = pos + want;
            if target_cur >= end_pos {
                pos = end_pos;
                continue;
            }
            let pack = &stream[base_p..p];
            while k < m {
                let r = row_idx[k] as usize;
                if r >= page_end {
                    break;
                }
                let t = off0 + (r - page_base);
                if t >= end_pos {
                    break;
                }
                let id = extract_bitpacked_id(pack, bw_usize, mask, t - pos);
                if id >= dict_i128.len() {
                    return Ok(None);
                }
                let fl = gids[k] as usize;
                let Some(ns) = sum_acc[fl].checked_add(dict_i128[id]) else {
                    return Ok(None);
                };
                sum_acc[fl] = ns;
                k += 1;
            }
            pos = end_pos;
        }
    }
    Ok(Some(k))
}

/// Borrowed/shared build-side direct-address map for fused in-reader probe+star+agg.
#[derive(Clone)]
pub(crate) enum FusedBuildMap {
    Direct4 {
        lo: i64,
        nkeys: usize,
        bytes: Arc<Vec<u8>>,
    },
    Direct8 {
        lo: i64,
        bytes: Arc<Vec<u8>>,
    },
    Direct16 {
        lo: i64,
        words: Arc<Vec<u16>>,
    },
}

/// One star dimension lookup table (`fk -> payload_id` dense `u8` array).

enum StarDimLookup {
    Dense2(Vec<u8>),
    Packed4(Vec<u8>),
    U8(Vec<u8>),
}

impl StarDimLookup {
    fn from_slice(valid_slice: &[u8], dense_all_valid: bool, payload_count: usize) -> Self {
        if dense_all_valid && payload_count <= 4 {
            let mut out = vec![0u8; valid_slice.len().div_ceil(4)];
            for (i, &v) in valid_slice.iter().enumerate() {
                out[i >> 2] |= (v & 0x03) << ((i & 3) << 1);
            }
            Self::Dense2(out)
        } else if payload_count <= 15 {
            let mut out = vec![0u8; valid_slice.len().div_ceil(2)];
            for (i, &v) in valid_slice.iter().enumerate() {
                let nib = if v == u8::MAX { 0x0F } else { v & 0x0F };
                out[i >> 1] |= nib << ((i & 1) << 2);
            }
            Self::Packed4(out)
        } else {
            Self::U8(valid_slice.to_vec())
        }
    }

    #[cfg(test)]
    fn packed_byte_len(&self) -> usize {
        match self {
            Self::Dense2(v) | Self::Packed4(v) | Self::U8(v) => v.len(),
        }
    }

    #[inline]
    fn lookup(&self, lo: i64, valid_len: u64, fk: i64) -> Option<u8> {
        let i = (fk as u64).wrapping_sub(lo as u64);
        if fk < lo || i >= valid_len {
            return None;
        }
        let idx = i as usize;
        match self {
            Self::Dense2(b) => Some((b[idx >> 2] >> ((idx & 3) << 1)) & 0x03),
            Self::Packed4(b) => {
                let p = (b[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                (p != 0x0F).then_some(p)
            }
            Self::U8(b) => {
                let p = b[idx];
                (p != u8::MAX).then_some(p)
            }
        }
    }
}

pub(crate) struct FusedStarDim<'a> {
    pub fk_col: String,
    pub lo: i64,
    pub direct_u8: &'a [u8],
    pub payload_count: usize,
}

/// One SUM aggregate target column for fused in-reader aggregation.
#[derive(Clone)]
pub(crate) struct FusedSumCol {
    pub col_name: String,
}

/// Aggregated result returned directly from the Iceberg reader without materializing `ArrowBatch`es.
pub(crate) struct FusedProbeAggOut {
    pub counts: Vec<u64>,
    pub sums: Vec<Vec<i128>>,
    pub probed_rows: u64,
    pub matched_rows: u64,
}

/// Fused zero-`ArrowBatch`, zero-`futex` Iceberg probe + optional 1..=2 star-dimension lookup +
/// flat-combo CountStar/Sum aggregator. Returns `Ok(None)` when the table/encoding falls outside
/// the fast path so the caller seamlessly falls back to `start()`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_probe_direct_agg_from_iceberg(
    src_url: &str,
    table: &str,
    key_col_name: &str,
    plo: i64,
    phi: i64,
    build_map: FusedBuildMap,
    build_nset: u64,
    ngroups: usize,
    dims: &[FusedStarDim<'_>],
    sum_cols: &[FusedSumCol],
    tight_mem: bool,
) -> Result<Option<FusedProbeAggOut>> {
    if ngroups == 0 || dims.len() > 2 || sum_cols.len() > 4 {
        return Ok(None);
    }
    let mut total_combos = ngroups;
    for d in dims {
        if d.payload_count == 0 || d.payload_count > 255 {
            return Ok(None);
        }
        let Some(next) = total_combos.checked_mul(d.payload_count) else {
            return Ok(None);
        };
        total_combos = next;
    }
    if total_combos == 0 || total_combos > 65_536 {
        return Ok(None);
    }

    let empty_out = || FusedProbeAggOut {
        counts: vec![0u64; total_combos],
        sums: vec![vec![0i128; total_combos]; sum_cols.len()],
        probed_rows: 0,
        matched_rows: 0,
    };

    if build_nset == 0 {
        return Ok(Some(empty_out()));
    }

    let (map_lo, map_hi) = match &build_map {
        FusedBuildMap::Direct4 { lo, nkeys, .. } => {
            if *nkeys == 0 {
                return Ok(Some(empty_out()));
            }
            (*lo, lo.saturating_add((*nkeys as i64) - 1))
        }
        FusedBuildMap::Direct8 { lo, bytes } => {
            if bytes.is_empty() {
                return Ok(Some(empty_out()));
            }
            (*lo, lo.saturating_add((bytes.len() as i64) - 1))
        }
        FusedBuildMap::Direct16 { lo, words } => {
            if words.is_empty() {
                return Ok(Some(empty_out()));
            }
            (*lo, lo.saturating_add((words.len() as i64) - 1))
        }
    };
    let eff_lo = plo.max(map_lo);
    let eff_hi = phi.min(map_hi);
    if eff_lo > eff_hi {
        return Ok(Some(empty_out()));
    }

    let cached_plan = load_cached_full_plan(src_url, table).await?;
    if cached_plan.metadata.current_snapshot().is_none() {
        return Ok(Some(empty_out()));
    }
    if !cached_plan.eq_delete_files.is_empty() || !cached_plan.pos_delete_files.is_empty() {
        return Ok(None);
    }

    let ice_schema = cached_plan.metadata.current_schema();
    let all_fields = ice_schema.as_struct().fields();
    let find_spec = |want: &str| -> Option<ColSpec> {
        let clean = want.trim().trim_matches(|c| c == '"' || c == '`');
        all_fields
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(clean))
            .map(|f| {
                let af = iceberg_field_to_arrow(f);
                ColSpec {
                    field_id: f.id,
                    name: f.name.clone(),
                    kind: af.kind,
                    is_uuid: matches!(
                        f.field_type.as_ref(),
                        iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Uuid)
                    ),
                }
            })
    };

    let Some(key_spec) = find_spec(key_col_name) else {
        return Ok(None);
    };
    if !matches!(key_spec.kind, ArrowKind::Int64 | ArrowKind::Int32) {
        return Ok(None);
    }

    let mut unique_specs: Vec<ColSpec> = vec![key_spec.clone()];
    let mut intern_spec = |spec: ColSpec| -> usize {
        if let Some(pos) = unique_specs.iter().position(|s| s.field_id == spec.field_id) {
            pos
        } else {
            let pos = unique_specs.len();
            unique_specs.push(spec);
            pos
        }
    };

    struct OwnedStarDim {
        u_idx: usize,
        field_id: i32,
        lo: i64,
        valid_len: u64,
        lookup: StarDimLookup,
        payload_count: usize,
        min_fk: i64,
        max_fk: i64,
        dense_all_valid: bool,
    }
    let mut owned_dims: Vec<OwnedStarDim> = Vec::with_capacity(dims.len());
    for d in dims {
        let Some(sp) = find_spec(&d.fk_col) else {
            return Ok(None);
        };
        if !matches!(sp.kind, ArrowKind::Int64 | ArrowKind::Int32) {
            return Ok(None);
        }
        let Some(first) = d.direct_u8.iter().position(|&v| v != u8::MAX) else {
            return Ok(Some(empty_out()));
        };
        let last = d.direct_u8.iter().rposition(|&v| v != u8::MAX).unwrap();
        let min_fk = d.lo.saturating_add(first as i64);
        let max_fk = d.lo.saturating_add(last as i64);
        let dense_all_valid = d.direct_u8[first..=last].iter().all(|&v| v != u8::MAX);
        let fid = sp.field_id;
        let u_idx = intern_spec(sp);
        let valid_slice = &d.direct_u8[first..=last];
        let lookup = StarDimLookup::from_slice(valid_slice, dense_all_valid, d.payload_count);
        owned_dims.push(OwnedStarDim {
            u_idx,
            field_id: fid,
            lo: min_fk,
            valid_len: valid_slice.len() as u64,
            lookup,
            payload_count: d.payload_count,
            min_fk,
            max_fk,
            dense_all_valid,
        });
    }

    let mut sum_u_idx: Vec<usize> = Vec::with_capacity(sum_cols.len());
    for sc in sum_cols {
        let Some(sp) = find_spec(&sc.col_name) else {
            return Ok(None);
        };
        if !matches!(
            sp.kind,
            ArrowKind::Decimal { .. } | ArrowKind::Int64 | ArrowKind::Int32
        ) {
            return Ok(None);
        }
        sum_u_idx.push(intern_spec(sp));
    }

    let build_gate: Option<Arc<KeyGate>> = match &build_map {
        FusedBuildMap::Direct4 { lo, nkeys, bytes } => {
            KeyGate::from_direct4(0, *lo, *nkeys, Arc::clone(bytes), build_nset).map(Arc::new)
        }
        FusedBuildMap::Direct8 { lo, bytes } => {
            KeyGate::from_direct8(0, *lo, Arc::clone(bytes), build_nset).map(Arc::new)
        }
        FusedBuildMap::Direct16 { lo, words } => {
            KeyGate::from_direct16(0, *lo, Arc::clone(words), build_nset).map(Arc::new)
        }
    };

    let storage = cached_plan.storage.clone();
    let bucket = &cached_plan.bucket;
    let mut data_files: Vec<PlannedDataFile> = Vec::new();
    for (seq, df) in &cached_plan.data_entries {
        if !data_file_matches_key_range(df, key_spec.field_id, eff_lo, eff_hi) {
            continue;
        }
        if let Some(g) = build_gate.as_ref() {
            if !data_file_matches_gate(df, key_spec.field_id, g) {
                continue;
            }
        }
        if !owned_dims
            .iter()
            .all(|dim| data_file_matches_key_range(df, dim.field_id, dim.min_fk, dim.max_fk))
        {
            continue;
        }
        let uri = df.file_path().to_string();
        let key = object_key_for_uri(bucket, &uri)?;
        data_files.push(PlannedDataFile {
            uri,
            key,
            file_size: df.file_size_in_bytes(),
            seq: *seq,
        });
    }
    if data_files.is_empty() {
        return Ok(Some(empty_out()));
    }

    let low_mem = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let tight = low_mem && tight_mem;
    if tight {
        trim_range_buf_pool(4);
    }
    let pipes: usize = if low_mem { 4 } else { 8 };
    let rg_prefetch: usize = 4;
    let raw_budget: usize = if tight {
        14 << 20
    } else if low_mem {
        20 << 20
    } else {
        HIGH_MEM_RAW_BUDGET_BYTES
    };
    let raw_sem = Arc::new(Semaphore::new(raw_budget));

    struct FusedWorkerState {
        row_idx: Vec<u32>,
        gids: Vec<u16>,
        decomp_buf: Vec<u8>,
        id_scratch: Vec<u32>,
        dict_i64: Vec<i64>,
        counts: Vec<u64>,
        sums: Vec<Vec<i128>>,
        probed: u64,
        matched: u64,
    }
    impl FusedWorkerState {
        fn new(total_combos: usize, n_sums: usize) -> Self {
            Self {
                row_idx: Vec::with_capacity(16_384),
                gids: Vec::with_capacity(16_384),
                decomp_buf: vec![0u8; 256 * 1024],
                id_scratch: Vec::with_capacity(16_384),
                dict_i64: Vec::with_capacity(1024),
                counts: vec![0u64; total_combos],
                sums: vec![vec![0i128; total_combos]; n_sums],
                probed: 0,
                matched: 0,
            }
        }
    }

    let n_sums = sum_u_idx.len();
    let worker_pool: Arc<std::sync::Mutex<Vec<FusedWorkerState>>> =
        Arc::new(std::sync::Mutex::new(Vec::with_capacity(pipes)));
    let cancel = Arc::new(AtomicBool::new(false));
    let unique_specs = Arc::new(unique_specs);
    let owned_dims = Arc::new(owned_dims);
    let sum_u_idx = Arc::new(sum_u_idx);
    let build_map = Arc::new(build_map);

    #[inline]
    fn rg_fully_within_i64(rg: &RowGroupMetaData, pq_idx: usize, lo: i64, hi: i64) -> bool {
        let Some(stats) = rg.column(pq_idx).statistics() else {
            return false;
        };
        if stats.null_count_opt() != Some(0) {
            return false;
        }
        match stats {
            Statistics::Int64(s) => {
                s.min_opt().is_some_and(|&mn| mn >= lo) && s.max_opt().is_some_and(|&mx| mx <= hi)
            }
            Statistics::Int32(s) => {
                s.min_opt().is_some_and(|&mn| i64::from(mn) >= lo)
                    && s.max_opt().is_some_and(|&mx| i64::from(mx) <= hi)
            }
            _ => false,
        }
    }

    #[inline]
    fn probe_build_key(bm: &FusedBuildMap, k: i64, ngroups: usize) -> Option<u16> {
        match bm {
            FusedBuildMap::Direct4 { lo, nkeys, bytes } => {
                let d = (k as u64).wrapping_sub(*lo as u64);
                if k >= *lo && d < (*nkeys as u64) {
                    let idx = d as usize;
                    let g = (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                    if g != 0x0F && (g as usize) < ngroups {
                        return Some(u16::from(g));
                    }
                }
                None
            }
            FusedBuildMap::Direct8 { lo, bytes } => {
                let d = (k as u64).wrapping_sub(*lo as u64);
                if k >= *lo && d < (bytes.len() as u64) {
                    let g = bytes[d as usize];
                    if g != u8::MAX && (g as usize) < ngroups {
                        return Some(u16::from(g));
                    }
                }
                None
            }
            FusedBuildMap::Direct16 { lo, words } => {
                let d = (k as u64).wrapping_sub(*lo as u64);
                if k >= *lo && d < (words.len() as u64) {
                    let g = words[d as usize];
                    if g != u16::MAX && (g as usize) < ngroups {
                        return Some(g);
                    }
                }
                None
            }
        }
    }

    #[inline]
    fn open_slice_reader(
        sparse: &SparseChunkReader,
        rg: &RowGroupMetaData,
        descr: &parquet::schema::types::SchemaDescriptor,
        pq_idx: usize,
        spec: &ColSpec,
        ws_buf: &mut Vec<u8>,
        ws_ids: &mut Vec<u32>,
    ) -> Result<Option<FastPageColReader>> {
        let meta = rg.column(pq_idx);
        let (col_off, col_len) = meta.byte_range();
        let chunk = sparse.find_page_buf(col_off, col_len as usize).map_err(|e| Error::Transfer(e.to_string()))?;
        let cursor = SlicePageCursor::try_new_buf(chunk, meta.compression())?;
        let b = std::mem::take(ws_buf);
        let ids = std::mem::take(ws_ids);
        match FastPageColReader::try_new_with_scratch(
            &descr.column(pq_idx),
            meta,
            spec,
            PageSource::Slice(cursor),
            b,
            ids,
        ) {
            Ok(rdr) => Ok(Some(rdr)),
            Err((_pages, b_back, ids_back)) => {
                *ws_buf = b_back;
                *ws_ids = ids_back;
                Ok(None)
            }
        }
    }

    #[inline]
    fn close_slice_reader(mut rdr: FastPageColReader, ws_buf: &mut Vec<u8>, ws_ids: &mut Vec<u32>) {
        rdr.recycle_cur();
        *ws_buf = std::mem::take(&mut rdr.buf_scratch);
        *ws_ids = std::mem::take(&mut rdr.id_scratch);
        drop(rdr);
    }

    #[inline]
    fn read_dict_id(payload: &PagePayload, off: usize) -> Option<usize> {
        match payload {
            PagePayload::DictIds { ids } => ids.get(off).map(|&id| id as usize),
            PagePayload::BitPackedDict { buf, pack_start, bw } => {
                let bw_u = *bw as usize;
                let mask = if bw_u == 0 { 0 } else { (1u64 << bw_u) - 1 };
                Some(extract_bitpacked_id(&buf[*pack_start..], bw_u, mask, off))
            }
            PagePayload::ChunkedBitPackedDict {
                buf,
                stream_start,
                bw,
                block_vals,
                full_blocks,
                hdr_len,
                tail_hdr_len,
                stride,
            } => {
                let bw_u = *bw as usize;
                let mask = if bw_u == 0 { 0 } else { (1u64 << bw_u) - 1 };
                Some(extract_chunked_id(
                    &buf[*stream_start..],
                    bw_u,
                    mask,
                    *block_vals as usize,
                    *full_blocks as usize,
                    *hdr_len as usize,
                    *tail_hdr_len as usize,
                    *stride as usize,
                    off,
                ))
            }
            _ => None,
        }
    }

    #[inline]
    fn read_i64_at(
        kind: FastKind,
        dict: &FastDict,
        payload: &PagePayload,
        off: usize,
    ) -> Option<i64> {
        match payload {
            PagePayload::Plain { buf, start } => match kind {
                FastKind::I64 { from_i32: false, ts_mul: 1, ts_div: 1 } => {
                    let b = *start + off * 8;
                    if b + 8 > buf.len() {
                        return None;
                    }
                    Some(i64::from_le_bytes(buf[b..b + 8].try_into().unwrap()))
                }
                FastKind::I64 { from_i32: true, ts_mul: 1, ts_div: 1 } | FastKind::I32 => {
                    let b = *start + off * 4;
                    if b + 4 > buf.len() {
                        return None;
                    }
                    Some(i64::from(i32::from_le_bytes(buf[b..b + 4].try_into().unwrap())))
                }
                _ => None,
            },
            _ => {
                let id = read_dict_id(payload, off)?;
                match dict {
                    FastDict::I64(d) => d.get(id).copied(),
                    FastDict::I32(d) => d.get(id).map(|&v| i64::from(v)),
                    _ => None,
                }
            }
        }
    }

    let cancel_sp = Arc::clone(&cancel);
    let wpool_sp = Arc::clone(&worker_pool);
    let results: Vec<Result<()>> = tokio::spawn(async move {
        stream::iter(data_files.into_iter())
        .map(|df| {
            let st = storage.clone();
            let cancel_f = Arc::clone(&cancel_sp);
            async move {
                if cancel_f.load(Ordering::Relaxed) {
                    return Ok(None);
                }
                let footer = fetch_parquet_footer(&st, &df.key, &df.uri, df.file_size).await?;
                Ok::<Option<(PlannedDataFile, (Arc<ParquetMetaData>, u64, Bytes))>, Error>(Some((
                    df, footer,
                )))
            }
        })
        .buffered(pipes + 2)
        .map(|prefetched| {
            let st = storage.clone();
            let specs = Arc::clone(&unique_specs);
            let dims_f = Arc::clone(&owned_dims);
            let sum_u = Arc::clone(&sum_u_idx);
            let bm = Arc::clone(&build_map);
            let bgate = build_gate.clone();
            let raw_sem = Arc::clone(&raw_sem);
            let wpool = Arc::clone(&wpool_sp);
            let cancel_f = Arc::clone(&cancel_sp);
            async move {
                let Some((df, (md, tail_start, tail_bytes))) = prefetched? else {
                    return Ok(());
                };
                if cancel_f.load(Ordering::Relaxed) {
                    return Ok(());
                }
                let resolved = resolve_parquet_columns(&md, &specs);
                let mut pq_idxs: Vec<usize> = Vec::with_capacity(resolved.len());
                for r in resolved {
                    let Some(pq_i) = r else {
                        cancel_f.store(true, Ordering::Release);
                        return Ok(());
                    };
                    pq_idxs.push(pq_i);
                }
                let pq_key = pq_idxs[0];

                let mut surviving_rgs: Vec<(usize, usize, Vec<(u64, u64)>, u64, bool, bool)> =
                    Vec::new();
                for (rg_idx, rg) in md.row_groups().iter().enumerate() {
                    let rg_rows = rg.num_rows() as usize;
                    if rg_rows == 0 {
                        continue;
                    }
                    if !row_group_matches_key_range(rg, pq_key, eff_lo, eff_hi) {
                        continue;
                    }
                    if let Some(g) = bgate.as_ref() {
                        if !row_group_matches_gate(rg, pq_key, g) {
                            continue;
                        }
                    }
                    if !dims_f.iter().all(|dim| {
                        row_group_matches_key_range(rg, pq_idxs[dim.u_idx], dim.min_fk, dim.max_fk)
                    }) {
                        continue;
                    }
                    let rg_fully_in_range = rg_fully_within_i64(rg, pq_key, eff_lo, eff_hi);
                    let mut needed_ranges: Vec<(u64, u64)> = Vec::with_capacity(pq_idxs.len());
                    for &pq_i in &pq_idxs {
                        let (off, len) = rg.column(pq_i).byte_range();
                        needed_ranges.push((off, len));
                    }
                    let needs_tail = !tail_bytes.is_empty()
                        && needed_ranges
                            .iter()
                            .any(|&(s, l)| l > 0 && s >= tail_start && s.saturating_add(l) <= df.file_size);
                    let raw_rg_bytes: u64 = needed_ranges.iter().map(|&(_, l)| l).sum();
                    let eff_gap: u64 = adaptive_coalesce_gap(raw_rg_bytes);
                    let coalesced = if tail_bytes.is_empty() {
                        coalesce_ranges_with_gap(&needed_ranges, df.file_size, df.file_size, eff_gap)
                    } else {
                        coalesce_ranges_with_gap(&needed_ranges, tail_start, df.file_size, eff_gap)
                    };
                    let need_bytes: u64 = coalesced.iter().map(|&(_, l)| l).sum();
                    surviving_rgs.push((
                        rg_idx,
                        rg_rows,
                        coalesced,
                        need_bytes,
                        needs_tail,
                        rg_fully_in_range,
                    ));
                }
                if surviving_rgs.is_empty() {
                    return Ok(());
                }

                let key_arc = Arc::new(df.key);
                let file_size = df.file_size;
                // Dispatch 1 RG per prefetch task over S3FastRangePool (parallel warm sockets,
                // zero 2-RG semaphore stalls or serial pipeline TTFB!).
                let rg_items: Vec<_> = surviving_rgs
                    .into_iter()
                    .map(|item| {
                        let nb = item.3;
                        (item, nb)
                    })
                    .collect();
                let cancel_bg = Arc::clone(&cancel_f);
                let mut rg_stream = spawn_rg_prefetcher(
                    rg_items,
                    rg_prefetch,
                    Arc::clone(&raw_sem),
                    raw_budget,
                    false,
                    move || cancel_bg.load(Ordering::Relaxed),
                    move |(rg_idx, rg_rows, coalesced, _need_bytes, needs_tail, rg_fully_in_range)| {
                        let st_c = st.clone();
                        let k_c = Arc::clone(&key_arc);
                        let tb_c = if needs_tail { tail_bytes.clone() } else { Bytes::new() };
                        async move {
                            let mut segments: Vec<(u64, ChunkBacking)> =
                                Vec::with_capacity(coalesced.len() + usize::from(!tb_c.is_empty()));
                            if !tb_c.is_empty() {
                                segments.push((tail_start, ChunkBacking::Shared(tb_c)));
                            }
                            if !coalesced.is_empty() {
                                let reqs: Vec<(&str, u64, u64)> = coalesced
                                    .iter()
                                    .map(|&(s, l)| (k_c.as_str(), s, l))
                                    .collect();
                                let bufs: Vec<Vec<u8>> = coalesced
                                    .iter()
                                    .map(|&(_, l)| checkout_range_buf(l as usize))
                                    .collect();
                                let fetched = st_c.get_ranges_into_vecs(&reqs, bufs).await?;
                                for ((start, _), (filled, n)) in coalesced.into_iter().zip(fetched.into_iter()) {
                                    segments.push((
                                        start,
                                        ChunkBacking::Pooled(Arc::new(PooledRangeBuf::new(filled, n))),
                                    ));
                                }
                            }
                            let sparse = SparseChunkReader::new_backed(file_size, segments);
                            Ok::<(usize, usize, bool, SparseChunkReader), Error>((
                                rg_idx,
                                rg_rows,
                                rg_fully_in_range,
                                sparse,
                            ))
                        }
                    },
                );

                let descr = md.file_metadata().schema_descr();
                while let Some(fetched) = rg_stream.next().await {
                    let Some(((rg_idx, rg_rows, rg_fully_in_range, sparse), permit)) = fetched? else {
                        break;
                    };
                    if cancel_f.load(Ordering::Relaxed) {
                        drop(sparse);
                        drop(permit);
                        break;
                    }

                    let mut ws = wpool
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .pop()
                        .unwrap_or_else(|| FusedWorkerState::new(total_combos, n_sums));

                    let mut batch_fallback = false;
                    for (rg_idx, rg_rows, rg_fully_in_range, sparse) in std::iter::once((rg_idx, rg_rows, rg_fully_in_range, sparse)) {

                    let rg = md.row_group(rg_idx);
                    let mut rg_fallback = false;

                    // Phase 1: Key + Build-Map Scan (no key_col allocation, no ArrowBatch!)
                    ws.row_idx.clear();
                    ws.gids.clear();
                    match open_slice_reader(
                        &sparse,
                        rg,
                        descr,
                        pq_key,
                        &specs[0],
                        &mut ws.decomp_buf,
                        &mut ws.id_scratch,
                    )? {
                        None => rg_fallback = true,
                        Some(mut kr) => {
                            let mut row_base = 0usize;
                            while row_base < rg_rows {
                                if !kr.ensure_page()? {
                                    rg_fallback = true;
                                    break;
                                }
                                let page = kr.cur.as_mut().unwrap();
                                if page.valid_bits.is_some() {
                                    rg_fallback = true;
                                    break;
                                }
                                let step = page.remaining().min(rg_rows - row_base);
                                let off0 = page.non_null_pos;
                                match (&page.payload, kr.kind) {
                                    (
                                        PagePayload::Plain { buf, start },
                                        FastKind::I64 { from_i32: false, ts_mul: 1, ts_div: 1 },
                                    ) => {
                                        let b0 = *start + off0 * 8;
                                        let b1 = b0 + step * 8;
                                        if b1 > buf.len() {
                                            rg_fallback = true;
                                            break;
                                        }
                                        let src = &buf[b0..b1];
                                        let mut r_blk = [0u32; 256];
                                        let mut g_blk = [0u16; 256];
                                        match bm.as_ref() {
                                            FusedBuildMap::Direct4 { lo, nkeys, bytes } => {
                                                let glo = *lo;
                                                let lim = *nkeys as u64;
                                                let clip_lo = eff_lo;
                                                let clip_span = (eff_hi as u64).wrapping_sub(clip_lo as u64);
                                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                                    let chunk_row = row_base + blk_i * 256;
                                                    let mut w = 0usize;
                                                    if rg_fully_in_range {
                                                        for (off, ch) in blk.chunks_exact(8).enumerate() {
                                                            let k = i64::from_le_bytes(ch.try_into().unwrap());
                                                            let d = (k as u64).wrapping_sub(glo as u64);
                                                            let g = if d < lim {
                                                                let idx = d as usize;
                                                                (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F
                                                            } else {
                                                                0x0F
                                                            };
                                                            r_blk[w] = (chunk_row + off) as u32;
                                                            g_blk[w] = u16::from(g);
                                                            w += usize::from(g != 0x0F);
                                                        }
                                                    } else {
                                                        for (off, ch) in blk.chunks_exact(8).enumerate() {
                                                            let k = i64::from_le_bytes(ch.try_into().unwrap());
                                                            let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                                            let g = if k >= clip_lo && cd <= clip_span {
                                                                let d = (k as u64).wrapping_sub(glo as u64);
                                                                if d < lim {
                                                                    let idx = d as usize;
                                                                    (bytes[idx >> 1] >> ((idx & 1) << 2)) & 0x0F
                                                                } else {
                                                                    0x0F
                                                                }
                                                            } else {
                                                                0x0F
                                                            };
                                                            r_blk[w] = (chunk_row + off) as u32;
                                                            g_blk[w] = u16::from(g);
                                                            w += usize::from(g != 0x0F);
                                                        }
                                                    }
                                                    ws.row_idx.extend_from_slice(&r_blk[..w]);
                                                    ws.gids.extend_from_slice(&g_blk[..w]);
                                                }
                                            }
                                            FusedBuildMap::Direct8 { lo, bytes } => {
                                                let glo = *lo;
                                                let lim = bytes.len() as u64;
                                                let clip_lo = eff_lo;
                                                let clip_span = (eff_hi as u64).wrapping_sub(clip_lo as u64);
                                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                                    let chunk_row = row_base + blk_i * 256;
                                                    let mut w = 0usize;
                                                    if rg_fully_in_range {
                                                        for (off, ch) in blk.chunks_exact(8).enumerate() {
                                                            let k = i64::from_le_bytes(ch.try_into().unwrap());
                                                            let d = (k as u64).wrapping_sub(glo as u64);
                                                            let g = if d < lim {
                                                                bytes[d as usize]
                                                            } else {
                                                                u8::MAX
                                                            };
                                                            r_blk[w] = (chunk_row + off) as u32;
                                                            g_blk[w] = u16::from(g);
                                                            w += usize::from(g != u8::MAX);
                                                        }
                                                    } else {
                                                        for (off, ch) in blk.chunks_exact(8).enumerate() {
                                                            let k = i64::from_le_bytes(ch.try_into().unwrap());
                                                            let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                                            let g = if k >= clip_lo && cd <= clip_span {
                                                                let d = (k as u64).wrapping_sub(glo as u64);
                                                                if d < lim {
                                                                    bytes[d as usize]
                                                                } else {
                                                                    u8::MAX
                                                                }
                                                            } else {
                                                                u8::MAX
                                                            };
                                                            r_blk[w] = (chunk_row + off) as u32;
                                                            g_blk[w] = u16::from(g);
                                                            w += usize::from(g != u8::MAX);
                                                        }
                                                    }
                                                    ws.row_idx.extend_from_slice(&r_blk[..w]);
                                                    ws.gids.extend_from_slice(&g_blk[..w]);
                                                }
                                            }
                                            FusedBuildMap::Direct16 { lo, words } => {
                                                let glo = *lo;
                                                let lim = words.len() as u64;
                                                let clip_lo = eff_lo;
                                                let clip_span = (eff_hi as u64).wrapping_sub(clip_lo as u64);
                                                for (blk_i, blk) in src.chunks(256 * 8).enumerate() {
                                                    let chunk_row = row_base + blk_i * 256;
                                                    let mut w = 0usize;
                                                    if rg_fully_in_range {
                                                        for (off, ch) in blk.chunks_exact(8).enumerate() {
                                                            let k = i64::from_le_bytes(ch.try_into().unwrap());
                                                            let d = (k as u64).wrapping_sub(glo as u64);
                                                            let g = if d < lim {
                                                                words[d as usize]
                                                            } else {
                                                                u16::MAX
                                                            };
                                                            r_blk[w] = (chunk_row + off) as u32;
                                                            g_blk[w] = g;
                                                            w += usize::from(g != u16::MAX);
                                                        }
                                                    } else {
                                                        for (off, ch) in blk.chunks_exact(8).enumerate() {
                                                            let k = i64::from_le_bytes(ch.try_into().unwrap());
                                                            let cd = (k as u64).wrapping_sub(clip_lo as u64);
                                                            let g = if k >= clip_lo && cd <= clip_span {
                                                                let d = (k as u64).wrapping_sub(glo as u64);
                                                                if d < lim {
                                                                    words[d as usize]
                                                                } else {
                                                                    u16::MAX
                                                                }
                                                            } else {
                                                                u16::MAX
                                                            };
                                                            r_blk[w] = (chunk_row + off) as u32;
                                                            g_blk[w] = g;
                                                            w += usize::from(g != u16::MAX);
                                                        }
                                                    }
                                                    ws.row_idx.extend_from_slice(&r_blk[..w]);
                                                    ws.gids.extend_from_slice(&g_blk[..w]);
                                                }
                                            }
                                        }
                                    }
                                    _ => {
                                        for i in 0..step {
                                            let Some(k) =
                                                read_i64_at(kr.kind, &kr.dict, &page.payload, off0 + i)
                                            else {
                                                rg_fallback = true;
                                                break;
                                            };
                                            if !rg_fully_in_range && (k < eff_lo || k > eff_hi) {
                                                continue;
                                            }
                                            if let Some(g) = probe_build_key(&bm, k, ngroups) {
                                                ws.row_idx.push((row_base + i) as u32);
                                                ws.gids.push(g);
                                            }
                                        }
                                        if rg_fallback {
                                            break;
                                        }
                                    }
                                }
                                page.advance(step, false)?;
                                row_base += step;
                            }
                            close_slice_reader(kr, &mut ws.decomp_buf, &mut ws.id_scratch);
                        }
                    }

                    if rg_fallback {
                        batch_fallback = true;
                        drop(sparse);
                        break;
                    }
                    ws.probed += rg_rows as u64;

                    // Phase 2: Star Dimension FK Filter & Group Flatten (in-place L2-hot decomp_buf!)
                    if !ws.row_idx.is_empty() {
                        for dim in dims_f.iter() {
                            let pq_fk = pq_idxs[dim.u_idx];
                            let dlo = dim.lo;
                            let dlen = dim.valid_len;
                            let dlen_usize = dlen as usize;
                            let c_mul = dim.payload_count as u16;
                            let c_mul32 = dim.payload_count as u32;
                            let rg_fk_dense = dim.dense_all_valid
                                && rg_fully_within_i64(rg, pq_fk, dim.min_fk, dim.max_fk);
                            match open_slice_reader(
                                &sparse,
                                rg,
                                descr,
                                pq_fk,
                                &specs[dim.u_idx],
                                &mut ws.decomp_buf,
                                &mut ws.id_scratch,
                            )? {
                                None => {
                                    rg_fallback = true;
                                    break;
                                }
                                Some(mut fkr) => {
                                    let total_m = ws.row_idx.len();
                                    let mut rd_k = 0usize;
                                    let mut wr_k = 0usize;
                                    let mut page_base = 0usize;
                                    while rd_k < total_m && page_base < rg_rows {
                                        let next_hit = ws.row_idx[rd_k] as usize;
                                        if next_hit > page_base
                                            && fkr.cur.as_ref().is_none_or(|p| p.remaining() == 0)
                                        {
                                            fkr.recycle_cur();
                                            if let PageSource::Slice(cur) = &mut fkr.pages {
                                                if let Some(skipped) =
                                                    cur.try_skip_data_page(next_hit - page_base)?
                                                {
                                                    page_base += skipped;
                                                    continue;
                                                }
                                            }
                                        }
                                        if !fkr.ensure_page()? {
                                            rg_fallback = true;
                                            break;
                                        }
                                        let page = fkr.cur.as_mut().unwrap();
                                        if page.valid_bits.is_some() {
                                            rg_fallback = true;
                                            break;
                                        }
                                        let step = page.remaining().min(rg_rows - page_base);
                                        let page_end = page_base + step;
                                        let off0 = page.non_null_pos;
                                        match (&page.payload, fkr.kind) {
                                            (
                                                PagePayload::Plain { buf, start },
                                                FastKind::I64 {
                                                    from_i32: false,
                                                    ts_mul: 1,
                                                    ts_div: 1,
                                                },
                                            ) => {
                                                let base_off = *start + off0 * 8;
                                                if base_off + step * 8 > buf.len() {
                                                    rg_fallback = true;
                                                    break;
                                                }
                                                let src = &buf[base_off..base_off + step * 8];
                                                let mut page_k1 = rd_k;
                                                while page_k1 < total_m && (ws.row_idx[page_k1] as usize) < page_end {
                                                    page_k1 += 1;
                                                }
                                                if rg_fk_dense && wr_k == rd_k {
                                                    // RG min/max + 0-hole dim guarantee 100% FK hits:
                                                    // L2-resident packed lookup, branchless in-place gid flatten!
                                                    match &dim.lookup {
                                                        StarDimLookup::Dense2(packed) => {
                                                            for (&r_u32, gid) in ws.row_idx[rd_k..page_k1]
                                                                .iter()
                                                                .zip(ws.gids[rd_k..page_k1].iter_mut())
                                                            {
                                                                let b = (r_u32 as usize - page_base) * 8;
                                                                let fk = i64::from_le_bytes(
                                                                    src[b..b + 8].try_into().unwrap(),
                                                                );
                                                                let idx = (fk as u64).wrapping_sub(dlo as u64) as usize;
                                                                if idx < dlen_usize {
                                                                    let p = (packed[idx >> 2] >> ((idx & 3) << 1)) & 0x03;
                                                                    *gid = ((*gid as u32) * c_mul32
                                                                        + u32::from(p)) as u16;
                                                                }
                                                            }
                                                        }
                                                        StarDimLookup::Packed4(packed) => {
                                                            for (&r_u32, gid) in ws.row_idx[rd_k..page_k1]
                                                                .iter()
                                                                .zip(ws.gids[rd_k..page_k1].iter_mut())
                                                            {
                                                                let b = (r_u32 as usize - page_base) * 8;
                                                                let fk = i64::from_le_bytes(
                                                                    src[b..b + 8].try_into().unwrap(),
                                                                );
                                                                let idx = (fk as u64).wrapping_sub(dlo as u64) as usize;
                                                                if idx < dlen_usize {
                                                                    let p = (packed[idx >> 1] >> ((idx & 1) << 2)) & 0x0F;
                                                                    *gid = ((*gid as u32) * c_mul32
                                                                        + u32::from(p)) as u16;
                                                                }
                                                            }
                                                        }
                                                        StarDimLookup::U8(d8) => {
                                                            for (&r_u32, gid) in ws.row_idx[rd_k..page_k1]
                                                                .iter()
                                                                .zip(ws.gids[rd_k..page_k1].iter_mut())
                                                            {
                                                                let b = (r_u32 as usize - page_base) * 8;
                                                                let fk = i64::from_le_bytes(
                                                                    src[b..b + 8].try_into().unwrap(),
                                                                );
                                                                let idx = (fk as u64).wrapping_sub(dlo as u64) as usize;
                                                                if idx < dlen_usize {
                                                                    *gid = ((*gid as u32) * c_mul32
                                                                        + u32::from(d8[idx])) as u16;
                                                                }
                                                            }
                                                        }
                                                    }
                                                    rd_k = page_k1;
                                                    wr_k = page_k1;
                                                } else {
                                                    while rd_k < page_k1 {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        let b = (r - page_base) * 8;
                                                        let fk = i64::from_le_bytes(
                                                            src[b..b + 8].try_into().unwrap(),
                                                        );
                                                        if let Some(p) = dim.lookup.lookup(dlo, dlen, fk) {
                                                            if wr_k != rd_k {
                                                                ws.row_idx[wr_k] = ws.row_idx[rd_k];
                                                            }
                                                            ws.gids[wr_k] = ((ws.gids[rd_k] as u32)
                                                                * c_mul32
                                                                + u32::from(p)) as u16;
                                                            wr_k += 1;
                                                        }
                                                        rd_k += 1;
                                                    }
                                                }
                                            }
                                            _ => {
                                                while rd_k < total_m {
                                                    let r = ws.row_idx[rd_k] as usize;
                                                    if r >= page_end {
                                                        break;
                                                    }
                                                    let Some(fk) = read_i64_at(
                                                        fkr.kind,
                                                        &fkr.dict,
                                                        &page.payload,
                                                        off0 + (r - page_base),
                                                    ) else {
                                                        rg_fallback = true;
                                                        break;
                                                    };
                                                    if let Some(p) = dim.lookup.lookup(dlo, dlen, fk) {
                                                        ws.row_idx[wr_k] = ws.row_idx[rd_k];
                                                        ws.gids[wr_k] = ((ws.gids[rd_k] as u32)
                                                            * (c_mul as u32)
                                                            + u32::from(p)) as u16;
                                                        wr_k += 1;
                                                    }
                                                    rd_k += 1;
                                                }
                                                if rg_fallback {
                                                    break;
                                                }
                                            }
                                        }
                                        page.advance(step, false)?;
                                        page_base = page_end;
                                    }
                                    close_slice_reader(fkr, &mut ws.decomp_buf, &mut ws.id_scratch);
                                    if rg_fallback {
                                        break;
                                    }
                                    ws.row_idx.truncate(wr_k);
                                    ws.gids.truncate(wr_k);
                                    if wr_k == 0 {
                                        break;
                                    }
                                }
                            }
                        }
                    }

                    if rg_fallback {
                        batch_fallback = true;
                        drop(sparse);
                        break;
                    }

                    // Phase 3: Counts & i64-Dict / Dec128 Sum Fold
                    let m = ws.gids.len();
                    if m > 0 {
                        ws.matched += m as u64;
                        for &fl in &ws.gids {
                            ws.counts[fl as usize] += 1;
                        }
                        for (si, &u_idx) in sum_u.iter().enumerate() {
                            let pq_sum = pq_idxs[u_idx];
                            match open_slice_reader(
                                &sparse,
                                rg,
                                descr,
                                pq_sum,
                                &specs[u_idx],
                                &mut ws.decomp_buf,
                                &mut ws.id_scratch,
                            )? {
                                None => {
                                    rg_fallback = true;
                                    break;
                                }
                                Some(mut sr) => {
                                    sr.selective_rle = true;
                                    let mut rd_k = 0usize;
                                    let mut page_base = 0usize;
                                    let mut dict_ready = false;
                                    let mut dict_is_i64 = false;
                                    let sum_acc = &mut ws.sums[si];
                                    while rd_k < m && page_base < rg_rows {
                                        let next_hit = ws.row_idx[rd_k] as usize;
                                        if next_hit > page_base
                                            && sr.cur.as_ref().is_none_or(|p| p.remaining() == 0)
                                        {
                                            sr.recycle_cur();
                                            if let PageSource::Slice(cur) = &mut sr.pages {
                                                if let Some(skipped) =
                                                    cur.try_skip_data_page(next_hit - page_base)?
                                                {
                                                    page_base += skipped;
                                                    continue;
                                                }
                                            }
                                        }
                                        if !sr.ensure_page()? {
                                            rg_fallback = true;
                                            break;
                                        }
                                        if !dict_ready {
                                            dict_ready = true;
                                            ws.dict_i64.clear();
                                            match &sr.dict {
                                                FastDict::Dec128(d) => {
                                                    if d.iter().all(|v| v.unsigned_abs() <= (1u128 << 45)) {
                                                        ws.dict_i64.extend(d.iter().map(|&v| v as i64));
                                                        dict_is_i64 = true;
                                                    }
                                                }
                                                FastDict::I64(d) => {
                                                    ws.dict_i64.extend_from_slice(d);
                                                    dict_is_i64 = true;
                                                }
                                                FastDict::I32(d) => {
                                                    ws.dict_i64.extend(d.iter().map(|&v| i64::from(v)));
                                                    dict_is_i64 = true;
                                                }
                                                _ => {}
                                            }
                                        }
                                        let page = sr.cur.as_mut().unwrap();
                                        if page.valid_bits.is_some() {
                                            rg_fallback = true;
                                            break;
                                        }
                                        let step = page.remaining().min(rg_rows - page_base);
                                        let page_end = page_base + step;
                                        let off0 = page.non_null_pos;
                                        match &page.payload {
                                            PagePayload::BitPackedDict { buf, pack_start, bw } => {
                                                let bw_u = *bw as usize;
                                                let mask = if bw_u == 0 { 0 } else { (1u64 << bw_u) - 1 };
                                                let pack = &buf[*pack_start..];
                                                if dict_is_i64 {
                                                    let d64 = &ws.dict_i64;
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let id = extract_bitpacked_id(
                                                            pack,
                                                            bw_u,
                                                            mask,
                                                            off0 + (r - page_base),
                                                        );
                                                        if id >= d64.len() {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        sum_acc[ws.gids[rd_k] as usize] +=
                                                            i128::from(d64[id]);
                                                        rd_k += 1;
                                                    }
                                                } else if let FastDict::Dec128(d128) = &sr.dict {
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let id = extract_bitpacked_id(
                                                            pack,
                                                            bw_u,
                                                            mask,
                                                            off0 + (r - page_base),
                                                        );
                                                        if id >= d128.len() {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        let fl = ws.gids[rd_k] as usize;
                                                        let Some(ns) = sum_acc[fl].checked_add(d128[id]) else {
                                                            rg_fallback = true;
                                                            break;
                                                        };
                                                        sum_acc[fl] = ns;
                                                        rd_k += 1;
                                                    }
                                                } else {
                                                    rg_fallback = true;
                                                }
                                            }
                                            PagePayload::ChunkedBitPackedDict {
                                                buf,
                                                stream_start,
                                                bw,
                                                block_vals,
                                                full_blocks,
                                                hdr_len,
                                                tail_hdr_len,
                                                stride,
                                            } => {
                                                let bw_u = *bw as usize;
                                                let mask = if bw_u == 0 { 0 } else { (1u64 << bw_u) - 1 };
                                                let strm = &buf[*stream_start..];
                                                let bv = *block_vals as usize;
                                                let fb = *full_blocks as usize;
                                                let hl = *hdr_len as usize;
                                                let thl = *tail_hdr_len as usize;
                                                let strd = *stride as usize;
                                                if dict_is_i64 && bv == 512 && hl == 2 {
                                                    let d64 = &ws.dict_i64;
                                                    let dlen = d64.len();
                                                    let strm_len = strm.len();
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let idx = off0 + (r - page_base);
                                                        let blk = idx >> 9;
                                                        let in_blk = idx & 511;
                                                        let hlen = if blk < fb { 2 } else { thl };
                                                        let bit_off = in_blk * bw_u;
                                                        let byte_off = blk * strd + hlen + (bit_off >> 3);
                                                        let bit_shift = bit_off & 7;
                                                        let id = if byte_off + 8 <= strm_len {
                                                            let w = u64::from_le_bytes(
                                                                strm[byte_off..byte_off + 8].try_into().unwrap(),
                                                            );
                                                            ((w >> bit_shift) & mask) as usize
                                                        } else {
                                                            extract_bitpacked_id(&strm[blk * strd + hlen..], bw_u, mask, in_blk)
                                                        };
                                                        if id >= dlen {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        sum_acc[ws.gids[rd_k] as usize] +=
                                                            i128::from(d64[id]);
                                                        rd_k += 1;
                                                    }
                                                } else if dict_is_i64 {
                                                    let d64 = &ws.dict_i64;
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let id = extract_chunked_id(
                                                            strm,
                                                            bw_u,
                                                            mask,
                                                            bv,
                                                            fb,
                                                            hl,
                                                            thl,
                                                            strd,
                                                            off0 + (r - page_base),
                                                        );
                                                        if id >= d64.len() {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        sum_acc[ws.gids[rd_k] as usize] +=
                                                            i128::from(d64[id]);
                                                        rd_k += 1;
                                                    }
                                                } else if let FastDict::Dec128(d128) = &sr.dict {
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let id = extract_chunked_id(
                                                            strm,
                                                            bw_u,
                                                            mask,
                                                            bv,
                                                            fb,
                                                            hl,
                                                            thl,
                                                            strd,
                                                            off0 + (r - page_base),
                                                        );
                                                        if id >= d128.len() {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        let fl = ws.gids[rd_k] as usize;
                                                        let Some(ns) = sum_acc[fl].checked_add(d128[id]) else {
                                                            rg_fallback = true;
                                                            break;
                                                        };
                                                        sum_acc[fl] = ns;
                                                        rd_k += 1;
                                                    }
                                                } else {
                                                    rg_fallback = true;
                                                }
                                            }
                                            PagePayload::RawRleDict {
                                                buf,
                                                stream_start,
                                                bw,
                                                n_values,
                                            } => {
                                                let strm = &buf[*stream_start..];
                                                if dict_is_i64 {
                                                    match fold_rle_dict_i64_selected(
                                                        strm,
                                                        *bw,
                                                        *n_values,
                                                        &ws.row_idx,
                                                        &ws.gids,
                                                        rd_k,
                                                        page_base,
                                                        page_end,
                                                        off0,
                                                        &ws.dict_i64,
                                                        sum_acc,
                                                    ) {
                                                        Ok(next_k) => rd_k = next_k,
                                                        Err(_) => rg_fallback = true,
                                                    }
                                                } else if let FastDict::Dec128(d128) = &sr.dict {
                                                    match fold_rle_dict_i128_selected(
                                                        strm,
                                                        *bw,
                                                        *n_values,
                                                        &ws.row_idx,
                                                        &ws.gids,
                                                        rd_k,
                                                        page_base,
                                                        page_end,
                                                        off0,
                                                        d128,
                                                        sum_acc,
                                                    )? {
                                                        Some(next_k) => rd_k = next_k,
                                                        None => rg_fallback = true,
                                                    }
                                                } else {
                                                    rg_fallback = true;
                                                }
                                            }
                                            PagePayload::DictIds { ids } => {
                                                if dict_is_i64 {
                                                    let d64 = &ws.dict_i64;
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let id = ids[off0 + (r - page_base)] as usize;
                                                        if id >= d64.len() {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        sum_acc[ws.gids[rd_k] as usize] +=
                                                            i128::from(d64[id]);
                                                        rd_k += 1;
                                                    }
                                                } else if let FastDict::Dec128(d128) = &sr.dict {
                                                    while rd_k < m {
                                                        let r = ws.row_idx[rd_k] as usize;
                                                        if r >= page_end {
                                                            break;
                                                        }
                                                        let id = ids[off0 + (r - page_base)] as usize;
                                                        if id >= d128.len() {
                                                            rg_fallback = true;
                                                            break;
                                                        }
                                                        let fl = ws.gids[rd_k] as usize;
                                                        let Some(ns) = sum_acc[fl].checked_add(d128[id]) else {
                                                            rg_fallback = true;
                                                            break;
                                                        };
                                                        sum_acc[fl] = ns;
                                                        rd_k += 1;
                                                    }
                                                } else {
                                                    rg_fallback = true;
                                                }
                                            }
                                            PagePayload::Plain { buf, start } => {
                                                match sr.kind {
                                                    FastKind::Dec128 { phys: DecPhys::I64, rescale } => {
                                                        let base_off = *start + off0 * 8;
                                                        if base_off + step * 8 > buf.len() {
                                                            rg_fallback = true;
                                                        } else {
                                                            let src = &buf[base_off..base_off + step * 8];
                                                            while rd_k < m {
                                                                let r = ws.row_idx[rd_k] as usize;
                                                                if r >= page_end {
                                                                    break;
                                                                }
                                                                let b = (r - page_base) * 8;
                                                                let mut v = i128::from(i64::from_le_bytes(
                                                                    src[b..b + 8].try_into().unwrap(),
                                                                ));
                                                                if let Some(mul) = rescale {
                                                                    v = v.saturating_mul(mul);
                                                                }
                                                                let fl = ws.gids[rd_k] as usize;
                                                                let Some(ns) = sum_acc[fl].checked_add(v) else {
                                                                    rg_fallback = true;
                                                                    break;
                                                                };
                                                                sum_acc[fl] = ns;
                                                                rd_k += 1;
                                                            }
                                                        }
                                                    }
                                                    FastKind::Dec128 { phys: DecPhys::I32, rescale } => {
                                                        let base_off = *start + off0 * 4;
                                                        if base_off + step * 4 > buf.len() {
                                                            rg_fallback = true;
                                                        } else {
                                                            let src = &buf[base_off..base_off + step * 4];
                                                            while rd_k < m {
                                                                let r = ws.row_idx[rd_k] as usize;
                                                                if r >= page_end {
                                                                    break;
                                                                }
                                                                let b = (r - page_base) * 4;
                                                                let mut v = i128::from(i32::from_le_bytes(
                                                                    src[b..b + 4].try_into().unwrap(),
                                                                ));
                                                                if let Some(mul) = rescale {
                                                                    v = v.saturating_mul(mul);
                                                                }
                                                                let fl = ws.gids[rd_k] as usize;
                                                                let Some(ns) = sum_acc[fl].checked_add(v) else {
                                                                    rg_fallback = true;
                                                                    break;
                                                                };
                                                                sum_acc[fl] = ns;
                                                                rd_k += 1;
                                                            }
                                                        }
                                                    }
                                                    FastKind::Dec128 { phys: DecPhys::Flba(w), rescale } => {
                                                        let base_off = *start + off0 * w;
                                                        if base_off + step * w > buf.len() {
                                                            rg_fallback = true;
                                                        } else {
                                                            let src = &buf[base_off..base_off + step * w];
                                                            while rd_k < m {
                                                                let r = ws.row_idx[rd_k] as usize;
                                                                if r >= page_end {
                                                                    break;
                                                                }
                                                                let b = (r - page_base) * w;
                                                                let mut v = be_twos_complement_to_i128(&src[b..b + w])?;
                                                                if let Some(mul) = rescale {
                                                                    v = v.saturating_mul(mul);
                                                                }
                                                                let fl = ws.gids[rd_k] as usize;
                                                                let Some(ns) = sum_acc[fl].checked_add(v) else {
                                                                    rg_fallback = true;
                                                                    break;
                                                                };
                                                                sum_acc[fl] = ns;
                                                                rd_k += 1;
                                                            }
                                                        }
                                                    }
                                                    FastKind::I64 { from_i32: false, ts_mul: 1, ts_div: 1 } => {
                                                        let base_off = *start + off0 * 8;
                                                        if base_off + step * 8 > buf.len() {
                                                            rg_fallback = true;
                                                        } else {
                                                            let src = &buf[base_off..base_off + step * 8];
                                                            while rd_k < m {
                                                                let r = ws.row_idx[rd_k] as usize;
                                                                if r >= page_end {
                                                                    break;
                                                                }
                                                                let b = (r - page_base) * 8;
                                                                let v = i128::from(i64::from_le_bytes(
                                                                    src[b..b + 8].try_into().unwrap(),
                                                                ));
                                                                sum_acc[ws.gids[rd_k] as usize] += v;
                                                                rd_k += 1;
                                                            }
                                                        }
                                                    }
                                                    FastKind::I64 { from_i32: true, ts_mul: 1, ts_div: 1 } | FastKind::I32 => {
                                                        let base_off = *start + off0 * 4;
                                                        if base_off + step * 4 > buf.len() {
                                                            rg_fallback = true;
                                                        } else {
                                                            let src = &buf[base_off..base_off + step * 4];
                                                            while rd_k < m {
                                                                let r = ws.row_idx[rd_k] as usize;
                                                                if r >= page_end {
                                                                    break;
                                                                }
                                                                let b = (r - page_base) * 4;
                                                                let v = i128::from(i32::from_le_bytes(
                                                                    src[b..b + 4].try_into().unwrap(),
                                                                ));
                                                                sum_acc[ws.gids[rd_k] as usize] += v;
                                                                rd_k += 1;
                                                            }
                                                        }
                                                    }
                                                    _ => rg_fallback = true,
                                                }
                                            }
                                            _ => rg_fallback = true,
                                        }
                                        if rg_fallback {
                                            break;
                                        }
                                        page.advance(step, false)?;
                                        page_base = page_end;
                                    }
                                    close_slice_reader(sr, &mut ws.decomp_buf, &mut ws.id_scratch);
                                    if rg_fallback {
                                        break;
                                    }
                                }
                            }
                        }
                    }

                        drop(sparse);
                        if rg_fallback {
                            batch_fallback = true;
                            break;
                        }
                    }
                    wpool.lock().unwrap_or_else(|e| e.into_inner()).push(ws);
                    drop(permit);
                    if batch_fallback {
                        cancel_f.store(true, Ordering::Release);
                        break;
                    }
                }
                Ok::<(), Error>(())
            }
        })
        .buffer_unordered(pipes)
        .collect::<Vec<Result<()>>>()
        .await
    })
    .await
    .map_err(|e| Error::Transfer(format!("iceberg fused probe task join: {e}")))?;

    if low_mem {
        trim_range_buf_pool(if tight { 2 } else { 10 });
        crate::sink::s3::trim_s3_fast_pool(if tight { 14 } else { 24 });
        trim_decomp_buf_pool(if tight { 2 } else { 8 });
    }
    for r in results {
        r?;
    }
    if cancel.load(Ordering::Acquire) {
        return Ok(None);
    }

    let mut out = empty_out();
    let workers = std::mem::take(&mut *worker_pool.lock().unwrap_or_else(|e| e.into_inner()));
    for ws in workers {
        out.probed_rows += ws.probed;
        out.matched_rows += ws.matched;
        for i in 0..total_combos {
            out.counts[i] += ws.counts[i];
        }
        for si in 0..n_sums {
            for i in 0..total_combos {
                let Some(ns) = out.sums[si][i].checked_add(ws.sums[si][i]) else {
                    return Ok(None);
                };
                out.sums[si][i] = ns;
            }
        }
    }
    Ok(Some(out))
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

    let cached_plan = load_cached_full_plan(src_url, table).await?;
    let ice_schema = cached_plan.metadata.current_schema();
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
    for hist in cached_plan.metadata.schemas_iter() {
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

    // Byte-budgeted concurrency: compressed-range semaphore + `BatchTx` byte gate mathematically
    // bound RAM even at 8 concurrent file pipes! Only tighten when the caller signals high held
    // join memory (`opts.parallel <= 2`, e.g. B7 1000-group Direct16) or wide multi-col varlen (`B3`).
    let low_mem = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let reserve = opts.consumer_reserve;
    let has_varlen = projected_specs
        .iter()
        .any(|c| matches!(c.kind, ArrowKind::Utf8 | ArrowKind::Binary));
    let tight_mem = low_mem && (opts.parallel.is_some_and(|p| p <= 2) || reserve >= (64 << 20));
    if tight_mem {
        trim_range_buf_pool(2);
    }
    let wide_varlen = has_varlen && projected_specs.len() >= 5;
    let held_join = low_mem && !tight_mem && !wide_varlen && reserve >= (32 << 20);
    let pipes = if tight_mem {
        4
    } else if low_mem && wide_varlen {
        3
    } else if held_join {
        8
    } else if low_mem {
        10
    } else {
        opts.parallel.unwrap_or(12).clamp(1, 12)
    };
    let rg_prefetch = if opts.slow_start_first_file {
        1
    } else if tight_mem {
        2
    } else if low_mem && wide_varlen {
        2
    } else if held_join {
        3
    } else if low_mem {
        4
    } else {
        8
    };
    let raw_budget = if tight_mem {
        6 << 20
    } else if low_mem && wide_varlen {
        18 << 20
    } else if held_join {
        20 << 20
    } else if low_mem {
        18 << 20
    } else {
        HIGH_MEM_RAW_BUDGET_BYTES
    };
    let gate_bytes = if tight_mem || held_join {
        3 << 20
    } else if low_mem && wide_varlen {
        6 << 20
    } else if low_mem {
        4 << 20
    } else {
        crate::pipeline::mem_limit_bytes()
            .map(|m| (m / 32).clamp(4 << 20, MAX_INFLIGHT_BATCH_BYTES))
            .unwrap_or(MAX_INFLIGHT_BATCH_BYTES)
    };

    let (tx_raw, rx) = mpsc::channel::<Result<ArrowBatch>>(pipes * 2 + 4);
    let tx = BatchTx::new(tx_raw, Some(gate_bytes));
    let gate = tx.gate();
    let max_recycle_batches: usize = if tight_mem {
        3
    } else if held_join {
        pipes + 1
    } else if low_mem {
        pipes + 2
    } else {
        (pipes + 4).min(12)
    };
    let recycle_pool: Arc<std::sync::Mutex<Vec<ArrowBatch>>> =
        Arc::new(std::sync::Mutex::new(Vec::with_capacity(max_recycle_batches)));
    let recycle_bg = Arc::clone(&recycle_pool);
    let completed = Arc::new(AtomicBool::new(false));
    let completed_bg = Arc::clone(&completed);

    let gates = opts.gates.clone();
    let slow_start = opts.slow_start_first_file;
    let supervisor = tokio::spawn(async move {
        let run_res: Result<()> = async {
            if cached_plan.metadata.current_snapshot().is_none() {
                return Ok(());
            }
            let storage = cached_plan.storage.clone();
            let bucket = &cached_plan.bucket;

            let gate_fids: Vec<(i32, Arc<KeyGate>)> = gates
                .iter()
                .filter_map(|g| {
                    projected_specs
                        .get(g.col)
                        .filter(|s| {
                            matches!(s.kind, ArrowKind::Int16 | ArrowKind::Int32 | ArrowKind::Int64)
                        })
                        .map(|s| (s.field_id, Arc::clone(g)))
                })
                .collect();

            let mut data_files = Vec::new();
            for (seq, df) in &cached_plan.data_entries {
                if let Some((fid, lo, hi)) = key_range_fid {
                    if !data_file_matches_key_range(df, fid, lo, hi) {
                        continue;
                    }
                }
                if !gate_fids
                    .iter()
                    .all(|(fid, g)| data_file_matches_gate(df, *fid, g))
                {
                    continue;
                }
                let uri = df.file_path().to_string();
                let key = object_key_for_uri(bucket, &uri)?;
                data_files.push(PlannedDataFile {
                    uri,
                    key,
                    file_size: df.file_size_in_bytes(),
                    seq: *seq,
                });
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
                load_equality_deletes(
                    &storage,
                    &cached_plan.eq_delete_files,
                    &all_specs_by_id,
                    min_data_seq,
                )
                .await?,
            );
            let pos_deletes = Arc::new(
                load_position_deletes(
                    &storage,
                    &cached_plan.pos_delete_files,
                    &surviving_uris,
                    min_data_seq,
                )
                .await?,
            );

            let projected_specs = Arc::new(projected_specs);
            let all_specs_by_id = Arc::new(all_specs_by_id);
            let gates = Arc::new(gates);
            let raw_sem = Arc::new(Semaphore::new(raw_budget));

            // Slow-start on file 0 ONLY for plain unaggregated/unordered `LIMIT N` preview
            // queries (`slow_start = true`, e.g. B1). Joins, aggregations, and top-K scans launch
            // all `pipes` files immediately at `t = 0`, eliminating 20+ solo-file stalls!
            let mut file_iter = data_files.into_iter();
            if slow_start {
                if let Some(first_df) = file_iter.next() {
                    stream_one_data_file(
                        first_df,
                        storage.clone(),
                        tx.clone(),
                        Arc::clone(&projected_specs),
                        Arc::clone(&all_specs_by_id),
                        Arc::clone(&eq_indices),
                        Arc::clone(&pos_deletes),
                        Arc::clone(&gates),
                        key_range_fid,
                        Arc::clone(&raw_sem),
                        raw_budget,
                        rg_prefetch,
                        slow_start,
                        Arc::clone(&recycle_bg),
                    )
                    .await?;
                }
                if tx.is_closed() {
                    return Ok(());
                }
            }

            let results: Vec<Result<()>> = stream::iter(file_iter)
                .map(|df| {
                    let st = storage.clone();
                    let tx_f = tx.clone();
                    async move {
                        if tx_f.is_closed() {
                            return Ok(None);
                        }
                        let footer = fetch_parquet_footer(&st, &df.key, &df.uri, df.file_size).await?;
                        Ok::<Option<(PlannedDataFile, (Arc<ParquetMetaData>, u64, Bytes))>, Error>(Some((df, footer)))
                    }
                })
                .buffered(pipes + 2)
                .map(|item| {
                    let st = storage.clone();
                    let tx_f = tx.clone();
                    let proj_f = Arc::clone(&projected_specs);
                    let specs_f = Arc::clone(&all_specs_by_id);
                    let eq_f = Arc::clone(&eq_indices);
                    let pd_f = Arc::clone(&pos_deletes);
                    let gs_f = Arc::clone(&gates);
                    let sem_f = Arc::clone(&raw_sem);
                    let rec_f = Arc::clone(&recycle_bg);
                    async move {
                        let Some((df, footer)) = item? else {
                            return Ok(());
                        };
                        stream_one_data_file_with_footer(
                            df,
                            footer,
                            st,
                            tx_f,
                            proj_f,
                            specs_f,
                            eq_f,
                            pd_f,
                            gs_f,
                            key_range_fid,
                            sem_f,
                            raw_budget,
                            rg_prefetch,
                            slow_start,
                            rec_f,
                        )
                        .await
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

        if low_mem {
            trim_range_buf_pool(if tight_mem { 2 } else { 8 });
            trim_decomp_buf_pool(if tight_mem { 2 } else { 8 });
        }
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
        .with_recycle(recycle_pool, max_recycle_batches)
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

    #[test]
    fn key_gate_any_in_range_exact_word_boundaries() {
        let mut g = KeyGate::new(0, 100, 1000).unwrap();
        g.set(163); // word 0 bit 63
        g.set(164); // word 1 bit 0
        g.set(500); // word 6
        assert!(!g.any_in_range(0, 99));
        assert!(!g.any_in_range(100, 162));
        assert!(g.any_in_range(100, 163));
        assert!(g.any_in_range(163, 163));
        assert!(g.any_in_range(164, 164));
        assert!(!g.any_in_range(165, 499));
        assert!(g.any_in_range(165, 500));
        assert!(g.any_in_range(500, 500));
        assert!(!g.any_in_range(501, 2000));
        assert!(!g.any_in_range(600, 500));
    }

    #[test]
    fn fast_page_col_reader_parity_plain_and_dict_nulls_and_sparse_kept() {
        // Build multi-page Parquet with both PLAIN and RLE_DICTIONARY columns, with and without NULLs,
        // INT32->INT64 widening, INT64 Decimal(12,2)->Decimal(18,4) rescaling, and FLBA(8) Decimal.
        let nrows = 5000usize;
        let fields: Vec<Arc<PqType>> = vec![
            Arc::new(
                PqType::primitive_type_builder("c_i64_plain", PhysicalType::INT64)
                    .with_id(Some(1))
                    .with_repetition(parquet::basic::Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            ),
            Arc::new(
                PqType::primitive_type_builder("c_dec_dict", PhysicalType::INT64)
                    .with_id(Some(2))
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
                PqType::primitive_type_builder("c_dec_nulls", PhysicalType::FIXED_LEN_BYTE_ARRAY)
                    .with_id(Some(3))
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
                PqType::primitive_type_builder("c_i32_widen", PhysicalType::INT32)
                    .with_id(Some(4))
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
                .set_compression(Compression::ZSTD(Default::default()))
                .set_data_page_size_limit(4096) // force multiple pages per row group!
                .set_column_dictionary_enabled("c_i64_plain".into(), false)
                .set_column_dictionary_enabled("c_dec_dict".into(), true)
                .set_column_dictionary_enabled("c_dec_nulls".into(), true)
                .set_column_dictionary_enabled("c_i32_widen".into(), true)
                .build(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let vals: Vec<i64> = (1..=nrows as i64).collect();
            let defs = vec![1i16; nrows];
            cw.typed::<parquet::data_type::Int64Type>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let vals: Vec<i64> = (0..nrows as i64).map(|i| ((i % 250) + 1) * 100).collect();
            let defs = vec![1i16; nrows];
            cw.typed::<parquet::data_type::Int64Type>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows as i64 {
                if i % 3 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    let v = ((i % 50) - 25) * 100; // includes negative decimals!
                    vals.push(FixedLenByteArray::from(v.to_be_bytes().to_vec()));
                }
            }
            cw.typed::<parquet::data_type::FixedLenByteArrayType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows as i32 {
                if i % 5 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    vals.push(i % 17);
                }
            }
            cw.typed::<parquet::data_type::Int32Type>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();

        let bytes = Bytes::from(buf);
        let file_size = bytes.len() as u64;
        let flen = u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap())
            as usize;
        let md = ParquetMetaDataReader::decode_metadata(
            &bytes[bytes.len() - 8 - flen..bytes.len() - 8],
        )
        .unwrap();
        let rg_md = md.row_group(0);
        let descr = md.file_metadata().schema_descr();
        let sparse = Arc::new(SparseChunkReader::new(file_size, vec![(0, bytes)]));

        let specs = vec![
            ColSpec { field_id: 1, name: "c_i64_plain".into(), kind: ArrowKind::Int64, is_uuid: false },
            ColSpec { field_id: 2, name: "c_dec_dict".into(), kind: ArrowKind::Decimal { p: 18, s: 4 }, is_uuid: false },
            ColSpec { field_id: 3, name: "c_dec_nulls".into(), kind: ArrowKind::Decimal { p: 12, s: 2 }, is_uuid: false },
            ColSpec { field_id: 4, name: "c_i32_widen".into(), kind: ArrowKind::Int64, is_uuid: false },
        ];

        // 1. Full read parity: FastPageColReader vs generic parquet-rs ColumnReader
        for (ci, spec) in specs.iter().enumerate() {
            let mut fast = IceColReader::open(&sparse, rg_md, nrows, descr.column(ci), ci, spec).unwrap();
            assert!(matches!(fast, IceColReader::Fast(_)), "col {ci} must use FastPageColReader");
            let pr_ref = SerializedPageReader::new(Arc::clone(&sparse), rg_md.column(ci), nrows, None).unwrap();
            let mut generic = get_column_reader(descr.column(ci), Box::new(pr_ref));

            let mut done = 0usize;
            while done < nrows {
                let take = (nrows - done).min(777); // awkward chunk size crossing page boundaries!
                let got = fast.read_batch(take, None).unwrap();
                let exp = read_parquet_col_batch(&mut generic, &descr.column(ci), spec, take).unwrap();
                assert_eq!(format!("{got:?}"), format!("{exp:?}"), "col {ci} mismatch at row {done}");
                done += take;
            }
        }

        // 2. Sparse late-materialization (`kept` 10% + skip 100%) parity
        for (ci, spec) in specs.iter().enumerate() {
            let mut fast = IceColReader::open(&sparse, rg_md, nrows, descr.column(ci), ci, spec).unwrap();
            let pr_ref = SerializedPageReader::new(Arc::clone(&sparse), rg_md.column(ci), nrows, None).unwrap();
            let mut generic = get_column_reader(descr.column(ci), Box::new(pr_ref));

            // First batch: skip 1000 rows completely
            fast.skip(1000).unwrap();
            let _ = read_parquet_col_batch(&mut generic, &descr.column(ci), spec, 1000).unwrap();

            // Remaining 4000 rows: keep every 10th row
            let kept: Vec<usize> = (0..4000).filter(|r| r % 10 == 0).collect();
            let got = fast.read_batch(4000, Some(&kept)).unwrap();
            let full = read_parquet_col_batch(&mut generic, &descr.column(ci), spec, 4000).unwrap();
            let exp = take_rows_col(&full, &kept);
            assert_eq!(format!("{got:?}"), format!("{exp:?}"), "col {ci} sparse kept mismatch");
        }
    }
    #[test]
    fn fast_page_col_reader_utf8_bin_bool_parity() {
        use parquet::schema::parser::parse_message_type;

        let schema = Arc::new(
            parse_message_type(
                "message r2_schema {
                    OPTIONAL BYTE_ARRAY c_utf8_dict (STRING);
                    OPTIONAL BYTE_ARRAY c_utf8_plain (STRING);
                    OPTIONAL BYTE_ARRAY c_bin;
                    OPTIONAL BOOLEAN c_bool_plain;
                }",
            )
            .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_data_page_size_limit(256)
                .set_compression(Compression::ZSTD(Default::default()))
                .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("c_utf8_dict"), true)
                .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("c_utf8_plain"), false)
                .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("c_bin"), false)
                .build(),
        );

        let nrows = 3500usize;
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        // 0: c_utf8_dict (4 distinct values + NULLs every 7th row)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let vocab = ["paid", "refunded", "pending", "shipped"];
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows {
                if i % 7 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    vals.push(ByteArray::from(vocab[i % 4]));
                }
            }
            cw.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        // 1: c_utf8_plain (unique JSON-like strings + NULLs every 11th row)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows {
                if i % 11 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    let st = format!("{{\"k\":{i},\"s\":\"row_{i}\"}}");
                    vals.push(ByteArray::from(st.as_str()));
                }
            }
            cw.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        // 2: c_bin (raw bytes + empty + NULLs)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows {
                if i % 9 == 0 {
                    defs.push(0i16);
                } else if i % 5 == 0 {
                    defs.push(1i16);
                    vals.push(ByteArray::from(Vec::<u8>::new()));
                } else {
                    defs.push(1i16);
                    vals.push(ByteArray::from(vec![(i & 0xFF) as u8, ((i >> 3) & 0xFF) as u8, 0xAB]));
                }
            }
            cw.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        // 3: c_bool_plain (mixed true/false + NULLs every 13th row)
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows {
                if i % 13 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    vals.push((i % 3) == 0);
                }
            }
            cw.typed::<parquet::data_type::BoolType>()
                .write_batch(&vals, Some(&defs), None)
                .unwrap();
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();

        let bytes = Bytes::from(buf);
        let file_size = bytes.len() as u64;
        let flen = u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as usize;
        let md = ParquetMetaDataReader::decode_metadata(&bytes[bytes.len() - 8 - flen..bytes.len() - 8]).unwrap();
        let rg_md = md.row_group(0);
        let descr = md.file_metadata().schema_descr();
        let sparse = Arc::new(SparseChunkReader::new(file_size, vec![(0, bytes)]));

        let specs = vec![
            ColSpec { field_id: 1, name: "c_utf8_dict".into(), kind: ArrowKind::Utf8, is_uuid: false },
            ColSpec { field_id: 2, name: "c_utf8_plain".into(), kind: ArrowKind::Utf8, is_uuid: false },
            ColSpec { field_id: 3, name: "c_bin".into(), kind: ArrowKind::Binary, is_uuid: false },
            ColSpec { field_id: 4, name: "c_bool_plain".into(), kind: ArrowKind::Bool, is_uuid: false },
        ];

        for (ci, spec) in specs.iter().enumerate() {
            let mut fast = IceColReader::open(&sparse, rg_md, nrows, descr.column(ci), ci, spec).unwrap();
            assert!(matches!(fast, IceColReader::Fast(_)), "col {ci} ({}) must use FastPageColReader", spec.name);
            let pr_ref = SerializedPageReader::new(Arc::clone(&sparse), rg_md.column(ci), nrows, None).unwrap();
            let mut generic = get_column_reader(descr.column(ci), Box::new(pr_ref));
            let mut done = 0usize;
            while done < nrows {
                let take = (nrows - done).min(613);
                let got = fast.read_batch(take, None).unwrap();
                let exp = read_parquet_col_batch(&mut generic, &descr.column(ci), spec, take).unwrap();
                assert_eq!(format!("{got:?}"), format!("{exp:?}"), "col {ci} full mismatch at {done}");
                done += take;
            }

            // Skip + sparse kept gather parity
            let mut fast2 = IceColReader::open(&sparse, rg_md, nrows, descr.column(ci), ci, spec).unwrap();
            let pr_ref2 = SerializedPageReader::new(Arc::clone(&sparse), rg_md.column(ci), nrows, None).unwrap();
            let mut generic2 = get_column_reader(descr.column(ci), Box::new(pr_ref2));
            fast2.skip(700).unwrap();
            let _ = read_parquet_col_batch(&mut generic2, &descr.column(ci), spec, 700).unwrap();
            let rem = nrows - 700;
            let kept: Vec<usize> = (0..rem).filter(|r| r % 10 == 3).collect();
            let got = fast2.read_batch(rem, Some(&kept)).unwrap();
            let full = read_parquet_col_batch(&mut generic2, &descr.column(ci), spec, rem).unwrap();
            let exp = take_rows_col(&full, &kept);
            assert_eq!(format!("{got:?}"), format!("{exp:?}"), "col {ci} sparse mismatch");
        }
    }

    #[test]
    fn fast_page_col_reader_fused_gated_i64_parity() {
        use parquet::schema::parser::parse_message_type;

        let schema = Arc::new(
            parse_message_type(
                "message gated_i64_schema {
                    REQUIRED INT64 id_plain;
                    OPTIONAL INT64 id_dict_nulls;
                }",
            )
            .unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_data_page_size_limit(256)
                .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("id_plain"), false)
                .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("id_dict_nulls"), true)
                .build(),
        );
        let nrows = 3000usize;
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let vals: Vec<i64> = (1..=nrows as i64).collect();
            cw.typed::<parquet::data_type::Int64Type>().write_batch(&vals, None, None).unwrap();
            cw.close().unwrap();
        }
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let mut vals = Vec::new();
            let mut defs = Vec::with_capacity(nrows);
            for i in 0..nrows as i64 {
                if i % 6 == 0 {
                    defs.push(0i16);
                } else {
                    defs.push(1i16);
                    vals.push((i % 200) + 1);
                }
            }
            cw.typed::<parquet::data_type::Int64Type>().write_batch(&vals, Some(&defs), None).unwrap();
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();

        let bytes = Bytes::from(buf);
        let file_size = bytes.len() as u64;
        let flen = u32::from_le_bytes(bytes[bytes.len() - 8..bytes.len() - 4].try_into().unwrap()) as usize;
        let md = ParquetMetaDataReader::decode_metadata(&bytes[bytes.len() - 8 - flen..bytes.len() - 8]).unwrap();
        let rg_md = md.row_group(0);
        let descr = md.file_metadata().schema_descr();
        let sparse = Arc::new(SparseChunkReader::new(file_size, vec![(0, bytes)]));

        let mut gate = KeyGate::new(0, 1, 3000).unwrap();
        for k in (1..=3000i64).step_by(10) {
            gate.set(k);
        }

        for (ci, name) in [(0usize, "id_plain"), (1usize, "id_dict_nulls")] {
            let spec = ColSpec { field_id: (ci + 1) as i32, name: name.into(), kind: ArrowKind::Int64, is_uuid: false };
            let pr1 = SerializedPageReader::new(Arc::clone(&sparse), rg_md.column(ci), nrows, None).unwrap();
            let mut fast_gated = FastPageColReader::try_new(&descr.column(ci), rg_md.column(ci), &spec, PageSource::Generic(Box::new(pr1))).ok().unwrap();
            let pr2 = SerializedPageReader::new(Arc::clone(&sparse), rg_md.column(ci), nrows, None).unwrap();
            let mut fast_ref = FastPageColReader::try_new(&descr.column(ci), rg_md.column(ci), &spec, PageSource::Generic(Box::new(pr2))).ok().unwrap();

            let mut done = 0usize;
            while done < nrows {
                let take = (nrows - done).min(719);
                let mut got_kept = Vec::new();
                let got_col = fast_gated.read_batch_gated_i64(take, &gate, &mut got_kept).unwrap();
                let full = fast_ref.read_batch(take, None).unwrap();
                let mut exp_kept = Vec::new();
                for r in 0..take {
                    if let Some(v) = col_i64_at(&full, r) {
                        if gate.has(v) {
                            exp_kept.push(r);
                        }
                    }
                }
                let exp_col = take_rows_col(&full, &exp_kept);
                assert_eq!(got_kept, exp_kept, "col {name} kept mismatch at {done}");
                assert_eq!(format!("{got_col:?}"), format!("{exp_col:?}"), "col {name} col mismatch at {done}");
                done += take;
            }
        }
    }

    #[test]
    fn ice_read_sql_4way_compact_star_and_plan_cache_parity() {
        use parquet::schema::parser::parse_message_type;

        fn build_orders_4way_parquet(ids: &[i64], u_mod: i64, p_mod: i64) -> Vec<u8> {
            let schema = Arc::new(
                parse_message_type(
                    "message orders4 {
                        REQUIRED INT64 id = 1;
                        REQUIRED INT64 user_id = 2;
                        REQUIRED INT64 product_id = 3;
                        REQUIRED INT64 amount = 4;
                    }",
                )
                .unwrap(),
            );
            let props = Arc::new(WriterProperties::builder().build());
            let mut buf = Vec::new();
            let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let uids: Vec<i64> = ids.iter().map(|&i| (i % u_mod) + 1).collect();
            let pids: Vec<i64> = ids.iter().map(|&i| (i % p_mod) + 1).collect();
            let amts: Vec<i64> = ids.iter().map(|&i| i * 3).collect();
            for col_vals in [ids, &uids[..], &pids[..], &amts[..]] {
                let mut cw = rg.next_column().unwrap().unwrap();
                cw.typed::<parquet::data_type::Int64Type>().write_batch(col_vals, None, None).unwrap();
                cw.close().unwrap();
            }
            rg.close().unwrap();
            writer.close().unwrap();
            buf
        }

        fn build_dim_str_parquet(ids: &[i64], prefix: &str, card: usize) -> Vec<u8> {
            let schema = Arc::new(
                parse_message_type(
                    "message dim_str {
                        REQUIRED INT64 id = 1;
                        REQUIRED BYTE_ARRAY label (STRING) = 2;
                    }",
                )
                .unwrap(),
            );
            let props = Arc::new(WriterProperties::builder().build());
            let mut buf = Vec::new();
            let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            {
                let mut cw = rg.next_column().unwrap().unwrap();
                cw.typed::<parquet::data_type::Int64Type>().write_batch(ids, None, None).unwrap();
                cw.close().unwrap();
            }
            {
                let mut cw = rg.next_column().unwrap().unwrap();
                let vals: Vec<ByteArray> = ids
                    .iter()
                    .map(|&i| ByteArray::from(format!("{prefix}_{}", (i as usize) % card).as_str()))
                    .collect();
                cw.typed::<parquet::data_type::ByteArrayType>().write_batch(&vals, None, None).unwrap();
                cw.close().unwrap();
            }
            rg.close().unwrap();
            writer.close().unwrap();
            buf
        }

        async fn build_mock_custom_table(
            bucket: &str,
            table: &str,
            fields: Vec<iceberg::spec::NestedFieldRef>,
            parts: &[(String, i64, i64, Vec<u8>)],
        ) -> (String, Vec<(String, Vec<u8>)>) {
            use iceberg::io::FileIO;
            use iceberg::spec::{ManifestListWriter, ManifestWriterBuilder, PartitionSpec, Schema};
            let schema = Arc::new(
                Schema::builder()
                    .with_schema_id(0)
                    .with_fields(fields)
                    .build()
                    .unwrap(),
            );
            let pspec = PartitionSpec::builder(schema.clone())
                .with_spec_id(0)
                .build()
                .unwrap();
            let mem_io = FileIO::new_with_memory();
            let mf_mem = format!("memory:/{table}-mf.avro");
            let mf_out = mem_io.new_output(&mf_mem).unwrap();
            let mut mw = ManifestWriterBuilder::new(mf_out, Some(1), schema.clone(), pspec)
                .build_v2_data();
            let mut objs = Vec::new();
            let mut total_rows = 0u64;
            for (fname, lo, hi, pq_bytes) in parts {
                let key = format!("{table}/data/{fname}");
                let uri = format!("s3://{bucket}/{key}");
                let nrows = (hi - lo + 1) as u64;
                total_rows += nrows;
                let mut b = DataFileBuilder::default();
                b.content(DataContentType::Data)
                    .file_path(uri)
                    .file_format(DataFileFormat::Parquet)
                    .file_size_in_bytes(pq_bytes.len() as u64)
                    .record_count(nrows)
                    .partition(Struct::empty())
                    .lower_bounds(HashMap::from([(1, Datum::long(*lo))]))
                    .upper_bounds(HashMap::from([(1, Datum::long(*hi))]));
                mw.add_file(b.build().unwrap(), 1).unwrap();
                objs.push((key, pq_bytes.clone()));
            }
            let mut mf = mw.write_manifest_file().await.unwrap();
            let mf_key = format!("{table}/metadata/mf-1.avro");
            mf.manifest_path = format!("s3://{bucket}/{mf_key}");
            mf.sequence_number = 1;
            mf.min_sequence_number = 1;
            let mf_bytes = mem_io.new_input(&mf_mem).unwrap().read().await.unwrap().to_vec();
            objs.push((mf_key, mf_bytes));

            let ml_mem = format!("memory:/{table}-ml.avro");
            let ml_out = mem_io.new_output(&ml_mem).unwrap().writer().await.unwrap();
            let mut mlw = ManifestListWriter::v2(ml_out, 1, None, 1);
            mlw.add_manifests(vec![mf].into_iter()).unwrap();
            mlw.close().await.unwrap();
            let ml_bytes = mem_io.new_input(&ml_mem).unwrap().read().await.unwrap().to_vec();
            let ml_key = format!("{table}/metadata/ml-1.avro");
            let ml_uri = format!("s3://{bucket}/{ml_key}");
            objs.push((ml_key, ml_bytes));

            let meta_json = serde_json::json!({
                "metadata": {
                    "format-version": 2,
                    "table-uuid": format!("00000000-0000-0000-0000-{:012}", table.len()),
                    "location": format!("s3://{bucket}/{table}"),
                    "last-sequence-number": 1,
                    "last-updated-ms": 1700000000000i64,
                    "last-column-id": 4,
                    "current-schema-id": 0,
                    "schemas": [serde_json::to_value(schema.as_ref()).unwrap()],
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
                        "summary": {"operation": "append", "total-records": total_rows.to_string()},
                        "schema-id": 0
                    }],
                    "snapshot-log": [{"timestamp-ms": 1700000000000i64, "snapshot-id": 1}]
                }
            })
            .to_string();
            (meta_json, objs)
        }

        run_big_stack(|| async {
            let mut parts_o1 = Vec::new();
            let mut parts_o2 = Vec::new();
            for chunk in 0..3i64 {
                let lo = chunk * 1000 + 1;
                let hi = (chunk + 1) * 1000;
                let ids1: Vec<i64> = (lo..=hi).collect();
                // o2 has every 5th key (20% density -> triggers KeyGate + sparse gather!)
                let ids2: Vec<i64> = (lo..=hi).filter(|x| x % 5 == 0).collect();
                parts_o1.push((format!("o1_{chunk}.parquet"), lo, hi, build_orders_4way_parquet(&ids1, 100, 20)));
                parts_o2.push((format!("o2_{chunk}.parquet"), *ids2.first().unwrap(), *ids2.last().unwrap(), build_dim_str_parquet(&ids2, "st", 4)));
            }
            let u_ids: Vec<i64> = (1..=100i64).collect();
            let p_ids: Vec<i64> = (1..=20i64).collect();
            let parts_u = vec![("u.parquet".into(), 1, 100, build_dim_str_parquet(&u_ids, "tier", 4))];
            let parts_p = vec![("p.parquet".into(), 1, 20, build_dim_str_parquet(&p_ids, "cat", 5))];

            let f_o1 = vec![
                Arc::new(NestedField::required(1, "id", IceType::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::required(2, "user_id", IceType::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::required(3, "product_id", IceType::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::required(4, "amount", IceType::Primitive(PrimitiveType::Long))),
            ];
            let f_dim = vec![
                Arc::new(NestedField::required(1, "id", IceType::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::required(2, "label", IceType::Primitive(PrimitiveType::String))),
            ];

            let (m_o1, obj_o1) = build_mock_custom_table("bkt", "orders_1", f_o1, &parts_o1).await;
            let (m_o2, obj_o2) = build_mock_custom_table("bkt", "orders_2", f_dim.clone(), &parts_o2).await;
            let (m_u, obj_u) = build_mock_custom_table("bkt", "dim_u", f_dim.clone(), &parts_u).await;
            let (m_p, obj_p) = build_mock_custom_table("bkt", "dim_p", f_dim, &parts_p).await;

            let mut all_objs: HashMap<String, Vec<u8>> = HashMap::new();
            for objs in [obj_o1, obj_o2, obj_u, obj_p] {
                all_objs.extend(objs);
            }
            let (url, gets) = start_mock_iceberg_env(
                HashMap::from([
                    ("orders_1".into(), m_o1),
                    ("orders_2".into(), m_o2),
                    ("dim_u".into(), m_u),
                    ("dim_p".into(), m_p),
                ]),
                all_objs,
            )
            .await;

            let sources = HashMap::from([("ice".to_string(), url)]);
            let sql = "SELECT u.label AS tier, p.label AS cat, o2.label AS status, COUNT(*) AS n, SUM(o1.amount) AS s \
                       FROM ice.orders_1 o1 \
                       JOIN ice.orders_2 o2 ON o1.id = o2.id \
                       JOIN ice.dim_u u ON o1.user_id = u.id \
                       JOIN ice.dim_p p ON o1.product_id = p.id \
                       GROUP BY u.label, p.label, o2.label \
                       ORDER BY s DESC";

            // Multi-pass under tight 4 KiB budget -> exercises Direct8/multi-pass + KeyGate + Compact Star-Join + PLAN_CACHE!
            let res = crate::sql::TEST_BUILD_BYTES
                .scope(4096, Box::pin(crate::sql::run(sql, &sources)))
                .await
                .unwrap();

            // Exact ground truth computed directly in Rust
            let mut exp_n = 0i64;
            let mut exp_s = 0i64;
            let mut exp_groups: HashMap<(String, String, String), (i64, i64)> = HashMap::new();
            for id in 1..=3000i64 {
                if id % 5 != 0 {
                    continue;
                }
                let uid = (id % 100) + 1;
                let pid = (id % 20) + 1;
                let key = (
                    format!("tier_{}", (uid as usize) % 4),
                    format!("cat_{}", (pid as usize) % 5),
                    format!("st_{}", (id as usize) % 4),
                );
                let e = exp_groups.entry(key).or_insert((0, 0));
                e.0 += 1;
                e.1 += id * 3;
                exp_n += 1;
                exp_s += id * 3;
            }

            assert_eq!(res.batch.rows, exp_groups.len());
            let mut got_n = 0i64;
            let mut got_s = 0i64;
            for r in 0..res.batch.rows {
                let tier = match &res.batch.cols[0] {
                    FinishedCol::Utf8 { offsets, data, .. } => {
                        std::str::from_utf8(&data[offsets[r] as usize..offsets[r + 1] as usize]).unwrap().to_string()
                    }
                    _ => panic!("expected utf8"),
                };
                let cat = match &res.batch.cols[1] {
                    FinishedCol::Utf8 { offsets, data, .. } => {
                        std::str::from_utf8(&data[offsets[r] as usize..offsets[r + 1] as usize]).unwrap().to_string()
                    }
                    _ => panic!("expected utf8"),
                };
                let st = match &res.batch.cols[2] {
                    FinishedCol::Utf8 { offsets, data, .. } => {
                        std::str::from_utf8(&data[offsets[r] as usize..offsets[r + 1] as usize]).unwrap().to_string()
                    }
                    _ => panic!("expected utf8"),
                };
                let n = col_i64_at(&res.batch.cols[3], r).unwrap();
                let s = col_i64_at(&res.batch.cols[4], r).unwrap();
                assert_eq!(exp_groups.get(&(tier, cat, st)), Some(&(n, s)));
                got_n += n;
                got_s += s;
            }
            assert_eq!(got_n, exp_n);
            assert_eq!(got_s, exp_s);

            // Verify PLAN_CACHE fetched each table's manifest Avro file AT MOST ONCE across all passes!
            let recorded = gets.lock().unwrap();
            let o1_mf_gets = recorded.iter().filter(|p| p.contains("orders_1/metadata/mf-1.avro")).count();
            let o2_mf_gets = recorded.iter().filter(|p| p.contains("orders_2/metadata/mf-1.avro")).count();
            assert_eq!(o1_mf_gets, 1, "orders_1 manifest must be fetched once across multi-pass join, got {o1_mf_gets}");
            assert_eq!(o2_mf_gets, 1, "orders_2 manifest must be fetched once across multi-pass join, got {o2_mf_gets}");
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rg_prefetcher_full_budget_rgs_never_deadlock() {
        // Reproduces B1_1B_Preview_15col: each 15-col RG needs >= raw_budget (100% of raw_sem)
        // with rg_prefetch = 3. Run 10 rounds to catch Tokio LIFO-slot semaphore order inversion.
        for round in 0..10 {
            let raw_budget = 10usize;
            let sem = Arc::new(Semaphore::new(raw_budget));
            let items: Vec<(usize, u64)> = (0..6).map(|i| (i, 12u64)).collect();
            let mut s = spawn_rg_prefetcher(
                items,
                3,
                Arc::clone(&sem),
                raw_budget,
                true,
                || false,
                |idx| async move {
                    tokio::task::yield_now().await;
                    Ok(idx)
                },
            );
            let res = tokio::time::timeout(std::time::Duration::from_millis(800), async {
                let mut got = Vec::new();
                while let Some(item) = s.next().await {
                    let Some((idx, _permit)) = item.unwrap() else {
                        break;
                    };
                    got.push(idx);
                }
                got
            })
            .await;
            let got = res.unwrap_or_else(|_| panic!("round {round}: rg_prefetcher deadlocked when RG permits == raw_budget!"));
            assert_eq!(got, vec![0, 1, 2, 3, 4, 5], "round {round}: must preserve RG order");
            assert_eq!(sem.available_permits(), raw_budget, "round {round}: all permits must be returned");
        }
    }

    #[test]
    fn snap_pass_ranges_packs_disjoint_manifest_clusters_without_straddling() {
        // 50 disjoint 20M-key snapshot clusters (matching orders_1b layout: 1..1B).
        let intervals: Vec<(i64, i64)> = (0..50)
            .map(|b| (b * 20_000_000 + 1, (b + 1) * 20_000_000))
            .collect();
        // Direct16 target ~41.9M keys -> must pack exactly 2 x 20M = 40M per pass (25 passes, 0 straddling!).
        let p25 = pack_intervals_into_passes(&intervals, 10, 999_999_991, 41_943_040)
            .expect("must return manifest-snapped pass ranges");
        assert_eq!(p25.len(), 25, "expected 25 non-straddling 40M passes, got {}", p25.len());
        assert_eq!(p25[0].0, 10);
        assert_eq!(p25.last().unwrap().1, 999_999_991);
        for w in p25.windows(2) {
            assert_eq!(w[0].1 + 1, w[1].0, "passes must be contiguous");
        }
        // Verify ZERO manifest clusters straddle two passes (every cluster overlaps exactly 1 pass).
        for &(lo, hi) in &intervals {
            let overlaps = p25.iter().filter(|&&(px, py)| px <= hi && py >= lo).count();
            assert_eq!(overlaps, 1, "cluster [{lo}..{hi}] straddled {overlaps} passes!");
        }
        // Direct4 target ~100.6M keys -> must pack exactly 5 x 20M = 100M per pass (10 passes, 0 straddling!).
        let p10 = pack_intervals_into_passes(&intervals, 10, 999_999_991, 100_663_296)
            .expect("must return 10 manifest-snapped passes");
        assert_eq!(p10.len(), 10);
        for &(lo, hi) in &intervals {
            let overlaps = p10.iter().filter(|&&(px, py)| px <= hi && py >= lo).count();
            assert_eq!(overlaps, 1, "cluster [{lo}..{hi}] straddled {overlaps} passes!");
        }
    }

    #[test]
    fn slice_page_cursor_snappy_v1_v2_and_zero_decompress_skip_match_oracle() {
        use parquet::basic::Compression;
        use parquet::column::writer::ColumnWriter;
        use parquet::file::properties::{WriterProperties, WriterVersion};
        use parquet::file::reader::FileReader;
        use parquet::file::serialized_reader::SerializedFileReader;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        let schema = Arc::new(
            parse_message_type("message m { REQUIRED INT64 k; OPTIONAL INT64 v; }").unwrap(),
        );
        for (ver, comp) in [
            (WriterVersion::PARQUET_1_0, Compression::SNAPPY),
            (WriterVersion::PARQUET_2_0, Compression::SNAPPY),
            (WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED),
        ] {
            let props = Arc::new(
                WriterProperties::builder()
                    .set_writer_version(ver)
                    .set_compression(comp)
                    .set_encoding(Encoding::PLAIN)
                    .set_dictionary_enabled(false)
                    .set_data_page_size_limit(2048) // force multiple data pages per RG!
                    .build(),
            );
            let mut buf = Vec::new();
            let mut w = SerializedFileWriter::new(&mut buf, Arc::clone(&schema), props).unwrap();
            let mut rgw = w.next_row_group().unwrap();
            let n = 4000usize;
            let ks: Vec<i64> = (1..=n as i64).collect();
            let vs: Vec<i64> = (1..=n as i64).map(|x| x * 7).collect();
            let defs: Vec<i16> = (0..n).map(|i| if i % 5 == 0 { 0 } else { 1 }).collect();
            let vs_non_null: Vec<i64> = vs
                .iter()
                .enumerate()
                .filter(|(i, _)| i % 5 != 0)
                .map(|(_, &x)| x)
                .collect();
            {
                let mut cw = rgw.next_column().unwrap().unwrap();
                if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw.untyped() {
                    iw.write_batch(&ks, None, None).unwrap();
                }
                cw.close().unwrap();
            }
            {
                let mut cw = rgw.next_column().unwrap().unwrap();
                if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw.untyped() {
                    iw.write_batch(&vs_non_null, Some(&defs), None).unwrap();
                }
                cw.close().unwrap();
            }
            rgw.close().unwrap();
            w.close().unwrap();

            let file_bytes = Bytes::from(buf);
            let reader = SerializedFileReader::new(file_bytes.clone()).unwrap();
            let md = reader.metadata();
            let rg = md.row_group(0);
            let descr = md.file_metadata().schema_descr();
            let sparse = Arc::new(SparseChunkReader::new(
                file_bytes.len() as u64,
                vec![(0, file_bytes.clone())],
            ));

            // 1. Verify full read of nullable column `v` via SlicePageCursor matches oracle!
            let spec_v = ColSpec {
                field_id: 2,
                name: "v".into(),
                kind: ArrowKind::Int64,
                is_uuid: false,
            };
            let (cs, cl) = rg.column(1).byte_range();
            let chunk = sparse.find_slice(cs, Some(cl as usize)).unwrap();
            let cursor = SlicePageCursor::try_new(chunk.clone(), comp).unwrap();
            let mut fast =
                FastPageColReader::try_new(&descr.column(1), rg.column(1), &spec_v, PageSource::Slice(cursor))
                    .ok()
                    .expect("FastPageColReader::Slice");
            let col = fast.read_batch(n, None).unwrap();
            let FinishedCol::I64 { validity, data } = col else {
                panic!("expected I64");
            };
            let bm = validity.expect("nullable col");
            for i in 0..n {
                let valid = ((bm[i >> 3] >> (i & 7)) & 1) == 1;
                assert_eq!(valid, i % 5 != 0, "ver={ver:?} comp={comp:?} i={i}");
                if valid {
                    assert_eq!(data[i], ((i + 1) as i64) * 7);
                }
            }

            // 2. Verify zero-decompress page skipping (`skip(2500)` skips multiple pages without decompressing!).
            let cursor2 = SlicePageCursor::try_new(chunk, comp).unwrap();
            let mut fast2 =
                FastPageColReader::try_new(&descr.column(1), rg.column(1), &spec_v, PageSource::Slice(cursor2))
                    .ok()
                    .expect("FastPageColReader::Slice skip");
            fast2.skip(2500).unwrap();
            if let PageSource::Slice(ref c) = fast2.pages {
                assert!(
                    c.pages_skipped >= 1,
                    "ver={ver:?} comp={comp:?}: expected zero-decompress page skip >= 1, got {}",
                    c.pages_skipped
                );
            }
            let tail = fast2.read_batch(n - 2500, None).unwrap();
            let FinishedCol::I64 { validity: v2, data: d2 } = tail else {
                panic!("expected I64 tail");
            };
            let bm2 = v2.expect("nullable tail");
            for j in 0..(n - 2500) {
                let orig = 2500 + j;
                let valid = ((bm2[j >> 3] >> (j & 7)) & 1) == 1;
                assert_eq!(valid, orig % 5 != 0);
                if valid {
                    assert_eq!(d2[j], ((orig + 1) as i64) * 7);
                }
            }
        }
    }

    #[test]
    fn rle_dict_10bit_batch_recycle_and_pre_decompress_skip_match_oracle() {
        use parquet::basic::Compression;
        use parquet::column::writer::ColumnWriter;
        use parquet::file::properties::{WriterProperties, WriterVersion};
        use parquet::file::reader::FileReader;
        use parquet::file::serialized_reader::SerializedFileReader;
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        // 1. Multi-page Snappy PLAIN INT64 column: sparse read_batch keeping only rows near
        // the end must skip leading Snappy pages WITHOUT decompressing them (`pages_skipped >= 2`).
        let schema1 = Arc::new(parse_message_type("message m { REQUIRED INT64 k; }").unwrap());
        let props1 = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(Compression::SNAPPY)
                .set_encoding(Encoding::PLAIN)
                .set_dictionary_enabled(false)
                .set_data_page_size_limit(2048)
                .build(),
        );
        let n1 = 4000usize;
        let vals1: Vec<i64> = (0..n1 as i64).map(|i| i * 11 + 3).collect();
        let mut buf1 = Vec::new();
        {
            let mut w = SerializedFileWriter::new(&mut buf1, Arc::clone(&schema1), props1).unwrap();
            let mut rgw = w.next_row_group().unwrap();
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw.untyped() {
                iw.write_batch(&vals1, None, None).unwrap();
            }
            cw.close().unwrap();
            rgw.close().unwrap();
            w.close().unwrap();
        }
        let fb1 = Bytes::from(buf1);
        let rd1 = SerializedFileReader::new(fb1.clone()).unwrap();
        let md1 = rd1.metadata();
        let rg1 = md1.row_group(0);
        let descr1 = md1.file_metadata().schema_descr();
        let sparse1 = Arc::new(SparseChunkReader::new(fb1.len() as u64, vec![(0, fb1.clone())]));
        let (cs1, cl1) = rg1.column(0).byte_range();
        let chunk1 = sparse1.find_slice(cs1, Some(cl1 as usize)).unwrap();
        let cursor1 = SlicePageCursor::try_new(chunk1, Compression::SNAPPY).unwrap();
        let spec1 = ColSpec { field_id: 1, name: "k".into(), kind: ArrowKind::Int64, is_uuid: false };
        let mut fast1 = FastPageColReader::try_new(&descr1.column(0), rg1.column(0), &spec1, PageSource::Slice(cursor1))
            .ok()
            .expect("FastPageColReader::Slice");
        let kept = [3900usize, 3950, 3999];
        let col1 = fast1.read_batch(n1, Some(&kept)).unwrap();
        let FinishedCol::I64 { validity: None, data: d1 } = col1 else {
            panic!("expected non-null I64");
        };
        assert_eq!(d1, vec![3900 * 11 + 3, 3950 * 11 + 3, 3999 * 11 + 3]);
        if let PageSource::Slice(ref c) = fast1.pages {
            assert!(
                c.pages_skipped >= 2,
                "expected pre-decompress sparse page skip >= 2, got {}",
                c.pages_skipped
            );
        }

        // 2. 10-bit RLE_DICTIONARY (1000 distinct values, 8445 rows — exact `amount` shape!)
        // must match bit-exact on both full and sparse reads.
        let schema2 = Arc::new(parse_message_type("message m { REQUIRED INT64 amt; }").unwrap());
        let props2 = Arc::new(
            WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(true)
                .build(),
        );
        let n2 = 8445usize;
        let vals2: Vec<i64> = (0..n2 as i64).map(|i| (i % 1000) * 13 + 7).collect();
        let mut buf2 = Vec::new();
        {
            let mut w = SerializedFileWriter::new(&mut buf2, Arc::clone(&schema2), props2).unwrap();
            let mut rgw = w.next_row_group().unwrap();
            let mut cw = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw.untyped() {
                iw.write_batch(&vals2, None, None).unwrap();
            }
            cw.close().unwrap();
            rgw.close().unwrap();
            w.close().unwrap();
        }
        let fb2 = Bytes::from(buf2);
        let rd2 = SerializedFileReader::new(fb2.clone()).unwrap();
        let md2 = rd2.metadata();
        let rg2 = md2.row_group(0);
        let descr2 = md2.file_metadata().schema_descr();
        let sparse2 = Arc::new(SparseChunkReader::new(fb2.len() as u64, vec![(0, fb2.clone())]));
        let (cs2, cl2) = rg2.column(0).byte_range();
        let chunk2 = sparse2.find_slice(cs2, Some(cl2 as usize)).unwrap();
        let cursor2 = SlicePageCursor::try_new(chunk2.clone(), Compression::UNCOMPRESSED).unwrap();
        let spec2 = ColSpec { field_id: 1, name: "amt".into(), kind: ArrowKind::Int64, is_uuid: false };
        let mut fast2 = FastPageColReader::try_new(&descr2.column(0), rg2.column(0), &spec2, PageSource::Slice(cursor2))
            .ok()
            .expect("FastPageColReader::Slice dict10");
        let FinishedCol::I64 { validity: None, data: d2 } = fast2.read_batch(n2, None).unwrap() else {
            panic!("expected I64 dict10");
        };
        assert_eq!(d2, vals2);
    }

    #[test]
    fn round6_snappy_raw_bitpacked_dict_and_direct_gate_match_oracle() {
        use crate::wire::arrowcol::KeyGate;
        use parquet::basic::Compression;
        use parquet::column::writer::ColumnWriter;
        use parquet::compression::{create_codec, CodecOptions};
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        // 1) Pure safe-Rust Snappy raw decompressor vs parquet SnappyCodec across literals,
        //    1/2/4-byte copies, overlapping RLE copies (offset=1,2,4,7), and 16-byte fast copies.
        let mut raw_samples: Vec<Vec<u8>> = Vec::new();
        raw_samples.push(Vec::new());
        raw_samples.push(b"hello snappy world!".to_vec());
        raw_samples.push(vec![0xABu8; 4096]); // offset=1 RLE overlap
        let mut pat2 = Vec::with_capacity(2000);
        for i in 0..2000 { pat2.push((i % 2) as u8 + 10); }
        raw_samples.push(pat2); // offset=2 overlap
        let mut pat7 = Vec::with_capacity(4096);
        for i in 0..4096 { pat7.push((i % 7) as u8 * 31); }
        raw_samples.push(pat7); // offset=7 overlap
        // Realistic 16,384-row PLAIN INT64 user_id page (131,072 bytes) with mixed literals & 2-byte/4-byte copies.
        let mut i64_page = Vec::with_capacity(16_384 * 8);
        for i in 1i64..=16_384 {
            i64_page.extend_from_slice(&(((i - 1) % 1000) + 1 + (i / 1000) * 1000).to_le_bytes());
        }
        raw_samples.push(i64_page);
        let mut codec = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        for (idx, plain) in raw_samples.iter().enumerate() {
            let mut comp = Vec::new();
            codec.compress(plain, &mut comp).unwrap();
            let mut out = vec![0xCCu8; plain.len()];
            let n = decompress_snappy_raw(&comp, &mut out).expect("snappy raw ok");
            assert_eq!(n, plain.len(), "sample {idx} len");
            assert_eq!(&out[..n], plain.as_slice(), "sample {idx} bytes");
        }
        // Corrupt / truncated Snappy inputs must cleanly return Err.
        assert!(decompress_snappy_raw(&[0x80], &mut [0u8; 8]).is_err());
        assert!(decompress_snappy_raw(&[10, 0x00, 0x01], &mut [0u8; 10]).is_err());

        // 2) SigV4 fast S3 Range GET auth matches generic sigv4_headers with and without STS token.
        for tok in [None, Some("IQoJb3JpZ2luX2Vj_STS_SESSION_TOKEN_SAMPLE_12345".to_string())] {
            let creds = crate::aws::AwsCreds {
                access_key_id: "AKIAIOSFODNN7EXAMPLE".into(),
                secret_access_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into(),
                session_token: tok,
            };
            let range = "bytes=1048576-2097151";
            let expected = crate::aws::sigv4_headers(
                &creds,
                "GET",
                "my-bucket.s3.ap-southeast-2.amazonaws.com",
                "/data/00001.parquet",
                &[],
                "ap-southeast-2",
                "20261223T020000Z",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                &[("range", range.to_string())],
            );
            let exp_auth = expected.iter().find(|(k, _)| k == "authorization").unwrap().1.clone();
            let got_auth = crate::aws::sigv4_s3_range_get_auth(
                &creds,
                "my-bucket.s3.ap-southeast-2.amazonaws.com",
                "/data/00001.parquet",
                "ap-southeast-2",
                "20261223T020000Z",
                range,
            );
            assert_eq!(got_auth, exp_auth);
        }

        // 3) Zero-alloc Direct4/Direct8/Direct16 KeyGate matches Bitmap KeyGate bit-for-bit.
        let lo = 100i64;
        let nkeys = 503usize;
        let hi = lo + nkeys as i64 - 1;
        let mut bm = KeyGate::new(0, lo, hi).unwrap();
        let mut d4 = vec![0xFFu8; nkeys.div_ceil(2)];
        let mut d8 = vec![u8::MAX; nkeys];
        let mut d16 = vec![u16::MAX; nkeys];
        let mut nset = 0u64;
        for idx in (0..nkeys).step_by(7) {
            let k = lo + idx as i64;
            bm.set(k);
            let g = (idx % 14) as u8;
            let sh = (idx & 1) << 2;
            d4[idx >> 1] = (d4[idx >> 1] & !(0x0F << sh)) | (g << sh);
            d8[idx] = g;
            d16[idx] = (idx % 1000) as u16;
            nset += 1;
        }
        let g4 = KeyGate::from_direct4(0, lo, nkeys, Arc::new(d4), nset).unwrap();
        let g8 = KeyGate::from_direct8(0, lo, Arc::new(d8), nset).unwrap();
        let g16 = KeyGate::from_direct16(0, lo, Arc::new(d16), nset).unwrap();
        assert_eq!(g4.bytes(), 0);
        assert_eq!(g8.bytes(), 0);
        assert_eq!(g16.bytes(), 0);
        for k in (lo - 5)..=(hi + 5) {
            let want = bm.has(k);
            assert_eq!(g4.has(k), want, "d4 k={k}");
            assert_eq!(g8.has(k), want, "d8 k={k}");
            assert_eq!(g16.has(k), want, "d16 k={k}");
        }
        for (a, b) in [(lo - 10, lo - 1), (lo, lo), (lo + 1, lo + 6), (lo + 7, lo + 7), (lo + 100, lo + 105), (hi - 2, hi + 10)] {
            let want = bm.any_in_range(a, b);
            assert_eq!(g4.any_in_range(a, b), want, "d4 range {a}..{b}");
            assert_eq!(g8.any_in_range(a, b), want, "d8 range {a}..{b}");
            assert_eq!(g16.any_in_range(a, b), want, "d16 range {a}..{b}");
        }

        // 4) Zero-unpack BitPackedDict dense & sparse (10% kept) matches oracle across multi-page RLE_DICT.
        let schema = Arc::new(
            parse_message_type("message r { REQUIRED INT64 k; REQUIRED INT64 amt (DECIMAL(12, 2)); }").unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_dictionary_enabled(true)
                .set_data_page_row_count_limit(4096)
                .set_statistics_enabled(EnabledStatistics::Page)
                .build(),
        );
        let n = 12_345usize;
        let keys: Vec<i64> = (100..100 + n as i64).collect();
        let amts: Vec<i64> = (0..n as i64).map(|i| ((i % 1000) + 1) * 100).collect();
        let mut pbuf = Vec::new();
        {
            let mut w = SerializedFileWriter::new(&mut pbuf, Arc::clone(&schema), props).unwrap();
            let mut rgw = w.next_row_group().unwrap();
            let mut cw0 = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw0.untyped() {
                iw.write_batch(&keys, None, None).unwrap();
            }
            cw0.close().unwrap();
            let mut cw1 = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw1.untyped() {
                iw.write_batch(&amts, None, None).unwrap();
            }
            cw1.close().unwrap();
            rgw.close().unwrap();
            w.close().unwrap();
        }
        let fb = Bytes::from(pbuf);
        let rd = SerializedFileReader::new(fb.clone()).unwrap();
        let md = rd.metadata();
        let rg = md.row_group(0);
        let descr = md.file_metadata().schema_descr();
        let sparse = Arc::new(SparseChunkReader::new(fb.len() as u64, vec![(0, fb.clone())]));
        let (cs0, cl0) = rg.column(0).byte_range();
        let (cs1, cl1) = rg.column(1).byte_range();
        let spec0 = ColSpec { field_id: 1, name: "k".into(), kind: ArrowKind::Int64, is_uuid: false };
        let spec1 = ColSpec { field_id: 2, name: "amt".into(), kind: ArrowKind::Decimal { p: 12, s: 2 }, is_uuid: false };
        // Dense BitPackedDict read:
        let cur1_dense = SlicePageCursor::try_new(sparse.find_slice(cs1, Some(cl1 as usize)).unwrap(), Compression::UNCOMPRESSED).unwrap();
        let mut fr1_dense = FastPageColReader::try_new(&descr.column(1), rg.column(1), &spec1, PageSource::Slice(cur1_dense)).ok().unwrap();
        let FinishedCol::Dec128 { validity: None, data: dense_dec } = fr1_dense.read_batch(n, None).unwrap() else {
            panic!("expected Dec128 dense");
        };
        assert_eq!(dense_dec.len(), n);
        for i in 0..n { assert_eq!(dense_dec[i], i128::from(amts[i])); }
        // Sparse read gated by Direct4 KeyGate:
        let cur0 = SlicePageCursor::try_new(sparse.find_slice(cs0, Some(cl0 as usize)).unwrap(), Compression::UNCOMPRESSED).unwrap();
        let mut fr0 = FastPageColReader::try_new(&descr.column(0), rg.column(0), &spec0, PageSource::Slice(cur0)).ok().unwrap();
        let mut kept = Vec::new();
        let FinishedCol::I64 { validity: None, data: gated_k } = fr0.read_batch_gated_i64_recycled(n, &g4, None, &mut kept, None, None).unwrap() else {
            panic!("expected gated I64");
        };
        assert_eq!(kept.len(), nset as usize);
        assert_eq!(gated_k.len(), nset as usize);
        let cur1_sp = SlicePageCursor::try_new(sparse.find_slice(cs1, Some(cl1 as usize)).unwrap(), Compression::UNCOMPRESSED).unwrap();
        let mut fr1_sp = FastPageColReader::try_new(&descr.column(1), rg.column(1), &spec1, PageSource::Slice(cur1_sp)).ok().unwrap();
        let FinishedCol::Dec128 { validity: None, data: sparse_dec } = fr1_sp.read_batch(n, Some(&kept)).unwrap() else {
            panic!("expected Dec128 sparse");
        };
        assert_eq!(sparse_dec.len(), kept.len());
        for (j, &ridx) in kept.iter().enumerate() {
            assert_eq!(sparse_dec[j], i128::from(amts[ridx]));
        }
    }

    #[test]
    fn round6b_chunked504_bitpacked_dict_and_pool_match_oracle() {
        use parquet::basic::Compression;
        use parquet::column::writer::ColumnWriter;
        use parquet::file::properties::{EnabledStatistics, WriterProperties};
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::parser::parse_message_type;

        // 1) Range buffer pool must retain coalesced 6 MiB buffers without reserve-doubling past cap.
        {
            trim_range_buf_pool(0);
            let want = 6 << 20;
            let buf = checkout_range_buf(want);
            assert!(buf.capacity() >= want);
            checkin_range_buf(buf);
            let pool = range_buf_pool().lock().unwrap_or_else(|e| e.into_inner());
            assert!(
                pool.large.iter().any(|v| v.capacity() >= want),
                "expected 6 MiB range buffer to be retained in RANGE_BUF_POOL"
            );
        }

        // 2) Multi-block (> 504 rows) Snappy RLE_DICTIONARY page must match Chunked504BitPackedDict
        //    and produce bit-exact dense + 10%-gated sparse Dec128 output.
        let schema = Arc::new(
            parse_message_type("message r { REQUIRED INT64 id; REQUIRED INT64 amt (DECIMAL(12, 2)); }").unwrap(),
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .set_dictionary_enabled(true)
                .set_data_page_row_count_limit(4096)
                .set_statistics_enabled(EnabledStatistics::Page)
                .build(),
        );
        let n = 2_500usize; // 4 full 504-value Arrow RLE blocks + 484-value tail block
        let keys: Vec<i64> = (1..=n as i64).collect();
        let amts: Vec<i64> = (0..n as i64).map(|i| ((i % 1000) + 1) * 100).collect();
        let mut pbuf = Vec::new();
        {
            let mut w = SerializedFileWriter::new(&mut pbuf, Arc::clone(&schema), props).unwrap();
            let mut rgw = w.next_row_group().unwrap();
            let mut cw0 = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw0.untyped() {
                iw.write_batch(&keys, None, None).unwrap();
            }
            cw0.close().unwrap();
            let mut cw1 = rgw.next_column().unwrap().unwrap();
            if let ColumnWriter::Int64ColumnWriter(ref mut iw) = cw1.untyped() {
                iw.write_batch(&amts, None, None).unwrap();
            }
            cw1.close().unwrap();
            rgw.close().unwrap();
            w.close().unwrap();
        }
        let fb = Bytes::from(pbuf);
        let rd = SerializedFileReader::new(fb.clone()).unwrap();
        let md = rd.metadata();
        let rg = md.row_group(0);
        let descr = md.file_metadata().schema_descr();
        let sparse = Arc::new(SparseChunkReader::new(fb.len() as u64, vec![(0, fb.clone())]));
        let (cs0, cl0) = rg.column(0).byte_range();
        let (cs1, cl1) = rg.column(1).byte_range();
        let spec0 = ColSpec { field_id: 1, name: "id".into(), kind: ArrowKind::Int64, is_uuid: false };
        let spec1 = ColSpec { field_id: 2, name: "amt".into(), kind: ArrowKind::Decimal { p: 12, s: 2 }, is_uuid: false };

        // Inspect raw decompressed data page to assert try_chunked_504_bitpacked_dict matches.
        let mut cur_inspect = SlicePageCursor::try_new(
            sparse.find_slice(cs1, Some(cl1 as usize)).unwrap(),
            Compression::SNAPPY,
        ).unwrap();
        let mut scratch = Vec::new();
        let mut matched_chunked = false;
        while let Some(pg) = cur_inspect.next_page(&mut scratch).unwrap() {
            if let FastPage::DataV1 { buf, num_values, encoding } = pg {
                if matches!(encoding, Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY) && num_values > 504 {
                    let bw = buf[0];
                    if try_chunked_504_bitpacked_dict(&buf[1..], bw, num_values).is_some() {
                        matched_chunked = true;
                    }
                }
            }
        }
        assert!(matched_chunked, "expected >504-row Arrow RLE_DICTIONARY page to match try_chunked_504_bitpacked_dict");

        // Verify dense read
        let cur1_d = SlicePageCursor::try_new(sparse.find_slice(cs1, Some(cl1 as usize)).unwrap(), Compression::SNAPPY).unwrap();
        let mut fr1_d = FastPageColReader::try_new(&descr.column(1), rg.column(1), &spec1, PageSource::Slice(cur1_d)).ok().unwrap();
        let FinishedCol::Dec128 { validity: None, data: dense_dec } = fr1_d.read_batch(n, None).unwrap() else {
            panic!("expected Dec128 dense");
        };
        assert_eq!(dense_dec.len(), n);
        for i in 0..n {
            assert_eq!(dense_dec[i], i128::from(amts[i]));
        }

        // Verify sparse Direct4-gated (10% kept) read
        let mut d4 = vec![0xFFu8; n.div_ceil(2)];
        let mut nset = 0u64;
        for idx in (0..n).step_by(10) {
            let sh = (idx & 1) << 2;
            let g = (idx % 4) as u8;
            d4[idx >> 1] = (d4[idx >> 1] & !(0x0F << sh)) | (g << sh);
            nset += 1;
        }
        let g4 = KeyGate::from_direct4(0, 1, n, Arc::new(d4), nset).unwrap();
        let cur0 = SlicePageCursor::try_new(sparse.find_slice(cs0, Some(cl0 as usize)).unwrap(), Compression::SNAPPY).unwrap();
        let mut fr0 = FastPageColReader::try_new(&descr.column(0), rg.column(0), &spec0, PageSource::Slice(cur0)).ok().unwrap();
        let mut kept = Vec::new();
        let FinishedCol::I64 { validity: None, data: gated_k } = fr0.read_batch_gated_i64_recycled(n, &g4, None, &mut kept, None, None).unwrap() else {
            panic!("expected gated I64");
        };
        assert_eq!(kept.len(), nset as usize);
        assert_eq!(gated_k.len(), nset as usize);
        let cur1_s = SlicePageCursor::try_new(sparse.find_slice(cs1, Some(cl1 as usize)).unwrap(), Compression::SNAPPY).unwrap();
        let mut fr1_s = FastPageColReader::try_new(&descr.column(1), rg.column(1), &spec1, PageSource::Slice(cur1_s)).ok().unwrap();
        let FinishedCol::Dec128 { validity: None, data: sparse_dec } = fr1_s.read_batch(n, Some(&kept)).unwrap() else {
            panic!("expected Dec128 sparse");
        };
        assert_eq!(sparse_dec.len(), kept.len());
        for (j, &ridx) in kept.iter().enumerate() {
            assert_eq!(sparse_dec[j], i128::from(amts[ridx]));
        }
    }

    #[test]
    fn round7_pqfast_512_and_arrow_504_chunked_dict_and_pregids_match_oracle() {
        // Build a synthetic pqfast.rs 512-value-per-block pure bit-packed RLE dictionary stream
        // (`64` groups of 8 -> 2-byte ULEB128 header [0x81, 0x01], 10-bit values, plus 1-byte tail header).
        fn encode_chunked_bp(vals: &[u32], bw: usize, block_groups: usize) -> Vec<u8> {
            let block_vals = block_groups * 8;
            let mut out = Vec::new();
            let mut pos = 0usize;
            while pos < vals.len() {
                let take = (vals.len() - pos).min(block_vals);
                let groups = take.div_ceil(8);
                let mut hdr = ((groups as u64) << 1) | 1;
                loop {
                    let mut b = (hdr & 0x7F) as u8;
                    hdr >>= 7;
                    if hdr != 0 {
                        b |= 0x80;
                    }
                    out.push(b);
                    if hdr == 0 {
                        break;
                    }
                }
                let nbytes = groups * bw;
                let base = out.len();
                out.resize(base + nbytes, 0);
                for i in 0..take {
                    let v = vals[pos + i] as u64;
                    let bit_off = i * bw;
                    let bo = bit_off >> 3;
                    let sh = bit_off & 7;
                    let shifted = v << sh;
                    for b in 0..4 {
                        if bo + b < nbytes {
                            out[base + bo + b] |= ((shifted >> (b * 8)) & 0xFF) as u8;
                        }
                    }
                }
                pos += take;
            }
            out
        }

        let bw = 10usize;
        // Case A: 2,500 values in pqfast 512-value blocks (4 full blocks [0x81, 0x01] + tail 452 -> 57 groups [0x73])
        let v_a: Vec<u32> = (0..2500u32).map(|i| i % 1000).collect();
        let s_a = encode_chunked_bp(&v_a, bw, 64);
        assert_eq!(&s_a[0..2], &[0x81, 0x01]);
        let hit_a = try_chunked_bitpacked_dict(&s_a, bw as u8, v_a.len());
        assert_eq!(
            hit_a,
            Some((512, 2, 1, (2 + 64 * bw) as u16)),
            "expected pqfast 512-value block stream (rem=452) to match try_chunked_bitpacked_dict"
        );

        // Case B: exact multiple of 512 (2,560 values, rem=0)
        let v_b: Vec<u32> = (0..2560u32).map(|i| (i * 7) % 1000).collect();
        let s_b = encode_chunked_bp(&v_b, bw, 64);
        assert_eq!(
            try_chunked_bitpacked_dict(&s_b, bw as u8, v_b.len()),
            Some((512, 2, 0, (2 + 64 * bw) as u16))
        );

        // Case C: Arrow 504-value blocks (2,500 values, 1-byte header 0x7F)
        let s_c = encode_chunked_bp(&v_a, bw, 63);
        assert_eq!(s_c[0], 0x7F);
        assert_eq!(
            try_chunked_bitpacked_dict(&s_c, bw as u8, v_a.len()),
            Some((504, 1, 1, (1 + 63 * bw) as u16))
        );

        let dict: Vec<i64> = (0..1000i64).map(|x| x * 13 + 7).collect();
        let mask = (1u64 << bw) - 1;
        for (vals, stream, expect) in [
            (&v_a, &s_a, (512u16, 2u8, 1u8, (2 + 64 * bw) as u16)),
            (&v_b, &s_b, (512u16, 2u8, 0u8, (2 + 64 * bw) as u16)),
            (&v_a, &s_c, (504u16, 1u8, 1u8, (1 + 63 * bw) as u16)),
        ] {
            let (bv, hl, thl, st) = try_chunked_bitpacked_dict(stream, bw as u8, vals.len()).unwrap();
            assert_eq!((bv, hl, thl, st), expect);
            let fb = vals.len() / (bv as usize);
            for (i, &want_id) in vals.iter().enumerate() {
                let got = extract_chunked_id(stream, bw, mask, bv as usize, fb, hl as usize, thl as usize, st as usize, i);
                assert_eq!(got, want_id as usize, "mismatch at i={i} bv={bv}");
            }
            let mut dec = Vec::new();
            decode_chunked_bitpacked_to_slice(stream, bw, bv as usize, fb, hl as usize, thl as usize, st as usize, &dict, 17, vals.len() - 33, &mut dec);
            assert_eq!(dec.len(), vals.len() - 33);
            for (j, &got_v) in dec.iter().enumerate() {
                assert_eq!(got_v, dict[vals[17 + j] as usize]);
            }
        }
        let v_d: Vec<u32> = (0..(512 * 3 + 509) as u32).map(|i| (i * 11) % 1000).collect();
        let s_d = encode_chunked_bp(&v_d, bw, 64);
        let (bv, hl, thl, st) = try_chunked_bitpacked_dict(&s_d, bw as u8, v_d.len()).unwrap();
        assert_eq!((bv, hl, thl, st), (512, 2, 2, (2 + 64 * bw) as u16));
        let fb = v_d.len() / 512;
        for (i, &want_id) in v_d.iter().enumerate() {
            let got = extract_chunked_id(&s_d, bw, mask, 512, fb, 2, 2, st as usize, i);
            assert_eq!(got, want_id as usize, "tail-64 mismatch at i={i}");
        }
    }

    #[test]
    fn round8_identity_u16_unrolled_build_and_rg0_dict_peek_match_oracle() {
        // 1) Verify IDENTITY_U16 unrolled decode_chunked_bitpacked_to_slice matches exact IDs on 512-block stream.
        let bw = 10usize;
        let vals: Vec<u32> = (0..2500u32).map(|i| (i * 7 + 3) % 1000).collect();
        let mut stream = Vec::new();
        let mut pos = 0usize;
        while pos < vals.len() {
            let take = (vals.len() - pos).min(512);
            let groups = take.div_ceil(8);
            let mut hdr = ((groups as u64) << 1) | 1;
            loop {
                let mut b = (hdr & 0x7F) as u8;
                hdr >>= 7;
                if hdr != 0 { b |= 0x80; }
                stream.push(b);
                if hdr == 0 { break; }
            }
            let nbytes = groups * bw;
            let base = stream.len();
            stream.resize(base + nbytes, 0);
            for i in 0..take {
                let v = vals[pos + i] as u64;
                let bit_off = i * bw;
                let bo = bit_off >> 3;
                let sh = bit_off & 7;
                let shifted = v << sh;
                for b in 0..4 {
                    if bo + b < nbytes {
                        stream[base + bo + b] |= ((shifted >> (b * 8)) & 0xFF) as u8;
                    }
                }
            }
            pos += take;
        }
        let (bv, hl, thl, st) = try_chunked_bitpacked_dict(&stream, bw as u8, vals.len()).unwrap();
        let mut out_ids: Vec<u16> = Vec::new();
        decode_chunked_bitpacked_to_slice(
            &stream,
            bw,
            bv as usize,
            vals.len() / (bv as usize),
            hl as usize,
            thl as usize,
            st as usize,
            &IDENTITY_U16,
            0,
            vals.len(),
            &mut out_ids,
        );
        assert_eq!(out_ids.len(), vals.len());
        for (i, &w) in vals.iter().enumerate() {
            assert_eq!(out_ids[i], w as u16, "IDENTITY_U16 mismatch at i={i}");
        }

        // 2) Verify try_peek_rg0_dict_from_col_chunk extracts exact 4 UTF-8 dictionary entries from RG0.
        let schema = Arc::new(
            PqType::group_type_builder("schema")
                .with_fields(vec![
                    Arc::new(
                        PqType::primitive_type_builder("id", PhysicalType::INT64)
                            .with_id(Some(1))
                            .with_repetition(parquet::basic::Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        PqType::primitive_type_builder("status", PhysicalType::BYTE_ARRAY)
                            .with_id(Some(2))
                            .with_logical_type(Some(LogicalType::String))
                            .with_repetition(parquet::basic::Repetition::REQUIRED)
                            .build()
                            .unwrap(),
                    ),
                ])
                .build()
                .unwrap(),
        );
        let props = Arc::new(
            parquet::file::properties::WriterProperties::builder()
                .set_compression(Compression::SNAPPY)
                .set_dictionary_enabled(true)
                .build(),
        );
        let mut buf = Vec::new();
        let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let ids: Vec<i64> = (1..=2000i64).collect();
            cw.typed::<parquet::data_type::Int64Type>().write_batch(&ids, None, None).unwrap();
            cw.close().unwrap();
        }
        {
            let mut cw = rg.next_column().unwrap().unwrap();
            let statuses = ["paid", "pending", "refunded", "shipped"];
            let vals_ba: Vec<parquet::data_type::ByteArray> = (0..2000usize)
                .map(|i| parquet::data_type::ByteArray::from(statuses[i % 4]))
                .collect();
            cw.typed::<parquet::data_type::ByteArrayType>().write_batch(&vals_ba, None, None).unwrap();
            cw.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();

        let bytes = Bytes::from(buf);
        let md = ParquetMetaDataReader::new().parse_and_finish(&bytes).unwrap();
        let rg0 = md.row_group(0);
        let gmeta = rg0.column(1);
        let (gs_off, gl) = gmeta.byte_range();
        let gbuf = PageBuf::Shared(bytes.slice(gs_off as usize..(gs_off + gl) as usize));
        let grp_spec = ColSpec {
            field_id: 2,
            name: "status".into(),
            kind: ArrowKind::Utf8,
            is_uuid: false,
        };
        let mut seen: Vec<String> = Vec::new();
        let ok = try_peek_rg0_dict_from_col_chunk(
            &md.file_metadata().schema_descr().column(1),
            gmeta,
            &grp_spec,
            gbuf,
            |entry| {
                let BuildDictEntry::Utf8(b) = entry else { panic!("expected Utf8") };
                seen.push(String::from_utf8(b.to_vec()).unwrap());
                Ok(())
            },
        )
        .unwrap();
        assert!(ok, "expected try_peek_rg0_dict_from_col_chunk to succeed");
        seen.sort();
        assert_eq!(seen, vec!["paid", "pending", "refunded", "shipped"]);
    }
    #[test]
    fn round9_single_fused_gate_with_narrower_key_range_populates_pre_gids_and_clips_exact() {
        run_big_stack(|| async {
            let ids_all: Vec<i64> = (1..=2000i64).collect();
            let p1 = build_id_grp_val_parquet(&ids_all[..1000], 500, 10);
            let p2 = build_id_grp_val_parquet(&ids_all[1000..], 500, 10);
            let (meta, objs) = build_mock_iceberg_table(
                "bkt",
                "orders_r9",
                &[
                    ("p1.parquet".into(), 1, 1000, p1),
                    ("p2.parquet".into(), 1001, 2000, p2),
                ],
            )
            .await;
            let (url, _gets) = start_mock_iceberg_env(
                HashMap::from([("orders_r9".into(), meta)]),
                objs.into_iter().collect(),
            )
            .await;

            // Direct4 over (glo = 1, nkeys = 2000) with populated keys 10, 20, ..., 1990 (exact orders_100m shape!).
            let nkeys = 2000usize;
            let mut d4 = vec![0xFFu8; nkeys.div_ceil(2)];
            let mut nset = 0u64;
            for k in (10i64..=1990i64).step_by(10) {
                let idx = (k - 1) as usize;
                let g = ((k / 10) % 4) as u8;
                let b = &mut d4[idx >> 1];
                if (idx & 1) == 0 {
                    *b = (*b & 0xF0) | (g & 0x0F);
                } else {
                    *b = (*b & 0x0F) | ((g & 0x0F) << 4);
                }
                nset += 1;
            }
            let gate = Arc::new(
                KeyGate::from_direct4(0, 1, nkeys, Arc::new(d4), nset)
                    .unwrap()
                    .mark_build_map(),
            );

            // Case A: key_range_hint narrowed to actual populated bounds (10..=1990) inside Direct4(1..=2000).
            // Must engage use_fused_i64_gate and populate pre_gids on EVERY batch!
            let opts_a = ReadOptions {
                columns: Some(vec!["id".into(), "grp".into(), "val".into()]),
                gates: vec![Arc::clone(&gate)],
                key_range_hint: Some(("id".into(), 10, 1990)),
                ..Default::default()
            };
            let mut h_a = start(&url, "orders_r9", &opts_a, None).await.unwrap();
            let mut got_a: Vec<(i64, u16, i64)> = Vec::new();
            while let Some(b) = h_a.recv().await.unwrap() {
                let pg = b
                    .pre_gids
                    .as_ref()
                    .expect("R9 Case A: single_fused_gate must populate pre_gids even when glo < klo && ghi > khi");
                assert_eq!(pg.len(), b.rows);
                for r in 0..b.rows {
                    let id = col_i64_at(&b.cols[0], r).unwrap();
                    let val = col_i64_at(&b.cols[2], r).unwrap();
                    got_a.push((id, pg[r], val));
                }
            }
            got_a.sort_by_key(|x| x.0);
            let want_a: Vec<(i64, u16, i64)> = (10i64..=1990i64)
                .step_by(10)
                .map(|k| (k, ((k / 10) % 4) as u16, k * 10))
                .collect();
            assert_eq!(got_a, want_a, "Case A rows/pre_gids mismatch");

            // Case B: key_range_hint strictly narrower than populated Direct4 entries (55..=1505).
            // Must still populate pre_gids AND clip out keys < 55 or > 1505!
            let opts_b = ReadOptions {
                columns: Some(vec!["id".into(), "grp".into(), "val".into()]),
                gates: vec![Arc::clone(&gate)],
                key_range_hint: Some(("id".into(), 55, 1505)),
                ..Default::default()
            };
            let mut h_b = start(&url, "orders_r9", &opts_b, None).await.unwrap();
            let mut got_b: Vec<(i64, u16)> = Vec::new();
            while let Some(b) = h_b.recv().await.unwrap() {
                let pg = b
                    .pre_gids
                    .as_ref()
                    .expect("R9 Case B: single_fused_gate must populate pre_gids when clipping narrower range");
                assert_eq!(pg.len(), b.rows);
                for r in 0..b.rows {
                    let id = col_i64_at(&b.cols[0], r).unwrap();
                    got_b.push((id, pg[r]));
                }
            }
            got_b.sort_by_key(|x| x.0);
            let want_b: Vec<(i64, u16)> = (60i64..=1500i64)
                .step_by(10)
                .map(|k| (k, ((k / 10) % 4) as u16))
                .collect();
            assert_eq!(got_b, want_b, "Case B clipped rows/pre_gids mismatch");
        });
    }

    #[test]
    fn round10_fused_in_reader_probe_star_agg_matches_oracle_ndims0_and_ndims2() {
        run_big_stack(|| async {
            use iceberg::io::FileIO;
            use iceberg::spec::{
                ManifestListWriter, ManifestWriterBuilder, NestedField, PartitionSpec,
                PrimitiveType, Schema, Type,
            };
            use parquet::basic::LogicalType as PqLogicalType;

            fn build_star_dec_parquet(ids: &[i64], rg_rows: usize) -> Vec<u8> {
                let fields: Vec<Arc<PqType>> = vec![
                    Arc::new(
                        PqType::primitive_type_builder("id", PhysicalType::INT64)
                            .with_id(Some(1))
                            .with_repetition(parquet::basic::Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        PqType::primitive_type_builder("user_id", PhysicalType::INT64)
                            .with_id(Some(2))
                            .with_repetition(parquet::basic::Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        PqType::primitive_type_builder("product_id", PhysicalType::INT64)
                            .with_id(Some(3))
                            .with_repetition(parquet::basic::Repetition::OPTIONAL)
                            .build()
                            .unwrap(),
                    ),
                    Arc::new(
                        PqType::primitive_type_builder("amount", PhysicalType::INT64)
                            .with_id(Some(4))
                            .with_repetition(parquet::basic::Repetition::OPTIONAL)
                            .with_logical_type(Some(PqLogicalType::Decimal {
                                scale: 2,
                                precision: 12,
                            }))
                            .with_precision(12)
                            .with_scale(2)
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
                        .set_data_page_row_count_limit(250)
                        .set_column_compression(
                            parquet::schema::types::ColumnPath::from("id"),
                            Compression::UNCOMPRESSED,
                        )
                        .set_column_dictionary_enabled(
                            parquet::schema::types::ColumnPath::from("id"),
                            false,
                        )
                        .set_column_compression(
                            parquet::schema::types::ColumnPath::from("user_id"),
                            Compression::SNAPPY,
                        )
                        .set_column_dictionary_enabled(
                            parquet::schema::types::ColumnPath::from("user_id"),
                            false,
                        )
                        .set_column_compression(
                            parquet::schema::types::ColumnPath::from("product_id"),
                            Compression::SNAPPY,
                        )
                        .set_column_dictionary_enabled(
                            parquet::schema::types::ColumnPath::from("product_id"),
                            false,
                        )
                        .set_column_compression(
                            parquet::schema::types::ColumnPath::from("amount"),
                            Compression::UNCOMPRESSED,
                        )
                        .set_column_dictionary_enabled(
                            parquet::schema::types::ColumnPath::from("amount"),
                            true,
                        )
                        .build(),
                );
                let mut buf = Vec::new();
                let mut writer = SerializedFileWriter::new(&mut buf, schema, props).unwrap();
                for chunk in ids.chunks(rg_rows) {
                    let defs = vec![1i16; chunk.len()];
                    let mut rg = writer.next_row_group().unwrap();
                    {
                        let mut cw = rg.next_column().unwrap().unwrap();
                        cw.typed::<parquet::data_type::Int64Type>()
                            .write_batch(chunk, Some(&defs), None)
                            .unwrap();
                        cw.close().unwrap();
                    }
                    {
                        let uids: Vec<i64> = chunk.iter().map(|&id| 1 + ((id * 7) % 100)).collect();
                        let mut cw = rg.next_column().unwrap().unwrap();
                        cw.typed::<parquet::data_type::Int64Type>()
                            .write_batch(&uids, Some(&defs), None)
                            .unwrap();
                        cw.close().unwrap();
                    }
                    {
                        let pids: Vec<i64> = chunk.iter().map(|&id| 1 + ((id * 13) % 50)).collect();
                        let mut cw = rg.next_column().unwrap().unwrap();
                        cw.typed::<parquet::data_type::Int64Type>()
                            .write_batch(&pids, Some(&defs), None)
                            .unwrap();
                        cw.close().unwrap();
                    }
                    {
                        let amts: Vec<i64> = chunk.iter().map(|&id| 100 + ((id * 37) % 500)).collect();
                        let mut cw = rg.next_column().unwrap().unwrap();
                        cw.typed::<parquet::data_type::Int64Type>()
                            .write_batch(&amts, Some(&defs), None)
                            .unwrap();
                        cw.close().unwrap();
                    }
                    rg.close().unwrap();
                }
                writer.close().unwrap();
                buf
            }

            let ids_all: Vec<i64> = (1..=2500i64).collect();
            let p1 = build_star_dec_parquet(&ids_all[..1250], 400);
            let p2 = build_star_dec_parquet(&ids_all[1250..], 400);

            let ice_schema = Arc::new(
                Schema::builder()
                    .with_schema_id(0)
                    .with_fields(vec![
                        NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                        NestedField::optional(2, "user_id", Type::Primitive(PrimitiveType::Long)).into(),
                        NestedField::optional(3, "product_id", Type::Primitive(PrimitiveType::Long)).into(),
                        NestedField::optional(
                            4,
                            "amount",
                            Type::Primitive(PrimitiveType::Decimal {
                                precision: 12,
                                scale: 2,
                            }),
                        )
                        .into(),
                    ])
                    .build()
                    .unwrap(),
            );
            let pspec = PartitionSpec::builder(ice_schema.clone())
                .with_spec_id(0)
                .build()
                .unwrap();
            let mem_io = FileIO::new_with_memory();
            let mf_mem = "memory:/orders_r10-mf.avro".to_string();
            let mf_out = mem_io.new_output(&mf_mem).unwrap();
            let mut mw = ManifestWriterBuilder::new(mf_out, Some(1), ice_schema.clone(), pspec)
                .build_v2_data();
            let mut objs: Vec<(String, Vec<u8>)> = Vec::new();
            for (fname, lo, hi, bytes) in [
                ("p1.parquet", 1i64, 1250i64, p1),
                ("p2.parquet", 1251i64, 2500i64, p2),
            ] {
                let key = format!("orders_r10/data/{fname}");
                let uri = format!("s3://bkt/{key}");
                let n = (hi - lo + 1) as u64;
                let mut b = DataFileBuilder::default();
                b.content(DataContentType::Data)
                    .file_path(uri)
                    .file_format(DataFileFormat::Parquet)
                    .partition(Struct::empty())
                    .record_count(n)
                    .file_size_in_bytes(bytes.len() as u64)
                    .value_counts(HashMap::from([(1, n), (2, n), (3, n), (4, n)]))
                    .null_value_counts(HashMap::from([(1, 0), (2, 0), (3, 0), (4, 0)]))
                    .lower_bounds(HashMap::from([(1, Datum::long(lo))]))
                    .upper_bounds(HashMap::from([(1, Datum::long(hi))]));
                mw.add_file(b.build().unwrap(), 1).unwrap();
                objs.push((key, bytes));
            }
            let mut mf = mw.write_manifest_file().await.unwrap();
            let mf_key = "orders_r10/metadata/mf-1.avro".to_string();
            mf.manifest_path = format!("s3://bkt/{mf_key}");
            mf.sequence_number = 1;
            let mf_bytes = mem_io.new_input(&mf_mem).unwrap().read().await.unwrap().to_vec();
            objs.push((mf_key, mf_bytes));

            let ml_mem = "memory:/orders_r10-ml.avro".to_string();
            let ml_out = mem_io.new_output(&ml_mem).unwrap();
            let mut mlw = ManifestListWriter::v2(ml_out.writer().await.unwrap(), 1, None, 1);
            mlw.add_manifests(vec![mf].into_iter()).unwrap();
            mlw.close().await.unwrap();
            let ml_key = "orders_r10/metadata/snap-1.avro".to_string();
            let ml_bytes = mem_io.new_input(&ml_mem).unwrap().read().await.unwrap().to_vec();
            objs.push((ml_key.clone(), ml_bytes));

            let meta = serde_json::json!({"metadata": {
                "format-version": 2,
                "table-uuid": "11111111-2222-3333-4444-555555555555",
                "location": "s3://bkt/orders_r10",
                "last-sequence-number": 1,
                "last-updated-ms": 1700000000000i64,
                "last-column-id": 4,
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "id", "required": false, "type": "long"},
                        {"id": 2, "name": "user_id", "required": false, "type": "long"},
                        {"id": 3, "name": "product_id", "required": false, "type": "long"},
                        {"id": 4, "name": "amount", "required": false, "type": "decimal(12, 2)"}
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
                    "manifest-list": format!("s3://bkt/{ml_key}"),
                    "summary": {"operation": "append"},
                    "schema-id": 0
                }]
            }})
            .to_string();

            let (url, _gets) = start_mock_iceberg_env(
                HashMap::from([("orders_r10".into(), meta)]),
                objs.into_iter().collect(),
            )
            .await;

            // Case A: ndims = 2, Direct4 (ng=4, sparse every 5th key in 1..=2500) x
            // user_id dim (lo=1, len=100, c0=8, ~20% missing u8::MAX) x
            // product_id dim (lo=1, len=50, c1=5, ~10% missing u8::MAX),
            // clipped to narrower (plo=120, phi=2380) — exact B8 shape!
            let nkeys = 2500usize;
            let mut d4 = vec![0xFFu8; nkeys.div_ceil(2)];
            let mut nset = 0u64;
            for k in (5i64..=2500i64).step_by(5) {
                let idx = (k - 1) as usize;
                let g = ((k / 5) % 4) as u8;
                let b = &mut d4[idx >> 1];
                if (idx & 1) == 0 {
                    *b = (*b & 0xF0) | (g & 0x0F);
                } else {
                    *b = (*b & 0x0F) | ((g & 0x0F) << 4);
                }
                nset += 1;
            }
            let d4_arc = Arc::new(d4);
            let mut u_dim = vec![u8::MAX; 100];
            for u in 1..=100usize {
                if u % 5 != 0 {
                    u_dim[u - 1] = (u % 8) as u8;
                }
            }
            let mut p_dim = vec![u8::MAX; 50];
            for pr in 1..=50usize {
                if pr % 10 != 0 {
                    p_dim[pr - 1] = (pr % 5) as u8;
                }
            }
            let plo_a = 120i64;
            let phi_a = 2380i64;
            let out_a = try_probe_direct_agg_from_iceberg(
                &url,
                "orders_r10",
                "id",
                plo_a,
                phi_a,
                FusedBuildMap::Direct4 {
                    lo: 1,
                    nkeys,
                    bytes: Arc::clone(&d4_arc),
                },
                nset,
                4,
                &[
                    FusedStarDim {
                        fk_col: "user_id".into(),
                        lo: 1,
                        direct_u8: &u_dim,
                        payload_count: 8,
                    },
                    FusedStarDim {
                        fk_col: "product_id".into(),
                        lo: 1,
                        direct_u8: &p_dim,
                        payload_count: 5,
                    },
                ],
                &[FusedSumCol {
                    col_name: "amount".into(),
                }],
                false,
            )
            .await
            .unwrap()
            .expect("R10 Case A: expected Some(FusedProbeAggOut) for ndims=2 Direct4");

            let combos_a = 4 * 8 * 5;
            let mut want_cnt_a = vec![0u64; combos_a];
            let mut want_sum_a = vec![0i128; combos_a];
            let mut want_matched_a = 0u64;
            for id in 1..=2500i64 {
                if id < plo_a || id > phi_a || id % 5 != 0 {
                    continue;
                }
                let g = ((id / 5) % 4) as usize;
                let uid = (1 + ((id * 7) % 100)) as usize;
                let pid = (1 + ((id * 13) % 50)) as usize;
                let p0 = u_dim[uid - 1];
                let p1 = p_dim[pid - 1];
                if p0 == u8::MAX || p1 == u8::MAX {
                    continue;
                }
                let flat = (g * 8 + p0 as usize) * 5 + p1 as usize;
                want_cnt_a[flat] += 1;
                want_sum_a[flat] += i128::from(100 + ((id * 37) % 500));
                want_matched_a += 1;
            }
            assert_eq!(out_a.matched_rows, want_matched_a, "Case A matched_rows");
            assert_eq!(out_a.counts, want_cnt_a, "Case A counts");
            assert_eq!(out_a.sums.len(), 1);
            assert_eq!(out_a.sums[0], want_sum_a, "Case A sums");

            // Case B: ndims = 0, Direct16 with 1,000 groups (exact B7/B6 shape!)
            let ng_b = 1000usize;
            let mut d16 = vec![u16::MAX; nkeys];
            let mut nset_b = 0u64;
            for k in (3i64..=2500i64).step_by(3) {
                d16[(k - 1) as usize] = ((k * 17) % (ng_b as i64)) as u16;
                nset_b += 1;
            }
            let out_b = try_probe_direct_agg_from_iceberg(
                &url,
                "orders_r10",
                "id",
                1,
                2500,
                FusedBuildMap::Direct16 {
                    lo: 1,
                    words: Arc::new(d16.clone()),
                },
                nset_b,
                ng_b,
                &[],
                &[FusedSumCol {
                    col_name: "amount".into(),
                }],
                true,
            )
            .await
            .unwrap()
            .expect("R10 Case B: expected Some(FusedProbeAggOut) for ndims=0 Direct16");

            let mut want_cnt_b = vec![0u64; ng_b];
            let mut want_sum_b = vec![0i128; ng_b];
            let mut want_matched_b = 0u64;
            for id in 1..=2500i64 {
                let g = d16[(id - 1) as usize];
                if g == u16::MAX {
                    continue;
                }
                want_cnt_b[g as usize] += 1;
                want_sum_b[g as usize] += i128::from(100 + ((id * 37) % 500));
                want_matched_b += 1;
            }
            assert_eq!(out_b.matched_rows, want_matched_b, "Case B matched_rows");
            assert_eq!(out_b.counts, want_cnt_b, "Case B counts");
            assert_eq!(out_b.sums.len(), 1);
            assert_eq!(out_b.sums[0], want_sum_b, "Case B sums");
        });
    }

    #[test]
    fn round11_snappy_zero_memset_selective_rle_and_high_combo_fused_agg_exact() {
        run_big_stack(|| async {
            use iceberg::io::FileIO;
            use iceberg::spec::{
                ManifestListWriter, ManifestWriterBuilder, NestedField, PartitionSpec,
                PrimitiveType, Schema, Type,
            };
            use parquet::basic::LogicalType as PqLogicalType;
            use parquet::compression::{create_codec, CodecOptions};

            // Part A: Byte-for-byte Snappy parity across diverse shapes + corrupt stream rejection.
            let mut enc = create_codec(Compression::SNAPPY, &CodecOptions::default())
                .unwrap()
                .unwrap();

            let mut payloads: Vec<Vec<u8>> = Vec::new();
            payloads.push(Vec::new()); // 0 B
            payloads.push(b"hello snappy 17b!".to_vec()); // 17 B literal
            // 131,080 B realistic INT64 user_ids (exact s3t.orders_1b page size) + long literal + 1B/2B/4B copies
            let mut realistic = Vec::with_capacity(131_080);
            realistic.extend_from_slice(&[4, 0, 0, 0, 0x80, 0x80, 0x02, 0x01]);
            for i in 0..16_384i64 {
                let v = if i < 200 {
                    403_000 + i
                } else if i < 400 {
                    42i64 // long overlapping RLE repeat
                } else if i < 600 {
                    // high-entropy literal > 60 bytes
                    (i.wrapping_mul(6364136223846793005i64)).wrapping_add(1442695040888963407i64)
                } else {
                    1 + ((i * 7) % 1_000_000)
                };
                realistic.extend_from_slice(&v.to_le_bytes());
            }
            payloads.push(realistic);
            // Large payload with >65 KiB offset to force 4-byte copy tags (0b11)
            let mut far_copy = Vec::with_capacity(90_000);
            for i in 0..70_000usize {
                far_copy.push(((i * 31 + (i >> 5)) & 0xFF) as u8);
            }
            far_copy.extend_from_slice(&far_copy[0..10_000].to_vec());
            payloads.push(far_copy);

            for (idx, raw) in payloads.iter().enumerate() {
                let mut comp = Vec::new();
                enc.compress(raw, &mut comp).unwrap();
                // Pre-fill dst with sentinel 0xAA to prove zero-memset still overwrites every byte!
                let mut dst = vec![0xAAu8; raw.len()];
                let n = snappy_raw_decompress_into(&comp, &mut dst)
                    .unwrap_or_else(|e| panic!("Part A payload {idx} failed: {e}"));
                assert_eq!(n, raw.len(), "Part A payload {idx} len mismatch");
                assert_eq!(dst, *raw, "Part A payload {idx} byte mismatch");
            }
            // Corrupt / truncated streams must return Err, never panic!
            let mut dummy = vec![0u8; 32];
            assert!(snappy_raw_decompress_into(&[], &mut dummy).is_err());
            assert!(snappy_raw_decompress_into(&[0x20, 0x05, 0x00], &mut dummy).is_err()); // zero offset
            assert!(snappy_raw_decompress_into(&[0x20, 0x05, 0x09], &mut dummy).is_err()); // offset > di

            // Part B: Hybrid RLE+bitpack dictionary `amount` + total_combos = 4,000 (> 2,048!)
            let fields: Vec<Arc<PqType>> = vec![
                Arc::new(
                    PqType::primitive_type_builder("id", PhysicalType::INT64)
                        .with_id(Some(1))
                        .with_repetition(parquet::basic::Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    PqType::primitive_type_builder("user_id", PhysicalType::INT64)
                        .with_id(Some(2))
                        .with_repetition(parquet::basic::Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    PqType::primitive_type_builder("product_id", PhysicalType::INT64)
                        .with_id(Some(3))
                        .with_repetition(parquet::basic::Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                ),
                Arc::new(
                    PqType::primitive_type_builder("amount", PhysicalType::INT64)
                        .with_id(Some(4))
                        .with_repetition(parquet::basic::Repetition::OPTIONAL)
                        .with_logical_type(Some(PqLogicalType::Decimal {
                            scale: 2,
                            precision: 12,
                        }))
                        .with_precision(12)
                        .with_scale(2)
                        .build()
                        .unwrap(),
                ),
            ];
            let pq_schema = Arc::new(
                PqType::group_type_builder("schema")
                    .with_fields(fields)
                    .build()
                    .unwrap(),
            );
            let props = Arc::new(
                WriterProperties::builder()
                    .set_data_page_row_count_limit(500)
                    .set_column_compression(
                        parquet::schema::types::ColumnPath::from("user_id"),
                        Compression::SNAPPY,
                    )
                    .set_column_dictionary_enabled(
                        parquet::schema::types::ColumnPath::from("user_id"),
                        false,
                    )
                    .set_column_compression(
                        parquet::schema::types::ColumnPath::from("product_id"),
                        Compression::SNAPPY,
                    )
                    .set_column_dictionary_enabled(
                        parquet::schema::types::ColumnPath::from("product_id"),
                        false,
                    )
                    .set_column_dictionary_enabled(
                        parquet::schema::types::ColumnPath::from("id"),
                        false,
                    )
                    .set_column_dictionary_enabled(
                        parquet::schema::types::ColumnPath::from("amount"),
                        true,
                    )
                    .build(),
            );
            let ids: Vec<i64> = (1..=3000i64).collect();
            let uids: Vec<i64> = ids.iter().map(|&id| 1 + ((id * 11) % 100)).collect();
            let pids: Vec<i64> = ids.iter().map(|&id| 1 + ((id * 17) % 50)).collect();
            // Mix long RLE repeat runs (>= 40 identical values) with varying bit-packed values!
            let amts: Vec<i64> = ids
                .iter()
                .map(|&id| {
                    let blk = (id - 1) / 50;
                    if blk % 2 == 0 {
                        500 + (blk % 10) * 100
                    } else {
                        100 + ((id * 29) % 250)
                    }
                })
                .collect();
            let mut pq_buf = Vec::new();
            let mut writer = SerializedFileWriter::new(&mut pq_buf, pq_schema, props).unwrap();
            for off in (0..ids.len()).step_by(1000) {
                let end = (off + 1000).min(ids.len());
                let defs = vec![1i16; end - off];
                let mut rg = writer.next_row_group().unwrap();
                for slice in [&ids[off..end], &uids[off..end], &pids[off..end], &amts[off..end]] {
                    let mut cw = rg.next_column().unwrap().unwrap();
                    cw.typed::<parquet::data_type::Int64Type>()
                        .write_batch(slice, Some(&defs), None)
                        .unwrap();
                    cw.close().unwrap();
                }
                rg.close().unwrap();
            }
            writer.close().unwrap();

            let ice_schema = Arc::new(
                Schema::builder()
                    .with_schema_id(0)
                    .with_fields(vec![
                        NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
                        NestedField::optional(2, "user_id", Type::Primitive(PrimitiveType::Long)).into(),
                        NestedField::optional(3, "product_id", Type::Primitive(PrimitiveType::Long)).into(),
                        NestedField::optional(
                            4,
                            "amount",
                            Type::Primitive(PrimitiveType::Decimal {
                                precision: 12,
                                scale: 2,
                            }),
                        )
                        .into(),
                    ])
                    .build()
                    .unwrap(),
            );
            let pspec = PartitionSpec::builder(ice_schema.clone())
                .with_spec_id(0)
                .build()
                .unwrap();
            let mem_io = FileIO::new_with_memory();
            let mf_mem = "memory:/orders_r11-mf.avro".to_string();
            let mf_out = mem_io.new_output(&mf_mem).unwrap();
            let mut mw = ManifestWriterBuilder::new(mf_out, Some(1), ice_schema.clone(), pspec)
                .build_v2_data();
            let key = "orders_r11/data/p1.parquet".to_string();
            let mut b = DataFileBuilder::default();
            b.content(DataContentType::Data)
                .file_path(format!("s3://bkt/{key}"))
                .file_format(DataFileFormat::Parquet)
                .partition(Struct::empty())
                .record_count(3000)
                .file_size_in_bytes(pq_buf.len() as u64)
                .value_counts(HashMap::from([(1, 3000), (2, 3000), (3, 3000), (4, 3000)]))
                .null_value_counts(HashMap::from([(1, 0), (2, 0), (3, 0), (4, 0)]))
                .lower_bounds(HashMap::from([(1, Datum::long(1))]))
                .upper_bounds(HashMap::from([(1, Datum::long(3000))]));
            mw.add_file(b.build().unwrap(), 1).unwrap();
            let mut objs = vec![(key, pq_buf)];
            let mut mf = mw.write_manifest_file().await.unwrap();
            let mf_key = "orders_r11/metadata/mf-1.avro".to_string();
            mf.manifest_path = format!("s3://bkt/{mf_key}");
            mf.sequence_number = 1;
            objs.push((
                mf_key,
                mem_io.new_input(&mf_mem).unwrap().read().await.unwrap().to_vec(),
            ));
            let ml_mem = "memory:/orders_r11-ml.avro".to_string();
            let ml_out = mem_io.new_output(&ml_mem).unwrap();
            let mut mlw = ManifestListWriter::v2(ml_out.writer().await.unwrap(), 1, None, 1);
            mlw.add_manifests(vec![mf].into_iter()).unwrap();
            mlw.close().await.unwrap();
            let ml_key = "orders_r11/metadata/snap-1.avro".to_string();
            objs.push((
                ml_key.clone(),
                mem_io.new_input(&ml_mem).unwrap().read().await.unwrap().to_vec(),
            ));
            let meta = serde_json::json!({"metadata": {
                "format-version": 2,
                "table-uuid": "22222222-3333-4444-5555-666666666666",
                "location": "s3://bkt/orders_r11",
                "last-sequence-number": 1,
                "last-updated-ms": 1700000000000i64,
                "last-column-id": 4,
                "current-schema-id": 0,
                "schemas": [{
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        {"id": 1, "name": "id", "required": false, "type": "long"},
                        {"id": 2, "name": "user_id", "required": false, "type": "long"},
                        {"id": 3, "name": "product_id", "required": false, "type": "long"},
                        {"id": 4, "name": "amount", "required": false, "type": "decimal(12, 2)"}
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
                    "manifest-list": format!("s3://bkt/{ml_key}"),
                    "summary": {"operation": "append"},
                    "schema-id": 0
                }]
            }})
            .to_string();

            let (url, _gets) = start_mock_iceberg_env(
                HashMap::from([("orders_r11".into(), meta)]),
                objs.into_iter().collect(),
            )
            .await;

            // ngroups = 100 x 8 x 5 = 4,000 combos (> 2,048!)
            let ng = 100usize;
            let mut d8 = vec![u8::MAX; 3000];
            let mut nset = 0u64;
            for k in (3i64..=3000i64).step_by(3) {
                d8[(k - 1) as usize] = ((k / 3) % (ng as i64)) as u8;
                nset += 1;
            }
            let mut u_dim = vec![u8::MAX; 100];
            for u in 1..=100usize {
                if u % 7 != 0 {
                    u_dim[u - 1] = (u % 8) as u8;
                }
            }
            let mut p_dim = vec![u8::MAX; 50];
            for pr in 1..=50usize {
                if pr % 9 != 0 {
                    p_dim[pr - 1] = (pr % 5) as u8;
                }
            }
            let out = try_probe_direct_agg_from_iceberg(
                &url,
                "orders_r11",
                "id",
                1,
                3000,
                FusedBuildMap::Direct8 {
                    lo: 1,
                    bytes: Arc::new(d8.clone()),
                },
                nset,
                ng,
                &[
                    FusedStarDim {
                        fk_col: "user_id".into(),
                        lo: 1,
                        direct_u8: &u_dim,
                        payload_count: 8,
                    },
                    FusedStarDim {
                        fk_col: "product_id".into(),
                        lo: 1,
                        direct_u8: &p_dim,
                        payload_count: 5,
                    },
                ],
                &[FusedSumCol {
                    col_name: "amount".into(),
                }],
                false,
            )
            .await
            .unwrap()
            .expect("R11 Part B: expected Some for 4,000 combos + hybrid RLE amount");

            let combos = ng * 8 * 5;
            let mut want_cnt = vec![0u64; combos];
            let mut want_sum = vec![0i128; combos];
            let mut want_m = 0u64;
            for (idx, &id) in ids.iter().enumerate() {
                let g = d8[(id - 1) as usize];
                if g == u8::MAX {
                    continue;
                }
                let p0 = u_dim[(uids[idx] - 1) as usize];
                let p1 = p_dim[(pids[idx] - 1) as usize];
                if p0 == u8::MAX || p1 == u8::MAX {
                    continue;
                }
                let flat = ((g as usize) * 8 + p0 as usize) * 5 + p1 as usize;
                want_cnt[flat] += 1;
                want_sum[flat] += i128::from(amts[idx]);
                want_m += 1;
            }
            assert_eq!(out.matched_rows, want_m, "R11 Part B matched_rows");
            assert_eq!(out.counts, want_cnt, "R11 Part B counts");
            assert_eq!(out.sums[0], want_sum, "R11 Part B sums");
        });
    }
    #[test]
    fn round12_pipelined_s3_range_pool_xmm_snappy_and_dense_star_dim_exact() {
        run_big_stack(|| async {
            use crate::aws::{AwsCredProvider, AwsCreds};
            use crate::sink::s3::S3Conn;
            use parquet::basic::{Compression, LogicalType as PqLogicalType, Type as PhysicalType};
            use parquet::compression::{create_codec, CodecOptions};
            use parquet::file::properties::WriterProperties;
            use parquet::file::writer::SerializedFileWriter;
            use parquet::schema::types::Type as PqType;
            use std::sync::atomic::{AtomicUsize, Ordering as AOrd};
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            use tokio::net::TcpListener;

            // Part A: Local HTTP/1.1 mock S3 server verifying 4-deep pipelined Range GETs,
            // split TCP packet framing (next header arriving inside previous read), keep-alive
            // reuse, and automatic reconnect when a pooled idle socket drops!
            let payload: Arc<Vec<u8>> = Arc::new((0..65_536usize).map(|i| ((i * 73 + 19) & 0xFF) as u8).collect());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let conn_count = Arc::new(AtomicUsize::new(0));
            let pipelined_seen = Arc::new(AtomicUsize::new(0));
            let p_srv = Arc::clone(&payload);
            let cc_srv = Arc::clone(&conn_count);
            let ps_srv = Arc::clone(&pipelined_seen);
            let server = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let cidx = cc_srv.fetch_add(1, AOrd::SeqCst);
                    let data = Arc::clone(&p_srv);
                    let ps = Arc::clone(&ps_srv);
                    tokio::spawn(async move {
                        let mut rx = Vec::with_capacity(8192);
                        let mut tmp = [0u8; 4096];
                        let mut handled_on_conn = 0usize;
                        loop {
                            // Read until we have at least one complete HTTP request header
                            let n = match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => n,
                            };
                            rx.extend_from_slice(&tmp[..n]);
                            // Count how many full requests arrived in the same pipeline burst
                            let mut ranges = Vec::new();
                            while let Some(pos) = rx.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hdr_str = std::str::from_utf8(&rx[..pos]).unwrap().to_string();
                                rx.drain(..pos + 4);
                                let mut rng = (0usize, 0usize);
                                for line in hdr_str.lines() {
                                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
                                        let (a, b) = v.trim().split_once('-').unwrap();
                                        rng = (a.parse().unwrap(), b.parse().unwrap());
                                    }
                                }
                                ranges.push(rng);
                            }
                            if ranges.len() >= 4 {
                                ps.fetch_add(1, AOrd::SeqCst);
                            }
                            if handled_on_conn >= 1 {
                                // Simulate S3 closing an idle pooled socket right as next burst arrives!
                                break;
                            }
                            // Coalesce all responses into one write so resp N+1 headers land in resp N's read!
                            let mut out = Vec::new();
                            for (s, e) in ranges {
                                let slice = &data[s..=e];
                                out.extend_from_slice(
                                    format!(
                                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
                                        slice.len()
                                    )
                                    .as_bytes(),
                                );
                                out.extend_from_slice(slice);
                                handled_on_conn += 1;
                            }
                            if !out.is_empty() {
                                // Deliberately send in two split chunks across response boundary
                                let mid = (out.len() / 3).max(1);
                                if sock.write_all(&out[..mid]).await.is_err() {
                                    break;
                                }
                                tokio::task::yield_now().await;
                                if sock.write_all(&out[mid..]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    });
                }
            });

            let s3 = S3Conn::from_parts(
                "r12bkt".into(),
                Some(format!("http://{addr}")),
                "us-east-1".into(),
                AwsCredProvider::Static(Arc::new(AwsCreds {
                    access_key_id: "AKIA".into(),
                    secret_access_key: "SECRET".into(),
                    session_token: None,
                })),
            )
            .unwrap();

            // Burst 1: 4 pipelined ranges in a single call with pre-filled 0xCC dirty buffers!
            let reqs = [
                ("obj.parquet", 0u64, 4096u64),
                ("obj.parquet", 5000u64, 1234u64),
                ("obj.parquet", 16384u64, 8192u64),
                ("obj.parquet", 60000u64, 5536u64),
            ];
            let bufs: Vec<Vec<u8>> = reqs.iter().map(|&(_, _, l)| vec![0xCCu8; (l as usize) + 64]).collect();
            let got = s3
                .get_ranges_into_vecs(&reqs, bufs)
                .await
                .expect("R12 Part A burst 1 pipelined fetch must succeed");
            assert_eq!(got.len(), 4);
            for (i, ((_, s, l), (buf, n))) in reqs.iter().zip(got.iter()).enumerate() {
                assert_eq!(*n, *l as usize, "burst 1 range {i} len");
                assert_eq!(&buf[..*n], &payload[*s as usize..(*s + *l) as usize], "burst 1 range {i} bytes");
            }
            assert!(conn_count.load(AOrd::SeqCst) >= 4, "expected 4 parallel sockets on server");

            // Burst 2: reuses idle socket that server drops immediately -> must auto-reconnect & succeed!
            let bufs2: Vec<Vec<u8>> = got.into_iter().map(|(b, _)| b).collect();
            let got2 = s3
                .get_ranges_into_vecs(&reqs, bufs2)
                .await
                .expect("R12 Part A burst 2 must auto-reconnect after idle drop");
            for (i, ((_, s, l), (buf, n))) in reqs.iter().zip(got2.iter()).enumerate() {
                assert_eq!(*n, *l as usize, "burst 2 range {i} len");
                assert_eq!(&buf[..*n], &payload[*s as usize..(*s + *l) as usize], "burst 2 range {i} bytes");
            }
            assert!(conn_count.load(AOrd::SeqCst) >= 8, "expected reconnect after idle drop on all sockets");
            server.abort();

            // Part B: Fast Tag-Table + 16-Byte XMM Snappy Decoder parity across edge lengths & 8B/16B copies
            let mut enc = create_codec(Compression::SNAPPY, &CodecOptions::default())
                .unwrap()
                .unwrap();
            let mut cases: Vec<Vec<u8>> = Vec::new();
            for sz in [0usize, 1, 7, 15, 16, 17, 31, 32, 33, 64] {
                cases.push((0..sz).map(|i| ((i * 37 + 5) & 0xFF) as u8).collect());
            }
            // 8-byte INT64 repeating pattern (offset=8, len=16..64) + 16-byte copy + high-entropy tail
            let mut int64_mix = Vec::with_capacity(135_149);
            int64_mix.extend_from_slice(&[4, 0, 0, 0, 0x80, 0x80, 0x02, 0x01]);
            for i in 0..16_384i64 {
                let v = if i % 64 < 12 {
                    777_777i64 // 8-byte repeat
                } else if i % 64 < 24 {
                    (i % 2) * 123_456i64 // 16-byte repeat
                } else if i % 64 < 36 {
                    ((i % 3) + 1) * 999i64 // 24-byte repeat
                } else {
                    1 + ((i.wrapping_mul(1103515245) + 12345) & 0x7FFF_FFFF) % 1_000_000
                };
                int64_mix.extend_from_slice(&v.to_le_bytes());
            }
            cases.push(int64_mix);
            for (ci, raw) in cases.iter().enumerate() {
                let mut comp = Vec::new();
                enc.compress(raw, &mut comp).unwrap();
                let mut dst = vec![0xAAu8; raw.len() + 32];
                let n = snappy_raw_decompress_into(&comp, &mut dst[..raw.len()])
                    .unwrap_or_else(|e| panic!("Part B case {ci} (len={}) err: {e}", raw.len()));
                assert_eq!(n, raw.len(), "Part B case {ci} len");
                assert_eq!(&dst[..n], raw.as_slice(), "Part B case {ci} bytes");
            }
            let mut dummy = vec![0u8; 64];
            assert!(snappy_raw_decompress_into(&[0x40, 0x01, 0x00], &mut dummy).is_err());

            // Part C: Dense-all-valid Dim 0 (0 holes) + Sparse-hole Dim 1 (u8::MAX holes) exactness
            use iceberg::io::FileIO;
            use iceberg::spec::{
                ManifestListWriter, ManifestWriterBuilder, NestedField, PartitionSpec,
                PrimitiveType as IcePrim, Schema as IceSchema, Snapshot,
                TableMetadataBuilder, Type as IceType,
            };
            let fields: Vec<Arc<PqType>> = vec![
                Arc::new(PqType::primitive_type_builder("id", PhysicalType::INT64).with_id(Some(1)).with_repetition(parquet::basic::Repetition::OPTIONAL).build().unwrap()),
                Arc::new(PqType::primitive_type_builder("user_id", PhysicalType::INT64).with_id(Some(2)).with_repetition(parquet::basic::Repetition::OPTIONAL).build().unwrap()),
                Arc::new(PqType::primitive_type_builder("product_id", PhysicalType::INT64).with_id(Some(3)).with_repetition(parquet::basic::Repetition::OPTIONAL).build().unwrap()),
                Arc::new(PqType::primitive_type_builder("amount", PhysicalType::INT64).with_id(Some(4)).with_repetition(parquet::basic::Repetition::OPTIONAL).with_logical_type(Some(PqLogicalType::Decimal { scale: 2, precision: 12 })).with_precision(12).with_scale(2).build().unwrap()),
            ];
            let pq_schema = Arc::new(PqType::group_type_builder("schema").with_fields(fields).build().unwrap());
            let props = Arc::new(
                WriterProperties::builder()
                    .set_data_page_row_count_limit(400)
                    .set_column_compression(parquet::schema::types::ColumnPath::from("user_id"), Compression::SNAPPY)
                    .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("user_id"), false)
                    .set_column_compression(parquet::schema::types::ColumnPath::from("product_id"), Compression::SNAPPY)
                    .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("product_id"), false)
                    .set_column_dictionary_enabled(parquet::schema::types::ColumnPath::from("id"), false)
                    .build(),
            );
            let ids: Vec<i64> = (1..=2000i64).collect();
            let uids: Vec<i64> = ids.iter().map(|&id| 1 + ((id * 7) % 100)).collect();
            let pids: Vec<i64> = ids.iter().map(|&id| 1 + ((id * 13) % 50)).collect();
            let amts: Vec<i64> = ids.iter().map(|&id| 100 + (id % 500)).collect();
            let mut pq_buf = Vec::new();
            let mut writer = SerializedFileWriter::new(&mut pq_buf, pq_schema, props).unwrap();
            for off in (0..ids.len()).step_by(500) {
                let end = (off + 500).min(ids.len());
                let defs = vec![1i16; end - off];
                let mut rg = writer.next_row_group().unwrap();
                for slice in [&ids[off..end], &uids[off..end], &pids[off..end], &amts[off..end]] {
                    let mut cw = rg.next_column().unwrap().unwrap();
                    cw.typed::<parquet::data_type::Int64Type>().write_batch(slice, Some(&defs), None).unwrap();
                    cw.close().unwrap();
                }
                rg.close().unwrap();
            }
            writer.close().unwrap();
            let pq_len = pq_buf.len() as u64;

            let tmp = std::env::temp_dir().join(format!("apitap_r12_test_{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&tmp);
            std::fs::create_dir_all(&tmp).unwrap();
            let fio = FileIO::new_with_fs();
            let ice_schema = IceSchema::builder()
                .with_schema_id(0)
                .with_fields(vec![
                    NestedField::optional(1, "id", IceType::Primitive(IcePrim::Long)).into(),
                    NestedField::optional(2, "user_id", IceType::Primitive(IcePrim::Long)).into(),
                    NestedField::optional(3, "product_id", IceType::Primitive(IcePrim::Long)).into(),
                    NestedField::optional(4, "amount", IceType::Primitive(IcePrim::Decimal { precision: 12, scale: 2 })).into(),
                ])
                .build()
                .unwrap();
            let spec = PartitionSpec::builder(ice_schema.clone()).build().unwrap();
            let df_path = "s3://r12bkt/data/part-0.parquet".to_string();
            let data_file = iceberg::spec::DataFileBuilder::default()
                .content(iceberg::spec::DataContentType::Data)
                .file_path(df_path)
                .file_format(iceberg::spec::DataFileFormat::Parquet)
                .file_size_in_bytes(pq_len)
                .record_count(ids.len() as u64)
                .partition(iceberg::spec::Struct::empty())
                .build()
                .unwrap();
            let m_local = tmp.join("m0.avro");
            let mut mw = ManifestWriterBuilder::new(
                fio.new_output(m_local.to_str().unwrap()).unwrap(),
                Some(1),
                Arc::new(ice_schema.clone()),
                spec.clone(),
            )
            .build_v2_data();
            mw.add_file(data_file, 1).unwrap();
            let mut mf_entry = mw.write_manifest_file().await.unwrap();
            mf_entry.manifest_path = "s3://r12bkt/metadata/m0.avro".to_string();
            let ml_local = tmp.join("ml.avro");
            let mut mlw = ManifestListWriter::v2(fio.new_output(ml_local.to_str().unwrap()).unwrap().writer().await.unwrap(), 1, None, 1);
            mlw.add_manifests(vec![mf_entry].into_iter()).unwrap();
            mlw.close().await.unwrap();
            let m_bytes = std::fs::read(&m_local).unwrap();
            let ml_bytes = std::fs::read(&ml_local).unwrap();
            let _ = std::fs::remove_dir_all(&tmp);

            let snap = Snapshot::builder()
                .with_snapshot_id(1)
                .with_sequence_number(1)
                .with_timestamp_ms(1_700_000_000_000)
                .with_manifest_list("s3://r12bkt/metadata/ml.avro")
                .with_summary(iceberg::spec::Summary {
                    operation: iceberg::spec::Operation::Append,
                    additional_properties: std::collections::HashMap::new(),
                })
                .with_schema_id(0)
                .build();
            let meta = TableMetadataBuilder::new(
                ice_schema,
                spec,
                iceberg::spec::SortOrder::unsorted_order(),
                "s3://r12bkt".into(),
                iceberg::spec::FormatVersion::V2,
                std::collections::HashMap::new(),
            )
            .unwrap()
            .add_snapshot(snap)
            .unwrap()
            .set_ref(
                iceberg::spec::MAIN_BRANCH,
                iceberg::spec::SnapshotReference::new(1, iceberg::spec::SnapshotRetention::Branch { min_snapshots_to_keep: None, max_snapshot_age_ms: None, max_ref_age_ms: None }),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
            let meta_json = serde_json::json!({ "metadata": meta }).to_string();

            let mut obj_map: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
            obj_map.insert("/r12bkt/data/part-0.parquet".into(), pq_buf);
            obj_map.insert("/r12bkt/metadata/m0.avro".into(), m_bytes);
            obj_map.insert("/r12bkt/metadata/ml.avro".into(), ml_bytes);
            let obj_map = Arc::new(obj_map);
            let cat_body = Arc::new(meta_json);

            let mock_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mock_addr = mock_l.local_addr().unwrap();
            let om = Arc::clone(&obj_map);
            let cb = Arc::clone(&cat_body);
            let mock_srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = mock_l.accept().await else { break };
                    let om = Arc::clone(&om);
                    let cb = Arc::clone(&cb);
                    tokio::spawn(async move {
                        let mut rx = Vec::new();
                        let mut tmp = [0u8; 4096];
                        loop {
                            let n = match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => n,
                            };
                            rx.extend_from_slice(&tmp[..n]);
                            while let Some(pos) = rx.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hdr_s = std::str::from_utf8(&rx[..pos]).unwrap().to_string();
                                rx.drain(..pos + 4);
                                let first = hdr_s.lines().next().unwrap_or("");
                                let path = first.split_whitespace().nth(1).unwrap_or("").split('?').next().unwrap_or("");
                                let mut rng: Option<(usize, usize)> = None;
                                for l in hdr_s.lines() {
                                    if let Some(v) = l.to_ascii_lowercase().strip_prefix("range: bytes=") {
                                        if let Some((a, b)) = v.trim().split_once('-') {
                                            rng = Some((a.parse().unwrap(), b.parse().unwrap()));
                                        }
                                    }
                                }
                                let resp = if path.ends_with("/config") {
                                    let b = r#"{"defaults":{},"overrides":{}}"#.as_bytes();
                                    format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n", b.len()).into_bytes().into_iter().chain(b.iter().copied()).collect::<Vec<u8>>()
                                } else if path.contains("/tables/") {
                                    let b = cb.as_bytes();
                                    format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n", b.len()).into_bytes().into_iter().chain(b.iter().copied()).collect::<Vec<u8>>()
                                } else if let Some(data) = om.get(path) {
                                    let (status, slice) = if let Some((s, e)) = rng {
                                        ("206 Partial Content", &data[s..=e.min(data.len() - 1)])
                                    } else {
                                        ("200 OK", data.as_slice())
                                    };
                                    let mut r = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n", slice.len()).into_bytes();
                                    r.extend_from_slice(slice);
                                    r
                                } else {
                                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n".to_vec()
                                };
                                if sock.write_all(&resp).await.is_err() {
                                    return;
                                }
                            }
                        }
                    });
                }
            });

            let url = format!("iceberg://{mock_addr}/ns?endpoint=http://{mock_addr}&access_key_id=AKIA&secret_access_key=SECRET");
            let mut d4 = vec![0xFFu8; 1000];
            let mut nset = 0u64;
            for id in (1..=2000usize).step_by(2) {
                let idx = id - 1;
                let g = (id % 4) as u8;
                let sh = (idx & 1) << 2;
                d4[idx >> 1] = (d4[idx >> 1] & !(0x0F << sh)) | (g << sh);
                nset += 1;
            }
            // Dim 0: 100% dense (0 holes), Dim 1: sparse (every 3rd key is u8::MAX hole!)
            let u_dim: Vec<u8> = (0..100usize).map(|i| (i % 4) as u8).collect();
            let p_dim: Vec<u8> = (0..50usize).map(|i| if i % 3 == 0 { u8::MAX } else { (i % 5) as u8 }).collect();
            let out = try_probe_direct_agg_from_iceberg(
                &url,
                "orders_r12",
                "id",
                1,
                2000,
                FusedBuildMap::Direct4 { lo: 1, nkeys: 2000, bytes: Arc::new(d4.clone()) },
                nset,
                4,
                &[
                    FusedStarDim { fk_col: "user_id".into(), lo: 1, direct_u8: &u_dim, payload_count: 4 },
                    FusedStarDim { fk_col: "product_id".into(), lo: 1, direct_u8: &p_dim, payload_count: 5 },
                ],
                &[FusedSumCol { col_name: "amount".into() }],
                false,
            )
            .await
            .unwrap()
            .expect("R12 Part C must use fused path");
            mock_srv.abort();

            let mut want_cnt = vec![0u64; 80];
            let mut want_sum = vec![0i128; 80];
            let mut want_m = 0u64;
            for (idx, &id) in ids.iter().enumerate() {
                let i = (id - 1) as usize;
                let g = (d4[i >> 1] >> ((i & 1) << 2)) & 0x0F;
                if g == 0x0F { continue; }
                let p0 = u_dim[(uids[idx] - 1) as usize];
                let p1 = p_dim[(pids[idx] - 1) as usize];
                if p0 == u8::MAX || p1 == u8::MAX { continue; }
                let flat = ((g as usize) * 4 + p0 as usize) * 5 + p1 as usize;
                want_cnt[flat] += 1;
                want_sum[flat] += i128::from(amts[idx]);
                want_m += 1;
            }
            assert_eq!(out.matched_rows, want_m, "R12 Part C matched");
            assert_eq!(out.counts, want_cnt, "R12 Part C counts");
            assert_eq!(out.sums[0], want_sum, "R12 Part C sums");
        });
    }
    #[test]
    #[ignore]
    fn round12_snappy_speed_gate() {
        use parquet::basic::Compression;
        use parquet::compression::{create_codec, CodecOptions};
        let mut enc = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut raw = Vec::with_capacity(131_080);
        raw.extend_from_slice(&[4, 0, 0, 0, 0x80, 0x80, 0x02, 0x01]);
        // Exact s3t.orders_1b user_id distribution: 1..1_000_000 random-ish i64s with Snappy compressibility ~3x
        for i in 0..16_384i64 {
            let v = 1 + ((i.wrapping_mul(100003) + 34347) % 1_000_000);
            raw.extend_from_slice(&v.to_le_bytes());
        }
        let mut comp = Vec::new();
        enc.compress(&raw, &mut comp).unwrap();
        let iters = 10_000usize;
        let total_gb = (raw.len() * iters) as f64 / 1e9;

        let mut dst_ours = vec![0u8; 256 * 1024];
        // Warmup
        for _ in 0..100 {
            let n = snappy_raw_decompress_into(&comp, &mut dst_ours[..raw.len()]).unwrap();
            assert_eq!(n, raw.len());
        }
        let t0 = std::time::Instant::now();
        let mut chk1 = 0u64;
        for _ in 0..iters {
            let n = snappy_raw_decompress_into(&comp, &mut dst_ours[..raw.len()]).unwrap();
            chk1 = chk1.wrapping_add(dst_ours[n - 1] as u64);
        }
        let dt_ours = t0.elapsed().as_secs_f64();

        let mut dst_snap = Vec::with_capacity(256 * 1024);
        for _ in 0..100 {
            dst_snap.clear();
            enc.decompress(&comp, &mut dst_snap, Some(raw.len())).unwrap();
        }
        let t1 = std::time::Instant::now();
        let mut chk2 = 0u64;
        for _ in 0..iters {
            dst_snap.clear();
            enc.decompress(&comp, &mut dst_snap, Some(raw.len())).unwrap();
            chk2 = chk2.wrapping_add(dst_snap[dst_snap.len() - 1] as u64);
        }
        let dt_snap = t1.elapsed().as_secs_f64();
        assert_eq!(chk1, chk2);
        println!(
            "SNAPPY_GATE ({total_gb:.2} GB): ours={dt_ours:.3}s ({:.2} GB/s) vs SnappyCodec={dt_snap:.3}s ({:.2} GB/s) speedup={:.2}x",
            total_gb / dt_ours,
            total_gb / dt_snap,
            dt_snap / dt_ours
        );
    }

    #[test]
    fn round13_snappy_overlap_fuzz_and_s3_keepalive_parallel_exact() {
        use parquet::basic::Compression;
        use parquet::compression::{create_codec, CodecOptions};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use crate::aws::{AwsCredProvider, AwsCreds};
        use crate::sink::s3::S3Conn;

        // Part A1: Exhaustive crafted Snappy streams for every (offset in 1..=40, copy_len in 4..=64)
        // both inside the fast loop (with 64B tail padding) and across tail boundaries (0..=33B padding),
        // with 0xAA-poisoned destination buffer.
        fn write_varint(out: &mut Vec<u8>, mut v: usize) {
            loop {
                let mut b = (v & 0x7F) as u8;
                v >>= 7;
                if v != 0 {
                    b |= 0x80;
                }
                out.push(b);
                if v == 0 {
                    break;
                }
            }
        }
        fn push_literal(out: &mut Vec<u8>, lit: &[u8]) {
            let n = lit.len();
            assert!(n >= 1);
            if n <= 60 {
                out.push(((n - 1) as u8) << 2);
            } else {
                let rem = n - 1;
                out.push(60u8 << 2);
                out.push(rem as u8);
            }
            out.extend_from_slice(lit);
        }
        for tail_pad in [0usize, 1, 15, 16, 31, 32, 33, 64] {
            for offset in 1usize..=40 {
                let prefix_len = offset.max(40);
                let prefix: Vec<u8> = (0..prefix_len)
                    .map(|i| ((i.wrapping_mul(29) + 7) & 0xFF) as u8)
                    .collect();
                let tail: Vec<u8> = (0..tail_pad)
                    .map(|i| ((i.wrapping_mul(53) + 11) & 0xFF) as u8)
                    .collect();
                for copy_len in 4usize..=64 {
                    let uncomp_len = prefix_len + copy_len + tail_pad;
                    let mut raw = Vec::with_capacity(uncomp_len + 16);
                    write_varint(&mut raw, uncomp_len);
                    push_literal(&mut raw, &prefix);
                    // 2-byte copy tag (kind = 0x02): len = ((tag >> 2) + 1)
                    raw.push((((copy_len - 1) as u8) << 2) | 0x02);
                    raw.extend_from_slice(&(offset as u16).to_le_bytes());
                    if !tail.is_empty() {
                        push_literal(&mut raw, &tail);
                    }
                    // Reference exact bytes
                    let mut want = Vec::with_capacity(uncomp_len);
                    want.extend_from_slice(&prefix);
                    let src_start = prefix_len - offset;
                    for i in 0..copy_len {
                        let b = want[src_start + i];
                        want.push(b);
                    }
                    want.extend_from_slice(&tail);
                    assert_eq!(want.len(), uncomp_len);

                    let mut dst = vec![0xAAu8; uncomp_len + 64];
                    let got = snappy_raw_decompress_into(&raw, &mut dst[..uncomp_len])
                        .unwrap_or_else(|e| panic!("snappy err offset={offset} copy_len={copy_len} tail_pad={tail_pad}: {e}"));
                    assert_eq!(got, uncomp_len);
                    assert_eq!(
                        &dst[..uncomp_len],
                        &want[..],
                        "snappy mismatch offset={offset} copy_len={copy_len} tail_pad={tail_pad}"
                    );
                }
            }
        }

        // Part A2: fee-shaped 4-bit bit-packed buffer (10-entry dict, 20-byte repeating period across 84,449 rows)
        let mut enc = create_codec(Compression::SNAPPY, &CodecOptions::default())
            .unwrap()
            .unwrap();
        let mut fee_raw = Vec::with_capacity(42_558);
        for row_pair in 0..42_225usize {
            let v0 = ((row_pair * 2) % 10) as u8;
            let v1 = ((row_pair * 2 + 1) % 10) as u8;
            fee_raw.push((v1 << 4) | v0);
        }
        let mut fee_comp = Vec::new();
        enc.compress(&fee_raw, &mut fee_comp).unwrap();
        let mut fee_dst = vec![0xAAu8; fee_raw.len() + 64];
        let fee_n = snappy_raw_decompress_into(&fee_comp, &mut fee_dst[..fee_raw.len()]).unwrap();
        assert_eq!(fee_n, fee_raw.len());
        assert_eq!(&fee_dst[..fee_n], &fee_raw[..], "fee-shaped 4-bit RLE Snappy mismatch");

        // Part B: S3FastRangePool parallel multi-range dispatch + MaxKeepAliveRequests = 5 rollover
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let payload: Arc<Vec<u8>> = Arc::new(
                (0..65536usize).map(|i| ((i.wrapping_mul(31) + 17) & 0xFF) as u8).collect(),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let p_srv = Arc::clone(&payload);
            let server = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    let data = Arc::clone(&p_srv);
                    tokio::spawn(async move {
                        let mut rx = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let mut served_on_conn = 0usize;
                        loop {
                            let n = match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => n,
                            };
                            rx.extend_from_slice(&tmp[..n]);
                            while let Some(pos) = rx.windows(4).position(|w| w == b"\r\n\r\n") {
                                let hdr_s = std::str::from_utf8(&rx[..pos]).unwrap().to_string();
                                rx.drain(..pos + 4);
                                let mut rng: Option<(usize, usize)> = None;
                                for l in hdr_s.lines() {
                                    if let Some(v) = l.to_ascii_lowercase().strip_prefix("range: bytes=") {
                                        if let Some((a, b)) = v.trim().split_once("-") {
                                            rng = Some((a.parse().unwrap(), b.parse().unwrap()));
                                        }
                                    }
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(35)).await;
                                served_on_conn += 1;
                                let closing = served_on_conn >= 5;
                                let conn_hdr = if closing { "close" } else { "keep-alive" };
                                let (s, e) = rng.unwrap();
                                let slice = &data[s..=e];
                                let mut resp = format!(
                                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n\r\n",
                                    slice.len()
                                )
                                .into_bytes();
                                resp.extend_from_slice(slice);
                                if sock.write_all(&resp).await.is_err() {
                                    return;
                                }
                                if closing {
                                    // Immediately drop socket after 5th response (S3 MaxKeepAliveRequests behavior!)
                                    return;
                                }
                            }
                        }
                    });
                }
            });

            let s3 = S3Conn::from_parts(
                "r13bkt".into(),
                Some(format!("http://{addr}")),
                "us-east-1".into(),
                AwsCredProvider::Static(Arc::new(AwsCreds {
                    access_key_id: "AKIA".into(),
                    secret_access_key: "SECRET".into(),
                    session_token: None,
                })),
            )
            .unwrap();

            let reqs = [
                ("obj.parquet", 0u64, 4096u64),
                ("obj.parquet", 5000u64, 2048u64),
                ("obj.parquet", 16384u64, 8192u64),
                ("obj.parquet", 40000u64, 4096u64),
            ];
            let mut best_ms = u128::MAX;
            for iter_i in 0..25usize {
                let bufs: Vec<Vec<u8>> = reqs.iter().map(|&(_, _, l)| vec![0xCCu8; (l as usize) + 32]).collect();
                let t0 = std::time::Instant::now();
                let got = s3
                    .get_ranges_into_vecs(&reqs, bufs)
                    .await
                    .unwrap_or_else(|e| panic!("R13 Part B iter {iter_i} failed: {e}"));
                let dt_ms = t0.elapsed().as_millis();
                if dt_ms < best_ms {
                    best_ms = dt_ms;
                }
                assert_eq!(got.len(), 4);
                for (i, ((_, s, l), (buf, n))) in reqs.iter().zip(got.iter()).enumerate() {
                    assert_eq!(*n, *l as usize, "iter {iter_i} range {i} len");
                    assert_eq!(&buf[..*n], &payload[*s as usize..(*s + *l) as usize], "iter {iter_i} range {i} bytes");
                }
            }
            server.abort();
            assert!(
                best_ms < 115,
                "expected 4-range batch to run in parallel (< 115ms vs >= 140ms serial 4x35ms), got best={best_ms}ms"
            );
        });
    }

    #[test]
    fn round15_packed_star_dim_2bit_4bit_and_coalesce_256k() {
        // B8-shaped orders_1b RG: id + user_id + product_id, 205.3 KiB gap (cols[3..7]), amount (111.3 KiB).
        let b8_ranges = [
            (4u64, 675_551u64),
            (675_555u64, 287_065u64),
            (962_620u64, 269_086u64),
            (1_441_950u64, 113_928u64),
        ];
        let b8_raw: u64 = b8_ranges.iter().map(|&(_, l)| l).sum();
        let b8_coal = coalesce_ranges_with_gap(&b8_ranges, 400_000_000, 400_000_000, adaptive_coalesce_gap(b8_raw));
        assert_eq!(
            b8_coal,
            vec![(4u64, 1_231_702u64), (1_441_950u64, 113_928u64)],
            "expected B8 adjacent cols to coalesce while skipping 205.3 KiB dead gap, got {b8_coal:?}"
        );

        // B6-shaped orders_1b RG: id, 748.4 KiB gap, amount + fee + tax_amount -> MUST remain 2 ranges!
        let b6_ranges = [
            (4u64, 675_551u64),
            (1_441_950u64, 113_928u64),
            (1_555_878u64, 16_638u64),
            (1_572_516u64, 33_629u64),
        ];
        let b6_raw: u64 = b6_ranges.iter().map(|&(_, l)| l).sum();
        let b6_coal = coalesce_ranges_with_gap(&b6_ranges, 400_000_000, 400_000_000, adaptive_coalesce_gap(b6_raw));
        assert_eq!(
            b6_coal,
            vec![(4u64, 675_551u64), (1_441_950u64, 164_195u64)],
            "B6 748.4 KiB gap must NOT coalesce into 1 range"
        );

        // StarDimLookup Dense2: 1,000,000-key dense 4-payload dim (leading u8::MAX at key 0) -> 250 KiB!
        let mut u1m = vec![u8::MAX; 1_000_001];
        for i in 1..=1_000_000usize {
            u1m[i] = (i % 4) as u8;
        }
        let first = u1m.iter().position(|&v| v != u8::MAX).unwrap();
        let last = u1m.iter().rposition(|&v| v != u8::MAX).unwrap();
        let dense_ok = u1m[first..=last].iter().all(|&v| v != u8::MAX);
        let d2 = StarDimLookup::from_slice(&u1m[first..=last], dense_ok, 4);
        assert_eq!(d2.packed_byte_len(), 250_000);
        let min_fk = first as i64;
        let vlen = (last - first + 1) as u64;
        assert_eq!(d2.lookup(min_fk, vlen, 0), None);
        assert_eq!(d2.lookup(min_fk, vlen, -5), None);
        assert_eq!(d2.lookup(min_fk, vlen, 1_000_001), None);
        for k in [1i64, 2, 3, 4, 5, 123_456, 999_999, 1_000_000] {
            assert_eq!(d2.lookup(min_fk, vlen, k), Some((k as usize % 4) as u8));
        }

        // StarDimLookup Packed4: 100,000-key 10-payload dim with sparse u8::MAX holes -> 50 KiB!
        let mut p100k = vec![u8::MAX; 100_000];
        for i in 0..100_000usize {
            if i % 7 != 0 {
                p100k[i] = (i % 10) as u8;
            }
        }
        let p4 = StarDimLookup::from_slice(&p100k, false, 10);
        assert_eq!(p4.packed_byte_len(), 50_000);
        assert_eq!(p4.lookup(1, 100_000, 0), None);
        assert_eq!(p4.lookup(1, 100_000, 100_001), None);
        for i in [0usize, 1, 6, 7, 14, 999, 99_999] {
            let expected = if i % 7 == 0 { None } else { Some((i % 10) as u8) };
            assert_eq!(p4.lookup(1, 100_000, (i + 1) as i64), expected);
        }
    }
}


