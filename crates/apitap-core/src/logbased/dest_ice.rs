//! log_based apply into Apache Iceberg — one snapshot per window is the
//! atom: the window's final row images land as a data file, every touched
//! key becomes an equality-delete file in the SAME snapshot (same-snapshot
//! data is exempt from its own deletes by sequence inheritance — the merge
//! path's trick), and the LSN watermark rides that catalog commit as table
//! properties. A crashed window replays whole and converges, exactly like
//! the SQL destinations.
//!
//! Unchanged-TOAST updates can't read the destination back (snapshots are
//! immutable files), so unresolved holes refetch the CURRENT row from the
//! source instead — a possibly-later image, which later windows overwrite
//! again: convergent, not time-travel-exact for that key.
//!
//! Every catalog call is in `mod store`. The apply body renders its window
//! and STAGES it in the `IceUnit` it is handed; the unit's close is the one
//! commit — the window with its watermark, or the watermark alone when
//! nothing was staged. Iceberg holds no lease (its claims live in object
//! storage under the table's location, which only the bulk sink resolves), so
//! the store is the one `Unguarded` one: it opens units without a fence.

use crate::error::{Error, Result};
use crate::lease::Watermark;
use crate::logbased::collapse::{Collapsed, DeleteSet, Key, ResidueOp};
use crate::logbased::replay::WindowId;
use crate::logbased::resolve::{resolve_window, Image, Source};
use crate::logbased::rowtext::{decode_bytea, strip_utc_offset};
use crate::logbased::window::TableWindow;
use crate::plan::Delivered;
use crate::sink::iceberg::{CdcWindow, DeleteCol};
use crate::wire::bqparquet::{ParquetEncoder, RowGroup};
use crate::wire::pgcopy as pgc;
use crate::wire::pgoutput::{Cell, Cellv, Tuple};

pub(crate) use store::{IceStore, IceUnit};

pub(crate) struct IceDest {
    store: IceStore,
}

/// `dest_table` may arrive schema-qualified; the iceberg namespace comes from
/// the URL, so only the bare name addresses the table (same trim as the sink).
fn bare(dest_table: &str) -> &str {
    dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t)
}

pub(crate) fn bare_name(dest_table: &str) -> &str {
    bare(dest_table)
}

fn check_pk_non_empty(pk_cols: &[String]) -> Result<&[String]> {
    if pk_cols.is_empty() {
        return Err(Error::InvalidInput(
            "iceberg log_based needs a primary key on the source table".into(),
        ));
    }
    Ok(pk_cols)
}

/// Whether a primary key column's source type maps to an Iceberg equality-delete
/// key type (`PrimitiveType::Long | PrimitiveType::String | PrimitiveType::Decimal { scale: 0, .. }`,
/// including MySQL `BIGINT UNSIGNED` delivered as `decimal(20, 0)`).
fn ice_eq_delete_pk_ok(engine: &str, udt: &str, _native_ddl: Option<&str>) -> bool {
    match engine {
        "postgres" => matches!(
            udt,
            "int2" | "int4" | "int8" | "text" | "varchar" | "bpchar" | "name" | "uuid"
        ),
        "mysql" => matches!(
            udt,
            "tinyint"
                | "smallint"
                | "mediumint"
                | "int"
                | "bigint"
                | "year"
                | "char"
                | "varchar"
                | "tinytext"
                | "text"
                | "mediumtext"
                | "longtext"
                | "enum"
                | "set"
                | "time"
        ),
        _ => false,
    }
}

/// Validate a table's primary key and columns for Iceberg `log_based`
/// BEFORE creating any replication slot, publication, or uploading bytes.
pub(crate) fn preflight_table_schema<'a>(
    engine: &str,
    table: &str,
    pk_cols: &[String],
    cols: impl IntoIterator<Item = (&'a str, &'a str, Option<i32>, Option<&'a str>)>,
) -> Result<()> {
    if pk_cols.is_empty() {
        return Err(Error::InvalidInput(format!(
            "table {table}: iceberg log_based needs a primary key on the source table"
        )));
    }
    let mut rejected: Vec<crate::plan::RejectedCol> = Vec::new();
    for (col_name, udt, precision, native_ddl) in cols {
        let src_ty = crate::plan::format_source_type(udt, precision, None, native_ddl);
        if !crate::wire::bqparquet::parquet_col_ok(engine, udt, precision) {
            let limit = crate::wire::bqparquet::parquet_col_limit(
                "Iceberg",
                engine,
                udt,
                precision,
            )
            .unwrap_or_else(|| format!("{udt} is not supported on Iceberg Parquet"));
            rejected.push(crate::plan::RejectedCol::cast(
                col_name,
                src_ty.clone(),
                limit,
            ));
        }
        if pk_cols.iter().any(|p| p == col_name) && !ice_eq_delete_pk_ok(engine, udt, native_ddl) {
            rejected.push(crate::plan::RejectedCol::cast(
                col_name,
                src_ty,
                "Iceberg equality deletes support integer (including MySQL bigint unsigned), text/varchar, and uuid primary keys",
            ));
        }
    }
    if !rejected.is_empty() {
        let prefix = format!("table {table}: ");
        return Err(Error::InvalidInput(format!(
            "{prefix}{}",
            crate::plan::format_wire_rejection(&rejected, prefix.chars().count(), "")
        )));
    }
    Ok(())
}

impl IceDest {
    pub(crate) async fn connect(url: &str) -> Result<Self> {
        Ok(Self {
            store: IceStore::connect(url).await?,
        })
    }

    /// The store: the one `Unguarded` one — see the module doc.
    pub(crate) fn store(&self) -> &IceStore {
        &self.store
    }

    /// Enable or disable batched Iceberg REST commits across a multi-window drain.
    pub(crate) fn set_batch_commits(&self, on: bool) {
        self.store.set_batch_commits(on);
    }

    /// Whether batched Iceberg REST commits are currently active.
    pub(crate) fn is_batch_commits(&self) -> bool {
        self.store.is_batch_commits()
    }

    /// Seed the Postgres slot group's durable member watermarks before a drain.
    pub(crate) fn seed_durable_watermarks<'a>(
        &self,
        entries: impl IntoIterator<Item = (&'a str, &'a str, u64)>,
    ) {
        self.store.seed_durable_watermarks(entries);
    }

    /// Clamp a candidate slot-confirmation LSN to the minimum durably committed
    /// watermark across all seeded members of this group.
    pub(crate) fn clamp_slot_lsn(&self, candidate: u64) -> u64 {
        self.store.clamp_slot_lsn(candidate)
    }

    /// Commit all pending pre-uploaded CDC window batches and deferred idle
    /// watermarks (1 REST POST per table).
    pub(crate) async fn flush_pending_commits(&self) -> Result<()> {
        self.store.flush_pending_commits().await
    }

    /// Whether any table has pre-uploaded windows or deferred watermarks
    /// awaiting commit.
    pub(crate) async fn has_pending_commits(&self) -> bool {
        self.store.has_pending_commits().await
    }

    /// Best-effort sweep of pre-uploaded Parquet objects when a drain aborts before flush.
    pub(crate) async fn abort_pending_commits(&self) {
        self.store.abort_pending_commits().await
    }

    pub(crate) async fn preflight_bootstrap_location(&self, dest_tables: &[&str]) -> Result<()> {
        self.store.preflight_bootstrap_location(dest_tables).await
    }

    pub(crate) async fn precheck_bootstrap_locks(
        &self,
        dest_tables: &[&str],
        run: &crate::naming::RunId,
    ) -> Result<()> {
        self.store.precheck_bootstrap_locks(dest_tables, run).await
    }

    /// The drain's watermark, through the one verdict both lanes share (the
    /// table properties read as a state row: `sink::iceberg::cdc_read_state`).
    pub(crate) async fn read_state(
        &self,
        dest_table: &str,
        source_id: &str,
    ) -> Result<Option<crate::naming::CdcWatermark>> {
        crate::naming::cdc_watermark(
            bare(dest_table),
            self.store.read_state(dest_table, source_id).await?,
        )
    }

    pub(crate) async fn read_bootstrap_member(
        &self,
        dest_table: &str,
        source_id: &str,
    ) -> Result<(Option<crate::naming::CdcWatermark>, Option<String>)> {
        self.store.read_bootstrap_member(dest_table, source_id).await
    }

    pub(crate) async fn read_bootstrap_member_fresh(
        &self,
        dest_table: &str,
        source_id: &str,
    ) -> Result<(Option<crate::naming::CdcWatermark>, Option<String>)> {
        self.store
            .read_bootstrap_member_fresh(dest_table, source_id)
            .await
    }

    pub(crate) async fn remove_bootstrap_pending(
        &self,
        dest_table: &str,
        source_id: &str,
    ) -> Result<()> {
        self.remove_bootstrap_pending_fenced(dest_table, source_id, None)
            .await
    }

    pub(crate) async fn remove_bootstrap_pending_fenced(
        &self,
        dest_table: &str,
        source_id: &str,
        epoch_lease: Option<&crate::ice_marker::EpochLease>,
    ) -> Result<()> {
        self.store
            .remove_bootstrap_pending_fenced(dest_table, source_id, epoch_lease)
            .await
    }

    pub(crate) async fn compute_group_next_epoch(&self, dest_tables: &[&str]) -> Result<u64> {
        self.store.compute_group_next_epoch(dest_tables).await
    }

    #[allow(dead_code)]
    pub(crate) async fn fence_table_epoch(
        &self,
        dest_table: &str,
        lease: &crate::ice_marker::EpochLease,
    ) -> Result<()> {
        self.store.fence_table_epoch(dest_table, lease).await
    }

    pub(crate) async fn clear_bootstrap_recovery(
        &self,
        dest_table: &str,
        source_id: &str,
        extra_source_ids: &[String],
    ) -> Result<()> {
        self.clear_bootstrap_recovery_fenced(dest_table, source_id, extra_source_ids, None)
            .await
    }

    pub(crate) async fn clear_bootstrap_recovery_fenced(
        &self,
        dest_table: &str,
        source_id: &str,
        extra_source_ids: &[String],
        epoch_lease: Option<&crate::ice_marker::EpochLease>,
    ) -> Result<()> {
        self.store
            .clear_bootstrap_recovery_fenced(dest_table, source_id, extra_source_ids, epoch_lease)
            .await
    }

    pub(crate) async fn inspect_group_run_markers(
        &self,
        dest_tables: &[&str],
        run: &crate::naming::RunId,
    ) -> Result<crate::sink::iceberg::GroupMarkerScan> {
        self.store.inspect_group_run_markers(dest_tables, run).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn execute_group_takeover<CheckWm, DropSlot, DropFut>(
        &self,
        run: &crate::naming::RunId,
        holder: String,
        existing_tables: Vec<(String, crate::sink::iceberg::LoadedTable)>,
        dead_markers: Vec<crate::sink::iceberg::DeadMarker>,
        my_epoch: u64,
        fence_signal: crate::ice_marker::FenceSignal,
        check_complete_watermarks: CheckWm,
        drop_old_slot: DropSlot,
    ) -> Result<crate::sink::iceberg::TakeoverOutcome>
    where
        CheckWm: FnOnce(
            &std::collections::HashMap<String, crate::sink::iceberg::LoadedTable>,
        ) -> Result<bool>,
        DropSlot: FnOnce() -> DropFut,
        DropFut: std::future::Future<Output = Result<()>>,
    {
        self.store
            .execute_group_takeover(
                run,
                holder,
                existing_tables,
                dead_markers,
                my_epoch,
                fence_signal,
                check_complete_watermarks,
                drop_old_slot,
            )
            .await
    }

    pub(crate) async fn start_group_markers(
        &self,
        run: &crate::naming::RunId,
        lease: crate::ice_marker::EpochLease,
        fence_signal: crate::ice_marker::FenceSignal,
        existing_tables: &[(String, crate::sink::iceberg::LoadedTable)],
    ) -> Result<std::sync::Arc<crate::sink::iceberg::GroupMarkerHandle>> {
        self.store
            .start_group_markers(run, lease, fence_signal, existing_tables)
            .await
    }

    pub(crate) async fn cleanup_stale_markers_on_resume_pending(
        &self,
        dest_tables: &[&str],
        run: &crate::naming::RunId,
    ) {
        self.store
            .cleanup_stale_markers_on_resume_pending(dest_tables, run)
            .await;
    }

    pub(crate) fn seed_meta_cache(
        &self,
        tables: std::collections::HashMap<String, crate::sink::iceberg::LoadedTable>,
    ) {
        self.store.seed_meta_cache(tables);
    }

    pub(crate) async fn user_columns(&self, dest_table: &str) -> Result<Option<Vec<String>>> {
        let Some(loaded) = self.store.load_table_cached(dest_table).await? else {
            return Ok(None);
        };
        let cols: Vec<String> = loaded
            .metadata
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.clone())
            .filter(|c| !c.starts_with("_apitap_"))
            .collect();
        Ok((!cols.is_empty()).then_some(cols))
    }

    /// The bootstrap's replace just created the table (and cleared every
    /// apitap watermark property): nothing to add, and no snapshot — the data
    /// is already committed. The unit's close stamps the slot's LSN. Refused
    /// here if the key cannot be an equality delete's (single column, integer
    /// or text/uuid).
    pub(crate) async fn bootstrap_finish(
        &self,
        dest_table: &str,
        pk_cols: &[String],
    ) -> Result<()> {
        let pks = check_pk_non_empty(pk_cols)?;
        // Drop any pre-bootstrap `None` cached before Mode::Replace created
        // the table, then load once (warming the cache for `close_unit`'s
        // watermark commit).
        self.store.invalidate_table(dest_table);
        if let Some(loaded) = self.store.load_table_cached(dest_table).await? {
            use iceberg::spec::{PrimitiveType, Type as IceType};
            let fields = loaded.metadata.current_schema().as_struct().fields();
            for pk in pks {
                if let Some(f) = fields.iter().find(|f| &f.name == pk) {
                    if !matches!(
                        f.field_type.as_ref(),
                        IceType::Primitive(
                            PrimitiveType::Int
                                | PrimitiveType::Long
                                | PrimitiveType::String
                                | PrimitiveType::Decimal {
                                    precision: 1..=38,
                                    scale: 0,
                                }
                        )
                    ) {
                        return Err(Error::InvalidInput(format!(
                            "log_based: primary key '{pk}' has iceberg type {} — iceberg \
                             equality deletes support integer, decimal(p,0), text/varchar and uuid keys",
                            f.field_type
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// Render one collapsed window for one table and stage it in the unit,
    /// whose close commits it WITH its watermark as ONE catalog commit.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn apply(
        &self,
        u: &mut IceUnit<'_>,
        dest_table: &str,
        qualified_src: &str,
        w: Option<&TableWindow<Collapsed>>,
        binary: bool,
        id: &WindowId,
        source_id: &str,
        src: Option<&Source<'_>>,
    ) -> Result<(u64, Watermark)> {
        apply_unit(u, dest_table, qualified_src, w, binary, id, source_id, src).await
    }
}

/// Render one collapsed window for one table — final row images as a data
/// file, every touched key as a delete — stage it in the unit, and name the
/// watermark its close commits it with. A window with nothing to write stages
/// nothing, and its close commits the watermark alone. `qualified_src` names
/// the source table the TOAST refetch reads.
#[allow(clippy::too_many_arguments)]
async fn apply_unit(
    u: &mut IceUnit<'_>,
    dest_table: &str,
    qualified_src: &str,
    w: Option<&TableWindow<Collapsed>>,
    binary: bool,
    id: &WindowId,
    source_id: &str,
    src: Option<&Source<'_>>,
) -> Result<(u64, Watermark)> {
    let set = |rows: u64| Watermark::Set {
        table: dest_table.to_string(),
        source_id: source_id.to_string(),
        lsn: id.end(),
        rows,
    };
    let Some(w) = w else {
        // Foreign-table traffic only: nothing for our table, still advance.
        return Ok((0, set(0)));
    };
    let (c, l) = (w.body(), w.layout());
    let (wal_cols, oids, wal_delivered) = (l.cols(), l.oids(), l.delivered());
    let pk_cols = check_pk_non_empty(l.key_cols())?;
    let pk_indices = l.key_idx();
    let pk_oids: Vec<u32> = pk_indices.iter().map(|&i| oids[i]).collect();
    let is_mysql = oids.iter().all(|&o| o == 0);

    let bound = u.bind(dest_table, wal_cols, oids, wal_delivered).await?;

    #[derive(Clone, Copy)]
    enum DeleteKeyKind {
        Int,
        Text,
        Dec(u32),
    }

    let mut key_kinds = Vec::with_capacity(pk_indices.len());
    for ((&pk_i, pk), &pk_oid) in pk_indices.iter().zip(pk_cols.iter()).zip(pk_oids.iter()) {
        let kind = if pk_oid == 0 {
            match &bound.delivered()[pk_i] {
                Delivered::Int { .. } => DeleteKeyKind::Int,
                Delivered::Decimal { p, s: 0 } if (1..=38).contains(p) => {
                    DeleteKeyKind::Dec(crate::wire::bqparquet::decimal_ps(*p, 0).0)
                }
                Delivered::Text | Delivered::Uuid => DeleteKeyKind::Text,
                other => {
                    return Err(Error::InvalidInput(format!(
                        "log_based: primary key '{pk}' ({other:?}) cannot be an iceberg \
                         equality-delete key — integer, decimal(p,0), text/varchar and uuid keys are supported"
                    )))
                }
            }
        } else {
            match pk_oid {
                20 | 21 | 23 => DeleteKeyKind::Int,
                25 | 1042 | 1043 | 19 | 2950 => DeleteKeyKind::Text,
                other => {
                    return Err(Error::InvalidInput(format!(
                        "log_based: primary key '{pk}' has type oid {other} — iceberg \
                         equality deletes support integer, text/varchar and uuid keys"
                    )))
                }
            }
        };
        key_kinds.push(kind);
    }

    let make_del_cols = |cap: usize| -> Vec<DeleteCol> {
        key_kinds
            .iter()
            .map(|&kind| match kind {
                DeleteKeyKind::Int => DeleteCol::Int(Vec::with_capacity(cap)),
                DeleteKeyKind::Text => DeleteCol::Text(Vec::with_capacity(cap)),
                DeleteKeyKind::Dec(precision) => DeleteCol::Dec {
                    precision,
                    vals: Vec::with_capacity(cap),
                },
            })
            .collect()
    };

    // Fast path (`c.residue.is_empty()` — 99.99% of windows): `Collapser::finish`
    // already resolved every surviving row into `c.upserts` (each key once) and
    // every delete-only key into `c.deletes.without_live_upserts()` (disjoint,
    // each once). Skip `resolve_window` (`HashMap` + `Tuple::to_cells` clones)
    // and push both binary PG tuples (`push_pg_tuple`) and text/MySQL tuples
    // (`push_text_tuple`) straight into `ParquetEncoder` with zero intermediate
    // `PgCopyBinary` buffer.
    let (delete_cols, data) = if c.residue.is_empty() {
        let mut del_cols = if !c.truncate {
            let cap = c.upserts.len() + c.deletes.without_live_upserts().len();
            make_del_cols(cap)
        } else {
            Vec::new()
        };
        if !c.truncate {
            for row in &c.upserts {
                for (ki, (&pk_i, &pk_oid)) in pk_indices.iter().zip(pk_oids.iter()).enumerate() {
                    let Some(Cellv::Text(k)) = row.get(pk_i) else {
                        return Err(Error::Transfer(
                            "log_based: missing/NULL primary key in collapsed upsert".into(),
                        ));
                    };
                    push_delete_key_col(k, pk_oid, binary, &mut del_cols[ki])?;
                }
            }
            for key in c.deletes.without_live_upserts() {
                for (ki, &pk_oid) in pk_oids.iter().enumerate() {
                    push_delete_key_col(key[ki].as_slice(), pk_oid, binary, &mut del_cols[ki])?;
                }
            }
        }

        let n_rows = c.upserts.len() as u64;
        let data = if n_rows > 0 {
            let mut enc = ParquetEncoder::new_ext(
                wal_cols.to_vec(),
                bound.delivered().to_vec(),
                None,
                Some(bound.field_ids().to_vec()),
                None,
                RowGroup::cdc_window(),
                crate::wire::bqparquet::ParquetLane::Iceberg,
            )?;
            enc.require(bound.field_required());
            enc.int_delta(u.int_delta());
            if binary {
                for row in &c.upserts {
                    enc.push_pg_tuple(row)?;
                }
            } else {
                for row in &c.upserts {
                    enc.push_text_tuple(row, is_mysql)?;
                }
            }
            enc.finish_file()?;
            let stats = enc.take_file_stats();
            let mut bytes = enc.out.take_all();
            drop(enc);
            if bytes.capacity() > bytes.len() + (256 << 10) {
                bytes.shrink_to_fit();
            }
            Some((bytes, n_rows, stats))
        } else {
            None
        };
        (del_cols, data)
    } else {
        // Residue path (unchanged-TOAST updates): when the stream arrived in
        // binary send format, render it into PG text first so `resolve_window`
        // and `src.refetch_masked` (which queries `::text`) operate on uniform
        // text cells.
        let rendered;
        let w_text = if binary {
            rendered = window_binary_to_text(dest_table, w)?;
            &rendered
        } else {
            w
        };
        let src = src.ok_or_else(|| {
            Error::Transfer(
                "log_based: unchanged-TOAST residue requires a Postgres source pool".into(),
            )
        })?;
        let mut r = resolve_window(w_text);
        src.refetch_masked(&mut r, qualified_src, pk_cols, wal_cols, oids)
            .await?;

        let mut del_cols = if !c.truncate {
            make_del_cols(0)
        } else {
            Vec::new()
        };
        if !c.truncate {
            for (key, _) in r.rows() {
                for (ki, &pk_oid) in pk_oids.iter().enumerate() {
                    push_delete_key_col(key[ki].as_slice(), pk_oid, false, &mut del_cols[ki])?;
                }
            }
        }

        let n_rows = r
            .rows()
            .filter(|(_, image)| !matches!(image, Image::Delete))
            .count() as u64;
        let data = if n_rows > 0 {
            let mut enc = ParquetEncoder::new_ext(
                wal_cols.to_vec(),
                bound.delivered().to_vec(),
                None,
                Some(bound.field_ids().to_vec()),
                None,
                RowGroup::cdc_window(),
                crate::wire::bqparquet::ParquetLane::Iceberg,
            )?;
            enc.require(bound.field_required());
            enc.int_delta(u.int_delta());
            for (_, image) in r.rows() {
                let row: &[Cell] = match image {
                    Image::Row(row) => row,
                    Image::Delete => continue,
                    Image::Masked { .. } => {
                        return Err(Error::Transfer(
                            "log_based: unchanged-TOAST cell survived the refetch — bug".into(),
                        ))
                    }
                };
                enc.push_text_cells(row, is_mysql)?;
            }
            enc.finish_file()?;
            let stats = enc.take_file_stats();
            let mut bytes = enc.out.take_all();
            drop(enc);
            if bytes.capacity() > bytes.len() + (256 << 10) {
                bytes.shrink_to_fit();
            }
            Some((bytes, n_rows, stats))
        } else {
            None
        };
        (del_cols, data)
    };

    let any_deletes = delete_cols.first().is_some_and(|col| col.len() > 0);
    if data.is_none() && !any_deletes && !c.truncate {
        // Nothing materialized (aborted transactions only): the close
        // advances the watermark alone.
        return Ok((c.events, set(c.events)));
    }
    u.stage(
        dest_table,
        bound,
        pk_indices.to_vec(),
        CdcWindow {
            data,
            delete_cols,
            truncate: c.truncate,
            end_lsn: id.end(),
        },
    )?;
    Ok((c.events, set(c.events)))
}

// ── residue resolution ──────────────────────────────────────────────────────
// `resolve_window` + `Image` live in `crate::logbased::resolve` (shared with the
// BigQuery apply path), and so does `Source`, the read-only handle Iceberg
// fills its leftover TOAST holes through.

// ── cell encoding ───────────────────────────────────────────────────────────

/// One WAL/binlog cell as a typed PgCopyBinary field — driven by the delivered
/// type instead of the extractor. When `is_mysql` is true, `Delivered::Bytes`
/// arrives as raw bytes (not Postgres `\x`-hex), `Delivered::DateTime { utc: true }`
/// arrives as naive UTC text without `+00`, and `Delivered::Bool` accepts `"1"`/`"0"`.
#[cfg(test)]
fn encode_cell(t: &[u8], d: &Delivered, is_mysql: bool, out: &mut Vec<u8>) -> Result<()> {
    match d {
        Delivered::Int { .. } => {
            let v: i64 = parse_int_key(t).or_else(|_| {
                text(t)?
                    .parse()
                    .map_err(|_| bad_cell(t, "integer"))
            })?;
            pgc::field(&v.to_be_bytes(), out);
        }
        Delivered::Float32 => {
            let v: f32 = text(t)?.parse().map_err(|_| bad_cell(t, "float4"))?;
            pgc::field(&v.to_be_bytes(), out);
        }
        Delivered::Float64 => {
            let v: f64 = text(t)?.parse().map_err(|_| bad_cell(t, "float8"))?;
            pgc::field(&v.to_be_bytes(), out);
        }
        // PG WAL renders t/f, PG refetch renders true/false, MySQL binlog renders 1/0.
        Delivered::Bool => match t {
            b"t" | b"true" => pgc::field(&[1], out),
            b"f" | b"false" => pgc::field(&[0], out),
            b"1" if is_mysql => pgc::field(&[1], out),
            b"0" if is_mysql => pgc::field(&[0], out),
            _ => return Err(bad_cell(t, "bool")),
        },
        Delivered::Decimal { .. } => pgc::numeric_field_from_str(text(t)?, out)?,
        Delivered::Date => {
            let unix_days = if let Some(days) = parse_iso_date_days(t) {
                days
            } else {
                let d = chrono::NaiveDate::parse_from_str(text(t)?, "%Y-%m-%d")
                    .map_err(|_| bad_cell(t, "date"))?;
                d.signed_duration_since(
                    chrono::NaiveDate::from_ymd_opt(1970, 1, 1).expect("epoch"),
                )
                .num_days() as i32
            };
            pgc::field(&(unix_days - pgc::PG_EPOCH_DAYS).to_be_bytes(), out);
        }
        Delivered::DateTime { utc } => {
            let s = if *utc {
                if is_mysql {
                    // MySQL binlog emits TIMESTAMP as naive UTC text without +00;
                    // strip an explicit UTC offset only if one is present.
                    t.strip_suffix(b"+00:00")
                        .or_else(|| t.strip_suffix(b"+00"))
                        .or_else(|| t.strip_suffix(b"Z"))
                        .unwrap_or(t)
                } else {
                    strip_utc_offset(t)?
                }
            } else {
                t
            };
            let unix_us = if let Some(us) = parse_iso_ts_micros(s) {
                us
            } else {
                let dt = chrono::NaiveDateTime::parse_from_str(text(s)?, "%Y-%m-%d %H:%M:%S%.f")
                    .map_err(|_| bad_cell(t, "timestamp"))?;
                dt.and_utc().timestamp_micros()
            };
            let pg_us = unix_us - pgc::PG_EPOCH_MICROS;
            pgc::field(&pg_us.to_be_bytes(), out);
        }
        Delivered::Uuid => {
            let u = uuid::Uuid::parse_str(text(t)?).map_err(|_| bad_cell(t, "uuid"))?;
            pgc::field(u.as_bytes(), out);
        }
        Delivered::Json => pgc::jsonb_field(t, out),
        Delivered::Text => pgc::field(t, out),
        Delivered::Bytes => {
            if is_mysql {
                pgc::field(t, out);
            } else {
                pgc::field(&decode_bytea(t)?, out);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[inline]
fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let m64 = m as u64;
    let doy = (153 * (if m64 > 2 { m64 - 3 } else { m64 + 9 }) + 2) / 5 + d as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

#[cfg(test)]
#[inline]
fn parse_u32_digits(b: &[u8]) -> Option<u32> {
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

#[cfg(test)]
#[inline]
fn parse_iso_date_days(b: &[u8]) -> Option<i32> {
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let y = parse_u32_digits(&b[0..4])? as i64;
    let m = parse_u32_digits(&b[5..7])?;
    let d = parse_u32_digits(&b[8..10])?;
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    i32::try_from(days_from_civil(y, m, d)).ok()
}

#[cfg(test)]
#[inline]
fn parse_iso_ts_micros(b: &[u8]) -> Option<i64> {
    if b.len() < 19
        || b[4] != b'-'
        || b[7] != b'-'
        || (b[10] != b' ' && b[10] != b'T')
        || b[13] != b':'
        || b[16] != b':'
    {
        return None;
    }
    let y = parse_u32_digits(&b[0..4])? as i64;
    let m = parse_u32_digits(&b[5..7])?;
    let d = parse_u32_digits(&b[8..10])?;
    let hh = parse_u32_digits(&b[11..13])?;
    let mm = parse_u32_digits(&b[14..16])?;
    let ss = parse_u32_digits(&b[17..19])?;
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
    let days = days_from_civil(y, m, d);
    let secs = hh as i64 * 3600 + mm as i64 * 60 + ss as i64;
    days.checked_mul(86_400)?
        .checked_add(secs)?
        .checked_mul(1_000_000)?
        .checked_add(micros)
}

#[inline]
fn push_delete_key_col(
    k: &[u8],
    pk_oid: u32,
    binary: bool,
    out: &mut DeleteCol,
) -> Result<()> {
    match out {
        DeleteCol::Int(del_ints) => {
            let v = if binary {
                parse_binary_int_key(k, pk_oid)?
            } else {
                parse_int_key(k)?
            };
            del_ints.push(v);
        }
        DeleteCol::Text(del_texts) => {
            if binary && pk_oid == 2950 {
                let u = uuid::Uuid::from_slice(k)
                    .map_err(|_| Error::Transfer("log_based: invalid binary uuid key".into()))?;
                del_texts.push(u.hyphenated().to_string());
            } else {
                del_texts.push(
                    String::from_utf8(k.to_vec())
                        .map_err(|_| Error::Transfer("log_based: non-UTF8 key value".into()))?,
                );
            }
        }
        DeleteCol::Dec { precision, vals } => {
            if binary {
                return Err(Error::Transfer(
                    "log_based: binary decimal primary key not supported on iceberg delete lane"
                        .into(),
                ));
            }
            vals.push(parse_decimal_int_key(k, *precision)?);
        }
    }
    Ok(())
}

/// Parse a whole-number decimal primary key (e.g. MySQL `BIGINT UNSIGNED` up to
/// `18446744073709551615` for `decimal(20, 0)`) into exact `i128` without `i64` overflow.
fn parse_decimal_int_key(k: &[u8], precision: u32) -> Result<i128> {
    let s = std::str::from_utf8(k)
        .map_err(|_| Error::Transfer("log_based: non-UTF8 decimal key value".into()))?
        .trim();
    let v: i128 = s.parse().map_err(|_| {
        Error::Transfer(format!(
            "log_based: invalid whole-number decimal key '{s}'"
        ))
    })?;
    if precision < 38 {
        let limit = 10i128.pow(precision);
        if v <= -limit || v >= limit {
            return Err(Error::Transfer(format!(
                "log_based: decimal key '{s}' exceeds precision {precision}"
            )));
        }
    }
    Ok(v)
}

#[inline]
fn parse_binary_int_key(k: &[u8], oid: u32) -> Result<i64> {
    match (oid, k.len()) {
        (21, 2) => Ok(i16::from_be_bytes([k[0], k[1]]) as i64),
        (23, 4) => Ok(i32::from_be_bytes([k[0], k[1], k[2], k[3]]) as i64),
        (20, 8) => Ok(i64::from_be_bytes([
            k[0], k[1], k[2], k[3], k[4], k[5], k[6], k[7],
        ])),
        _ => Err(Error::Transfer(format!(
            "log_based: binary integer key (oid {oid}) had unexpected length {}",
            k.len()
        ))),
    }
}

/// Convert a binary-mode collapsed window into PG text cells for the rare
/// `UnchangedToast` residue path (`resolve_window` + `refetch_masked`).
fn window_binary_to_text(
    table: &str,
    w: &TableWindow<Collapsed>,
) -> Result<TableWindow<Collapsed>> {
    use crate::wire::pgbindec;
    use crate::wire::pgoutput::CellR;
    let (c, l) = (w.body(), w.layout());
    let oids = l.oids();
    let key_oids: Vec<u32> = l.key_idx().iter().map(|&i| oids[i]).collect();

    let render_key = |k: &Key| -> Result<Key> {
        k.iter()
            .zip(key_oids.iter())
            .map(|(raw, &oid)| {
                let mut out = Vec::with_capacity(raw.len().max(16));
                pgbindec::render(oid, raw, &mut out)?;
                Ok(out)
            })
            .collect()
    };
    let render_cells = |cells: &[Cell]| -> Result<Vec<Cell>> {
        cells
            .iter()
            .zip(oids.iter())
            .map(|(cell, &oid)| match cell {
                Cell::Null => Ok(Cell::Null),
                Cell::UnchangedToast => Ok(Cell::UnchangedToast),
                Cell::Text(raw) => {
                    let mut out = Vec::with_capacity(raw.len().max(16));
                    pgbindec::render(oid, raw, &mut out)?;
                    Ok(Cell::Text(bytes::Bytes::from(out)))
                }
            })
            .collect()
    };
    let render_tuple = |t: &Tuple| -> Result<Tuple> {
        let mut frame = Vec::with_capacity(t.frame.len());
        let mut cells = Vec::with_capacity(t.len());
        for (cell, &oid) in t.views().zip(oids.iter()) {
            match cell {
                Cellv::Null => cells.push(CellR::Null),
                Cellv::UnchangedToast => cells.push(CellR::UnchangedToast),
                Cellv::Text(raw) => {
                    let start = frame.len() as u32;
                    pgbindec::render(oid, raw, &mut frame)?;
                    cells.push(CellR::Text(start, frame.len() as u32 - start));
                }
            }
        }
        Ok(Tuple::from_rendered(frame, cells))
    };

    let del_keys: Vec<Key> = c.deletes.iter().map(render_key).collect::<Result<_>>()?;
    let deletes = DeleteSet::from_partitioned(del_keys, c.deletes.no_upsert_len());
    let upserts: Vec<Tuple> = c.upserts.iter().map(render_tuple).collect::<Result<_>>()?;
    let residue: Vec<ResidueOp> = c
        .residue
        .iter()
        .map(|op| match op {
            ResidueOp::MaskedUpdate { key, row } => Ok(ResidueOp::MaskedUpdate {
                key: render_key(key)?,
                row: render_cells(row)?,
            }),
            ResidueOp::Upsert { row } => Ok(ResidueOp::Upsert {
                row: render_cells(row)?,
            }),
            ResidueOp::Delete { key } => Ok(ResidueOp::Delete {
                key: render_key(key)?,
            }),
            ResidueOp::Rekey {
                old_key,
                new_key,
                row,
            } => Ok(ResidueOp::Rekey {
                old_key: render_key(old_key)?,
                new_key: render_key(new_key)?,
                row: render_cells(row)?,
            }),
        })
        .collect::<Result<_>>()?;

    TableWindow::seal(
        table,
        w.layout_arc(),
        Collapsed {
            deletes,
            upserts,
            residue,
            residue_at: c.residue_at.clone(),
            truncate: c.truncate,
            events: c.events,
        },
    )
}

#[cfg(test)]
fn text(t: &[u8]) -> Result<&str> {
    std::str::from_utf8(t).map_err(|_| Error::Transfer("log_based: non-UTF8 text cell".into()))
}

#[cfg(test)]
fn bad_cell(t: &[u8], what: &str) -> Error {
    Error::Transfer(format!(
        "log_based: {what} value '{}' didn't parse for the iceberg lane",
        String::from_utf8_lossy(t)
    ))
}

fn parse_int_key(k: &[u8]) -> Result<i64> {
    std::str::from_utf8(k)
        .ok()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or_else(|| {
            Error::Transfer(format!(
                "log_based: integer key '{}' didn't parse",
                String::from_utf8_lossy(k)
            ))
        })
}

/// Everything that reaches the catalog. See the module doc.
mod store {
    use super::bare;
    use crate::error::{Error, Result};
    use crate::guard::GuardStore;
    use crate::lease::{Fence, LeaseStore, Watermark};
    use crate::plan::Delivered;
    use crate::sink::iceberg::{
        cdc_bind_delivered_from_meta, cdc_bind_or_evolve, cdc_bootstrap_pending_from_meta,
        cdc_clear_bootstrap_recovery_with_epoch, cdc_clear_watermark, cdc_load_table,
        cdc_needs_schema_evolution, cdc_remove_bootstrap_pending_with_epoch,
        cdc_set_watermarks_with_props, cdc_state_from_meta, cdc_watermark_and_rows_from_meta,
        CdcBound, CdcWindow, IcebergConn, LoadedTable, UploadedCdcWindow,
    };
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    /// Maximum windows buffered per table before auto-flushing a batched commit
    /// checkpoint (caps manifest-list size and bounded drain latency).
    const MAX_BATCH_WINDOWS: usize = 64;

    /// The one `Unguarded` store. Its lease side is bookkeeping with no I/O:
    /// nothing is written, nothing can be claimed, and every key a run opened
    /// stays that run's until it ends.
    pub(crate) struct IceStore {
        conn: IcebergConn,
        /// The keys each run opened. The tenure's keeper asks which of its keys
        /// are still unclaimed and stops the run over any it does not hear back,
        /// so an unguarded store answers with every one — never with nothing.
        opened: std::sync::Mutex<HashMap<String, Vec<String>>>,
        /// When each (table, source) last had its watermark stamped while it
        /// had no traffic — see `close_unit`.
        idle_stamped: std::sync::Mutex<HashMap<(String, String), std::time::Instant>>,
        /// Per-table `LoadedTable` cache (`TableMetadata` + vended credentials)
        /// keyed by bare table name with a 20-minute TTL (safely below 60-min
        /// AWS STS / GCP OAuth2 vended-cred expiry) so consecutive CDC windows
        /// reuse freshly committed `TableMetadata` with zero extra catalog GETs.
        meta_cache: std::sync::Mutex<HashMap<String, (Option<LoadedTable>, std::time::Instant)>>,
        /// When enabled during a `log_based` drain, `close_unit` uploads each
        /// window's Parquet files immediately (dropping byte buffers right away)
        /// and queues lightweight `UploadedCdcWindow` metadata for a single
        /// batched Iceberg REST `AddSnapshot` commit on drain completion.
        batch_commits: AtomicBool,
        pending_batches: tokio::sync::Mutex<HashMap<String, (CdcBound, Vec<UploadedCdcWindow>)>>,
        /// Deferred props-only watermarks for idle tables (keyed by bare table ->
        /// source_id -> `(raw_table, watermark, rows)`), flushed on drain completion so
        /// every group member reaches `last_end` before the Postgres slot advances.
        pending_watermarks: tokio::sync::Mutex<
            HashMap<String, std::collections::BTreeMap<String, (String, String, u64)>>,
        >,
        /// Minimum durably committed watermark per `(bare_table, source_id)` in a
        /// seeded Postgres slot group, used to clamp `standby_status` LSNs.
        durable_watermarks: std::sync::Mutex<HashMap<(String, String), u64>>,
    }

    /// Vended credential cache TTL: 20 min is well under AWS STS / GCP OAuth2
    /// 60 min lifetime, so warm CDC windows skip `GET /tables/{t}` safely and
    /// still refresh vended credentials well before expiry.
    const VENDED_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(20 * 60);

    /// How often an idle member's watermark property is re-stamped. Every
    /// window wrote one before: a catalog commit (a new metadata.json and two
    /// round trips) per idle table per window, growing its metadata log for
    /// nothing (P2, R2-24b). A skipped stamp is safe: a window that carried no
    /// change for the table replays nothing for it on resume.
    const IDLE_STAMP_EVERY: std::time::Duration = std::time::Duration::from_secs(60);

    /// A table conformed against a window's column layout: what the apply body
    /// encodes with. Only the unit can commit to it.
    pub(crate) struct Bound(CdcBound);

    impl Bound {
        pub(crate) fn delivered(&self) -> &[Delivered] {
            &self.0.delivered
        }

        pub(crate) fn field_ids(&self) -> &[i32] {
            &self.0.field_ids
        }

        pub(crate) fn field_required(&self) -> &[bool] {
            &self.0.field_required
        }
    }

    struct Staged {
        table: String,
        bound: CdcBound,
        pk_indices: Vec<usize>,
        window: CdcWindow,
    }

    /// One unit: at most one rendered window, waiting for its watermark.
    /// Nothing reaches the table until the close.
    pub(crate) struct IceUnit<'a> {
        s: &'a IceStore,
        staged: Option<Staged>,
        /// Extra raw table properties (e.g. `apitap.bootstrap-pending.<sid>`)
        /// committed in the exact same `commit_table_meta` POST as the unit's
        /// watermark marks.
        raw_props: Vec<(String, String, String)>,
        /// Optional `apitap.epoch` lease set ONLY for CDC initial bootstrap
        /// finish (`None` on steady-state CDC drain).
        epoch_lease: Option<crate::ice_marker::EpochLease>,
    }

    impl IceUnit<'_> {
        /// The destination URL's `int_encoding=delta` opt-in.
        pub(crate) fn int_delta(&self) -> bool {
            self.s.conn.int_delta
        }

        pub(crate) fn set_epoch_lease(&mut self, lease: crate::ice_marker::EpochLease) {
            self.epoch_lease = Some(lease);
        }

        /// Stage a raw table property to ride the same `commit_table_meta` POST
        /// as this unit's props-only watermark commit.
        pub(crate) fn stage_raw_prop(&mut self, dest_table: &str, key: String, value: String) {
            self.raw_props
                .push((bare(dest_table).to_string(), key, value));
        }

        /// Load the table and conform (or automatically evolve) it to the
        /// window's columns (reusing the store's per-table `TableMetadata`
        /// cache when warm). Flushes any pending batched windows for this table
        /// BEFORE committing a mid-drain schema evolution so old-schema files
        /// land under the old `schema_id`.
        pub(crate) async fn bind(
            &self,
            dest_table: &str,
            wal_cols: &[String],
            oids: &[u32],
            wal_delivered: &[Option<Delivered>],
        ) -> Result<Bound> {
            let t = bare(dest_table);
            let mut meta = self
                .s
                .load_table_cached(dest_table)
                .await?
                .ok_or_else(|| {
                    Error::Transfer(format!(
                        "log_based: iceberg table '{t}' has a watermark but is GONE — \
                         dropped? The state went with it; the next run re-bootstraps"
                    ))
                })?;
            if cdc_needs_schema_evolution(&meta, wal_cols, oids, wal_delivered)? {
                self.s.flush_table_pending(dest_table).await?;
                meta = self
                    .s
                    .load_table_cached(dest_table)
                    .await?
                    .ok_or_else(|| {
                        Error::Transfer(format!(
                            "log_based: iceberg table '{t}' vanished before schema evolution"
                        ))
                    })?;
            }
            let (bound, evolved_meta) =
                cdc_bind_or_evolve(&self.s.conn, t, meta, wal_cols, oids, wal_delivered).await?;
            if evolved_meta.is_some() {
                self.s.update_cached_meta(dest_table, evolved_meta);
            }
            Ok(Bound(bound))
        }

        /// Bind the cached `TableMetadata` against explicit `(cols, delivered)`
        /// for consistent-snapshot catch-up (`mysnap`).
        pub(crate) async fn raw_bind_delivered(
            &self,
            dest_table: &str,
            cols: &[String],
            delivered: Vec<Delivered>,
        ) -> Result<CdcBound> {
            let t = bare(dest_table);
            let meta = self
                .s
                .load_table_cached(dest_table)
                .await?
                .ok_or_else(|| {
                    Error::Transfer(format!(
                        "log_based: iceberg table '{t}' has a watermark but is GONE — \
                         dropped? The state went with it; the next run re-bootstraps"
                    ))
                })?;
            cdc_bind_delivered_from_meta(&self.s.conn, t, meta, cols, delivered)
        }

        /// Hold a rendered window for the close, which commits it and its
        /// watermark as one snapshot (or uploads & queues it in batched mode).
        pub(crate) fn stage(
            &mut self,
            dest_table: &str,
            b: Bound,
            pk_indices: Vec<usize>,
            window: CdcWindow,
        ) -> Result<()> {
            if let Some(s) = &self.staged {
                return Err(Error::Transfer(format!(
                    "internal: {dest_table}: a second window staged in one unit (it holds {})",
                    s.table
                )));
            }
            self.staged = Some(Staged {
                table: dest_table.to_string(),
                bound: b.0,
                pk_indices,
                window,
            });
            Ok(())
        }
    }

    /// The mark a staged window commits with: the `Set` naming its table. A
    /// `Clear`, or another table's `Set`, never carries it.
    pub(super) fn carrier(staged: &str, marks: &[Watermark]) -> Option<usize> {
        marks
            .iter()
            .position(|m| matches!(m, Watermark::Set { table, .. } if bare(table) == bare(staged)))
    }

    /// The guard of a destination that has none: announces nothing, sees
    /// nothing, holds no lease. Iceberg's claims live in object storage under
    /// the table's location, which only the bulk sink resolves; an Iceberg CDC
    /// bootstrap rides that sink, so the expensive half is guarded, and the
    /// incremental windows are not (stated in usage.md).
    pub(crate) struct Unguarded;

    #[async_trait::async_trait]
    impl GuardStore for Unguarded {
        fn limit(&self) -> usize {
            crate::naming::ROOMY
        }
        fn dest_label(&self, bare: &str) -> String {
            bare.to_string()
        }
        async fn list(
            &self,
            _bare: &str,
            _kinds: &[crate::naming::Artifact],
        ) -> Result<Vec<crate::guard::Listed>> {
            Ok(Vec::new())
        }
        async fn create_marker(&self, _raw: &str) -> Result<()> {
            Ok(())
        }
        async fn drop_object(&self, _raw: &str) -> Result<()> {
            Ok(())
        }
        async fn lease_get(&self, _key: &str, _token: &str) -> Result<Option<crate::lease::Lease>> {
            Ok(None)
        }
        async fn lease_claim(&self, _key: &str, _token: &str) -> Result<crate::guard::Claim> {
            Ok(crate::guard::Claim::Absent)
        }
        async fn lease_close(&self, _proof: crate::guard::Released) {}
    }

    impl IceStore {
        pub(crate) async fn connect(url: &str) -> Result<Self> {
            Ok(Self {
                conn: IcebergConn::parse(url).await?,
                opened: Default::default(),
                idle_stamped: Default::default(),
                meta_cache: Default::default(),
                batch_commits: AtomicBool::new(false),
                pending_batches: tokio::sync::Mutex::new(HashMap::new()),
                pending_watermarks: tokio::sync::Mutex::new(HashMap::new()),
                durable_watermarks: Default::default(),
            })
        }

        pub(crate) fn set_batch_commits(&self, on: bool) {
            self.batch_commits.store(on, Ordering::Release);
        }

        pub(crate) fn is_batch_commits(&self) -> bool {
            self.batch_commits.load(Ordering::Acquire)
        }

        pub(crate) fn seed_durable_watermarks<'a>(
            &self,
            entries: impl IntoIterator<Item = (&'a str, &'a str, u64)>,
        ) {
            let mut map = self.durable_watermarks.lock().expect("durable watermarks");
            map.clear();
            for (dest_table, source_id, lsn) in entries {
                map.insert((bare(dest_table).to_string(), source_id.to_string()), lsn);
            }
        }

        pub(crate) fn clamp_slot_lsn(&self, candidate: u64) -> u64 {
            let map = self.durable_watermarks.lock().expect("durable watermarks");
            map.values()
                .copied()
                .min()
                .map_or(candidate, |floor| candidate.min(floor))
        }

        fn record_durable_watermark(&self, bare_table: &str, source_id: &str, lsn: u64) {
            let mut map = self.durable_watermarks.lock().expect("durable watermarks");
            if let Some(v) = map.get_mut(&(bare_table.to_string(), source_id.to_string())) {
                *v = (*v).max(lsn);
            }
        }

        fn record_batch_durable(&self, bare_table: &str, marks: &[(String, u64)]) {
            let mut map = self.durable_watermarks.lock().expect("durable watermarks");
            for (sid, lsn) in marks {
                if let Some(v) = map.get_mut(&(bare_table.to_string(), sid.clone())) {
                    *v = (*v).max(*lsn);
                }
            }
        }

        pub(crate) async fn has_pending_commits(&self) -> bool {
            !self.pending_batches.lock().await.is_empty()
                || !self.pending_watermarks.lock().await.is_empty()
        }

        /// Commit any queued pre-uploaded windows (and/or deferred idle watermarks)
        /// for `dest_table` in ONE REST POST.
        pub(crate) async fn flush_table_pending(&self, dest_table: &str) -> Result<()> {
            let bt = bare(dest_table).to_string();
            let entry = self.pending_batches.lock().await.remove(&bt);
            let wm_entry = self.pending_watermarks.lock().await.remove(&bt);
            if let Some((bound, mut windows)) = entry {
                if !windows.is_empty() {
                    if let Some(wm_map) = wm_entry {
                        fold_pending_wm_into_windows(&mut windows, wm_map);
                    }
                    let marks = collect_window_marks(&windows);
                    return match bound.cdc_commit_batch(windows).await {
                        Ok(new_meta) => {
                            self.update_cached_meta(&bt, new_meta);
                            self.record_batch_durable(&bt, &marks);
                            Ok(())
                        }
                        Err(e) => {
                            self.invalidate_table(&bt);
                            Err(e)
                        }
                    };
                }
            }
            if let Some(wm_map) = wm_entry {
                if !wm_map.is_empty() {
                    let batch: Vec<(String, String, String, u64)> = wm_map
                        .into_iter()
                        .map(|(sid, (rt, wm, r))| (rt, sid, wm, r))
                        .collect();
                    self.commit_set_batch(&bt, batch, &[], None).await?;
                }
            }
            Ok(())
        }

        /// Commit all queued pre-uploaded window batches and deferred idle
        /// watermarks across all tables (concurrently, up to 6 tables at once,
        /// 1 REST POST per table).
        pub(crate) async fn flush_pending_commits(&self) -> Result<()> {
            let mut drained_batches: Vec<(String, CdcBound, Vec<UploadedCdcWindow>)> = {
                let mut map = self.pending_batches.lock().await;
                map.drain().map(|(k, (b, ws))| (k, b, ws)).collect()
            };
            let mut drained_wms: HashMap<
                String,
                std::collections::BTreeMap<String, (String, String, u64)>,
            > = {
                let mut map = self.pending_watermarks.lock().await;
                map.drain().collect()
            };
            for (bt, _, windows) in &mut drained_batches {
                if let Some(wm_map) = drained_wms.remove(bt) {
                    if !windows.is_empty() {
                        fold_pending_wm_into_windows(windows, wm_map);
                    } else if !wm_map.is_empty() {
                        drained_wms.insert(bt.clone(), wm_map);
                    }
                }
            }
            drained_batches.retain(|(_, _, ws)| !ws.is_empty());
            drained_wms.retain(|_, m| !m.is_empty());
            if drained_batches.is_empty() && drained_wms.is_empty() {
                return Ok(());
            }
            use futures::stream::{self, StreamExt};
            let mut first_err = None;
            if !drained_batches.is_empty() {
                let results: Vec<(
                    String,
                    Vec<(String, u64)>,
                    Result<Option<iceberg::spec::TableMetadata>>,
                )> = stream::iter(drained_batches)
                    .map(|(bt, bound, windows)| async move {
                        let marks = collect_window_marks(&windows);
                        let r = bound.cdc_commit_batch(windows).await;
                        (bt, marks, r)
                    })
                    .buffer_unordered(6)
                    .collect()
                    .await;
                for (bt, marks, r) in results {
                    match r {
                        Ok(new_meta) => {
                            self.update_cached_meta(&bt, new_meta);
                            self.record_batch_durable(&bt, &marks);
                        }
                        Err(e) => {
                            self.invalidate_table(&bt);
                            if first_err.is_none() {
                                first_err = Some(e);
                            }
                        }
                    }
                }
            }
            if !drained_wms.is_empty() {
                let wm_jobs: Vec<(String, Vec<(String, String, String, u64)>)> = drained_wms
                    .into_iter()
                    .map(|(bt, m)| {
                        let batch = m
                            .into_iter()
                            .map(|(sid, (rt, wm, r))| (rt, sid, wm, r))
                            .collect();
                        (bt, batch)
                    })
                    .collect();
                let wm_results: Vec<Result<()>> = stream::iter(wm_jobs)
                    .map(|(bt, batch)| async move {
                        self.commit_set_batch(&bt, batch, &[], None).await
                    })
                    .buffer_unordered(6)
                    .collect()
                    .await;
                for r in wm_results {
                    if let Err(e) = r {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }
            match first_err {
                Some(e) => Err(e),
                None => Ok(()),
            }
        }

        /// Sweep all uncommitted pre-uploaded Parquet objects and drop deferred
        /// watermarks on drain error.
        pub(crate) async fn abort_pending_commits(&self) {
            self.pending_watermarks.lock().await.clear();
            let drained: Vec<(CdcBound, Vec<UploadedCdcWindow>)> = {
                let mut map = self.pending_batches.lock().await;
                map.drain().map(|(_, v)| v).collect()
            };
            for (bound, windows) in drained {
                bound.sweep_uploaded_windows(&windows).await;
            }
        }

        pub(crate) async fn load_table_cached(
            &self,
            dest_table: &str,
        ) -> Result<Option<LoadedTable>> {
            let k = bare(dest_table);
            if let Some((hit, loaded_at)) =
                self.meta_cache.lock().expect("meta cache").get(k).cloned()
            {
                if loaded_at.elapsed() < VENDED_CACHE_TTL {
                    return Ok(hit);
                }
            }
            let loaded = cdc_load_table(&self.conn, k).await?;
            self.meta_cache
                .lock()
                .expect("meta cache")
                .insert(k.to_string(), (loaded.clone(), std::time::Instant::now()));
            Ok(loaded)
        }

        pub(crate) fn update_cached_meta(
            &self,
            dest_table: &str,
            new_meta: Option<iceberg::spec::TableMetadata>,
        ) {
            let k = bare(dest_table);
            let mut cache = self.meta_cache.lock().expect("meta cache");
            if let Some(meta) = new_meta {
                if let Some((Some(existing), loaded_at)) = cache.get_mut(k) {
                    if loaded_at.elapsed() < VENDED_CACHE_TTL {
                        existing.metadata = meta;
                        return;
                    }
                }
            }
            cache.remove(k);
        }

        pub(crate) fn invalidate_table(&self, dest_table: &str) {
            self.meta_cache
                .lock()
                .expect("meta cache")
                .remove(bare(dest_table));
        }

        pub(crate) async fn preflight_bootstrap_location(
            &self,
            dest_tables: &[&str],
        ) -> Result<()> {
            let first_missing = {
                let cache = self.meta_cache.lock().expect("meta cache");
                dest_tables
                    .iter()
                    .map(|t| bare(t))
                    .find(|k| !matches!(cache.get(*k), Some((Some(_), _))))
                    .map(str::to_string)
            };
            if let Some(missing_t) = first_missing {
                self.conn.preflight_glue_location(&missing_t).await?;
            }
            Ok(())
        }

        pub(crate) async fn precheck_bootstrap_locks(
            &self,
            dest_tables: &[&str],
            run: &crate::naming::RunId,
        ) -> Result<()> {
            use futures::stream::StreamExt as _;
            let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
                dest_tables.iter().copied(),
            );
            let results: Vec<Result<()>> = futures::stream::iter(dest_tables.iter().copied())
                .map(|t| {
                    let conn = self.conn.clone();
                    let bt = bare(t).to_string();
                    let run = run.clone();
                    async move { crate::sink::iceberg::cdc_check_run_markers(&conn, &bt, &run).await }
                })
                .buffered(conc)
                .collect()
                .await;
            for r in results {
                r?;
            }
            Ok(())
        }

        pub(crate) async fn read_state(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<crate::naming::StateRow>> {
            let Some(loaded) = self.load_table_cached(dest_table).await? else {
                return Ok(None);
            };
            Ok(cdc_state_from_meta(&loaded.metadata, source_id))
        }

        /// Reads watermark and optional `bootstrap-pending` marker through the
        /// per-table metadata cache (`load_table_cached`) so healthy cycles pay
        /// zero extra catalog GETs beyond `3a2f860`.
        pub(crate) async fn read_bootstrap_member(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<(Option<crate::naming::CdcWatermark>, Option<String>)> {
            let k = bare(dest_table);
            let loaded = self.load_table_cached(dest_table).await?;
            parse_bootstrap_member(k, loaded, source_id)
        }

        /// Always fetches fresh table metadata from the catalog (bypassing and
        /// refreshing `meta_cache`). Used ONLY for the post-pause anti-race
        /// re-read before a Branch 2c re-copy.
        pub(crate) async fn read_bootstrap_member_fresh(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<(Option<crate::naming::CdcWatermark>, Option<String>)> {
            let k = bare(dest_table);
            let loaded = cdc_load_table(&self.conn, k).await?;
            self.meta_cache
                .lock()
                .expect("meta cache")
                .insert(k.to_string(), (loaded.clone(), std::time::Instant::now()));
            parse_bootstrap_member(k, loaded, source_id)
        }

        pub(crate) async fn remove_bootstrap_pending_fenced(
            &self,
            dest_table: &str,
            source_id: &str,
            epoch_lease: Option<&crate::ice_marker::EpochLease>,
        ) -> Result<()> {
            let bt = bare(dest_table);
            match cdc_remove_bootstrap_pending_with_epoch(&self.conn, bt, source_id, epoch_lease)
                .await
            {
                Ok(new_meta) => {
                    self.update_cached_meta(dest_table, new_meta);
                    Ok(())
                }
                Err(e) => {
                    self.invalidate_table(dest_table);
                    Err(e)
                }
            }
        }

        pub(crate) async fn compute_group_next_epoch(&self, dest_tables: &[&str]) -> Result<u64> {
            let bare_tables: Vec<&str> = dest_tables.iter().map(|t| bare(t)).collect();
            crate::sink::iceberg::compute_group_next_epoch(&self.conn, &bare_tables).await
        }

        #[allow(dead_code)]
        pub(crate) async fn fence_table_epoch(
            &self,
            dest_table: &str,
            lease: &crate::ice_marker::EpochLease,
        ) -> Result<()> {
            let bt = bare(dest_table);
            match crate::sink::iceberg::fence_table_epoch(&self.conn, bt, lease).await {
                Ok(loaded) => {
                    self.meta_cache
                        .lock()
                        .expect("meta cache")
                        .insert(bt.to_string(), (Some(loaded), std::time::Instant::now()));
                    Ok(())
                }
                Err(e) => {
                    self.invalidate_table(dest_table);
                    Err(e)
                }
            }
        }

        pub(crate) async fn clear_bootstrap_recovery_fenced(
            &self,
            dest_table: &str,
            source_id: &str,
            extra_source_ids: &[String],
            epoch_lease: Option<&crate::ice_marker::EpochLease>,
        ) -> Result<()> {
            let bt = bare(dest_table);
            {
                let mut pmap = self.pending_watermarks.lock().await;
                if let Some(m) = pmap.get_mut(bt) {
                    m.remove(source_id);
                    for extra in extra_source_ids {
                        m.remove(extra);
                    }
                    if m.is_empty() {
                        pmap.remove(bt);
                    }
                }
                let mut dmap = self.durable_watermarks.lock().expect("durable watermarks");
                dmap.remove(&(bt.to_string(), source_id.to_string()));
                for extra in extra_source_ids {
                    dmap.remove(&(bt.to_string(), extra.clone()));
                }
            }
            self.invalidate_table(dest_table);
            cdc_clear_bootstrap_recovery_with_epoch(
                &self.conn,
                bt,
                source_id,
                extra_source_ids,
                epoch_lease,
            )
            .await
        }

        pub(crate) async fn inspect_group_run_markers(
            &self,
            dest_tables: &[&str],
            run: &crate::naming::RunId,
        ) -> Result<crate::sink::iceberg::GroupMarkerScan> {
            let bare_tables: Vec<&str> = dest_tables.iter().map(|t| bare(t)).collect();
            crate::sink::iceberg::inspect_group_run_markers(
                &self.conn,
                &bare_tables,
                run,
                crate::ice_marker::global_proof_of_death(),
                std::time::Instant::now(),
            )
            .await
        }

        #[allow(clippy::too_many_arguments)]
        pub(crate) async fn execute_group_takeover<CheckWm, DropSlot, DropFut>(
            &self,
            run: &crate::naming::RunId,
            holder: String,
            existing_tables: Vec<(String, LoadedTable)>,
            dead_markers: Vec<crate::sink::iceberg::DeadMarker>,
            my_epoch: u64,
            fence_signal: crate::ice_marker::FenceSignal,
            check_complete_watermarks: CheckWm,
            drop_old_slot: DropSlot,
        ) -> Result<crate::sink::iceberg::TakeoverOutcome>
        where
            CheckWm: FnOnce(&HashMap<String, LoadedTable>) -> Result<bool>,
            DropSlot: FnOnce() -> DropFut,
            DropFut: std::future::Future<Output = Result<()>>,
        {
            crate::sink::iceberg::execute_group_takeover(
                &self.conn,
                run,
                holder,
                existing_tables,
                dead_markers,
                my_epoch,
                crate::ice_marker::global_proof_of_death(),
                fence_signal,
                None,
                check_complete_watermarks,
                drop_old_slot,
            )
            .await
        }

        pub(crate) async fn start_group_markers(
            &self,
            run: &crate::naming::RunId,
            lease: crate::ice_marker::EpochLease,
            fence_signal: crate::ice_marker::FenceSignal,
            existing_tables: &[(String, LoadedTable)],
        ) -> Result<std::sync::Arc<crate::sink::iceberg::GroupMarkerHandle>> {
            crate::sink::iceberg::GroupMarkerHandle::start_and_verify(
                self.conn.clone(),
                run.clone(),
                lease,
                fence_signal,
                existing_tables,
                None,
            )
            .await
        }

        pub(crate) async fn cleanup_stale_markers_on_resume_pending(
            &self,
            dest_tables: &[&str],
            run: &crate::naming::RunId,
        ) {
            let bare_tables: Vec<&str> = dest_tables.iter().map(|t| bare(t)).collect();
            let modified = crate::sink::iceberg::cleanup_stale_markers_on_resume_pending(
                &self.conn,
                &bare_tables,
                run,
                crate::ice_marker::global_proof_of_death(),
            )
            .await;
            for t in modified {
                self.invalidate_table(&t);
            }
        }

        pub(crate) fn seed_meta_cache(&self, tables: HashMap<String, LoadedTable>) {
            let now = std::time::Instant::now();
            let mut cache = self.meta_cache.lock().expect("meta cache");
            for (t, loaded) in tables {
                cache.insert(bare(&t).to_string(), (Some(loaded), now));
            }
        }

        pub(crate) async fn read_state_texts(
            &self,
            pairs: &[(&str, &str)],
        ) -> Result<HashMap<(String, String), String>> {
            let mut out = HashMap::new();
            for &(dt, sid) in pairs {
                if let Some(row) = self.read_state(dt, sid).await? {
                    if let Some(wm) = row.watermark() {
                        out.insert((dt.to_string(), sid.to_string()), wm.to_string());
                    }
                }
            }
            Ok(out)
        }

        pub(crate) async fn read_watermark_and_rows(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<(u64, u64)>> {
            let Some(loaded) = self.load_table_cached(dest_table).await? else {
                return Ok(None);
            };
            Ok(cdc_watermark_and_rows_from_meta(&loaded.metadata, source_id))
        }

        /// The source relation oid this table was bootstrapped from (N7).
        pub(crate) async fn source_rel(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<u32>> {
            crate::sink::iceberg::cdc_source_rel(&self.conn, bare(dest_table), source_id).await
        }

        pub(crate) async fn set_source_rel(
            &self,
            dest_table: &str,
            source_id: &str,
            relid: u32,
        ) -> Result<()> {
            self.set_source_rel_fenced(dest_table, source_id, relid, None)
                .await
        }

        pub(crate) async fn set_source_rel_fenced(
            &self,
            dest_table: &str,
            source_id: &str,
            relid: u32,
            epoch_lease: Option<&crate::ice_marker::EpochLease>,
        ) -> Result<()> {
            self.invalidate_table(dest_table);
            crate::sink::iceberg::cdc_set_source_rel(
                &self.conn,
                bare(dest_table),
                source_id,
                relid,
                epoch_lease,
            )
            .await
        }
    }

    impl LeaseStore for IceStore {
        fn lease_key(&self, dest_table: &str) -> String {
            dest_table.to_string()
        }

        async fn lease_open(&self, keys: &[String], token: &str) -> Result<()> {
            self.opened
                .lock()
                .expect("opened")
                .insert(token.to_string(), keys.to_vec());
            Ok(())
        }

        async fn lease_renew(&self, _keys: &[String], _token: &str) -> Result<u64> {
            Ok(0)
        }

        async fn lease_unclaimed(&self, token: &str) -> Result<Vec<String>> {
            Ok(self
                .opened
                .lock()
                .expect("opened")
                .get(token)
                .cloned()
                .unwrap_or_default())
        }

        async fn close_run(&self, token: &str) -> Result<()> {
            self.opened.lock().expect("opened").remove(token);
            Ok(())
        }
    }

    impl Fence for IceStore {
        type Unit<'a> = IceUnit<'a>;

        fn guard(&self, dest_table: &str) -> (Box<dyn GuardStore + '_>, String) {
            (Box::new(Unguarded), dest_table.to_string())
        }

        /// No I/O and no fence: there is no lease row to hold.
        async fn open_unit<'a>(&'a self, _keys: &[String], _token: &str) -> Result<IceUnit<'a>> {
            Ok(IceUnit {
                s: self,
                staged: None,
                raw_props: Vec::new(),
                epoch_lease: None,
            })
        }

        /// Each mark in order. The `Set` for the staged table commits the
        /// window WITH its watermark, as one snapshot (the module doc's atom);
        /// any other `Set` stamps a watermark alone, and a `Clear` removes one.
        /// A staged window that no `Set` names is refused before anything is
        /// committed: dropping it would report a window applied that never was.
        async fn close_unit<'a>(
            &'a self,
            u: IceUnit<'a>,
            _token: &str,
            marks: Vec<Watermark>,
        ) -> Result<()> {
            let IceUnit {
                mut staged,
                mut raw_props,
                epoch_lease,
                ..
            } = u;
            let mut take_raw = |bt: &str| -> Vec<(String, String)> {
                let mut out = Vec::new();
                let mut keep = Vec::new();
                for (t, k, v) in std::mem::take(&mut raw_props) {
                    if t == bt {
                        out.push((k, v));
                    } else {
                        keep.push((t, k, v));
                    }
                }
                raw_props = keep;
                out
            };
            let at = match &staged {
                Some(s) => Some(carrier(&s.table, &marks).ok_or_else(|| {
                    Error::Transfer(format!(
                        "internal: {}: a staged window closed without its watermark",
                        s.table
                    ))
                })?),
                None => None,
            };
            // Fold any sibling `Watermark::Set` / `Watermark::SetText` marks for
            // the staged table into the staged snapshot commit so data + all
            // marks land in ONE POST.
            let mut consumed = vec![false; marks.len()];
            let mut staged_extras: Vec<(String, String, u64)> = Vec::new();
            if let (Some(s), Some(car_i)) = (&staged, at) {
                let staged_bare = bare(&s.table);
                for (i, m) in marks.iter().enumerate() {
                    if i == car_i {
                        continue;
                    }
                    match m {
                        Watermark::Set {
                            table,
                            source_id,
                            lsn,
                            rows,
                        } if bare(table) == staged_bare => {
                            staged_extras.push((source_id.clone(), lsn.to_string(), *rows));
                            consumed[i] = true;
                        }
                        Watermark::SetText {
                            table,
                            source_id,
                            value,
                        } if bare(table) == staged_bare => {
                            staged_extras.push((source_id.clone(), value.clone(), 0));
                            consumed[i] = true;
                        }
                        _ => {}
                    }
                }
            }

            // Collect pending props-only `Watermark::Set` / `Watermark::SetText`
            // marks per table so bootstrap's `[main_wm, mysnap_meta, mysql_cols]`
            // lands in ONE catalog POST.
            let mut pending_sets: Vec<(String, Vec<(String, String, String, u64)>)> = Vec::new();
            let flush_sets =
                |pending: &mut Vec<(String, Vec<(String, String, String, u64)>)>| {
                    std::mem::take(pending)
                };

            for (i, m) in marks.into_iter().enumerate() {
                if consumed[i] {
                    continue;
                }
                match m {
                    Watermark::Set {
                        table,
                        source_id,
                        lsn,
                        rows,
                    } if Some(i) == at => {
                        for (bt, batch) in flush_sets(&mut pending_sets) {
                            let extra_raw = take_raw(&bt);
                            self.commit_set_batch(&bt, batch, &extra_raw, epoch_lease.as_ref())
                                .await?;
                        }
                        let Staged {
                            bound,
                            pk_indices,
                            window,
                            ..
                        } = staged.take().expect("the carried window");
                        let bt = bare(&table).to_string();
                        if let Some(wm_map) = self.pending_watermarks.lock().await.remove(&bt) {
                            for (psid, (_rt, pwm, prows)) in wm_map {
                                if psid == source_id
                                    && pwm.parse::<u64>().is_ok_and(|plsn| plsn <= lsn)
                                {
                                    continue;
                                }
                                if let Some(ex) =
                                    staged_extras.iter_mut().find(|(s, _, _)| *s == psid)
                                {
                                    let replace = match (pwm.parse::<u64>(), ex.1.parse::<u64>()) {
                                        (Ok(plsn), Ok(elsn)) => plsn > elsn,
                                        _ => false,
                                    };
                                    if replace {
                                        *ex = (psid, pwm, prows);
                                    }
                                } else {
                                    staged_extras.push((psid, pwm, prows));
                                }
                            }
                        }
                        if self.batch_commits.load(Ordering::Acquire) {
                            // Upload data/deletes Parquet immediately and drop RAM buffers right
                            // away; keep only lightweight (~500 B) metadata until drain end or
                            // 64-window checkpoint.
                            let uploaded = bound
                                .upload_cdc_window(
                                    &source_id,
                                    &pk_indices,
                                    CdcWindow {
                                        end_lsn: lsn,
                                        ..window
                                    },
                                    rows,
                                    std::mem::take(&mut staged_extras),
                                )
                                .await?;
                            let need_flush = {
                                let mut map = self.pending_batches.lock().await;
                                let flush_old_schema = map
                                    .get(&bt)
                                    .is_some_and(|(b, _)| b.schema_id() != bound.schema_id());
                                if flush_old_schema {
                                    drop(map);
                                    self.flush_table_pending(&bt).await?;
                                    let mut map = self.pending_batches.lock().await;
                                    let entry = map
                                        .entry(bt.clone())
                                        .or_insert_with(|| (bound, Vec::new()));
                                    entry.1.push(uploaded);
                                    entry.1.len() >= MAX_BATCH_WINDOWS
                                } else {
                                    let entry = map
                                        .entry(bt.clone())
                                        .or_insert_with(|| (bound, Vec::new()));
                                    entry.1.push(uploaded);
                                    entry.1.len() >= MAX_BATCH_WINDOWS
                                }
                            };
                            if need_flush {
                                self.flush_table_pending(&bt).await?;
                            }
                        } else {
                            // Immediate 1-window commit mode (unit tests / non-batched callers).
                            match bound
                                .cdc_commit(
                                    &source_id,
                                    &pk_indices,
                                    CdcWindow {
                                        end_lsn: lsn,
                                        ..window
                                    },
                                    rows,
                                    &staged_extras,
                                )
                                .await
                            {
                                Ok(new_meta) => {
                                    self.update_cached_meta(&table, new_meta);
                                    self.record_durable_watermark(&bt, &source_id, lsn);
                                    for (esid, ewm, _) in &staged_extras {
                                        if let Ok(elsn) = ewm.parse::<u64>() {
                                            self.record_durable_watermark(&bt, esid, elsn);
                                        }
                                    }
                                }
                                Err(e) => {
                                    self.invalidate_table(&table);
                                    return Err(e);
                                }
                            }
                        }
                    }
                    Watermark::Set {
                        table,
                        source_id,
                        lsn,
                        rows,
                    } => {
                        let bt = bare(&table).to_string();
                        let wm_str = lsn.to_string();
                        if self.batch_commits.load(Ordering::Acquire) {
                            let folded = {
                                let mut map = self.pending_batches.lock().await;
                                if let Some((_, ws)) = map.get_mut(&bt) {
                                    if let Some(last) = ws.last_mut() {
                                        if let Some(ex) = last
                                            .extra_marks
                                            .iter_mut()
                                            .find(|(s, _, _)| *s == source_id)
                                        {
                                            *ex = (source_id.clone(), wm_str.clone(), rows);
                                        } else {
                                            last.extra_marks.push((
                                                source_id.clone(),
                                                wm_str.clone(),
                                                rows,
                                            ));
                                        }
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                }
                            };
                            if !folded {
                                self.pending_watermarks
                                    .lock()
                                    .await
                                    .entry(bt)
                                    .or_default()
                                    .insert(source_id, (table, wm_str, rows));
                            }
                            continue;
                        }
                        let key = (table.clone(), source_id.clone());
                        let due = rows > 0
                            || self
                                .idle_stamped
                                .lock()
                                .expect("idle stamps")
                                .get(&key)
                                .is_none_or(|at| at.elapsed() >= IDLE_STAMP_EVERY);
                        if due {
                            let mut extra_pending = Vec::new();
                            if let Some(wm_map) = self.pending_watermarks.lock().await.remove(&bt) {
                                for (psid, (ptbl, pwm, prows)) in wm_map {
                                    if psid != source_id {
                                        extra_pending.push((ptbl, psid, pwm, prows));
                                    }
                                }
                            }
                            if let Some((_, batch)) =
                                pending_sets.iter_mut().find(|(t, _)| *t == bt)
                            {
                                batch.extend(extra_pending);
                                batch.push((table, source_id, wm_str, rows));
                            } else {
                                extra_pending.push((table, source_id, wm_str, rows));
                                pending_sets.push((bt, extra_pending));
                            }
                        } else {
                            self.pending_watermarks
                                .lock()
                                .await
                                .entry(bt)
                                .or_default()
                                .insert(source_id, (table, wm_str, rows));
                        }
                    }
                    Watermark::SetText {
                        table,
                        source_id,
                        value,
                    } => {
                        let bt = bare(&table).to_string();
                        if self.batch_commits.load(Ordering::Acquire) {
                            let folded = {
                                let mut map = self.pending_batches.lock().await;
                                if let Some((_, ws)) = map.get_mut(&bt) {
                                    if let Some(last) = ws.last_mut() {
                                        if let Some(ex) = last
                                            .extra_marks
                                            .iter_mut()
                                            .find(|(s, _, _)| *s == source_id)
                                        {
                                            *ex = (source_id.clone(), value.clone(), 0);
                                        } else {
                                            last.extra_marks.push((
                                                source_id.clone(),
                                                value.clone(),
                                                0,
                                            ));
                                        }
                                        true
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                }
                            };
                            if !folded {
                                self.pending_watermarks
                                    .lock()
                                    .await
                                    .entry(bt)
                                    .or_default()
                                    .insert(source_id, (table, value, 0));
                            }
                            continue;
                        }
                        let mut extra_pending = Vec::new();
                        if let Some(wm_map) = self.pending_watermarks.lock().await.remove(&bt) {
                            for (psid, (ptbl, pwm, prows)) in wm_map {
                                if psid != source_id {
                                    extra_pending.push((ptbl, psid, pwm, prows));
                                }
                            }
                        }
                        if let Some((_, batch)) = pending_sets.iter_mut().find(|(t, _)| *t == bt) {
                            batch.extend(extra_pending);
                            batch.push((table, source_id, value, 0));
                        } else {
                            extra_pending.push((table, source_id, value, 0));
                            pending_sets.push((bt, extra_pending));
                        }
                    }
                    Watermark::Clear { table, source_id } => {
                        for (bt, batch) in flush_sets(&mut pending_sets) {
                            let extra_raw = take_raw(&bt);
                            self.commit_set_batch(&bt, batch, &extra_raw, epoch_lease.as_ref())
                                .await?;
                        }
                        {
                            let bt = bare(&table);
                            let mut pmap = self.pending_watermarks.lock().await;
                            if let Some(m) = pmap.get_mut(bt) {
                                m.remove(&source_id);
                                if m.is_empty() {
                                    pmap.remove(bt);
                                }
                            }
                            self.durable_watermarks
                                .lock()
                                .expect("durable watermarks")
                                .remove(&(bt.to_string(), source_id.clone()));
                        }
                        self.flush_table_pending(&table).await?;
                        self.invalidate_table(&table);
                        cdc_clear_watermark(&self.conn, bare(&table), &source_id).await?;
                    }
                }
            }
            for (bt, batch) in flush_sets(&mut pending_sets) {
                let extra_raw = take_raw(&bt);
                self.commit_set_batch(&bt, batch, &extra_raw, epoch_lease.as_ref())
                    .await?;
            }
            Ok(())
        }
    }

    impl IceStore {
        async fn commit_set_batch(
            &self,
            bare_table: &str,
            batch: Vec<(String, String, String, u64)>,
            extra_props: &[(String, String)],
            epoch_lease: Option<&crate::ice_marker::EpochLease>,
        ) -> Result<()> {
            let cached = self
                .meta_cache
                .lock()
                .expect("meta cache")
                .get(bare_table)
                .and_then(|(opt, at)| {
                    (at.elapsed() < VENDED_CACHE_TTL)
                        .then(|| opt.as_ref().map(|l| l.metadata.clone()))
                        .flatten()
                });
            let args: Vec<(String, String, u64)> = batch
                .iter()
                .map(|(_, sid, wm, rows)| (sid.clone(), wm.clone(), *rows))
                .collect();
            match cdc_set_watermarks_with_props(
                &self.conn,
                bare_table,
                cached,
                &args,
                extra_props,
                epoch_lease,
            )
            .await
            {
                Ok(new_meta) => {
                    self.update_cached_meta(bare_table, new_meta);
                    for (_, sid, wm, _) in &batch {
                        if let Ok(lsn) = wm.parse::<u64>() {
                            self.record_durable_watermark(bare_table, sid, lsn);
                        }
                    }
                }
                Err(e) => {
                    self.invalidate_table(bare_table);
                    return Err(e);
                }
            }
            let mut stamped = self.idle_stamped.lock().expect("idle stamps");
            for (table, source_id, _, rows) in batch {
                let key = (table, source_id);
                if rows > 0 {
                    stamped.remove(&key);
                } else {
                    stamped.insert(key, std::time::Instant::now());
                }
            }
            Ok(())
        }
    }

    fn parse_bootstrap_member(
        bare_table: &str,
        loaded: Option<LoadedTable>,
        source_id: &str,
    ) -> Result<(Option<crate::naming::CdcWatermark>, Option<String>)> {
        let Some(loaded) = loaded else {
            return Ok((None, None));
        };
        let wm = crate::naming::cdc_watermark(
            bare_table,
            cdc_state_from_meta(&loaded.metadata, source_id),
        )?;
        let pending = cdc_bootstrap_pending_from_meta(&loaded.metadata, source_id);
        Ok((wm, pending))
    }

    fn fold_pending_wm_into_windows(
        windows: &mut [UploadedCdcWindow],
        wm_map: std::collections::BTreeMap<String, (String, String, u64)>,
    ) {
        if windows.is_empty() {
            return;
        }
        for (psid, (_rt, pwm, prows)) in wm_map {
            let max_existing = windows
                .iter()
                .flat_map(|w| {
                    let main = (w.source_id == psid).then_some(w.end_lsn);
                    let extras = w
                        .extra_marks
                        .iter()
                        .filter(|(s, _, _)| *s == psid)
                        .filter_map(|(_, l, _)| l.parse::<u64>().ok());
                    main.into_iter().chain(extras)
                })
                .max();
            let should_fold = match pwm.parse::<u64>() {
                Ok(plsn) => max_existing.is_none_or(|m| plsn > m),
                Err(_) => true,
            };
            if should_fold {
                let last = windows.last_mut().expect("non-empty windows");
                if let Some(ex) = last.extra_marks.iter_mut().find(|(s, _, _)| *s == psid) {
                    *ex = (psid, pwm, prows);
                } else {
                    last.extra_marks.push((psid, pwm, prows));
                }
            }
        }
    }

    fn collect_window_marks(windows: &[UploadedCdcWindow]) -> Vec<(String, u64)> {
        let mut out = Vec::with_capacity(windows.len());
        for w in windows {
            out.push((w.source_id.clone(), w.end_lsn));
            for (sid, wm, _) in &w.extra_marks {
                if let Ok(lsn) = wm.parse::<u64>() {
                    out.push((sid.clone(), lsn));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::reader::{FileReader, SerializedFileReader};

    fn t(s: &str) -> Cell {
        Cell::Text(bytes::Bytes::copy_from_slice(s.as_bytes()))
    }

    #[test]
    fn wal_cells_roundtrip_through_parquet() {
        let names: Vec<String> = ["id", "name", "ok", "ts", "day", "uid", "amt"]
            .map(String::from)
            .to_vec();
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Text,
            Delivered::Bool,
            Delivered::DateTime { utc: true },
            Delivered::Date,
            Delivered::Uuid,
            Delivered::Decimal { p: 18, s: 4 },
        ];
        let mut enc = ParquetEncoder::new_ext(
            names,
            delivered.clone(),
            None,
            Some((1..=7).collect()),
            None,
            RowGroup::Mib24,
            crate::wire::bqparquet::ParquetLane::Iceberg,
        )
        .unwrap();
        let mut buf = Vec::new();
        pgc::header(&mut buf);
        let row = [
            t("42"),
            t("héllo"),
            t("t"),
            t("2000-01-01 00:00:01.5+00"),
            t("2000-01-02"),
            t("0f14d0ab-9605-4a62-a9e4-5ed26688389b"),
            t("1234.5678"),
        ];
        pgc::tuple_start(row.len(), &mut buf);
        for (cell, d) in row.iter().zip(delivered.iter()) {
            let Cell::Text(v) = cell else { panic!() };
            encode_cell(v, d, false, &mut buf).unwrap();
        }
        pgc::trailer(&mut buf);
        assert_eq!(enc.push(&buf).unwrap(), 1);
        enc.finish_file().unwrap();

        let bytes = enc.out.0.lock().unwrap().clone();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let r = reader
            .get_row_iter(None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .to_string();
        assert!(r.contains("id: 42"), "{r}");
        assert!(r.contains("héllo"), "{r}");
        assert!(r.contains("ok: true"), "{r}");
        assert!(r.contains("2000-01-01"), "{r}");
        assert!(r.contains("2000-01-02"), "{r}");
        assert!(r.contains("0f14d0ab-9605-4a62-a9e4-5ed26688389b"), "{r}");
        assert!(r.contains("1234.5678"), "{r}");
    }

    #[test]
    fn refetch_dialect_and_garbage_are_handled() {
        // A refetched bool comes back as true/false, the WAL form as t/f.
        let mut out = Vec::new();
        encode_cell(b"true", &Delivered::Bool, false, &mut out).unwrap();
        encode_cell(b"f", &Delivered::Bool, false, &mut out).unwrap();
        assert_eq!(
            out,
            [&1i32.to_be_bytes()[..], &[1], &1i32.to_be_bytes(), &[0]].concat()
        );
        assert!(encode_cell(b"yes", &Delivered::Bool, false, &mut Vec::new()).is_err());
        assert!(encode_cell(
            b"abc",
            &Delivered::Int {
                bytes: 8,
                unsigned: false
            },
            false,
            &mut Vec::new()
        )
        .is_err());
        // bytea rides \x-hex from both the WAL and the forced refetch form.
        let mut b = Vec::new();
        encode_cell(b"\\x4869", &Delivered::Bytes, false, &mut b).unwrap();
        assert_eq!(b, [&2i32.to_be_bytes()[..], b"Hi"].concat());
        assert_eq!(parse_int_key(b"-7").unwrap(), -7);
        assert!(parse_int_key(b"7; DROP").is_err());
    }

    /// A staged window commits with the `Set` for ITS table (however the name
    /// was qualified), never with a `Clear` or another table's watermark.
    #[test]
    fn a_staged_window_rides_its_own_set() {
        let set = |t: &str| Watermark::Set {
            table: t.into(),
            source_id: "s".into(),
            lsn: 7,
            rows: 0,
        };
        let clear = |t: &str| Watermark::Clear {
            table: t.into(),
            source_id: "s".into(),
        };
        assert_eq!(store::carrier("t", &[set("u"), set("t")]), Some(1));
        assert_eq!(store::carrier("ns.t", &[set("t")]), Some(0));
        assert_eq!(store::carrier("t", &[clear("t"), set("u")]), None);
    }

    /// A catalog stand-in that answers every request with `{}` — all
    /// `IcebergConn::parse` asks (its config fetch). Nothing else reaches it:
    /// the store's lease side and an empty unit do no I/O.
    async fn catalog() -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = s.read(&mut buf).await;
                    let _ = s
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                              Content-Length: 2\r\nConnection: close\r\n\r\n{}",
                        )
                        .await;
                });
            }
        });
        format!("iceberg://127.0.0.1:{port}/ns?access_key_id=k&secret_access_key=s")
    }

    /// The tenure's keeper stops a run over any key its store does not report
    /// unclaimed. An unguarded store that answered like its other no-ops —
    /// with nothing — would evict every Iceberg drain at its first tick.
    #[test]
    fn an_unguarded_tenure_is_never_evicted() {
        use std::time::Duration;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let store = std::sync::Arc::new(IceStore::connect(&catalog().await).await.unwrap());
                let tables = ["a".to_string(), "b".to_string()];
                let run = crate::naming::RunId::mint_drain("s");
                let t = crate::lease::Tenure::acquire_every(
                    store,
                    &tables,
                    run,
                    Duration::from_millis(10),
                )
                .await
                .unwrap();
                tokio::time::sleep(Duration::from_millis(60)).await;
                let h = t
                    .open(&["a"])
                    .await
                    .expect("a keeper tick evicted an unguarded run");
                t.close(h, vec![]).await.unwrap();
                t.release().await;
            });
    }

    #[test]
    fn binary_pk_and_push_pg_tuple_match_pgcopy() {
        let mut del_i = DeleteCol::Int(Vec::new());
        let mut del_s = DeleteCol::Text(Vec::new());
        push_delete_key_col(&(-5i16).to_be_bytes(), 21, true, &mut del_i).unwrap();
        push_delete_key_col(&42i32.to_be_bytes(), 23, true, &mut del_i).unwrap();
        push_delete_key_col(&9_000_000_000i64.to_be_bytes(), 20, true, &mut del_i).unwrap();
        let u = uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000").unwrap();
        push_delete_key_col(u.as_bytes(), 2950, true, &mut del_s).unwrap();
        push_delete_key_col(b"hello", 25, true, &mut del_s).unwrap();
        let DeleteCol::Int(del_i) = del_i else { panic!() };
        let DeleteCol::Text(del_s) = del_s else { panic!() };
        assert_eq!(del_i, vec![-5, 42, 9_000_000_000]);
        assert_eq!(
            del_s,
            vec!["550e8400-e29b-41d4-a716-446655440000", "hello"]
        );
        assert_eq!(parse_iso_date_days(b"2026-12-10"), Some(20797));
        assert_eq!(
            parse_iso_ts_micros(b"2026-12-10 14:35:09.123456"),
            Some(
                chrono::NaiveDateTime::parse_from_str(
                    "2026-12-10 14:35:09.123456",
                    "%Y-%m-%d %H:%M:%S%.f"
                )
                .unwrap()
                .and_utc()
                .timestamp_micros()
            )
        );

        let cols = vec!["id".to_string(), "name".to_string(), "d".to_string()];
        let deliv = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Text,
            Delivered::Date,
        ];
        let mut enc_direct = ParquetEncoder::new_ext(
            cols.clone(),
            deliv.clone(),
            None,
            Some(vec![1, 2, 3]),
            None,
            RowGroup::cdc_window(),
            crate::wire::bqparquet::ParquetLane::Iceberg,
        )
        .unwrap();
        let mut enc_copy = ParquetEncoder::new_ext(
            cols,
            deliv,
            None,
            Some(vec![1, 2, 3]),
            None,
            RowGroup::cdc_window(),
            crate::wire::bqparquet::ParquetLane::Iceberg,
        )
        .unwrap();
        let tup = Tuple::from_cells(&[
            Cell::Text(bytes::Bytes::copy_from_slice(&42i64.to_be_bytes())),
            Cell::Text(bytes::Bytes::from_static(b"alice")),
            Cell::Text(bytes::Bytes::copy_from_slice(&(20797 - pgc::PG_EPOCH_DAYS).to_be_bytes())),
        ]);
        enc_direct.push_pg_tuple(&tup).unwrap();
        enc_direct.finish_file().unwrap();
        let b_direct = enc_direct.out.take_all();

        let mut chunk = Vec::new();
        pgc::header(&mut chunk);
        pgc::tuple_start(3, &mut chunk);
        pgc::field(&42i64.to_be_bytes(), &mut chunk);
        pgc::field(b"alice", &mut chunk);
        pgc::field(&(20797 - pgc::PG_EPOCH_DAYS).to_be_bytes(), &mut chunk);
        pgc::trailer(&mut chunk);
        enc_copy.push(&chunk).unwrap();
        enc_copy.finish_file().unwrap();
        let b_copy = enc_copy.out.take_all();
        assert_eq!(b_direct, b_copy);
    }

    #[test]
    fn mysql_binlog_cells_roundtrip_raw_bytes_utc_ts_bool_and_zero_refusal() {
        // MySQL binlog ships BLOB/BINARY/VARBINARY/BIT as raw bytes (not \x-hex),
        // TIMESTAMP as naive UTC text without +00, and TINYINT/BOOL as 1/0.
        let mut raw_out = Vec::new();
        let hostile = [0x00u8, 0xFF, 0xC3, 0x28];
        encode_cell(&hostile, &Delivered::Bytes, true, &mut raw_out).unwrap();
        assert_eq!(raw_out, [&4i32.to_be_bytes()[..], &hostile].concat());

        // Literal `\101` must stay 4 literal bytes, never escape-decoded.
        let mut esc_out = Vec::new();
        encode_cell(b"\\101", &Delivered::Bytes, true, &mut esc_out).unwrap();
        assert_eq!(esc_out, [&4i32.to_be_bytes()[..], b"\\101"].concat());

        // Naive UTC TIMESTAMP (no +00 suffix) must encode identically to PG's +00 form.
        let mut my_ts = Vec::new();
        let mut pg_ts = Vec::new();
        encode_cell(
            b"2024-06-02 03:04:05.500000",
            &Delivered::DateTime { utc: true },
            true,
            &mut my_ts,
        )
        .unwrap();
        encode_cell(
            b"2024-06-02 03:04:05.500000+00",
            &Delivered::DateTime { utc: true },
            false,
            &mut pg_ts,
        )
        .unwrap();
        assert_eq!(my_ts, pg_ts);

        // Zero MySQL TIMESTAMP must be refused loudly naming 0000-00-00.
        let zero_err = encode_cell(
            b"0000-00-00 00:00:00",
            &Delivered::DateTime { utc: true },
            true,
            &mut Vec::new(),
        )
        .unwrap_err()
        .to_string();
        assert!(zero_err.contains("0000-00-00"), "err={zero_err}");

        // MySQL Bool accepts 1/0.
        let mut my_bool = Vec::new();
        encode_cell(b"1", &Delivered::Bool, true, &mut my_bool).unwrap();
        encode_cell(b"0", &Delivered::Bool, true, &mut my_bool).unwrap();
        assert_eq!(
            my_bool,
            [&1i32.to_be_bytes()[..], &[1], &1i32.to_be_bytes(), &[0]].concat()
        );
    }

    #[test]
    fn preflight_table_refuses_bad_pk_and_bad_column_before_upload() {
        // 1. Composite PKs with valid equality-delete member types now pass!
        super::preflight_table_schema(
            "mysql",
            "bench.my_partition_ddl",
            &["id".into(), "m".into()],
            [("id", "int", None, None), ("m", "int", None, None)],
        )
        .unwrap();
        super::preflight_table_schema(
            "postgres",
            "public.ice_cpk",
            &["tenant_id".into(), "order_id".into()],
            [
                ("tenant_id", "varchar", None, None),
                ("order_id", "int8", None, None),
                ("amt", "numeric", Some(10), None),
            ],
        )
        .unwrap();
        // Empty PK is refused.
        let empty_err = super::preflight_table_schema(
            "postgres",
            "public.no_pk",
            &[],
            [("id", "int8", None, None)],
        )
        .unwrap_err()
        .to_string();
        assert!(
            empty_err.contains("no_pk") && empty_err.contains("primary key"),
            "unexpected empty PK error: {empty_err}"
        );
        // Composite PK with an unsupported member type (date/bytea/bigint unsigned) is refused.
        let bad_cpk_err = super::preflight_table_schema(
            "postgres",
            "public.bad_cpk",
            &["id".into(), "d".into()],
            [("id", "int8", None, None), ("d", "date", None, None)],
        )
        .unwrap_err()
        .to_string();
        assert!(
            bad_cpk_err.contains("bad_cpk")
                && bad_cpk_err.contains("d (date)")
                && bad_cpk_err.contains("Iceberg equality deletes support")
                && bad_cpk_err.contains("primary keys"),
            "unexpected bad composite PK error: {bad_cpk_err}"
        );

        // 2. MySQL `bigint unsigned` PK (single and composite) is now accepted as `decimal(20, 0)`.
        super::preflight_table_schema(
            "mysql",
            "bench.t_u64_pk",
            &["id".into()],
            [("id", "bigint", None, Some("bigint unsigned"))],
        )
        .expect("MySQL bigint unsigned single PK must pass preflight");
        super::preflight_table_schema(
            "mysql",
            "bench.t_u64_composite",
            &["tenant".into(), "id".into()],
            [
                ("tenant", "varchar", None, Some("varchar(32)")),
                ("id", "bigint", None, Some("bigint unsigned")),
            ],
        )
        .expect("MySQL bigint unsigned composite PK must pass preflight");

        // 2b. Non-equality-delete PK types still refused (PG bytea PK, PG date PK, MySQL decimal/varbinary).
        for (engine, tbl, udt, ddl) in [
            ("postgres", "public.t_bin_pk", "bytea", None),
            ("postgres", "public.t_date_pk", "date", None),
            ("mysql", "bench.t_dec_pk", "decimal", Some("decimal(10,2)")),
        ] {
            let err = super::preflight_table_schema(
                engine,
                tbl,
                &["id".into()],
                [("id", udt, Some(10), ddl)],
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains(tbl)
                    && err.contains("Iceberg equality deletes support integer (including MySQL bigint unsigned), text/varchar, and uuid primary keys"),
                "unexpected PK type error for {tbl}: {err}"
            );
        }

        // 2c. Whole-number decimal key parser handles u64 boundary values >= 2^63 cleanly.
        assert_eq!(super::parse_decimal_int_key(b"0", 20).unwrap(), 0);
        assert_eq!(
            super::parse_decimal_int_key(b"9223372036854775807", 20).unwrap(),
            i64::MAX as i128
        );
        assert_eq!(
            super::parse_decimal_int_key(b"9223372036854775808", 20).unwrap(),
            (i64::MAX as i128) + 1
        );
        assert_eq!(
            super::parse_decimal_int_key(b"18446744073709551615", 20).unwrap(),
            u64::MAX as i128
        );
        assert!(super::parse_decimal_int_key(b"12.34", 20).is_err());
        assert!(super::parse_decimal_int_key(b"100000000000000000000", 20).is_err());

        // 3. Unsupported Parquet columns refused (PG inet, PG unconstrained numeric, MySQL geometry).
        for (engine, tbl, col, udt, prec) in [
            ("postgres", "public.t_inet", "ip", "inet", None),
            ("postgres", "public.t_num", "amt", "numeric", None),
            ("mysql", "bench.t_geo", "g", "geometry", None),
        ] {
            let pk_udt = if engine == "mysql" { "bigint" } else { "int8" };
            let err = super::preflight_table_schema(
                engine,
                tbl,
                &["id".into()],
                [("id", pk_udt, None, None), (col, udt, prec, None)],
            )
            .unwrap_err()
            .to_string();
            assert!(
                err.contains(tbl)
                    && (err.contains("is not supported on Iceberg Parquet")
                        || err.contains("explicit DECIMAL/NUMERIC precision")),
                "unexpected col error for {tbl}: {err}"
            );
        }

        // 4. Valid single-PK tables with bytea / blob / varbinary data columns pass.
        super::preflight_table_schema(
            "postgres",
            "public.cl_bq_demo_bool",
            &["id".into()],
            [
                ("id", "int8", None, None),
                ("blob", "bytea", None, None),
                ("note", "text", None, None),
            ],
        )
        .unwrap();
        super::preflight_table_schema(
            "mysql",
            "bench.bin_demo",
            &["id".into()],
            [
                ("id", "bigint", None, Some("bigint")),
                ("b1", "blob", None, None),
                ("b2", "varbinary", None, None),
            ],
        )
        .unwrap();
    }

    #[test]
    fn preflight_table_reports_all_rejected_columns_at_once() {
        let err = super::preflight_table_schema(
            "mysql",
            "bench.multi_bad",
            &["d".into(), "amt".into()],
            [
                ("d", "date", None, Some("date")),
                ("amt", "decimal", Some(40), Some("decimal(40,2)")),
                ("rate", "decimal", Some(65), Some("decimal(65,30)")),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("bench.multi_bad"), "{err}");
        assert!(err.contains("Columns its wire format can't carry: d (date), amt (decimal(40,2)), rate (decimal(65,30)) — cast them"), "{err}");
        assert_eq!(err.matches("amt (decimal(40,2))").count(), 1, "{err}");
        assert!(err.contains("up to 38 digits"), "{err}");
        assert!(err.contains("Iceberg equality deletes support"), "{err}");
    }

    /// Stateful mock Iceberg REST catalog for testing multi-window idle watermark
    /// flushing and slot LSN safety without external services.
    async fn stateful_catalog(
        tables: &[&str],
    ) -> (
        String,
        std::sync::Arc<
            std::sync::Mutex<
                std::collections::HashMap<
                    String,
                    (std::collections::HashMap<String, String>, usize),
                >,
            >,
        >,
    ) {
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let state: Arc<Mutex<HashMap<String, (HashMap<String, String>, usize)>>> = Arc::new(
            Mutex::new(
                tables
                    .iter()
                    .map(|t| (t.to_string(), (HashMap::new(), 0usize)))
                    .collect(),
            ),
        );
        let st_srv = state.clone();
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = l.accept().await {
                let st = st_srv.clone();
                tokio::spawn(async move {
                    let mut raw = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let mut header_end = None;
                    let mut content_len = 0usize;
                    loop {
                        let n = match s.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => n,
                        };
                        raw.extend_from_slice(&tmp[..n]);
                        if header_end.is_none() {
                            if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                                header_end = Some(pos + 4);
                                let hdr = String::from_utf8_lossy(&raw[..pos]);
                                for ln in hdr.lines() {
                                    if let Some((k, v)) = ln.split_once(':') {
                                        if k.eq_ignore_ascii_case("content-length") {
                                            content_len = v.trim().parse().unwrap_or(0);
                                        }
                                    }
                                }
                            }
                        }
                        if let Some(he) = header_end {
                            if raw.len() >= he + content_len {
                                break;
                            }
                        }
                    }
                    let he = match header_end {
                        Some(h) => h,
                        None => return,
                    };
                    let head = String::from_utf8_lossy(&raw[..he]);
                    let first = head.lines().next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");
                    let body = &raw[he..he + content_len.min(raw.len() - he)];

                    let (status, resp_body) = if path.ends_with("/config") {
                        ("200 OK", "{}".to_string())
                    } else if let Some(tbl) = path.rsplit("/tables/").next().filter(|_| path.contains("/tables/")) {
                        let mut guard = st.lock().unwrap();
                        if let Some((props, commits)) = guard.get_mut(tbl) {
                            if method == "POST" {
                                *commits += 1;
                                if let Ok(v) = serde_json::from_slice::<serde_json::Value>(body) {
                                    if let Some(upds) = v["updates"].as_array() {
                                        for upd in upds {
                                            if upd["action"].as_str() == Some("set-properties") {
                                                if let Some(m) = upd["updates"].as_object() {
                                                    for (k, val) in m {
                                                        if let Some(sv) = val.as_str() {
                                                            props.insert(k.clone(), sv.to_string());
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            let meta = serde_json::json!({
                                "format-version": 2,
                                "table-uuid": "11111111-2222-3333-4444-555555555555",
                                "location": format!("s3://mock-bkt/wh/ns/{tbl}"),
                                "last-sequence-number": 0,
                                "last-updated-ms": 1700000000000i64,
                                "last-column-id": 1,
                                "current-schema-id": 0,
                                "schemas": [{
                                    "type": "struct",
                                    "schema-id": 0,
                                    "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
                                }],
                                "default-spec-id": 0,
                                "partition-specs": [{"spec-id": 0, "fields": []}],
                                "last-partition-id": 999,
                                "default-sort-order-id": 0,
                                "sort-orders": [{"order-id": 0, "fields": []}],
                                "properties": props.clone(),
                                "snapshots": [],
                                "refs": {}
                            });
                            let wrap = serde_json::json!({
                                "metadata-location": format!("s3://mock-bkt/wh/ns/{tbl}/metadata/v1.json"),
                                "metadata": meta,
                            });
                            ("200 OK", wrap.to_string())
                        } else {
                            ("404 Not Found", r#"{"error":{"message":"not found"}}"#.to_string())
                        }
                    } else {
                        ("404 Not Found", "{}".to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\n\
                         Content-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = s.write_all(resp.as_bytes()).await;
                });
            }
        });
        (
            format!("iceberg://127.0.0.1:{port}/ns?access_key_id=k&secret_access_key=s"),
            state,
        )
    }

    /// Regression test for multi-table batched Iceberg CDC where an idle sibling
    /// (or a table that just flushed at a 64-window checkpoint) sees trailing
    /// 0-row windows within 60s before `ws.standby_status(last_end)` confirms
    /// the shared Postgres replication slot.
    #[test]
    fn batched_idle_sibling_watermarks_flush_to_last_end() {
        use crate::lease::Fence;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (url, state) = stateful_catalog(&["orders_01", "orders_02"]).await;
                let store = IceStore::connect(&url).await.unwrap();
                store.seed_durable_watermarks([
                    ("orders_01", "src1", 10_000_000_000),
                    ("orders_02", "src1", 10_000_000_000),
                ]);
                store.set_batch_commits(true);

                // 5 trailing idle windows on orders_01 within <60s (after a mid-drain
                // checkpoint or when only sibling orders_02 has row changes).
                for lsn in [
                    10_048_633_040u64,
                    10_100_000_000,
                    10_150_000_000,
                    10_200_000_000,
                    10_290_482_464,
                ] {
                    let u = store.open_unit(&["orders_01".into()], "tok").await.unwrap();
                    store
                        .close_unit(
                            u,
                            "tok",
                            vec![Watermark::Set {
                                table: "orders_01".into(),
                                source_id: "src1".into(),
                                lsn,
                                rows: 0,
                            }],
                        )
                        .await
                        .unwrap();
                }

                // Zero mid-drain REST commits before flush_pending_commits(), and slot LSN
                // stays clamped at the seeded durable floor until both tables flush.
                assert_eq!(
                    state.lock().unwrap()["orders_01"].1,
                    0,
                    "batched mode must not fire mid-drain idle REST commits"
                );
                assert!(
                    store.has_pending_commits().await,
                    "unflushed idle sibling watermarks must keep has_pending_commits() true"
                );
                assert_eq!(store.clamp_slot_lsn(10_290_482_464), 10_000_000_000);

                // Also queue orders_02 at last_end so both group members reach last_end.
                let u2 = store.open_unit(&["orders_02".into()], "tok").await.unwrap();
                store
                    .close_unit(
                        u2,
                        "tok",
                        vec![Watermark::Set {
                            table: "orders_02".into(),
                            source_id: "src1".into(),
                            lsn: 10_290_482_464,
                            rows: 0,
                        }],
                    )
                    .await
                    .unwrap();

                store.flush_pending_commits().await.unwrap();

                let (props, commits) = state.lock().unwrap()["orders_01"].clone();
                assert_eq!(commits, 1, "expected exactly 1 final watermark POST on flush");
                assert_eq!(
                    props.get("apitap.watermark.src1").map(String::as_str),
                    Some("10290482464"),
                    "orders_01 watermark must reach last_end before Postgres slot confirms it"
                );
                assert_eq!(store.clamp_slot_lsn(10_290_482_464), 10_290_482_464);
                assert!(!store.has_pending_commits().await);

                // Non-batched (follow) mode: IDLE_STAMP_EVERY throttles window 2 (<60s),
                // clamping slot confirmation until flush_pending_commits() on follow exit.
                store.set_batch_commits(false);
                for (tbl, lsn) in [
                    ("orders_01", 10_300_000_000u64),
                    ("orders_02", 10_300_000_000),
                ] {
                    let u = store.open_unit(&[tbl.into()], "tok").await.unwrap();
                    store
                        .close_unit(
                            u,
                            "tok",
                            vec![Watermark::Set {
                                table: tbl.into(),
                                source_id: "src1".into(),
                                lsn,
                                rows: 1,
                            }],
                        )
                        .await
                        .unwrap();
                }
                assert_eq!(store.clamp_slot_lsn(10_300_000_000), 10_300_000_000);

                // Window 1 (idle) stamps orders_02 immediately (idle_stamped cleared by rows=1 above);
                // Window 2 (idle, <60s) is throttled and held in pending_watermarks while orders_01
                // advances with rows=1.
                for (tbl, lsn, rows) in [
                    ("orders_01", 10_350_000_000u64, 1u64),
                    ("orders_02", 10_350_000_000, 0),
                    ("orders_01", 10_400_000_000, 1),
                    ("orders_02", 10_400_000_000, 0),
                ] {
                    let u = store.open_unit(&[tbl.into()], "tok").await.unwrap();
                    store
                        .close_unit(
                            u,
                            "tok",
                            vec![Watermark::Set {
                                table: tbl.into(),
                                source_id: "src1".into(),
                                lsn,
                                rows,
                            }],
                        )
                        .await
                        .unwrap();
                }
                // Before flush_pending_commits(), orders_02 is still durably at 10_350_000_000.
                assert_eq!(store.clamp_slot_lsn(10_400_000_000), 10_350_000_000);
                store.flush_pending_commits().await.unwrap();
                assert_eq!(
                    state.lock().unwrap()["orders_02"]
                        .0
                        .get("apitap.watermark.src1")
                        .map(String::as_str),
                    Some("10400000000")
                );
                assert_eq!(store.clamp_slot_lsn(10_400_000_000), 10_400_000_000);
            });
    }
}
