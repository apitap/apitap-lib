//! The `mode="log_based"` task runner (docs/design/log_based.md).
//!
//! Runs a GROUP of tables over ONE replication slot (a single table is a
//! group of one — its slot/state naming is unchanged from the single-table
//! era). First run (no state anywhere): create the slot with
//! EXPORT_SNAPSHOT, full-load every table pinned to that one snapshot
//! (gap-free AND duplicate-free for the whole group), store the slot's
//! consistent_point as each table's LSN watermark. Every later run: drain
//! the slot ONCE from the group's minimum watermark to a stop-line in
//! memory-bounded windows; each window applies per table together with the
//! watermark — and only after every member committed is Postgres told the
//! WAL may go. Recovery from a crash between two tables' commits is the
//! min-watermark re-drain: the apply paths are idempotent, so the tables
//! that were already ahead converge.

use crate::error::{Error, Result};
use crate::guard::GuardStore;
use crate::lease::{Fence, LeaseStore, Tenure, Watermark};
use crate::logbased::dest_bq::{BqDest, BqUnit};
use crate::logbased::dest_ch::{ChDest, ChUnit};
use crate::logbased::dest_ice::{IceDest, IceUnit};
use crate::logbased::dest_my::{MyDest, MyTx};
use crate::logbased::dest_pg::{quote_ident, quote_table, PgDest, PgUnit};
use crate::logbased::drain::{drain, DrainSession};
use crate::logbased::mysource;
use crate::logbased::resolve::Source;
use crate::logbased::window::{DrainOutcome, Slice};
use crate::naming::CdcWatermark;
use crate::wire::pgoutput::lsn_from_string;
use crate::wire::walsender::Walsender;
use crate::{Mode, MultiReport, TableResult, TransferOptions, TransferReport};
use md5::{Digest as _, Md5};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use std::sync::Arc;

/// `partition_by`/`order_by` describe the CHANGELOG, not the table the
/// bootstrap's bulk load creates — and the changelog's meta columns
/// (`_apitap_lsn`, `_apitap_seq`, `_apitap_at`) do not exist until the rebuild
/// adds them. Passing the user's clauses through to the bulk DDL makes the
/// bootstrap fail on its own future schema ("Missing columns: '_apitap_seq'").
/// The bootstrap table is rebuilt seconds later anyway, so its own ORDER BY and
/// PARTITION BY are throwaway: strip them here and let the rebuild apply the
/// real ones.
///
/// The per-table dicts go too, in every mode (R3, R14): the caller resolves
/// this member's own entry into `o2.order_by`, and the bulk leg re-resolving
/// the dict put a changelog's clause (meta columns included) on the bulk
/// table, and made every non-ClickHouse bootstrap refuse a dict it was
/// documented to take. The rebuild reads them from the run's `opts`.
fn strip_changelog_ddl(o2: &mut TransferOptions) {
    o2.order_by_per_table.clear();
    o2.partition_by_per_table.clear();
    if o2.changelog {
        o2.order_by = None;
        o2.partition_by = None;
    }
}

/// The `partition_by` / `order_by` that apply to ONE table of a group.
///
/// Looked up by the argument the caller used, then by the resolved
/// `schema.table`, then by the bare name — so a group written as
/// `tables=["orders"]` and one written as `tables=["public.orders"]` accept the
/// same keys. Falls back to the run-wide value, then to the engine default.
fn ddl_for<'a>(
    opts: &'a TransferOptions,
    table_arg: &str,
    qualified: &str,
) -> (Option<&'a str>, Option<&'a str>) {
    let bare = qualified.rsplit_once('.').map_or(qualified, |(_, t)| t);
    let pick = |m: &'a std::collections::HashMap<String, String>, fallback: Option<&'a String>| {
        m.get(table_arg)
            .or_else(|| m.get(qualified))
            .or_else(|| m.get(bare))
            .or(fallback)
            .map(String::as_str)
    };
    (
        pick(&opts.partition_by_per_table, opts.partition_by.as_ref()),
        pick(&opts.order_by_per_table, opts.order_by.as_ref()),
    )
}

/// changelog=True needs a destination that is happy to be append-only and can
/// partition the log by time. The row-store replicas can technically hold one,
/// but a table that only ever grows is the wrong shape for them — they'd have
/// no partition to drop and no cheap latest-per-key.
const CHANGELOG_DEST_MSG: &str =
    "log_based: changelog=True lands in ClickHouse and BigQuery — Postgres, MySQL \
     and Iceberg destinations stay replicas (changelog=False)";

/// Everything about `changelog=True` that can be judged BEFORE any work: the
/// destination engine, and the DDL options the rebuild cannot carry.
///
/// It has to be here rather than in `bootstrap_finish`, which is where the
/// destination refusal used to live — that runs only after every table's full
/// load has already completed, so "refused loudly" meant "refused loudly, an
/// hour and a full table copy later".
pub(crate) fn precheck_changelog(dst_url: &str, opts: &TransferOptions) -> Result<()> {
    if !opts.changelog {
        return Ok(());
    }
    let engine = crate::pipeline::norm(scheme(dst_url));
    if !matches!(engine, "clickhouse" | "bigquery") {
        return Err(Error::InvalidInput(CHANGELOG_DEST_MSG.into()));
    }
    // The ClickHouse rebuild issues its own CREATE/DROP/RENAME and cannot yet
    // reproduce a Replicated engine or an ON CLUSTER DDL. Silently demoting a
    // replicated table to a local MergeTree is the kind of thing nobody
    // notices until a replica is missing data, so refuse instead.
    if engine == "clickhouse" && (opts.engine.is_some() || opts.on_cluster.is_some()) {
        return Err(Error::InvalidInput(
            "log_based: changelog=True rebuilds the ClickHouse table itself and cannot \
             carry engine= or on_cluster= through that rebuild yet — a Replicated table \
             would come back as a local MergeTree. Drop those options, or use \
             changelog=False"
                .into(),
        ));
    }
    Ok(())
}

/// One destination engine for the log_based apply path.
///
/// It is also the run's `Fence` (below): every write the lane makes goes
/// through a `Unit` a `Tenure` opened over it, and the parent modules
/// (`dest_pg` … `dest_ice`) write only through the unit they are handed.
pub(crate) enum Dest {
    Pg(PgDest),
    Ch(ChDest),
    My(MyDest),
    Ice(IceDest),
    Bq(BqDest),
}

/// One open unit of writes, whichever store fenced it.
pub(crate) enum Unit<'a> {
    Pg(PgUnit),
    My(MyTx),
    Ch(ChUnit<'a>),
    Bq(BqUnit<'a>),
    Ice(IceUnit<'a>),
}

fn mismatch() -> Error {
    Error::Transfer("internal: unit/dest mismatch".into())
}

impl LeaseStore for Dest {
    /// The lease key for one destination table — the SAME string the peer
    /// scan and the refusal already use, schema-qualified.
    fn lease_key(&self, dest_table: &str) -> String {
        match self {
            Dest::Pg(d) => d.store().lease_key(dest_table),
            Dest::My(d) => d.store().lease_key(dest_table),
            Dest::Ch(d) => d.store().lease_key(dest_table),
            Dest::Bq(d) => d.store().lease_key(dest_table),
            Dest::Ice(d) => d.store().lease_key(dest_table),
        }
    }

    async fn lease_open(&self, keys: &[String], token: &str) -> Result<()> {
        match self {
            Dest::Pg(d) => d.store().lease_open(keys, token).await,
            Dest::My(d) => d.store().lease_open(keys, token).await,
            Dest::Ch(d) => d.store().lease_open(keys, token).await,
            Dest::Bq(d) => d.store().lease_open(keys, token).await,
            Dest::Ice(d) => d.store().lease_open(keys, token).await,
        }
    }

    async fn lease_renew(&self, keys: &[String], token: &str) -> Result<u64> {
        match self {
            Dest::Pg(d) => d.store().lease_renew(keys, token).await,
            Dest::My(d) => d.store().lease_renew(keys, token).await,
            Dest::Ch(d) => d.store().lease_renew(keys, token).await,
            Dest::Bq(d) => d.store().lease_renew(keys, token).await,
            Dest::Ice(d) => d.store().lease_renew(keys, token).await,
        }
    }

    async fn lease_unclaimed(&self, token: &str) -> Result<Vec<String>> {
        match self {
            Dest::Pg(d) => d.store().lease_unclaimed(token).await,
            Dest::My(d) => d.store().lease_unclaimed(token).await,
            Dest::Ch(d) => d.store().lease_unclaimed(token).await,
            Dest::Bq(d) => d.store().lease_unclaimed(token).await,
            Dest::Ice(d) => d.store().lease_unclaimed(token).await,
        }
    }

    /// Drop what the run holds that is not tied to one table — BigQuery's
    /// per-run fence table, Iceberg's note of the keys it opened. Nothing
    /// elsewhere.
    async fn close_run(&self, token: &str) -> Result<()> {
        match self {
            Dest::Pg(d) => d.store().close_run(token).await,
            Dest::My(d) => d.store().close_run(token).await,
            Dest::Ch(d) => d.store().close_run(token).await,
            Dest::Bq(d) => d.store().close_run(token).await,
            Dest::Ice(d) => d.store().close_run(token).await,
        }
    }
}

impl Fence for Dest {
    type Unit<'a> = Unit<'a>;

    /// This destination as the guard sees it for one member, and the bare name
    /// the guard spells that member with — the SAME adapter the bulk sink
    /// uses, which is the only way a drain and a bulk run can see each other.
    ///
    /// Iceberg is the exception and is not guarded: its claims live in object
    /// storage under the table's location, which only the bulk sink resolves.
    /// An Iceberg CDC bootstrap still rides the bulk sink, so the expensive half
    /// is covered; its incremental windows are not (stated in usage.md).
    fn guard(&self, dest_table: &str) -> (Box<dyn GuardStore + '_>, String) {
        match self {
            Dest::Pg(d) => d.store().guard(dest_table),
            Dest::My(d) => d.store().guard(dest_table),
            Dest::Ch(d) => d.store().guard(dest_table),
            Dest::Bq(d) => d.store().guard(dest_table),
            Dest::Ice(d) => d.store().guard(dest_table),
        }
    }

    fn serial_commit(&self) -> bool {
        match self {
            Dest::Pg(d) => d.store().serial_commit(),
            Dest::My(d) => d.store().serial_commit(),
            Dest::Ch(d) => d.store().serial_commit(),
            Dest::Bq(d) => d.store().serial_commit(),
            Dest::Ice(d) => d.store().serial_commit(),
        }
    }

    fn own_scratch_clean(&self, dest_table: &str, token: &str) -> bool {
        match self {
            Dest::Ch(d) => d.store().own_scratch_clean(dest_table, token),
            _ => false,
        }
    }

    async fn open_unit<'a>(&'a self, keys: &[String], token: &str) -> Result<Unit<'a>> {
        Ok(match self {
            Dest::Pg(d) => Unit::Pg(d.store().open_unit(keys, token).await?),
            Dest::My(d) => Unit::My(d.store().open_unit(keys, token).await?),
            Dest::Ch(d) => Unit::Ch(d.store().open_unit(keys, token).await?),
            Dest::Bq(d) => Unit::Bq(d.store().open_unit(keys, token).await?),
            Dest::Ice(d) => Unit::Ice(d.store().open_unit(keys, token).await?),
        })
    }

    async fn close_unit<'a>(
        &'a self,
        u: Unit<'a>,
        token: &str,
        marks: Vec<Watermark>,
    ) -> Result<()> {
        match (self, u) {
            (Dest::Pg(d), Unit::Pg(u)) => d.store().close_unit(u, token, marks).await,
            (Dest::My(d), Unit::My(u)) => d.store().close_unit(u, token, marks).await,
            (Dest::Ch(d), Unit::Ch(u)) => d.store().close_unit(u, token, marks).await,
            (Dest::Bq(d), Unit::Bq(u)) => d.store().close_unit(u, token, marks).await,
            (Dest::Ice(d), Unit::Ice(u)) => d.store().close_unit(u, token, marks).await,
            _ => Err(mismatch()),
        }
    }
}

impl Dest {
    async fn connect(dst_url: &str) -> Result<Dest> {
        match crate::pipeline::norm(scheme(dst_url)) {
            "postgres" => Ok(Dest::Pg(PgDest::connect(dst_url).await?)),
            "clickhouse" => Ok(Dest::Ch(ChDest::connect(dst_url)?)),
            "mysql" => Ok(Dest::My(MyDest::connect(dst_url)?)),
            "iceberg" => Ok(Dest::Ice(IceDest::connect(dst_url).await?)),
            "bigquery" => Ok(Dest::Bq(BqDest::connect(dst_url).await?)),
            other => Err(Error::InvalidInput(format!(
                "log_based: unsupported destination scheme '{other}' — use \
                 postgres, clickhouse, mysql, bigquery or iceberg"
            ))),
        }
    }

    /// Pin where each member lives before any lease key is taken. Postgres
    /// resolves an unqualified name against the live `search_path` exactly as
    /// the bulk lane does (`sink::postgres::resolve_parts`); the others name
    /// their tables in full already.
    async fn resolve_names(&self, tables: &[String]) -> Result<()> {
        match self {
            Dest::Pg(d) => d.resolve_names(tables).await,
            Dest::My(_) | Dest::Ch(_) | Dest::Bq(_) | Dest::Ice(_) => Ok(()),
        }
    }

    /// Pre-check destination run markers across all group members before any
    /// slot drop, publication DDL, or recovery state clear. On PG/MySQL/CH/BQ
    /// `Tenure::acquire` already checks locks across all members up front.
    async fn precheck_bootstrap_locks(
        &self,
        dest_tables: &[&str],
        run: &crate::naming::RunId,
    ) -> Result<()> {
        match self {
            Dest::Ice(d) => d.precheck_bootstrap_locks(dest_tables, run).await,
            Dest::Pg(_) | Dest::My(_) | Dest::Ch(_) | Dest::Bq(_) => Ok(()),
        }
    }

    /// A member's watermark. Every destination reads its state row whole and
    /// hands it to `naming::cdc_watermark`, so a row the cursor lane wrote is
    /// refused here, at admission, before anything moves — never read as "no
    /// state" and bootstrapped over.
    async fn read_state(&self, dest_table: &str, source_id: &str) -> Result<Option<CdcWatermark>> {
        match self {
            Dest::Pg(d) => d.read_state(dest_table, source_id).await,
            Dest::Ch(d) => d.read_state(dest_table, source_id).await,
            Dest::My(d) => d.read_state(dest_table, source_id).await,
            Dest::Ice(d) => d.read_state(dest_table, source_id).await,
            Dest::Bq(d) => d.read_state(dest_table, source_id).await,
        }
    }

    async fn read_state_text(&self, dest_table: &str, source_id: &str) -> Result<Option<String>> {
        let row = match self {
            Dest::Pg(d) => d.store().read_state(dest_table, source_id).await?,
            Dest::Ch(d) => d.store().read_state(dest_table, source_id).await?,
            Dest::My(d) => d.store().read_state(dest_table, source_id).await?,
            Dest::Ice(d) => d.store().read_state(dest_table, source_id).await?,
            Dest::Bq(d) => {
                let bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, b)| b);
                d.store().read_state(bare, source_id).await?
            }
        };
        Ok(row.and_then(|r| r.watermark().map(str::to_string)))
    }

    async fn read_state_texts(
        &self,
        pairs: &[(&str, &str)],
    ) -> Result<HashMap<(String, String), String>> {
        match self {
            Dest::Pg(d) => d.store().read_state_texts(pairs).await,
            Dest::Ch(d) => d.store().read_state_texts(pairs).await,
            Dest::My(d) => d.store().read_state_texts(pairs).await,
            Dest::Ice(d) => d.store().read_state_texts(pairs).await,
            Dest::Bq(d) => d.store().read_state_texts(pairs).await,
        }
    }

    async fn user_columns(&self, dest_table: &str) -> Result<Option<Vec<String>>> {
        match self {
            Dest::Pg(d) => d.user_columns(dest_table).await,
            Dest::Ch(d) => d.user_columns(dest_table).await,
            Dest::My(d) => d.user_columns(dest_table).await,
            Dest::Ice(d) => d.user_columns(dest_table).await,
            Dest::Bq(d) => d.user_columns(dest_table).await,
        }
    }

    /// The source relation oid this member was bootstrapped from, if the
    /// destination recorded one (N7, B339).
    async fn source_rel(&self, dest_table: &str, source_id: &str) -> Result<Option<u32>> {
        match self {
            Dest::Pg(d) => d.store().source_rel(dest_table, source_id).await,
            Dest::Ch(d) => d.store().source_rel(dest_table, source_id).await,
            Dest::My(d) => d.store().source_rel(dest_table, source_id).await,
            Dest::Ice(d) => d.store().source_rel(dest_table, source_id).await,
            Dest::Bq(d) => d.store().source_rel(dest_table, source_id).await,
        }
    }

    async fn set_source_rel(&self, dest_table: &str, source_id: &str, relid: u32) -> Result<()> {
        match self {
            Dest::Pg(d) => d.store().set_source_rel(dest_table, source_id, relid).await,
            Dest::Ch(d) => d.store().set_source_rel(dest_table, source_id, relid).await,
            Dest::My(d) => d.store().set_source_rel(dest_table, source_id, relid).await,
            Dest::Ice(d) => d.store().set_source_rel(dest_table, source_id, relid).await,
            Dest::Bq(d) => d.store().set_source_rel(dest_table, source_id, relid).await,
        }
    }

    async fn set_source_rels(&self, entries: &[(&str, &str, u32)]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        match self {
            Dest::Bq(d) => d.store().set_source_rels(entries).await,
            _ => {
                for &(dt, sid, relid) in entries {
                    self.set_source_rel(dt, sid, relid).await?;
                }
                Ok(())
            }
        }
    }

    /// Once per table at run start, on a table that ALREADY has state: the
    /// destination's shape must match `changelog`. A fresh bootstrap builds the
    /// right shape by construction, and the apply path is too late — an empty
    /// drain never calls it. Only the analytical destinations have two shapes.
    async fn precheck_mode(&self, dest_table: &str, changelog: bool) -> Result<()> {
        match self {
            Dest::Ch(d) => d.precheck_mode(dest_table, changelog).await,
            Dest::Bq(d) => d.precheck_mode(dest_table, changelog).await,
            Dest::Pg(_) | Dest::My(_) | Dest::Ice(_) => Ok(()),
        }
    }

    /// Can this table's changelog DDL actually be built? Asked for EVERY member
    /// of a group before ANY of them is rebuilt, so a bad expression costs
    /// nothing instead of tearing the group.
    async fn validate_changelog_ddl(
        &self,
        dest_table: &str,
        partition_by: Option<&str>,
        order_by: Option<&str>,
    ) -> Result<()> {
        match self {
            Dest::Ch(d) => {
                d.validate_changelog_ddl(dest_table, partition_by, order_by)
                    .await
            }
            Dest::Bq(d) => {
                d.validate_changelog_ddl(dest_table, partition_by, order_by)
                    .await
            }
            // The row stores refuse changelog=True outright, upstream of this.
            Dest::Pg(_) | Dest::My(_) | Dest::Ice(_) => Ok(()),
        }
    }

    /// Destination-specific knobs for the bootstrap's full load.
    fn tweak_bootstrap_opts(&self, o2: &mut TransferOptions, pk_cols: &[String]) {
        match self {
            Dest::Pg(_) | Dest::My(_) | Dest::Ice(_) => {}
            Dest::Ch(d) => d.tweak_bootstrap_opts(o2, pk_cols),
            // An empty source still needs its target (D4). Pass up to 4 PK
            // columns via `bq_cluster_by` (not ClickHouse-only `order_by`) so
            // BigQuery's initial Load Job creates staging + final tables
            // natively clustered on the PK, letting `cluster_target` skip its
            // expensive post-bootstrap CTAS rewrite.
            Dest::Bq(_) => {
                o2.publish_empty = true;
                if !o2.changelog
                    && o2.bq_cluster_by.is_none()
                    && std::env::var("APITAP_BQ_CLUSTER").as_deref() != Ok("0")
                    && !pk_cols.is_empty()
                {
                    o2.bq_cluster_by = Some(
                        pk_cols
                            .iter()
                            .take(4)
                            .cloned()
                            .collect::<Vec<_>>()
                            .join(","),
                    );
                }
            }
        }
    }

    /// After the bootstrap's full load landed, inside `u`: add identity where
    /// the engine needs one (or rebuild the table as a changelog). Returns the
    /// watermark the unit's close writes — the slot's LSN.
    #[allow(clippy::too_many_arguments)]
    async fn bootstrap_finish(
        &self,
        u: &mut Unit<'_>,
        dest_table: &str,
        source_id: &str,
        pk_cols: &[String],
        lsn: u64,
        rows: u64,
        changelog: bool,
        partition_by: Option<&str>,
        order_by: Option<&str>,
    ) -> Result<Watermark> {
        match (self, u, changelog) {
            (Dest::Ch(d), Unit::Ch(u), true) => {
                d.changelog_bootstrap_finish(
                    u,
                    dest_table,
                    source_id,
                    pk_cols,
                    lsn,
                    partition_by,
                    order_by,
                )
                .await?
            }
            (Dest::Bq(d), Unit::Bq(u), true) => {
                d.changelog_bootstrap_finish(
                    u,
                    dest_table,
                    source_id,
                    pk_cols,
                    lsn,
                    partition_by,
                    order_by,
                )
                .await?
            }
            (_, _, true) => return Err(Error::InvalidInput(CHANGELOG_DEST_MSG.into())),
            (Dest::Pg(d), Unit::Pg(u), false) => d.bootstrap_finish(u, dest_table, pk_cols).await?,
            (Dest::Ch(d), Unit::Ch(u), false) => d.bootstrap_finish(u, dest_table).await?,
            (Dest::My(d), Unit::My(u), false) => d.bootstrap_finish(u, dest_table, pk_cols).await?,
            (Dest::Ice(d), Unit::Ice(_), false) => d.bootstrap_finish(dest_table, pk_cols).await?,
            (Dest::Bq(d), Unit::Bq(u), false) => {
                d.bootstrap_finish(u, dest_table, pk_cols, rows).await?
            }
            _ => return Err(mismatch()),
        }
        Ok(Watermark::Set {
            table: dest_table.into(),
            source_id: source_id.into(),
            lsn,
            rows,
        })
    }

    /// Apply one table's window inside `u`, and name the watermark the unit's
    /// close writes. The window's lane decides the path: a changelog body goes
    /// to a changelog apply, a replica body to a replica apply, and the table's
    /// columns and keys are the ones its window carries. `src` is the Postgres
    /// source, for the one destination that reads it back (Iceberg's TOAST
    /// refetch); the MySQL binlog path has none, and Iceberg is refused before
    /// it.
    async fn apply(
        &self,
        u: &mut Unit<'_>,
        dest_table: &str,
        qualified: &str,
        source_id: &str,
        o: &DrainOutcome,
        src: Option<&PgPool>,
    ) -> Result<(u64, Watermark)> {
        match (self, u, o.slice(qualified)) {
            (Dest::Ch(d), Unit::Ch(u), Slice::Changelog(w)) => {
                d.apply_changelog(u, dest_table, w, &o.id, source_id).await
            }
            // A group of one, in either lane: the per-member path (the MySQL
            // source's windows).
            (Dest::Bq(_), Unit::Bq(u), _) => {
                let one = [(
                    dest_table.to_string(),
                    qualified.to_string(),
                    source_id.to_string(),
                )];
                let mut v = self.apply_group(u, &one, o, 1).await?;
                v.pop().ok_or_else(mismatch)
            }
            (_, _, Slice::Changelog(_)) => Err(Error::InvalidInput(CHANGELOG_DEST_MSG.into())),
            (Dest::Pg(d), Unit::Pg(u), Slice::Replica(w)) => {
                d.apply(u, dest_table, w, &o.id, source_id).await
            }
            (Dest::Ch(d), Unit::Ch(u), Slice::Replica(w)) => {
                d.apply(u, dest_table, w, &o.id, source_id, o.binary).await
            }
            (Dest::My(d), Unit::My(u), Slice::Replica(w)) => {
                d.apply(u, dest_table, w, &o.id, source_id).await
            }
            (Dest::Ice(d), Unit::Ice(u), Slice::Replica(w)) => {
                let src_wrap = src.map(Source);
                d.apply(
                    u,
                    dest_table,
                    qualified,
                    w,
                    o.binary,
                    &o.id,
                    source_id,
                    src_wrap.as_ref(),
                )
                .await
            }
            _ => Err(mismatch()),
        }
    }

    /// The unit that held `dest_table`'s window is closed, `ok` when it
    /// committed: a changelog destination's replay memo learns the marker the
    /// window wrote only now, and forgets the table on any failure (brief §0
    /// L14).
    fn settle(&self, dest_table: &str, source_id: &str, ok: bool) {
        match self {
            Dest::Ch(d) => d.settle(dest_table, source_id, ok),
            Dest::Bq(d) => d.settle(dest_table, source_id, ok),
            Dest::Pg(_) | Dest::My(_) | Dest::Ice(_) => {}
        }
    }

    /// BigQuery: a whole group's window in ONE unit. A MERGE carries ~7.3 s of
    /// fixed job overhead, so paying it once per GROUP instead of once per
    /// TABLE is the biggest lever the profile found; the unit's close commits
    /// every member's statements with its own watermark.
    async fn apply_group(
        &self,
        u: &mut BqUnit<'_>,
        members: &[crate::logbased::dest_bq::Member],
        outcome: &DrainOutcome,
        lanes: usize,
    ) -> Result<Vec<(u64, Watermark)>> {
        match self {
            Dest::Bq(d) => d.apply_group(u, members, outcome, lanes).await,
            _ => Err(mismatch()),
        }
    }

    /// Per-window buffered-bytes budget for THIS destination. BigQuery is
    /// latency-bound (one job round-trip per window) so it fills a bigger
    /// window; the CPU-bound paths stay on the small default.
    fn cdc_window_bytes(&self) -> usize {
        match self {
            Dest::Bq(_) => cdc_full_window_budget(),
            Dest::Ch(_) | Dest::Ice(_) => cdc_ch_window_budget(),
            _ => cdc_window_budget(),
        }
    }

    fn my_cdc_window_bytes(&self) -> usize {
        match self {
            Dest::Bq(_) => cdc_full_window_budget(),
            // Keep the M-61 `/ 2` split for two overlapped drain/apply windows
            // up to 64 MiB so repeated updates to the same PKs collapse in
            // memory before flushing to ClickHouse/Iceberg (keeps 0.5c/256m at 14.5 MiB).
            Dest::Ch(_) | Dest::Ice(_) => env_window_override()
                .unwrap_or_else(|| (window_budget() / 2).clamp(1 << 20, 64 << 20)),
            _ => cdc_window_budget(),
        }
    }

    /// How many of a group's tables may be applied AT ONCE within one window.
    /// `1` = the serial loop.
    ///
    /// Only BigQuery went above 1 before the lane pool: its per-table apply is
    /// a job round-trip that spends almost no local CPU, so a serial group
    /// pays the round-trip once per table. It is a bounded pool, not an
    /// unbounded fan-out — a 100-table group firing 100 load jobs and 100
    /// MERGE transactions at once would trip BigQuery's concurrent-job limits
    /// and make every transaction contend on the shared `_apitap_state` row
    /// set. ClickHouse joins it with the measured lane pool below; the
    /// CPU-bound Pg/MySQL paths stay serial.
    fn apply_lanes(&self) -> usize {
        // One lever for every destination: the per-table bodies are slices of
        // the SAME window (each event belongs to one table), so N concurrent
        // applies materialize ~one window's worth of bodies in total — not N
        // windows. Safe concurrently: PgDest runs each apply in its own pooled
        // connection/tx, ChDest is an HTTP client with Mutex'd memo state, and
        // MySQL TEMPORARY tables are per-connection.
        if let Ok(n) = std::env::var("APITAP_CDC_APPLY_LANES")
            .unwrap_or_default()
            .parse::<usize>()
        {
            return n.clamp(1, 64);
        }
        match self {
            Dest::Bq(_) => bq_apply_lanes(),
            Dest::Ch(_) => ch_apply_lanes(
                crate::pipeline::mem_limit_bytes(),
                crate::pipeline::cpu_limit_cores(),
            ),
            Dest::Ice(_) => ice_apply_lanes(crate::pipeline::mem_limit_bytes()),
            // CPU-bound paths default to serial until a measured win says
            // otherwise — at 0.5 core, concurrent CPU work shares the same
            // quota; only the round-trip waits can overlap.
            _ => 1,
        }
    }

    /// How many of a group's tables a BOOTSTRAP may load at once. This is NOT
    /// the window lane pool: a window's lanes price SLICES of one window, but
    /// a bootstrap loads WHOLE tables through `transfer_within`, and every one
    /// of those plans its pipes against the entire cgroup budget
    /// (`pipeline::knobs` reads the limit itself) — so N concurrent loads each
    /// claim the whole cage. The first B2 wheel let the lane pool drive this
    /// and OOM-killed the 30-table bootstrap in 256 MB, a load 0.57.0 ran
    /// serially in 179 MB. Row stores therefore stay serial; only BigQuery's
    /// server-side load jobs fan out, as they always have.
    fn bootstrap_lanes(&self) -> usize {
        match self {
            Dest::Bq(_) => bq_bootstrap_lanes(),
            _ => 1,
        }
    }
}

/// Concurrent Iceberg applies per window, bounded by the container's memory
/// limit so multi-table WAN CDC (e.g. 10 dirty tables to AWS S3 Tables) overlaps
/// S3/catalog RTTs without breaching the 256 MB cage ceiling (<= 205 MB peak).
/// Each lane encodes only its own table's slice of the ONE shared window.
fn ice_apply_lanes(mem: Option<u64>) -> usize {
    const CAP: usize = 16;
    match mem {
        Some(m) if m <= (320 << 20) => {
            ((m.saturating_sub(96 << 20) / (24 << 20)) as usize).clamp(2, 6)
        }
        Some(m) => ((m.saturating_sub(96 << 20) / (24 << 20)) as usize).clamp(2, CAP),
        None => 12,
    }
}

/// Concurrent ClickHouse applies per window, from BOTH the memory and the CPU
/// budget.
///
/// The measured 30-table steady profile at 0.5 CPU / 256 MB applied 10,072
/// changes/s with the client at 13 % of its quota: each member's apply is a
/// handful of statements that WAIT on the destination, and the serial loop
/// pays that wait once per member. The members of one window are independent
/// — each opens its own unit over its own lease key — so their statements may
/// overlap without changing a single predicate, watermark or fence. Bounded
/// by memory the way BigQuery's pool is: each in-flight apply renders only its
/// table's slice of the window, and the slices partition one window, so the
/// pool does not multiply the window's residency. Lever: `APITAP_CDC_APPLY_LANES`.
///
/// Memory: ~96 MiB of working base, then one lane per 20 MiB of headroom,
/// floored at 1 and capped at 16. The 20 MiB is the measured WORST-CASE
/// marginal lane cost on the 30-table shape, not the 2-CPU average: with
/// 64 MiB windows, 16 lanes at 2 CPU peaked 250.6 MB in the 256 MB cage, and
/// the same jump at 4 CPU — where the drain overlaps a second full window —
/// OOM-killed the run. 20 MiB/lane resolves a 256 MB cage to 8 lanes whatever
/// the quota (the bound the B1 campaign measured safe), and a 512 MB cage to
/// 16.
///
/// CPU: destination-latency bound, so more quota may hold more statements in
/// flight — but only while the memory bound holds them. `round(16*c)` with a
/// floor of 8 (the measured best at 0.5 core) is the latency-side ask; the
/// SMALLER of the two bounds wins. On the 256 MB target the memory bound wins
/// at every quota; the quota only buys lanes from ~416 MB up, where 1 CPU
/// reaches 16.
fn ch_apply_lanes(mem: Option<u64>, cpu: Option<f64>) -> usize {
    const CAP: usize = 16;
    let mem_bound = match mem {
        Some(m) => ((m.saturating_sub(96 << 20) / (20 << 20)) as usize).clamp(1, CAP),
        None => CAP,
    };
    let cpu_bound = match cpu {
        Some(c) => ((c * 16.0).round() as usize).clamp(8, CAP),
        None => CAP,
    };
    mem_bound.min(cpu_bound)
}

/// Concurrent BigQuery full-table bootstrap loads.
///
/// Unlike incremental CDC windows (~12 MiB NDJSON each), each full-table
/// BigQuery bootstrap runs `SharedBqHub` wire-to-Parquet multipart uploads
/// (~80-120 MiB peak on wide JSONB tables). Running 8 concurrent loads inside
/// a 256 MiB cage OOM-killed 100-table bootstraps; capping at 2 concurrent
/// loads at <= 320 MiB (paired with `bootstrap_budget_denom` dividing the
/// memory share by `concurrency`) overlaps BigQuery's ~3.5 s server-side job
/// commit latency while keeping RSS well inside 256 MiB.
fn bq_bootstrap_lanes_for_mem(mem: Option<u64>) -> usize {
    const CAP: usize = 4;
    match mem {
        Some(m) if m <= (320 << 20) => 2,
        Some(m) => ((m / (128 << 20)) as usize).clamp(2, CAP),
        None => CAP,
    }
}

fn bq_bootstrap_lanes() -> usize {
    if let Ok(n) = std::env::var("APITAP_BQ_BOOTSTRAP_LANES")
        .unwrap_or_default()
        .parse::<usize>()
    {
        return n.clamp(1, 16);
    }
    // Preserve backward compatibility when operators explicitly set APITAP_BQ_APPLY_LANES.
    if let Ok(n) = std::env::var("APITAP_BQ_APPLY_LANES")
        .unwrap_or_default()
        .parse::<usize>()
    {
        return n.clamp(1, 16);
    }
    bq_bootstrap_lanes_for_mem(crate::pipeline::mem_limit_bytes())
}

/// Memory budget divisor for each concurrent `transfer_within` bootstrap load:
/// every active bootstrap lane AND every sibling draining group shares the
/// same container cgroup cap.
fn bootstrap_budget_denom(concurrency: usize, draining: usize) -> usize {
    concurrency.max(1).saturating_mul(1 + draining)
}

/// Concurrent BigQuery applies per window.
/// Bounded by memory — each in-flight apply materializes its slice of the window
/// as an NDJSON body — and capped at 8, past which the wall is BigQuery's own
/// job scheduling and the transactions start contending. Lever:
/// `APITAP_BQ_APPLY_LANES`.
fn bq_apply_lanes() -> usize {
    const CAP: usize = 8;
    if let Ok(n) = std::env::var("APITAP_BQ_APPLY_LANES")
        .unwrap_or_default()
        .parse::<usize>()
    {
        return n.clamp(1, 64);
    }
    match crate::pipeline::mem_limit_bytes() {
        // ~12 MiB of materialized body per lane over a ~96 MiB working base.
        Some(m) => ((m.saturating_sub(96 << 20) / (12 << 20)) as usize).clamp(1, CAP),
        None => CAP,
    }
}

/// One member of the slot group.
pub(super) struct TableCtx {
    /// The table argument as the caller gave it (drives the bootstrap's
    /// recursive `transfer`).
    pub(super) table_arg: String,
    /// Resolved "schema.table" on the source (matches pgoutput's Relation).
    pub(super) qualified: String,
    pub(super) dest_table: String,
    pub(super) pk_cols: Vec<String>,
    /// Per-table state key — the same identity a single-table run would use,
    /// so state stays discoverable regardless of grouping.
    pub(super) source_id: String,
    /// The table's `pg_class` oid when the run began (N7).
    pub(super) relid: u32,
}

/// Bytes of row data one drain window may buffer before it must apply.
/// Derived from the cgroup memory limit so CDC fits the same containers the
/// bulk paths fit (44 MB is the measured single-pipe floor). The runtime
/// baseline (interpreter + tokio + connection buffers) is reserved first;
/// the collapsed window's REAL footprint runs ~3× the byte counter (hash
/// map + Vec overhead) and the apply renders one body copy — hence /8 of
/// what remains. No cgroup limit = 256 MiB, still bounded on big boxes.
/// A single transaction always buffers whole regardless of the budget
/// (pgoutput v1 only ships a transaction after its commit).
fn window_budget() -> usize {
    const DEFAULT: usize = 256 << 20;
    const BASELINE: u64 = 24 << 20;
    match crate::pipeline::mem_limit_bytes() {
        Some(m) => ((m.saturating_sub(BASELINE) / 8) as usize).clamp(2 << 20, DEFAULT),
        None => DEFAULT,
    }
}

/// `APITAP_CDC_WINDOW_BYTES`, if set, forces the per-window buffered-bytes
/// budget for every CDC drain (min 1 MiB).
fn env_window_override() -> Option<usize> {
    std::env::var("APITAP_CDC_WINDOW_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .map(|n| n.max(1 << 20))
}

/// Per-window buffered-bytes budget for the CPU-bound apply paths (SQL / CH /
/// MySQL): keeps two overlapped windows resident under the memory cap, and a
/// bigger window buys them nothing (their apply cost is per-row CPU, not a fixed
/// per-window round-trip). 24 MiB ceiling.
fn cdc_window_budget() -> usize {
    env_window_override().unwrap_or_else(|| (window_budget() / 2).clamp(1 << 20, 24 << 20))
}

/// ClickHouse CDC window budget for Postgres sources: keeps the M-61 safe `/ 2`
/// split at 256 MB (14.5 MiB) while lifting the 24 MiB ceiling to 128 MiB on
/// multi-GB containers so catch-up runs don't fragment into dozens of tiny parts.
fn cdc_ch_window_budget() -> usize {
    env_window_override().unwrap_or_else(|| (window_budget() / 2).clamp(1 << 20, 128 << 20))
}

/// The FULL per-window budget (no /2, no 24 MiB clamp). For the latency-bound
/// lanes whose windows do not overlap: BigQuery (each window is a load + MERGE
/// round-trip, measured to roughly halve wall time). MySQL had it too (G1.3)
/// until its drain and apply began to overlap (MASTER M-61).
fn cdc_full_window_budget() -> usize {
    env_window_override().unwrap_or_else(window_budget)
}

pub(crate) async fn run_task(
    src_url: &str,
    dst_url: &str,
    table: &str,
    opts: &TransferOptions,
) -> Result<TransferReport> {
    let started = std::time::Instant::now();
    let (rows, parallel) = run_group(
        src_url,
        dst_url,
        std::slice::from_ref(&table.to_string()),
        opts,
        1,
    )
    .await
    .map(|mut v| v.pop().expect("one result per table"))?;
    Ok(TransferReport {
        rows,
        elapsed_ms: started.elapsed().as_millis() as u64,
        parallel,
    })
}

pub(crate) async fn run_many(
    src_url: &str,
    dst_url: &str,
    tables: &[String],
    opts: &TransferOptions,
) -> Result<MultiReport> {
    let started = std::time::Instant::now();
    if tables.is_empty() {
        // An empty list reached slots= arithmetic (`div_ceil(0)`) and
        // panicked instead of saying what was wrong.
        return Err(Error::InvalidInput(
            "log_based: the tables list is empty".into(),
        ));
    }
    if opts.dest_table.is_some() {
        return Err(Error::InvalidInput(
            "dest_table applies to single-table transfers — multi-table runs \
             keep the source names"
                .into(),
        ));
    }
    if opts.slots_auto {
        let avail = if matches!(scheme(src_url), "postgres" | "postgresql") && tables.len() > 1 {
            probe_pg_available_slots(src_url).await
        } else {
            None
        };
        let n = safe_auto_slots_for(
            crate::pipeline::cpu_limit_cores().unwrap_or(1.0),
            tables.len(),
            avail,
        );
        if n > 1 {
            return run_sloted(src_url, dst_url, tables, opts, n, started).await;
        }
        // One slot is the single-slot path below.
    }
    match opts.slots.unwrap_or(1) {
        0 => {
            return Err(Error::InvalidInput(
                "slots must be at least 1 (or omitted for the single-slot default)".into(),
            ))
        }
        1 => {}
        n => return run_sloted(src_url, dst_url, tables, opts, n, started).await,
    }
    let per_table_started = std::time::Instant::now();
    let results = run_group(src_url, dst_url, tables, opts, 1).await?;
    let elapsed = per_table_started.elapsed().as_millis() as u64;
    let budget = results.iter().map(|(_, p)| *p).max().unwrap_or(1);
    Ok(MultiReport {
        rows: results.iter().map(|(r, _)| *r).sum(),
        elapsed_ms: started.elapsed().as_millis() as u64,
        budget,
        tables: tables
            .iter()
            .zip(results)
            .map(|(t, (rows, parallel))| TableResult {
                table: t.clone(),
                rows,
                elapsed_ms: elapsed,
                parallel,
                error: None,
            })
            .collect(),
    })
}

/// `slots=N`: split the tables into N groups, each with its OWN replication
/// slot, and run the N pipelines CONCURRENTLY — one OS thread per group, each
/// with its own current_thread runtime.
///
/// The thread-per-group shape is not incidental: it reproduces the measured
/// receipt (4 separate 1-slot processes → 278,947 changes/s where 1 slot did
/// 121,789) and keeps each pipeline's Bytes refcounts on one thread — the
/// uncontended-atomics design the CDC path already relies on (see the shim's
/// `run_cdc` rationale). What it buys is the SOURCE's parallelism: Postgres
/// decodes each slot in one walsender process, so N slots put N cores of
/// decoding to work where one slot pegs a single core.
///
/// Group assignment is a pure function of (sorted table list, N), so re-runs
/// resume the same slots. A failed group does not roll back the others: every
/// group owns an independent slot and watermark, its committed progress is
/// durable, and the retry resumes all groups from their own state.
async fn run_sloted(
    src_url: &str,
    dst_url: &str,
    tables: &[String],
    opts: &TransferOptions,
    slots: usize,
    started: std::time::Instant,
) -> Result<MultiReport> {
    if scheme(src_url) == "mysql" {
        return Err(Error::InvalidInput(
            "slots applies to Postgres sources — MySQL has ONE binlog stream, \
             so N groups would each decode the full binlog for no shared gain"
                .into(),
        ));
    }
    if !matches!(scheme(src_url), "postgres" | "postgresql") {
        return Err(Error::InvalidInput(format!(
            "log_based needs a Postgres source (logical replication) or a \
             MySQL source (binlog) — got '{}'",
            scheme(src_url)
        )));
    }
    // Duplicates across groups would give one table two slots that both
    // decode and both apply it; the single-group path catches duplicates via
    // colliding destination names, so mirror that here on the raw list.
    {
        let mut seen = tables.to_vec();
        seen.sort_unstable();
        seen.dedup();
        if seen.len() != tables.len() {
            return Err(Error::InvalidInput(
                "log_based: the tables list has duplicates".into(),
            ));
        }
    }
    let n = slots.min(tables.len());

    // Deterministic membership: sort, then cut into N contiguous chunks. Same
    // list + same `slots` → same groups → same hashed slot names → resume.
    let mut sorted = tables.to_vec();
    sorted.sort_unstable();
    let per = sorted.len().div_ceil(n);
    let groups: Vec<Vec<String>> = sorted.chunks(per).map(|c| c.to_vec()).collect();
    let n = groups.len(); // chunking can produce fewer groups than asked

    let mut handles = Vec::with_capacity(n);
    let mut rxs = Vec::with_capacity(n);
    for g in &groups {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (su, du, o2, g) = (
            src_url.to_string(),
            dst_url.to_string(),
            opts.clone(),
            g.clone(),
        );
        handles.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio current_thread runtime");
            // B393: Scope all runtime-bound connection pools to this slot
            // group's runtime and tear them down inside `rt.block_on` BEFORE
            // `drop(rt)` so shutting down one group never kills sibling groups'
            // HTTP/PG/S3 pools or leaks idle Postgres connections.
            let scope_id = crate::pool_scope::next_runtime_pool_scope();
            let _scope_guard = crate::pool_scope::RuntimePoolScopeGuard::enter(scope_id);
            let res = rt.block_on(async {
                let out = run_group(&su, &du, &g, &o2, n).await;
                crate::pool_scope::close_runtime_pool_scope(scope_id).await;
                out
            });
            drop(_scope_guard);
            drop(rt);
            let _ = tx.send(res);
        }));
        rxs.push(rx);
    }
    // Collect every group before judging any: the others keep draining to
    // their own watermarks even when one fails, so their work is never wasted.
    let mut outcomes: Vec<Result<Vec<(u64, usize)>>> = Vec::with_capacity(n);
    for rx in rxs {
        outcomes.push(match rx.await {
            Ok(res) => res,
            Err(_) => Err(Error::Transfer(
                "slot group thread died before reporting".into(),
            )),
        });
    }
    // Off the async worker: each thread has reported, but joining it waits
    // for its own runtime's shutdown, and a blocking join on this executor
    // stalls every task scheduled beside it meanwhile (P2).
    let _ = tokio::task::spawn_blocking(move || {
        for h in handles {
            let _ = h.join();
        }
    })
    .await;
    let elapsed_all = started.elapsed().as_millis() as u64;

    // A failed group fails ITS tables, each named in the report, and nothing
    // else: every group holds its own tenure over its own members, so one
    // group evicted, refused or broken leaves the others' windows and
    // watermarks standing. The caller sees the partial failure the way every
    // multi-table run reports one (`MultiTransferError`, whose report lists
    // each table's outcome) instead of one error that hid what succeeded.
    let mut by_table: HashMap<String, std::result::Result<(u64, usize), String>> = HashMap::new();
    for (gi, out) in outcomes.into_iter().enumerate() {
        match out {
            Ok(v) => {
                for (t, r) in groups[gi].iter().zip(v) {
                    by_table.insert(t.clone(), Ok(r));
                }
            }
            Err(e) => {
                let why = format!(
                    "slot group {}/{n} ({}) failed: {e} — the other groups own \
                     independent slots and watermarks, their committed progress is \
                     durable, and a retry resumes every group from its own state",
                    gi + 1,
                    groups[gi].join(", "),
                );
                for t in &groups[gi] {
                    by_table.insert(t.clone(), Err(why.clone()));
                }
            }
        }
    }
    let ok = || by_table.values().filter_map(|r| r.as_ref().ok());
    Ok(MultiReport {
        rows: ok().map(|(r, _)| *r).sum(),
        elapsed_ms: elapsed_all,
        budget: ok().map(|(_, p)| *p).max().unwrap_or(1),
        tables: tables
            .iter()
            .map(|t| {
                let (rows, parallel, error) = match &by_table[t] {
                    Ok((r, p)) => (*r, *p, None),
                    Err(e) => (0, 1, Some(e.clone())),
                };
                TableResult {
                    table: t.clone(),
                    rows,
                    elapsed_ms: elapsed_all,
                    parallel,
                    error,
                }
            })
            .collect(),
    })
}

/// Run one slot group. Returns (rows, parallel) per table, caller order.
/// A failure anywhere fails the WHOLE group — the slot is only confirmed
/// past windows every member committed, so nothing is ever lost.
/// `budget_denom` divides the drain's per-window byte budget: with `slots=N`
/// there are N of these pipelines in ONE process, and the recorded memory
/// ceiling (bounded by the largest transaction) must hold for their SUM.
async fn run_group(
    src_url: &str,
    dst_url: &str,
    tables: &[String],
    opts: &TransferOptions,
    budget_denom: usize,
) -> Result<Vec<(u64, usize)>> {
    if tables.is_empty() {
        return Err(Error::InvalidInput("tables list is empty".into()));
    }
    precheck_changelog(dst_url, opts)?;
    // A transaction cap the cage cannot honour is refused before anything is
    // read: a bootstrap run never reaches a drain, and passed a 1G cap in a
    // 256 MiB cage silently (round P, p13).
    crate::logbased::drain::check_tx_env()?;
    if scheme(src_url) == "mysql" {
        return run_group_mysql(src_url, dst_url, tables, opts).await;
    }
    if !matches!(scheme(src_url), "postgres" | "postgresql") {
        return Err(Error::InvalidInput(format!(
            "log_based needs a Postgres source (logical replication) or a \
             MySQL source (binlog) — got '{}'",
            scheme(src_url)
        )));
    }
    // Vet the URL's ssl mode BEFORE anything opens a socket. The control pool
    // below is sqlx's, and sqlx supports a mode this client does not
    // (`verify-ca`) — without this, a URL asking for it would open a pool
    // fine and then fail deep in the replication connection, or worse, fail
    // with sqlx's certificate error and leave the user reading about
    // certificates when the real answer is "that mode is not implemented
    // here". One parse, up front, so the message is the right one.
    crate::wire::walsender::check_ssl_mode(src_url)?;
    let dest = std::sync::Arc::new(Dest::connect(dst_url).await?);

    // The pool gets the TLS default (review P0-3); the walsender URL below
    // keeps its own mode negotiation, so only this binding is rewritten.
    let src_pool_url = crate::dialect::postgres::secure_url(src_url);
    let src = connect_cdc_control_pool(src_url, &src_pool_url).await?;

    // Resolve every member: real (schema, name) + PK on the source.
    let single = tables.len() == 1;
    let mut ctxs = Vec::with_capacity(tables.len());
    // publish_via_partition_root exists from PostgreSQL 13. Before that a
    // partitioned parent cannot be published usefully at all, so it is refused
    // up front — by us, with the reason, rather than later by the server with
    // a message about publications.
    let server_num: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
        .fetch_one(&src)
        .await
        .map_err(db_err)?;
    // Whether any member has a STORED generated column the publication must
    // carry (R21, PostgreSQL 18).
    let mut gencols = false;
    for t in tables {
        let (schema_name, bare, partitioned) = resolve_table(&src, t).await?;
        let qualified = format!("{schema_name}.{bare}");
        if partitioned && server_num < 130_000 {
            return Err(Error::InvalidInput(format!(
                "log_based: {qualified} is a partitioned table and this server is \
                 PostgreSQL {} — replicating a partitioned parent needs \
                 publish_via_partition_root, which arrived in PostgreSQL 13. \
                 Upgrade the server, or CDC the leaf partitions individually.",
                server_num / 10_000
            )));
        }
        let pk_cols = pk_columns(&src, &qualified).await?;
        if pk_cols.is_empty() {
            return Err(Error::InvalidInput(format!(
                "log_based: {qualified} has no primary key — updates/deletes \
                 need an identity. Add a PK (or ask for REPLICA IDENTITY FULL \
                 support)"
            )));
        }
        // REPLICA IDENTITY NOTHING is refused here rather than when the
        // first Relation message arrives. By then the bootstrap has already
        // run a full load and written a watermark, so the run fails AFTER
        // moving data — and on a group, after some members committed. The
        // catalog answers this question before anything is touched.
        let probe: Option<(String, i64)> = sqlx::query_as(
            "SELECT relreplident::text, c.oid::int8 FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
        )
        .bind(&schema_name)
        .bind(&bare)
        .fetch_optional(&src)
        .await
        .map_err(|e| Error::Transfer(format!("log_based: replica identity probe: {e}")))?;
        let (ident, relid) = match probe {
            Some((i, oid)) => (Some(i), u32::try_from(oid).unwrap_or(0)),
            None => (None, 0),
        };
        if ident.as_deref() == Some("n") {
            return Err(Error::InvalidInput(format!(
                "log_based: {qualified} has REPLICA IDENTITY NOTHING — its updates \
                 and deletes reach the WAL with no key, so there is no way to say \
                 WHICH row changed. Run: ALTER TABLE {qualified} REPLICA IDENTITY \
                 DEFAULT (or FULL), then re-run."
            )));
        }
        // R21: pgoutput sends a generated column only on PG 18, only STORED,
        // and only when the publication asks for it. Elsewhere the bootstrap
        // copied the column and every later change landed it NULL or stale;
        // only a Postgres destination recomputes it.
        if !matches!(*dest, Dest::Pg(_)) && server_num >= 120_000 {
            let gen: Vec<(String, String)> = sqlx::query_as(
                "SELECT attname::text, attgenerated::text FROM pg_attribute \
                 WHERE attrelid = $1::oid AND attnum > 0 AND NOT attisdropped \
                   AND attgenerated <> '' ORDER BY attnum",
            )
            .bind(i64::from(relid))
            .fetch_all(&src)
            .await
            .map_err(db_err)?;
            let unsent: Vec<&str> = gen
                .iter()
                .filter(|(_, g)| g != "s" || server_num < 180_000)
                .map(|(n, _)| n.as_str())
                .collect();
            if !unsent.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "log_based: {qualified} has generated column(s) {} that the WAL never \
                     carries (pgoutput publishes only STORED ones, from PostgreSQL 18), \
                     so every change would land them NULL or stale at this destination. \
                     Replicate to Postgres, upgrade the source to 18 (STORED columns), or \
                     make them plain columns kept by a trigger",
                    unsent.join(", ")
                )));
            }
            gencols |= !gen.is_empty();
        }
        let dest_table = if single {
            opts.dest_table.clone().unwrap_or_else(|| bare.clone())
        } else {
            bare.clone()
        };
        ctxs.push(TableCtx {
            table_arg: t.clone(),
            qualified,
            dest_table,
            source_id: crate::pipeline::source_identity(src_url, t),
            pk_cols,
            relid,
        });
    }
    {
        let mut dests: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
        dests.sort_unstable();
        dests.dedup();
        if dests.len() != ctxs.len() {
            return Err(Error::InvalidInput(
                "log_based: two tables resolve to the same destination name".into(),
            ));
        }
    }

    // Stable slot/publication names, destination-aware; `slot_legacy` is the
    // pre-0.59 spelling a pipeline with existing state may still own. Which
    // one this run uses is decided AFTER the state read (a fresh pipeline
    // always uses the new name; one with state keeps its own slot), so
    // `ensure_publication` moved inside the block below.
    let (slot_new, slot_legacy) =
        slot_names(&ctxs, single, &crate::pipeline::source_origin(dst_url));
    let qualified_all: Vec<&str> = ctxs.iter().map(|c| c.qualified.as_str()).collect();

    // THE TENURE — before the bootstrap decision, before a watermark is read,
    // before a row moves. Lease first, then every member announced, then every
    // member checked, with the same artifact, minting call and verdict a bulk
    // run uses: the matrix's `log_based | anything | refused` row is only true
    // if the two lanes can actually see each other. 0.55.0 asserted that row
    // while a drain wrote and read nothing at all.
    //
    // From here every write is a unit the tenure opens, and nothing else can
    // open one; its keeper renews the lease off the window path and stops the
    // run the moment a peer claims it.
    let run = crate::naming::RunId::mint_drain(&crate::pipeline::source_origin(src_url));
    let members: Vec<String> = ctxs.iter().map(|c| c.dest_table.clone()).collect();
    dest.resolve_names(&members).await?;
    let tenure = Arc::new(Tenure::acquire(dest.clone(), &members, run).await?);

    // Everything from here is inside one arm, so the tenure is given back on
    // EVERY exit. Without it, a run refused between the scan and the drain — a
    // torn group, a mode mismatch, an unreadable watermark — left its own lock
    // behind and every later run of the table was refused over a drain that
    // never started. `e2e_state_contract.py` caught exactly that.
    let out = async {
        if let Dest::Ice(ice) = dest.as_ref() {
            use crate::logbased::ice_recovery;

            let group_sig = ice_recovery::bootstrap_group_sig(
                ctxs.iter().map(|c| (c.dest_table.as_str(), c.source_id.as_str())),
            );
            let pairs: Vec<(&str, &str)> = ctxs
                .iter()
                .map(|c| (c.dest_table.as_str(), c.source_id.as_str()))
                .collect();
            let pending_pairs: Vec<(String, String)> = ctxs
                .iter()
                .map(|c| (c.dest_table.clone(), c.source_id.clone()))
                .collect();
            let rel_items: Vec<(String, String, u32)> = ctxs
                .iter()
                .map(|c| (c.dest_table.clone(), c.source_id.clone(), c.relid))
                .collect();
            let mut wms = Vec::with_capacity(ctxs.len());
            let mut before = Vec::with_capacity(ctxs.len());
            let mut member_states = Vec::with_capacity(ctxs.len());
            for c in &ctxs {
                let (wm, raw_pending) =
                    ice.read_bootstrap_member(&c.dest_table, &c.source_id).await?;
                if wm.is_some() {
                    dest.precheck_mode(&c.dest_table, opts.changelog).await?;
                }
                let wm_u64 = wm.map(|w| w.get());
                wms.push(wm);
                before.push((wm_u64, raw_pending.clone()));
                member_states.push(ice_recovery::IceMemberState {
                    dest_table: c.dest_table.clone(),
                    qualified: c.qualified.clone(),
                    source_id: c.source_id.clone(),
                    watermark: wm_u64,
                    raw_pending,
                    current_relid: Some(c.relid),
                });
            }
            let have: Vec<&TableCtx> = ctxs
                .iter()
                .zip(&wms)
                .filter(|(_, w)| w.is_some())
                .map(|(c, _)| c)
                .collect();
            let existing = existing_slots(&src, &[slot_new.as_str(), slot_legacy.as_str()]).await?;
            let (slot_owned, slot_exists) =
                resolve_ice_pg_slot(&existing, &slot_new, &slot_legacy, have.is_empty());
            let plan = ice_recovery::classify_ice_startup(
                &member_states,
                &group_sig,
                &ice_recovery::IceEngine::Postgres {
                    slot_owned: slot_owned.clone(),
                    slot_new: slot_new.clone(),
                    slot_exists,
                },
            );
            let slot = &slot_owned;
            let publication = format!("{slot_owned}_pub");
            match plan {
                ice_recovery::IceStartupPlan::NormalBootstrap => {
                    let dest_tables: Vec<&str> =
                        ctxs.iter().map(|c| c.dest_table.as_str()).collect();
                    let old_slot_lsn = read_pg_slot_lsn(&src, &slot_new).await;
                    let existing_slot_lost = existing.iter().any(|s| {
                        s.name == slot_new
                            && s.wal_status
                                .as_deref()
                                .is_some_and(|w| w.eq_ignore_ascii_case("lost"))
                    });
                    let scan = ice
                        .inspect_group_run_markers(&dest_tables, tenure.run())
                        .await?;
                    match scan {
                        crate::sink::iceberg::GroupMarkerScan::Clean {
                            existing_tables,
                            next_epoch,
                        } => {
                            let group_lease = crate::ice_marker::EpochLease::new(
                                next_epoch,
                                uuid::Uuid::new_v4().simple().to_string(),
                            )?;
                            let fence_sig = crate::ice_marker::FenceSignal::new();
                            let gm = ice
                                .start_group_markers(
                                    tenure.run(),
                                    group_lease.clone(),
                                    fence_sig,
                                    &existing_tables,
                                )
                                .await?;
                            let res = async {
                                preflight_pg_bootstrap(&src, &dest, &ctxs).await?;
                                ensure_publication(
                                    &src,
                                    &publication,
                                    &qualified_all,
                                    &[],
                                    gencols,
                                    ChangelogDest::None,
                                )
                                .await?;
                                crate::logbased::pgpeek::ensure_shard_publications(
                                    &src,
                                    &publication,
                                    &ctxs,
                                    &dest,
                                    opts.changelog,
                                    budget_denom,
                                    gencols,
                                )
                                .await;
                                let r = bootstrap_group(
                                    src_url,
                                    dst_url,
                                    opts,
                                    &tenure,
                                    &src,
                                    slot,
                                    &publication,
                                    &ctxs,
                                    budget_denom,
                                    Some((&group_sig, &slot_new)),
                                    Some(&group_lease),
                                    Some(Arc::clone(&gm)),
                                )
                                .await?;
                                ice_recovery::set_source_rels_parallel_fenced(
                                    ice,
                                    &rel_items,
                                    Some(&group_lease),
                                    Some(&gm),
                                )
                                .await?;
                                ice_recovery::close_bootstrap_pending_strict_fenced(
                                    ice,
                                    &pending_pairs,
                                    Some(&group_lease),
                                    Some(&gm),
                                )
                                .await?;
                                Ok(r)
                            }
                            .await;
                            let owned_only = gm.fence_signal().is_fenced()
                                || matches!(&res, Err(Error::Fenced(_)));
                            gm.release_all(owned_only).await;
                            return res;
                        }
                        crate::sink::iceberg::GroupMarkerScan::NeedsTakeover {
                            existing_tables,
                            dead_markers,
                            next_epoch,
                        } => {
                            let holder = uuid::Uuid::new_v4().simple().to_string();
                            let fence_sig = crate::ice_marker::FenceSignal::new();
                            let slot_ok =
                                (slot_exists || old_slot_lsn.is_some()) && !existing_slot_lost;
                            let src_ref = &src;
                            let slot_new_ref = slot_new.as_str();
                            let old_cp_ref = old_slot_lsn.as_deref();
                            let outcome = ice
                                .execute_group_takeover(
                                    tenure.run(),
                                    holder,
                                    existing_tables,
                                    dead_markers,
                                    next_epoch,
                                    fence_sig,
                                    |fenced| {
                                        check_pg_complete_watermarks(
                                            &ctxs,
                                            fenced,
                                            &group_sig,
                                            slot,
                                            &slot_new,
                                            slot_ok,
                                        )
                                    },
                                    || async move {
                                        if let Some(cp) = old_cp_ref {
                                            drop_slot_conditional(
                                                src_ref,
                                                slot_new_ref,
                                                cp,
                                                std::time::Duration::from_millis(2500),
                                            )
                                            .await;
                                        }
                                        Ok(())
                                    },
                                )
                                .await?;
                            match outcome {
                                crate::sink::iceberg::TakeoverOutcome::CompleteWatermarksResume {
                                    fenced_tables,
                                } => {
                                    let fresh_wms =
                                        pg_watermarks_from_loaded(&ctxs, &fenced_tables)?;
                                    ice.seed_meta_cache(fenced_tables);
                                    let drained: Vec<&str> =
                                        ctxs.iter().map(|c| c.qualified.as_str()).collect();
                                    ensure_publication(
                                        &src,
                                        &publication,
                                        &qualified_all,
                                        &drained,
                                        gencols,
                                        ChangelogDest::None,
                                    )
                                    .await?;
                                    crate::logbased::pgpeek::ensure_shard_publications(
                                        &src,
                                        &publication,
                                        &ctxs,
                                        &dest,
                                        opts.changelog,
                                        budget_denom,
                                        gencols,
                                    )
                                    .await;
                                    ice_recovery::set_source_rels_parallel(ice, &rel_items).await?;
                                    ice_recovery::close_bootstrap_pending_strict(
                                        ice,
                                        &pending_pairs,
                                    )
                                    .await?;
                                    let _draining = DrainingGuard::enter();
                                    let floors: Vec<u64> =
                                        fresh_wms.iter().map(|w| w.get()).collect();
                                    let wm = *floors.iter().min().expect("nonempty");
                                    let first = drain_group(
                                        src_url,
                                        &src,
                                        tenure.clone(),
                                        slot,
                                        &publication,
                                        &ctxs,
                                        wm,
                                        floors,
                                        opts.changelog,
                                        budget_denom,
                                        false,
                                        &opts.known_pg_slots,
                                    )
                                    .await;
                                    return match first {
                                        Err(Error::Transfer(m))
                                            if m.contains(crate::logbased::drain::BINARY_HISTORIC)
                                                && crate::wire::walsender::pg_binary_setting()
                                                    .is_none() =>
                                        {
                                            crate::progress::note(&format!(
                                                "{m} — draining this run on text instead"
                                            ));
                                            let mut floors = Vec::with_capacity(ctxs.len());
                                            for c in &ctxs {
                                                let w = dest
                                                    .read_state(&c.dest_table, &c.source_id)
                                                    .await?;
                                                floors.push(
                                                    w.ok_or_else(|| {
                                                        Error::Transfer(format!(
                                                            "log_based: {}: state row vanished during the run",
                                                            c.dest_table
                                                        ))
                                                    })?
                                                    .get(),
                                                );
                                            }
                                            let wm = *floors.iter().min().expect("nonempty");
                                            wait_slot_inactive(&src, slot).await;
                                            drain_group(
                                                src_url,
                                                &src,
                                                tenure.clone(),
                                                slot,
                                                &publication,
                                                &ctxs,
                                                wm,
                                                floors,
                                                opts.changelog,
                                                budget_denom,
                                                true,
                                                &opts.known_pg_slots,
                                            )
                                            .await
                                        }
                                        r => r,
                                    };
                                }
                                crate::sink::iceberg::TakeoverOutcome::Ready {
                                    lease: group_lease,
                                    group_markers: gm,
                                    fenced_tables,
                                } => {
                                    ice.seed_meta_cache(fenced_tables);
                                    let res = async {
                                        preflight_pg_bootstrap(&src, &dest, &ctxs).await?;
                                        ensure_publication(
                                            &src,
                                            &publication,
                                            &qualified_all,
                                            &[],
                                            gencols,
                                            ChangelogDest::None,
                                        )
                                        .await?;
                                        crate::logbased::pgpeek::ensure_shard_publications(
                                            &src,
                                            &publication,
                                            &ctxs,
                                            &dest,
                                            opts.changelog,
                                            budget_denom,
                                            gencols,
                                        )
                                        .await;
                                        let r = bootstrap_group(
                                            src_url,
                                            dst_url,
                                            opts,
                                            &tenure,
                                            &src,
                                            slot,
                                            &publication,
                                            &ctxs,
                                            budget_denom,
                                            Some((&group_sig, &slot_new)),
                                            Some(&group_lease),
                                            Some(Arc::clone(&gm)),
                                        )
                                        .await?;
                                        ice_recovery::set_source_rels_parallel_fenced(
                                            ice,
                                            &rel_items,
                                            Some(&group_lease),
                                            Some(&gm),
                                        )
                                        .await?;
                                        ice_recovery::close_bootstrap_pending_strict_fenced(
                                            ice,
                                            &pending_pairs,
                                            Some(&group_lease),
                                            Some(&gm),
                                        )
                                        .await?;
                                        Ok(r)
                                    }
                                    .await;
                                    let owned_only = gm.fence_signal().is_fenced()
                                        || matches!(&res, Err(Error::Fenced(_)));
                                    gm.release_all(owned_only).await;
                                    return res;
                                }
                            }
                        }
                    }
                }
                ice_recovery::IceStartupPlan::SourceIdentityMismatch(
                    ice_recovery::IdentityMismatch::PgRecreated {
                        qualified,
                        dest_table,
                        was,
                        now,
                    },
                ) => {
                    return Err(recreated(&qualified, &dest_table, was, now));
                }
                ice_recovery::IceStartupPlan::SourceIdentityMismatch(
                    ice_recovery::IdentityMismatch::MysqlDifferentServer { qualified },
                ) => {
                    return Err(ice_recovery::mysql_different_server_err(&qualified));
                }
                ice_recovery::IceStartupPlan::ResumeAfterPendingBootstrap { .. } => {
                    let dest_tables: Vec<&str> =
                        ctxs.iter().map(|c| c.dest_table.as_str()).collect();
                    ice.cleanup_stale_markers_on_resume_pending(&dest_tables, tenure.run())
                        .await;
                    let drained: Vec<&str> = ctxs.iter().map(|c| c.qualified.as_str()).collect();
                    ensure_publication(&src, &publication, &qualified_all, &drained, gencols, ChangelogDest::None)
                        .await?;
                    crate::logbased::pgpeek::ensure_shard_publications(
                        &src,
                        &publication,
                        &ctxs,
                        &dest,
                        opts.changelog,
                        budget_denom,
                        gencols,
                    )
                    .await;
                    ice_recovery::set_source_rels_parallel(ice, &rel_items).await?;
                    ice_recovery::close_bootstrap_pending_strict(ice, &pending_pairs).await?;
                    let _draining = DrainingGuard::enter();
                    let floors: Vec<u64> =
                        wms.iter().map(|w| w.expect("all present").get()).collect();
                    let wm = *floors.iter().min().expect("nonempty");
                    let first = drain_group(
                        src_url,
                        &src,
                        tenure.clone(),
                        slot,
                        &publication,
                        &ctxs,
                        wm,
                        floors,
                        opts.changelog,
                        budget_denom,
                        false,
                        &opts.known_pg_slots,
                    )
                    .await;
                    return match first {
                        Err(Error::Transfer(m))
                            if m.contains(crate::logbased::drain::BINARY_HISTORIC)
                                && crate::wire::walsender::pg_binary_setting().is_none() =>
                        {
                            crate::progress::note(&format!(
                                "{m} — draining this run on text instead"
                            ));
                            let mut floors = Vec::with_capacity(ctxs.len());
                            for c in &ctxs {
                                let w = dest.read_state(&c.dest_table, &c.source_id).await?;
                                floors.push(
                                    w.ok_or_else(|| {
                                        Error::Transfer(format!(
                                            "log_based: {}: state row vanished during the run",
                                            c.dest_table
                                        ))
                                    })?
                                    .get(),
                                );
                            }
                            let wm = *floors.iter().min().expect("nonempty");
                            wait_slot_inactive(&src, slot).await;
                            drain_group(
                                src_url,
                                &src,
                                tenure.clone(),
                                slot,
                                &publication,
                                &ctxs,
                                wm,
                                floors,
                                opts.changelog,
                                budget_denom,
                                true,
                                &opts.known_pg_slots,
                            )
                            .await
                        }
                        r => r,
                    };
                }
                ice_recovery::IceStartupPlan::RecoverByRecopy { reason, old_slots } => {
                    let dest_tables: Vec<&str> =
                        ctxs.iter().map(|c| c.dest_table.as_str()).collect();
                    let old_slot_lsn = read_pg_slot_lsn(&src, &slot_new).await;
                    let existing_slot_lost = existing.iter().any(|s| {
                        s.name == slot_new
                            && s.wal_status
                                .as_deref()
                                .is_some_and(|w| w.eq_ignore_ascii_case("lost"))
                    });
                    let scan = ice
                        .inspect_group_run_markers(&dest_tables, tenure.run())
                        .await?;
                    let (group_lease, gm, slot_already_dropped) = match scan {
                        crate::sink::iceberg::GroupMarkerScan::Clean {
                            existing_tables,
                            next_epoch,
                        } => {
                            let lease = crate::ice_marker::EpochLease::new(
                                next_epoch,
                                uuid::Uuid::new_v4().simple().to_string(),
                            )?;
                            let fence_sig = crate::ice_marker::FenceSignal::new();
                            let gm = ice
                                .start_group_markers(
                                    tenure.run(),
                                    lease.clone(),
                                    fence_sig,
                                    &existing_tables,
                                )
                                .await?;
                            (lease, gm, false)
                        }
                        crate::sink::iceberg::GroupMarkerScan::NeedsTakeover {
                            existing_tables,
                            dead_markers,
                            next_epoch,
                        } => {
                            let holder = uuid::Uuid::new_v4().simple().to_string();
                            let fence_sig = crate::ice_marker::FenceSignal::new();
                            let slot_ok =
                                (slot_exists || old_slot_lsn.is_some()) && !existing_slot_lost;
                            let src_ref = &src;
                            let slot_new_ref = slot_new.as_str();
                            let old_cp_ref = old_slot_lsn.as_deref();
                            match ice
                                .execute_group_takeover(
                                    tenure.run(),
                                    holder,
                                    existing_tables,
                                    dead_markers,
                                    next_epoch,
                                    fence_sig,
                                    |fenced| {
                                        check_pg_complete_watermarks(
                                            &ctxs,
                                            fenced,
                                            &group_sig,
                                            slot,
                                            &slot_new,
                                            slot_ok,
                                        )
                                    },
                                    || async move {
                                        if let Some(cp) = old_cp_ref {
                                            drop_slot_conditional(
                                                src_ref,
                                                slot_new_ref,
                                                cp,
                                                std::time::Duration::from_millis(2500),
                                            )
                                            .await;
                                        }
                                        Ok(())
                                    },
                                )
                                .await?
                            {
                                crate::sink::iceberg::TakeoverOutcome::CompleteWatermarksResume {
                                    fenced_tables,
                                } => {
                                    let fresh_wms =
                                        pg_watermarks_from_loaded(&ctxs, &fenced_tables)?;
                                    ice.seed_meta_cache(fenced_tables);
                                    let drained: Vec<&str> =
                                        ctxs.iter().map(|c| c.qualified.as_str()).collect();
                                    ensure_publication(
                                        &src,
                                        &publication,
                                        &qualified_all,
                                        &drained,
                                        gencols,
                                        ChangelogDest::None,
                                    )
                                    .await?;
                                    crate::logbased::pgpeek::ensure_shard_publications(
                                        &src,
                                        &publication,
                                        &ctxs,
                                        &dest,
                                        opts.changelog,
                                        budget_denom,
                                        gencols,
                                    )
                                    .await;
                                    ice_recovery::set_source_rels_parallel(ice, &rel_items).await?;
                                    ice_recovery::close_bootstrap_pending_strict(
                                        ice,
                                        &pending_pairs,
                                    )
                                    .await?;
                                    let _draining = DrainingGuard::enter();
                                    let floors: Vec<u64> =
                                        fresh_wms.iter().map(|w| w.get()).collect();
                                    let wm = *floors.iter().min().expect("nonempty");
                                    let first = drain_group(
                                        src_url,
                                        &src,
                                        tenure.clone(),
                                        slot,
                                        &publication,
                                        &ctxs,
                                        wm,
                                        floors,
                                        opts.changelog,
                                        budget_denom,
                                        false,
                                        &opts.known_pg_slots,
                                    )
                                    .await;
                                    return match first {
                                        Err(Error::Transfer(m))
                                            if m.contains(crate::logbased::drain::BINARY_HISTORIC)
                                                && crate::wire::walsender::pg_binary_setting()
                                                    .is_none() =>
                                        {
                                            crate::progress::note(&format!(
                                                "{m} — draining this run on text instead"
                                            ));
                                            let mut floors = Vec::with_capacity(ctxs.len());
                                            for c in &ctxs {
                                                let w = dest
                                                    .read_state(&c.dest_table, &c.source_id)
                                                    .await?;
                                                floors.push(
                                                    w.ok_or_else(|| {
                                                        Error::Transfer(format!(
                                                            "log_based: {}: state row vanished during the run",
                                                            c.dest_table
                                                        ))
                                                    })?
                                                    .get(),
                                                );
                                            }
                                            let wm = *floors.iter().min().expect("nonempty");
                                            wait_slot_inactive(&src, slot).await;
                                            drain_group(
                                                src_url,
                                                &src,
                                                tenure.clone(),
                                                slot,
                                                &publication,
                                                &ctxs,
                                                wm,
                                                floors,
                                                opts.changelog,
                                                budget_denom,
                                                true,
                                                &opts.known_pg_slots,
                                            )
                                            .await
                                        }
                                        r => r,
                                    };
                                }
                                crate::sink::iceberg::TakeoverOutcome::Ready {
                                    lease,
                                    group_markers,
                                    fenced_tables,
                                } => {
                                    ice.seed_meta_cache(fenced_tables);
                                    (lease, group_markers, true)
                                }
                            }
                        }
                    };
                    let clear_items: Vec<(String, String, Vec<String>)> = ctxs
                        .iter()
                        .map(|c| (c.dest_table.clone(), c.source_id.clone(), Vec::new()))
                        .collect();
                    let new_pub = format!("{slot_new}_pub");
                    let src_ref = &src;
                    let dest_ref: &Dest = &dest;
                    let ctxs_ref: &[TableCtx] = &ctxs;
                    let qualified_ref: &[&str] = &qualified_all;
                    let tenure_ref: &Tenure<Dest> = &tenure;
                    let group_sig_ref: &str = group_sig.as_str();
                    let slot_new_ref = slot_new.as_str();
                    let new_pub_ref = new_pub.as_str();
                    let old_cp_ref = old_slot_lsn.as_deref();
                    let lease_ref = &group_lease;
                    let gm_ref = &gm;
                    let gm_boot = Arc::clone(&gm);
                    let res = async {
                        let r = ice_recovery::recover_pg_group_step_fenced(
                            ice,
                            &pairs,
                            &before,
                            &clear_items,
                            slot_new_ref,
                            &reason,
                            &old_slots,
                            ice_recovery::RECOVERY_REREAD_DELAY,
                            Some(lease_ref),
                            Some(gm_ref),
                            || async move {
                                sqlx::query_scalar::<_, bool>(
                                    "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
                                )
                                .bind(slot_new_ref)
                                .fetch_optional(src_ref)
                                .await
                                .map_err(db_err)
                            },
                            || wait_slot_inactive(src_ref, slot_new_ref),
                            || async move {
                                if slot_already_dropped {
                                    return Ok(());
                                }
                                if let Some(cp) = old_cp_ref {
                                    drop_slot_conditional(
                                        src_ref,
                                        slot_new_ref,
                                        cp,
                                        std::time::Duration::from_millis(2500),
                                    )
                                    .await;
                                } else {
                                    sqlx::query("SELECT pg_drop_replication_slot($1)")
                                        .bind(slot_new_ref)
                                        .execute(src_ref)
                                        .await
                                        .map_err(db_err)?;
                                }
                                Ok(())
                            },
                            || async move {
                                preflight_pg_bootstrap(src_ref, dest_ref, ctxs_ref).await?;
                                ensure_publication(
                                    src_ref,
                                    new_pub_ref,
                                    qualified_ref,
                                    &[],
                                    gencols,
                                    ChangelogDest::None,
                                )
                                .await?;
                                crate::logbased::pgpeek::ensure_shard_publications(
                                    src_ref,
                                    new_pub_ref,
                                    ctxs_ref,
                                    dest_ref,
                                    opts.changelog,
                                    budget_denom,
                                    gencols,
                                )
                                .await;
                                Ok(())
                            },
                            || async move {
                                bootstrap_group(
                                    src_url,
                                    dst_url,
                                    opts,
                                    tenure_ref,
                                    src_ref,
                                    slot_new_ref,
                                    new_pub_ref,
                                    ctxs_ref,
                                    budget_denom,
                                    Some((group_sig_ref, slot_new_ref)),
                                    Some(lease_ref),
                                    Some(gm_boot),
                                )
                                .await
                            },
                        )
                        .await?;
                        ice_recovery::set_source_rels_parallel_fenced(
                            ice,
                            &rel_items,
                            Some(lease_ref),
                            Some(gm_ref),
                        )
                        .await?;
                        ice_recovery::close_bootstrap_pending_strict_fenced(
                            ice,
                            &pending_pairs,
                            Some(lease_ref),
                            Some(gm_ref),
                        )
                        .await?;
                        Ok(r)
                    }
                    .await;
                    let owned_only = gm.fence_signal().is_fenced()
                        || matches!(&res, Err(Error::Fenced(_)));
                    gm.release_all(owned_only).await;
                    return res;
                }
                ice_recovery::IceStartupPlan::NormalDrain {
                    strip_stale_pending,
                } => {
                    let drained: Vec<&str> = ctxs.iter().map(|c| c.qualified.as_str()).collect();
                    ensure_publication(&src, &publication, &qualified_all, &drained, gencols, ChangelogDest::None)
                        .await?;
                    crate::logbased::pgpeek::ensure_shard_publications(
                        &src,
                        &publication,
                        &ctxs,
                        &dest,
                        opts.changelog,
                        budget_denom,
                        gencols,
                    )
                    .await;
                    let _draining = DrainingGuard::enter();
                    check_source_rels(&dest, &ctxs, opts.changelog).await?;
                    ice_recovery::strip_stale_bootstrap_pending(ice, &strip_stale_pending).await;
                    let floors: Vec<u64> =
                        wms.iter().map(|w| w.expect("all present").get()).collect();
                    let wm = *floors.iter().min().expect("nonempty");
                    let first = drain_group(
                        src_url,
                        &src,
                        tenure.clone(),
                        slot,
                        &publication,
                        &ctxs,
                        wm,
                        floors,
                        opts.changelog,
                        budget_denom,
                        false,
                        &opts.known_pg_slots,
                    )
                    .await;
                    return match first {
                        Err(Error::Transfer(m))
                            if m.contains(crate::logbased::drain::BINARY_HISTORIC)
                                && crate::wire::walsender::pg_binary_setting().is_none() =>
                        {
                            crate::progress::note(&format!(
                                "{m} — draining this run on text instead"
                            ));
                            let mut floors = Vec::with_capacity(ctxs.len());
                            for c in &ctxs {
                                let w = dest.read_state(&c.dest_table, &c.source_id).await?;
                                floors.push(
                                    w.ok_or_else(|| {
                                        Error::Transfer(format!(
                                            "log_based: {}: state row vanished during the run",
                                            c.dest_table
                                        ))
                                    })?
                                    .get(),
                                );
                            }
                            let wm = *floors.iter().min().expect("nonempty");
                            wait_slot_inactive(&src, slot).await;
                            drain_group(
                                src_url,
                                &src,
                                tenure.clone(),
                                slot,
                                &publication,
                                &ctxs,
                                wm,
                                floors,
                                opts.changelog,
                                budget_denom,
                                true,
                                &opts.known_pg_slots,
                            )
                            .await
                        }
                        r => r,
                    };
                }
                ice_recovery::IceStartupPlan::TornGroupRefusal => {
                    let drained: Vec<&str> = have.iter().map(|c| c.qualified.as_str()).collect();
                    ensure_publication(&src, &publication, &qualified_all, &drained, gencols, ChangelogDest::None)
                        .await?;
                    crate::logbased::pgpeek::ensure_shard_publications(
                        &src,
                        &publication,
                        &ctxs,
                        &dest,
                        opts.changelog,
                        budget_denom,
                        gencols,
                    )
                    .await;
                    let missing: Vec<&str> = ctxs
                        .iter()
                        .zip(&wms)
                        .filter(|(_, w)| w.is_none())
                        .map(|(c, _)| c.dest_table.as_str())
                        .collect();
                    return Err(Error::InvalidInput(format!(
                        "log_based: the group has state for {} of {} tables (missing: {}) — \
                         group membership changed, or a bootstrap was interrupted. Clear \
                         the group's state rows (and drop slot {slot}) to re-bootstrap",
                        have.len(),
                        ctxs.len(),
                        missing.join(", ")
                    )));
                }
            }
        }

        // Per-table watermarks: all absent = fresh bootstrap; all present = drain
        // from the group minimum; a mix is a torn group — refuse loudly.
        let mut wms = Vec::with_capacity(ctxs.len());
        for c in &ctxs {
            let wm = dest.read_state(&c.dest_table, &c.source_id).await?;
            if wm.is_some() {
                dest.precheck_mode(&c.dest_table, opts.changelog).await?;
            }
            wms.push(wm);
        }
        let have: Vec<&TableCtx> = ctxs
            .iter()
            .zip(&wms)
            .filter(|(_, w)| w.is_some())
            .map(|(c, _)| c)
            .collect();
        // Which slot name this run owns (system review 2026-10-07, P1). A
        // pipeline WITH state keeps the slot it already established — the new
        // destination-aware name when it has one, the legacy
        // (destination-blind) name for pipelines that predate it — so an
        // upgrade never orphans its own WAL. A fresh pipeline always uses the
        // new name, and NO run probes or drops any other name: the pre-fix
        // code dropped a same-named inactive slot, and a staging pipeline
        // sharing the source and the destination table name could force
        // production to re-bootstrap and lose the changelog across the gap.
        let slot_owned = if have.is_empty() {
            let dest_tables: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
            dest.precheck_bootstrap_locks(&dest_tables, tenure.run())
                .await?;
            preflight_pg_bootstrap(&src, &dest, &ctxs).await?;
            slot_new.clone()
        } else {
            let existing = existing_slots(&src, &[slot_new.as_str(), slot_legacy.as_str()]).await?;
            if existing.iter().any(|s| s.name == slot_new) {
                slot_new.clone()
            } else if existing.iter().any(|s| s.name == slot_legacy) {
                slot_legacy.clone()
            } else {
                // Neither exists: keep the new name and let the drain's own
                // missing-slot error explain (guided diagnostics land with
                // G0.6).
                slot_new.clone()
            }
        };
        let publication = format!("{slot_owned}_pub");
        let drained: Vec<&str> = have.iter().map(|c| c.qualified.as_str()).collect();
        let changelog_dest = ChangelogDest::from_dest(&dest, opts.changelog);
        ensure_publication(
            &src,
            &publication,
            &qualified_all,
            &drained,
            gencols,
            changelog_dest,
        )
        .await?;
        crate::logbased::pgpeek::ensure_shard_publications(
            &src,
            &publication,
            &ctxs,
            &dest,
            opts.changelog,
            budget_denom,
            gencols,
        )
        .await;
        let slot = &slot_owned;
        if !have.is_empty() && have.len() != ctxs.len() {
            let missing: Vec<&str> = ctxs
                .iter()
                .zip(&wms)
                .filter(|(_, w)| w.is_none())
                .map(|(c, _)| c.dest_table.as_str())
                .collect();
            return Err(Error::InvalidInput(format!(
                "log_based: the group has state for {} of {} tables (missing: {}) — \
                 group membership changed, or a bootstrap was interrupted. Clear \
                 the group's state rows (and drop slot {slot}) to re-bootstrap",
                have.len(),
                ctxs.len(),
                missing.join(", ")
            )));
        }

        if have.is_empty() {
            // Stamped once the load landed (below): an Iceberg bootstrap
            // creates the table it is written on.
            //
            // The full load is a nested run (`transfer_within`): its own Swap
            // token names this run as parent, so its guard classifies our lock
            // and marker as `Found::Parent` and proceeds. The tenure — lock,
            // lease and keeper — stays held through the load and every
            // `bootstrap_finish`; the release below is the only one. (0.56.0
            // released them here and let the bulk lock cover the load, which
            // left the table free between the two and after the load, while
            // the drain still owned its slot and its watermark.)
            let r = bootstrap_group(
                src_url,
                dst_url,
                opts,
                &tenure,
                &src,
                slot,
                &publication,
                &ctxs,
                budget_denom,
                None,
                None,
                None,
            )
            .await?;
            let rels: Vec<(&str, &str, u32)> = ctxs
                .iter()
                .map(|c| (c.dest_table.as_str(), c.source_id.as_str(), c.relid))
                .collect();
            dest.set_source_rels(&rels).await?;
            Ok(r)
        } else {
            // Counted for the sibling that bootstraps beside us: the guard
            // spans the whole drain, every exit, so a retry's bootstrap can
            // divide its cage share by us (D18 finding 1).
            let _draining = DrainingGuard::enter();
            check_source_rels(&dest, &ctxs, opts.changelog).await?;
            let floors: Vec<u64> = wms.iter().map(|w| w.expect("all present").get()).collect();
            let wm = *floors.iter().min().expect("nonempty");
            let first = drain_group(
                src_url,
                &src,
                tenure.clone(),
                slot,
                &publication,
                &ctxs,
                wm,
                floors,
                opts.changelog,
                budget_denom,
                false,
                &opts.known_pg_slots,
            )
            .await;
            match first {
                // D15: the binary session met a historic column type it cannot
                // render. Once more on text, from wherever each member now
                // stands — the windows before the Relation have landed. Only
                // when the binary choice was ours: a forced APITAP_PG_BINARY=1
                // gets its error.
                Err(Error::Transfer(m))
                    if m.contains(crate::logbased::drain::BINARY_HISTORIC)
                        && crate::wire::walsender::pg_binary_setting().is_none() =>
                {
                    crate::progress::note(&format!("{m} — draining this run on text instead"));
                    let mut floors = Vec::with_capacity(ctxs.len());
                    for c in &ctxs {
                        let w = dest.read_state(&c.dest_table, &c.source_id).await?;
                        floors.push(
                            w.ok_or_else(|| {
                                Error::Transfer(format!(
                                    "log_based: {}: state row vanished during the run",
                                    c.dest_table
                                ))
                            })?
                            .get(),
                        );
                    }
                    let wm = *floors.iter().min().expect("nonempty");
                    wait_slot_inactive(&src, slot).await;
                    drain_group(
                        src_url,
                        &src,
                        tenure.clone(),
                        slot,
                        &publication,
                        &ctxs,
                        wm,
                        floors,
                        opts.changelog,
                        budget_denom,
                        true,
                        &opts.known_pg_slots,
                    )
                    .await
                }
                r => r,
            }
        }
    }
    .await;
    // Waits for every open unit, stops AND JOINS the keeper (on ClickHouse a
    // renewal in flight would resurrect a closed row), then per member its
    // scratch, its markers, and its lease only once its markers are observed
    // gone — dropping a lease while its lock survives would wedge the table
    // for ever.
    tenure.release().await;
    out
}

// ── first run: one slot, every table pinned to its snapshot ─────────────────

// ── MySQL source: same shape, binlog instead of a slot ─────────────────────

/// `mode="log_based"` from MySQL. Bootstrap = coordinate-then-full-load
/// (the overlap is safe because every apply is idempotent by PK); later
/// runs stream the binlog in windows and apply each one with its watermark.
async fn run_group_mysql(
    src_url: &str,
    dst_url: &str,
    tables: &[String],
    opts: &TransferOptions,
) -> Result<Vec<(u64, usize)>> {
    use crate::logbased::myrun;

    let (dest_raw, pool) =
        tokio::try_join!(Dest::connect(dst_url), myrun::control_pool(src_url))?;
    let dest = std::sync::Arc::new(dest_raw);
    let default_db = url_database(src_url);
    let single = tables.len() == 1;
    let ice_prefetch_table = if single {
        if let Dest::Ice(_) = dest.as_ref() {
            Some(
                opts.dest_table
                    .as_deref()
                    .unwrap_or(tables[0].as_str())
                    .to_string(),
            )
        } else {
            None
        }
    } else {
        None
    };
    let (ctxs, server, _) = tokio::try_join!(
        myrun::resolve(&pool, &default_db, tables, single, opts),
        mysource::server_identity(&pool),
        async {
            if let (Dest::Ice(ice), Some(t)) = (dest.as_ref(), ice_prefetch_table.as_deref()) {
                let _ = ice.store().load_table_cached(t).await;
            }
            Ok::<(), Error>(())
        },
    )?;

    // Which server do the stored coordinates belong to?
    //
    // A binlog position means nothing outside the server that issued it, and
    // nothing in a connection URL says which server answered it: a promoted
    // replica, a restored backup, or a DNS record moved during a failover all
    // answer the same address. The "position is AHEAD of the server" guard
    // catches a new server that happens to be BEHIND the stored mark; this
    // catches the other half, where the new server is ahead and the resume
    // looks perfectly ordinary while reading someone else's changes.
    //
    // A table with no marker adopts the server it is reading now — that is
    // every table bootstrapped before this check existed, and pretending to
    // know what they were reading last month would be a lie. From the first
    // run onward, a switch is refused.
    //
    // The CHECK is here — before anything moves — but the WRITE is at the end
    // of a successful run. A bootstrap's full load runs in Replace mode, and
    // Replace clears every state row for its destination table (it has to:
    // the rows those watermarks described are gone). A marker written up here
    // would be deleted by the bootstrap that follows it, and the next run
    // would adopt whatever server it found — measured exactly that way.
    //
    // resolve_names first: the marker read below is the lane's EARLIEST
    // parts-asking call (dest_pg's state table lives in each member's
    // resolved schema), and parts_of asserts every member is resolved before
    // its first lease key. The check landed between the two and panicked the
    // MySQL -> Postgres lane on a bare name (deep review 3's gate leg).
    let members: Vec<String> = ctxs.iter().map(|c| c.dest_table.clone()).collect();
    dest.resolve_names(&members).await?;
    let mut adopt: Vec<(String, String)> = Vec::new();
    for c in &ctxs {
        let marker_id = format!("server-identity:{}", c.source_id);
        match dest.read_state(&c.dest_table, &marker_id).await? {
            Some(prev) if prev.get() != server => {
                return Err(crate::logbased::ice_recovery::mysql_different_server_err(&c.qualified));
            }
            Some(_) => {}
            None => adopt.push((c.dest_table.clone(), marker_id)),
        }
    }

    /// Record the source server for every table that did not have one yet —
    /// a unit per table, whose close writes the marker as an ordinary state
    /// row under a reserved `source_id`. Called only after the run's own state
    /// is durable, so nothing that clears state rows can run after it.
    async fn stamp(
        tenure: &Tenure<Dest>,
        adopt: &[(String, String)],
        server: u64,
        ice_epoch: Option<&crate::ice_marker::EpochLease>,
        group_markers: Option<&crate::sink::iceberg::GroupMarkerHandle>,
    ) -> Result<()> {
        if matches!(tenure.dest(), Dest::Ice(_)) {
            use futures::stream::StreamExt as _;
            let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
                adopt.iter().map(|(t, _)| t.as_str()),
            );
            let results: Vec<Result<()>> = futures::stream::iter(adopt.iter())
                .map(|(table, marker)| async move {
                    let _cat_guard = match group_markers {
                        Some(gm) => gm.lock_catalog_commit(table).await,
                        None => None,
                    };
                    let mut h = tenure.open(&[table.as_str()]).await?;
                    if let (Some(lease), Unit::Ice(iu)) = (ice_epoch, &mut h.unit) {
                        iu.set_epoch_lease(lease.clone());
                    }
                    let mark = Watermark::Set {
                        table: table.clone(),
                        source_id: marker.clone(),
                        lsn: server,
                        rows: 0,
                    };
                    tenure.close(h, vec![mark]).await
                })
                .buffer_unordered(conc)
                .collect()
                .await;
            if let Some(e) = crate::logbased::ice_recovery::first_error_prefer_fenced(results) {
                return Err(e);
            }
            return Ok(());
        }
        for (table, marker) in adopt {
            let h = tenure.open(&[table.as_str()]).await?;
            let mark = Watermark::Set {
                table: table.clone(),
                source_id: marker.clone(),
                lsn: server,
                rows: 0,
            };
            tenure.close(h, vec![mark]).await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_mysql_bootstrap(
        src_url: &str,
        dst_url: &str,
        opts: &TransferOptions,
        pool: &sqlx::MySqlPool,
        dest: &Arc<Dest>,
        tenure: &Arc<Tenure<Dest>>,
        ctxs: &[myrun::MyCtx],
        server: u64,
        ice_group_sig: &str,
        with_ice_pending: bool,
        ice_epoch: Option<&crate::ice_marker::EpochLease>,
        group_markers: Option<Arc<crate::sink::iceberg::GroupMarkerHandle>>,
    ) -> Result<Vec<(u64, usize)>> {
        if group_markers.is_none() {
            let dest_tables: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
            dest.precheck_bootstrap_locks(&dest_tables, tenure.run())
                .await?;
        }
        if crate::shutdown::process_exit_requested() {
            return Err(crate::pipeline::bootstrap_exit_error());
        }
        preflight_my_bootstrap(dest, ctxs).await?;
        let su = src_url.to_string();
        let du = dst_url.to_string();
        let run_c = tenure.run().clone();
        let ctrl = crate::pipeline::BootstrapCtrl::new();
        ctrl.set_iceberg_epoch(ice_epoch.cloned());
        if let Some(ref gm) = group_markers {
            let ctrl_f = ctrl.clone();
            gm.fence_signal().set_callback(Arc::new(move |reason| {
                ctrl_f.mark_fenced(reason);
            }));
            ctrl.set_group_markers(Some(Arc::clone(gm)));
        }
        if ctrl.is_fenced() {
            return Err(Error::Fenced(
                ctrl.fenced_reason()
                    .unwrap_or_else(|| "table lease superseded".into()),
            ));
        }
        let ctrl_ref = &ctrl;
        let (mark, bootstrap_cols, out) =
            myrun::bootstrap(pool, ctxs, opts, ctrl_ref, |table_arg, mut o2| {
                if let Some(c) = ctxs.iter().find(|c| c.table_arg == table_arg) {
                    if !opts.changelog {
                        if let (_, Some(ob)) = ddl_for(opts, &c.table_arg, &c.qualified) {
                            o2.order_by = Some(ob.to_string());
                        }
                    }
                    dest.tweak_bootstrap_opts(&mut o2, &c.pk_cols);
                }
                let (su, du, r) = (su.clone(), du.clone(), run_c.clone());
                let dest = dest.clone();
                let ctrl_c = ctrl.clone();
                async move {
                    let _turn = bootstrap_turn_cdc(&dest, &ctrl_c).await?;
                    let rep = Box::pin(crate::transfer_within(
                        &r,
                        &su,
                        &du,
                        &table_arg,
                        &o2,
                        1,
                        Some(ctrl_c),
                    ))
                    .await?;
                    Ok((rep.rows, rep.parallel))
                }
            })
            .await?;
        if opts.changelog {
            for c in ctxs.iter() {
                let (pb, ob) = ddl_for(opts, &c.table_arg, &c.qualified);
                dest.validate_changelog_ddl(&c.dest_table, pb, ob).await?;
            }
        }
        let mysnap_mark = if !opts.changelog
            && ctxs.len() == 1
            && matches!(dest.as_ref(), Dest::Ch(_) | Dest::Ice(_))
        {
            crate::logbased::mysnap::capture_bootstrap_marker(
                pool,
                &ctxs[0].qualified,
                &ctxs[0].dest_table,
                &ctxs[0].source_id,
                mark,
            )
            .await
        } else {
            None
        };
        if matches!(dest.as_ref(), Dest::Ice(_)) {
            use futures::stream::StreamExt as _;
            let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
                ctxs.iter().map(|c| c.dest_table.as_str()),
            );
            let gm_fin = group_markers.as_deref();
            let fins_fut = futures::stream::iter(ctxs.iter().zip(bootstrap_cols).zip(&out))
                    .map(|((c, (bcols, bcharsets)), (rows, _))| {
                        let extra = mysnap_mark.clone();
                        let col_state_json = mysource::MyColState::from_cols_and_charsets(
                            &bcols, &bcharsets, false, false,
                        )
                        .to_json();
                        let cols_mark = Watermark::SetText {
                            table: c.dest_table.clone(),
                            source_id: mysource::mysql_cols_source_id(&c.source_id),
                            value: col_state_json,
                        };
                        async move {
                            if crate::shutdown::process_exit_requested() {
                                return Err(crate::pipeline::bootstrap_exit_error());
                            }
                            let _cat_guard = match gm_fin {
                                Some(gm) => gm.lock_catalog_commit(&c.dest_table).await,
                                None => None,
                            };
                            let (pb, ob) = ddl_for(opts, &c.table_arg, &c.qualified);
                            let mut h = tenure.open(&[c.dest_table.as_str()]).await?;
                            let m = dest
                                .bootstrap_finish(
                                    &mut h.unit,
                                    &c.dest_table,
                                    &c.source_id,
                                    &c.pk_cols,
                                    mark,
                                    *rows,
                                    opts.changelog,
                                    pb,
                                    ob,
                                )
                                .await?;
                            if let (Some(lease), Unit::Ice(iu)) = (ice_epoch, &mut h.unit) {
                                iu.set_epoch_lease(lease.clone());
                            }
                            if with_ice_pending {
                                if let Unit::Ice(iu) = &mut h.unit {
                                    let marker =
                                        crate::sink::iceberg::BootstrapPendingMarker::new_mysql(
                                            ice_group_sig,
                                            mark,
                                            server,
                                        );
                                    iu.stage_raw_prop(
                                        &c.dest_table,
                                        crate::sink::iceberg::bootstrap_pending_prop_for(
                                            &c.source_id,
                                        ),
                                        marker.to_json(),
                                    );
                                }
                            }
                            let mut wmarks = Vec::with_capacity(3);
                            wmarks.push(m);
                            wmarks.push(cols_mark);
                            if let Some(ex) = extra {
                                wmarks.push(ex);
                            }
                            tenure.close(h, wmarks).await
                        }
                    })
                    .buffer_unordered(conc)
                    .collect();
            let results: Vec<Result<()>> = crate::pipeline::await_with_shutdown_grace_reserved(
                fins_fut,
                crate::shutdown::PROCESS_EXIT_BUDGET,
                CLEAR_GROUP_EXIT_RESERVE,
            )
            .await
            .unwrap_or_else(|()| vec![Err(crate::pipeline::bootstrap_exit_error())]);
            if let Some(e) = pick_bootstrap_finish_error(results, &ctrl) {
                if !matches!(&e, Error::Fenced(_)) && !crate::shutdown::process_exit_requested() {
                    // Preserve written watermarks on Iceberg during process
                    // exit so 0.75.21 B316 recovery resumes without re-copying.
                    // Never clear shared group state when fenced.
                    clear_group_with_shutdown_grace(
                        tenure,
                        ctxs.iter()
                            .map(|c| (c.dest_table.as_str(), c.source_id.as_str())),
                    )
                    .await;
                }
                return Err(e);
            }
        } else {
        let finished = finish_non_iceberg_members(
            ctxs.len(),
            1,
            |idx| {
                let ((c, (bcols, bcharsets)), (rows, _)) =
                    ((&ctxs[idx], &bootstrap_cols[idx]), &out[idx]);
                let (pb, ob) = ddl_for(opts, &c.table_arg, &c.qualified);
                let extra = mysnap_mark.clone();
                let col_state_json =
                    mysource::MyColState::from_cols_and_charsets(bcols, bcharsets, false, false)
                        .to_json();
                let cols_mark = Watermark::SetText {
                    table: c.dest_table.clone(),
                    source_id: mysource::mysql_cols_source_id(&c.source_id),
                    value: col_state_json,
                };
                async move {
                    let mut h = tenure.open(&[c.dest_table.as_str()]).await?;
                    let m = dest
                        .bootstrap_finish(
                            &mut h.unit,
                            &c.dest_table,
                            &c.source_id,
                            &c.pk_cols,
                            mark,
                            *rows,
                            opts.changelog,
                            pb,
                            ob,
                        )
                        .await?;
                    let mut wmarks = Vec::with_capacity(3);
                    wmarks.push(m);
                    wmarks.push(cols_mark);
                    if let Some(ex) = extra {
                        wmarks.push(ex);
                    }
                    tenure.close(h, wmarks).await
                }
            },
            |count| {
                clear_group_with_shutdown_grace(
                    tenure,
                    ctxs[..count]
                        .iter()
                        .map(|c| (c.dest_table.as_str(), c.source_id.as_str())),
                )
            },
            || async {},
        )
        .await;
        if let Err(e) = finished {
            return Err(e);
        }
        }
        Ok(out)
    }

    // THE TENURE — the MySQL twin of the Postgres path above, for the same
    // reason and with the same artifact. (resolve_names already ran, above
    // the server-identity check — this lane's earliest parts ask.)
    let run = crate::naming::RunId::mint_drain(&crate::pipeline::source_origin(src_url));
    let tenure = Arc::new(Tenure::acquire(dest.clone(), &members, run).await?);

    // Everything from here is inside one arm so the tenure is given back on
    // EVERY exit — a drain that fails for any reason must not leave its lock
    // behind for the next run to refuse over.
    let out = async {
        let mut marks = Vec::with_capacity(ctxs.len());
        let mut ice_bootstrap_plan = None;
        let mut ice_pending_pairs: Vec<(String, String)> = Vec::new();
        let mut ice_before: Vec<(Option<u64>, Option<String>)> = Vec::new();
        let mut ice_group_sig = String::new();
        if let Dest::Ice(ice) = dest.as_ref() {
            use crate::logbased::ice_recovery;
            ice_group_sig = ice_recovery::bootstrap_group_sig(
                ctxs.iter().map(|c| (c.dest_table.as_str(), c.source_id.as_str())),
            );
            ice_pending_pairs = ctxs
                .iter()
                .map(|c| (c.dest_table.clone(), c.source_id.clone()))
                .collect();
            let mut member_states = Vec::with_capacity(ctxs.len());
            for c in &ctxs {
                let (m, raw_pending) =
                    ice.read_bootstrap_member(&c.dest_table, &c.source_id).await?;
                if m.is_some() {
                    dest.precheck_mode(&c.dest_table, opts.changelog).await?;
                }
                let wm_u64 = m.map(|w| w.get());
                marks.push(m);
                ice_before.push((wm_u64, raw_pending.clone()));
                member_states.push(ice_recovery::IceMemberState {
                    dest_table: c.dest_table.clone(),
                    qualified: c.qualified.clone(),
                    source_id: c.source_id.clone(),
                    watermark: wm_u64,
                    raw_pending,
                    current_relid: None,
                });
            }
            ice_bootstrap_plan = Some(ice_recovery::classify_ice_startup(
                &member_states,
                &ice_group_sig,
                &ice_recovery::IceEngine::Mysql { server_id: server },
            ));
        } else {
            // State arbitration mirrors the Postgres path: all-absent bootstraps,
            // all-present drains, a mix is a torn group.
            for c in &ctxs {
                let m = dest.read_state(&c.dest_table, &c.source_id).await?;
                if m.is_some() {
                    dest.precheck_mode(&c.dest_table, opts.changelog).await?;
                }
                marks.push(m);
            }
        }
        let present = marks.iter().filter(|m| m.is_some()).count();

        if let (Some(plan), Dest::Ice(ice)) = (ice_bootstrap_plan, dest.as_ref()) {
            use crate::logbased::ice_recovery;
            'ice_plan: {
                match plan {
                    ice_recovery::IceStartupPlan::NormalBootstrap => {
                        let dest_tables: Vec<&str> =
                            ctxs.iter().map(|c| c.dest_table.as_str()).collect();
                        let scan = ice
                            .inspect_group_run_markers(&dest_tables, tenure.run())
                            .await?;
                        match scan {
                            crate::sink::iceberg::GroupMarkerScan::Clean {
                                existing_tables,
                                next_epoch,
                            } => {
                                let group_lease = crate::ice_marker::EpochLease::new(
                                    next_epoch,
                                    uuid::Uuid::new_v4().simple().to_string(),
                                )?;
                                let fence_sig = crate::ice_marker::FenceSignal::new();
                                let gm = ice
                                    .start_group_markers(
                                        tenure.run(),
                                        group_lease.clone(),
                                        fence_sig,
                                        &existing_tables,
                                    )
                                    .await?;
                                let res = async {
                                    let out = run_mysql_bootstrap(
                                        src_url,
                                        dst_url,
                                        opts,
                                        &pool,
                                        &dest,
                                        &tenure,
                                        &ctxs,
                                        server,
                                        &ice_group_sig,
                                        true,
                                        Some(&group_lease),
                                        Some(Arc::clone(&gm)),
                                    )
                                    .await?;
                                    stamp(&tenure, &adopt, server, Some(&group_lease), Some(&gm))
                                        .await?;
                                    ice_recovery::close_bootstrap_pending_strict_fenced(
                                        ice,
                                        &ice_pending_pairs,
                                        Some(&group_lease),
                                        Some(&gm),
                                    )
                                    .await?;
                                    Ok(out)
                                }
                                .await;
                                let owned_only = gm.fence_signal().is_fenced()
                                    || matches!(&res, Err(Error::Fenced(_)));
                                gm.release_all(owned_only).await;
                                return res;
                            }
                            crate::sink::iceberg::GroupMarkerScan::NeedsTakeover {
                                existing_tables,
                                dead_markers,
                                next_epoch,
                            } => {
                                let holder = uuid::Uuid::new_v4().simple().to_string();
                                let fence_sig = crate::ice_marker::FenceSignal::new();
                                let outcome = ice
                                    .execute_group_takeover(
                                        tenure.run(),
                                        holder,
                                        existing_tables,
                                        dead_markers,
                                        next_epoch,
                                        fence_sig,
                                        |fenced| {
                                            check_mysql_complete_watermarks(
                                                &ctxs,
                                                fenced,
                                                &ice_group_sig,
                                                server,
                                            )
                                        },
                                        || async { Ok(()) },
                                    )
                                    .await?;
                                match outcome {
                                    crate::sink::iceberg::TakeoverOutcome::CompleteWatermarksResume {
                                        fenced_tables,
                                    } => {
                                        marks = mysql_watermarks_from_loaded(&ctxs, &fenced_tables)?;
                                        ice.seed_meta_cache(fenced_tables);
                                        stamp(&tenure, &adopt, server, None, None).await?;
                                        ice_recovery::close_bootstrap_pending_strict(
                                            ice,
                                            &ice_pending_pairs,
                                        )
                                        .await?;
                                        break 'ice_plan;
                                    }
                                    crate::sink::iceberg::TakeoverOutcome::Ready {
                                        lease: group_lease,
                                        group_markers: gm,
                                        fenced_tables,
                                    } => {
                                        ice.seed_meta_cache(fenced_tables);
                                        let res = async {
                                            let out = run_mysql_bootstrap(
                                                src_url,
                                                dst_url,
                                                opts,
                                                &pool,
                                                &dest,
                                                &tenure,
                                                &ctxs,
                                                server,
                                                &ice_group_sig,
                                                true,
                                                Some(&group_lease),
                                                Some(Arc::clone(&gm)),
                                            )
                                            .await?;
                                            stamp(
                                                &tenure,
                                                &adopt,
                                                server,
                                                Some(&group_lease),
                                                Some(&gm),
                                            )
                                            .await?;
                                            ice_recovery::close_bootstrap_pending_strict_fenced(
                                                ice,
                                                &ice_pending_pairs,
                                                Some(&group_lease),
                                                Some(&gm),
                                            )
                                            .await?;
                                            Ok(out)
                                        }
                                        .await;
                                        let owned_only = gm.fence_signal().is_fenced()
                                            || matches!(&res, Err(Error::Fenced(_)));
                                        gm.release_all(owned_only).await;
                                        return res;
                                    }
                                }
                            }
                        }
                    }
                    ice_recovery::IceStartupPlan::SourceIdentityMismatch(
                        ice_recovery::IdentityMismatch::MysqlDifferentServer { qualified },
                    ) => {
                        return Err(ice_recovery::mysql_different_server_err(&qualified));
                    }
                    ice_recovery::IceStartupPlan::SourceIdentityMismatch(
                        ice_recovery::IdentityMismatch::PgRecreated {
                            qualified,
                            dest_table,
                            was,
                            now,
                        },
                    ) => {
                        return Err(recreated(&qualified, &dest_table, was, now));
                    }
                    ice_recovery::IceStartupPlan::ResumeAfterPendingBootstrap { .. } => {
                        let dest_tables: Vec<&str> =
                            ctxs.iter().map(|c| c.dest_table.as_str()).collect();
                        ice.cleanup_stale_markers_on_resume_pending(&dest_tables, tenure.run())
                            .await;
                        stamp(&tenure, &adopt, server, None, None).await?;
                        ice_recovery::close_bootstrap_pending_strict(ice, &ice_pending_pairs)
                            .await?;
                    }
                    ice_recovery::IceStartupPlan::RecoverByRecopy { reason, .. } => {
                        let dest_tables: Vec<&str> =
                            ctxs.iter().map(|c| c.dest_table.as_str()).collect();
                        let scan = ice
                            .inspect_group_run_markers(&dest_tables, tenure.run())
                            .await?;
                        let (group_lease, gm) = match scan {
                            crate::sink::iceberg::GroupMarkerScan::Clean {
                                existing_tables,
                                next_epoch,
                            } => {
                                let lease = crate::ice_marker::EpochLease::new(
                                    next_epoch,
                                    uuid::Uuid::new_v4().simple().to_string(),
                                )?;
                                let fence_sig = crate::ice_marker::FenceSignal::new();
                                let gm = ice
                                    .start_group_markers(
                                        tenure.run(),
                                        lease.clone(),
                                        fence_sig,
                                        &existing_tables,
                                    )
                                    .await?;
                                (lease, gm)
                            }
                            crate::sink::iceberg::GroupMarkerScan::NeedsTakeover {
                                existing_tables,
                                dead_markers,
                                next_epoch,
                            } => {
                                let holder = uuid::Uuid::new_v4().simple().to_string();
                                let fence_sig = crate::ice_marker::FenceSignal::new();
                                match ice
                                    .execute_group_takeover(
                                        tenure.run(),
                                        holder,
                                        existing_tables,
                                        dead_markers,
                                        next_epoch,
                                        fence_sig,
                                        |fenced| {
                                            check_mysql_complete_watermarks(
                                                &ctxs,
                                                fenced,
                                                &ice_group_sig,
                                                server,
                                            )
                                        },
                                        || async { Ok(()) },
                                    )
                                    .await?
                                {
                                    crate::sink::iceberg::TakeoverOutcome::CompleteWatermarksResume {
                                        fenced_tables,
                                    } => {
                                        marks = mysql_watermarks_from_loaded(&ctxs, &fenced_tables)?;
                                        ice.seed_meta_cache(fenced_tables);
                                        stamp(&tenure, &adopt, server, None, None).await?;
                                        ice_recovery::close_bootstrap_pending_strict(
                                            ice,
                                            &ice_pending_pairs,
                                        )
                                        .await?;
                                        break 'ice_plan;
                                    }
                                    crate::sink::iceberg::TakeoverOutcome::Ready {
                                        lease,
                                        group_markers,
                                        fenced_tables,
                                    } => {
                                        ice.seed_meta_cache(fenced_tables);
                                        (lease, group_markers)
                                    }
                                }
                            }
                        };
                        let pairs: Vec<(&str, &str)> = ctxs
                            .iter()
                            .map(|c| (c.dest_table.as_str(), c.source_id.as_str()))
                            .collect();
                        let clear_items: Vec<(String, String, Vec<String>)> = ctxs
                            .iter()
                            .map(|c| {
                                (
                                    c.dest_table.clone(),
                                    c.source_id.clone(),
                                    ice_recovery::extra_recovery_source_ids_mysql(&c.source_id),
                                )
                            })
                            .collect();
                        let pool_ref = &pool;
                        let dest_ref = &dest;
                        let tenure_ref = &tenure;
                        let ctxs_ref: &[myrun::MyCtx] = &ctxs;
                        let sig_ref: &str = ice_group_sig.as_str();
                        let lease_ref = &group_lease;
                        let gm_ref = &gm;
                        let gm_boot = Arc::clone(&gm);
                        let res = async {
                            let out = ice_recovery::recover_mysql_group_step_fenced(
                                ice,
                                &pairs,
                                &ice_before,
                                &clear_items,
                                &reason,
                                ice_recovery::RECOVERY_REREAD_DELAY,
                                Some(lease_ref),
                                Some(gm_ref),
                                || async move {
                                    run_mysql_bootstrap(
                                        src_url,
                                        dst_url,
                                        opts,
                                        pool_ref,
                                        dest_ref,
                                        tenure_ref,
                                        ctxs_ref,
                                        server,
                                        sig_ref,
                                        true,
                                        Some(lease_ref),
                                        Some(gm_boot),
                                    )
                                    .await
                                },
                            )
                            .await?;
                            let adopt_all: Vec<(String, String)> = ctxs
                                .iter()
                                .map(|c| {
                                    (
                                        c.dest_table.clone(),
                                        format!("server-identity:{}", c.source_id),
                                    )
                                })
                                .collect();
                            stamp(
                                &tenure,
                                &adopt_all,
                                server,
                                Some(lease_ref),
                                Some(gm_ref),
                            )
                            .await?;
                            ice_recovery::close_bootstrap_pending_strict_fenced(
                                ice,
                                &ice_pending_pairs,
                                Some(lease_ref),
                                Some(gm_ref),
                            )
                            .await?;
                            Ok(out)
                        }
                        .await;
                        let owned_only = gm.fence_signal().is_fenced()
                            || matches!(&res, Err(Error::Fenced(_)));
                        gm.release_all(owned_only).await;
                        return res;
                    }
                    ice_recovery::IceStartupPlan::NormalDrain {
                        strip_stale_pending,
                    } => {
                        ice_recovery::strip_stale_bootstrap_pending(ice, &strip_stale_pending)
                            .await;
                    }
                    ice_recovery::IceStartupPlan::TornGroupRefusal => {
                        let missing: Vec<&str> = ctxs
                            .iter()
                            .zip(&marks)
                            .filter(|(_, m)| m.is_none())
                            .map(|(c, _)| c.qualified.as_str())
                            .collect();
                        return Err(Error::Transfer(format!(
                            "log_based: torn group — these members have no watermark: {}. \
                             Clear the group's state rows to re-bootstrap all of them",
                            missing.join(", ")
                        )));
                    }
                }
            }
        } else {
            if present != 0 && present != marks.len() {
                let missing: Vec<&str> = ctxs
                    .iter()
                    .zip(&marks)
                    .filter(|(_, m)| m.is_none())
                    .map(|(c, _)| c.qualified.as_str())
                    .collect();
                return Err(Error::Transfer(format!(
                    "log_based: torn group — these members have no watermark: {}. \
                     Clear the group's state rows to re-bootstrap all of them",
                    missing.join(", ")
                )));
            }

            if present == 0 {
                let out = run_mysql_bootstrap(
                    src_url,
                    dst_url,
                    opts,
                    &pool,
                    &dest,
                    &tenure,
                    &ctxs,
                    server,
                    &ice_group_sig,
                    false,
                    None,
                    None,
                )
                .await?;
                stamp(&tenure, &adopt, server, None, None).await?;
                return Ok(out);
            }
        }

        // Armed for the incremental drain only — the bootstrap branch above returns
        // before reaching here. See `crate::shutdown` and the note in `drain_group`.
        let _stop = crate::shutdown::Guard::install();

        // When group members sit at different watermarks (`cap.is_some()`), run
        // consecutive passes within this SAME cycle (recomputing member floors,
        // re-reading fresh catalog `R` before `P`, and re-reading `col_states`
        // on each subsequent pass) until one final uncapped pass
        // (`cap.is_none()`) finishes at the live position `P` with full column
        // proof. Bounded by `ctxs.len() + 1` passes; SIGTERM or error stops
        // immediately.
        let mut pass_ctxs = ctxs;
        let mut total_rows = vec![0u64; pass_ctxs.len()];
        let max_passes = pass_ctxs.len().saturating_add(1);
        for pass in 0..max_passes {
            if pass > 0 {
                // Re-read member watermarks and fresh source catalog `R`
                // strictly BEFORE the next pass captures `master_position` (`P`).
                marks.clear();
                for c in &pass_ctxs {
                    let m = dest.read_state(&c.dest_table, &c.source_id).await?;
                    marks.push(m);
                }
                for c in &mut pass_ctxs {
                    if let Some((db, bare)) = c.qualified.split_once('.') {
                        c.schema = mysource::fetch_schema(&pool, db, bare).await?;
                    }
                }
            }

            // Load per-member ordered MySQL column state in ONE batched destination
            // query per group (and destination user columns ONLY for tables upgraded
            // from older releases that do not yet have a stored `server-identity:mysql-cols:` row).
            let mut col_states: HashMap<String, mysource::MyColState> = HashMap::new();
            let mut dest_user_cols: HashMap<String, Vec<String>> = HashMap::new();
            let col_sids: Vec<String> = pass_ctxs
                .iter()
                .map(|c| mysource::mysql_cols_source_id(&c.source_id))
                .collect();
            let col_pairs: Vec<(&str, &str)> = pass_ctxs
                .iter()
                .zip(&col_sids)
                .map(|(c, sid)| (c.dest_table.as_str(), sid.as_str()))
                .collect();
            let stored_texts = dest.read_state_texts(&col_pairs).await?;
            for (c, sid) in pass_ctxs.iter().zip(&col_sids) {
                if let Some(raw) = stored_texts.get(&(c.dest_table.clone(), sid.clone())) {
                    let st = mysource::MyColState::parse_json(raw.trim()).map_err(|e| {
                        Error::Transfer(format!(
                            "log_based: invalid mysql-cols metadata for {}: {e} — \
                             clear this table's apitap state (or run Resync) to re-bootstrap",
                            c.qualified
                        ))
                    })?;
                    if st.refused {
                        return Err(Error::InvalidInput(mysource::mysql_refused_error_for_state(
                            &c.qualified,
                            c.schema.names.len(),
                            &st,
                            opts.changelog,
                        )));
                    }
                    col_states.insert(c.qualified.clone(), st);
                } else if let Some(dcols) = dest.user_columns(&c.dest_table).await? {
                    dest_user_cols.insert(c.qualified.clone(), dcols);
                }
            }

            // Drain from the group minimum — members ahead converge idempotently.
            let wm = marks
                .iter()
                .flatten()
                .copied()
                .min()
                .map_or(0, CdcWatermark::get);
            // Each member's own position (M-55): see `member_cap`.
            let floors: Vec<u64> = marks
                .iter()
                .map(|m| m.map_or(0, CdcWatermark::get))
                .collect();
            let member_floors: HashMap<String, u64> = pass_ctxs
                .iter()
                .zip(&floors)
                .map(|(c, &fl)| (c.qualified.clone(), fl))
                .collect();
            let cap = member_cap(wm, &floors);
            let seed = pass_ctxs
                .iter()
                .map(|c| c.source_id.as_str())
                .collect::<Vec<_>>()
                .join("\x1e");
            // The overlap budget. G1.3 gave this lane the FULL budget because its
            // drain and apply did not overlap — they do now (`run_overlapped`
            // below, with a window queued in `win_tx`), so a window draining, one
            // queued and one applying are resident together, each ~3x its byte
            // count: about 260 MB at the 256 MB cap's 29 MB full budget (MASTER
            // M-61). The halved budget is what the overlapped Postgres lanes use.
            let budget = dest.my_cdc_window_bytes();

            // Fast-path accelerators only when uncapped (`cap.is_none()`) and
            // every member already has an exact, non-pending stored column list
            // matching the current catalog.
            let fast_path_cols_ok = cap.is_none()
                && pass_ctxs.iter().all(|c| {
                    col_states.get(&c.qualified).is_some_and(|st| {
                        !st.ddl_pending && !st.refused && st.matches_exact(&c.schema.names)
                    })
                });

            if fast_path_cols_ok {
                if let Some(res) = Box::pin(crate::logbased::mysnap::try_mysql_snapshot_catchup(
                    src_url,
                    &pool,
                    &tenure,
                    &pass_ctxs,
                    wm,
                    cap,
                    opts.changelog,
                ))
                .await?
                {
                    stamp(&tenure, &adopt, server, None, None).await?;
                    let merged: Vec<(u64, usize)> = total_rows
                        .into_iter()
                        .zip(res)
                        .map(|(prev, (r, par))| (prev + r, par))
                        .collect();
                    return Ok::<Vec<(u64, usize)>, Error>(merged);
                }

                if let Some(res) = Box::pin(crate::logbased::mypar::try_parallel_mysql_catchup(
                    src_url,
                    &pool,
                    &tenure,
                    &pass_ctxs,
                    &col_states,
                    wm,
                    cap,
                    &seed,
                    opts.changelog,
                ))
                .await?
                {
                    stamp(&tenure, &adopt, server, None, None).await?;
                    let merged: Vec<(u64, usize)> = total_rows
                        .into_iter()
                        .zip(res)
                        .map(|(prev, (r, par))| (prev + r, par))
                        .collect();
                    return Ok::<Vec<(u64, usize)>, Error>(merged);
                }
            }

            // G1.2: the SAME overlapped shape as the Postgres lane — the binlog
            // drain keeps decoding window N+1 while a spawned apply task lands
            // window N (one unit per member; `apply_windows` batches the group
            // close), instead of waiting for every member's apply before the next
            // drain. `None` = no Postgres pool: MySQL windows have no
            // TOAST-unchanged refetch to resolve.
            let members: Vec<crate::logbased::dest_bq::Member> = pass_ctxs
                .iter()
                .map(|c| {
                    (
                        c.dest_table.clone(),
                        c.qualified.clone(),
                        c.source_id.clone(),
                    )
                })
                .collect();
            let (win_tx, win_rx) = tokio::sync::mpsc::channel::<DrainOutcome>(window_depth());
            let (applied_tx, _applied_rx) = tokio::sync::watch::channel::<u64>(wm);
            let (durable_tx, _durable_rx) = tokio::sync::watch::channel::<u64>(wm);
            let raw_binlog = !opts.changelog && matches!(tenure.dest(), Dest::Ch(_));
            let dest_case_sensitive = matches!(tenure.dest(), Dest::Ch(_) | Dest::Pg(_));
            let inflight = raw_binlog.then(|| {
                (
                    Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                    Arc::new(tokio::sync::Notify::new()),
                )
            });
            let refused_tables =
                Arc::new(std::sync::Mutex::new(Vec::<(String, Option<(String, String)>)>::new()));
            let final_col_updates_cell =
                Arc::new(std::sync::Mutex::new(HashMap::<String, String>::new()));
            if let Dest::Ice(ice) = tenure.dest() {
                ice.set_batch_commits(true);
            }
            let apply = AbortOnDrop::spawn(apply_windows(
                tenure.clone(),
                None,
                members,
                floors,
                win_rx,
                applied_tx,
                durable_tx,
                inflight.clone(),
            ));
            let drained = Box::pin(run_overlapped(
                async {
                    let (_, final_updates) = Box::pin(myrun::drain_windows(
                        src_url,
                        &pool,
                        &pass_ctxs,
                        wm,
                        cap,
                        &seed,
                        my_window_secs(),
                        budget,
                        opts.changelog,
                        win_tx,
                        false,
                        raw_binlog,
                        dest_case_sensitive,
                        inflight,
                        col_states,
                        dest_user_cols,
                        member_floors,
                        Some(refused_tables.clone()),
                    ))
                    .await?;
                    if !final_updates.is_empty() {
                        if let Ok(mut guard) = final_col_updates_cell.lock() {
                            *guard = final_updates;
                        }
                    }
                    Ok(())
                },
                apply,
            ))
            .await;
            if let Dest::Ice(ice) = tenure.dest() {
                ice.set_batch_commits(false);
                if drained.is_err() {
                    ice.abort_pending_commits().await;
                }
            }
            if drained.is_err() {
                let refused_list: Vec<(String, Option<(String, String)>)> = refused_tables
                    .lock()
                    .map(|g| g.clone())
                    .unwrap_or_default();
                for (rq, renamed_pair) in refused_list {
                    if let Some(c) = pass_ctxs.iter().find(|c| c.qualified == rq) {
                        let sid = mysource::mysql_cols_source_id(&c.source_id);
                        let cur = dest
                            .read_state_text(&c.dest_table, &sid)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|s| mysource::MyColState::parse_json(s.trim()).ok())
                            .unwrap_or_else(mysource::MyColState::refused_only);
                        let latched = cur.with_refused_rename(renamed_pair);
                        let json = latched.to_json();
                        {
                            let save_res: Result<()> = async {
                                let h = tenure.open(&[c.dest_table.as_str()]).await?;
                                tenure
                                    .close(
                                        h,
                                        vec![Watermark::SetText {
                                            table: c.dest_table.clone(),
                                            source_id: sid,
                                            value: json,
                                        }],
                                    )
                                    .await
                            }
                            .await;
                            if let Err(se) = save_res {
                                let msg = format!(
                                    "log_based: failed saving schema-refusal flag for {}: {se}",
                                    c.qualified
                                );
                                crate::progress::note(&msg);
                                eprintln!("[log_based] {msg}");
                            }
                        }
                    }
                }
            }
            let drained = drained?;
            for (tot, r) in total_rows.iter_mut().zip(drained) {
                *tot += r;
            }

            // Persist any proved `server-identity:mysql-cols:` updates produced on
            // the caught-up shortcut (`start >= stop_line`) or on a verification
            // round where `P' == watermark` (only tables whose state actually changed).
            let final_col_updates = final_col_updates_cell
                .lock()
                .map(|mut g| std::mem::take(&mut *g))
                .unwrap_or_default();
            if !final_col_updates.is_empty() {
                let mut tables_to_open: Vec<&str> = Vec::new();
                let mut marks_to_write: Vec<Watermark> = Vec::new();
                for c in &pass_ctxs {
                    if let Some(json) = final_col_updates.get(&c.qualified) {
                        tables_to_open.push(c.dest_table.as_str());
                        marks_to_write.push(Watermark::SetText {
                            table: c.dest_table.clone(),
                            source_id: mysource::mysql_cols_source_id(&c.source_id),
                            value: json.clone(),
                        });
                    }
                }
                if !marks_to_write.is_empty() {
                    if matches!(dest.as_ref(), Dest::Ice(_)) {
                        // Iceberg commits table properties per table.
                        for (dt, mark) in tables_to_open.into_iter().zip(marks_to_write) {
                            let h = tenure.open(&[dt]).await?;
                            tenure.close(h, vec![mark]).await?;
                        }
                    } else {
                        let h = tenure.open(&tables_to_open).await?;
                        tenure.close(h, marks_to_write).await?;
                    }
                }
            }

            if cap.is_none() || crate::shutdown::requested() {
                break;
            }
        }

        stamp(&tenure, &adopt, server, None, None).await?;
        Ok::<Vec<(u64, usize)>, Error>(total_rows.into_iter().map(|r| (r, 1)).collect())
    }
    .await;
    // Waits for every open unit, stops and joins the keeper, then per member
    // its scratch, its markers and — only once they are gone — its lease.
    tenure.release().await;
    out
}

/// Remove every member's watermark, so a failed group bootstrap really does
/// leave "no state" the way its error message says it does: a member that DID
/// write its watermark must lose it, or the group is torn. Best-effort, each a
/// unit of its own; a member the tenure can no longer open (evicted) is left to
/// the run that collected it.
async fn clear_group<'a>(tenure: &Tenure<Dest>, members: impl Iterator<Item = (&'a str, &'a str)>) -> bool {
    let mut all = true;
    for (table, source_id) in members {
        match tenure.open(&[table]).await {
            Ok(h) => {
                let mut marks = vec![Watermark::Clear {
                    table: table.into(),
                    source_id: source_id.into(),
                }];
                if source_id.starts_with("mysql:") {
                    marks.push(Watermark::Clear {
                        table: table.into(),
                        source_id: mysource::mysql_cols_source_id(source_id),
                    });
                }
                if tenure.close(h, marks).await.is_err() {
                    all = false;
                }
            }
            Err(_) => {
                all = false;
            }
        }
    }
    all
}

/// Reserve kept inside [`crate::shutdown::PROCESS_EXIT_BUDGET`] after
/// `clear_group` rollback so `ctrl.run_before_release()` (walsender close +
/// conditional `drop_slot`) and closing cleanup retain budget before SIGKILL.
const CLEAR_GROUP_EXIT_RESERVE: std::time::Duration = std::time::Duration::from_millis(1500);

fn clear_group_exit_budget() -> std::time::Duration {
    crate::shutdown::exit_remaining_reserved(
        crate::shutdown::PROCESS_EXIT_BUDGET,
        CLEAR_GROUP_EXIT_RESERVE,
    )
    .max(crate::shutdown::EXIT_FALLBACK_CLEANUP)
}

async fn run_clear_group_with_shutdown_grace<F, T>(fut: F) -> std::result::Result<T, ()>
where
    F: std::future::Future<Output = T>,
{
    if crate::shutdown::process_exit_requested() {
        return tokio::time::timeout(clear_group_exit_budget(), fut).await.map_err(|_| ());
    }
    tokio::pin!(fut);
    tokio::select! {
        biased;
        v = &mut fut => Ok(v),
        _ = crate::shutdown::wait_process_exit() => {
            tokio::time::timeout(clear_group_exit_budget(), fut).await.map_err(|_| ())
        }
    }
}

async fn clear_group_with_shutdown_grace<'a>(
    tenure: &Tenure<Dest>,
    members: impl Iterator<Item = (&'a str, &'a str)>,
) -> bool {
    matches!(run_clear_group_with_shutdown_grace(clear_group(tenure, members)).await, Ok(true))
}

async fn finish_non_iceberg_members<F, Fut, C, CFut, S, SFut>(
    n: usize,
    concurrency: usize,
    mut finish_one: F,
    mut rollback_written: C,
    drop_slot: S,
) -> Result<()>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
    C: FnMut(usize) -> CFut,
    CFut: std::future::Future<Output = bool>,
    S: FnOnce() -> SFut,
    SFut: std::future::Future<Output = ()>,
{
    use futures::stream::StreamExt as _;
    let cap = concurrency.max(1);
    let mut in_flight: futures::stream::FuturesUnordered<Fut> =
        futures::stream::FuturesUnordered::new();
    let mut next_idx = 0usize;
    let mut first_err: Option<Error> = None;
    let mut stopped_on_exit = false;

    loop {
        while first_err.is_none() && !stopped_on_exit && next_idx < n && in_flight.len() < cap {
            if crate::shutdown::process_exit_requested()
                && crate::shutdown::exit_remaining(crate::shutdown::PROCESS_EXIT_BUDGET)
                    < std::time::Duration::from_secs(4)
            {
                stopped_on_exit = true;
                break;
            }
            in_flight.push(finish_one(next_idx));
            next_idx += 1;
        }
        match in_flight.next().await {
            Some(Ok(())) => {}
            Some(Err(e)) => match (&first_err, &e) {
                (None, _) => first_err = Some(e),
                (Some(prev), Error::Fenced(_)) if !matches!(prev, Error::Fenced(_)) => {
                    first_err = Some(e);
                }
                _ => {}
            },
            None => break,
        }
    }
    drop(in_flight);

    if let Some(e) = first_err {
        if matches!(&e, Error::Fenced(_)) {
            return Err(e);
        }
        let all_cleared = if next_idx == 0 {
            true
        } else {
            rollback_written(next_idx).await
        };
        // QA #6: outside process exit, always drop the PG slot (as in 7cb0efb)
        // even if clear_group failed so WAL never leaks indefinitely.
        if !crate::shutdown::process_exit_requested() || next_idx == 0 || all_cleared {
            drop_slot().await;
        }
        return Err(e);
    }
    if stopped_on_exit {
        let all_cleared = if next_idx == 0 {
            true
        } else {
            rollback_written(next_idx).await
        };
        if !crate::shutdown::process_exit_requested() || next_idx == 0 || all_cleared {
            drop_slot().await;
        }
        return Err(crate::pipeline::bootstrap_exit_error());
    }
    Ok(())
}

/// The slot/publication names a group may use: `(current, legacy)`.
///
/// The current hash includes the DESTINATION's normalized origin (credentials
/// and query stripped). Before this, two pipelines that share a source and a
/// destination table NAME but write to different destinations hashed
/// identically, and each run treated the other's inactive slot as its own
/// stale leftover and DROPPED it — forcing a re-bootstrap and losing the
/// changelog history across the gap (system review 2026-10-07, P1). `legacy`
/// is the pre-fix spelling: only a pipeline that already has state may adopt
/// it, and no run ever drops a name it did not compute for itself.
/// The next member watermark above the group's minimum, if the members are
/// not level: where a pass must stop so that no window straddles a member's
/// watermark (MASTER review M-55).
fn member_cap(min: u64, floors: &[u64]) -> Option<u64> {
    floors.iter().copied().filter(|&f| f > min).min()
}

/// Whether every column of every tracked table has a type `pgbindec` can
/// render from binary pgoutput. Any catalog error answers false — text is
/// always correct, binary only faster.
pub(super) async fn binary_renderable(src: &PgPool, ctxs: &[TableCtx]) -> bool {
    let (schemas, names): (Vec<String>, Vec<String>) = ctxs
        .iter()
        .filter_map(|c| c.qualified.split_once('.'))
        .map(|(s, n)| (s.to_string(), n.to_string()))
        .unzip();
    if schemas.len() != ctxs.len() {
        return false;
    }
    let oids: Vec<i64> = match sqlx::query_scalar(
        "SELECT DISTINCT a.atttypid::int8 FROM pg_attribute a \
         JOIN pg_class c ON c.oid = a.attrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         JOIN unnest($1::text[], $2::text[]) AS t(s, r) ON n.nspname = t.s AND c.relname = t.r \
         WHERE a.attnum > 0 AND NOT a.attisdropped",
    )
    .bind(&schemas)
    .bind(&names)
    .fetch_all(src)
    .await
    {
        Ok(v) => v,
        Err(_) => return false,
    };
    let unrendered: Vec<i64> = oids
        .iter()
        .copied()
        .filter(|o| !u32::try_from(*o).is_ok_and(crate::wire::pgbindec::renders))
        .collect();
    if !unrendered.is_empty() {
        crate::progress::note(&format!(
            "log_based: binary pgoutput off for this group — column type OIDs {unrendered:?} \
             have no binary renderer, so the walsender streams text"
        ));
    }
    !oids.is_empty() && unrendered.is_empty()
}

fn slot_names(ctxs: &[TableCtx], single: bool, dst_origin: &str) -> (String, String) {
    if single {
        let c = &ctxs[0];
        (
            format!(
                "apitap_{}",
                hex_prefix(
                    &format!("{}\u{1f}{}\u{1f}{}", c.source_id, dst_origin, c.dest_table),
                    12
                )
            ),
            format!(
                "apitap_{}",
                hex_prefix(&format!("{}\u{1f}{}", c.source_id, c.dest_table), 12)
            ),
        )
    } else {
        let mut new_pairs: Vec<String> = ctxs
            .iter()
            .map(|c| format!("{}\u{1f}{}\u{1f}{}", c.source_id, dst_origin, c.dest_table))
            .collect();
        new_pairs.sort_unstable();
        let mut legacy_pairs: Vec<String> = ctxs
            .iter()
            .map(|c| format!("{}\u{1f}{}", c.source_id, c.dest_table))
            .collect();
        legacy_pairs.sort_unstable();
        (
            format!("apitap_g{}", hex_prefix(&new_pairs.join("\u{1e}"), 11)),
            format!("apitap_g{}", hex_prefix(&legacy_pairs.join("\u{1e}"), 11)),
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct ExistingSlot {
    name: String,
    wal_status: Option<String>,
}

impl ExistingSlot {
    fn is_usable(&self) -> bool {
        !self.wal_status.as_deref().is_some_and(slot_status_lost)
    }
}

fn resolve_ice_pg_slot(
    existing: &[ExistingSlot],
    slot_new: &str,
    slot_legacy: &str,
    have_empty: bool,
) -> (String, bool) {
    if have_empty {
        return (slot_new.to_string(), false);
    }
    if let Some(s) = existing.iter().find(|s| s.name == slot_new) {
        (slot_new.to_string(), s.is_usable())
    } else if let Some(s) = existing.iter().find(|s| s.name == slot_legacy) {
        (slot_legacy.to_string(), s.is_usable())
    } else {
        (slot_new.to_string(), false)
    }
}

/// Which of the given slot names exist on the source, plus PG 13+ `wal_status`
/// when available (falls back cleanly on PG 10-12 without `wal_status`).
/// Read-only: no run ever drops a name it did not compute for itself.
async fn existing_slots(src: &PgPool, names: &[&str]) -> Result<Vec<ExistingSlot>> {
    let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
    match sqlx::query_as::<_, (String, Option<String>)>(
        "SELECT slot_name, CAST(wal_status AS TEXT) FROM pg_replication_slots WHERE slot_name = ANY($1)",
    )
    .bind(&names)
    .fetch_all(src)
    .await
    {
        Ok(rows) => Ok(rows
            .into_iter()
            .map(|(name, wal_status)| ExistingSlot { name, wal_status })
            .collect()),
        Err(e)
            if e.as_database_error()
                .and_then(|d| d.code())
                .is_some_and(|c| c == "42703") =>
        {
            let rows: Vec<(String,)> = sqlx::query_as(
                "SELECT slot_name FROM pg_replication_slots WHERE slot_name = ANY($1)",
            )
            .bind(&names)
            .fetch_all(src)
            .await
            .map_err(db_err)?;
            Ok(rows
                .into_iter()
                .map(|(name,)| ExistingSlot {
                    name,
                    wal_status: None,
                })
                .collect())
        }
        Err(e) => Err(db_err(e)),
    }
}

/// One CPU-bound bootstrap full load at a time in this process. `slots=N`
/// runs its groups on N threads, and on a first run every group
/// bootstraps; each load sizes its pipes and chunks to the WHOLE memory
/// limit, so N of them at once were each budgeted for the cage alone — the
/// shape that OOM-killed the 30-table bootstrap (deep review D18). A group
/// already loads its own tables one at a time; this extends that across
/// groups. BigQuery's loads are I/O-bound jobs and keep their fan-out
/// (`bootstrap_lanes`), so `None` for it.
///
/// Interruptible by process exit so sibling `slots=N` groups parked waiting on
/// the turn wake immediately without starting any new load.
async fn bootstrap_turn_cdc(
    dest: &Dest,
    ctrl: &crate::pipeline::BootstrapCtrl,
) -> Result<Option<tokio::sync::SemaphorePermit<'static>>> {
    static TURN: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
    if ctrl.is_cancelled() {
        return Err(ctrl.cancel_error());
    }
    if matches!(dest, Dest::Bq(_)) {
        return Ok(None);
    }
    let permit = tokio::select! {
        biased;
        _ = crate::shutdown::wait_process_exit() => return Err(crate::pipeline::bootstrap_exit_error()),
        p = TURN.acquire() => p.expect("the bootstrap turn is never closed"),
    };
    if ctrl.is_cancelled() {
        drop(permit);
        return Err(ctrl.cancel_error());
    }
    Ok(Some(permit))
}

pub(crate) enum BoundedOutcome<T, E> {
    Done(Vec<T>),
    Failed(usize, E),
    Stopped,
}

/// Drive up to `concurrency` bootstrap items concurrently without dropping
/// already-started sibling futures on error or stop.
///
/// Once any item returns `Err` or `should_stop()` becomes true, no new items
/// are spawned, `on_error()` is invoked so siblings cancel cooperatively, and
/// every in-flight future is awaited to completion before returning.
pub(crate) async fn run_bounded_bootstrap<I, T, E, F, Fut, Stop, OnErr, IsSec>(
    items: &[I],
    concurrency: usize,
    mut make: F,
    should_stop: Stop,
    on_error: OnErr,
    is_secondary: IsSec,
) -> BoundedOutcome<T, E>
where
    F: FnMut(usize, &I) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, E>>,
    Stop: Fn() -> bool,
    OnErr: Fn(),
    IsSec: Fn(&E) -> bool,
{
    use futures::stream::{FuturesUnordered, StreamExt as _};

    let cap = concurrency.max(1);
    let mut inflight = FuturesUnordered::new();
    let mut next_idx = 0usize;
    let mut results: Vec<Option<T>> = (0..items.len()).map(|_| None).collect();
    let mut first_err: Option<(usize, E)> = None;
    let mut stopped = false;

    loop {
        while inflight.len() < cap && next_idx < items.len() {
            if first_err.is_some() || should_stop() {
                if !stopped {
                    stopped = true;
                    on_error();
                }
                break;
            }
            let idx = next_idx;
            next_idx += 1;
            let fut = make(idx, &items[idx]);
            inflight.push(async move { (idx, fut.await) });
        }
        let Some((idx, res)) = inflight.next().await else {
            break;
        };
        match res {
            Ok(v) => results[idx] = Some(v),
            Err(e) => {
                let replace = match &first_err {
                    None => true,
                    Some((_, prev)) => is_secondary(prev) && !is_secondary(&e),
                };
                if replace {
                    first_err = Some((idx, e));
                }
                if !stopped {
                    stopped = true;
                    on_error();
                }
            }
        }
    }

    if let Some((idx, e)) = first_err {
        return BoundedOutcome::Failed(idx, e);
    }
    if stopped || next_idx < items.len() {
        return BoundedOutcome::Stopped;
    }
    BoundedOutcome::Done(
        results
            .into_iter()
            .map(|r| r.expect("all bounded bootstrap items completed"))
            .collect(),
    )
}

const CONDITIONAL_DROP_SLOT_TIMEOUT_SQL: &str = "SET LOCAL statement_timeout = '2000ms'";
// `pg_drop_replication_slot` returns SQL `void` (not `sqlx::Decode`), so execute
// with `.fetch_all(&mut *tx)` and check `!rows.is_empty()`.
const CONDITIONAL_DROP_SLOT_SQL: &str = "\
    SELECT pg_drop_replication_slot(slot_name) \
    FROM pg_replication_slots \
    WHERE slot_name = $1 \
      AND confirmed_flush_lsn = $2::pg_lsn \
      AND NOT active";

async fn drop_slot_conditional_once(
    src: &PgPool,
    slot: &str,
    consistent_point: &str,
) -> std::result::Result<bool, sqlx::Error> {
    let mut tx = src.begin().await?;
    sqlx::query(CONDITIONAL_DROP_SLOT_TIMEOUT_SQL)
        .execute(&mut *tx)
        .await?;
    let rows = sqlx::query(CONDITIONAL_DROP_SLOT_SQL)
        .bind(slot)
        .bind(consistent_point)
        .fetch_all(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(!rows.is_empty())
}

async fn drop_slot_conditional(
    src: &PgPool,
    slot: &str,
    consistent_point: &str,
    budget: std::time::Duration,
) -> bool {
    let res = tokio::time::timeout(budget, async {
        for attempt in 0..3 {
            match drop_slot_conditional_once(src, slot, consistent_point).await {
                Ok(true) => return true,
                Ok(false) => {
                    let still_ours_active: Option<Option<bool>> = sqlx::query_scalar(
                        "SELECT active FROM pg_replication_slots \
                         WHERE slot_name = $1 AND confirmed_flush_lsn = $2::pg_lsn",
                    )
                    .bind(slot)
                    .bind(consistent_point)
                    .fetch_optional(src)
                    .await
                    .ok();
                    if matches!(still_ours_active, Some(None)) {
                        return true;
                    }
                    if attempt < 2 && matches!(still_ours_active, Some(Some(true))) {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                    return false;
                }
                Err(_) => return false,
            }
        }
        false
    })
    .await;
    matches!(res, Ok(true))
}

async fn close_ws_and_drop_slot_conditional(
    ws_slot: Arc<tokio::sync::Mutex<Option<Walsender>>>,
    src: PgPool,
    slot: String,
    consistent_point: String,
) -> bool {
    let dl = tokio::time::Instant::now()
        + if crate::shutdown::process_exit_requested() {
            crate::shutdown::exit_cleanup_budget(std::time::Duration::from_millis(2500))
        } else {
            std::time::Duration::from_millis(3000)
        };
    if let Some(mut w) = ws_slot.lock().await.take() {
        let ws_budget = dl
            .saturating_duration_since(tokio::time::Instant::now())
            .min(std::time::Duration::from_millis(500));
        if !ws_budget.is_zero() {
            let _ = tokio::time::timeout(ws_budget, w.stop_replication()).await;
        }
        drop(w);
    }
    let drop_budget = dl.saturating_duration_since(tokio::time::Instant::now());
    if drop_budget.is_zero() {
        return false;
    }
    drop_slot_conditional(&src, &slot, &consistent_point, drop_budget).await
}

/// Groups of THIS process currently on the drain side. A slots=N retry
/// bootstraps one group while its N-1 siblings drain beside it, and the
/// bootstrap's nested loads must share the cage with them; on a first run
/// the siblings are parked on the bootstrap turn holding ~nothing, so
/// nothing is divided away there (deep review 3, D18 finding 1).
static DRAINING_GROUPS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn draining_groups() -> usize {
    DRAINING_GROUPS.load(std::sync::atomic::Ordering::Acquire)
}

/// RAII membership of that count: a group is draining from its state read to
/// the end of its drain, on every exit. A bootstrapping sibling reads the
/// count per table, after its own slot creation, so a bootstrap that starts
/// beside a drain sees it — the drain's state read happens a round trip
/// after its own tenure while the bootstrap still has a slot to create.
struct DrainingGuard;

impl DrainingGuard {
    fn enter() -> Self {
        DRAINING_GROUPS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        DrainingGuard
    }
}

impl Drop for DrainingGuard {
    fn drop(&mut self) {
        DRAINING_GROUPS.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Bootstrap fan-out shared by `slots=N` groups: the destination's lane
/// count divides by how many groups bootstrap at once, so the process keeps
/// the documented memory ceiling no matter how many slots run in it (system
/// review 2026-10-07, G0.8). The floor stays 1 — a group always loads.
fn bootstrap_lanes_for(lanes: usize, groups: usize) -> usize {
    (lanes / groups.max(1)).max(1)
}

/// Pre-flight Iceberg schema & PK check across ALL tables of a Postgres
/// `log_based` group in ONE batched catalog query (<5 ms) BEFORE creating any
/// publication, replication slot, or uploading a single byte.
async fn preflight_pg_bootstrap(src: &PgPool, dest: &Dest, ctxs: &[TableCtx]) -> Result<()> {
    let Dest::Ice(ice) = dest else {
        return Ok(());
    };
    if ctxs.is_empty() {
        return Ok(());
    }
    // Check single-column PK first (0 round-trips).
    for c in ctxs {
        crate::logbased::dest_ice::preflight_table_schema(
            "postgres",
            &c.qualified,
            &c.pk_cols,
            std::iter::empty(),
        )?;
    }
    let relids: Vec<i64> = ctxs.iter().map(|c| c.relid as i64).collect();
    let rows: Vec<(i64, String, String, Option<i32>, String)> = sqlx::query_as(
        "SELECT a.attrelid::bigint AS relid, \
                a.attname AS name, \
                t.typname AS udt, \
                CASE WHEN t.typname = 'numeric' AND a.atttypmod >= 4 \
                     THEN (((a.atttypmod - 4) >> 16) & 65535) END::int4 AS p, \
                format_type(a.atttypid, a.atttypmod)::text AS native_ddl \
         FROM pg_attribute a \
         JOIN pg_type t ON t.oid = a.atttypid \
         WHERE a.attrelid::bigint = ANY($1) AND a.attnum > 0 AND NOT a.attisdropped \
         ORDER BY a.attrelid, a.attnum",
    )
    .bind(&relids)
    .fetch_all(src)
    .await
    .map_err(db_err)?;

    let mut by_rel: HashMap<u32, Vec<(String, String, Option<i32>, String)>> =
        HashMap::with_capacity(ctxs.len());
    for (relid, name, udt, prec, native_ddl) in rows {
        by_rel
            .entry(relid as u32)
            .or_default()
            .push((name, udt, prec, native_ddl));
    }
    for c in ctxs {
        let cols = by_rel.get(&c.relid).map(Vec::as_slice).unwrap_or(&[]);
        crate::logbased::dest_ice::preflight_table_schema(
            "postgres",
            &c.qualified,
            &c.pk_cols,
            cols.iter().map(|(name, udt, prec, native_ddl)| {
                (
                    name.as_str(),
                    udt.as_str(),
                    *prec,
                    Some(native_ddl.as_str()),
                )
            }),
        )?;
    }
    let dest_tables: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
    ice.preflight_bootstrap_location(&dest_tables).await?;
    Ok(())
}

/// Pre-flight Iceberg schema & PK check across ALL tables of a MySQL `log_based`
/// group purely in memory (`0` extra queries) BEFORE uploading a single byte.
async fn preflight_my_bootstrap(
    dest: &Dest,
    ctxs: &[crate::logbased::myrun::MyCtx],
) -> Result<()> {
    let Dest::Ice(ice) = dest else {
        return Ok(());
    };
    for c in ctxs {
        crate::logbased::dest_ice::preflight_table_schema(
            "mysql",
            &c.qualified,
            &c.pk_cols,
            c.schema.cols.iter().map(|col| {
                (
                    col.name.as_str(),
                    col.udt.as_str(),
                    col.precision,
                    col.native_ddl.as_deref(),
                )
            }),
        )?;
    }
    let dest_tables: Vec<&str> = ctxs.iter().map(|c| c.dest_table.as_str()).collect();
    ice.preflight_bootstrap_location(&dest_tables).await?;
    Ok(())
}

fn pick_bootstrap_finish_error(
    results: Vec<Result<()>>,
    ctrl: &crate::pipeline::BootstrapCtrl,
) -> Option<Error> {
    if let Some(e) = crate::logbased::ice_recovery::first_error_prefer_fenced(results) {
        if matches!(&e, Error::Fenced(_)) {
            return Some(e);
        }
        if ctrl.is_fenced() {
            return Some(Error::Fenced(
                ctrl.fenced_reason().unwrap_or_else(|| e.to_string()),
            ));
        }
        return Some(e);
    }
    if ctrl.is_fenced() {
        return Some(Error::Fenced(
            ctrl.fenced_reason()
                .unwrap_or_else(|| "table lease superseded".into()),
        ));
    }
    None
}

const VERIFY_SLOT_LSN_SQL: &str = "\
    SELECT confirmed_flush_lsn::text \
    FROM pg_replication_slots \
    WHERE slot_name = $1 \
      AND confirmed_flush_lsn = $2::pg_lsn";

fn verify_pg_slot_lsn_matches(
    slot: &str,
    expected_lsn: &str,
    observed_lsn: Option<&str>,
) -> Result<()> {
    let expected = lsn_from_string(expected_lsn)?;
    match observed_lsn {
        Some(obs) => {
            let got = lsn_from_string(obs)?;
            if got == expected {
                Ok(())
            } else {
                Err(Error::Transfer(format!(
                    "log_based: slot {slot} confirmed_flush_lsn changed before first watermark write \
                     (expected {expected_lsn}, observed {obs}) — aborting without writing watermarks \
                     so the next run re-copies cleanly"
                )))
            }
        }
        None => Err(Error::Transfer(format!(
            "log_based: slot {slot} missing or confirmed_flush_lsn changed from {expected_lsn} \
             before first watermark write — aborting without writing watermarks so the next run \
             re-copies cleanly"
        ))),
    }
}

/// Retry schedule for transient SQL/connection errors during the pre-watermark
/// slot LSN verification (3 attempts total: initial + 250ms + 500ms).
const VERIFY_SLOT_LSN_RETRY_DELAYS: &[std::time::Duration] = &[
    std::time::Duration::from_millis(250),
    std::time::Duration::from_millis(500),
];

async fn verify_pg_slot_lsn_with_retry<F, Fut>(
    slot: &str,
    expected_lsn: &str,
    delays: &[std::time::Duration],
    mut query: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = std::result::Result<Option<String>, sqlx::Error>>,
{
    for attempt in 0..=delays.len() {
        let res = if crate::shutdown::process_exit_requested() {
            let rem = crate::shutdown::exit_remaining(crate::shutdown::PROCESS_EXIT_BUDGET);
            if rem.is_zero() {
                return Err(Error::Transfer(format!(
                    "log_based: slot {slot} verification cancelled at process exit budget"
                )));
            }
            match tokio::time::timeout(rem, query()).await {
                Ok(r) => r,
                Err(_) => {
                    return Err(Error::Transfer(format!(
                        "log_based: slot {slot} verification timed out within process exit budget"
                    )));
                }
            }
        } else {
            query().await
        };
        match res {
            Ok(observed_lsn) => {
                // Clean query result (matched, missing, or LSN mismatch):
                // fail or succeed immediately with zero retries.
                return verify_pg_slot_lsn_matches(slot, expected_lsn, observed_lsn.as_deref());
            }
            Err(e) => {
                if attempt == delays.len() {
                    return Err(db_err(e));
                }
                let mut wait = delays[attempt];
                if crate::shutdown::process_exit_requested() {
                    let rem = crate::shutdown::exit_remaining(wait);
                    if rem.is_zero() {
                        return Err(db_err(e));
                    }
                    wait = rem;
                }
                tokio::time::sleep(wait).await;
            }
        }
    }
    unreachable!("retry loop always returns on the final attempt")
}

/// Read-only `confirmed_flush_lsn` lookup before Step 2 fencing so Step 6 can
/// conditionally drop ONLY that exact old Postgres slot. Never inspects
/// `active` or `active_pid` for liveness decisions.
async fn read_pg_slot_lsn(src: &PgPool, slot: &str) -> Option<String> {
    sqlx::query_scalar::<_, Option<String>>(
        "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
    )
    .bind(slot)
    .fetch_optional(src)
    .await
    .ok()
    .flatten()
    .flatten()
}

fn pg_watermarks_from_loaded(
    ctxs: &[TableCtx],
    fenced_tables: &HashMap<String, crate::sink::iceberg::LoadedTable>,
) -> Result<Vec<crate::naming::CdcWatermark>> {
    let mut out = Vec::with_capacity(ctxs.len());
    for c in ctxs {
        let bare = crate::logbased::dest_ice::bare_name(&c.dest_table);
        let loaded = fenced_tables.get(bare).ok_or_else(|| {
            Error::Transfer(format!(
                "log_based: fenced table metadata missing for '{}'",
                c.dest_table
            ))
        })?;
        let wm = crate::naming::cdc_watermark(
            bare,
            crate::sink::iceberg::cdc_state_from_meta(&loaded.metadata, &c.source_id),
        )?
        .ok_or_else(|| {
            Error::Transfer(format!(
                "log_based: watermark missing on fenced table '{}'",
                c.dest_table
            ))
        })?;
        out.push(wm);
    }
    Ok(out)
}

fn check_pg_complete_watermarks(
    ctxs: &[TableCtx],
    fenced_tables: &HashMap<String, crate::sink::iceberg::LoadedTable>,
    group_sig: &str,
    slot_owned: &str,
    slot_new: &str,
    slot_exists: bool,
) -> Result<bool> {
    use crate::logbased::ice_recovery;
    if ctxs.is_empty() {
        return Ok(false);
    }
    let mut members = Vec::with_capacity(ctxs.len());
    for c in ctxs {
        let bare = crate::logbased::dest_ice::bare_name(&c.dest_table);
        let Some(loaded) = fenced_tables.get(bare) else {
            return Ok(false);
        };
        let Some(wm) = crate::naming::cdc_watermark(
            bare,
            crate::sink::iceberg::cdc_state_from_meta(&loaded.metadata, &c.source_id),
        )?
        else {
            return Ok(false);
        };
        let raw_pending =
            crate::sink::iceberg::cdc_bootstrap_pending_from_meta(&loaded.metadata, &c.source_id);
        members.push(ice_recovery::IceMemberState {
            dest_table: c.dest_table.clone(),
            qualified: c.qualified.clone(),
            source_id: c.source_id.clone(),
            watermark: Some(wm.get()),
            raw_pending,
            current_relid: Some(c.relid),
        });
    }
    Ok(matches!(
        ice_recovery::classify_ice_startup(
            &members,
            group_sig,
            &ice_recovery::IceEngine::Postgres {
                slot_owned: slot_owned.to_string(),
                slot_new: slot_new.to_string(),
                slot_exists,
            },
        ),
        ice_recovery::IceStartupPlan::ResumeAfterPendingBootstrap { .. }
            | ice_recovery::IceStartupPlan::NormalDrain { .. }
    ))
}

fn mysql_watermarks_from_loaded(
    ctxs: &[crate::logbased::myrun::MyCtx],
    fenced_tables: &HashMap<String, crate::sink::iceberg::LoadedTable>,
) -> Result<Vec<Option<crate::naming::CdcWatermark>>> {
    let mut out = Vec::with_capacity(ctxs.len());
    for c in ctxs {
        let bare = crate::logbased::dest_ice::bare_name(&c.dest_table);
        let loaded = fenced_tables.get(bare).ok_or_else(|| {
            Error::Transfer(format!(
                "log_based: fenced table metadata missing for '{}'",
                c.dest_table
            ))
        })?;
        let wm = crate::naming::cdc_watermark(
            bare,
            crate::sink::iceberg::cdc_state_from_meta(&loaded.metadata, &c.source_id),
        )?;
        out.push(wm);
    }
    Ok(out)
}

fn check_mysql_complete_watermarks(
    ctxs: &[crate::logbased::myrun::MyCtx],
    fenced_tables: &HashMap<String, crate::sink::iceberg::LoadedTable>,
    group_sig: &str,
    server_id: u64,
) -> Result<bool> {
    use crate::logbased::ice_recovery;
    if ctxs.is_empty() {
        return Ok(false);
    }
    let mut members = Vec::with_capacity(ctxs.len());
    for c in ctxs {
        let bare = crate::logbased::dest_ice::bare_name(&c.dest_table);
        let Some(loaded) = fenced_tables.get(bare) else {
            return Ok(false);
        };
        let Some(wm) = crate::naming::cdc_watermark(
            bare,
            crate::sink::iceberg::cdc_state_from_meta(&loaded.metadata, &c.source_id),
        )?
        else {
            return Ok(false);
        };
        let raw_pending =
            crate::sink::iceberg::cdc_bootstrap_pending_from_meta(&loaded.metadata, &c.source_id);
        members.push(ice_recovery::IceMemberState {
            dest_table: c.dest_table.clone(),
            qualified: c.qualified.clone(),
            source_id: c.source_id.clone(),
            watermark: Some(wm.get()),
            raw_pending,
            current_relid: None,
        });
    }
    Ok(matches!(
        ice_recovery::classify_ice_startup(
            &members,
            group_sig,
            &ice_recovery::IceEngine::Mysql { server_id },
        ),
        ice_recovery::IceStartupPlan::ResumeAfterPendingBootstrap { .. }
            | ice_recovery::IceStartupPlan::NormalDrain { .. }
    ))
}

#[allow(clippy::too_many_arguments)]
async fn bootstrap_group(
    src_url: &str,
    dst_url: &str,
    opts: &TransferOptions,
    tenure: &Tenure<Dest>,
    src: &PgPool,
    slot: &str,
    publication: &str,
    ctxs: &[TableCtx],
    budget_denom: usize,
    ice_pending: Option<(&str, &str)>,
    ice_epoch: Option<&crate::ice_marker::EpochLease>,
    group_markers: Option<Arc<crate::sink::iceberg::GroupMarkerHandle>>,
) -> Result<Vec<(u64, usize)>> {
    let (dest, run) = (tenure.dest(), tenure.run());
    if crate::shutdown::process_exit_requested() {
        return Err(crate::pipeline::bootstrap_exit_error());
    }
    if let Some(ref gm) = group_markers {
        gm.fence_signal().check()?;
    }
    // A slot with no matching state is a leftover from an aborted bootstrap —
    // start fresh (refuse if something is actively draining it).
    //
    // Dropping it is right HERE and wrong for an incremental view (round P,
    // p13: sql/live.rs refuses instead). This lane's ownership record is the
    // destination's _apitap_state row, which every host running this lane
    // reads: no row there means no run owns the slot, and a second host that
    // is live holds the destination's lease and is refused before this point.
    // A view's record is a file in one state dir on one host, so another
    // host's live view looks exactly like a leftover. Do not harmonise them.
    let stale: Option<(bool,)> =
        sqlx::query_as("SELECT active FROM pg_replication_slots WHERE slot_name = $1")
            .bind(slot)
            .fetch_optional(src)
            .await
            .map_err(db_err)?;
    if let Some((active,)) = stale {
        if active {
            return Err(Error::Transfer(format!(
                "log_based: slot {slot} is ACTIVE but the destination has no \
                 state — another process is using it; stop it first"
            )));
        }
        sqlx::query("SELECT pg_drop_replication_slot($1)")
            .bind(slot)
            .execute(src)
            .await
            .map_err(db_err)?;
    }

    // A bootstrap is where a slot under a NEW name is born — after a
    // destination, group or slots= change — so this is where the one it
    // replaces is most likely to be left behind (MASTER M-23).
    let tracked: Vec<String> = ctxs.iter().map(|c| c.qualified.clone()).collect();
    other_slots_report(src, slot, &tracked, &opts.known_pg_slots).await;

    let mut ws = connect_cdc_walsender(src_url).await?;
    // The startup pinned idle_in_transaction_session_timeout = 0 (N8); PG 17
    // added transaction_timeout, which would kill the same idle holder, and
    // an unknown startup GUC is FATAL before 17, so it is SET here.
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
        .fetch_one(src)
        .await
        .map_err(db_err)?;
    if version >= 170_000 {
        ws.simple_query("SET transaction_timeout = 0").await?;
    }
    let rows = ws
        .simple_query(&format!(
            "CREATE_REPLICATION_SLOT \"{slot}\" LOGICAL pgoutput EXPORT_SNAPSHOT"
        ))
        .await?;
    let consistent_point = rows
        .first()
        .and_then(|r| r.get(1).cloned().flatten())
        .ok_or_else(|| Error::Transfer("log_based: slot creation returned no LSN".into()))?;
    let snapshot = rows
        .first()
        .and_then(|r| r.get(2).cloned().flatten())
        .ok_or_else(|| Error::Transfer("log_based: slot creation exported no snapshot".into()))?;
    let lsn = lsn_from_string(&consistent_point)?;
    let ws_slot = Arc::new(tokio::sync::Mutex::new(Some(ws)));
    let ws_for_hook = ws_slot.clone();
    let src_for_hook = src.clone();
    let slot_for_hook = slot.to_string();
    let cp_for_hook = consistent_point.clone();
    let ctrl = crate::pipeline::BootstrapCtrl::with_before_release(move || {
        close_ws_and_drop_slot_conditional(ws_for_hook, src_for_hook, slot_for_hook, cp_for_hook)
    });
    ctrl.set_iceberg_epoch(ice_epoch.cloned());
    if let Some(ref gm) = group_markers {
        let ctrl_f = ctrl.clone();
        gm.fence_signal().set_callback(Arc::new(move |reason| {
            ctrl_f.mark_fenced(reason);
        }));
        ctrl.set_group_markers(Some(Arc::clone(gm)));
    }
    if ctrl.is_fenced() {
        if let Some(mut w) = ws_slot.lock().await.take() {
            let _ = w.stop_replication().await;
        }
        return Err(Error::Fenced(
            ctrl.fenced_reason()
                .unwrap_or_else(|| "table lease superseded".into()),
        ));
    }
    if crate::shutdown::process_exit_requested() {
        ctrl.run_before_release().await;
        return Err(crate::pipeline::bootstrap_exit_error());
    }

    // Full loads pinned to the ONE exported snapshot — every member sees the
    // same instant, so the whole group hands off gap-free. Sequential: each
    // table still gets the full pipe budget, and per-table destination knobs
    // (ClickHouse ORDER BY = that table's PK) stay per-table. The walsender
    // session stays open for the whole load (idle; the slot retains WAL).
    // B236: Mark CDC initial copy separately from `apitap.sql()`'s `__apitap_snapshot`
    // and carry `pg_publication.pubtruncate` so TRUNCATE-between-snapshot-and-COPY
    // is only permitted when WAL actually publishes TRUNCATE.
    let pub_truncate: bool = sqlx::query_scalar(
        "SELECT pubtruncate FROM pg_publication WHERE pubname = $1",
    )
    .bind(publication)
    .fetch_optional(src)
    .await
    .ok()
    .flatten()
    .unwrap_or(false);
    let sep = if src_url.contains('?') { '&' } else { '?' };
    let trunc_flag = if pub_truncate { "1" } else { "0" };
    let pinned_url = format!("{src_url}{sep}__apitap_snapshot={snapshot}&__apitap_cdc_truncate={trunc_flag}");
    // BigQuery's per-table bootstrap is a chain of load/copy JOBS (I/O, ~0 local
    // CPU) — running a group's tables serially made a 10-table load pay 10× the
    // job latency. Fan them out (bounded, so N concurrent source COPYs stay
    // inside the memory cap); the CPU-bound SQL/CH/MySQL loads stay serial. Each
    // load is an independent replace from the ONE pinned snapshot, so gap-free
    // and duplicate-free are unchanged.
    let concurrency = bootstrap_lanes_for(dest.bootstrap_lanes(), budget_denom);
    let out = match run_bounded_bootstrap(
        ctxs,
        concurrency,
        |_idx, c| {
            let mut o2 = opts.clone();
            o2.mode = Mode::Replace;
            o2.dest_table = Some(c.dest_table.clone());
            // `slots` belongs to the CDC group that spawned this bootstrap;
            // the per-table full-load leg is a bulk transfer, which rejects
            // it loudly if it leaks through.
            o2.slots = None;
            strip_changelog_ddl(&mut o2);
            // A replica's own per-table order_by, before the default to the
            // key (N12): the bootstrap read only the run-wide one.
            if !opts.changelog {
                if let (_, Some(ob)) = ddl_for(opts, &c.table_arg, &c.qualified) {
                    o2.order_by = Some(ob.to_string());
                }
            }
            dest.tweak_bootstrap_opts(&mut o2, &c.pk_cols);
            let pinned_url = pinned_url.clone();
            let dst_url = dst_url.to_string();
            let table_arg = c.table_arg.clone();
            let qualified = c.qualified.clone();
            let ctrl_c = ctrl.clone();
            async move {
                let _turn = bootstrap_turn_cdc(dest, &ctrl_c).await?;
                crate::progress::set_label(&table_arg);
                // Divide the container budget by BOTH concurrent bootstrap lanes
                // (e.g. BigQuery's 2-table overlap) AND any sibling draining groups.
                let denom = bootstrap_budget_denom(concurrency, draining_groups());
                let r = match Box::pin(crate::transfer_within(
                    run,
                    &pinned_url,
                    &dst_url,
                    &table_arg,
                    &o2,
                    denom,
                    Some(ctrl_c.clone()),
                ))
                .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        ctrl_c.record_first_err(&qualified, &e.to_string());
                        return Err(e);
                    }
                };
                // Iceberg, ClickHouse, and BigQuery count rows live in flight during
                // transfer_within; Postgres raw COPY passthrough and MySQL TSV relay do not.
                if matches!(dest, Dest::Pg(_) | Dest::My(_)) && r.rows > 0 {
                    crate::progress::add_rows(r.rows);
                }
                crate::progress::table_done();
                Ok((r.rows, r.parallel))
            }
        },
        || ctrl.is_cancelled(),
        || ctrl.cancel(),
        crate::pipeline::is_bootstrap_sibling_cancel,
    )
    .await
    {
        BoundedOutcome::Done(v) => v,
        BoundedOutcome::Failed(idx, e) => {
            if matches!(&e, Error::Fenced(_)) || ctrl.is_fenced() {
                // Fenced holder must NEVER drop the slot or clear shared group
                // state: only close our own walsender handle and return Fenced.
                if let Some(mut w) = ws_slot.lock().await.take() {
                    let _ = w.stop_replication().await;
                }
                return Err(Error::Fenced(
                    ctrl.fenced_reason().unwrap_or_else(|| e.to_string()),
                ));
            }
            // Failed bootstrap leaves no STATE behind: close walsender and
            // conditionally drop our slot (idempotent if a sibling's cleanup
            // already ran it before releasing its destination marker).
            ctrl.run_before_release().await;
            if let Some((first_tbl, first_msg)) = ctrl.first_err() {
                let qualified = ctxs
                    .iter()
                    .find(|c| c.table_arg == first_tbl || c.qualified == first_tbl)
                    .map(|c| c.qualified.as_str())
                    .unwrap_or(first_tbl.as_str());
                return Err(Error::Transfer(format_pg_bootstrap_error(
                    qualified,
                    &first_msg,
                )));
            }
            let msg = e.to_string();
            return Err(Error::Transfer(format_pg_bootstrap_error(
                &ctxs[idx].qualified,
                &msg,
            )));
        }
        BoundedOutcome::Stopped => {
            if ctrl.is_fenced() {
                if let Some(mut w) = ws_slot.lock().await.take() {
                    let _ = w.stop_replication().await;
                }
                return Err(Error::Fenced(
                    ctrl.fenced_reason()
                        .unwrap_or_else(|| "table lease superseded".into()),
                ));
            }
            ctrl.run_before_release().await;
            return Err(crate::pipeline::bootstrap_exit_error());
        }
    };
    let pgsnap_marks = if !opts.changelog && !ctxs.is_empty() && matches!(dest, Dest::Ch(_)) {
        crate::logbased::pgsnap::capture_bootstrap_markers(src_url, &snapshot, ctxs, lsn).await
    } else {
        HashMap::new()
    };
    if let Some(mut w) = ws_slot.lock().await.take() {
        w.stop_replication().await.ok();
    }

    // Finish (cluster large targets, write the watermark) — also job-bound on
    // BigQuery, so the same bounded fan-out.
    // Validate EVERY member's changelog DDL before rebuilding ANY of them. The
    // rebuild writes a state row, so a member whose expression is wrong used to
    // fail after its siblings had already committed theirs — a torn group the
    // next run refuses, contradicting the promise made above. Validation is a
    // parse against the real, just-loaded columns, so a typo or a column only
    // some members own is refused with nothing written.
    if opts.changelog {
        for c in ctxs.iter() {
            let (pb, ob) = ddl_for(opts, &c.table_arg, &c.qualified);
            if let Err(e) = dest.validate_changelog_ddl(&c.dest_table, pb, ob).await {
                if !matches!(&e, Error::Fenced(_)) && !ctrl.is_fenced() {
                    ctrl.run_before_release().await;
                }
                return Err(e);
            }
        }
    }

    if matches!(dest, Dest::Ice(_)) {
        if ctrl.is_fenced() {
            return Err(Error::Fenced(
                ctrl.fenced_reason()
                    .unwrap_or_else(|| "table lease superseded".into()),
            ));
        }
        if let Err(e) = verify_pg_slot_lsn_with_retry(
            slot,
            &consistent_point,
            VERIFY_SLOT_LSN_RETRY_DELAYS,
            || async {
                let observed: Option<String> = sqlx::query_scalar(VERIFY_SLOT_LSN_SQL)
                    .bind(slot)
                    .bind(&consistent_point)
                    .fetch_optional(src)
                    .await?;
                Ok(observed)
            },
        )
        .await
        {
            if !matches!(&e, Error::Fenced(_)) && !ctrl.is_fenced() {
                ctrl.run_before_release().await;
            }
            return Err(e);
        }
    }

    // Each finish is a unit of its own: its DDL and its watermark, fenced, and
    // the watermark written only by the unit's close. BigQuery's closes queue
    // on the tenure's commit gate (every one updates the run's fence row).
    // On `Dest::Ice`, only metadata-only finish commits fan out up to 8 tables;
    // data loading `concurrency` (`bootstrap_lanes()`) is unchanged.
    if matches!(dest, Dest::Ice(_)) {
        let finish_concurrency = crate::logbased::ice_recovery::ice_meta_concurrency(
            ctxs.iter().map(|c| c.dest_table.as_str()),
        );
        let gm_fin = group_markers.as_deref();
        use futures::stream::StreamExt as _;
        let fins_fut =
            futures::stream::iter(ctxs.iter().zip(&out).map(|(c, (rows, _))| {
                let extra = pgsnap_marks.get(&c.relid).cloned();
                async move {
                    if crate::shutdown::process_exit_requested() {
                        return Err(crate::pipeline::bootstrap_exit_error());
                    }
                    let _cat_guard = match gm_fin {
                        Some(gm) => gm.lock_catalog_commit(&c.dest_table).await,
                        None => None,
                    };
                    let (pb, ob) = ddl_for(opts, &c.table_arg, &c.qualified);
                    let mut h = tenure.open(&[c.dest_table.as_str()]).await?;
                    let m = dest
                        .bootstrap_finish(
                            &mut h.unit,
                            &c.dest_table,
                            &c.source_id,
                            &c.pk_cols,
                            lsn,
                            *rows,
                            opts.changelog,
                            pb,
                            ob,
                        )
                        .await?;
                    if let (Some(lease), Unit::Ice(iu)) = (ice_epoch, &mut h.unit) {
                        iu.set_epoch_lease(lease.clone());
                    }
                    if let (Some((group_sig, slot_name)), Unit::Ice(iu)) = (ice_pending, &mut h.unit) {
                        let marker = crate::sink::iceberg::BootstrapPendingMarker::new_pg(
                            group_sig,
                            lsn,
                            c.relid,
                            slot_name,
                        );
                        iu.stage_raw_prop(
                            &c.dest_table,
                            crate::sink::iceberg::bootstrap_pending_prop_for(&c.source_id),
                            marker.to_json(),
                        );
                    }
                    let mut marks = Vec::with_capacity(3);
                    marks.push(m);
                    if let Some(ex) = extra {
                        marks.extend(ex);
                    }
                    tenure.close(h, marks).await
                }
            }))
            .buffered(finish_concurrency)
            .collect();
        let fins: Vec<Result<()>> = crate::pipeline::await_with_shutdown_grace_reserved(
            fins_fut,
            crate::shutdown::PROCESS_EXIT_BUDGET,
            CLEAR_GROUP_EXIT_RESERVE,
        )
        .await
        .unwrap_or_else(|()| vec![Err(crate::pipeline::bootstrap_exit_error())]);
        if let Some(e) = pick_bootstrap_finish_error(fins, &ctrl) {
            if matches!(&e, Error::Fenced(_)) || crate::shutdown::process_exit_requested() {
                return Err(e);
            }
            let all_cleared = clear_group_with_shutdown_grace(
                tenure,
                ctxs.iter()
                    .map(|c| (c.dest_table.as_str(), c.source_id.as_str())),
            )
            .await;
            if !crate::shutdown::process_exit_requested() || all_cleared {
                ctrl.run_before_release().await;
            }
            return Err(e);
        }
    } else {
        finish_non_iceberg_members(
            ctxs.len(),
            concurrency,
            |idx| {
                let (c, (rows, _)) = (&ctxs[idx], &out[idx]);
                let extra = pgsnap_marks.get(&c.relid).cloned();
                async move {
                    let (pb, ob) = ddl_for(opts, &c.table_arg, &c.qualified);
                    let mut h = tenure.open(&[c.dest_table.as_str()]).await?;
                    let m = dest
                        .bootstrap_finish(
                            &mut h.unit,
                            &c.dest_table,
                            &c.source_id,
                            &c.pk_cols,
                            lsn,
                            *rows,
                            opts.changelog,
                            pb,
                            ob,
                        )
                        .await?;
                    let mut marks = Vec::with_capacity(3);
                    marks.push(m);
                    if let Some(ex) = extra {
                        marks.extend(ex);
                    }
                    tenure.close(h, marks).await
                }
            },
            |count| {
                clear_group_with_shutdown_grace(
                    tenure,
                    ctxs[..count]
                        .iter()
                        .map(|c| (c.dest_table.as_str(), c.source_id.as_str())),
                )
            },
            || async {
                let _ = ctrl.run_before_release().await;
            },
        )
        .await?;
    }
    Ok(out)
}

// ── every later run: ONE windowed drain, applies fan out per table ──────────

#[allow(clippy::too_many_arguments)]
async fn drain_group(
    src_url: &str,
    src: &PgPool,
    // Shared, not owned: the apply task runs off the drain's clock and opens
    // its units through a handle of its own, while the caller keeps one to
    // release the tenure when the drain is over.
    tenure: Arc<Tenure<Dest>>,
    slot: &str,
    publication: &str,
    ctxs: &[TableCtx],
    wm: u64,
    floors: Vec<u64>,
    changelog: bool,
    budget_denom: usize,
    text_only: bool,
    known_pg_slots: &[String],
) -> Result<Vec<(u64, usize)>> {
    // A SIGTERM from here on lands the window in flight instead of throwing it
    // away — see `crate::shutdown`. It is armed HERE and not at the entry point
    // on purpose: the sibling branch is `bootstrap_group`, a bulk load that
    // publishes at the swap, so a signal absorbed there would buy nothing and
    // cost the process its clean stop while the load ran on. Restored when this
    // returns.
    let _stop = crate::shutdown::Guard::install();

    // How much WAL is this slot holding on the SOURCE, and is that safe?
    //
    // A logical slot keeps every WAL segment its consumer has not confirmed.
    // That is the guarantee CDC is built on, and also the way apitap can hurt
    // a production database: if the schedule stops — paused DAG, disabled cron,
    // a table nobody drains any more — the slot keeps holding WAL until the
    // source's disk is full. Postgres will not choose your availability over
    // the slot's promise unless you tell it to (`max_slot_wal_keep_size`).
    //
    // So every run reports the number, and says something when it is large.
    // Refusing would be wrong: a big backlog is exactly when the drain MUST
    // run. Silence would also be wrong, which is what this used to be.
    slot_wal_report(src, slot).await;
    let tracked: Vec<String> = ctxs.iter().map(|c| c.qualified.clone()).collect();
    other_slots_report(src, slot, &tracked, known_pg_slots).await;

    // PG 13+ reports a slot's WAL retention state through `wal_status`; `lost`
    // means Postgres already removed the WAL the drain needed
    // (max_slot_wal_keep_size), so continuity is gone and the old signal was
    // the raw 55000 on START_REPLICATION (system review 2026-10-07, G0.6).
    // The probe tolerates pre-13 servers, which have no such column.
    let wal_status: Option<String> = sqlx::query_scalar(
        "SELECT CAST(wal_status AS TEXT) FROM pg_replication_slots WHERE slot_name = $1",
    )
    .bind(slot)
    .fetch_optional(src)
    .await
    .ok()
    .flatten();
    if let Some(s) = wal_status {
        if slot_status_lost(&s) {
            return Err(Error::Transfer(format!(
                "log_based: slot {slot} is LOST on the source — Postgres removed the WAL \
                 its drain had not confirmed (max_slot_wal_keep_size), so the changes \
                 since the watermark no longer exist. Drop the slot (a lost slot cannot \
                 stream), clear the group's state rows, and re-run: the next run \
                 re-bootstraps with a full load. Size max_slot_wal_keep_size and the \
                 drain schedule so the slot survives between runs."
            )));
        }
    }

    // Reconcile against the slot before doing anything.
    let slot_row: Option<(Option<String>, bool)> = sqlx::query_as(
        "SELECT confirmed_flush_lsn::text, active FROM pg_replication_slots \
         WHERE slot_name = $1",
    )
    .bind(slot)
    .fetch_optional(src)
    .await
    .map_err(db_err)?;
    let Some((confirmed, active)) = slot_row else {
        return Err(Error::Transfer(format!(
            "log_based: destination has a watermark but slot {slot} is GONE on \
             the source — WAL continuity is lost. Re-run after clearing the \
             state row (the next run re-bootstraps with a full load)"
        )));
    };
    if active {
        return Err(Error::Transfer(format!(
            "log_based: slot {slot} is already active — another drain is running"
        )));
    }
    let confirmed_lsn = if let Some(c) = confirmed {
        let c = lsn_from_string(&c)?;
        if wm < c {
            return Err(Error::Transfer(format!(
                "log_based: destination watermark {wm} is BEHIND the slot's \
                 confirmed LSN {c} — that WAL is gone; state was tampered with \
                 or restored from backup. Clear the state row to re-bootstrap"
            )));
        }
        Some(c)
    } else {
        None
    };

    let stop_line: (String,) = sqlx::query_as(&format!("SELECT {WAL_END}::text"))
        .fetch_one(src)
        .await
        .map_err(db_err)?;
    let stop_line = lsn_from_string(&stop_line.0)?;
    // Members at different heights (one committed a window a sibling did
    // not): this pass stops at the next member watermark above the minimum,
    // so no window straddles a member's watermark and every member either
    // applies a window whole or skips it whole (MASTER review M-55). The
    // members are level after it; the next run drains normally.
    let cap = member_cap(wm, &floors);
    let stop_line = cap.map_or(stop_line, |c| c.min(stop_line));

    if let Some(res) = crate::logbased::pgsnap::try_snapshot_delta_drain(
        src_url,
        src,
        &tenure,
        slot,
        publication,
        ctxs,
        wm,
        confirmed_lsn,
        stop_line,
        changelog,
        budget_denom,
        text_only,
        cap.is_some(),
    )
    .await?
    {
        return Ok(res);
    }

    if let Some(res) = crate::logbased::pgpeek::try_parallel_peek_drain(
        src_url,
        src,
        &tenure,
        slot,
        publication,
        ctxs,
        wm,
        confirmed_lsn,
        stop_line,
        &floors,
        changelog,
        budget_denom,
        text_only,
        cap.is_some(),
    )
    .await?
    {
        return Ok(res);
    }

    let mut key_cols = HashMap::new();
    let mut relids = HashMap::new();
    for c in ctxs {
        key_cols.insert(c.qualified.clone(), c.pk_cols.clone());
        relids.insert(c.qualified.clone(), (c.relid, c.dest_table.clone()));
    }

    // Two windows are resident under overlap (one applying, one draining) —
    // the budget halves so peak memory stays at the single-window ceiling.
    // The cap matters on BIG boxes too: overlap only pays while windows
    // rotate, so past ~24 MiB of buffered rows the marginal collapse-dedup
    // is worth less than hiding the apply under the next drain.
    // With `slots=N` this pipeline is one of N in the SAME process/cgroup, so
    // the per-window budget shards by N (floor 1 MiB) to keep the process's
    // recorded memory ceiling intact.
    let budget = (tenure.dest().cdc_window_bytes() / budget_denom.max(1)).max(1 << 20);
    let mut ws = connect_cdc_walsender(src_url).await?;
    // Binary pgoutput: the CH lane takes it by default (P4's RowBinary body
    // path, +15% measured); other lanes stay on text unless the env forces
    // it. The negotiation falls back to text on pre-14 servers either way.
    // The default only applies when every tracked column has a renderer
    // (M-7): one array/enum/domain column would fail every window.
    let want_binary = match crate::wire::walsender::pg_binary_setting() {
        Some(forced) => forced,
        None if text_only => false,
        None => {
            matches!(tenure.dest(), Dest::Ch(_) | Dest::Ice(_))
                && binary_renderable(src, ctxs).await
        }
    };
    ws.start_replication(slot, wm, publication, want_binary)
        .await?;
    // P4: the CH and Iceberg lanes consume send-format cells directly when
    // the session actually negotiated `binary 'true'`. Other lanes and
    // changelog bodies keep the text path (their renderers are text-native).
    let keep_binary =
        !changelog && matches!(tenure.dest(), Dest::Ch(_) | Dest::Ice(_)) && ws.stream_binary();

    // Overlapped windows (ape-dts's daemon trick, batch-shaped): the drain
    // loop keeps the walsender and decodes window N+1 WHILE a spawned apply
    // task lands window N. The slot is confirmed only after the apply task
    // reports a window fully committed (watch channel carries the last
    // committed end_lsn back) — never past unapplied WAL, exactly like the
    // serial loop, just off the clock.
    let want_pgsnap_refresh =
        !changelog && follow_secs().is_none() && matches!(tenure.dest(), Dest::Ch(_));
    let pre_drain_xid = if want_pgsnap_refresh {
        crate::logbased::pgsnap::capture_pre_drain_xid(src).await
    } else {
        None
    };

    let (win_tx, win_rx) = tokio::sync::mpsc::channel::<DrainOutcome>(window_depth());
    let (applied_tx, applied_rx) = tokio::sync::watch::channel::<u64>(wm);
    let (durable_tx, durable_rx) = tokio::sync::watch::channel::<u64>(wm);
    let durable_rx_end = durable_rx.clone();
    let members: Vec<crate::logbased::dest_bq::Member> = ctxs
        .iter()
        .map(|c| {
            (
                c.dest_table.clone(),
                c.qualified.clone(),
                c.source_id.clone(),
            )
        })
        .collect();
    let follow = follow_secs()
        .filter(|_| cap.is_none())
        .map(|s| std::time::Instant::now() + std::time::Duration::from_secs(s));
    let batch_ice = matches!(tenure.dest(), Dest::Ice(_)) && follow.is_none();
    if let Dest::Ice(ice) = tenure.dest() {
        ice.seed_durable_watermarks(
            ctxs.iter()
                .zip(floors.iter())
                .map(|(c, &f)| (c.dest_table.as_str(), c.source_id.as_str(), f)),
        );
        ice.set_batch_commits(batch_ice);
    }
    let apply = AbortOnDrop::spawn(apply_windows(
        tenure.clone(),
        Some(src.clone()),
        members,
        floors,
        win_rx,
        applied_tx,
        durable_tx,
        None,
    ));
    let changelog_dest = ChangelogDest::from_dest(tenure.dest(), changelog);
    let drained = run_overlapped(
        drain_loop(
            &mut ws,
            win_tx,
            applied_rx,
            durable_rx,
            wm,
            stop_line,
            &key_cols,
            relids,
            budget,
            changelog,
            follow,
            src,
            keep_binary,
            window_depth(),
            batch_ice,
            changelog_dest,
        ),
        apply,
    )
    .await;
    if let Dest::Ice(ice) = tenure.dest() {
        ice.set_batch_commits(false);
        if drained.is_err() {
            ice.abort_pending_commits().await;
        }
    }
    let final_wm = *durable_rx_end.borrow();
    if drained.is_ok() && final_wm > wm && matches!(tenure.dest(), Dest::Ice(_)) {
        // Batched / throttled Iceberg commits only advance `durable_tx` AFTER
        // `flush_pending_commits()` lands durably across every group member;
        // report the final confirmed LSN before stopping replication.
        let _ = ws.standby_status(final_wm, false).await;
    }
    ws.stop_replication().await.ok();
    let rows = drained?;
    if let Some((pre_xmin, pre_xmax)) = pre_drain_xid {
        if final_wm > wm && cap.is_none() {
            crate::logbased::pgsnap::refresh_markers_after_drain(
                src, &tenure, ctxs, pre_xmin, pre_xmax, final_wm,
            )
            .await;
        }
    }
    Ok(rows.into_iter().map(|r| (r, 1)).collect())
}

fn is_pg_pool_too_many_or_timeout(e: &sqlx::Error) -> bool {
    matches!(e, sqlx::Error::PoolTimedOut)
        || matches!(e, sqlx::Error::Database(d) if d.code().as_deref() == Some("53300"))
}

fn cdc_control_pool_options(acquire_timeout_secs: Option<u64>) -> PgPoolOptions {
    let mut opts = PgPoolOptions::new().max_connections(2);
    if let Some(secs) = acquire_timeout_secs {
        opts = opts.acquire_timeout(std::time::Duration::from_secs(secs));
    }
    // Every control statement on this pool gives up behind a lock after
    // 30 s. The startup's publication check (pg_publication_tables opens
    // the table) queued forever behind an ACCESS EXCLUSIVE lock (a VACUUM
    // FULL, an ALTER), and so did the TOAST refetch (P2, T19).
    opts.after_connect(|conn, _meta| {
        Box::pin(async move {
            sqlx::Executor::execute(&mut *conn, "SET lock_timeout = '30s'").await?;
            // The TOAST refetch reads bytea as text (D33), and every
            // text value as the walsender renders it (p22).
            sqlx::Executor::execute(
                conn,
                "SET bytea_output = 'hex'; SET intervalstyle = 'postgres'; SET datestyle = 'ISO'; SET extra_float_digits = 3",
            )
            .await?;
            Ok(())
        })
    })
}

/// Connect the CDC control pool. When this process holds idle SQL Studio
/// connections for `src_url`, cap the initial attempt at 5 s; on `53300` /
/// `PoolTimedOut`, evict idle Studio sockets for `src_url` and retry once
/// with the full 30 s timeout (B268).
async fn connect_cdc_control_pool(src_url: &str, src_pool_url: &str) -> Result<PgPool> {
    let had_idle = crate::source::postgres::PgSource::has_idle_for_url(src_url);
    let first = cdc_control_pool_options(had_idle.then_some(5))
        .connect(src_pool_url)
        .await;
    match first {
        Ok(p) => Ok(p),
        Err(e) if is_pg_pool_too_many_or_timeout(&e) => {
            let evicted = crate::source::postgres::PgSource::evict_idle_for_url(src_url).await;
            if evicted > 0 || had_idle {
                let confirmed_53300 = match src_pool_url.parse::<sqlx::postgres::PgConnectOptions>() {
                    Ok(opts) => crate::source::postgres::confirm_pg_53300_for_wait(&e, &opts).await,
                    Err(_) => matches!(e, sqlx::Error::Database(ref d) if d.code().as_deref() == Some("53300")),
                };
                let _wait_guard = confirmed_53300.then(|| {
                    crate::progress::WaitReasonGuard::enter(crate::source::postgres::PG_CONN_WAIT_REASON)
                });
                cdc_control_pool_options(None)
                    .connect(src_pool_url)
                    .await
                    .map_err(|e2| {
                        let hint =
                            crate::dialect::postgres::tls_hint_for(src_url).unwrap_or_default();
                        Error::Transfer(format!("log_based: source connect: {e2}{hint}"))
                    })
            } else {
                let hint = crate::dialect::postgres::tls_hint_for(src_url).unwrap_or_default();
                Err(Error::Transfer(format!(
                    "log_based: source connect: {e}{hint}"
                )))
            }
        }
        Err(e) => {
            let hint = crate::dialect::postgres::tls_hint_for(src_url).unwrap_or_default();
            Err(Error::Transfer(format!(
                "log_based: source connect: {e}{hint}"
            )))
        }
    }
}

/// Connect the CDC walsender. On PostgreSQL `53300` (`too many connections`),
/// evict this process's own idle SQL Studio sockets for `src_url` and retry
/// once immediately (B268).
async fn connect_cdc_walsender(src_url: &str) -> Result<Walsender> {
    match Walsender::connect(src_url).await {
        Ok(ws) => Ok(ws),
        Err(e) if e.to_string().contains("walsender: server error 53300:") => {
            if crate::source::postgres::PgSource::evict_idle_for_url(src_url).await > 0 {
                Walsender::connect(src_url).await
            } else {
                Err(e)
            }
        }
        Err(e) => Err(e),
    }
}

/// A spawned task that cannot outlive its owner: dropped before it was
/// joined — the owner's future cancelled, or a panic unwinding past it — it
/// is aborted. A detached apply task is exactly what let 0.56.0 commit windows
/// after its run had raised and released the table.
struct AbortOnDrop<T>(Option<tokio::task::JoinHandle<T>>);

impl<T: Send + 'static> AbortOnDrop<T> {
    fn spawn<F: std::future::Future<Output = T> + Send + 'static>(f: F) -> Self {
        AbortOnDrop(Some(tokio::spawn(f)))
    }

    /// Wait for the task. The handle stays inside until it finishes, so a
    /// join that is itself cancelled still aborts the task on drop.
    async fn join(mut self) -> std::result::Result<T, tokio::task::JoinError> {
        self.0.as_mut().expect("joined once").await
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            h.abort(); // a finished task: a no-op
        }
    }
}

/// Run a drain loop beside the apply task it feeds, and JOIN that task on
/// every path before returning — the drain's own error included.
///
/// `drain` owns the window sender, so its end (whatever the outcome) closes
/// the channel, and the apply task lands what it already has and returns.
/// Only then does this return, so whatever releases the table afterwards
/// (`Tenure::release`, which also waits for every open unit) comes after the
/// last write. 0.56.0 had a `?` between spawn and join: a failed standby
/// status returned past the join, the run released its lock and raised, and
/// the apply task went on committing windows beside the next owner.
async fn run_overlapped<D>(drain: D, apply: AbortOnDrop<Result<Vec<u64>>>) -> Result<Vec<u64>>
where
    D: std::future::Future<Output = Result<()>>,
{
    let drained = drain.await;
    let joined = apply.join().await;
    drained?;
    match joined {
        Ok(r) => r,
        Err(j) => Err(Error::Transfer(format!(
            "log_based: apply task panicked: {j}"
        ))),
    }
}

/// The drain side: decode windows off the walsender and hand each to the
/// apply task, confirming a window to the slot only once the apply reported
/// it committed. Owns `win_tx`: returning — Ok or Err — closes the channel.
#[allow(clippy::too_many_arguments)]
async fn drain_loop(
    ws: &mut Walsender,
    win_tx: tokio::sync::mpsc::Sender<DrainOutcome>,
    mut applied_rx: tokio::sync::watch::Receiver<u64>,
    durable_rx: tokio::sync::watch::Receiver<u64>,
    wm: u64,
    stop_line: u64,
    key_cols: &HashMap<String, Vec<String>>,
    relids: HashMap<String, (u32, String)>,
    budget: usize,
    changelog: bool,
    follow: Option<std::time::Instant>,
    src: &sqlx::PgPool,
    keep_binary: bool,
    depth: usize,
    batch_ice: bool,
    changelog_dest: ChangelogDest,
) -> Result<()> {
    let mut stop_line = stop_line;
    let dbg = std::env::var("APITAP_DEBUG").is_ok();
    let mut sess = DrainSession::expecting(relids);
    sess.changelog_dest = changelog_dest;
    let mut cur = wm;
    let mut cur_ver = wm;
    let mut windows = 0u32;
    // The windows sent to the applier and not yet confirmed, oldest first;
    // `depth` bounds them so the drain runs ahead of the applies instead of
    // stalling on their round trips (design §14.18).
    let mut pending: std::collections::VecDeque<u64> = std::collections::VecDeque::new();
    'windows: loop {
        // A SIGTERM must end a follow loop NOW, not at the follow deadline —
        // the SIGKILL a few seconds behind it would otherwise land mid-apply
        // (MASTER M-58).
        if crate::shutdown::requested() {
            break;
        }
        if let Some(deadline) = follow {
            if std::time::Instant::now() >= deadline {
                break;
            }
        }
        let t_drain = std::time::Instant::now();
        let follow_ctx = follow.map(|d| (src, FOLLOW_FLOOR, d));
        let outcome = drain(
            ws,
            &mut sess,
            cur,
            stop_line,
            key_cols,
            window_max_secs(),
            budget,
            &durable_rx,
            changelog,
            follow_ctx,
            keep_binary,
        )
        .await?;
        windows += 1;
        if dbg {
            eprintln!(
                "[log_based] window={windows} tables={} drain={:.1}s events={} \
                 budget_hit={}",
                outcome.tables(),
                t_drain.elapsed().as_secs_f64(),
                outcome.events(),
                outcome.hit_budget,
            );
        }
        let end = outcome.id.end();
        let ver = outcome.id.ver();
        let hit = outcome.hit_budget;
        // A window is sent when it moves the destination, which is `end` for
        // every window but a spilled transaction's chunk: that one holds the
        // watermark (`end` == `cur`) while its rows move on (`ver`), and was
        // dropped here when only `end` was compared.
        if ver > cur_ver && send_window(ws, &win_tx, &durable_rx, outcome).await.is_err() {
            // Apply task died — its JoinHandle carries the real error.
            break;
        }
        cur_ver = cur_ver.max(ver);
        if end > cur {
            if !batch_ice {
                // Batched Iceberg commits intentionally withhold `applied_tx`
                // until `win_tx` drops and `flush_pending_commits()` lands;
                // waiting on `applied_rx` here would deadlock, and `drain_group`
                // sends `standby_status(final_wm)` right after `apply.join()`.
                pending.push_back(end);
            }
            cur = end;
        }
        // Confirm the OLDEST windows once applied, keeping at most `depth`
        // unconfirmed: resident windows are bounded and the slot's confirmed
        // LSN stays strictly behind commits.
        while pending.len() > depth {
            let p = pending.pop_front().expect("depth >= 1 keeps one");
            if wait_for_apply(ws, &mut applied_rx, &durable_rx, p).await.is_err() {
                break 'windows;
            }
            ws.standby_status(p.min(*durable_rx.borrow()), false).await?;
        }
        if !hit {
            let Some(deadline) = follow else { break };
            // Follow mode: same session, rolling stop line. Ask the source
            // where its WAL ends now and drain the delta; a quiet source
            // parks briefly instead of spinning.
            if crate::shutdown::requested() || std::time::Instant::now() >= deadline {
                break;
            }
            let now = wal_end_now(src).await?;
            let now = lsn_from_string(&now)?;
            if now > stop_line {
                stop_line = now;
            } else {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            }
            continue;
        }
    }
    // Wait for the final in-flight window, then confirm it. A caught-up drain
    // reports its end_lsn AT the caught-up point, so that window already
    // carried it to the destination; nothing extra to send — see the note in
    // `drain`, and the seven gate legs that went red when this was a bare
    // confirmation.
    while let Some(p) = pending.pop_front() {
        if wait_for_apply(ws, &mut applied_rx, &durable_rx, p).await.is_ok() {
            ws.standby_status(p.min(*durable_rx.borrow()), false).await?;
        }
    }
    Ok(())
}

/// Hand a sealed window to the apply task while keeping the Postgres walsender
/// fed every <=10s if the bounded channel is full (apply slower than drain).
/// Without this, a slow apply or back-to-back spilled replay chunk could block
/// `win_tx.send` longer than `wal_sender_timeout` (60s default) and get the
/// replication connection killed mid-stream.
async fn send_window(
    ws: &mut crate::wire::walsender::Walsender,
    win_tx: &tokio::sync::mpsc::Sender<DrainOutcome>,
    durable_rx: &tokio::sync::watch::Receiver<u64>,
    outcome: DrainOutcome,
) -> std::result::Result<(), ()> {
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tick.tick().await;
    loop {
        tokio::select! {
            permit = win_tx.reserve() => {
                let permit = permit.map_err(|_| ())?;
                permit.send(outcome);
                return Ok(());
            }
            _ = tick.tick() => {
                let _ = ws.standby_status(*durable_rx.borrow(), false).await;
            }
        }
    }
}

/// Wait for the apply task to land `p`, keeping the replication connection
/// fed: a bare watch wait sent nothing, so an apply longer than the server's
/// `wal_sender_timeout` (60 s default) got the walsender killed mid-run — in
/// every run whose apply outlasted its drain (system review 2026-10-07,
/// G0.4). While waiting, a standby status with the LATEST DURABLY APPLIED lsn
/// goes out every ≤10 s. A failed keepalive write is not a run error: the apply
/// still owns the result, and a dead socket is reported by the next window.
/// `Err` means the watch closed — the apply task died.
async fn wait_for_apply(
    ws: &mut crate::wire::walsender::Walsender,
    applied_rx: &mut tokio::sync::watch::Receiver<u64>,
    durable_rx: &tokio::sync::watch::Receiver<u64>,
    p: u64,
) -> std::result::Result<(), ()> {
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The first tick fires immediately — skip it so a short wait sends
    // nothing extra.
    tick.tick().await;
    let mut rx = applied_rx.clone();
    loop {
        tokio::select! {
            r = rx.wait_for(|&a| a >= p) => {
                return r.map(|_| ()).map_err(|_| ());
            }
            _ = tick.tick() => {
                let _ = ws.standby_status(*durable_rx.borrow(), false).await;
            }
        }
    }
}

/// The apply side: every window lands in units the tenure opens, so an
/// evicted or winding-down run writes nothing more, and `Tenure::release`
/// cannot pass a unit still open here.
/// Close one window's member results in ONE unit at the members' minimum pin
/// deadline and write their marks — the group-close shape, reused by the
/// parallel insert-only path so the state advances on the contiguous prefix
/// (design §14.21 item 1).
#[allow(clippy::too_many_arguments)]
async fn close_prefix_window(
    t: &Tenure<Dest>,
    dest: &Dest,
    members: &[crate::logbased::dest_bq::Member],
    per: Vec<(u64, Vec<Watermark>, u64)>,
    rows_per: &mut [u64],
    applied_tx: &tokio::sync::watch::Sender<u64>,
    durable_tx: &tokio::sync::watch::Sender<u64>,
    end: u64,
) -> Result<()> {
    // Members that skipped the window (already past it) carry no marks.
    let marked: Vec<usize> = (0..per.len()).filter(|&i| !per[i].1.is_empty()).collect();
    if !marked.is_empty() {
        let e0 = marked.iter().map(|&i| per[i].2).min().unwrap_or(0);
        let tables: Vec<&str> = marked.iter().map(|&i| members[i].0.as_str()).collect();
        let marks: Vec<Watermark> = marked
            .iter()
            .flat_map(|&i| per[i].1.iter().cloned())
            .collect();
        let h = t.open_at(&tables, Some(e0)).await?;
        t.close(h, marks).await?;
    }
    for (dt, _, sid) in members {
        dest.settle(dt, sid, true);
    }
    for (i, (n, _, _)) in per.into_iter().enumerate() {
        rows_per[i] += n;
    }
    let _ = durable_tx.send(end);
    let _ = applied_tx.send(end);
    Ok(())
}

/// RAII tracker that subtracts a sealed window's estimated resident bytes from
/// `inflight_apply_bytes` and wakes the drain task once the window has been
/// applied and dropped.
struct InflightApplyGuard {
    counter: Arc<std::sync::atomic::AtomicUsize>,
    notify: Arc<tokio::sync::Notify>,
    bytes: usize,
}

impl Drop for InflightApplyGuard {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(self.bytes, std::sync::atomic::Ordering::AcqRel);
        self.notify.notify_waiters();
    }
}

#[allow(clippy::too_many_arguments)]
async fn apply_windows(
    tenure: Arc<Tenure<Dest>>,
    src: Option<PgPool>,
    members: Vec<crate::logbased::dest_bq::Member>,
    // Each member's own stored watermark at drain start, aligned with
    // `members`. The group drains from their MINIMUM, so a member already
    // past a window must not apply it again (MASTER review M-55): its
    // re-keys would hit duplicate keys and wedge the group.
    floors: Vec<u64>,
    mut win_rx: tokio::sync::mpsc::Receiver<DrainOutcome>,
    applied_tx: tokio::sync::watch::Sender<u64>,
    durable_tx: tokio::sync::watch::Sender<u64>,
    inflight_track: Option<(
        Arc<std::sync::atomic::AtomicUsize>,
        Arc<tokio::sync::Notify>,
    )>,
) -> Result<Vec<u64>> {
    let t = &*tenure;
    let dest = t.dest();
    let mut rows_per = vec![0u64; members.len()];
    // The Postgres lane never reported progress: only the MySQL lane called
    // `add_rows` (system review 2026-10-07, G0.9), so an operator watching a
    // pg drain saw a frozen counter and could not tell stuck from slow.
    let mut warned_parallel = false;
    let mut reported_rows = 0u64;
    let make_guard = |o: &DrainOutcome| {
        inflight_track
            .as_ref()
            .map(|(counter, notify)| InflightApplyGuard {
                counter: counter.clone(),
                notify: notify.clone(),
                bytes: o.ram_bytes_est(),
            })
    };
    let mut last_end = 0u64;
    while let Some(o) = win_rx.recv().await {
        last_end = o.id.end();
        let guard = make_guard(&o);
        let t_apply = std::time::Instant::now();
        let lanes = dest.apply_lanes();
        // `APITAP_PARALLEL_APPLY=1` is only sound on a PROVEN insert-only
        // destination: on the general path two windows' DELETE+INSERT sets
        // are not commutative and the shared key table is truncated per
        // window (review 2026-10-14 P0-7). The probe memoizes per table, so
        // after the first window this is a map hit.
        let parallel_ok = match dest {
            Dest::Ch(ch) => {
                if parallel_apply() && o.bodies.parallel_safe() {
                    let mut ok = true;
                    for (dt, _, _) in &members {
                        if !ch.store().insert_only(dt).await {
                            ok = false;
                            break;
                        }
                    }
                    ok
                } else {
                    false
                }
            }
            _ => false,
        };
        // "Say so loudly" (round 2): the flag is not silently inert.
        if parallel_apply() && !parallel_ok {
            // Once per RUN: a process-global flag told only the first run of
            // a long-lived process (P2).
            if !std::mem::replace(&mut warned_parallel, true) {
                eprintln!(
                    "[log_based] APITAP_PARALLEL_APPLY ignored: the destination is \
                     not proven insert-only, or this window carries residue/truncate; \
                     applying serially"
                );
            }
        }
        if let Dest::Bq(_) = dest {
            // BigQuery: stage every table concurrently (one load job each),
            // then commit the whole group's MERGEs + watermarks in as few
            // script jobs as possible — one unit over the group. Every member
            // learns how its unit ended (`Dest::settle`), on every path.
            let tables: Vec<&str> = members.iter().map(|m| m.0.as_str()).collect();
            let r = async {
                let mut h = t.open(&tables).await?;
                let Unit::Bq(u) = &mut h.unit else {
                    return Err(mismatch());
                };
                let applied = dest.apply_group(u, &members, &o, lanes).await?;
                let (rows, mut marks): (Vec<u64>, Vec<Watermark>) = applied.into_iter().unzip();
                for (i, (dt, q, sid)) in members.iter().enumerate() {
                    if o.id.ver() > floors[i] {
                        if let Some(val) = o.mysql_col_updates.get(q) {
                            marks.push(Watermark::SetText {
                                table: dt.clone(),
                                source_id: mysource::mysql_cols_source_id(sid),
                                value: val.clone(),
                            });
                        }
                    }
                }
                t.close(h, marks).await?;
                Ok(rows)
            }
            .await;
            for (dt, _, sid) in &members {
                dest.settle(dt, sid, r.is_ok());
            }
            for (i, n) in r?.into_iter().enumerate() {
                rows_per[i] += n;
            }
        } else if matches!(dest, Dest::Ch(_)) && members.len() > 1 {
            // A ClickHouse window's watermarks are ONE statement, and it is
            // carried by a unit opened at the MINIMUM of the members' pin
            // deadlines (`open_at`): `repin`'s continuity check runs against
            // that minimum, so a member whose deadline passed un-renewed
            // refuses the whole close and the window replays — never a fresh
            // group pin blessing data a mutation may have skipped. The
            // members' applies still overlap in lanes; only the per-member
            // `_apitap_state` round trips are gone.
            let (sref, oref, mref, fref) = (src.as_ref(), &o, &members, &floors);
            let fs: Vec<_> = (0..mref.len())
                .map(|i| async move {
                    let (dt, q, sid) = &mref[i];
                    let (n, m, e0) =
                        apply_member_pending(t, dt, q, sid, oref, sref, fref[i]).await?;
                    Ok::<_, Error>((i, n, m, e0))
                })
                .collect();
            let (mut done, err) = if lanes > 1 {
                settle_partial(lanes, fs).await
            } else {
                let mut done = Vec::with_capacity(fs.len());
                let mut err = None;
                for f in fs {
                    match f.await {
                        Ok(v) => done.push(v),
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                }
                (done, err)
            };
            done.sort_by_key(|(i, _, _, _)| *i);
            let done_idx: Vec<usize> = done.iter().map(|(i, _, _, _)| *i).collect();
            // Close what DID apply even when a sibling failed, in ONE unit
            // opened at the members' MINIMUM deadline: `open_at` carries the
            // minimum back into the pin's continuity check, so a member whose
            // deadline passed un-renewed refuses the whole close and the
            // window replays — never a fresh group pin blessing skipped parts.
            // A member that skipped the window (already past it) has no mark.
            let marked: Vec<_> = done.iter().filter(|(_, _, m, _)| !m.is_empty()).collect();
            let closed: Result<()> = if marked.is_empty() {
                Ok(())
            } else {
                let e0 = marked.iter().map(|(_, _, _, e)| *e).min().unwrap_or(0);
                let tables: Vec<&str> = marked
                    .iter()
                    .map(|(i, _, _, _)| members[*i].0.as_str())
                    .collect();
                let marks: Vec<Watermark> = marked
                    .iter()
                    .flat_map(|(_, _, ms, _)| ms.iter().cloned())
                    .collect();
                async {
                    let h = t.open_at(&tables, Some(e0)).await?;
                    t.close(h, marks).await
                }
                .await
            };
            let closed_ok = closed.is_ok();
            for (dt, _, sid) in &members {
                let member_ok = closed_ok && done_idx.iter().any(|i| &members[*i].0 == dt);
                dest.settle(dt, sid, member_ok);
            }
            if let Some(e) = err {
                // The sibling's failure is the window's verdict; a close that
                // also failed only means the others replay.
                return Err(e);
            }
            closed?;
            for (i, n, _, _) in done {
                rows_per[i] += n;
            }
        } else if parallel_ok {
            // Parallel insert-only apply (design §14.21 item 1): versioned
            // append-only windows may land out of order, so up to `depth`
            // applies run concurrently and the state advances only on the
            // contiguous prefix (insert-only replay is idempotent by version,
            // so a lagging watermark is safe).
            use futures::stream::StreamExt as _;
            // One builder for the per-window future: two inline `async`
            // blocks are two anonymous types and FuturesUnordered refuses
            // them — and the seed window must run the SAME path as its
            // followers (review P0-7).
            async fn apply_window(
                t: &Tenure<Dest>,
                src: Option<&PgPool>,
                members: &[crate::logbased::dest_bq::Member],
                floors: &[u64],
                o: DrainOutcome,
                _guard: Option<InflightApplyGuard>,
                id: u64,
            ) -> Result<(u64, Vec<(u64, Vec<Watermark>, u64)>, u64)> {
                let mut per = Vec::with_capacity(members.len());
                let end = o.id.end();
                for (i, (dt, q, sid)) in members.iter().enumerate() {
                    per.push(apply_member_pending(t, dt, q, sid, &o, src, floors[i]).await?);
                }
                drop(o);
                Ok((id, per, end))
            }
            let depth = window_depth().max(2);
            let mut seq = 0u64;
            let mut expected = 0u64;
            let mut done: std::collections::BTreeMap<
                u64,
                (Vec<(u64, Vec<Watermark>, u64)>, u64),
            > = std::collections::BTreeMap::new();
            let mut inflight = futures::stream::FuturesUnordered::new();
            // The window this arm was entered with goes in FIRST: the old
            // loop started its own `win_rx.recv()` and never applied it, so
            // window 1 was lost while the watermarks advanced past it
            // (review P0-7, W1).
            let mut seed = Some((o, guard));
            // Only the ENTRY window was checked before this arm; every later
            // one is checked here (MASTER review M-9). A window carrying
            // residue (TOAST-masked rows, rekeys) or a TRUNCATE is a
            // barrier: everything in flight lands and closes first, then it
            // applies ALONE, then concurrency resumes — otherwise a masked
            // readback races its sibling's insert, or pre-truncate rows of a
            // slower window survive the truncate.
            let mut barrier = false;
            macro_rules! settle {
                ($res:expr) => {{
                    let (id, per, end) = $res?;
                    done.insert(id, (per, end));
                    while let Some((per, end)) = done.remove(&expected) {
                        close_prefix_window(
                            t,
                            dest,
                            &members,
                            per,
                            &mut rows_per,
                            &applied_tx,
                            &durable_tx,
                            end,
                        )
                        .await?;
                        expected += 1;
                    }
                    // Per settled window, not once after the arm: the row
                    // counter sat frozen for a whole parallel follow (P2).
                    let total: u64 = rows_per.iter().sum();
                    crate::progress::add_rows(total - reported_rows);
                    reported_rows = total;
                }};
            }
            loop {
                if let Some((o, g)) = seed.take() {
                    let id = seq;
                    seq += 1;
                    inflight.push(apply_window(t, src.as_ref(), &members, &floors, o, g, id));
                }
                tokio::select! {
                    win = win_rx.recv(), if inflight.len() < depth && !barrier => {
                        let Some(o) = win else { break };
                        let g = make_guard(&o);
                        if !o.bodies.parallel_safe() {
                            while let Some(res) = inflight.next().await {
                                settle!(res);
                            }
                            barrier = true;
                        }
                        let id = seq;
                        seq += 1;
                        inflight.push(apply_window(t, src.as_ref(), &members, &floors, o, g, id));
                    }
                    Some(res) = inflight.next(), if !inflight.is_empty() => {
                        settle!(res);
                        if inflight.is_empty() {
                            barrier = false;
                        }
                    }
                }
            }
            while let Some(res) = inflight.next().await {
                settle!(res);
            }
            // Every window this arm could see was consumed and closed above;
            // the shared tail would also resend the ENTRY window's end after
            // later ones (a backwards watch value). Replicate its progress
            // contract here or the row counter freezes (round 2).
            let total: u64 = rows_per.iter().sum();
            crate::progress::add_rows(total - reported_rows);
            reported_rows = total;
            continue;
        } else if lanes > 1 && members.len() > 1 {
            // A BOUNDED pool of per-table units: `lanes` in flight, the rest
            // queued, each completion pulling the next. Unbounded would melt a
            // 100-table group against the destination's limits and make every
            // transaction contend on the shared state rows. Indices, not
            // references: a closure taking `&(..)` and returning an async
            // block trips higher-ranked lifetime inference ("FnOnce is not
            // general enough").
            let (sref, oref, mref, fref) = (src.as_ref(), &o, &members, &floors);
            let fs: Vec<_> = (0..mref.len())
                .map(|i| async move {
                    let (dt, q, sid) = &mref[i];
                    let n = apply_member(t, dt, q, sid, oref, sref, fref[i]).await?;
                    Ok::<_, Error>((i, n))
                })
                .collect();
            for (i, n) in settle_all(lanes, fs).await? {
                rows_per[i] += n;
            }
        } else {
            for (i, (dt, q, sid)) in members.iter().enumerate() {
                rows_per[i] += apply_member(t, dt, q, sid, &o, src.as_ref(), floors[i]).await?;
            }
        }
        if std::env::var("APITAP_DEBUG").is_ok() {
            eprintln!(
                "[log_based] applied lsn={} events={} in {:.1}s",
                o.id.end(),
                o.events(),
                t_apply.elapsed().as_secs_f64(),
            );
        }
        // Only advance the PG slot's `durable_tx` once EVERY member table in the
        // group has durably persisted that LSN. In follow mode (`!batch_commits`),
        // `applied_tx` still advances so `wait_for_apply` never blocks on an idle
        // sibling throttled by `IDLE_STAMP_EVERY`, while `durable_tx` clamps
        // `standby_status` to the minimum durable member watermark.
        match dest {
            Dest::Ice(ice) => {
                let _ = durable_tx.send(ice.clamp_slot_lsn(o.id.end()));
                if !ice.is_batch_commits() || !ice.has_pending_commits().await {
                    let _ = applied_tx.send(o.id.end());
                }
            }
            _ => {
                let _ = durable_tx.send(o.id.end());
                let _ = applied_tx.send(o.id.end());
            }
        }
        drop(o);
        drop(guard);
        if lanes > 1 && members.len() > 1 {
            crate::trim_heap();
        }
        let total: u64 = rows_per.iter().sum();
        crate::progress::add_rows(total - reported_rows);
        reported_rows = total;
    }
    if let Dest::Ice(ice) = dest {
        ice.flush_pending_commits().await?;
        if last_end > 0 {
            let _ = durable_tx.send(ice.clamp_slot_lsn(last_end));
            let _ = applied_tx.send(last_end);
        }
    }
    Ok(rows_per)
}

/// Drive a bounded pool of per-member futures to completion, then report the
/// first error in completion order.
///
/// Unlike `try_collect`, an error does NOT cancel the siblings already in
/// flight: each member's unit settles on its own path (a committed unit's
/// watermark stands; a dropped pg/my transaction rolls back; ClickHouse
/// statements already ran and the window replays), which is the
/// partial-landing shape the recovery model documents and `e2e_toast_rekey`
/// pins — a group's first member closing while a later one fails. Cancelling
/// the sibling also wasted its work and made that shape unreproducible.
async fn settle_all<F, T>(lanes: usize, fs: Vec<F>) -> Result<Vec<T>>
where
    F: std::future::Future<Output = Result<T>>,
{
    use futures::stream::StreamExt as _;
    let done: Vec<Result<T>> = futures::stream::iter(fs)
        .buffer_unordered(lanes)
        .collect()
        .await;
    done.into_iter().collect()
}

/// Like [`settle_all`], but every result survives: the values that completed
/// AND the first error seen. The ClickHouse group needs both — a sibling's
/// failure must not drop the member units whose applies already landed, and
/// their continuity checks still have to run before their marks are written.
async fn settle_partial<F, T>(lanes: usize, fs: Vec<F>) -> (Vec<T>, Option<Error>)
where
    F: std::future::Future<Output = Result<T>>,
{
    use futures::stream::StreamExt as _;
    let done: Vec<Result<T>> = futures::stream::iter(fs)
        .buffer_unordered(lanes)
        .collect()
        .await;
    let mut ok = Vec::with_capacity(done.len());
    let mut err = None;
    for r in done {
        match r {
            Ok(v) => ok.push(v),
            Err(e) => {
                if err.is_none() {
                    err = Some(e);
                }
            }
        }
    }
    (ok, err)
}

/// One member's window in a unit of its own: open, apply, close — and then
/// tell the destination whether that unit committed (`Dest::settle`), on
/// every path, so a changelog's replay memo never holds a marker whose unit
/// failed.
pub(super) async fn apply_member(
    t: &Tenure<Dest>,
    dest_table: &str,
    qualified: &str,
    source_id: &str,
    o: &DrainOutcome,
    src: Option<&PgPool>,
    floor: u64,
) -> Result<u64> {
    if o.id.ver() <= floor {
        return Ok(0);
    }
    let dest = t.dest();
    let r = async {
        let mut h = t.open(&[dest_table]).await?;
        let (n, m) = dest
            .apply(&mut h.unit, dest_table, qualified, source_id, o, src)
            .await?;
        let mut marks = vec![m];
        if let Some(val) = o.mysql_col_updates.get(qualified) {
            marks.push(Watermark::SetText {
                table: dest_table.to_string(),
                source_id: mysource::mysql_cols_source_id(source_id),
                value: val.clone(),
            });
        }
        t.close(h, marks).await?;
        Ok(n)
    }
    .await;
    dest.settle(dest_table, source_id, r.is_ok());
    r
}

/// One member's window applied in a unit of its own, closed with NO mark: the
/// caller batches every member's mark into one group close. The unit's pin
/// deadline rides back with the mark, so the group close can open its ONE
/// unit at the members' minimum deadline — the per-member continuity proof,
/// kept while the statement count drops.
async fn apply_member_pending(
    t: &Tenure<Dest>,
    dest_table: &str,
    qualified: &str,
    source_id: &str,
    o: &DrainOutcome,
    src: Option<&PgPool>,
    floor: u64,
) -> Result<(u64, Vec<Watermark>, u64)> {
    // Already past this window (M-55): nothing applied, no mark — its stored
    // watermark stays where it is rather than moving back to this window's.
    if o.id.ver() <= floor {
        return Ok((0, Vec::new(), u64::MAX));
    }
    let mut h = t.open(&[dest_table]).await?;
    let (n, m) = t
        .dest()
        .apply(&mut h.unit, dest_table, qualified, source_id, o, src)
        .await?;
    let e0 = match &h.unit {
        Unit::Ch(u) => u.pin_deadline(),
        _ => 0,
    };
    t.close(h, Vec::new()).await?;
    let mut marks = vec![m];
    if let Some(val) = o.mysql_col_updates.get(qualified) {
        marks.push(Watermark::SetText {
            table: dest_table.to_string(),
            source_id: mysource::mysql_cols_source_id(source_id),
            value: val.clone(),
        });
    }
    Ok((n, marks, e0))
}

// ── helpers ─────────────────────────────────────────────────────────────────

/// Where the source's WAL ends, in SQL. `pg_current_wal_lsn()` errors on a
/// hot standby ("recovery is in progress"), and Postgres 16 decodes logically
/// from one; there the replayed end is the end (P2).
/// The database a mysql:// URL names: its path, as parse_my_url reads it.
/// It was the text after the URL's LAST '/', so a query value holding a path
/// (`?ssl-ca=/etc/ssl/ca.pem`) made the default database "ca.pem" and every
/// unqualified table "ca.pem.t ... not found".
fn url_database(src_url: &str) -> String {
    reqwest::Url::parse(src_url)
        .map(|u| u.path().trim_matches('/').to_string())
        .unwrap_or_default()
}

/// The source's WAL end now, for the follow loops. Bounded: a server that
/// accepted the query and then stalled parked the follow forever, with no
/// slot confirmations sent meanwhile (P2, T19).
pub(crate) async fn wal_end_now(src: &sqlx::PgPool) -> Result<String> {
    let q = format!("SELECT {WAL_END}::text");
    match tokio::time::timeout(
        std::time::Duration::from_secs(60),
        sqlx::query_as::<_, (String,)>(&q).fetch_one(src),
    )
    .await
    {
        Ok(Ok((s,))) => Ok(s),
        Ok(Err(e)) => Err(Error::Transfer(format!("log_based: follow lsn read: {e}"))),
        Err(_) => Err(Error::Transfer(
            "log_based: follow lsn read: no answer in 60 s".into(),
        )),
    }
}

pub(crate) const WAL_END: &str =
    "(CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END)";

fn scheme(url: &str) -> &str {
    url.split("://").next().unwrap_or("")
}

fn hex_prefix(s: &str, n: usize) -> String {
    hex::encode(Md5::digest(s))[..n].to_string()
}

fn db_err(e: sqlx::Error) -> Error {
    Error::Transfer(format!("log_based: {e}"))
}

pub(crate) async fn resolve_table(src: &PgPool, table: &str) -> Result<(String, String, bool)> {
    // Quoted part by part — the spelling the bootstrap's bulk read uses
    // (`quote_ident_path`). Raw, `public.MyTable` case-folded to
    // `public.mytable`: the drain tracked a different table than the
    // bootstrap copied, or failed (MASTER M-60).
    let row: (String, String, String) = sqlx::query_as(
        "SELECT n.nspname, c.relname, c.relkind::text FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = $1::regclass",
    )
    .bind(crate::dialect::postgres::quote_ident_path(table))
    .fetch_one(src)
    .await
    .map_err(|e| Error::InvalidInput(format!("log_based: table '{table}': {e}")))?;
    // relkind 'p' is a declaratively partitioned PARENT. It matters because a
    // parent emits no WAL of its own: without `publish_via_partition_root` the
    // Relation messages name the LEAF partitions, the drain's tracking map
    // (keyed by the name the user asked for) discards every change, and the
    // watermark advances past them — the bootstrap is correct, so the
    // destination looks right on day one and then freezes forever.
    Ok((row.0, row.1, row.2 == "p"))
}

/// The source table's primary-key columns, in key order.
///
/// `qualified` is the catalog's own `schema.relname`, unquoted: cast straight
/// to regclass it case-folds, so `public.MyTable` failed or resolved to a
/// different `public.mytable`. It is quoted part by part first. And only the
/// KEY attributes count: `indkey` also lists a PRIMARY KEY's INCLUDE columns,
/// which were read as key columns (MASTER M-60). `indkey` is an int2vector,
/// subscripted from 0, so the key attributes are positions below
/// `indnkeyatts`.
pub(crate) async fn pk_columns(src: &PgPool, qualified: &str) -> Result<Vec<String>> {
    let rows = sqlx::query(
        "SELECT a.attname FROM pg_index i \
         JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
         WHERE i.indrelid = $1::regclass AND i.indisprimary \
           AND array_position(i.indkey, a.attnum) < i.indnkeyatts \
         ORDER BY array_position(i.indkey, a.attnum)",
    )
    .bind(quote_table(qualified))
    .fetch_all(src)
    .await
    .map_err(db_err)?;
    Ok(rows.iter().map(|r| r.get::<String, _>(0)).collect())
}

/// A one-shot MySQL drain's window deadline: `APITAP_MY_WINDOW_SECS`,
/// default 30. A knob for tests that need the deadline inside a large
/// transaction without streaming 30 s of it.
fn my_window_secs() -> u64 {
    std::env::var("APITAP_MY_WINDOW_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(30)
}

/// The walsender of a session that just ended releases its slot a moment
/// after the socket closes; a drain started sooner is refused "already
/// active". Bounded: past 15 s the next drain says so itself.
async fn wait_slot_inactive(src: &PgPool, slot: &str) {
    for _ in 0..75 {
        let active: Option<bool> =
            sqlx::query_scalar("SELECT active FROM pg_replication_slots WHERE slot_name = $1")
                .bind(slot)
                .fetch_optional(src)
                .await
                .ok()
                .flatten();
        if active != Some(true) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// Changelog destination kind for history-safe recovery wording (B339, B342).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum ChangelogDest {
    #[default]
    None,
    BigQuery,
    ClickHouse,
}

impl ChangelogDest {
    pub(crate) fn from_dest(dest: &Dest, changelog: bool) -> Self {
        if !changelog {
            return Self::None;
        }
        match dest {
            Dest::Bq(_) => Self::BigQuery,
            Dest::Ch(_) => Self::ClickHouse,
            _ => Self::None,
        }
    }

    /// `(engine_name, new_target_phrase)` for history-preserving changelog
    /// recovery guidance, or `None` for non-changelog (replica) destinations.
    pub(crate) fn target_labels(self) -> Option<(&'static str, &'static str)> {
        match self {
            Self::None => None,
            Self::BigQuery => Some(("BigQuery", "another BigQuery dataset")),
            Self::ClickHouse => Some(("ClickHouse", "another ClickHouse table or database")),
        }
    }
}

/// Refuse a member whose source table is not the one it was bootstrapped
/// from (N7). A DROP + CREATE (apitap's own Postgres replace, a migration)
/// emits nothing into the slot, and putting the new table back into the
/// publication — which that replace does, for its downstream consumers —
/// hid it from the membership check: the drain mapped the new oid onto the
/// old table by name and went on, green, without the rows the new table was
/// loaded with. A member with no record (bootstrapped before 0.63.0) is
/// adopted as it is now.
async fn check_source_rels(dest: &Dest, ctxs: &[TableCtx], changelog: bool) -> Result<()> {
    let changelog_dest = ChangelogDest::from_dest(dest, changelog);
    let mut adopt: Vec<(&str, &str, u32)> = Vec::new();
    for c in ctxs {
        match dest.source_rel(&c.dest_table, &c.source_id).await? {
            Some(was) if was != c.relid => {
                return Err(recreated_for_dest(
                    &c.qualified,
                    &c.dest_table,
                    was,
                    c.relid,
                    changelog_dest,
                ))
            }
            Some(_) => {}
            None => adopt.push((&c.dest_table, &c.source_id, c.relid)),
        }
    }
    dest.set_source_rels(&adopt).await
}

/// The refusal for a source table recreated under its own name.
pub(crate) fn recreated(qualified: &str, dest_table: &str, a: u32, b: u32) -> Error {
    recreated_for_dest(qualified, dest_table, a, b, ChangelogDest::None)
}

/// Variant of [`recreated`] that gives BigQuery and ClickHouse changelog users
/// a safe history-preserving recovery message instead of telling them to clear
/// `_apitap_state` and re-bootstrap.
pub(crate) fn recreated_for_dest(
    qualified: &str,
    dest_table: &str,
    a: u32,
    b: u32,
    changelog_dest: ChangelogDest,
) -> Error {
    if let Some((_engine, new_target)) = changelog_dest.target_labels() {
        return Error::InvalidInput(format!(
            "log_based: {qualified} is not the table {dest_table} was bootstrapped from \
             (relation oids {a} and {b}) — it was dropped and recreated, and the rows \
             the new table was loaded with never reached the slot. Your existing changelog \
             history in {dest_table} is safe and untouched. Do not run Resync or \
             re-bootstrap, because re-bootstrapping replaces the existing change history. \
             Create a new pipeline pointing to {new_target} to continue tracking \
             {qualified}; other tables in this pipeline can resume once {qualified} is \
             removed via Edit."
        ));
    }
    Error::InvalidInput(format!(
        "log_based: {qualified} is not the table {dest_table} was bootstrapped from \
         (relation oids {a} and {b}) — it was dropped and recreated, and the rows \
         the new table was loaded with never reached the slot. Re-bootstrap {dest_table}: \
         clear its _apitap_state row and run again"
    ))
}

/// Error for a drained table missing from its Postgres publication.
/// BigQuery and ClickHouse changelog destinations get a history-safe message
/// mentioning both possible causes without referencing `_apitap_state`.
pub(crate) fn publication_missing_member_error(
    publication: &str,
    qualified: &str,
    changelog_dest: ChangelogDest,
) -> Error {
    if let Some((engine, new_target)) = changelog_dest.target_labels() {
        return Error::Transfer(format!(
            "log_based: publication {publication} no longer carries {qualified}, \
             which this pipeline drains — the source table was either dropped and \
             recreated, or removed from the publication, and its changes since then \
             were never published. Your existing changelog history in {engine} is \
             safe and untouched. Do not run Resync or re-bootstrap, because \
             re-bootstrapping replaces the existing change history. Create a new \
             pipeline pointing to {new_target} to continue tracking {qualified}; \
             other tables in this pipeline can resume once {qualified} is removed \
             via Edit."
        ));
    }
    Error::Transfer(format!(
        "log_based: publication {publication} no longer carries {qualified}, \
         which this pipeline drains — the source table was dropped and \
         recreated, or removed from the publication. Its changes since then \
         were never published, and the old table's rows are still at the \
         destination. Re-bootstrap it: clear its _apitap_state row (and, for \
         a group, the group's rows and slot)"
    ))
}

/// Target character/byte ceiling for B128 recovery messages so `agent-rs`'s
/// `PG_PUB_RECOVERY_MAX_CHARS = 2000` budget always leaves >= 150 chars for
/// the `slot group (<t1>, <t2> and N more) failed: ` wrapper.
const B128_MSG_BUDGET_CHARS: usize = 1850;

fn publication_with_clause(viaroot: bool, gencols: bool) -> &'static str {
    match (viaroot, gencols) {
        (true, true) => {
            " WITH (publish_via_partition_root = true, publish_generated_columns = stored)"
        }
        (true, false) => " WITH (publish_via_partition_root = true)",
        (false, _) => "",
    }
}

fn create_publication_sql(
    publication: &str,
    qualified_tables: &[&str],
    viaroot: bool,
    gencols: bool,
) -> String {
    let list = qualified_tables
        .iter()
        .map(|q| format!("ONLY {}", quote_table(q)))
        .collect::<Vec<_>>()
        .join(", ");
    let with = publication_with_clause(viaroot, gencols);
    format!(
        "CREATE PUBLICATION {} FOR TABLE {list}{with}",
        quote_ident(publication)
    )
}

/// Summarized `CREATE PUBLICATION` example using the concrete first table with
/// Postgres's required per-table `ONLY` keyword (QA minor #3).
fn summarized_create_publication_sql(
    publication: &str,
    tables: &[&str],
    viaroot: bool,
    gencols: bool,
) -> String {
    if tables.len() <= 1 {
        return format!(
            "{};",
            create_publication_sql(publication, tables, viaroot, gencols)
        );
    }
    let first = quote_table(tables[0]);
    let with = publication_with_clause(viaroot, gencols);
    format!(
        "CREATE PUBLICATION {} FOR TABLE ONLY {first}, ONLY ... (all {} tables in this slot){with};",
        quote_ident(publication),
        tables.len()
    )
}

/// Pure budget-aware 3-tier formatter for B128 missing-publication refusals.
///
/// Returns `None` when `drained` is empty (fresh bootstrap / re-bootstrap).
/// Otherwise returns `Some((error_message, optional_agent_log_line))`:
/// - Tier 1 (`<= 1850` chars): complete table list + complete `CREATE PUBLICATION` SQL.
/// - Tier 2 (`<= 1850` chars): complete table list + summarized `ONLY` SQL example;
///   complete SQL emitted in the optional `[apitap]` agent log line.
/// - Tier 3 (overflow): no partial table list — Step 4 widens to
///   `"Resync every table of this pipeline"` (non-changelog) and directs the user
///   to agent logs while the `[apitap]` log line carries the full table list and
///   complete SQL (or full table list for changelog destinations).
pub(crate) fn format_publication_missing_with_state(
    publication: &str,
    qualified_tables: &[&str],
    drained: &[&str],
    viaroot: bool,
    gencols: bool,
    changelog_dest: ChangelogDest,
) -> Option<(String, Option<String>)> {
    if drained.is_empty() {
        return None;
    }
    let table_count = drained.len();
    let table_noun = if table_count == 1 { "table" } else { "tables" };
    let full_list = drained.join(", ");

    if let Some((engine, new_target)) = changelog_dest.target_labels() {
        let prefix = format!(
            "log_based: Postgres publication {publication} is missing with saved CDC state \
             ({table_count} {table_noun}); not recreated to avoid skipping changes or \
             in-flight Postgres 18 transactions. Existing changelog history in {engine} is \
             safe and untouched. Do not run Resync or re-bootstrap, because \
             re-bootstrapping replaces the existing change history. Remove affected tables \
             via Edit if other tables should continue, or create a new pipeline pointing \
             to {new_target}."
        );
        let tier1 = format!("{prefix} Tables in this slot ({table_count}): {full_list}.");
        if tier1.len() <= B128_MSG_BUDGET_CHARS {
            return Some((tier1, None));
        }
        let tier3 = format!(
            "{prefix} Tables in this slot: {table_count} {table_noun} \
             (see agent logs for the full list)."
        );
        let log_line = format!(
            "[apitap] log_based: publication {publication} missing with saved CDC state \
             ({table_count} {table_noun}) - full table list: {full_list}"
        );
        return Some((tier3, Some(log_line)));
    }

    // Keep the two slice lifetimes separate (no `&[&str]` unification across
    // distinct anonymous lifetimes).
    let (full_sql, short_sql) = if qualified_tables.is_empty() {
        (
            format!(
                "{};",
                create_publication_sql(publication, drained, viaroot, gencols)
            ),
            summarized_create_publication_sql(publication, drained, viaroot, gencols),
        )
    } else {
        (
            format!(
                "{};",
                create_publication_sql(publication, qualified_tables, viaroot, gencols)
            ),
            summarized_create_publication_sql(publication, qualified_tables, viaroot, gencols),
        )
    };
    let extra_opts_note = if !viaroot || gencols {
        ""
    } else {
        " (add publish_generated_columns = stored if used)"
    };
    let build_prefix = |step4_target: &str| {
        format!(
            "log_based: Postgres publication {publication} is missing with saved CDC state \
             ({table_count} {table_noun}); not recreated to avoid skipping changes or \
             in-flight Postgres 18 transactions. Recovery: \
             Step 1: Pause the pipeline FIRST. \
             Step 2: Recreate the publication with the SQL below{extra_opts_note}. \
             Step 3: Wait for any source transactions that were already open when the \
             publication was recreated to finish. \
             Step 4: Resync {step4_target} (or Resync all on ClickHouse/Iceberg). \
             Step 5: Resume the pipeline."
        )
    };

    let prefix_slot = build_prefix("every table in this slot");
    let tier1 = format!("{prefix_slot} Tables ({table_count}): {full_list}. SQL: `{full_sql}`");
    if tier1.len() <= B128_MSG_BUDGET_CHARS {
        return Some((tier1, None));
    }

    let tier2 = format!(
        "{prefix_slot} Tables ({table_count}): {full_list}. \
         SQL (full in agent logs): `{short_sql}`"
    );
    if tier2.len() <= B128_MSG_BUDGET_CHARS {
        let log_line = format!(
            "[apitap] log_based: publication {publication} missing with saved CDC state \
             ({table_count} {table_noun}) - complete SQL: {full_sql}"
        );
        return Some((tier2, Some(log_line)));
    }

    let prefix_pipeline = build_prefix("every table of this pipeline");
    let tier3 = format!(
        "{prefix_pipeline} Tables in this slot: {table_count} {table_noun} \
         (see agent logs for the full list and complete SQL). SQL: `{short_sql}`"
    );
    let log_line = format!(
        "[apitap] log_based: publication {publication} missing with saved CDC state \
         ({table_count} {table_noun}) - full table list: {full_list} | complete SQL: {full_sql}"
    );
    Some((tier3, Some(log_line)))
}

/// Refuse silently recreating a missing Postgres publication when this pipeline
/// already has saved CDC state (`drained` non-empty) (B128).
///
/// Returns `None` when `drained` is empty (fresh bootstrap or re-bootstrap),
/// allowing `ensure_publication` to execute `CREATE PUBLICATION` normally.
pub(crate) fn publication_missing_with_state_error(
    publication: &str,
    qualified_tables: &[&str],
    drained: &[&str],
    viaroot: bool,
    gencols: bool,
    changelog_dest: ChangelogDest,
) -> Option<Error> {
    let (msg, log_line) = format_publication_missing_with_state(
        publication,
        qualified_tables,
        drained,
        viaroot,
        gencols,
        changelog_dest,
    )?;
    if let Some(line) = log_line {
        eprintln!("{line}");
    }
    Some(Error::Transfer(msg))
}

/// Error when an existing Postgres publication does not publish stored
/// generated columns (`publish_generated_columns = stored`).
/// BigQuery and ClickHouse changelog destinations get a history-safe message
/// warning that re-bootstrapping replaces the existing change history.
pub(crate) fn publication_missing_gencols_error(
    publication: &str,
    changelog_dest: ChangelogDest,
) -> Error {
    if let Some((engine, new_target)) = changelog_dest.target_labels() {
        return Error::InvalidInput(format!(
            "log_based: publication {publication} does not publish generated columns, \
             so the changes it already carried left them stale at the destination. \
             Your existing changelog history in {engine} is safe and untouched. \
             Do not run Resync or re-bootstrap, because re-bootstrapping replaces the \
             existing change history. To capture generated columns going forward without \
             losing history, create a new pipeline pointing to {new_target} (which \
             creates a fresh publication with publish_generated_columns = stored)."
        ));
    }
    Error::InvalidInput(format!(
        "log_based: publication {publication} does not publish generated columns, \
         so the changes it already carried left them stale at the destination. \
         Re-bootstrap: clear the pipeline's _apitap_state rows, drop the slot and \
         DROP PUBLICATION {publication}; the next run creates it with \
         publish_generated_columns = stored"
    ))
}

/// Create the publication carrying EVERY member, or — when it already
/// exists — verify each member's MEMBERSHIP and re-add the missing (a
/// dropped-and-recreated source table silently leaves its publication).
/// A missing publication when any member has STATE (`drained`) is refused
/// instead of silently recreated (B128).
/// A missing member that has STATE (`drained`) is refused instead: its
/// changes since it left were never published, and the DROP that removed it
/// emitted nothing. Re-added and drained on, the destination kept the old
/// table's rows and lost the new one's first changes (deep review D17).
pub(crate) async fn ensure_publication(
    src: &PgPool,
    publication: &str,
    qualified_tables: &[&str],
    drained: &[&str],
    gencols: bool,
    changelog_dest: ChangelogDest,
) -> Result<()> {
    let exists: Option<(i32,)> = sqlx::query_as("SELECT 1 FROM pg_publication WHERE pubname = $1")
        .bind(publication)
        .fetch_optional(src)
        .await
        .map_err(db_err)?;
    // publish_via_partition_root=true wherever the server knows the option
    // (PostgreSQL 13+). For a partitioned parent this is the difference between
    // working and silently discarding every change: without it the Relation
    // messages carry each LEAF's name, which the drain does not track. For a
    // plain table it changes nothing. It also fixes the catalog view this very
    // function reads — with the option off, pg_publication_tables lists the
    // LEAVES, so the membership check below concluded the parent had vanished
    // and died re-adding it ("is already member of publication").
    let viaroot: bool =
        sqlx::query_scalar::<_, i32>("SELECT current_setting('server_version_num')::int")
            .fetch_one(src)
            .await
            .map(|v| v >= 130_000)
            .unwrap_or(false);
    if exists.is_none() {
        if let Some(err) = publication_missing_with_state_error(
            publication,
            qualified_tables,
            drained,
            viaroot,
            gencols,
            changelog_dest,
        ) {
            return Err(err);
        }
        sqlx::query(&create_publication_sql(
            publication,
            qualified_tables,
            viaroot,
            gencols,
        ))
        .execute(src)
        .await
        .map_err(|e| {
            Error::Transfer(format!(
                "log_based: CREATE PUBLICATION failed (needs table ownership or \
                 superuser): {e}"
            ))
        })?;
        return Ok(());
    }
    // Only when the publication does not have it yet: ALTER PUBLICATION
    // needs ownership, and running it on EVERY drain (PG 13+, partitioned or
    // not) made each run fatal for a role that may read the publication but
    // does not own it (P2). It also wrote WAL after the last user commit on
    // every run, which moved caught-up watermarks past it.
    let has_viaroot: bool = if viaroot {
        sqlx::query_scalar::<_, bool>("SELECT pubviaroot FROM pg_publication WHERE pubname = $1")
            .bind(publication)
            .fetch_optional(src)
            .await
            .map_err(db_err)?
            .unwrap_or(false)
    } else {
        false
    };
    if viaroot && !has_viaroot {
        // Heal a publication made before this option was set (or by an older
        // apitap): one idempotent catalog update, and the next drain's
        // Relation messages carry the ROOT's name. The changes a broken
        // pipeline already confirmed past are gone either way — that needs a
        // re-bootstrap and the docs say so — but from here on it tracks.
        sqlx::query(&format!(
            "ALTER PUBLICATION {} SET (publish_via_partition_root = true)",
            quote_ident(publication)
        ))
        .execute(src)
        .await
        .map_err(db_err)?;
    }
    if gencols {
        // A publication made without the option has already let changes
        // through without the columns: the destination holds stale values,
        // and turning it on now would hide that (R21).
        let carried: Option<String> =
            sqlx::query_scalar("SELECT pubgencols::text FROM pg_publication WHERE pubname = $1")
                .bind(publication)
                .fetch_optional(src)
                .await
                .map_err(db_err)?;
        if carried.as_deref() != Some("s") {
            return Err(publication_missing_gencols_error(
                publication,
                changelog_dest,
            ));
        }
    }
    for qualified in qualified_tables {
        let (schema, bare) = qualified.split_once('.').unwrap_or(("public", qualified));
        let member: Option<(i32,)> = sqlx::query_as(
            "SELECT 1 FROM pg_publication_tables \
             WHERE pubname = $1 AND schemaname = $2 AND tablename = $3",
        )
        .bind(publication)
        .bind(schema)
        .bind(bare)
        .fetch_optional(src)
        .await
        .map_err(db_err)?;
        if member.is_none() && drained.contains(qualified) {
            return Err(publication_missing_member_error(
                publication,
                qualified,
                changelog_dest,
            ));
        }
        if member.is_none() {
            sqlx::query(&format!(
                "ALTER PUBLICATION {} ADD TABLE ONLY {}",
                quote_ident(publication),
                quote_table(qualified)
            ))
            .execute(src)
            .await
            .map_err(|e| {
                Error::Transfer(format!(
                    "log_based: publication {publication} exists but no longer \
                     carries {qualified} (source table dropped and recreated?) — \
                     re-adding it failed: {e}"
                ))
            })?;
        }
    }
    Ok(())
}

/// Print (and warn about) the WAL a slot is retaining. Best-effort: a source
/// A slot's `wal_status` of `lost` means Postgres already removed the WAL its
/// drain needed; only that state is fatal up front — `unreserved` is a warning
/// the retention report covers, `reserved`/`extended` are healthy (system
/// review 2026-10-07, G0.6).
fn slot_status_lost(status: &str) -> bool {
    status.eq_ignore_ascii_case("lost")
}

/// The follow floor (design §14.2): in follow mode a window is not sealed at
/// the first caught-up point; it fills to this many buffered bytes (or the
/// follow deadline) so the ~constant per-window DELETE is amortised.
const FOLLOW_FLOOR: usize = 8 << 20;

/// `APITAP_FOLLOW_SECS`: run the drain as one continuous session for this many
/// seconds — the walsender, tenure, pin cache and key table stay, and the stop
/// line rolls with the source. Measured motivation: ~1 s of session setup per
/// pass, 107 passes in a 200 s paced run (design §14.1). Unset/0/junk = off
/// (today's one-shot shape).
/// `slots="auto"`: one slot per ~0.25 core of the client's quota, clamped to
/// `[1, min(tables, 8)]`. The 0.25 divisor is measured: 2 slots at 0.5 core
/// delivered 2.96M changes/min with the client at 0.43 cores (§14.9).
fn auto_slots_for(cores: f64, tables: usize) -> usize {
    let n = (cores / 0.25).round() as usize;
    n.clamp(1, tables.min(8))
}

/// Cap `auto_slots_for` to Postgres's available replication slots while always
/// reserving at least 2 spare slots for RDS/Cloud SQL replicas or other tools.
fn safe_auto_slots_for(cores: f64, tables: usize, available_slots: Option<usize>) -> usize {
    let base = auto_slots_for(cores, tables);
    match available_slots {
        Some(avail) => base.min(avail.saturating_sub(2).max(1)),
        None => base,
    }
}

/// Probe `(free_slots + inactive apitap_* slots)` on Postgres with a short 3 s
/// timeout. Including inactive `apitap_*` slots keeps re-runs deterministic on
/// the same slot count (never shrinking a previously bootstrapped group when
/// its own idle slots are counted in `pg_replication_slots`).
async fn probe_pg_available_slots(src_url: &str) -> Option<usize> {
    let pool_url = crate::dialect::postgres::secure_url(src_url);
    let pool = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        PgPoolOptions::new().max_connections(1).connect(&pool_url),
    )
    .await
    .ok()?
    .ok()?;
    let row: Option<(i32, i32)> = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        sqlx::query_as(
            "SELECT \
               (current_setting('max_replication_slots')::int - count(*)::int), \
               count(*) FILTER (WHERE slot_name LIKE 'apitap\\_%' AND NOT active)::int \
             FROM pg_replication_slots",
        )
        .fetch_optional(&pool),
    )
    .await
    .ok()?
    .ok()
    .flatten();
    pool.close().await;
    let (free, inactive_apitap) = row?;
    Some((free.max(0) + inactive_apitap.max(0)) as usize)
}

#[allow(dead_code)]
fn auto_slots(tables: usize) -> usize {
    auto_slots_for(crate::pipeline::cpu_limit_cores().unwrap_or(1.0), tables)
}

pub(crate) fn follow_secs() -> Option<u64> {
    match std::env::var("APITAP_FOLLOW_SECS") {
        Ok(v) => v.parse::<u64>().ok().filter(|n| *n > 0),
        Err(_) => None,
    }
}

/// `APITAP_PARALLEL_APPLY=1`: insert-only destinations may apply windows
/// concurrently (versioned append-only rows land out of order safely; the
/// state advances only on the contiguous prefix). Off by default until the
/// A/B proves it; the detection wiring comes after.
fn parallel_apply() -> bool {
    std::env::var("APITAP_PARALLEL_APPLY").ok().as_deref() == Some("1")
}

/// How many drain windows may sit between the drain's frontier and the applied
/// watermark (APITAP_WINDOW_DEPTH, default 1 = the historical shape: one window
/// applying while the next drains). The flat-scaling measurement pinned the
/// wall on this serialisation — the drain stalled on each apply's ClickHouse
/// round trips instead of running ahead (design §14.18). Every unconfirmed
/// window holds its buffered bytes, so the default stays 1 until a cage-aware
/// budget prices the extra depth.
fn window_depth() -> usize {
    std::env::var("APITAP_WINDOW_DEPTH")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(1)
        .clamp(1, 8)
}

/// How long one drain window may stay open. The byte budget usually closes a
/// window within seconds; this only bites traffic on tables the run does not
/// track, where a window could otherwise sit open for an hour (system review
/// 2026-10-07, G0.3). The default stays 3600 until the legs batch measures a
/// shorter one against the steady-state bench; `APITAP_WINDOW_MAX_SECS`
/// (>= 5) bounds it now for operators who want 10–30 s windows.
fn window_max_secs() -> u64 {
    std::env::var("APITAP_WINDOW_MAX_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|n| *n >= 5)
        .unwrap_or(3600)
}

/// Filter out known sibling pipeline / group slots (case-exact match) from
/// `other_slots_report` candidates and normalize retained bytes to `u64`.
fn filter_unknown_other_slots(
    rows: Vec<(String, Option<i64>)>,
    known_pg_slots: &[String],
) -> Vec<(String, u64)> {
    rows.into_iter()
        .filter(|(name, _)| !known_pg_slots.iter().any(|k| k == name))
        .map(|(name, bytes)| (name, bytes.unwrap_or(0).max(0) as u64))
        .collect()
}

/// Format the `other_slots_report` operator note for an unknown inactive slot.
/// Warns BEFORE the drop SQL that `inactive` does NOT mean unused (scheduled
/// sibling pipelines or agents also appear inactive between drain cycles).
fn format_other_slot_note(name: &str, retained_bytes: u64) -> String {
    format!(
        "slot {name} also publishes this run's tables and is currently inactive, retaining {} of \
         WAL. Caution: inactive does NOT mean unused — another pipeline or agent syncing these \
         tables on a schedule also appears inactive between drain cycles. Before dropping it, \
         verify that no other pipeline, agent, or destination uses slot {name} (it may be a \
         leftover from a destination, group, or slots= change). Only after confirming it is \
         truly unused, drop it: \
         SELECT pg_drop_replication_slot('{name}'); DROP PUBLICATION {name}_pub;",
        human_bytes(retained_bytes)
    )
}

/// Inactive apitap slots OTHER than this run's that publish one of its tables.
///
/// A slot's name follows its identity — the destination, the group's
/// membership, `slots=N`, and pre-0.59 releases spelled it differently — so
/// a change of any of those starts a new slot and leaves the old one holding
/// WAL until the source's disk fills, with nothing pointing at it (MASTER
/// M-23). Such a slot is NOT dropped here: another destination of the same
/// table owns a slot that looks exactly the same from the source. Known
/// sibling pipeline/group slots supplied in `known_pg_slots` are excluded;
/// any remaining unknown inactive slot is named with a caution before the
/// drop statement.
async fn other_slots_report(
    src: &sqlx::PgPool,
    slot: &str,
    tracked: &[String],
    known_pg_slots: &[String],
) {
    let rows: Vec<(String, Option<i64>)> = sqlx::query_as(&format!(
        "SELECT s.slot_name, pg_wal_lsn_diff({WAL_END}, s.restart_lsn)::bigint \
         FROM pg_replication_slots s \
         WHERE s.slot_name LIKE 'apitap\\_%' AND s.slot_name <> $1 AND NOT s.active \
           AND EXISTS (SELECT 1 FROM pg_publication_tables p \
                       WHERE p.pubname = s.slot_name || '_pub' \
                         AND p.schemaname || '.' || p.tablename = ANY($2)) \
         ORDER BY 1"
    ))
    .bind(slot)
    .bind(tracked)
    .fetch_all(src)
    .await
    .unwrap_or_default();
    for (name, bytes) in filter_unknown_other_slots(rows, known_pg_slots) {
        crate::progress::gauge(
            "slot.other",
            &[
                ("slot", name.clone()),
                ("retained_bytes", bytes.to_string()),
                ("ours", slot.to_string()),
            ],
        );
        crate::progress::note(&format_other_slot_note(&name, bytes));
    }
}

/// How much WAL this run's slot is holding on the source, as a gauge every
/// run and a warning past `APITAP_SLOT_WAL_WARN`. Best-effort: a source role
/// without permission to read `pg_replication_slots` must not fail a transfer
/// over a diagnostic.
async fn slot_wal_report(src: &sqlx::PgPool, slot: &str) {
    let row: Option<(Option<i64>, bool)> = sqlx::query_as(&format!(
        "SELECT pg_wal_lsn_diff({WAL_END}, restart_lsn)::bigint, active \
         FROM pg_replication_slots WHERE slot_name = $1"
    ))
    .bind(slot)
    .fetch_optional(src)
    .await
    .ok()
    .flatten();
    let Some((Some(bytes), _active)) = row else {
        return;
    };
    let bytes = bytes.max(0) as u64;
    let warn_at: u64 = std::env::var("APITAP_SLOT_WAL_WARN")
        .ok()
        .and_then(|v| parse_size(&v))
        .unwrap_or(4 << 30); // 4 GiB
                             // The number itself, always, in the machine's shape — before deciding
                             // whether a human also needs a sentence about it. This is the gauge an
                             // unattended pipeline alerts on: WAL a slot is holding on the SOURCE is
                             // the difference between "a schedule paused" and "the source's disk
                             // filled up".
    crate::progress::gauge(
        "slot.wal",
        &[
            ("slot", slot.to_string()),
            ("retained_bytes", bytes.to_string()),
            ("warn_at_bytes", warn_at.to_string()),
            ("over_threshold", (bytes >= warn_at).to_string()),
        ],
    );
    if bytes >= warn_at {
        // The cap is what turns "the disk filled up" into "the slot was
        // invalidated" — a bounded, recoverable failure. Name it, because most
        // servers ship with it unset.
        let cap: Option<(String, String)> = sqlx::query_as("SHOW max_slot_wal_keep_size")
            .fetch_optional(src)
            .await
            .ok()
            .flatten();
        let cap = cap
            .map(|(v, _)| v)
            .or(Some("-1".into()))
            .unwrap_or_default();
        let unbounded = cap.trim() == "-1" || cap.trim().is_empty();
        // Through the progress channel, not `eprintln!` — that bypassed it
        // entirely, so a JSON consumer got one stray unstructured line and it
        // was the most important one.
        crate::progress::warn(&format!(
            "slot {slot} is holding {} of WAL on the source{}. \
             That WAL cannot be freed until this drain confirms it, so a schedule \
             that stops holds the source's disk hostage.{}",
            human_bytes(bytes),
            if bytes >= warn_at * 4 {
                " and growing past four times the warning threshold"
            } else {
                ""
            },
            if unbounded {
                " max_slot_wal_keep_size is unlimited on this server: set it to \
                 bound the damage (an over-cap slot is invalidated instead, which \
                 apitap reports as slot-is-GONE and recovers from with a fresh \
                 bootstrap)."
            } else {
                ""
            }
        ));
    } else {
        crate::progress::note(&format!(
            "slot {slot} retains {} of WAL",
            human_bytes(bytes)
        ));
    }
}

pub(crate) fn parse_size(v: &str) -> Option<u64> {
    let v = v.trim();
    let (num, mult) = match v.chars().last() {
        Some('K') | Some('k') => (&v[..v.len() - 1], 1u64 << 10),
        Some('M') | Some('m') => (&v[..v.len() - 1], 1u64 << 20),
        Some('G') | Some('g') => (&v[..v.len() - 1], 1u64 << 30),
        _ => (v, 1),
    };
    num.trim()
        .parse::<u64>()
        .ok()
        .map(|n| n.saturating_mul(mult))
}

fn human_bytes(n: u64) -> String {
    const K: f64 = 1024.0;
    let f = n as f64;
    if f < K * K {
        format!("{:.0} KB", f / K)
    } else if f < K * K * K {
        format!("{:.0} MB", f / (K * K))
    } else {
        format!("{:.1} GB", f / (K * K * K))
    }
}

fn format_pg_bootstrap_error(qualified: &str, inner: &str) -> String {
    if inner.trim_end().ends_with("The next run copies it again.") {
        format!("log_based: bootstrap of {qualified} failed: {inner}")
    } else {
        format!(
            "log_based: bootstrap of {qualified} failed (group rolled back to \
             no-state; re-run re-bootstraps all): {inner}"
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A query value holding a path is not the database.
    #[test]
    fn the_url_database_is_its_path() {
        assert_eq!(
            super::url_database("mysql://u:p@h:3306/bench?ssl-ca=/etc/ssl/ca.pem"),
            "bench"
        );
        assert_eq!(super::url_database("mysql://u:p@h/bench"), "bench");
        assert_eq!(super::url_database("mysql://u:p@h"), "");
    }
    use std::sync::Mutex;
    use std::time::{Duration, Instant};

    /// The drain fails after handing over two windows while the apply task is
    /// still landing them. `run_overlapped` must not return — and so must not
    /// let the run release its table — before that task finished: a detached
    /// apply commits beside the next owner.
    #[test]
    fn overlapped_loop_joins_apply_on_error() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let (tx, mut rx) = tokio::sync::mpsc::channel::<u32>(1);
                let finished = Arc::new(Mutex::new(None::<Instant>));
                let f2 = finished.clone();
                let apply = AbortOnDrop::spawn(async move {
                    let mut n = 0u64;
                    while rx.recv().await.is_some() {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        n += 1;
                    }
                    *f2.lock().unwrap() = Some(Instant::now());
                    Ok(vec![n])
                });
                let drain = async move {
                    for w in 0..2 {
                        tx.send(w)
                            .await
                            .map_err(|_| Error::Transfer("apply gone".into()))?;
                    }
                    Err(Error::Transfer("the walsender went away".into()))
                };
                let r = run_overlapped(drain, apply).await;
                let returned = Instant::now();
                assert!(
                    matches!(&r, Err(Error::Transfer(m)) if m.contains("walsender")),
                    "{r:?}"
                );
                let done = finished
                    .lock()
                    .unwrap()
                    .expect("the apply task was left running past the return");
                assert!(returned >= done, "returned before the apply task finished");
            });
    }

    /// Dropping the owner aborts the task instead of detaching it.
    #[test]
    fn a_dropped_apply_is_aborted() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let ran = Arc::new(Mutex::new(false));
                let r2 = ran.clone();
                let apply = AbortOnDrop::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    *r2.lock().unwrap() = true;
                });
                drop(apply);
                tokio::time::sleep(Duration::from_millis(120)).await;
                assert!(!*ran.lock().unwrap(), "a dropped apply task ran on");
            });
    }

    /// A pool error waits for every sibling already in flight: a member that
    /// started is not cancelled by another member's failure. The serial-era
    /// shape — an earlier member closes, a later one fails — must stay
    /// reproducible (e2e_toast_rekey's replay constructs itself from it).
    /// `try_collect` dropped the slow sibling here, and the e2e leg caught it.
    #[test]
    fn a_pool_error_does_not_cancel_in_flight_siblings() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let sibling_ran = Arc::new(AtomicBool::new(false));
                let s2 = sibling_ran.clone();
                let fs: Vec<
                    std::pin::Pin<Box<dyn std::future::Future<Output = Result<u8>> + Send>>,
                > = vec![
                    Box::pin(async move { Err(Error::Transfer("boom".into())) }),
                    Box::pin(async move {
                        tokio::time::sleep(Duration::from_millis(80)).await;
                        s2.store(true, SeqCst);
                        Ok(1)
                    }),
                ];
                let r = settle_all(2, fs).await;
                assert!(
                    matches!(&r, Err(Error::Transfer(m)) if m == "boom"),
                    "{r:?}"
                );
                assert!(
                    sibling_ran.load(SeqCst),
                    "the in-flight sibling was cancelled"
                );
            });
    }

    /// Only `lost` is refused up front; `unreserved` is a warning (the drain
    /// MUST still run — it is the thing that catches up), and the healthy
    /// states pass (system review 2026-10-07, G0.6).
    #[test]
    fn only_a_lost_slot_is_refused_up_front() {
        assert!(slot_status_lost("lost"));
        assert!(slot_status_lost("LOST"));
        assert!(!slot_status_lost("reserved"));
        assert!(!slot_status_lost("extended"));
        assert!(!slot_status_lost("unreserved"));
    }

    /// `slots="auto"`: the measured law — one slot per 0.25 core, clamped to
    /// the table count and 8 (design §14.9).
    #[test]
    fn auto_slots_is_one_per_quarter_core_clamped_to_tables_and_eight() {
        assert_eq!(auto_slots_for(0.5, 2), 2);
        assert_eq!(auto_slots_for(0.5, 1), 1);
        assert_eq!(auto_slots_for(1.0, 30), 4);
        assert_eq!(auto_slots_for(0.1, 4), 1);
        assert_eq!(auto_slots_for(8.0, 3), 3);
        assert_eq!(auto_slots_for(2.0, 100), 8);
    }

    #[test]
    fn safe_auto_slots_leaves_two_slot_headroom_for_small_rds() {
        // Small RDS (max_replication_slots=5, 0 used) on a 2.0 vCPU worker (base=8):
        // must clamp to 3 so 2 spare slots remain for RDS/Cloud SQL.
        assert_eq!(safe_auto_slots_for(2.0, 10, Some(5)), 3);
        // Tight RDS with only 2 available slots -> 1 slot (never 0, never exhausts).
        assert_eq!(safe_auto_slots_for(2.0, 10, Some(2)), 1);
        // Large PG with 16 available slots -> full base=8.
        assert_eq!(safe_auto_slots_for(2.0, 10, Some(16)), 8);
        // 0.5 vCPU (base=2) with 16 available -> still 2.
        assert_eq!(safe_auto_slots_for(0.5, 10, Some(16)), 2);
        // Probe failed (None) -> falls back to base.
        assert_eq!(safe_auto_slots_for(0.5, 10, None), 2);
    }

    /// The parallel-apply switch: exactly "1" turns it on; anything else is
    /// off (design §14.21 item 1).
    #[test]
    fn parallel_apply_needs_an_explicit_one() {
        std::env::remove_var("APITAP_PARALLEL_APPLY");
        assert!(!parallel_apply());
        std::env::set_var("APITAP_PARALLEL_APPLY", "true");
        assert!(!parallel_apply());
        std::env::set_var("APITAP_PARALLEL_APPLY", "1");
        assert!(parallel_apply());
        std::env::remove_var("APITAP_PARALLEL_APPLY");
    }

    /// The window-depth knob: default 1 (the historical shape), zero/junk
    /// fall back, and the value clamps at 8 (design §14.18).
    #[test]
    fn member_cap_is_the_next_watermark_above_the_minimum() {
        assert_eq!(super::member_cap(10, &[10, 10]), None);
        assert_eq!(super::member_cap(10, &[10, 30, 20]), Some(20));
        assert_eq!(super::member_cap(5, &[5]), None);
    }

    #[test]
    fn window_depth_defaults_to_one_and_clamps_at_eight() {
        std::env::remove_var("APITAP_WINDOW_DEPTH");
        assert_eq!(window_depth(), 1);
        std::env::set_var("APITAP_WINDOW_DEPTH", "0");
        assert_eq!(window_depth(), 1);
        std::env::set_var("APITAP_WINDOW_DEPTH", "junk");
        assert_eq!(window_depth(), 1);
        std::env::set_var("APITAP_WINDOW_DEPTH", "4");
        assert_eq!(window_depth(), 4);
        std::env::set_var("APITAP_WINDOW_DEPTH", "99");
        assert_eq!(window_depth(), 8);
        std::env::remove_var("APITAP_WINDOW_DEPTH");
    }

    /// The follow knob: unset, zero and junk are all off; a positive number
    /// is the duration (design §14.1).
    #[test]
    fn follow_secs_is_off_unless_positive() {
        std::env::remove_var("APITAP_FOLLOW_SECS");
        assert_eq!(follow_secs(), None);
        std::env::set_var("APITAP_FOLLOW_SECS", "0");
        assert_eq!(follow_secs(), None);
        std::env::set_var("APITAP_FOLLOW_SECS", "junk");
        assert_eq!(follow_secs(), None);
        std::env::set_var("APITAP_FOLLOW_SECS", "60");
        assert_eq!(follow_secs(), Some(60));
        std::env::remove_var("APITAP_FOLLOW_SECS");
    }

    /// The window deadline may be lowered but not to a value that cuts a
    /// window before it can do anything: tiny or junk falls back (system
    /// review 2026-10-07, G0.3).
    #[test]
    fn a_tiny_or_junk_window_deadline_falls_back_to_an_hour() {
        std::env::remove_var("APITAP_WINDOW_MAX_SECS");
        assert_eq!(window_max_secs(), 3600);
        std::env::set_var("APITAP_WINDOW_MAX_SECS", "1");
        assert_eq!(window_max_secs(), 3600);
        std::env::set_var("APITAP_WINDOW_MAX_SECS", "junk");
        assert_eq!(window_max_secs(), 3600);
        std::env::set_var("APITAP_WINDOW_MAX_SECS", "30");
        assert_eq!(window_max_secs(), 30);
        std::env::remove_var("APITAP_WINDOW_MAX_SECS");
    }

    /// With `slots=N` groups bootstrapping at once, the destination fan-out
    /// divides so the memory ceiling belongs to the process, not to each
    /// group — and never reaches zero (system review 2026-10-07, G0.8).
    #[test]
    fn bootstrap_fan_out_divides_across_slots_but_never_reaches_zero() {
        assert_eq!(bootstrap_lanes_for(4, 1), 4);
        assert_eq!(bootstrap_lanes_for(4, 4), 1);
        assert_eq!(bootstrap_lanes_for(2, 4), 1);
        assert_eq!(bootstrap_lanes_for(8, 3), 2);
        assert_eq!(bootstrap_lanes_for(0, 3), 1);
    }

    /// D18 finding 1: the count a retry's bootstrap divides its cage share
    /// by. A group counts as draining from its state read to the end of its
    /// drain, on every exit, and the count nests.
    #[test]
    fn the_draining_count_spans_the_drain_and_nests() {
        assert_eq!(super::draining_groups(), 0);
        let _g = super::DrainingGuard::enter();
        assert_eq!(super::draining_groups(), 1);
        {
            let _g2 = super::DrainingGuard::enter();
            assert_eq!(super::draining_groups(), 2);
        }
        assert_eq!(super::draining_groups(), 1);
        drop(_g);
        assert_eq!(super::draining_groups(), 0);
    }

    /// Two pipelines that share a source and a destination table NAME but
    /// write to different destinations must not share a slot name — before
    /// this, each run treated the other's inactive slot as its own stale
    /// leftover and dropped it, forcing a re-bootstrap and losing the
    /// changelog across the gap (system review 2026-10-07, P1). The legacy
    /// name stays the destination-blind pre-fix hash, for adoption only.
    #[test]
    fn slot_names_carry_the_destination_identity() {
        let ctx = |dest: &str| TableCtx {
            table_arg: "t".into(),
            qualified: "public.t".into(),
            dest_table: dest.into(),
            pk_cols: vec!["id".into()],
            source_id: "postgres://h:5432/db::public.t".into(),
            relid: 0,
        };
        let (a, a_legacy) = slot_names(&[ctx("events")], true, "postgres://dst-a:5432/db");
        let (b, b_legacy) = slot_names(&[ctx("events")], true, "postgres://dst-b:5432/db");
        assert_ne!(a, b, "two destinations must not share a slot name");
        assert_eq!(
            a_legacy, b_legacy,
            "the legacy name is the destination-blind pre-fix hash"
        );
        let (a2, _) = slot_names(&[ctx("events")], true, "postgres://dst-a:5432/db");
        assert_eq!(a, a2, "the same source + destination + table is stable");
        let (g1, g1_legacy) = slot_names(&[ctx("a"), ctx("b")], false, "postgres://dst-a:5432/db");
        let (g2, _) = slot_names(&[ctx("a"), ctx("b")], false, "postgres://dst-b:5432/db");
        assert_ne!(g1, g2, "groups too");
        let (_, g2_legacy) = slot_names(&[ctx("a"), ctx("b")], false, "postgres://dst-b:5432/db");
        assert_eq!(g1_legacy, g2_legacy);
    }

    /// A sibling's failure must not drop the members that already applied:
    /// their units are still open (their marks are written by the group close
    /// after each runs its continuity check), so the helper that drives the
    /// lane pool keeps every completed value AND the first error.
    #[test]
    fn settle_partial_keeps_the_values_a_sibling_failure_left() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let fs: Vec<
                    std::pin::Pin<Box<dyn std::future::Future<Output = Result<u8>> + Send>>,
                > = vec![
                    Box::pin(async move { Ok(1) }),
                    Box::pin(async move { Err(Error::Transfer("boom".into())) }),
                    Box::pin(async move { Ok(2) }),
                ];
                let (mut done, err) = settle_partial(3, fs).await;
                done.sort_unstable();
                assert_eq!(
                    done,
                    vec![1, 2],
                    "the finished units' values survive the failure"
                );
                assert!(
                    matches!(&err, Some(Error::Transfer(m)) if m == "boom"),
                    "{err:?}"
                );
            });
    }

    /// A ClickHouse group overlaps its members' applies by default, and the
    /// lane count comes from BOTH budgets: the measured 0.5-core/256-MB target
    /// shape keeps its 8; a 256 MB cage holds 8 at every quota (the 16-lane
    /// 4-CPU point OOM-killed the run); a 512 MB cage lets the quota add lanes
    /// up to the cap; a tiny cage still runs one at a time. The pool shrinks
    /// to serial when the memory headroom cannot hold one body.
    #[test]
    fn clickhouse_lanes_follow_cpu_and_memory_together() {
        assert_eq!(
            ch_apply_lanes(None, None),
            16,
            "no limits: the cap, not serial"
        );
        assert_eq!(
            ch_apply_lanes(Some(256 << 20), Some(0.5)),
            8,
            "the target shape"
        );
        assert_eq!(
            ch_apply_lanes(Some(256 << 20), Some(1.0)),
            8,
            "8 lanes fit the 256 MB cage"
        );
        assert_eq!(
            ch_apply_lanes(Some(256 << 20), Some(4.0)),
            8,
            "4 CPU does not buy memory"
        );
        assert_eq!(
            ch_apply_lanes(Some(512 << 20), Some(1.0)),
            16,
            "headroom: the quota adds lanes"
        );
        assert_eq!(
            ch_apply_lanes(Some(512 << 20), Some(0.5)),
            8,
            "0.5 core stays at 8"
        );
        assert_eq!(
            ch_apply_lanes(Some(128 << 20), Some(4.0)),
            1,
            "the memory bound wins"
        );
        assert_eq!(
            ch_apply_lanes(Some(96 << 20), Some(1.0)),
            1,
            "no headroom: one at a time"
        );
        assert_eq!(ch_apply_lanes(Some(32 << 20), Some(4.0)), 1);
    }

    /// And the dispatch itself: a constructed ClickHouse destination answers
    /// more than one lane with no env override, where 0.57.0 answered one.
    /// The global override and the row stores' serial default are unchanged.
    #[test]
    fn row_stores_stay_serial_and_clickhouse_does_not() {
        std::env::remove_var("APITAP_CDC_APPLY_LANES");
        let d = Dest::Ch(ChDest::connect("clickhouse://default:@127.0.0.1:8123/default").unwrap());
        assert!(
            d.apply_lanes() > 1,
            "ClickHouse must overlap its members by default"
        );
    }

    /// The window lane pool must NOT drive the bootstrap: a bootstrap loads
    /// whole tables through `transfer_within`, and each of those plans its
    /// pipes against the whole cgroup budget, so N concurrent loads each claim
    /// the entire cage. The first B2 wheel wired `apply_lanes()` into the
    /// bootstrap and OOM-killed the 30-table load in 256 MB that 0.57.0 ran
    /// serially in 179 MB. Row stores answer 1; only BigQuery fans out.
    #[test]
    fn bootstrap_loads_stay_serial_for_row_stores() {
        std::env::remove_var("APITAP_CDC_APPLY_LANES");
        let ch = Dest::Ch(ChDest::connect("clickhouse://default:@127.0.0.1:8123/default").unwrap());
        assert_eq!(ch.bootstrap_lanes(), 1, "ClickHouse bootstraps serially");
        assert!(
            ch.apply_lanes() > 1,
            "…while its window apply still overlaps"
        );
    }

    #[test]
    fn bq_bootstrap_lanes_and_budget_denom_stay_bounded_in_256mb() {
        assert_eq!(bq_bootstrap_lanes_for_mem(Some(256 << 20)), 2);
        assert_eq!(bq_bootstrap_lanes_for_mem(Some(512 << 20)), 4);
        assert_eq!(bq_bootstrap_lanes_for_mem(None), 4);
        // Two concurrent BigQuery bootstrap tables must divide the cage budget by 2
        // (and by 4 if one sibling slot group is concurrently draining).
        assert_eq!(bootstrap_budget_denom(2, 0), 2);
        assert_eq!(bootstrap_budget_denom(2, 1), 4);
        assert_eq!(bootstrap_budget_denom(1, 0), 1);
    }

    #[test]
    fn iceberg_apply_lanes_scale_safely_within_256m_cage() {
        assert_eq!(ice_apply_lanes(Some(256 << 20)), 6);
        assert_eq!(ice_apply_lanes(Some(192 << 20)), 4);
        assert_eq!(ice_apply_lanes(Some(128 << 20)), 2);
        assert_eq!(ice_apply_lanes(Some(512 << 20)), 16);
        assert_eq!(ice_apply_lanes(None), 12);
    }

    #[test]
    fn pg_bootstrap_error_omits_rerun_wrapper_when_next_run_sentence_present() {
        let b236 = "postgres: table public.orders changed while being copied. \
                    The destination table was not changed. The next run copies it again.";
        let wrapped = format_pg_bootstrap_error("public.orders", b236);
        assert_eq!(wrapped, format!("log_based: bootstrap of public.orders failed: {b236}"));
        assert!(!wrapped.contains("re-run"), "wrapped={wrapped}");

        let other = "permission denied for table orders";
        let wrapped_other = format_pg_bootstrap_error("public.orders", other);
        assert_eq!(
            wrapped_other,
            "log_based: bootstrap of public.orders failed (group rolled back to no-state; re-run re-bootstraps all): permission denied for table orders"
        );
    }

    #[test]
    fn wal_status_lost_treats_pg_slot_as_unusable_for_iceberg_branch_2c() {
        use crate::logbased::ice_recovery::{
            bootstrap_group_sig, classify_ice_startup, IceEngine, IceMemberState, IceStartupPlan,
        };
        use crate::sink::iceberg::BootstrapPendingMarker;

        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 500, 11, "slot_new").to_json();
        let mk2 = BootstrapPendingMarker::new_pg(&sig, 500, 22, "slot_new").to_json();
        let pending_members = vec![
            IceMemberState {
                dest_table: "t1".into(),
                qualified: "public.t1".into(),
                source_id: "s1".into(),
                watermark: Some(500),
                raw_pending: Some(mk1),
                current_relid: Some(11),
            },
            IceMemberState {
                dest_table: "t2".into(),
                qualified: "public.t2".into(),
                source_id: "s2".into(),
                watermark: Some(500),
                raw_pending: Some(mk2),
                current_relid: Some(22),
            },
        ];

        for lost_status in ["lost", "LOST"] {
            let existing = vec![ExistingSlot {
                name: "slot_new".into(),
                wal_status: Some(lost_status.into()),
            }];
            let (slot_owned, slot_exists) =
                resolve_ice_pg_slot(&existing, "slot_new", "slot_legacy", false);
            assert_eq!(slot_owned, "slot_new");
            assert!(!slot_exists, "wal_status={lost_status} must be unusable");
            let plan = classify_ice_startup(
                &pending_members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned,
                    slot_new: "slot_new".into(),
                    slot_exists,
                },
            );
            assert!(
                matches!(plan, IceStartupPlan::RecoverByRecopy { .. }),
                "wal_status={lost_status} must trigger Branch 2c: {plan:?}"
            );
        }

        for ok_status in [
            Some("reserved"),
            Some("extended"),
            Some("unreserved"),
            None,
        ] {
            let existing = vec![ExistingSlot {
                name: "slot_new".into(),
                wal_status: ok_status.map(str::to_string),
            }];
            let (slot_owned, slot_exists) =
                resolve_ice_pg_slot(&existing, "slot_new", "slot_legacy", false);
            assert_eq!(slot_owned, "slot_new");
            assert!(slot_exists, "wal_status={ok_status:?} must be usable");
            let plan = classify_ice_startup(
                &pending_members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned,
                    slot_new: "slot_new".into(),
                    slot_exists,
                },
            );
            assert_eq!(plan, IceStartupPlan::ResumeAfterPendingBootstrap { lsn: 500 });
        }

        // Healthy live group (no bootstrap-pending marker) with a lost slot stays on Branch 3
        // so the drain surfaces its normal lost-slot error instead of auto-recopying live data.
        let live_members = vec![
            IceMemberState {
                dest_table: "t1".into(),
                qualified: "public.t1".into(),
                source_id: "s1".into(),
                watermark: Some(500),
                raw_pending: None,
                current_relid: Some(11),
            },
            IceMemberState {
                dest_table: "t2".into(),
                qualified: "public.t2".into(),
                source_id: "s2".into(),
                watermark: Some(500),
                raw_pending: None,
                current_relid: Some(22),
            },
        ];
        let existing_lost = vec![ExistingSlot {
            name: "slot_new".into(),
            wal_status: Some("lost".into()),
        }];
        let (slot_owned, slot_exists) =
            resolve_ice_pg_slot(&existing_lost, "slot_new", "slot_legacy", false);
        assert!(!slot_exists);
        assert_eq!(
            classify_ice_startup(
                &live_members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned,
                    slot_new: "slot_new".into(),
                    slot_exists,
                },
            ),
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
    }

    #[test]
    fn bounded_bootstrap_short_circuits_without_dropping_inflight_siblings() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let items = [0usize, 1, 2, 3, 4];
            let started = Arc::new(Mutex::new(Vec::new()));
            let cleaned = Arc::new(Mutex::new(Vec::new()));
            let cancelled = std::sync::atomic::AtomicBool::new(false);
            let outcome = run_bounded_bootstrap(
                &items,
                2,
                |_idx, &id| {
                    let started = started.clone();
                    let cleaned = cleaned.clone();
                    async move {
                        started.lock().unwrap().push(id);
                        if id == 0 {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                            return Err(Error::Transfer("table 0 real failure".into()));
                        }
                        if id == 1 {
                            tokio::time::sleep(Duration::from_millis(60)).await;
                            cleaned.lock().unwrap().push(id);
                            return Err(Error::Transfer(
                                "cancelled: a sibling table bootstrap failed first — its error is the one reported"
                                    .into(),
                            ));
                        }
                        Ok(id)
                    }
                },
                || cancelled.load(std::sync::atomic::Ordering::Acquire),
                || cancelled.store(true, std::sync::atomic::Ordering::Release),
                crate::pipeline::is_bootstrap_sibling_cancel,
            )
            .await;

            match outcome {
                BoundedOutcome::Failed(idx, e) => {
                    assert_eq!(idx, 0);
                    assert_eq!(e.to_string(), "transfer: table 0 real failure");
                }
                _ => panic!("expected Failed(0, real failure)"),
            }
            assert_eq!(*started.lock().unwrap(), vec![0, 1], "tables 2..4 must never start");
            assert_eq!(
                *cleaned.lock().unwrap(),
                vec![1],
                "in-flight sibling future must finish cleanup before returning"
            );
        });
    }

    #[test]
    fn bounded_bootstrap_stops_on_process_exit_after_draining_inflight() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let items = [0usize, 1, 2, 3];
            let started = Arc::new(Mutex::new(Vec::new()));
            let finished = Arc::new(Mutex::new(Vec::new()));
            let ctrl = crate::pipeline::BootstrapCtrl::new();
            let outcome = run_bounded_bootstrap(
                &items,
                2,
                |_idx, &id| {
                    let started = started.clone();
                    let finished = finished.clone();
                    async move {
                        started.lock().unwrap().push(id);
                        if id == 0 {
                            crate::shutdown::request_process_exit();
                        }
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        finished.lock().unwrap().push(id);
                        Ok::<usize, Error>(id)
                    }
                },
                || ctrl.is_cancelled(),
                || ctrl.cancel(),
                crate::pipeline::is_bootstrap_sibling_cancel,
            )
            .await;

            assert!(matches!(outcome, BoundedOutcome::Stopped));
            assert_eq!(*started.lock().unwrap(), vec![0, 1], "tables 2..3 must never start");
            let mut done = finished.lock().unwrap().clone();
            done.sort();
            assert_eq!(done, vec![0, 1], "both in-flight futures must finish cleanly");
        });
    }

    #[test]
    fn bootstrap_ctrl_runs_before_release_strictly_before_marker_release_under_concurrency() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
            let hook_runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let log_hook = log.clone();
            let runs_hook = hook_runs.clone();
            let ctrl = crate::pipeline::BootstrapCtrl::with_before_release(move || async move {
                runs_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                log_hook.lock().unwrap().push("drop_slot_start");
                tokio::time::sleep(Duration::from_millis(40)).await;
                log_hook.lock().unwrap().push("drop_slot_done");
                true
            });

            let c1 = ctrl.clone();
            let c2 = ctrl.clone();
            let l1 = log.clone();
            let l2 = log.clone();
            let t1 = tokio::spawn(async move {
                c1.run_before_release().await;
                l1.lock().unwrap().push("release_marker_1");
            });
            let t2 = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(10)).await;
                c2.run_before_release().await;
                l2.lock().unwrap().push("release_marker_2");
            });
            t1.await.unwrap();
            t2.await.unwrap();

            assert_eq!(hook_runs.load(std::sync::atomic::Ordering::SeqCst), 1);
            let events = log.lock().unwrap().clone();
            assert_eq!(events[0], "drop_slot_start");
            assert_eq!(events[1], "drop_slot_done");
            assert!(events[2..].contains(&"release_marker_1"));
            assert!(events[2..].contains(&"release_marker_2"));
        });
    }

    #[test]
    fn conditional_drop_slot_sql_checks_lsn_inactive_and_timeout() {
        assert_eq!(
            CONDITIONAL_DROP_SLOT_TIMEOUT_SQL,
            "SET LOCAL statement_timeout = '2000ms'"
        );
        assert!(CONDITIONAL_DROP_SLOT_SQL.contains("pg_drop_replication_slot(slot_name)"));
        assert!(CONDITIONAL_DROP_SLOT_SQL.contains("slot_name = $1"));
        assert!(CONDITIONAL_DROP_SLOT_SQL.contains("confirmed_flush_lsn = $2::pg_lsn"));
        assert!(CONDITIONAL_DROP_SLOT_SQL.contains("AND NOT active"));
    }

    #[test]
    fn bootstrap_ctrl_preserves_first_root_cause_over_secondary_snapshot_error() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let ctrl = crate::pipeline::BootstrapCtrl::new();
        ctrl.record_first_err("public.a", "real copy error");
        ctrl.cancel();
        // Sibling table fails later with a secondary snapshot-closed error
        // (or sibling-cancel error) and must NOT overwrite table A's root cause.
        ctrl.record_first_err("public.b", "invalid snapshot identifier");
        ctrl.record_first_err(
            "public.c",
            "cancelled: a sibling table bootstrap failed first — its error is the one reported",
        );
        assert_eq!(
            ctrl.first_err(),
            Some(("public.a".to_string(), "real copy error".to_string()))
        );

        // A sibling-cancel error recorded first must also be ignored.
        let ctrl2 = crate::pipeline::BootstrapCtrl::new();
        ctrl2.record_first_err(
            "public.b",
            "cancelled: a sibling worker failed first — its error is the one reported",
        );
        assert_eq!(ctrl2.first_err(), None);
        ctrl2.record_first_err("public.a", "bigquery quota exceeded");
        assert_eq!(
            ctrl2.first_err(),
            Some(("public.a".to_string(), "bigquery quota exceeded".to_string()))
        );
    }

    #[test]
    fn bootstrap_finish_fenced_wins_over_earlier_normal_error_pg_and_mysql() {
        let ctrl = crate::pipeline::BootstrapCtrl::new();
        let err = pick_bootstrap_finish_error(
            vec![
                Err(Error::Transfer("boom".into())),
                Err(Error::Fenced("superseded by epoch 9".into())),
            ],
            &ctrl,
        )
        .expect("must return error");
        assert!(
            matches!(err, Error::Fenced(ref m) if m.contains("superseded by epoch 9")),
            "expected Fenced to win over earlier normal error, got {err:?}"
        );

        let err2 = crate::logbased::ice_recovery::first_error_prefer_fenced::<()>(vec![
            Err(Error::Transfer("mysql finish boom".into())),
            Err(Error::Fenced("mysql superseded".into())),
        ])
        .expect("must return error");
        assert!(
            matches!(err2, Error::Fenced(ref m) if m.contains("mysql superseded")),
            "expected Fenced to win for mysql results, got {err2:?}"
        );

        let fenced_ctrl = crate::pipeline::BootstrapCtrl::new();
        fenced_ctrl.mark_fenced("keeper detected epoch loss");
        let err3 = pick_bootstrap_finish_error(
            vec![Err(Error::Transfer("secondary".into()))],
            &fenced_ctrl,
        )
        .expect("must return error");
        assert!(
            matches!(err3, Error::Fenced(ref m) if m.contains("keeper detected epoch loss")),
            "expected ctrl.is_fenced() to upgrade error to Fenced, got {err3:?}"
        );
    }

    #[test]
    fn complete_watermarks_fast_path_skips_proof_of_death_wait() {
        use crate::logbased::ice_recovery::{
            bootstrap_group_sig, classify_ice_startup, IceEngine, IceMemberState, IceStartupPlan,
        };
        use crate::sink::iceberg::BootstrapPendingMarker;

        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 700, 11, "slot_new").to_json();
        let mk2 = BootstrapPendingMarker::new_pg(&sig, 700, 22, "slot_new").to_json();
        let members_pending = vec![
            IceMemberState {
                dest_table: "t1".into(),
                qualified: "public.t1".into(),
                source_id: "s1".into(),
                watermark: Some(700),
                raw_pending: Some(mk1),
                current_relid: Some(11),
            },
            IceMemberState {
                dest_table: "t2".into(),
                qualified: "public.t2".into(),
                source_id: "s2".into(),
                watermark: Some(700),
                raw_pending: Some(mk2),
                current_relid: Some(22),
            },
        ];
        assert_eq!(
            classify_ice_startup(
                &members_pending,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_new".into(),
                    slot_new: "slot_new".into(),
                    slot_exists: true,
                },
            ),
            IceStartupPlan::ResumeAfterPendingBootstrap { lsn: 700 }
        );

        let members_clean = vec![
            IceMemberState {
                dest_table: "t1".into(),
                qualified: "public.t1".into(),
                source_id: "s1".into(),
                watermark: Some(700),
                raw_pending: None,
                current_relid: Some(11),
            },
            IceMemberState {
                dest_table: "t2".into(),
                qualified: "public.t2".into(),
                source_id: "s2".into(),
                watermark: Some(700),
                raw_pending: None,
                current_relid: Some(22),
            },
        ];
        assert_eq!(
            classify_ice_startup(
                &members_clean,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_new".into(),
                    slot_new: "slot_new".into(),
                    slot_exists: true,
                },
            ),
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
    }

    #[test]
    fn clear_group_shutdown_grace_bounds_when_exit_already_requested() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            crate::shutdown::request_process_exit();
            let now = Instant::now();
            // Budget helper checks across t = 1.0s, 5.95s, 7.45s, 9.0s.
            crate::shutdown::set_process_exit_at_for_test(now - Duration::from_secs(1));
            let b_early = clear_group_exit_budget();
            assert!(
                b_early > Duration::from_millis(4500) && b_early <= Duration::from_millis(5100),
                "at t=1.0s expected ~5.0s, got {b_early:?}"
            );
            for elapsed_ms in [5950u64, 7450u64, 9000u64] {
                crate::shutdown::set_process_exit_at_for_test(
                    now - Duration::from_millis(elapsed_ms),
                );
                assert_eq!(
                    clear_group_exit_budget(),
                    crate::shutdown::EXIT_FALLBACK_CLEANUP,
                    "clear_group at t={elapsed_ms}ms must get 2s floor"
                );
                if elapsed_ms >= 7450 {
                    assert_eq!(
                        crate::shutdown::exit_cleanup_budget(Duration::from_millis(2500)),
                        crate::shutdown::EXIT_FALLBACK_CLEANUP,
                        "slot/lease/marker at t={elapsed_ms}ms must get 2s floor"
                    );
                }
            }

            // At t = 5.95s, a 100ms rollback completes instead of hitting a 50ms cliff.
            crate::shutdown::set_process_exit_at_for_test(now - Duration::from_millis(5950));
            let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let completed_fut = completed.clone();
            let res = run_clear_group_with_shutdown_grace(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                completed_fut.store(true, std::sync::atomic::Ordering::SeqCst);
            })
            .await;
            assert_eq!(res, Ok(()));
            assert!(completed.load(std::sync::atomic::Ordering::SeqCst));

            // Hung rollback at t = 5.95s still times out cleanly at the 2s floor.
            crate::shutdown::set_process_exit_at_for_test(Instant::now() - Duration::from_millis(5950));
            let t0 = Instant::now();
            let res = run_clear_group_with_shutdown_grace(std::future::pending::<()>()).await;
            assert_eq!(res, Err(()));
            let el = t0.elapsed();
            assert!(
                el >= Duration::from_millis(1800) && el < Duration::from_millis(3500),
                "expected ~2s fallback bound at t=5.95s, got {el:?}"
            );
        });
    }

    #[test]
    fn clear_group_shutdown_grace_aborts_hung_rollback_when_exit_fires_mid_flight() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let started = Arc::new(tokio::sync::Notify::new());
            let s_fut = started.clone();
            let s_trig = started.clone();
            let trigger = tokio::spawn(async move {
                s_trig.notified().await;
                crate::shutdown::request_process_exit();
                crate::shutdown::set_process_exit_at_for_test(
                    Instant::now() - Duration::from_millis(5950),
                );
            });
            let t0 = Instant::now();
            let res = run_clear_group_with_shutdown_grace(async move {
                s_fut.notify_one();
                std::future::pending::<()>().await;
            })
            .await;
            trigger.await.unwrap();
            assert_eq!(res, Err(()));
            let el = t0.elapsed();
            assert!(
                el >= Duration::from_millis(1800) && el < Duration::from_millis(3500),
                "mid-flight process exit must honor 2s floor and still bound rollback: {el:?}"
            );
        });
    }

    #[test]
    fn clear_group_shutdown_grace_completes_normally_without_process_exit() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let completed_fut = completed.clone();
            let res = run_clear_group_with_shutdown_grace(async move {
                tokio::time::sleep(Duration::from_millis(20)).await;
                completed_fut.store(true, std::sync::atomic::Ordering::SeqCst);
            })
            .await;
            assert_eq!(res, Ok(()));
            assert!(completed.load(std::sync::atomic::Ordering::SeqCst));
        });
    }

    #[test]
    fn verify_pg_slot_lsn_sql_and_replacement_detection() {
        assert!(VERIFY_SLOT_LSN_SQL.contains("slot_name = $1"));
        assert!(VERIFY_SLOT_LSN_SQL.contains("confirmed_flush_lsn = $2::pg_lsn"));
        assert!(verify_pg_slot_lsn_matches("slot_a", "0/16B6C50", Some("0/16B6C50")).is_ok());

        let replaced = verify_pg_slot_lsn_matches("slot_a", "0/16B6C50", Some("0/16B6D00"))
            .expect_err("replaced slot with newer LSN must abort without writing watermarks");
        assert!(
            matches!(replaced, Error::Transfer(ref m) if m.contains("confirmed_flush_lsn changed")),
            "expected non-Fenced Error::Transfer, got {replaced:?}"
        );

        let missing = verify_pg_slot_lsn_matches("slot_a", "0/16B6C50", None)
            .expect_err("missing slot must abort without writing watermarks");
        assert!(
            matches!(missing, Error::Transfer(ref m) if m.contains("missing or confirmed_flush_lsn changed")),
            "expected non-Fenced Error::Transfer, got {missing:?}"
        );
    }

    #[test]
    fn verify_pg_slot_lsn_retries_transient_errors_only() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let short_delays = [Duration::from_millis(1), Duration::from_millis(1)];

        rt.block_on(async {
            // 1. Two transient errors followed by a matching LSN recover on attempt 3.
            let calls = Arc::new(AtomicUsize::new(0));
            let c = calls.clone();
            verify_pg_slot_lsn_with_retry("slot_a", "0/16B6C50", &short_delays, || {
                let c = c.clone();
                async move {
                    let n = c.fetch_add(1, Ordering::SeqCst);
                    if n < 2 {
                        Err(sqlx::Error::PoolTimedOut)
                    } else {
                        Ok(Some("0/16B6C50".to_string()))
                    }
                }
            })
            .await
            .expect("transient errors within 3 attempts must recover");
            assert_eq!(calls.load(Ordering::SeqCst), 3);

            // 2. Three consecutive transient errors fail after 3 attempts.
            let calls = Arc::new(AtomicUsize::new(0));
            let c = calls.clone();
            let err = verify_pg_slot_lsn_with_retry("slot_a", "0/16B6C50", &short_delays, || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Err(sqlx::Error::PoolTimedOut)
                }
            })
            .await
            .expect_err("persistent transient errors must fail after 3 attempts");
            assert!(matches!(err, Error::Transfer(_)), "got {err:?}");
            assert_eq!(calls.load(Ordering::SeqCst), 3);

            // 3. Clean Ok(None) (slot missing) fails immediately with zero retries.
            let calls = Arc::new(AtomicUsize::new(0));
            let c = calls.clone();
            let err = verify_pg_slot_lsn_with_retry("slot_a", "0/16B6C50", &short_delays, || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                }
            })
            .await
            .expect_err("missing slot must fail immediately");
            assert!(
                matches!(err, Error::Transfer(ref m) if m.contains("missing or confirmed_flush_lsn changed")),
                "got {err:?}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            // 4. Clean Ok(Some(newer_lsn)) fails immediately with zero retries.
            let calls = Arc::new(AtomicUsize::new(0));
            let c = calls.clone();
            let err = verify_pg_slot_lsn_with_retry("slot_a", "0/16B6C50", &short_delays, || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Some("0/16B6D00".to_string()))
                }
            })
            .await
            .expect_err("LSN mismatch must fail immediately");
            assert!(
                matches!(err, Error::Transfer(ref m) if m.contains("confirmed_flush_lsn changed")),
                "got {err:?}"
            );
            assert_eq!(calls.load(Ordering::SeqCst), 1);

            // 5. Process exit with exhausted budget returns immediately without querying.
            crate::shutdown::request_process_exit();
            crate::shutdown::set_process_exit_at_for_test(
                Instant::now() - crate::shutdown::PROCESS_EXIT_BUDGET - Duration::from_secs(1),
            );
            let calls = Arc::new(AtomicUsize::new(0));
            let c = calls.clone();
            let err = verify_pg_slot_lsn_with_retry("slot_a", "0/16B6C50", &short_delays, || {
                let c = c.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Some("0/16B6C50".to_string()))
                }
            })
            .await
            .expect_err("exhausted process exit budget must cancel verification");
            assert!(matches!(err, Error::Transfer(_)), "got {err:?}");
            assert_eq!(calls.load(Ordering::SeqCst), 0);
        });
    }

    async fn spawn_source_rel_mock_server(
        rows: Vec<(&'static str, &'static str, u32, i64)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let rows_json = serde_json::json!({
            "rows": rows.iter().map(|(dt, sid, oid, ts)| {
                serde_json::json!({"f": [
                    {"v": dt},
                    {"v": sid},
                    {"v": oid.to_string()},
                    {"v": ts.to_string()},
                ]})
            }).collect::<Vec<_>>()
        })
        .to_string();
        let num_rows = rows.len().to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let rows_json = rows_json.clone();
                let num_rows = num_rows.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let first = req.lines().next().unwrap_or("");
                    let (status, body) = if first.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                        ("200 OK", rows_json.clone())
                    } else if first.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        ("200 OK", format!(r#"{{"numRows":"{num_rows}"}}"#))
                    } else {
                        ("404 Not Found", "{}".to_string())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (base, handle)
    }

    #[tokio::test]
    async fn dest_bq_check_source_rels_refuses_recreated_oid() {
        let (base, srv) = spawn_source_rel_mock_server(vec![("orders", "src1", 16384, 1_000)]).await;
        let conn = crate::sink::bigquery::BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        let dest = Dest::Bq(crate::logbased::dest_bq::BqDest::mock_for_test(conn));
        let ctxs = vec![TableCtx {
            table_arg: "public.orders".into(),
            qualified: "public.orders".into(),
            dest_table: "orders".into(),
            pk_cols: vec!["id".into()],
            source_id: "src1".into(),
            relid: 16999,
        }];
        let err = check_source_rels(&dest, &ctxs, false)
            .await
            .expect_err("recreated oid must be refused");
        srv.abort();
        assert!(matches!(err, Error::InvalidInput(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("relation oids 16384 and 16999"), "got: {msg}");
        assert!(msg.contains("clear its _apitap_state row and run again"), "got: {msg}");
    }

    #[tokio::test]
    async fn dest_bq_changelog_recreated_table_uses_safe_history_message() {
        // Direct helper check.
        let direct = recreated_for_dest(
            "public.orders",
            "orders",
            16384,
            16999,
            ChangelogDest::BigQuery,
        );
        assert!(matches!(direct, Error::InvalidInput(_)));
        let dm = direct.to_string();
        assert!(dm.len() < 1000, "len={}: {dm}", dm.len());
        assert!(dm.contains("relation oids 16384 and 16999"), "{dm}");
        assert!(dm.contains("safe"), "{dm}");
        assert!(dm.contains("replaces the existing change history"), "{dm}");
        assert!(dm.contains("another BigQuery dataset"), "{dm}");
        assert!(dm.contains("removed via Edit"), "{dm}");
        assert!(!dm.contains("clear its _apitap_state row"), "{dm}");

        // End-to-end check_source_rels(..., true) with Dest::Bq.
        let (base, srv) = spawn_source_rel_mock_server(vec![("orders", "src1", 16384, 1_000)]).await;
        let conn = crate::sink::bigquery::BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        let dest = Dest::Bq(crate::logbased::dest_bq::BqDest::mock_for_test(conn));
        let ctxs = vec![TableCtx {
            table_arg: "public.orders".into(),
            qualified: "public.orders".into(),
            dest_table: "orders".into(),
            pk_cols: vec!["id".into()],
            source_id: "src1".into(),
            relid: 16999,
        }];
        let err = check_source_rels(&dest, &ctxs, true)
            .await
            .expect_err("recreated changelog oid must be refused");
        srv.abort();
        let msg = err.to_string();
        assert!(msg.contains("safe"), "{msg}");
        assert!(msg.contains("replaces the existing change history"), "{msg}");
        assert!(msg.contains("another BigQuery dataset"), "{msg}");
        assert!(msg.contains("removed via Edit"), "{msg}");
        assert!(!msg.contains("clear its _apitap_state row"), "{msg}");
    }

    #[test]
    fn dest_bq_changelog_publication_missing_member_uses_safe_history_message() {
        let bq = publication_missing_member_error("pub_1", "public.orders", ChangelogDest::BigQuery);
        assert!(matches!(bq, Error::Transfer(_)), "got {bq:?}");
        let bm = bq.to_string();
        assert!(bm.contains("dropped and recreated"), "{bm}");
        assert!(bm.contains("removed from the publication"), "{bm}");
        assert!(bm.contains("safe"), "{bm}");
        assert!(bm.contains("replaces the existing change history"), "{bm}");
        assert!(bm.contains("another BigQuery dataset"), "{bm}");
        assert!(bm.contains("removed via Edit"), "{bm}");
        assert!(!bm.contains("_apitap_state"), "{bm}");

        let legacy = publication_missing_member_error("pub_1", "public.orders", ChangelogDest::None);
        assert!(matches!(legacy, Error::Transfer(_)), "got {legacy:?}");
        let lm = legacy.to_string();
        assert!(
            lm.contains(
                "Re-bootstrap it: clear its _apitap_state row (and, for a group, the group's rows and slot)"
            ),
            "{lm}"
        );
    }

    #[test]
    fn non_iceberg_group_finish_is_all_or_nothing_with_slot_order() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // Scenario A: >= 4s remaining after slow 2nd finish -> all 3 written, slot kept.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let ev = Arc::new(Mutex::new(Vec::<String>::new()));
            let ev_f = ev.clone();
            let ev_c = ev.clone();
            let ev_s = ev.clone();
            let res = finish_non_iceberg_members(
                3,
                1,
                |idx| {
                    let ev = ev_f.clone();
                    async move {
                        if idx == 1 {
                            tokio::time::sleep(Duration::from_millis(15)).await;
                            crate::shutdown::request_process_exit();
                        }
                        ev.lock().unwrap().push(format!("finish_{idx}"));
                        Ok(())
                    }
                },
                |count| {
                    let ev = ev_c.clone();
                    async move { ev.lock().unwrap().push(format!("rollback_{count}")); true }
                },
                || async move { ev_s.lock().unwrap().push("drop_slot".into()); },
            ).await;
            assert!(res.is_ok());
            assert_eq!(*ev.lock().unwrap(), vec!["finish_0", "finish_1", "finish_2"]);
        });
        // Scenario B: < 4s remaining after slow 2nd finish -> 3rd skipped, rollback 0..2 then drop_slot.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let ev = Arc::new(Mutex::new(Vec::<String>::new()));
            let ev_f = ev.clone();
            let ev_c = ev.clone();
            let ev_s = ev.clone();
            let res = finish_non_iceberg_members(
                3,
                1,
                |idx| {
                    let ev = ev_f.clone();
                    async move {
                        if idx == 1 {
                            crate::shutdown::request_process_exit();
                            crate::shutdown::set_process_exit_at_for_test(Instant::now() - Duration::from_secs(5));
                        }
                        ev.lock().unwrap().push(format!("finish_{idx}"));
                        Ok(())
                    }
                },
                |count| {
                    let ev = ev_c.clone();
                    async move { ev.lock().unwrap().push(format!("clear_{count}")); true }
                },
                || async move { ev_s.lock().unwrap().push("drop_slot".into()); },
            ).await;
            assert!(res.is_err());
            assert_eq!(*ev.lock().unwrap(), vec!["finish_0", "finish_1", "clear_2", "drop_slot"]);
        });
        // Scenario C: rollback fails during process exit -> slot MUST NOT be dropped.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let ev = Arc::new(Mutex::new(Vec::<String>::new()));
            let ev_f = ev.clone();
            let ev_c = ev.clone();
            let ev_s = ev.clone();
            let res = finish_non_iceberg_members(
                3,
                1,
                |idx| {
                    let ev = ev_f.clone();
                    async move {
                        if idx == 1 {
                            crate::shutdown::request_process_exit();
                            crate::shutdown::set_process_exit_at_for_test(Instant::now() - Duration::from_secs(5));
                        }
                        ev.lock().unwrap().push(format!("finish_{idx}"));
                        Ok(())
                    }
                },
                |count| {
                    let ev = ev_c.clone();
                    async move { ev.lock().unwrap().push(format!("clear_fail_{count}")); false }
                },
                || async move { ev_s.lock().unwrap().push("drop_slot".into()); },
            ).await;
            assert!(res.is_err());
            let got = ev.lock().unwrap().clone();
            assert_eq!(got, vec!["finish_0", "finish_1", "clear_fail_2"]);
        });
        // Scenario D: concurrent normal path (concurrency = 2, 4 tables).
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let max_active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let res = finish_non_iceberg_members(
                4,
                2,
                |_idx| {
                    let active = active.clone();
                    let max_active = max_active.clone();
                    async move {
                        let cur = active.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                        max_active.fetch_max(cur, std::sync::atomic::Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        active.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    }
                },
                |_count| async move { true },
                || async move {},
            )
            .await;
            assert!(res.is_ok());
            assert_eq!(max_active.load(std::sync::atomic::Ordering::SeqCst), 2);
        });
        // Scenario E: concurrent exit mid-group waits for in-flight members, skips unstarted.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let ev = Arc::new(Mutex::new(Vec::<String>::new()));
            let ev_f = ev.clone();
            let ev_c = ev.clone();
            let ev_s = ev.clone();
            let res = finish_non_iceberg_members(
                4,
                2,
                |idx| {
                    let ev = ev_f.clone();
                    async move {
                        if idx == 0 {
                            crate::shutdown::request_process_exit();
                            crate::shutdown::set_process_exit_at_for_test(
                                Instant::now() - Duration::from_secs(5),
                            );
                        } else if idx == 1 {
                            tokio::time::sleep(Duration::from_millis(30)).await;
                        }
                        ev.lock().unwrap().push(format!("finish_{idx}"));
                        Ok(())
                    }
                },
                |count| {
                    let ev = ev_c.clone();
                    async move {
                        ev.lock().unwrap().push(format!("clear_{count}"));
                        true
                    }
                },
                || async move {
                    ev_s.lock().unwrap().push("drop_slot".into());
                },
            )
            .await;
            assert!(res.is_err());
            let got = ev.lock().unwrap().clone();
            assert!(got.contains(&"finish_0".to_string()), "{got:?}");
            assert!(got.contains(&"finish_1".to_string()), "{got:?}");
            assert!(!got.iter().any(|x| x == "finish_2" || x == "finish_3"), "{got:?}");
            assert_eq!(&got[got.len() - 2..], &["clear_2", "drop_slot"]);
        });
        // Scenario F (QA #6): non-exit error with failed rollback still drops PG slot.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let ev = Arc::new(Mutex::new(Vec::<String>::new()));
            let ev_f = ev.clone();
            let ev_c = ev.clone();
            let ev_s = ev.clone();
            let res = finish_non_iceberg_members(
                3,
                2,
                |idx| {
                    let ev = ev_f.clone();
                    async move {
                        if idx == 0 {
                            return Err(Error::Transfer("boom".into()));
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        ev.lock().unwrap().push(format!("finish_{idx}"));
                        Ok(())
                    }
                },
                |count| {
                    let ev = ev_c.clone();
                    async move {
                        ev.lock().unwrap().push(format!("clear_fail_{count}"));
                        false
                    }
                },
                || async move {
                    ev_s.lock().unwrap().push("drop_slot".into());
                },
            )
            .await;
            assert!(res.is_err());
            let got = ev.lock().unwrap().clone();
            assert_eq!(got, vec!["finish_1", "clear_fail_2", "drop_slot"]);
        });
    }

    #[test]
    fn publication_missing_with_state_refuses_non_changelog_with_ordered_steps() {
        let err = publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders", "public.items"],
            &["public.orders", "public.items"],
            true,
            false,
            ChangelogDest::None,
        )
        .expect("missing publication with saved state must be refused");
        assert!(matches!(err, Error::Transfer(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("apitap_pub_1"), "{msg}");
        assert!(msg.contains("public.orders, public.items"), "{msg}");
        assert!(msg.contains("Postgres 18"), "{msg}");
        assert!(
            msg.contains(
                "CREATE PUBLICATION \"apitap_pub_1\" FOR TABLE ONLY \"public\".\"orders\", ONLY \"public\".\"items\" WITH (publish_via_partition_root = true);"
            ),
            "{msg}"
        );
        assert!(msg.contains("publish_generated_columns = stored"), "{msg}");
        assert!(
            msg.contains("Resync all on ClickHouse/Iceberg"),
            "{msg}"
        );
        let p1 = msg.find("Step 1: Pause the pipeline FIRST.").expect("Step 1");
        let p2 = msg
            .find("Step 2: Recreate the publication with the SQL below")
            .expect("Step 2");
        let p3 = msg
            .find("Step 3: Wait for any source transactions that were already open when the publication was recreated to finish.")
            .expect("Step 3");
        let p4 = msg
            .find("Step 4: Resync every table in this slot (or Resync all on ClickHouse/Iceberg).")
            .expect("Step 4");
        let p5 = msg.find("Step 5: Resume the pipeline.").expect("Step 5");
        let p_tables = msg
            .find("Tables (2): public.orders, public.items.")
            .expect("Tables");
        let p_sql = msg.find("SQL: `CREATE PUBLICATION").expect("SQL");
        assert!(
            p1 < p2 && p2 < p3 && p3 < p4 && p4 < p5 && p5 < p_tables && p_tables < p_sql,
            "{msg}"
        );

        let gen_err = publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &["public.orders"],
            true,
            true,
            ChangelogDest::None,
        )
        .expect("missing publication with gencols and saved state must be refused");
        let gm = gen_err.to_string();
        assert!(
            gm.contains(
                "CREATE PUBLICATION \"apitap_pub_1\" FOR TABLE ONLY \"public\".\"orders\" WITH (publish_via_partition_root = true, publish_generated_columns = stored);"
            ),
            "{gm}"
        );
    }

    #[test]
    fn publication_missing_with_state_bq_changelog_uses_safe_history_message() {
        let err = publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &["public.orders"],
            true,
            false,
            ChangelogDest::BigQuery,
        )
        .expect("missing publication with saved state must be refused for BQ changelog");
        assert!(matches!(err, Error::Transfer(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("safe"), "{msg}");
        assert!(msg.contains("BigQuery"), "{msg}");
        assert!(msg.contains("replaces the existing change history"), "{msg}");
        assert!(msg.contains("another BigQuery dataset"), "{msg}");
        assert!(msg.contains("Edit"), "{msg}");
        assert!(msg.contains("public.orders"), "{msg}");
        assert!(!msg.contains("_apitap_state"), "{msg}");
        assert!(!msg.contains("Step 4: Resync"), "{msg}");
        assert!(
            msg.find("Do not run Resync or re-bootstrap").unwrap()
                < msg.find("Tables in this slot (1): public.orders.").unwrap(),
            "{msg}"
        );
    }

    #[test]
    fn publication_missing_with_state_allows_fresh_bootstrap_when_drained_empty() {
        assert!(publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &[],
            true,
            false,
            ChangelogDest::None,
        )
        .is_none());
        assert!(publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &[],
            true,
            true,
            ChangelogDest::BigQuery,
        )
        .is_none());
        assert!(publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &[],
            true,
            true,
            ChangelogDest::ClickHouse,
        )
        .is_none());
    }

    async fn spawn_ch_source_rel_mock_server(relid: u32) -> (String, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("clickhouse://127.0.0.1:{port}/testdb");
        let resp_body = format!("{relid}\n");
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let resp_body = resp_body.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    let header_end;
                    loop {
                        let Ok(n) = sock.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                    let hdr = String::from_utf8_lossy(&buf[..header_end]).to_string();
                    let content_len: usize = hdr
                        .lines()
                        .find_map(|l| {
                            let (k, v) = l.split_once(':')?;
                            k.eq_ignore_ascii_case("content-length")
                                .then(|| v.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    while buf.len() < header_end + content_len {
                        let Ok(n) = sock.read(&mut tmp).await else {
                            return;
                        };
                        if n == 0 {
                            break;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                    }
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                    let _ = sock.shutdown().await;
                });
            }
        });
        (url, handle)
    }

    #[test]
    fn changelog_dest_classifies_clickhouse_and_bigquery_only_when_changelog_true() {
        let ch = Dest::Ch(ChDest::connect("clickhouse://default:@127.0.0.1:8123/default").unwrap());
        let conn = crate::sink::bigquery::BqConn::mock_for_test(
            "http://127.0.0.1:1".into(),
            "proj",
            "ds",
            Some("US".into()),
        );
        let bq = Dest::Bq(crate::logbased::dest_bq::BqDest::mock_for_test(conn));
        assert_eq!(ChangelogDest::from_dest(&ch, true), ChangelogDest::ClickHouse);
        assert_eq!(ChangelogDest::from_dest(&ch, false), ChangelogDest::None);
        assert_eq!(ChangelogDest::from_dest(&bq, true), ChangelogDest::BigQuery);
        assert_eq!(ChangelogDest::from_dest(&bq, false), ChangelogDest::None);
    }

    #[tokio::test]
    async fn dest_ch_changelog_recreated_table_uses_safe_history_message() {
        let direct = recreated_for_dest(
            "public.orders",
            "orders",
            16384,
            16999,
            ChangelogDest::ClickHouse,
        );
        assert!(matches!(direct, Error::InvalidInput(_)), "got {direct:?}");
        let dm = direct.to_string();
        assert!(dm.len() < 1000, "len={}: {dm}", dm.len());
        assert!(dm.contains("relation oids 16384 and 16999"), "{dm}");
        assert!(dm.contains("safe"), "{dm}");
        assert!(dm.contains("replaces the existing change history"), "{dm}");
        assert!(dm.contains("another ClickHouse table or database"), "{dm}");
        assert!(dm.contains("removed via Edit"), "{dm}");
        assert!(!dm.contains("_apitap_state"), "{dm}");

        let replica = recreated_for_dest(
            "public.orders",
            "orders",
            16384,
            16999,
            ChangelogDest::None,
        );
        assert!(
            replica
                .to_string()
                .contains("clear its _apitap_state row and run again"),
            "{replica}"
        );

        let (url, srv) = spawn_ch_source_rel_mock_server(16384).await;
        let dest = Dest::Ch(ChDest::connect(&url).unwrap());
        let ctxs = vec![TableCtx {
            table_arg: "public.orders".into(),
            qualified: "public.orders".into(),
            dest_table: "orders".into(),
            pk_cols: vec!["id".into()],
            source_id: "src1".into(),
            relid: 16999,
        }];
        let err = check_source_rels(&dest, &ctxs, true)
            .await
            .expect_err("recreated CH changelog oid must be refused");
        let msg = err.to_string();
        assert!(msg.contains("safe"), "{msg}");
        assert!(msg.contains("replaces the existing change history"), "{msg}");
        assert!(msg.contains("another ClickHouse table or database"), "{msg}");
        assert!(msg.contains("removed via Edit"), "{msg}");
        assert!(!msg.contains("_apitap_state"), "{msg}");

        let rep_err = check_source_rels(&dest, &ctxs, false)
            .await
            .expect_err("recreated CH replica oid must be refused");
        srv.abort();
        let rep_msg = rep_err.to_string();
        assert!(
            rep_msg.contains("clear its _apitap_state row and run again"),
            "{rep_msg}"
        );
    }

    #[test]
    fn dest_ch_changelog_publication_errors_use_safe_history_message() {
        let missing_state = publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &["public.orders"],
            true,
            false,
            ChangelogDest::ClickHouse,
        )
        .expect("missing publication with state must be refused for CH changelog");
        assert!(matches!(missing_state, Error::Transfer(_)));
        let sm = missing_state.to_string();
        assert!(sm.contains("safe"), "{sm}");
        assert!(sm.contains("ClickHouse"), "{sm}");
        assert!(sm.contains("replaces the existing change history"), "{sm}");
        assert!(sm.contains("another ClickHouse table or database"), "{sm}");
        assert!(sm.contains("Edit"), "{sm}");
        assert!(!sm.contains("_apitap_state"), "{sm}");
        assert!(!sm.contains("Step 4: Resync"), "{sm}");

        let missing_state_rep = publication_missing_with_state_error(
            "apitap_pub_1",
            &["public.orders"],
            &["public.orders"],
            true,
            false,
            ChangelogDest::None,
        )
        .expect("missing publication with state must be refused for replica");
        let srm = missing_state_rep.to_string();
        assert!(srm.contains("Step 1: Pause the pipeline FIRST."), "{srm}");
        assert!(srm.contains("Step 5: Resume the pipeline."), "{srm}");

        let missing_member = publication_missing_member_error(
            "pub_1",
            "public.orders",
            ChangelogDest::ClickHouse,
        );
        assert!(matches!(missing_member, Error::Transfer(_)));
        let mm = missing_member.to_string();
        assert!(mm.len() < 1000, "len={}: {mm}", mm.len());
        assert!(mm.contains("safe"), "{mm}");
        assert!(mm.contains("ClickHouse"), "{mm}");
        assert!(mm.contains("replaces the existing change history"), "{mm}");
        assert!(mm.contains("another ClickHouse table or database"), "{mm}");
        assert!(mm.contains("removed via Edit"), "{mm}");
        assert!(!mm.contains("_apitap_state"), "{mm}");

        let missing_member_rep =
            publication_missing_member_error("pub_1", "public.orders", ChangelogDest::None);
        assert!(
            missing_member_rep.to_string().contains(
                "Re-bootstrap it: clear its _apitap_state row (and, for a group, the group's rows and slot)"
            ),
            "{missing_member_rep}"
        );

        let gencols_ch =
            publication_missing_gencols_error("pub_1", ChangelogDest::ClickHouse);
        assert!(matches!(gencols_ch, Error::InvalidInput(_)));
        let gcm = gencols_ch.to_string();
        assert!(gcm.len() < 1000, "len={}: {gcm}", gcm.len());
        assert!(gcm.contains("safe"), "{gcm}");
        assert!(gcm.contains("ClickHouse"), "{gcm}");
        assert!(gcm.contains("replaces the existing change history"), "{gcm}");
        assert!(gcm.contains("another ClickHouse table or database"), "{gcm}");
        assert!(gcm.contains("publish_generated_columns = stored"), "{gcm}");
        assert!(!gcm.contains("_apitap_state"), "{gcm}");

        let gencols_bq =
            publication_missing_gencols_error("pub_1", ChangelogDest::BigQuery);
        assert!(matches!(gencols_bq, Error::InvalidInput(_)));
        let gbm = gencols_bq.to_string();
        assert!(gbm.len() < 1000, "len={}: {gbm}", gbm.len());
        assert!(gbm.contains("safe"), "{gbm}");
        assert!(gbm.contains("BigQuery"), "{gbm}");
        assert!(gbm.contains("replaces the existing change history"), "{gbm}");
        assert!(gbm.contains("another BigQuery dataset"), "{gbm}");
        assert!(gbm.contains("publish_generated_columns = stored"), "{gbm}");
        assert!(!gbm.contains("_apitap_state"), "{gbm}");

        let gencols_rep = publication_missing_gencols_error("pub_1", ChangelogDest::None);
        assert!(matches!(gencols_rep, Error::InvalidInput(_)));
        assert_eq!(
            gencols_rep.to_string(),
            "invalid input: log_based: publication pub_1 does not publish generated columns, \
             so the changes it already carried left them stale at the destination. \
             Re-bootstrap: clear the pipeline's _apitap_state rows, drop the slot and \
             DROP PUBLICATION pub_1; the next run creates it with \
             publish_generated_columns = stored"
        );
    }

    #[test]
    fn publication_missing_with_state_three_tier_budget_for_9_20_50_normal_and_long_tables() {
        let slot_group_prefix = |tables: &[&str]| -> String {
            format!(
                "slot group ({}, {} and {} more) failed: ",
                tables[0],
                tables[1],
                tables.len() - 2
            )
        };
        let step3 = "Step 3: Wait for any source transactions that were already open when the publication was recreated to finish.";

        // Case 1: 9 normal tables — Tier 1 (full list + full SQL, no log line).
        let n9: Vec<String> = (1..=9).map(|i| format!("public.orders_{i:02}")).collect();
        let r9: Vec<&str> = n9.iter().map(String::as_str).collect();
        let (m9, l9) = format_publication_missing_with_state(
            "apitap_pub_1",
            &r9,
            &r9,
            true,
            false,
            ChangelogDest::None,
        )
        .expect("9-table B128 error");
        assert!(l9.is_none(), "9 normal tables must stay in Tier 1: {l9:?}");
        assert!(m9.len() <= B128_MSG_BUDGET_CHARS, "len={}: {m9}", m9.len());
        assert!(
            slot_group_prefix(&r9).len() + m9.len() <= 2000,
            "wrapped len={}: {m9}",
            slot_group_prefix(&r9).len() + m9.len()
        );
        for t in &r9 {
            assert!(m9.contains(t), "missing {t}: {m9}");
        }
        assert!(m9.contains("ONLY \"public\".\"orders_01\""), "{m9}");
        assert!(m9.contains("ONLY \"public\".\"orders_09\""), "{m9}");
        assert!(!m9.contains("ONLY ..."), "{m9}");
        let p1 = m9.find("Step 1: Pause the pipeline FIRST.").unwrap();
        let p2 = m9.find("Step 2: Recreate the publication with the SQL below").unwrap();
        let p3 = m9.find(step3).unwrap();
        let p4 = m9.find("Step 4: Resync every table in this slot").unwrap();
        let p5 = m9.find("Step 5: Resume the pipeline.").unwrap();
        let pt = m9.find("Tables (9):").unwrap();
        let ps = m9.find("SQL: `CREATE PUBLICATION").unwrap();
        assert!(p1 < p2 && p2 < p3 && p3 < p4 && p4 < p5 && p5 < pt && pt < ps, "{m9}");

        // Case 2: 20 normal tables — full list for both replica and changelog.
        let n20: Vec<String> = (1..=20).map(|i| format!("public.orders_{i:02}")).collect();
        let r20: Vec<&str> = n20.iter().map(String::as_str).collect();
        let (m20, _l20) = format_publication_missing_with_state(
            "apitap_pub_1",
            &r20,
            &r20,
            true,
            false,
            ChangelogDest::None,
        )
        .expect("20-table replica B128 error");
        assert!(m20.len() <= B128_MSG_BUDGET_CHARS, "len={}: {m20}", m20.len());
        assert!(
            slot_group_prefix(&r20).len() + m20.len() <= 2000,
            "wrapped len={}: {m20}",
            slot_group_prefix(&r20).len() + m20.len()
        );
        for t in &r20 {
            assert!(m20.contains(t), "missing {t}: {m20}");
        }
        assert!(m20.find("Step 5: Resume the pipeline.").unwrap() < m20.find("Tables (20):").unwrap());
        assert!(m20.contains(step3), "{m20}");
        for dest in [ChangelogDest::BigQuery, ChangelogDest::ClickHouse] {
            let (cl20, cl20_log) = format_publication_missing_with_state(
                "apitap_pub_1",
                &r20,
                &r20,
                true,
                false,
                dest,
            )
            .expect("20-table changelog B128 error");
            assert!(cl20_log.is_none(), "20-table changelog must stay in Tier 1: {cl20_log:?}");
            assert!(cl20.len() <= B128_MSG_BUDGET_CHARS, "len={}: {cl20}", cl20.len());
            assert!(slot_group_prefix(&r20).len() + cl20.len() <= 2000);
            assert!(!cl20.contains("_apitap_state"), "{cl20}");
            assert!(!cl20.contains("CREATE PUBLICATION"), "{cl20}");
            for t in &r20 {
                assert!(cl20.contains(t), "missing {t}: {cl20}");
            }
            assert!(
                cl20.find("Do not run Resync or re-bootstrap").unwrap()
                    < cl20.find("Tables in this slot (20):").unwrap(),
                "{cl20}"
            );
        }

        // Case 3: 50 normal tables (~16 chars each) — Tier 2 (all 50 tables inline, summarized ONLY SQL, full SQL logged).
        let n50: Vec<String> = (1..=50).map(|i| format!("public.orders_{i:02}")).collect();
        let r50: Vec<&str> = n50.iter().map(String::as_str).collect();
        let (m50, l50) = format_publication_missing_with_state(
            "apitap_pub_1",
            &r50,
            &r50,
            true,
            false,
            ChangelogDest::None,
        )
        .expect("50-table normal replica B128 error");
        assert!(m50.len() <= B128_MSG_BUDGET_CHARS, "len={}: {m50}", m50.len());
        assert!(
            slot_group_prefix(&r50).len() + m50.len() <= 2000,
            "wrapped len={}: {m50}",
            slot_group_prefix(&r50).len() + m50.len()
        );
        for t in &r50 {
            assert!(m50.contains(t), "missing {t}: {m50}");
        }
        assert!(m50.contains("Step 4: Resync every table in this slot"), "{m50}");
        assert!(m50.contains(step3), "{m50}");
        assert!(
            m50.find("Step 5: Resume the pipeline.").unwrap() < m50.find("Tables (50):").unwrap(),
            "{m50}"
        );
        assert!(
            m50.contains(
                "CREATE PUBLICATION \"apitap_pub_1\" FOR TABLE ONLY \"public\".\"orders_01\", ONLY ... (all 50 tables in this slot) WITH (publish_via_partition_root = true);"
            ),
            "{m50}"
        );
        assert!(!m50.contains("<all 50 tables"), "{m50}");
        let log50 = l50.expect("Tier 2 must emit full SQL for agent logs");
        assert!(log50.starts_with("[apitap]"), "{log50}");
        assert!(log50.contains("ONLY \"public\".\"orders_01\""), "{log50}");
        assert!(log50.contains("ONLY \"public\".\"orders_50\""), "{log50}");

        // Case 4: 50 long-named tables — Tier 3 (no partial list, Step 4 says "of this pipeline", full list + SQL logged).
        let long50: Vec<String> = (1..=50)
            .map(|i| format!("analytics_warehouse.customer_subscription_events_{i:02}"))
            .collect();
        let rl50: Vec<&str> = long50.iter().map(String::as_str).collect();
        let (ml50, ll50) = format_publication_missing_with_state(
            "apitap_pub_1",
            &rl50,
            &rl50,
            true,
            false,
            ChangelogDest::None,
        )
        .expect("50-long-table replica B128 error");
        assert!(ml50.len() <= B128_MSG_BUDGET_CHARS, "len={}: {ml50}", ml50.len());
        assert!(
            slot_group_prefix(&rl50).len() + ml50.len() <= 2000,
            "wrapped len={}: {ml50}",
            slot_group_prefix(&rl50).len() + ml50.len()
        );
        assert!(ml50.contains(step3), "{ml50}");
        assert!(ml50.contains("Step 4: Resync every table of this pipeline"), "{ml50}");
        assert!(!ml50.contains("Resync every table in this slot"), "{ml50}");
        assert!(
            ml50.contains("Tables in this slot: 50 tables (see agent logs for the full list and complete SQL)."),
            "{ml50}"
        );
        assert!(ml50.contains("agent logs"), "{ml50}");
        assert!(
            ml50.find("Step 5: Resume the pipeline.").unwrap()
                < ml50.find("Tables in this slot: 50 tables").unwrap(),
            "{ml50}"
        );
        assert!(
            ml50.contains(
                "CREATE PUBLICATION \"apitap_pub_1\" FOR TABLE ONLY \"analytics_warehouse\".\"customer_subscription_events_01\", ONLY ... (all 50 tables in this slot) WITH (publish_via_partition_root = true);"
            ),
            "{ml50}"
        );
        for i in 2..=50 {
            assert!(
                !ml50.contains(&format!("customer_subscription_events_{i:02}")),
                "Tier 3 must not leak partial table list: {ml50}"
            );
        }
        let log_l50 = ll50.expect("Tier 3 must emit full table list and SQL for agent logs");
        assert!(log_l50.starts_with("[apitap]"), "{log_l50}");
        for t in &rl50 {
            assert!(log_l50.contains(t), "log missing {t}");
        }
        assert!(
            log_l50.contains("ONLY \"analytics_warehouse\".\"customer_subscription_events_50\""),
            "{log_l50}"
        );

        for dest in [ChangelogDest::BigQuery, ChangelogDest::ClickHouse] {
            let (cl50, cl50_log) = format_publication_missing_with_state(
                "apitap_pub_1",
                &rl50,
                &rl50,
                true,
                false,
                dest,
            )
            .expect("50-long-table changelog B128 error");
            assert!(cl50.len() <= B128_MSG_BUDGET_CHARS, "len={}: {cl50}", cl50.len());
            assert!(slot_group_prefix(&rl50).len() + cl50.len() <= 2000);
            assert!(!cl50.contains("_apitap_state"), "{cl50}");
            assert!(!cl50.contains("CREATE PUBLICATION"), "{cl50}");
            assert!(
                cl50.contains("Tables in this slot: 50 tables (see agent logs for the full list)."),
                "{cl50}"
            );
            assert!(
                cl50.find("Do not run Resync or re-bootstrap").unwrap()
                    < cl50.find("Tables in this slot: 50 tables").unwrap(),
                "{cl50}"
            );
            for t in &rl50 {
                assert!(!cl50.contains(t), "Tier 3 changelog must not show partial list: {cl50}");
            }
            let clog = cl50_log.expect("Tier 3 changelog must emit full table list for agent logs");
            assert!(clog.starts_with("[apitap]"), "{clog}");
            for t in &rl50 {
                assert!(clog.contains(t), "changelog log missing {t}");
            }
        }
    }

    #[test]
    fn b354_other_slots_report_filters_known_slots_and_warns_before_drop_sql() {
        // Default TransferOptions stays empty (100% backwards compatible).
        assert!(TransferOptions::default().known_pg_slots.is_empty());

        let rows = vec![
            ("apitap_sibling_a".to_string(), Some(1024)),
            ("apitap_sibling_b".to_string(), Some(2048)),
            ("apitap_SIBLING_A".to_string(), Some(4096)),
            ("apitap_orphan_1".to_string(), Some(8192)),
            ("apitap_orphan_neg".to_string(), Some(-5)),
            ("apitap_orphan_none".to_string(), None),
        ];
        let known = vec![
            "apitap_sibling_a".to_string(),
            "apitap_sibling_b".to_string(),
        ];

        // Sibling slots are filtered out with case-exact match; unknown slots remain.
        let filtered = filter_unknown_other_slots(rows.clone(), &known);
        assert_eq!(
            filtered,
            vec![
                ("apitap_SIBLING_A".to_string(), 4096),
                ("apitap_orphan_1".to_string(), 8192),
                ("apitap_orphan_neg".to_string(), 0),
                ("apitap_orphan_none".to_string(), 0),
            ]
        );

        // Empty known_pg_slots keeps all rows (backwards compatible).
        let unfiltered = filter_unknown_other_slots(rows, &[]);
        assert_eq!(unfiltered.len(), 6);
        assert_eq!(unfiltered[0], ("apitap_sibling_a".to_string(), 1024));

        // Note for an unknown inactive slot warns BEFORE the drop SQL that inactive != unused.
        let note = format_other_slot_note("apitap_orphan_1", 10 * 1024 * 1024);
        assert!(note.contains("apitap_orphan_1"), "{note}");
        assert!(note.contains("inactive does NOT mean unused"), "{note}");
        assert!(note.contains("schedule"), "{note}");
        assert!(note.contains("verify that no other pipeline, agent, or destination uses"), "{note}");
        let warn_pos = note
            .find("inactive does NOT mean unused")
            .expect("must warn that inactive != unused");
        let drop_pos = note
            .find("SELECT pg_drop_replication_slot('apitap_orphan_1'); DROP PUBLICATION apitap_orphan_1_pub;")
            .expect("must include drop SQL");
        assert!(
            warn_pos < drop_pos,
            "caution must precede drop SQL: {note}"
        );
    }
}
