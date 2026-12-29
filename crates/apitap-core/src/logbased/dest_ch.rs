//! log_based apply into ClickHouse.
//!
//! ClickHouse has no multi-statement transactions, so the WINDOW is the
//! atom instead: the apply order (truncate → clear keys → plain insert →
//! residue → state row LAST) makes replaying the same window idempotent —
//! the delete phase clears every key the insert phase lands, so a crash
//! between insert and state write converges on the re-run, exactly like the
//! slot re-drain does. Deletes are lightweight `DELETE FROM` joined against
//! a key table (synchronous on the issuing replica by default).
//!
//! And no row lock, so no fence to hold: every statement that writes carries
//! its own ownership predicate instead (`store::owner_pred` — this run's lease
//! row exists, is not collected, and has more than half its TTL left, measured
//! against a deadline pinned for the unit so the fence never reopens inside
//! it), and is bounded server-side to that same half. An evicted drain lands
//! at most the one statement already executing; its watermark INSERT then
//! writes no row, and the drain stops. Every statement that reaches the server is in
//! `mod store`; the apply bodies write through the `ChUnit` they are handed.

use crate::error::{Error, Result};
use crate::lease::Watermark;
use crate::logbased::changelog::Changes;
use crate::logbased::collapse::{Collapsed, ResidueOp};
use crate::logbased::replay::{Ask, MarkerRow, Memo, ReplayPlan, WindowId};
use crate::logbased::rowtext::{
    ch_key_literal, render_ch_key, render_ch_key_binary, render_ch_key_rb, render_ch_row,
    render_ch_row_binary_as_text, render_ch_row_cells, render_ch_row_cells_binary,
    render_ch_row_rb, render_ch_value, row_key_refs, row_key_refs_cells, tsv_unescape,
};
use crate::logbased::window::TableWindow;
use crate::sink::clickhouse::{ch_ident, ch_str};
use crate::wire::pgoutput::Cell;

pub(crate) use store::{ChStore, ChUnit};

use crate::naming::STATE_CURSOR_LSN as STATE_CURSOR;

// ── changelog mode (`changelog=true`) ───────────────────────────────────────
// The destination stops being a replica and becomes an append-only audit trail:
// every captured operation is INSERTed with the meta columns below, nothing is
// ever updated or deleted, and `<table>__current` derives the current state.
// ClickHouse is built for exactly this shape — no mutations, no part rewrites.
/// The changelog append's intent marker — see `ChStore::ensure_pending_table`.
/// The bare name lives in `naming` so table discovery excludes it along with
/// `_apitap_state`; this is only its quoted spelling.
const PENDING: &str = "`_apitap_cdc_pending`";
/// The residue journal (MASTER review M-13): a masked update or re-key on
/// ClickHouse is readback → DELETE → INSERT, three statements with no
/// transaction. The patched row is journalled first, so a run that dies
/// between the DELETE and the INSERT leaves the row recoverable: the replay
/// finds the destination row gone and re-inserts the journalled image
/// instead of wedging ("row missing… replay out of order?") or, for a
/// re-key, silently skipping the move.
const JOURNAL: &str = "`_apitap_residue_journal`";
const _: () = assert!(matches!(
    crate::naming::RESIDUE_JOURNAL_TABLE.as_bytes(),
    b"_apitap_residue_journal"
));
const _: () = assert!(
    // A rename that forgot the other half would make apitap replicate its own
    // bookkeeping out of a ClickHouse source.
    matches!(
        crate::naming::CDC_PENDING_TABLE.as_bytes(),
        b"_apitap_cdc_pending"
    )
);

pub(crate) const CL_OP: &str = "_apitap_op";
pub(crate) const CL_LSN: &str = "_apitap_lsn";
pub(crate) const CL_SEQ: &str = "_apitap_seq";
pub(crate) const CL_AT: &str = "_apitap_at";
/// The op stamped on rows the BOOTSTRAP loaded: they were never observed as
/// change events, they are the baseline the log starts from. Explicit rather
/// than NULL — `NULL != 'D'` is NULL in SQL, which would silently drop every
/// baseline row out of the `__current` view.
pub(crate) const CL_BASELINE: &str = "B";

pub(crate) struct ChDest {
    store: ChStore,
    /// What this run knows of each changelog table's stamps (`Memo`).
    memo: Memo,
    /// A changelog table's plan between its apply and its unit's close: the
    /// memo learns a marker only once the unit that wrote it closed.
    staged: std::sync::Mutex<std::collections::HashMap<(String, String), ReplayPlan>>,
}

impl ChDest {
    pub(crate) fn connect(url: &str) -> Result<Self> {
        Ok(Self {
            store: ChStore::connect(url)?,
            memo: Memo::default(),
            staged: Default::default(),
        })
    }

    /// The store: the lease, the guard and the units a run's tenure takes.
    pub(crate) fn store(&self) -> &ChStore {
        &self.store
    }

    /// Default the created table's ORDER BY to the PK so the per-window
    /// key-join delete probes the sorting key instead of scanning, and publish
    /// an empty target when the source starts with 0 rows (same D4 rule as
    /// BigQuery, restricted in `ChSink` to when the destination does not exist).
    pub(crate) fn tweak_bootstrap_opts(&self, o2: &mut crate::TransferOptions, pk_cols: &[String]) {
        o2.publish_empty = true;
        if o2.order_by.is_none() {
            // Quoted: a key is a column name, whatever MySQL or Postgres
            // allow in one (R1).
            o2.order_by = Some(
                pk_cols
                    .iter()
                    .map(|c| ch_ident(c))
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }
    }

    /// The drain's watermark, through the one verdict both lanes share.
    pub(crate) async fn read_state(
        &self,
        dest_table: &str,
        source_id: &str,
    ) -> Result<Option<crate::naming::CdcWatermark>> {
        crate::naming::cdc_watermark(
            dest_table,
            self.store.read_state(dest_table, source_id).await?,
        )
    }

    pub(crate) async fn user_columns(&self, dest_table: &str) -> Result<Option<Vec<String>>> {
        let cols = self.store.columns(dest_table).await?;
        let names: Vec<String> = cols
            .into_iter()
            .map(|(n, _)| n)
            .filter(|n| !n.starts_with("_apitap_"))
            .collect();
        Ok((!names.is_empty()).then_some(names))
    }

    pub(crate) async fn validate_changelog_ddl(
        &self,
        dest_table: &str,
        partition_by: Option<&str>,
        order_by: Option<&str>,
    ) -> Result<()> {
        self.store
            .validate_changelog_ddl(dest_table, partition_by, order_by)
            .await
    }

    pub(crate) async fn precheck_mode(&self, dest_table: &str, changelog: bool) -> Result<()> {
        self.store.precheck_mode(dest_table, changelog).await
    }

    /// After a replica bootstrap, inside the unit whose close writes the state
    /// row: drop the scratch names older releases left untokenized.
    ///
    /// It no longer ALTERs anything. It used to add the tombstone pair to ANY
    /// Replacing-family destination, and a user's own
    /// `ReplacingMergeTree(updated_at)` then took the insert-only path, where
    /// a delete is a tombstone row its engine never reads: deletes never
    /// applied (MASTER M-26). A table whose engine names the pair got the
    /// columns at CREATE already — the engine cannot reference them otherwise.
    pub(crate) async fn bootstrap_finish(
        &self,
        u: &mut ChUnit<'_>,
        dest_table: &str,
    ) -> Result<()> {
        u.drop_legacy_scratch(dest_table).await?;
        Ok(())
    }

    /// changelog=true, once, right after the bootstrap's bulk load: rebuild the
    /// table as an append-only changelog and stamp the loaded rows `B`.
    ///
    /// It has to be a REBUILD, not an `ALTER … ADD COLUMN`: ClickHouse cannot
    /// change a table's PARTITION BY after creation, and the changelog wants a
    /// time partition it can drop for retention. Doing it here also fixes the
    /// baseline rows properly — they get a real op, the slot's LSN and the
    /// bootstrap time instead of NULLs, so nothing downstream has to reason
    /// about NULL ops or NULL partitions.
    ///
    /// Data columns become Nullable on the way: a `D` record carries only the
    /// key and a `T` carries no row at all, so partial rows are inherent to a
    /// changelog.
    ///
    /// The table's `_apitap_cdc_pending` rows go in the same unit (brief
    /// R-B2): they describe the stream the bootstrap replaced, and a marker
    /// past the new stream's start would refuse every window as a rewind.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn changelog_bootstrap_finish(
        &self,
        u: &mut ChUnit<'_>,
        dest_table: &str,
        source_id: &str,
        pk_cols: &[String],
        lsn: u64,
        partition_by: Option<&str>,
        order_by: Option<&str>,
    ) -> Result<()> {
        self.memo.forget(dest_table, source_id);
        // The rebuild below EXCHANGEs the destination table itself — on a
        // cluster that would swap it on ONE node. Refused first, and strictly:
        // APITAP_CH_CDC_ALLOW_REPLICATED lets the APPLY ride a fixed node, but
        // the rebuild would still swap the user's Replicated table for a
        // node-local MergeTree there (P2).
        u.refuse_clustered(dest_table).await?;
        u.refuse_replicated_rebuild(dest_table).await?;
        u.drop_legacy_scratch(dest_table).await?;
        // Already a changelog (a re-bootstrap of a table we own)? Leave it.
        //
        // "Already" means ALL FOUR meta columns, never just `_apitap_op`: a
        // source table that legitimately owns a column by that name would
        // otherwise skip the rebuild here and then fail on every window
        // forever, with the slot pinning WAL the whole time.
        let has = u
            .read(&format!(
                "SELECT count() FROM system.columns WHERE database = currentDatabase() \
                 AND table = '{t}' AND name IN ('{a}', '{b}', '{c}', '{d}')",
                t = ch_str(dest_table),
                a = ch_str(CL_OP),
                b = ch_str(CL_LSN),
                c = ch_str(CL_SEQ),
                d = ch_str(CL_AT),
            ))
            .await?;
        match has.trim() {
            "0" => {}
            "4" => return u.clear_pending_owned(dest_table, source_id).await,
            n => {
                return Err(Error::InvalidInput(format!(
                    "log_based changelog: ClickHouse target {dest_table} already has {n} of \
                     the four reserved changelog columns ({CL_OP}, {CL_LSN}, {CL_SEQ}, \
                     {CL_AT}) — a source column is colliding with them. Rename it at the \
                     source or alias it in a view"
                )))
            }
        }

        // Existing columns, in order, so the rebuild can widen them to Nullable.
        let cols = u.columns(dest_table).await?;
        if cols.is_empty() {
            return Err(Error::Transfer(format!(
                "log_based changelog: ClickHouse table {dest_table} has no columns — \
                 the bootstrap must run first"
            )));
        }
        let part = ch_partition_expr(partition_by);
        let order = order_by.map(str::to_string).unwrap_or_else(|| {
            let mut k: Vec<String> = pk_cols.iter().map(|c| ch_ident(c)).collect();
            k.push(CL_LSN.to_string());
            k.push(CL_SEQ.to_string());
            k.join(", ")
        });
        let sel = cols
            .iter()
            .map(|(n, ty)| {
                let q = ch_ident(n);
                match cl_nullable(ty) {
                    Some(w) => format!("CAST({q} AS {w}) AS {q}"),
                    None => q,
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        let sel = format!(
            "{sel}, CAST('{op}' AS String) AS {CL_OP}, CAST({lsn} AS UInt64) AS {CL_LSN}, \
             CAST(0 AS UInt32) AS {CL_SEQ}, now64(3) AS {CL_AT}",
            op = ch_str(CL_BASELINE),
        );
        u.changelog_rebuild(dest_table, &sel, &part, &order).await?;
        u.current_view(dest_table, pk_cols).await?;
        // After the rebuild, never before it: the copy is unfenced and may
        // outlast the unit's pin, and the swap's fresh pin is only fresh while
        // no owned statement ran ahead of it in the unit (`ChUnit::keep`).
        u.clear_pending_owned(dest_table, source_id).await
    }

    /// changelog=true apply — see `apply_changelog_unit`. The plan waits in
    /// `staged` for the unit's close (`settle`).
    pub(crate) async fn apply_changelog(
        &self,
        u: &mut ChUnit<'_>,
        dest_table: &str,
        w: Option<&TableWindow<Changes>>,
        id: &WindowId,
        source_id: &str,
    ) -> Result<(u64, Watermark)> {
        let (n, mark, plan) =
            apply_changelog_unit(u, &self.memo, dest_table, w, id, source_id).await?;
        self.staged
            .lock()
            .unwrap()
            .insert((dest_table.to_string(), source_id.to_string()), plan);
        Ok((n, mark))
    }

    /// The unit that held this table's window is closed: `ok` when it
    /// committed. Only then does the memo take the marker the window wrote
    /// (brief §0 L14); any failure, the apply's or the close's, makes the
    /// table unknown again, and its next window probes.
    pub(crate) fn settle(&self, dest_table: &str, source_id: &str, ok: bool) {
        let key = (dest_table.to_string(), source_id.to_string());
        let plan = self.staged.lock().unwrap().remove(&key);
        match (ok, plan) {
            (true, Some(p)) => self.memo.committed(dest_table, source_id, &p),
            (true, None) => {}
            (false, _) => self.memo.forget(dest_table, source_id),
        }
    }

    /// Apply one collapsed window. The state is written LAST, by the unit's
    /// close — a re-run of the same window is idempotent (see module docs).
    pub(crate) async fn apply(
        &self,
        u: &mut ChUnit<'_>,
        dest_table: &str,
        w: Option<&TableWindow<Collapsed>>,
        id: &WindowId,
        source_id: &str,
        binary: bool,
    ) -> Result<(u64, Watermark)> {
        apply_unit(u, dest_table, w, id, source_id, binary).await
    }
}

/// `<table>__current`: the current state derived from the log.
///
/// Three things it has to get right, in this order:
/// 1. **TRUNCATE.** A `T` record means everything logged before it is gone,
///    so the view first drops every row at or below the newest `T`.
/// 2. **Latest version per key.** Ordering is the PAIR `(lsn, seq)`, never
///    `lsn` alone: one window stamps one LSN on every row it lands, so `seq`
///    is what orders events inside a window.
/// 3. **Deletes.** A key whose newest record is `D` is gone — filtered AFTER
///    the pick, not before, or the delete would be skipped and the previous
///    version would resurrect.
///
/// Baseline (`B`) rows carry the slot's consistent-point LSN, so any later
/// change outranks them.
fn current_view_sql(dest_table: &str, pk_cols: &[String]) -> String {
    let keys = pk_cols
        .iter()
        .map(|c| ch_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let view = ch_ident(&format!("{dest_table}__current"));
    let t = ch_ident(dest_table);
    format!(
        "CREATE OR REPLACE VIEW {view} AS SELECT * FROM ( \
           SELECT * FROM {t} \
           WHERE ({CL_LSN}, {CL_SEQ}) > ( \
             SELECT ifNull(max(({CL_LSN}, {CL_SEQ})), (toUInt64(0), toUInt32(0))) \
             FROM {t} WHERE {CL_OP} = '{tr}' \
           ) \
           ORDER BY {CL_LSN} DESC, {CL_SEQ} DESC, {CL_OP} = '{base}' ASC \
           LIMIT 1 BY {keys} \
         ) WHERE {CL_OP} != '{del}'",
        tr = ch_str("T"),
        del = ch_str("D"),
        // The tie-break, and it became load-bearing in 0.56.0: a window is
        // stamped with the watermark it was drained FROM, and the FIRST window
        // after a bootstrap starts exactly where the baseline snapshot was
        // taken. So a baseline row and that window's first event for the same
        // key can carry the identical (lsn, seq) — every baseline row is
        // written with seq 0 — and without this the winner of that tie is
        // arbitrary. A real change always outranks the snapshot it changed.
        base = ch_str(CL_BASELINE),
    )
}

/// The rows that were in the log before the window `plan` appends: every row
/// at an earlier stamp, and at its own stamp the baseline and the rows below
/// its seq base (another writer's, which R1 numbers above). What sits at the
/// stamp from the base up is this window's own earlier attempt.
fn before_window(plan: &ReplayPlan) -> String {
    format!(
        "({CL_LSN} < {s} OR ({CL_LSN} = {s} AND ({CL_SEQ} < {b} OR {CL_OP} = '{base}')))",
        s = plan.stamp(),
        b = plan.seq_base(),
        base = ch_str(CL_BASELINE),
    )
}

/// One readback per window: what every masked column held BEFORE this window,
/// for every key that needs one — `<table>__current`'s three rules over the
/// rows `before_window` keeps.
///
/// Not the view itself: a replay reads back after its own earlier attempt
/// landed, and the view shows that attempt. A re-key's `D` half hides the old
/// key's row there, so its `U` half — resumed past the prefix that landed, or
/// resolved again by a longer replay — found no cell to carry and failed
/// "torn" on every run: the table's watermark, and every group sibling's,
/// never moved again. A masked update followed in the window by a `D` or `T`
/// of its key did the same. The window's own events are the carry's
/// (`Changes::resolve_masked`); the destination only has to answer for what
/// came before them. Filtered by key first, so this probes the sorting key
/// rather than scanning the log; the `T` bound reads only `T` rows.
///
/// The keys go out in chunks: every key predicate is written twice (the
/// WHERE and the slot multiIf), and one statement for a window of ~7,000
/// masked int keys passed ClickHouse's max_query_size (256 KiB): "Max query
/// size exceeded" before anything was appended, on every replay of the same
/// window (deep review D1).
#[allow(clippy::too_many_arguments)]
async fn read_base(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    pk_cols: &[String],
    pk_oids: &[u32],
    keys: &[crate::logbased::changelog::CKey],
    cols: &[usize],
    wal_cols: &[String],
    plan: &ReplayPlan,
) -> Result<std::collections::HashMap<crate::logbased::changelog::CKey, Vec<Option<bytes::Bytes>>>>
{
    let mut preds = Vec::with_capacity(keys.len());
    let mut tuples = Vec::with_capacity(keys.len());
    for k in keys {
        preds.push(format!("({})", key_pred(pk_cols, k, pk_oids, false)?));
        let lits = key_literals(k, pk_oids, false)?;
        tuples.push(if lits.len() == 1 {
            lits.into_iter().next().unwrap_or_default()
        } else {
            format!("({})", lits.join(", "))
        });
    }
    // What one key costs in the statement: its predicate in the multiIf,
    // its tuple in the IN list, its slot index, and the joiners.
    let lens: Vec<usize> = preds
        .iter()
        .zip(&tuples)
        .enumerate()
        .map(|(i, (p, t))| p.len() + t.len() + i.to_string().len() + 8)
        .collect();
    let mut out = std::collections::HashMap::with_capacity(keys.len());
    for r in chunk_by_bytes(&lens, READBACK_PRED_BYTES, READBACK_KEYS) {
        let part = read_base_chunk(
            u,
            dest_table,
            pk_cols,
            &keys[r.clone()],
            &preds[r.clone()],
            &tuples[r],
            cols,
            wal_cols,
            plan,
        )
        .await?;
        out.extend(part);
    }
    Ok(out)
}

/// Keys per readback statement. The slot multiIf costs (matched rows x
/// branches): 4,000 keys took 1.7 s per statement where 1,000 keep it small.
const READBACK_KEYS: usize = 1000;

/// Key bytes per readback statement, counted as the SQL they become: well
/// under the 256 KiB max_query_size default, with room for the fixed SQL.
const READBACK_PRED_BYTES: usize = 160 << 10;

/// Consecutive index ranges whose summed lengths stay within `cap` and that
/// hold at most `max_items`; an item longer than `cap` gets a range of its
/// own. Empty input, no ranges.
fn chunk_by_bytes(lens: &[usize], cap: usize, max_items: usize) -> Vec<std::ops::Range<usize>> {
    let mut out = Vec::new();
    let (mut start, mut sum) = (0, 0);
    for (i, &n) in lens.iter().enumerate() {
        if i > start && (sum + n > cap || i - start >= max_items) {
            out.push(start..i);
            (start, sum) = (i, 0);
        }
        sum += n;
    }
    if start < lens.len() {
        out.push(start..lens.len());
    }
    out
}

#[allow(clippy::too_many_arguments)]
async fn read_base_chunk(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    pk_cols: &[String],
    keys: &[crate::logbased::changelog::CKey],
    preds: &[String],
    tuples: &[String],
    cols: &[usize],
    wal_cols: &[String],
    plan: &ReplayPlan,
) -> Result<std::collections::HashMap<crate::logbased::changelog::CKey, Vec<Option<bytes::Bytes>>>>
{
    let t = ch_ident(dest_table);
    let key_list = pk_cols
        .iter()
        .map(|c| ch_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    // Rows meet the requested keys by SLOT, never by text (as BigQuery's
    // readback does): each answer carries the index of the predicate it
    // matched, and the map is keyed by the REQUESTED key. Keyed by the key
    // columns as ClickHouse renders them, a NUMERIC `1.50` (CH: `1.5`), a
    // timestamptz or a bool key never met the WAL text it was asked for:
    // the masked update was refused torn on every run and the lane stuck
    // (MASTER M-27).
    let slot = format!(
        "multiIf({}, -1)",
        preds
            .iter()
            .enumerate()
            .map(|(i, p)| format!("{p}, {i}"))
            .collect::<Vec<_>>()
            .join(", ")
    );
    let sel = std::iter::once(slot)
        .chain(cols.iter().map(|&i| ch_ident(&wal_cols[i])))
        .collect::<Vec<_>>()
        .join(", ");
    let pre = before_window(plan);
    let body = u
        .read(&format!(
            "SELECT {sel} FROM ( \
               SELECT * FROM {t} \
               WHERE ({keys}) AND {pre} \
                 AND ({CL_LSN}, {CL_SEQ}) > ( \
                   SELECT ifNull(max(({CL_LSN}, {CL_SEQ})), (toUInt64(0), toUInt32(0))) \
                   FROM {t} WHERE {CL_OP} = '{tr}' AND {pre} \
                 ) \
               ORDER BY {CL_LSN} DESC, {CL_SEQ} DESC, {CL_OP} = '{base}' ASC \
               LIMIT 1 BY {key_list} \
             ) WHERE {CL_OP} != '{del}' FORMAT TabSeparated",
            // IN, not an OR of the predicates: the set is converted to the
            // key columns' types (the same equality), and a 4,000-term OR
            // took 37 s to analyse where the IN list takes 1.7 s (D1).
            keys = format!(
                "{} IN ({})",
                if pk_cols.len() == 1 {
                    key_list.clone()
                } else {
                    format!("({key_list})")
                },
                tuples.join(", ")
            ),
            tr = ch_str("T"),
            del = ch_str("D"),
            base = ch_str(CL_BASELINE),
        ))
        .await?;
    let mut out = std::collections::HashMap::with_capacity(keys.len());
    for line in body.lines().filter(|l| !l.is_empty()) {
        let f: Vec<&str> = line.split('\t').collect();
        if f.len() != 1 + cols.len() {
            return Err(Error::Transfer(
                "log_based changelog: masked readback column count mismatch".into(),
            ));
        }
        let key = f[0]
            .parse::<usize>()
            .ok()
            .and_then(|i| keys.get(i))
            .ok_or_else(|| {
                Error::Transfer(format!(
                    "log_based changelog: masked readback slot '{}' matches no requested key",
                    f[0]
                ))
            })?;
        let vals = f[1..]
            .iter()
            .map(|x| tsv_unescape(x).map(bytes::Bytes::from))
            .collect();
        out.insert(key.clone(), vals);
    }
    Ok(out)
}

/// One write of a changelog window, in the only order they run: the trim,
/// the marker, the rows. The watermark is not a step — the unit's close
/// writes it — and the marker is never after the rows: a replay can only
/// count what landed at a stamp against a marker that was there first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChStep {
    /// Delete this stamp's non-baseline rows with `_apitap_seq >=` this.
    Trim(u32),
    Mark(MarkerRow),
    Append,
}

fn changelog_steps(plan: &ReplayPlan) -> Vec<ChStep> {
    let mut v = Vec::with_capacity(3);
    v.extend(plan.trim_from().map(ChStep::Trim));
    v.extend(plan.marker().map(ChStep::Mark));
    if !plan.to_append().is_empty() {
        v.push(ChStep::Append);
    }
    v
}

/// The plan for this table's share of the window: ask the memo, read what it
/// asks for (the first window of a run probes; a replay, or a start another
/// writer's rows reach, counts the stamp), then `replay_plan`.
async fn plan_of(
    u: &mut ChUnit<'_>,
    memo: &Memo,
    dest_table: &str,
    source_id: &str,
    id: &WindowId,
    events: usize,
) -> Result<ReplayPlan> {
    let mut ask = memo.ask(dest_table, source_id, id);
    if ask == Ask::Probe {
        let (pending, ceiling) = u.probe(dest_table, source_id).await?;
        memo.probed(dest_table, source_id, pending, ceiling);
        ask = memo.ask(dest_table, source_id, id);
    }
    let f = match ask {
        Ask::Facts { base } => Some(u.facts(dest_table, id.start(), base).await?),
        Ask::Nothing | Ask::Probe => None,
    };
    memo.plan(dest_table, source_id, f.as_ref(), id, events)
}

/// changelog=true apply: ONE plain INSERT of the window's operations, plus —
/// only on a replay — one DELETE of rows at its own stamp.
///
/// No delete-set, no key table, no TRUNCATE: the log's parts are rewritten
/// only when a replay trims them.
///
/// **Replay.** The INSERT and the watermark are two round-trips and ClickHouse
/// has no transaction to hold them together, so a window CAN be re-drained
/// after its rows landed: the process dies in between, or a sibling table in
/// the same group fails its apply and the next run restarts from the group
/// minimum. The stamp is the window's START, the one position a re-drain
/// reproduces, so `(lsn, seq)` is an event's identity; `_apitap_cdc_pending`
/// records each attempt (start, seq base, end, events) before its rows; and
/// `replay_plan` decides from both what this attempt trims, marks and
/// appends. After it, the stamp holds exactly this window's events, each once
/// (brief §2.B §4 D1-D2).
async fn apply_changelog_unit(
    u: &mut ChUnit<'_>,
    memo: &Memo,
    dest_table: &str,
    w: Option<&TableWindow<Changes>>,
    id: &WindowId,
    source_id: &str,
) -> Result<(u64, Watermark, ReplayPlan)> {
    // Memoized no-op in steady state; here so no window ever writes to a
    // table that turned Replicated under us mid-run.
    u.refuse_clustered(dest_table).await?;
    if let Some(w) = w {
        for name in w.layout().cols() {
            if matches!(name.as_str(), CL_OP | CL_LSN | CL_SEQ | CL_AT) {
                return Err(Error::InvalidInput(format!(
                    "log_based changelog: source column '{name}' collides with a reserved \
                     changelog column — rename it at the source or alias it in a view"
                )));
            }
        }
    }
    // A member this window does not carry still runs the rule: an earlier
    // attempt at this start may have appended rows for it.
    let events = w.map_or(0, |w| w.body().events.len());
    let plan = plan_of(u, memo, dest_table, source_id, id, events).await?;
    let rows = w.map_or(0, |w| w.body().count);
    let mark = Watermark::Set {
        table: dest_table.to_string(),
        source_id: source_id.to_string(),
        lsn: plan.watermark(),
        rows,
    };
    for step in changelog_steps(&plan) {
        match step {
            ChStep::Trim(from) => u.trim_owned(dest_table, plan.stamp(), from).await?,
            ChStep::Mark(m) => u.mark_pending_owned(dest_table, source_id, &m).await?,
            ChStep::Append => {
                let w = w.ok_or_else(|| {
                    Error::Transfer(format!(
                        "log_based: {dest_table}: internal: rows to append from no window"
                    ))
                })?;
                let (cols, buf) = changelog_body(u, dest_table, w, &plan).await?;
                u.insert_owned(dest_table, &cols, buf).await?;
            }
        }
    }
    Ok((rows, mark, plan))
}

/// The TabSeparated rows `plan` appends, and their column list.
///
/// The masked readback asks for the rows before this window (`read_base`),
/// never for what an earlier attempt of it appended: those are this window's
/// own events, and a cell read from one of them would be a LATER value of the
/// row — or, behind a re-key's `D` half, no row at all.
async fn changelog_body(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    w: &TableWindow<Changes>,
    plan: &ReplayPlan,
) -> Result<(Vec<String>, Vec<u8>)> {
    let (c, l) = (w.body(), w.layout());
    let (wal_cols, oids) = (l.cols(), l.oids());
    // Unchanged-TOAST cells must be rebuilt before anything is written —
    // writing them as NULL would silently blank the column for every reader of
    // `__current`. Costs one extra query per window, and only when the window
    // actually carries a masked cell.
    let patched = if c.masked {
        let (keys, cols) = c.mask_plan();
        let base = if keys.is_empty() || cols.is_empty() {
            std::collections::HashMap::new()
        } else {
            read_base(
                u,
                dest_table,
                l.key_cols(),
                &l.key_oids(),
                &keys,
                &cols,
                wal_cols,
                plan,
            )
            .await?
        };
        c.resolve_masked(&cols, &base)?
    } else {
        std::collections::HashMap::new()
    };

    let cols: Vec<String> = wal_cols
        .iter()
        .cloned()
        .chain([CL_OP, CL_LSN, CL_SEQ, CL_AT].map(String::from))
        .collect();
    // The stamp is the window's START: see the replay note above.
    let stamp = plan.stamp().to_string();
    // ONE `_apitap_at` for the window. It is the PARTITION/retention key, never
    // an ordering key — `(lsn, seq)` orders. Sent explicitly rather than left to
    // a default: the rebuild materialised `_apitap_at` as a plain column, so a
    // NULL would land as the epoch and pile the whole log into a 1970 partition.
    let at = chrono::Utc::now()
        .format("%Y-%m-%d %H:%M:%S%.3f")
        .to_string();
    let mut buf = Vec::with_capacity(4 << 20);
    let range = plan.to_append();
    for (i, ev) in c
        .events
        .iter()
        .enumerate()
        .take(range.end)
        .skip(range.start)
    {
        match patched.get(&i).or(ev.row.as_ref()) {
            // A delete's old image carries the key and NULLs elsewhere — that
            // IS the delete record, so it renders like any row.
            Some(row) => render_ch_row_trim(row, oids, wal_cols.len(), &mut buf)?,
            // TRUNCATE has no row: every data column is \N.
            None => {
                for k in 0..wal_cols.len() {
                    if k > 0 {
                        buf.push(b'\t');
                    }
                    buf.extend_from_slice(b"\\N");
                }
            }
        }
        buf.push(b'\t');
        buf.extend_from_slice(ev.op.code().as_bytes());
        buf.push(b'\t');
        buf.extend_from_slice(stamp.as_bytes());
        buf.push(b'\t');
        buf.extend_from_slice(itoa::Buffer::new().format(plan.seq_of(i)).as_bytes());
        buf.push(b'\t');
        buf.extend_from_slice(at.as_bytes());
        buf.push(b'\n');
    }
    Ok((cols, buf))
}

/// Apply one collapsed window through the unit, and name the watermark its
/// close writes. A window with no traffic for this table writes nothing but
/// that mark. Columns, types and keys are the window's own layout.
async fn apply_unit(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    w: Option<&TableWindow<Collapsed>>,
    id: &WindowId,
    source_id: &str,
    binary: bool,
) -> Result<(u64, Watermark)> {
    let set = |rows: u64| Watermark::Set {
        table: dest_table.to_string(),
        source_id: source_id.to_string(),
        lsn: id.end(),
        rows,
    };
    // Where a window's apply time goes (APITAP_DEBUG): phase timers, one
    // line per window. Off by default; a couple of `Instant::now()` when on.
    let dbg = std::env::var("APITAP_DEBUG").is_ok();
    let t0 = std::time::Instant::now();
    // Before the window's first DDL: a table that turned Replicated mid-run.
    u.refuse_clustered(dest_table).await?;
    let Some(w) = w else {
        // Foreign-table traffic only: nothing for our table, still advance.
        return Ok((0, set(0)));
    };
    let (c, l) = (w.body(), w.layout());
    let (wal_cols, oids, pk_cols, pk_idx) = (l.cols(), l.oids(), l.key_cols(), l.key_idx());
    let ft = ch_ident(dest_table);
    let pk_oids = l.key_oids();
    let pklist = pk_cols
        .iter()
        .map(|k| ch_ident(k))
        .collect::<Vec<_>>()
        .join(", ");

    // P4: a binary stream's cells are pgoutput send-format bytes. When every
    // column of the PHYSICAL destination table maps to a RowBinary type, the
    // bodies go out as RowBinary — no text render, no escaping, and the
    // wire carries typed values instead of their text spellings. Any unmapped
    // column keeps the whole table on the TSV path.
    let col_types = u.column_types(dest_table).await?;
    let rb_types: Option<Vec<(crate::wire::rowbinary::RbType, bool)>> = if binary {
        rb_types_for(wal_cols, &col_types, oids)
    } else {
        None
    };
    let pk_rb_types: Option<Vec<(crate::wire::rowbinary::RbType, bool)>> = if rb_types.is_some() {
        rb_types_for(pk_cols, &col_types, &pk_oids)
    } else {
        None
    };
    // MySQL binlog lane (!binary, all oids == 0): encode canonical text cells
    // directly into RowBinary (skips TSV escaping on client and TSV parsing on
    // ClickHouse; any exotic value falls back cleanly to TSV for that batch).
    let is_mysql_text = !binary && !oids.is_empty() && oids.iter().all(|&o| o == 0);
    let text_rb_types: Option<Vec<(TextRb, bool)>> = if is_mysql_text {
        text_rb_types_for(wal_cols, &col_types)
    } else {
        None
    };
    let pk_text_rb_types: Option<Vec<(TextRb, bool)>> = if text_rb_types.is_some() {
        text_rb_types_for(pk_cols, &col_types)
    } else {
        None
    };

    if c.truncate {
        u.clear_owned(dest_table).await?;
    }
    let t_trunc = t0.elapsed();

    // Clear the delete-set ∪ every upsert key first, so the insert phase is a
    // plain bulk INSERT (same move as the pg apply). The keys go through a
    // per-run key table, and its DELETE is deliberately a subquery rather
    // than an inlined IN-list: measured on the 25.8 destination with the
    // real ownership predicate and 5,000 keys, the key-table form ran
    // 20 ms / 209 statements per second (8 lanes) where the inlined list ran
    // 66 ms / 77 per second — ClickHouse's constant-list DELETE evaluates far
    // worse than the join against a small table, and the gap is why the
    // inlining experiment was reverted (benchmarks/cdc-steady-30t-0.58.md).
    // Slice 3 (design §14): a Replacing-family destination takes the
    // tombstone path for the bulk — no key table, no DELETE; the ordered
    // residue tail below stays as-is (it deletes before it inserts, so no
    // same-version tie can arise).
    let insert_only = u.insert_only(dest_table, pk_cols).await;
    // The table has the tombstone shape even where the apply is general (its
    // sorting key is not the key, D9): 0.62.x wrote versions and tombstones
    // into it, so a readback must take the newest live version, as the
    // tombstone path does. Without FINAL it read an arbitrary one and could
    // re-land a stale TOAST value (deep review 2, N2). A key the general path
    // has rewritten keeps only its new row, so FINAL is right for both.
    let versioned = insert_only || u.tombstone_shape(dest_table).await;
    // Whether this apply is a replay (an attempt at this window journalled
    // already): asked once, before the bulk, which it now shapes.
    let replay = !c.residue.is_empty() && u.journal_live(dest_table, id.start()).await?;
    // The residue tail in sets (W1 round P, L6): on an insert-only table's
    // first attempt the tail's keys leave the bulk phase, the tail runs in
    // memory (one readback for every key it needs, in batches), and its
    // final images land as one INSERT, each key's newest version once: no
    // per-key DELETE (400-440 ms each with its lease check), no per-op
    // readback. A replay keeps the serial path its journal rules describe.
    let batched = insert_only && !c.residue.is_empty() && !replay;
    let rkeys: std::collections::HashSet<Vec<Vec<u8>>> = if batched { residue_keys(&c.residue, pk_idx) } else { Default::default() };
    // The images the bulk would have landed for the tail's keys (None: its
    // tombstone): the tail starts from them.
    let mut tail_start: std::collections::HashMap<Vec<Vec<u8>>, Option<Vec<Cell>>> = std::collections::HashMap::new();

    if !insert_only && (!c.deletes.is_empty() || !c.upserts.is_empty()) {
        let kt = u.key_table_reset(dest_table, pk_cols).await?;
        let mut buf = Vec::with_capacity(1 << 20);
        for key in c.deletes.iter() {
            let refs: Vec<&[u8]> = key.iter().map(|k| k.as_slice()).collect();
            if binary {
                render_ch_key_binary(&refs, &pk_oids, &mut buf)?;
            } else {
                render_ch_key(&refs, &pk_oids, &mut buf)?;
            }
        }
        for row in &c.upserts {
            let owned;
            let row_ref = if row.binlog_raw().is_some() {
                owned = row.to_text_tuple()?;
                &owned
            } else {
                row
            };
            let refs = row_key_refs(row_ref, pk_idx);
            if binary {
                render_ch_key_binary(&refs, &pk_oids, &mut buf)?;
            } else {
                render_ch_key(&refs, &pk_oids, &mut buf)?;
            }
        }
        u.insert_owned(&kt, pk_cols, buf).await?;
        let kq = ch_ident(&kt);
        let pred = if pk_cols.len() == 1 {
            format!("{pklist} IN (SELECT {pklist} FROM {kq})")
        } else {
            format!("({pklist}) IN (SELECT {pklist} FROM {kq})")
        };
        u.delete_owned(dest_table, &pred).await?;
    }
    let t_clear = t0.elapsed();

    if insert_only {
        let ver = id.ver();
        let upserts: Vec<&crate::wire::pgoutput::Tuple> = if !c.upserts.is_empty() {
            c.upserts
                .iter()
                .filter(|row| {
                    if !batched {
                        return true;
                    }
                    let k: Vec<Vec<u8>> =
                        row_key_refs(row, pk_idx).iter().map(|x| x.to_vec()).collect();
                    if rkeys.contains(&k) {
                        tail_start.insert(k, Some(row.to_cells()));
                        false
                    } else {
                        true
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        let deletes: Vec<&Vec<Vec<u8>>> = if !c.deletes.is_empty() {
            // Keys with a LIVE upsert in this window are already excluded by
            // `DeleteSet::without_live_upserts()` (partitioned in Collapser::finish),
            // preserving the P0-2 invariant without rebuilding a HashSet over upserts.
            c.deletes
                .without_live_upserts()
                .filter(|k| {
                    if batched && rkeys.contains(*k) {
                        tail_start.entry((*k).clone()).or_insert(None);
                        false
                    } else {
                        true
                    }
                })
                .collect()
        } else {
            Vec::new()
        };

        // Pre-render tombstones into RowBinary when possible so they can upload
        // concurrently alongside the 4-way RowBinary upsert streams (both carry
        // the exact same window `_apitap_ver` and are strictly PK-disjoint).
        let mut del_rb_buf: Option<Vec<u8>> = None;
        if !deletes.is_empty() {
            let cap = (deletes.len().saturating_mul(32)).clamp(1024, 2 << 20);
            let mut buf = Vec::with_capacity(cap);
            if let Some(prt) = &pk_rb_types {
                for key in &deletes {
                    let refs: Vec<&[u8]> = key.iter().map(|k| k.as_slice()).collect();
                    render_ch_key_rb(&refs, prt, &mut buf)?;
                    insert_only_suffix_rb(&mut buf, ver, true);
                }
                del_rb_buf = Some(buf);
            } else if let Some(ptrt) = &pk_text_rb_types {
                let mut dc = TextDateCache::default();
                let mut rb_ok = true;
                for key in &deletes {
                    if !render_ch_key_text_rb(key, ptrt, &mut buf, &mut dc)? {
                        rb_ok = false;
                        break;
                    }
                    insert_only_suffix_rb(&mut buf, ver, true);
                }
                if rb_ok {
                    del_rb_buf = Some(buf);
                }
            }
        }

        let mut del_sent = false;
        if !upserts.is_empty() {
            let cols = insert_only_cols(wal_cols);
            if upserts.len() >= RB_STREAM_MIN_ROWS {
                let del_prep = if let Some(buf) = del_rb_buf.take() {
                    let del_cols = insert_only_cols(pk_cols);
                    let (dsql, dst) = u.prepare_owned_rb(dest_table, &del_cols).await?;
                    Some((dsql, dst, buf))
                } else {
                    None
                };
                if let Some(rt) = &rb_types {
                    let (usql, ust) = u.prepare_owned_rb(dest_table, &cols).await?;
                    let up_fut = stream_pg_rb_upserts_prepared(
                        u,
                        &usql,
                        &ust,
                        &upserts,
                        rt,
                        Some((ver, false)),
                    );
                    if let Some((dsql, dst, dbuf)) = del_prep {
                        let dst_ref: Vec<(&str, &str)> =
                            dst.iter().map(|(k, v)| (*k, v.as_str())).collect();
                        let del_fut = u.insert_prepared_rb(&dsql, &dst_ref, dbuf);
                        tokio::try_join!(up_fut, del_fut)?;
                        del_sent = true;
                    } else {
                        up_fut.await?;
                    }
                } else {
                    let streamed_rb = if let Some(trt) = &text_rb_types {
                        let (usql, ust) = u.prepare_owned_rb(dest_table, &cols).await?;
                        let up_fut = stream_text_rb_upserts_prepared(
                            u,
                            &usql,
                            &ust,
                            &upserts,
                            trt,
                            Some((ver, false)),
                        );
                        if let Some((dsql, dst, dbuf)) = del_prep {
                            let dst_ref: Vec<(&str, &str)> =
                                dst.iter().map(|(k, v)| (*k, v.as_str())).collect();
                            let del_fut = u.insert_prepared_rb(&dsql, &dst_ref, dbuf);
                            let (ok, ()) = tokio::try_join!(up_fut, del_fut)?;
                            del_sent = true;
                            ok
                        } else {
                            up_fut.await?
                        }
                    } else {
                        if let Some((_, _, dbuf)) = del_prep {
                            del_rb_buf = Some(dbuf);
                        }
                        false
                    };
                    if !streamed_rb {
                        let cap = (upserts.len().saturating_mul(256)).clamp(4096, 16 << 20);
                        let mut buf = Vec::with_capacity(cap);
                        for row in &upserts {
                            if binary {
                                render_ch_row_binary_as_text(row, oids, &mut buf)?;
                            } else if row.binlog_raw().is_some() {
                                let owned = row.to_text_tuple()?;
                                render_ch_row(&owned, oids, &mut buf)?;
                            } else {
                                render_ch_row(row, oids, &mut buf)?;
                            }
                            insert_only_suffix(&mut buf, ver, false);
                        }
                        u.insert_owned(dest_table, &cols, buf).await?;
                    }
                }
            } else {
                let cap = if upserts.first().is_some_and(|r| r.binlog_raw().is_some()) {
                    upserts
                        .iter()
                        .map(|r| r.binlog_raw().map_or(256, |(b, _)| b.len() + 24))
                        .sum::<usize>()
                        .max(4096)
                } else {
                    (upserts.len().saturating_mul(256)).clamp(4096, 16 << 20)
                };
                if let Some(rt) = &rb_types {
                    let chunks =
                        render_rows_pg_rb_chunks(&upserts, rt, Some((ver, false)), cap)?;
                    u.insert_owned_rb_chunks(dest_table, &cols, chunks, true)
                        .await?;
                } else {
                    let text_rb_chunks = match &text_rb_types {
                        Some(trt) => render_rows_text_rb_chunks(
                            &upserts,
                            trt,
                            Some((ver, false)),
                            cap,
                        )?,
                        None => None,
                    };
                    if let Some(chunks) = text_rb_chunks {
                        u.insert_owned_rb_chunks(dest_table, &cols, chunks, true)
                            .await?;
                    } else {
                        let mut buf = Vec::with_capacity(cap);
                        for row in &upserts {
                            if binary {
                                render_ch_row_binary_as_text(row, oids, &mut buf)?;
                            } else if row.binlog_raw().is_some() {
                                let owned = row.to_text_tuple()?;
                                render_ch_row(&owned, oids, &mut buf)?;
                            } else {
                                render_ch_row(row, oids, &mut buf)?;
                            }
                            insert_only_suffix(&mut buf, ver, false);
                        }
                        u.insert_owned(dest_table, &cols, buf).await?;
                    }
                }
            }
        }
        if !deletes.is_empty() && !del_sent {
            if let Some(buf) = del_rb_buf {
                u.insert_owned_rb(dest_table, &insert_only_cols(pk_cols), buf)
                    .await?;
            } else {
                let cap = (deletes.len().saturating_mul(32)).clamp(1024, 1 << 20);
                let mut buf = Vec::with_capacity(cap);
                for key in deletes.iter() {
                    let refs: Vec<&[u8]> = key.iter().map(|k| k.as_slice()).collect();
                    if binary {
                        render_ch_key_binary(&refs, &pk_oids, &mut buf)?;
                    } else {
                        render_ch_key(&refs, &pk_oids, &mut buf)?;
                    }
                    insert_only_suffix(&mut buf, ver, true);
                }
                u.insert_owned(dest_table, &insert_only_cols(pk_cols), buf)
                    .await?;
            }
        }
    } else if !c.upserts.is_empty() {
        if c.upserts.len() >= RB_STREAM_MIN_ROWS {
            if let Some(rt) = &rb_types {
                stream_pg_rb_upserts(u, dest_table, wal_cols, &c.upserts, rt, None).await?;
            } else {
                let streamed_rb = match &text_rb_types {
                    Some(trt) => {
                        stream_text_rb_upserts(u, dest_table, wal_cols, &c.upserts, trt, None)
                            .await?
                    }
                    None => false,
                };
                if !streamed_rb {
                    let cap = (c.upserts.len().saturating_mul(256)).clamp(4096, 16 << 20);
                    let mut buf = Vec::with_capacity(cap);
                    for row in &c.upserts {
                        if binary {
                            render_ch_row_binary_as_text(row, oids, &mut buf)?;
                        } else if row.binlog_raw().is_some() {
                            let owned = row.to_text_tuple()?;
                            render_ch_row(&owned, oids, &mut buf)?;
                        } else {
                            render_ch_row(row, oids, &mut buf)?;
                        }
                    }
                    u.insert_owned(dest_table, wal_cols, buf).await?;
                }
            }
        } else {
            let cap = if c.upserts.first().is_some_and(|r| r.binlog_raw().is_some()) {
                c.upserts
                    .iter()
                    .map(|r| r.binlog_raw().map_or(256, |(b, _)| b.len() + 24))
                    .sum::<usize>()
                    .max(4096)
            } else {
                (c.upserts.len().saturating_mul(256)).clamp(4096, 16 << 20)
            };
            if let Some(rt) = &rb_types {
                let chunks = render_rows_pg_rb_chunks(&c.upserts, rt, None, cap)?;
                u.insert_owned_rb_chunks(dest_table, wal_cols, chunks, false)
                    .await?;
            } else {
                let text_rb_chunks = match &text_rb_types {
                    Some(trt) => render_rows_text_rb_chunks(&c.upserts, trt, None, cap)?,
                    None => None,
                };
                if let Some(chunks) = text_rb_chunks {
                    u.insert_owned_rb_chunks(dest_table, wal_cols, chunks, false)
                        .await?;
                } else {
                    let mut buf = Vec::with_capacity(cap);
                    for row in &c.upserts {
                        if binary {
                            render_ch_row_binary_as_text(row, oids, &mut buf)?;
                        } else if row.binlog_raw().is_some() {
                            let owned = row.to_text_tuple()?;
                            render_ch_row(&owned, oids, &mut buf)?;
                        } else {
                            render_ch_row(row, oids, &mut buf)?;
                        }
                    }
                    u.insert_owned(dest_table, wal_cols, buf).await?;
                }
            }
        }
    }
    let t_ins = t0.elapsed();

    // Residue tail: serial, ordered. Masked TOAST updates read the missing
    // columns back from the destination, then delete + reinsert the patched
    // row (ClickHouse has no cheap row UPDATE).
    // Journal-first replay (MASTER review M-12/M-13): on a replay the
    // destination already carries this window's later images, so a readback
    // can return the WRONG row (`Rekey 1→2; Rekey 3→1` reads C at key 1) or
    // nothing (a crash between DELETE and INSERT). The first attempt
    // journalled every image it computed from the pre-window state; the
    // replay reuses those. An op is identified by its transaction's commit
    // position, its key and its ordinal among that transaction's ops on the
    // key. Not by its ordinal in the window: a replay can end sooner than the
    // dead attempt (a budget, a deadline), and the next window then starts
    // its count inside the dead attempt's range, where `1|k` named another
    // op and handed it that op's image — a lost update (deep review D10).
    // The entry's `ver` is the same position, so the sweep (`ver <= start`)
    // drops exactly the entries of ops a committed window has applied.
    if c.residue_at.len() != c.residue.len() {
        return Err(Error::Transfer(format!(
            "log_based: {dest_table}: {} residue ops but {} positions — collapse invariant broken",
            c.residue.len(),
            c.residue_at.len()
        )));
    }
    if batched {
        apply_residue_batched(u, dest_table, c, pk_cols, pk_idx, &pk_oids, oids, wal_cols, binary, id, tail_start).await?;
    }
    // 0.62.0's key counts from the dead attempt's start, so it is good only
    // in the first window this run applies for the table: a later window
    // counting `1|pred` again took another op's image (R16). Its rows are
    // dropped once that window has used them.
    let legacy_ok = !batched && replay && u.first_residue_window(dest_table);
    if dbg && !c.residue.is_empty() {
        eprintln!(
            "[residue] {dest_table} window {}..{} ops={} replay={replay}",
            id.start(),
            id.end(),
            c.residue.len()
        );
    }
    let mut ordinal: std::collections::HashMap<(u64, String), u32> =
        std::collections::HashMap::new();
    // 0.62.0 keyed an entry `n|pred`, n counted over the window (N1). Its
    // entries are valid for the first replay after an upgrade, which starts
    // at the dead attempt's own start; a miss on the new key tries the old.
    let mut legacy_ordinal: std::collections::HashMap<String, u32> =
        std::collections::HashMap::new();
    let mut jkey = |pos: u64, pred: &str| {
        let n = ordinal.entry((pos, pred.to_string())).or_insert(0);
        *n += 1;
        let l = legacy_ordinal.entry(pred.to_string()).or_insert(0);
        *l += 1;
        (format!("{pos}|{n}|{pred}"), format!("{l}|{pred}"))
    };
    for (op, &pos) in c.residue.iter().zip(&c.residue_at).filter(|_| !batched) {
        crate::progress::add_applied(1);
        match op {
            ResidueOp::MaskedUpdate { key, row } => {
                let mut full = row.clone();
                let missing: Vec<usize> = full
                    .iter()
                    .enumerate()
                    .filter(|(_, cell)| matches!(cell, Cell::UnchangedToast))
                    .map(|(i, _)| i)
                    .collect();
                let pred = key_pred(pk_cols, key, &pk_oids, binary)?;
                let (jk, legacy_jk) = jkey(pos, &pred);
                if replay {
                    let mut hit = u.journal_get(dest_table, &jk, id.start()).await?;
                    let legacy = hit.is_none() && legacy_ok;
                    if legacy {
                        hit = u.journal_get(dest_table, &legacy_jk, id.start()).await?;
                    }
                    if dbg {
                        eprintln!(
                            "[residue] masked {jk} journal {}",
                            if hit.is_some() { "HIT" } else { "miss" }
                        );
                    }
                    if let Some(mut img) = hit {
                        u.delete_owned(dest_table, &pred).await?;
                        if legacy {
                            strip_legacy_suffix(&mut img, wal_cols.len());
                        }
                        let cols = if insert_only {
                            // The journal holds the image without its version:
                            // it lands at THIS window's end, never the dead
                            // attempt's, which could outrank a later write.
                            insert_only_suffix(&mut img, id.ver(), false);
                            insert_only_cols(wal_cols)
                        } else {
                            wal_cols.to_vec()
                        };
                        u.insert_owned(dest_table, &cols, img).await?;
                        continue;
                    }
                }
                if !missing.is_empty() {
                    let sel = missing
                        .iter()
                        .map(|&i| ch_ident(&wal_cols[i]))
                        .collect::<Vec<_>>()
                        .join(", ");
                    // Insert-only tables need the LIVE row: without FINAL the
                    // read can hit a tombstone or an older version, and the
                    // patched re-insert would resurrect a stale value
                    // (review P1-1).
                    //
                    // FINAL collapses by the table's SORTING key, not by the
                    // key this predicate asks for: a 0.62.x apply on a
                    // tombstone-shaped table whose ORDER BY is not the key
                    // can have left one key live twice (the detection note
                    // says re-bootstrap; the readback must survive it until
                    // then). Both rows came back and lines().next() took
                    // whichever the part scan reached first — a coin flip
                    // that could re-land the stale value of the untouched
                    // column. The readback names the row it wants — the
                    // newest live version, the same rule the tombstone path
                    // reads by — and the key-wide DELETE below sweeps the
                    // duplicate either way (deep review 3, N2).
                    let body = if versioned {
                        u.read(&format!(
                            "SELECT {sel} FROM {ft} FINAL WHERE {pred} AND _apitap_deleted = 0 \
                             ORDER BY _apitap_ver DESC LIMIT 1 FORMAT TabSeparated"
                        ))
                        .await?
                    } else {
                        u.read(&format!(
                            "SELECT {sel} FROM {ft} WHERE {pred} FORMAT TabSeparated"
                        ))
                        .await?
                    };
                    let Some(line) = body.lines().next() else {
                        return Err(Error::Transfer(
                            "log_based: masked update for a row missing at the destination \
                             and not in the residue journal — window replay out of order?"
                                .into(),
                        ));
                    };
                    let fields: Vec<&str> = line.split('\t').collect();
                    if fields.len() != missing.len() {
                        return Err(Error::Transfer(
                            "log_based: masked-update readback column count mismatch".into(),
                        ));
                    }
                    for (&i, f) in missing.iter().zip(fields.iter()) {
                        // Readback is already destination-dialect: escape it
                        // straight back out, no OID translation.
                        full[i] = match tsv_unescape(f) {
                            None => Cell::Null,
                            Some(v) => Cell::Text(bytes::Bytes::from(v)),
                        };
                    }
                }
                let mut buf = Vec::new();
                render_residue_row(&full, oids, &missing, binary, &mut buf)?;
                if dbg {
                    eprintln!("[residue] put {jk} ver={pos}");
                }
                u.journal_put(dest_table, &jk, &buf, pos, id.start())
                    .await?;
                if insert_only {
                    insert_only_suffix(&mut buf, id.ver(), false);
                }
                u.delete_owned(dest_table, &pred).await?;
                if insert_only {
                    u.insert_owned(dest_table, &insert_only_cols(wal_cols), buf)
                        .await?;
                } else {
                    u.insert_owned(dest_table, wal_cols, buf).await?;
                }
            }
            ResidueOp::Upsert { row } => {
                let key: Vec<Vec<u8>> = row_key_refs_cells(row, pk_idx)
                    .into_iter()
                    .map(|k| k.to_vec())
                    .collect();
                let pred = key_pred(pk_cols, &key, &pk_oids, binary)?;
                u.delete_owned(dest_table, &pred).await?;
                let mut buf = Vec::new();
                if binary {
                    render_ch_row_cells_binary(row, oids, &mut buf)?;
                } else {
                    render_ch_row_cells(row, oids, &mut buf)?;
                }
                if insert_only {
                    insert_only_suffix(&mut buf, id.ver(), false);
                    u.insert_owned(dest_table, &insert_only_cols(wal_cols), buf)
                        .await?;
                } else {
                    u.insert_owned(dest_table, wal_cols, buf).await?;
                }
            }
            ResidueOp::Delete { key } => {
                let pred = key_pred(pk_cols, key, &pk_oids, binary)?;
                u.delete_owned(dest_table, &pred).await?;
            }
            ResidueOp::Rekey {
                old_key,
                new_key,
                row,
            } => {
                // ClickHouse has no cheap row UPDATE, so the move is a readback
                // + delete + insert like MaskedUpdate — except the readback
                // addresses the OLD key. That is the whole difference: the row
                // still exists there, and it is the only place the TOASTed
                // value can be found.
                let mut full = row.clone();
                let missing: Vec<usize> = full
                    .iter()
                    .enumerate()
                    .filter(|(_, cell)| matches!(cell, Cell::UnchangedToast))
                    .map(|(i, _)| i)
                    .collect();
                let old_pred = key_pred(pk_cols, old_key, &pk_oids, binary)?;
                let (jk, legacy_jk) = jkey(pos, &old_pred);
                if replay && !missing.is_empty() {
                    let mut hit = u.journal_get(dest_table, &jk, id.start()).await?;
                    let legacy = hit.is_none() && legacy_ok;
                    if legacy {
                        hit = u.journal_get(dest_table, &legacy_jk, id.start()).await?;
                    }
                    if dbg {
                        eprintln!(
                            "[residue] rekey {jk} journal {}",
                            if hit.is_some() { "HIT" } else { "miss" }
                        );
                    }
                    if let Some(mut img) = hit {
                        u.delete_owned(dest_table, &old_pred).await?;
                        if legacy {
                            strip_legacy_suffix(&mut img, wal_cols.len());
                        }
                        if insert_only {
                            insert_only_suffix(&mut img, id.ver(), false);
                            u.insert_owned(dest_table, &insert_only_cols(wal_cols), img)
                                .await?;
                        } else {
                            let new_pred = key_pred(pk_cols, new_key, &pk_oids, binary)?;
                            u.delete_owned(dest_table, &new_pred).await?;
                            u.insert_owned(dest_table, wal_cols, img).await?;
                        }
                        continue;
                    }
                }
                if !missing.is_empty() {
                    let sel = missing
                        .iter()
                        .map(|&i| ch_ident(&wal_cols[i]))
                        .collect::<Vec<_>>()
                        .join(", ");
                    // Same two-live-rows rule as the masked readback above
                    // (deep review 3, N2): FINAL keeps both rows of a key a
                    // 0.62.x apply left twice on a non-key-ordered table, so
                    // the re-key's old-key read takes the newest version
                    // instead of the first line the scan happened to reach.
                    let body = if versioned {
                        u.read(&format!(
                            "SELECT {sel} FROM {ft} FINAL WHERE {old_pred} AND _apitap_deleted = 0 \
                             ORDER BY _apitap_ver DESC LIMIT 1 FORMAT TabSeparated"
                        ))
                        .await?
                    } else {
                        u.read(&format!(
                            "SELECT {sel} FROM {ft} WHERE {old_pred} FORMAT TabSeparated"
                        ))
                        .await?
                    };
                    match body.lines().next() {
                        Some(line) => {
                            let fields: Vec<&str> = line.split('\t').collect();
                            if fields.len() != missing.len() {
                                return Err(Error::Transfer(
                                    "log_based: re-key readback column count mismatch".into(),
                                ));
                            }
                            for (&i, f) in missing.iter().zip(fields.iter()) {
                                full[i] = match tsv_unescape(f) {
                                    None => Cell::Null,
                                    Some(v) => Cell::Text(bytes::Bytes::from(v)),
                                };
                            }
                        }
                        // A replay, the old key empty, and nothing journalled in
                        // either key format: every attempt since 0.62.0
                        // journals before it moves a row, so where the row
                        // went is unknown. Skipping it lost the row silently
                        // (N1); the run stops instead.
                        None if replay => {
                            return Err(Error::Transfer(format!(
                                "log_based: re-key of a row missing at the destination and \
                                 not in the residue journal ({old_pred}) — a replay out of \
                                 order? Re-bootstrap {dest_table} (clear its _apitap_state \
                                 row)"
                            )));
                        }
                        // The old key is not there and this is a first attempt:
                        // an attempt from before the journal existed already
                        // moved the row.
                        None => continue,
                    }
                }
                let mut buf = Vec::new();
                render_residue_row(&full, oids, &missing, binary, &mut buf)?;
                if !missing.is_empty() {
                    if dbg {
                        eprintln!("[residue] put {jk} ver={pos}");
                    }
                    u.journal_put(dest_table, &jk, &buf, pos, id.start())
                        .await?;
                }
                if insert_only {
                    insert_only_suffix(&mut buf, id.ver(), false);
                }
                u.delete_owned(dest_table, &old_pred).await?;
                // Replay-idempotent (review round 2 R2-4): a replayed window
                // can find the old key already gone (the readback skip above)
                // and would then insert the moved row a SECOND time at the
                // new key — two rows on MergeTree, a stale TOAST value on a
                // Replacing table. Delete the destination key first; on a
                // first execution that key is empty and the delete is free.
                // Insert-only tables keep their versioned rows: the replay
                // re-inserts the same image at the same `_apitap_ver`, and
                // ReplacingMergeTree dedupes equal versions of equal content.
                if !insert_only {
                    let new_pred = key_pred(pk_cols, new_key, &pk_oids, binary)?;
                    u.delete_owned(dest_table, &new_pred).await?;
                }
                if insert_only {
                    u.insert_owned(dest_table, &insert_only_cols(wal_cols), buf)
                        .await?;
                } else {
                    u.insert_owned(dest_table, wal_cols, buf).await?;
                }
            }
        }
    }
    if legacy_ok {
        u.drop_legacy_journal(dest_table).await?;
    }
    if dbg {
        let total = t0.elapsed();
        eprintln!(
            "[apply] {dest_table} up={} del={} res={} trunc={:.1}ms clear={:.1}ms \
             ins={:.1}ms residue={:.1}ms total={:.1}ms",
            c.upserts.len(),
            c.deletes.iter().count(),
            c.residue.len(),
            t_trunc.as_secs_f64() * 1e3,
            (t_clear - t_trunc).as_secs_f64() * 1e3,
            (t_ins - t_clear).as_secs_f64() * 1e3,
            (total - t_ins).as_secs_f64() * 1e3,
            total.as_secs_f64() * 1e3,
        );
    }
    Ok((c.events, set(c.events)))
}

/// Every key the residue tail touches (a re-key's both).
fn residue_keys(residue: &[ResidueOp], pk_idx: &[usize]) -> std::collections::HashSet<Vec<Vec<u8>>> {
    let mut out = std::collections::HashSet::new();
    for op in residue {
        match op {
            ResidueOp::MaskedUpdate { key, .. } | ResidueOp::Delete { key } => {
                out.insert(key.clone());
            }
            ResidueOp::Upsert { row } => {
                out.insert(row_key_refs_cells(row, pk_idx).into_iter().map(|k| k.to_vec()).collect());
            }
            ResidueOp::Rekey { old_key, new_key, .. } => {
                out.insert(old_key.clone());
                out.insert(new_key.clone());
            }
        }
    }
    out
}

/// A key's image in the batched tail: its cells, and which of them came back
/// from the destination (already its dialect: escaped, not translated).
#[derive(Clone)]
struct TailImg {
    cells: Vec<Cell>,
    verbatim: Vec<usize>,
}

/// Keys per batched tail readback statement (its bytes are capped too, by
/// [`READBACK_PRED_BYTES`]: long text keys stay under max_query_size).
const TAIL_READBACK_KEYS: usize = 500;

/// The live newest image of each of `keys` at the destination, every column,
/// in batched statements (`… WHERE (pk) IN (…) … LIMIT 1 BY pk`). A row whose
/// key text does not match a key asked (a type that prints otherwise than it
/// is written) is read again alone, as the serial path reads it.
#[allow(clippy::too_many_arguments)]
async fn readback_many(
    u: &mut ChUnit<'_>,
    ft: &str,
    pk_cols: &[String],
    wal_cols: &[String],
    keys: &[Vec<Vec<u8>>],
    pk_oids: &[u32],
    binary: bool,
) -> Result<std::collections::HashMap<Vec<Vec<u8>>, TailImg>> {
    let mut found = std::collections::HashMap::new();
    let pklist = pk_cols.iter().map(|k| ch_ident(k)).collect::<Vec<_>>().join(", ");
    let all = wal_cols.iter().map(|k| ch_ident(k)).collect::<Vec<_>>().join(", ");
    let npk = pk_cols.len();
    let mut all_lits = Vec::with_capacity(keys.len());
    for key in keys {
        let l = key_literals(key, pk_oids, binary)?;
        all_lits.push(if npk == 1 { l[0].clone() } else { format!("({})", l.join(", ")) });
    }
    let lens: Vec<usize> = all_lits.iter().map(|l| l.len() + 2).collect();
    for r in chunk_by_bytes(&lens, READBACK_PRED_BYTES, TAIL_READBACK_KEYS) {
        let chunk = &keys[r.clone()];
        let mut want: std::collections::HashMap<Vec<u8>, &Vec<Vec<u8>>> = std::collections::HashMap::new();
        let lits = &all_lits[r];
        for key in chunk {
            let refs: Vec<&[u8]> = key.iter().map(|k| k.as_slice()).collect();
            let mut line = Vec::new();
            if binary {
                render_ch_key_binary(&refs, pk_oids, &mut line)?;
            } else {
                render_ch_key(&refs, pk_oids, &mut line)?;
            }
            want.insert(line, key);
        }
        let lhs = if npk == 1 { pklist.clone() } else { format!("({pklist})") };
        let body = u
            .read(&format!(
                "SELECT {pklist}, {all} FROM {ft} FINAL WHERE {lhs} IN ({}) AND _apitap_deleted = 0 \
                 ORDER BY _apitap_ver DESC LIMIT 1 BY {pklist} FORMAT TabSeparated",
                lits.join(", ")
            ))
            .await?;
        for line in body.lines() {
            let fields: Vec<&str> = line.split('\t').collect();
            if fields.len() != npk + wal_cols.len() {
                return Err(Error::Transfer("log_based: batched readback column count mismatch".into()));
            }
            let mut k = fields[..npk].join("\t").into_bytes();
            k.push(b'\n');
            let Some(key) = want.remove(&k) else { continue };
            let cells = fields[npk..]
                .iter()
                .map(|f| match tsv_unescape(f) {
                    None => Cell::Null,
                    Some(v) => Cell::Text(bytes::Bytes::from(v)),
                })
                .collect();
            found.insert(key.clone(), TailImg { cells, verbatim: (0..wal_cols.len()).collect() });
        }
        // Keys whose row did not come back under their own spelling: alone.
        for key in want.into_values() {
            let pred = key_pred(pk_cols, key, pk_oids, binary)?;
            let body = u
                .read(&format!(
                    "SELECT {all} FROM {ft} FINAL WHERE {pred} AND _apitap_deleted = 0 \
                     ORDER BY _apitap_ver DESC LIMIT 1 FORMAT TabSeparated"
                ))
                .await?;
            if let Some(line) = body.lines().next() {
                let fields: Vec<&str> = line.split('\t').collect();
                if fields.len() != wal_cols.len() {
                    return Err(Error::Transfer("log_based: readback column count mismatch".into()));
                }
                let cells = fields
                    .iter()
                    .map(|f| match tsv_unescape(f) {
                        None => Cell::Null,
                        Some(v) => Cell::Text(bytes::Bytes::from(v)),
                    })
                    .collect();
                found.insert(key.clone(), TailImg { cells, verbatim: (0..wal_cols.len()).collect() });
            }
        }
    }
    Ok(found)
}

/// The residue tail of an insert-only table's first attempt, in sets: the
/// ops run in order over images in memory (each key's first image from the
/// bulk the tail kept back, else from one batched readback), every op's
/// image is journalled in one INSERT (the replay rule reads them as the
/// serial path wrote them), and each key's final image or tombstone lands
/// once, at the window's version.
#[allow(clippy::too_many_arguments)]
async fn apply_residue_batched(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    c: &Collapsed,
    pk_cols: &[String],
    pk_idx: &[usize],
    pk_oids: &[u32],
    oids: &[u32],
    wal_cols: &[String],
    binary: bool,
    id: &WindowId,
    start: std::collections::HashMap<Vec<Vec<u8>>, Option<Vec<Cell>>>,
) -> Result<()> {
    let ft = ch_ident(dest_table);
    let missing_of = |row: &[Cell]| -> Vec<usize> {
        row.iter().enumerate().filter(|(_, c)| matches!(c, Cell::UnchangedToast)).map(|(i, _)| i).collect()
    };
    // Images per key; `None` is a deleted key.
    let mut cur: std::collections::HashMap<Vec<Vec<u8>>, Option<TailImg>> =
        start.into_iter().map(|(k, v)| (k, v.map(|cells| TailImg { cells, verbatim: Vec::new() }))).collect();
    // The keys whose first touch needs the destination's row.
    let mut seen: std::collections::HashSet<Vec<Vec<u8>>> = cur.keys().cloned().collect();
    let mut need = Vec::new();
    for op in &c.residue {
        match op {
            ResidueOp::MaskedUpdate { key, row } => {
                if seen.insert(key.clone()) && !missing_of(row).is_empty() {
                    need.push(key.clone());
                }
            }
            ResidueOp::Upsert { row } => {
                seen.insert(row_key_refs_cells(row, pk_idx).into_iter().map(|k| k.to_vec()).collect());
            }
            ResidueOp::Delete { key } => {
                seen.insert(key.clone());
            }
            ResidueOp::Rekey { old_key, new_key, row } => {
                if seen.insert(old_key.clone()) && !missing_of(row).is_empty() {
                    need.push(old_key.clone());
                }
                seen.insert(new_key.clone());
            }
        }
    }
    let mut base = readback_many(u, &ft, pk_cols, wal_cols, &need, pk_oids, binary).await?;
    let nread = need.len();
    for k in need {
        if let Some(img) = base.remove(&k) {
            cur.insert(k, Some(img));
        }
    }
    let fill = |row: &[Cell], b: &TailImg, missing: &[usize]| -> TailImg {
        let mut full = row.to_vec();
        let mut verbatim = Vec::new();
        for &i in missing {
            full[i] = b.cells[i].clone();
            if b.verbatim.contains(&i) {
                verbatim.push(i);
            }
        }
        TailImg { cells: full, verbatim }
    };
    let mut ordinal: std::collections::HashMap<(u64, String), u32> = std::collections::HashMap::new();
    let mut journal: Vec<(String, Vec<u8>, u64)> = Vec::new();
    for (op, &pos) in c.residue.iter().zip(&c.residue_at) {
        match op {
            ResidueOp::MaskedUpdate { key, row } => {
                let missing = missing_of(row);
                let pred = key_pred(pk_cols, key, pk_oids, binary)?;
                let n = ordinal.entry((pos, pred.clone())).or_insert(0);
                *n += 1;
                let jk = format!("{pos}|{n}|{pred}");
                let img = if missing.is_empty() {
                    TailImg { cells: row.clone(), verbatim: Vec::new() }
                } else {
                    match cur.get(key) {
                        Some(Some(b)) => fill(row, b, &missing),
                        _ => {
                            return Err(Error::Transfer(
                                "log_based: masked update for a row missing at the destination \
                                 and not in the residue journal — window replay out of order?"
                                    .into(),
                            ))
                        }
                    }
                };
                let mut buf = Vec::new();
                render_residue_row(&img.cells, oids, &img.verbatim, binary, &mut buf)?;
                journal.push((jk, buf, pos));
                cur.insert(key.clone(), Some(img));
            }
            ResidueOp::Upsert { row } => {
                let k: Vec<Vec<u8>> = row_key_refs_cells(row, pk_idx).into_iter().map(|k| k.to_vec()).collect();
                cur.insert(k, Some(TailImg { cells: row.clone(), verbatim: Vec::new() }));
            }
            ResidueOp::Delete { key } => {
                cur.insert(key.clone(), None);
            }
            ResidueOp::Rekey { old_key, new_key, row } => {
                let missing = missing_of(row);
                let old_pred = key_pred(pk_cols, old_key, pk_oids, binary)?;
                let n = ordinal.entry((pos, old_pred.clone())).or_insert(0);
                *n += 1;
                let jk = format!("{pos}|{n}|{old_pred}");
                let img = if missing.is_empty() {
                    TailImg { cells: row.clone(), verbatim: Vec::new() }
                } else {
                    match cur.get(old_key) {
                        Some(Some(b)) => fill(row, b, &missing),
                        // The old key gone on a first attempt: an attempt from
                        // before the journal moved the row (the serial rule).
                        _ => continue,
                    }
                };
                if !missing.is_empty() {
                    let mut buf = Vec::new();
                    render_residue_row(&img.cells, oids, &img.verbatim, binary, &mut buf)?;
                    journal.push((jk, buf, pos));
                }
                cur.insert(old_key.clone(), None);
                cur.insert(new_key.clone(), Some(img));
            }
        }
    }
    u.journal_put_many(dest_table, &journal, id.start()).await?;
    let ver = id.ver();
    let (mut rows, mut tombs) = (Vec::new(), Vec::new());
    let (mut nrows, mut ntombs) = (0u64, 0u64);
    for (k, img) in &cur {
        match img {
            Some(img) => {
                render_residue_row(&img.cells, oids, &img.verbatim, binary, &mut rows)?;
                insert_only_suffix(&mut rows, ver, false);
                nrows += 1;
            }
            None => {
                let refs: Vec<&[u8]> = k.iter().map(|x| x.as_slice()).collect();
                if binary {
                    render_ch_key_binary(&refs, pk_oids, &mut tombs)?;
                } else {
                    render_ch_key(&refs, pk_oids, &mut tombs)?;
                }
                insert_only_suffix(&mut tombs, ver, true);
                ntombs += 1;
            }
        }
    }
    if nrows > 0 {
        u.insert_owned(dest_table, &insert_only_cols(wal_cols), rows).await?;
    }
    if ntombs > 0 {
        u.insert_owned(dest_table, &insert_only_cols(pk_cols), tombs).await?;
    }
    crate::progress::add_applied(nrows + ntombs);
    if std::env::var_os("APITAP_DEBUG").is_some() {
        eprintln!(
            "[residue] {dest_table} window {}..{} batched: {} ops, {} keys read back, {nrows} rows and {ntombs} tombstones landed, {} journalled",
            id.start(),
            id.end(),
            c.residue.len(),
            nread,
            journal.len()
        );
    }
    Ok(())
}

/// Everything that reaches the server. See the module doc.
/// Insert-only applies when the destination's engine is a Replacing-family
/// engine whose version and is_deleted arguments ARE the bookkeeping pair,
/// `ReplacingMergeTree(_apitap_ver, _apitap_deleted)` (design §14), and both
/// columns exist. `engine_full` is `system.tables.engine_full`, arguments and
/// all: the bare `engine` column said "ReplacingMergeTree" for a user's
/// `ReplacingMergeTree(updated_at)` too, whose merges never read a tombstone
/// (MASTER M-26). A Replicated spelling's path arguments come first, so the
/// pair is matched as the LAST two arguments.
fn is_insert_only_shape(engine_full: &str, has_ver: bool, has_deleted: bool) -> bool {
    let Some((family, rest)) = engine_full.split_once('(') else {
        return false;
    };
    if !matches!(
        family.trim(),
        "ReplacingMergeTree" | "ReplicatedReplacingMergeTree"
    ) {
        return false;
    }
    let Some((args, _)) = rest.split_once(')') else {
        return false;
    };
    let args: Vec<&str> = args
        .split(',')
        .map(|a| a.trim().trim_matches('`'))
        .collect();
    args.len() >= 2
        && args[args.len() - 2..] == ["_apitap_ver", "_apitap_deleted"]
        && has_ver
        && has_deleted
}

/// The columns of `system.tables.sorting_key` (`tenant_id, id`, `(id)`,
/// `(tenant_id, id)`, quoted or not). An expression (`toDate(ts)`) stays as
/// written, so it never equals a key column.
fn sorting_cols(sorting_key: &str) -> Vec<String> {
    let mut s = sorting_key.trim();
    // ClickHouse 26.x wraps sorting keys in outer parentheses ("(id)",
    // "(tenant_id, id)") or renders an empty sorting key as "tuple()".
    loop {
        if s.eq_ignore_ascii_case("tuple()") {
            return Vec::new();
        }
        let Some(inner) = s.strip_prefix('(').and_then(|t| t.strip_suffix(')')) else {
            break;
        };
        // Only unwrap when the opening '(' matches the final ')' so we never
        // mangle "(a), (b)".
        let mut depth: usize = 0;
        let mut wraps_all = true;
        for b in inner.bytes() {
            match b {
                b'(' => depth += 1,
                b')' => {
                    if depth == 0 {
                        wraps_all = false;
                        break;
                    }
                    depth -= 1;
                }
                _ => {}
            }
        }
        if wraps_all && depth == 0 {
            s = inner.trim();
        } else {
            break;
        }
    }
    let mut out = Vec::new();
    let mut depth: usize = 0;
    let mut start = 0;
    for (i, b) in s.bytes().enumerate() {
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                let col = s[start..i].trim().trim_matches('`');
                if !col.is_empty() {
                    out.push(col.to_string());
                }
                start = i + 1;
            }
            _ => {}
        }
    }
    let tail = s[start..].trim().trim_matches('`');
    if !tail.is_empty() {
        out.push(tail.to_string());
    }
    out
}

/// The column list an insert-only row is written with: the source columns
/// plus the bookkeeping pair, in that order (design §14, slice 3).
pub(crate) fn insert_only_cols(cols: &[String]) -> Vec<String> {
    let mut c = cols.to_vec();
    c.push("_apitap_ver".to_string());
    c.push("_apitap_deleted".to_string());
    c
}

/// One TabSeparated row suffix for insert-only: the window's LSN and the
/// tombstone flag. The renderers end their row WITH a newline, so the suffix
/// takes that newline back first — appending after it made the pair a row of
/// its own ("Line feed found where tab is expected", seen live in
/// e2e_ch_insert_only).
/// A 0.62.0 journal image of an insert-only table ends with the suffix that
/// release wrote at the dead attempt's version (`\t<ver>\t<deleted>`): cut
/// it, so the image is re-stamped at this window's end, and lands at all on
/// a table that now takes the general path (R16). `ncols` is the WAL column
/// count; an image with exactly two more fields carries the suffix.
fn strip_legacy_suffix(img: &mut Vec<u8>, ncols: usize) {
    if img.last() == Some(&b'\n') {
        img.pop();
    }
    let tabs: Vec<usize> = img
        .iter()
        .enumerate()
        .filter(|(_, b)| **b == b'\t')
        .map(|(i, _)| i)
        .collect();
    if tabs.len() + 1 == ncols + 2 {
        img.truncate(tabs[tabs.len() - 2]);
    }
    img.push(b'\n');
}

fn insert_only_suffix(buf: &mut Vec<u8>, ver: u64, deleted: bool) {
    if buf.last() == Some(&b'\n') {
        buf.pop();
    }
    buf.push(b'\t');
    buf.extend_from_slice(itoa::Buffer::new().format(ver).as_bytes());
    buf.push(b'\t');
    buf.push(if deleted { b'1' } else { b'0' });
    buf.push(b'\n');
}

/// The tombstone suffix in RowBinary: `_apitap_ver` UInt64 little-endian,
/// then `_apitap_deleted` UInt8 — the physical types the DDL gives them.
pub(crate) fn insert_only_suffix_rb(buf: &mut Vec<u8>, ver: u64, deleted: bool) {
    buf.extend_from_slice(&ver.to_le_bytes());
    buf.push(u8::from(deleted));
}

/// Physical ClickHouse RowBinary column encoder for MySQL text-rendered CDC
/// cells (`mybinlog.rs` canonical ASCII → RowBinary).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TextRb {
    Bool,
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
    Dec32(u32),
    Dec64(u32),
    Dec128(u32),
    Date32,
    DateTime64Us,
    String,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct TextDateCache {
    y: i32,
    m: u32,
    d: u32,
    days: i64,
}

fn text_rb_from_ch(ch: &str) -> Option<(TextRb, bool)> {
    let (inner, nullable) = match ch
        .strip_prefix("Nullable(")
        .and_then(|s| s.strip_suffix(')'))
    {
        Some(i) => (i, true),
        None => (ch, false),
    };
    let ty = match inner {
        "Bool" => TextRb::Bool,
        "Int8" => TextRb::I8,
        "Int16" => TextRb::I16,
        "Int32" => TextRb::I32,
        "Int64" => TextRb::I64,
        "UInt8" => TextRb::U8,
        "UInt16" => TextRb::U16,
        "UInt32" => TextRb::U32,
        "UInt64" => TextRb::U64,
        "Float32" => TextRb::F32,
        "Float64" => TextRb::F64,
        "Date32" => TextRb::Date32,
        "DateTime64(6)" | "DateTime64(6, 'UTC')" | "DateTime64(6,'UTC')" => TextRb::DateTime64Us,
        "String" => TextRb::String,
        s if s.starts_with("Decimal(") && s.ends_with(')') => {
            let body = &s[8..s.len() - 1];
            let (p_str, sc_str) = body.split_once(',')?;
            let p: u32 = p_str.trim().parse().ok()?;
            let sc: u32 = sc_str.trim().parse().ok()?;
            if p == 0 || p > 38 || sc > p {
                return None;
            }
            if p <= 9 {
                TextRb::Dec32(sc)
            } else if p <= 18 {
                TextRb::Dec64(sc)
            } else {
                TextRb::Dec128(sc)
            }
        }
        s if s.starts_with("Decimal32(") && s.ends_with(')') => {
            TextRb::Dec32(s[10..s.len() - 1].trim().parse().ok()?)
        }
        s if s.starts_with("Decimal64(") && s.ends_with(')') => {
            TextRb::Dec64(s[10..s.len() - 1].trim().parse().ok()?)
        }
        s if s.starts_with("Decimal128(") && s.ends_with(')') => {
            TextRb::Dec128(s[11..s.len() - 1].trim().parse().ok()?)
        }
        _ => return None,
    };
    Some((ty, nullable))
}

pub(crate) fn text_rb_types_for(
    cols: &[String],
    types: &std::collections::HashMap<String, String>,
) -> Option<Vec<(TextRb, bool)>> {
    cols.iter()
        .map(|c| text_rb_from_ch(types.get(c)?.as_str()))
        .collect()
}

/// Encode a single signed integer PK directly into its ClickHouse RowBinary
/// representation (`Int8`/`Int16`/`Int32`/`Int64`/`UInt*`, with optional
/// `Nullable` flag byte). Returns `false` if the target type is not a supported
/// integer or the value is out of range.
#[inline]
pub(crate) fn encode_i64_pk_rb(pk: i64, ty: TextRb, nullable: bool, out: &mut Vec<u8>) -> bool {
    if nullable {
        out.push(0);
    }
    match ty {
        TextRb::I8 => i8::try_from(pk).map(|v| out.push(v as u8)).is_ok(),
        TextRb::I16 => i16::try_from(pk)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_ok(),
        TextRb::I32 => i32::try_from(pk)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_ok(),
        TextRb::I64 => {
            out.extend_from_slice(&pk.to_le_bytes());
            true
        }
        TextRb::U8 => u8::try_from(pk).map(|v| out.push(v)).is_ok(),
        TextRb::U16 => u16::try_from(pk)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_ok(),
        TextRb::U32 => u32::try_from(pk)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_ok(),
        TextRb::U64 => u64::try_from(pk)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_ok(),
        _ => false,
    }
}

#[inline]
fn text_days_from_civil(y: i32, m: u32, d: u32, dc: &mut TextDateCache) -> i64 {
    if y == dc.y && m == dc.m && d == dc.d {
        return dc.days;
    }
    const MONTH_DOY: [i64; 12] = [306, 337, 0, 31, 61, 92, 122, 153, 184, 214, 245, 275];
    let yy = if m <= 2 { y - 1 } else { y } as i64;
    let era = if yy >= 0 { yy } else { yy - 399 } / 400;
    let yoe = yy - era * 400;
    let doy = MONTH_DOY[(m - 1) as usize] + (d as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    *dc = TextDateCache { y, m, d, days };
    days
}

#[inline]
fn parse_u32_fixed(b: &[u8]) -> Option<u32> {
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
fn parse_text_date(b: &[u8], dc: &mut TextDateCache) -> Option<i32> {
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let y = parse_u32_fixed(&b[0..4])? as i32;
    let m = parse_u32_fixed(&b[5..7])?;
    let d = parse_u32_fixed(&b[8..10])?;
    // ClickHouse Date32 range is 1900-01-01..2299-12-31; fall back to TSV outside.
    if !(1900..=2299).contains(&y) || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    Some(text_days_from_civil(y, m, d, dc) as i32)
}

#[inline]
fn parse_text_datetime64_us(b: &[u8], dc: &mut TextDateCache) -> Option<i64> {
    // Expected: `YYYY-MM-DD HH:MM:SS[.ffffff][+00]` (len >= 19).
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || (b[10] != b' ' && b[10] != b'T') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let y = parse_u32_fixed(&b[0..4])? as i32;
    let m = parse_u32_fixed(&b[5..7])?;
    let d = parse_u32_fixed(&b[8..10])?;
    if !(1900..=2299).contains(&y) || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let hh = parse_u32_fixed(&b[11..13])?;
    let mm = parse_u32_fixed(&b[14..16])?;
    let ss = parse_u32_fixed(&b[17..19])?;
    if hh >= 24 || mm >= 60 || ss >= 60 {
        return None;
    }
    let mut rest = &b[19..];
    let mut micros = 0i64;
    if let Some(after_dot) = rest.strip_prefix(b".") {
        let mut nd = 0usize;
        let mut mul = 100_000i64;
        while nd < after_dot.len() {
            let dig = after_dot[nd].wrapping_sub(b'0');
            if dig > 9 {
                break;
            }
            if mul == 0 {
                return None; // >6 fractional digits: fall back to TSV
            }
            micros += dig as i64 * mul;
            mul /= 10;
            nd += 1;
        }
        if nd == 0 {
            return None;
        }
        rest = &after_dot[nd..];
    }
    if !(rest.is_empty() || rest == b"+00" || rest == b"+00:00" || rest == b"Z") {
        return None;
    }
    let days = text_days_from_civil(y, m, d, dc);
    let secs = hh as i64 * 3600 + mm as i64 * 60 + ss as i64;
    Some((days * 86_400 + secs) * 1_000_000 + micros)
}

#[inline]
fn parse_text_decimal_i128(s: &[u8], scale: u32) -> Option<i128> {
    let (neg, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, s),
    };
    if digits.is_empty() {
        return None;
    }
    let mut acc: i128 = 0;
    let mut i = 0;
    while i < digits.len() {
        let c = digits[i];
        if c == b'.' {
            i += 1;
            break;
        }
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(d as i128)?;
        i += 1;
    }
    let frac = &digits[i..];
    let sc = scale as usize;
    let take = frac.len().min(sc);
    for &c in &frac[..take] {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(d as i128)?;
    }
    for _ in take..sc {
        acc = acc.checked_mul(10)?;
    }
    if frac.len() > sc && frac[sc..].iter().any(|&b| b != b'0') {
        return None;
    }
    Some(if neg { acc.checked_neg()? } else { acc })
}

#[inline]
fn parse_text_decimal_i64(s: &[u8], scale: u32) -> Option<i64> {
    if s.len() > 20 || scale > 18 {
        return i64::try_from(parse_text_decimal_i128(s, scale)?).ok();
    }
    let (neg, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        Some((b'+', rest)) => (false, rest),
        _ => (false, s),
    };
    if digits.is_empty() {
        return None;
    }
    let mut acc: u64 = 0;
    let mut nd: u32 = 0;
    let mut i = 0;
    while i < digits.len() {
        let c = digits[i];
        if c == b'.' {
            i += 1;
            break;
        }
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        acc = if nd < 18 {
            acc * 10 + d as u64
        } else {
            acc.checked_mul(10)?.checked_add(d as u64)?
        };
        nd += 1;
        i += 1;
    }
    let frac = &digits[i..];
    let sc = scale as usize;
    let take = frac.len().min(sc);
    for &c in &frac[..take] {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        acc = if nd < 18 {
            acc * 10 + d as u64
        } else {
            acc.checked_mul(10)?.checked_add(d as u64)?
        };
        nd += 1;
    }
    for _ in take..sc {
        acc = if nd < 18 { acc * 10 } else { acc.checked_mul(10)? };
        nd += 1;
    }
    if frac.len() > sc && frac[sc..].iter().any(|&b| b != b'0') {
        return None;
    }
    if neg {
        if acc == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Some(-(acc as i64))
        } else {
            None
        }
    } else if acc <= i64::MAX as u64 {
        Some(acc as i64)
    } else {
        None
    }
}

#[inline]
fn parse_fast_u64(b: &[u8]) -> Option<u64> {
    if b.is_empty() || b.len() > 20 {
        return None;
    }
    let mut acc = 0u64;
    if b.len() <= 19 {
        for &c in b {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            acc = acc * 10 + d as u64;
        }
    } else {
        for &c in b {
            let d = c.wrapping_sub(b'0');
            if d > 9 {
                return None;
            }
            acc = acc.checked_mul(10)?.checked_add(d as u64)?;
        }
    }
    Some(acc)
}

#[inline]
fn parse_fast_i64(b: &[u8]) -> Option<i64> {
    if let Some(rest) = b.strip_prefix(b"-") {
        let u = parse_fast_u64(rest)?;
        if u == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if u <= i64::MAX as u64 {
            Some(-(u as i64))
        } else {
            None
        }
    } else {
        let u = parse_fast_u64(b)?;
        if u <= i64::MAX as u64 {
            Some(u as i64)
        } else {
            None
        }
    }
}

#[inline]
fn encode_text_rb_cell(
    t: &[u8],
    ty: TextRb,
    out: &mut Vec<u8>,
    dc: &mut TextDateCache,
) -> bool {
    match ty {
        TextRb::String => {
            let l = t.len();
            if l < 0x80 {
                out.push(l as u8);
            } else {
                let mut v = l as u64;
                loop {
                    let b = (v & 0x7F) as u8;
                    v >>= 7;
                    if v == 0 {
                        out.push(b);
                        break;
                    }
                    out.push(b | 0x80);
                }
            }
            out.extend_from_slice(t);
            true
        }
        TextRb::Bool => match t {
            b"0" | b"false" => {
                out.push(0);
                true
            }
            b"1" | b"true" => {
                out.push(1);
                true
            }
            _ => false,
        },
        TextRb::I8 => parse_fast_i64(t)
            .and_then(|v| i8::try_from(v).ok())
            .map(|v| out.push(v as u8))
            .is_some(),
        TextRb::I16 => parse_fast_i64(t)
            .and_then(|v| i16::try_from(v).ok())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::I32 => parse_fast_i64(t)
            .and_then(|v| i32::try_from(v).ok())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::I64 => parse_fast_i64(t)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::U8 => parse_fast_u64(t)
            .and_then(|v| u8::try_from(v).ok())
            .map(|v| out.push(v))
            .is_some(),
        TextRb::U16 => parse_fast_u64(t)
            .and_then(|v| u16::try_from(v).ok())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::U32 => parse_fast_u64(t)
            .and_then(|v| u32::try_from(v).ok())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::U64 => parse_fast_u64(t)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::F32 => std::str::from_utf8(t)
            .ok()
            .and_then(|s| s.parse::<f32>().ok())
            .filter(|v| v.is_finite())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::F64 => std::str::from_utf8(t)
            .ok()
            .and_then(|s| s.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::Dec32(sc) => parse_text_decimal_i64(t, sc)
            .and_then(|v| i32::try_from(v).ok())
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::Dec64(sc) => parse_text_decimal_i64(t, sc)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::Dec128(sc) => parse_text_decimal_i128(t, sc)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::Date32 => parse_text_date(t, dc)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
        TextRb::DateTime64Us => parse_text_datetime64_us(t, dc)
            .map(|v| out.extend_from_slice(&v.to_le_bytes()))
            .is_some(),
    }
}

#[inline(always)]
fn push_leb128(len: usize, out: &mut Vec<u8>) {
    if len < 0x80 {
        out.push(len as u8);
    } else {
        let mut v = len as u64;
        loop {
            let b = (v & 0x7F) as u8;
            v >>= 7;
            if v == 0 {
                out.push(b);
                break;
            }
            out.push(b | 0x80);
        }
    }
}

#[inline(always)]
fn write_signed_int_rb(v: i64, ty: TextRb, out: &mut Vec<u8>) -> bool {
    match ty {
        TextRb::Bool => match v {
            0 => {
                out.push(0);
                true
            }
            1 => {
                out.push(1);
                true
            }
            _ => false,
        },
        TextRb::I8 => i8::try_from(v).map(|x| out.push(x as u8)).is_ok(),
        TextRb::I16 => i16::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::I32 => i32::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::I64 => {
            out.extend_from_slice(&v.to_le_bytes());
            true
        }
        TextRb::U8 => u8::try_from(v).map(|x| out.push(x)).is_ok(),
        TextRb::U16 => u16::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::U32 => u32::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::U64 => u64::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        _ => false,
    }
}

#[inline(always)]
fn write_unsigned_int_rb(v: u64, ty: TextRb, out: &mut Vec<u8>) -> bool {
    match ty {
        TextRb::Bool => match v {
            0 => {
                out.push(0);
                true
            }
            1 => {
                out.push(1);
                true
            }
            _ => false,
        },
        TextRb::I8 => i8::try_from(v).map(|x| out.push(x as u8)).is_ok(),
        TextRb::I16 => i16::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::I32 => i32::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::I64 => i64::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::U8 => u8::try_from(v).map(|x| out.push(x)).is_ok(),
        TextRb::U16 => u16::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::U32 => u32::try_from(v)
            .map(|x| out.extend_from_slice(&x.to_le_bytes()))
            .is_ok(),
        TextRb::U64 => {
            out.extend_from_slice(&v.to_le_bytes());
            true
        }
        _ => false,
    }
}

#[inline]
fn decode_binlog_frac(raw: &[u8], fsp: u8) -> u32 {
    match fsp {
        0 => 0,
        1 | 2 => raw[0] as u32 * 10_000,
        3 | 4 => u16::from_be_bytes([raw[0], raw[1]]) as u32 * 100,
        _ => ((raw[0] as u32) << 16 | (raw[1] as u32) << 8 | raw[2] as u32) & 0xFF_FFFF,
    }
}

#[inline]
fn decode_binlog_decimal_i128(
    raw: &[u8],
    precision: u32,
    scale: u32,
    target_scale: u32,
) -> Option<i128> {
    const DIG_PER: u32 = 9;
    const BYTES_FOR: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    const POW10: [i128; 10] = [
        1,
        10,
        100,
        1_000,
        10_000,
        100_000,
        1_000_000,
        10_000_000,
        100_000_000,
        1_000_000_000,
    ];
    let int_digits = precision.checked_sub(scale)?;
    let int_full = (int_digits / DIG_PER) as usize;
    let int_rest = (int_digits % DIG_PER) as usize;
    let frac_full = (scale / DIG_PER) as usize;
    let frac_rest = (scale % DIG_PER) as usize;
    let total = (int_full + frac_full) * 4 + BYTES_FOR[int_rest] + BYTES_FOR[frac_rest];
    if raw.len() != total || total == 0 || total > 32 {
        return None;
    }
    let mut b = [0u8; 32];
    b[..total].copy_from_slice(raw);
    let neg = b[0] & 0x80 == 0;
    b[0] ^= 0x80;
    if neg {
        for x in &mut b[..total] {
            *x = !*x;
        }
    }
    let mut p = 0usize;
    let mut acc: i128 = 0;
    if int_rest > 0 {
        let n = BYTES_FOR[int_rest];
        let mut v = 0u32;
        for &byte in &b[p..p + n] {
            v = (v << 8) | byte as u32;
        }
        p += n;
        acc = v as i128;
    }
    for _ in 0..int_full {
        let v = u32::from_be_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]);
        p += 4;
        acc = acc.checked_mul(1_000_000_000)?.checked_add(v as i128)?;
    }
    for _ in 0..frac_full {
        let v = u32::from_be_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]);
        p += 4;
        acc = acc.checked_mul(1_000_000_000)?.checked_add(v as i128)?;
    }
    if frac_rest > 0 {
        let n = BYTES_FOR[frac_rest];
        let mut v = 0u32;
        for &byte in &b[p..p + n] {
            v = (v << 8) | byte as u32;
        }
        acc = acc.checked_mul(POW10[frac_rest])?.checked_add(v as i128)?;
    }
    if target_scale > scale {
        let diff = target_scale - scale;
        let mul = 10i128.checked_pow(diff)?;
        acc = acc.checked_mul(mul)?;
    } else if target_scale < scale {
        let diff = scale - target_scale;
        let div = 10i128.checked_pow(diff)?;
        if acc % div != 0 {
            return None;
        }
        acc /= div;
    }
    if neg {
        acc.checked_neg()
    } else {
        Some(acc)
    }
}

#[inline]
fn decode_binlog_decimal_i64(
    raw: &[u8],
    precision: u32,
    scale: u32,
    target_scale: u32,
) -> Option<i64> {
    if precision > 18 || target_scale > 18 {
        return decode_binlog_decimal_i128(raw, precision, scale, target_scale)
            .and_then(|v| i64::try_from(v).ok());
    }
    const DIG_PER: u32 = 9;
    const BYTES_FOR: [usize; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
    const POW10: [u64; 10] = [
        1,
        10,
        100,
        1_000,
        10_000,
        100_000,
        1_000_000,
        10_000_000,
        100_000_000,
        1_000_000_000,
    ];
    let int_digits = precision.checked_sub(scale)?;
    let int_full = (int_digits / DIG_PER) as usize;
    let int_rest = (int_digits % DIG_PER) as usize;
    let frac_full = (scale / DIG_PER) as usize;
    let frac_rest = (scale % DIG_PER) as usize;
    let total = (int_full + frac_full) * 4 + BYTES_FOR[int_rest] + BYTES_FOR[frac_rest];
    if raw.len() != total || total == 0 || total > 16 {
        return None;
    }
    let mut b = [0u8; 16];
    b[..total].copy_from_slice(raw);
    let neg = b[0] & 0x80 == 0;
    b[0] ^= 0x80;
    if neg {
        for x in &mut b[..total] {
            *x = !*x;
        }
    }
    let mut p = 0usize;
    let mut acc: u64 = 0;
    if int_rest > 0 {
        let n = BYTES_FOR[int_rest];
        let mut v = 0u32;
        for &byte in &b[p..p + n] {
            v = (v << 8) | byte as u32;
        }
        p += n;
        acc = v as u64;
    }
    for _ in 0..int_full {
        let v = u32::from_be_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]);
        p += 4;
        acc = acc * 1_000_000_000 + v as u64;
    }
    for _ in 0..frac_full {
        let v = u32::from_be_bytes([b[p], b[p + 1], b[p + 2], b[p + 3]]);
        p += 4;
        acc = acc * 1_000_000_000 + v as u64;
    }
    if frac_rest > 0 {
        let n = BYTES_FOR[frac_rest];
        let mut v = 0u32;
        for &byte in &b[p..p + n] {
            v = (v << 8) | byte as u32;
        }
        acc = acc * POW10[frac_rest] + v as u64;
    }
    if target_scale > scale {
        let diff = target_scale - scale;
        let mul = 10u64.checked_pow(diff)?;
        acc = acc.checked_mul(mul)?;
    } else if target_scale < scale {
        let diff = scale - target_scale;
        let div = 10u64.checked_pow(diff)?;
        if acc % div != 0 {
            return None;
        }
        acc /= div;
    }
    if neg {
        if acc == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Some(-(acc as i64))
        } else {
            None
        }
    } else if acc <= i64::MAX as u64 {
        Some(acc as i64)
    } else {
        None
    }
}

/// Precomputed layout constants for `precision <= 18 && target_scale <= 18`
/// MySQL `NEWDECIMAL` columns so `render_binlog_raw_ops_row` decodes them in
/// registers with zero per-row division, `checked_pow`, or stack array copies.
#[derive(Clone, Copy)]
pub(crate) struct FastDecLayout {
    nbytes: u8,
    int_rest_bytes: u8,
    int_full: u8,
    frac_full: u8,
    frac_rest_bytes: u8,
    frac_rest_pow10: u64,
    scale_mul: u64,
    scale_div: u64,
}

impl FastDecLayout {
    fn new(precision: u32, scale: u32, target_scale: u32, nbytes: u8) -> Option<Self> {
        if precision > 18 || target_scale > 18 || scale > precision {
            return None;
        }
        const DIG_PER: u32 = 9;
        const BYTES_FOR: [u8; 10] = [0, 1, 1, 2, 2, 3, 3, 4, 4, 4];
        const POW10: [u64; 10] = [
            1,
            10,
            100,
            1_000,
            10_000,
            100_000,
            1_000_000,
            10_000_000,
            100_000_000,
            1_000_000_000,
        ];
        let int_digits = precision - scale;
        let int_full = (int_digits / DIG_PER) as u8;
        let int_rest = (int_digits % DIG_PER) as usize;
        let frac_full = (scale / DIG_PER) as u8;
        let frac_rest = (scale % DIG_PER) as usize;
        let total = (int_full as usize + frac_full as usize) * 4
            + BYTES_FOR[int_rest] as usize
            + BYTES_FOR[frac_rest] as usize;
        if total == 0 || total != nbytes as usize || total > 16 {
            return None;
        }
        let scale_mul = if target_scale > scale {
            10u64.checked_pow(target_scale - scale)?
        } else {
            1
        };
        let scale_div = if target_scale < scale {
            10u64.checked_pow(scale - target_scale)?
        } else {
            1
        };
        Some(Self {
            nbytes,
            int_rest_bytes: BYTES_FOR[int_rest],
            int_full,
            frac_full,
            frac_rest_bytes: BYTES_FOR[frac_rest],
            frac_rest_pow10: POW10[frac_rest],
            scale_mul,
            scale_div,
        })
    }
}

#[inline(always)]
fn decode_binlog_decimal_fast(raw: &[u8], d: &FastDecLayout) -> Option<i64> {
    let neg = raw[0] & 0x80 == 0;
    let mask = if neg { 0xFFu8 } else { 0x00u8 };
    let byte_at = |idx: usize| -> u8 {
        if idx == 0 {
            raw[0] ^ if neg { 0x7F } else { 0x80 }
        } else {
            raw[idx] ^ mask
        }
    };
    let mut p = 0usize;
    let mut acc: u64 = 0;
    if d.int_rest_bytes > 0 {
        let mut v = 0u32;
        for _ in 0..d.int_rest_bytes {
            v = (v << 8) | byte_at(p) as u32;
            p += 1;
        }
        acc = v as u64;
    }
    for _ in 0..d.int_full {
        let v = u32::from_be_bytes([
            byte_at(p),
            byte_at(p + 1),
            byte_at(p + 2),
            byte_at(p + 3),
        ]);
        p += 4;
        acc = acc * 1_000_000_000 + v as u64;
    }
    for _ in 0..d.frac_full {
        let v = u32::from_be_bytes([
            byte_at(p),
            byte_at(p + 1),
            byte_at(p + 2),
            byte_at(p + 3),
        ]);
        p += 4;
        acc = acc * 1_000_000_000 + v as u64;
    }
    if d.frac_rest_bytes > 0 {
        let mut v = 0u32;
        for _ in 0..d.frac_rest_bytes {
            v = (v << 8) | byte_at(p) as u32;
            p += 1;
        }
        acc = acc * d.frac_rest_pow10 + v as u64;
    }
    if d.scale_mul > 1 {
        acc = acc.checked_mul(d.scale_mul)?;
    } else if d.scale_div > 1 {
        if acc % d.scale_div != 0 {
            return None;
        }
        acc /= d.scale_div;
    }
    if neg {
        if acc == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else if acc <= i64::MAX as u64 {
            Some(-(acc as i64))
        } else {
            None
        }
    } else if acc <= i64::MAX as u64 {
        Some(acc as i64)
    } else {
        None
    }
}

/// Precomputed per-column opcode for zero-overhead `BinlogRaw -> RowBinary`
/// transcoding across an entire window batch (built once per batch).
#[derive(Clone, Copy)]
pub(crate) enum BinlogRbOp {
    CopyFixed(u8), // 1, 2, 4, or 8 bytes direct LE copy when source & CH types match exactly!
    TinyInt { unsigned: bool, ty: TextRb },
    ShortInt { unsigned: bool, ty: TextRb },
    Int24 { unsigned: bool, ty: TextRb },
    LongInt { unsigned: bool, ty: TextRb },
    LongLongInt { unsigned: bool, ty: TextRb },
    Float32ToF32,
    Float32ToF64,
    Float64ToF64,
    Float64ToF32,
    Date32,
    Ts2Us(u8),
    Dt2Us(u8),
    Dec32Fast(FastDecLayout),
    Dec64Fast(FastDecLayout),
    Dec32 { precision: u8, scale: u8, target_scale: u8, nbytes: u8 },
    Dec64 { precision: u8, scale: u8, target_scale: u8, nbytes: u8 },
    Dec128 { precision: u8, scale: u8, target_scale: u8, nbytes: u8 },
    Var1Str,
    Var2Str,
    BlobStr(u8),
}

pub(crate) fn compile_binlog_rb_ops(
    plan: &crate::wire::mybinlog::BinlogRawPlan,
    types: &[(TextRb, bool)],
) -> Option<Vec<(BinlogRbOp, bool)>> {
    use crate::wire::mybinlog as bl;
    if plan.cols.len() != types.len() {
        return None;
    }
    let mut ops = Vec::with_capacity(plan.cols.len());
    for (i, (c, &(ty, nullable))) in plan.cols.iter().zip(types.iter()).enumerate() {
        if c.charset.needs_binlog_decode() {
            return None;
        }
        let op = match c.kind {
            bl::MT_TINY => match (c.unsigned, ty) {
                (false, TextRb::I8) | (true, TextRb::U8) => BinlogRbOp::CopyFixed(1),
                _ => BinlogRbOp::TinyInt {
                    unsigned: c.unsigned,
                    ty,
                },
            },
            bl::MT_SHORT => match (c.unsigned, ty) {
                (false, TextRb::I16) | (true, TextRb::U16) => BinlogRbOp::CopyFixed(2),
                _ => BinlogRbOp::ShortInt {
                    unsigned: c.unsigned,
                    ty,
                },
            },
            bl::MT_INT24 => BinlogRbOp::Int24 {
                unsigned: c.unsigned,
                ty,
            },
            bl::MT_LONG => match (c.unsigned, ty) {
                (false, TextRb::I32) | (true, TextRb::U32) => BinlogRbOp::CopyFixed(4),
                _ => BinlogRbOp::LongInt {
                    unsigned: c.unsigned,
                    ty,
                },
            },
            bl::MT_LONGLONG => match (c.unsigned, ty) {
                (false, TextRb::I64) | (true, TextRb::U64) => BinlogRbOp::CopyFixed(8),
                _ => BinlogRbOp::LongLongInt {
                    unsigned: c.unsigned,
                    ty,
                },
            },
            bl::MT_FLOAT => match ty {
                TextRb::F32 => BinlogRbOp::Float32ToF32,
                TextRb::F64 => BinlogRbOp::Float32ToF64,
                _ => return None,
            },
            bl::MT_DOUBLE => match ty {
                TextRb::F64 => BinlogRbOp::Float64ToF64,
                TextRb::F32 => BinlogRbOp::Float64ToF32,
                _ => return None,
            },
            bl::MT_DATE if matches!(ty, TextRb::Date32) => BinlogRbOp::Date32,
            bl::MT_TIMESTAMP2 if matches!(ty, TextRb::DateTime64Us) => {
                BinlogRbOp::Ts2Us(c.meta as u8)
            }
            bl::MT_DATETIME2 if matches!(ty, TextRb::DateTime64Us) => {
                BinlogRbOp::Dt2Us(c.meta as u8)
            }
            bl::MT_NEWDECIMAL => {
                let precision = (c.meta >> 8) as u8;
                let scale = (c.meta & 0xFF) as u8;
                let bl::ColSkip::Fixed(nbytes) = plan.skips[i] else {
                    return None;
                };
                match ty {
                    TextRb::Dec32(sc) => {
                        if let Some(fl) =
                            FastDecLayout::new(precision as u32, scale as u32, sc as u32, nbytes as u8)
                        {
                            BinlogRbOp::Dec32Fast(fl)
                        } else {
                            BinlogRbOp::Dec32 {
                                precision,
                                scale,
                                target_scale: sc as u8,
                                nbytes: nbytes as u8,
                            }
                        }
                    }
                    TextRb::Dec64(sc) => {
                        if let Some(fl) =
                            FastDecLayout::new(precision as u32, scale as u32, sc as u32, nbytes as u8)
                        {
                            BinlogRbOp::Dec64Fast(fl)
                        } else {
                            BinlogRbOp::Dec64 {
                                precision,
                                scale,
                                target_scale: sc as u8,
                                nbytes: nbytes as u8,
                            }
                        }
                    }
                    TextRb::Dec128(sc) => BinlogRbOp::Dec128 {
                        precision,
                        scale,
                        target_scale: sc as u8,
                        nbytes: nbytes as u8,
                    },
                    _ => return None,
                }
            }
            bl::MT_VARCHAR | bl::MT_VAR_STRING if matches!(ty, TextRb::String) => {
                if c.meta < 256 {
                    BinlogRbOp::Var1Str
                } else {
                    BinlogRbOp::Var2Str
                }
            }
            bl::MT_STRING if matches!(ty, TextRb::String) => {
                let (rt, len) = bl::string_meta(c.meta);
                if rt == bl::MT_ENUM || rt == bl::MT_SET || c.binary {
                    return None;
                }
                if len < 256 {
                    BinlogRbOp::Var1Str
                } else {
                    BinlogRbOp::Var2Str
                }
            }
            bl::MT_BLOB
            | bl::MT_TINY_BLOB
            | bl::MT_MEDIUM_BLOB
            | bl::MT_LONG_BLOB
                if matches!(ty, TextRb::String) =>
            {
                BinlogRbOp::BlobStr(c.meta as u8)
            }
            // Binary JSON envelopes must never pass through raw to ClickHouse;
            // force the decoded text path so `mybinlog_json::decode_json_into` runs.
            bl::MT_JSON => return None,
            _ => return None,
        };
        ops.push((op, nullable));
    }
    Some(ops)
}

#[inline]
pub(crate) fn render_binlog_raw_ops_row(
    raw: &[u8],
    plan: &crate::wire::mybinlog::BinlogRawPlan,
    ops: &[(BinlogRbOp, bool)],
    out: &mut Vec<u8>,
    dc: &mut TextDateCache,
) -> bool {
    use crate::wire::mybinlog as bl;
    let nullbm_len = plan.nullbm_len;
    if raw.len() < nullbm_len {
        return false;
    }
    let need = raw.len() + ops.len() * 16 + 16;
    if out.capacity() - out.len() < need {
        out.reserve(need);
    }
    let nullbm = &raw[..nullbm_len];
    let no_nulls = plan.nullbm_all_zero(nullbm);
    let mut p = nullbm_len;
    for (i, &(op, nullable)) in ops.iter().enumerate() {
        if !no_nulls && bl::bit(nullbm, i) {
            if !nullable {
                return false;
            }
            out.push(1);
            continue;
        }
        match op {
            BinlogRbOp::CopyFixed(n) => {
                let n = n as usize;
                if nullable {
                    match n {
                        1 => out.extend_from_slice(&[0, raw[p]]),
                        2 => out.extend_from_slice(&[0, raw[p], raw[p + 1]]),
                        4 => out.extend_from_slice(&[
                            0,
                            raw[p],
                            raw[p + 1],
                            raw[p + 2],
                            raw[p + 3],
                        ]),
                        8 => out.extend_from_slice(&[
                            0,
                            raw[p],
                            raw[p + 1],
                            raw[p + 2],
                            raw[p + 3],
                            raw[p + 4],
                            raw[p + 5],
                            raw[p + 6],
                            raw[p + 7],
                        ]),
                        _ => {
                            out.push(0);
                            out.extend_from_slice(&raw[p..p + n]);
                        }
                    }
                } else {
                    out.extend_from_slice(&raw[p..p + n]);
                }
                p += n;
                continue;
            }
            BinlogRbOp::Var1Str => {
                let b0 = raw[p];
                let n = b0 as usize;
                if nullable {
                    out.push(0);
                }
                if b0 < 0x80 {
                    // For n < 128, MySQL's 1-byte Var1 length prefix IS identical
                    // to ClickHouse RowBinary's 1-byte LEB128 length prefix!
                    out.extend_from_slice(&raw[p..p + 1 + n]);
                    p += 1 + n;
                } else {
                    p += 1;
                    push_leb128(n, out);
                    out.extend_from_slice(&raw[p..p + n]);
                    p += n;
                }
                continue;
            }
            _ => {
                if nullable {
                    out.push(0);
                }
            }
        }
        match op {
            BinlogRbOp::CopyFixed(_) | BinlogRbOp::Var1Str => unreachable!(),
            BinlogRbOp::TinyInt { unsigned, ty } => {
                let v = raw[p];
                p += 1;
                let ok = if unsigned {
                    write_unsigned_int_rb(v as u64, ty, out)
                } else {
                    write_signed_int_rb((v as i8) as i64, ty, out)
                };
                if !ok {
                    return false;
                }
            }
            BinlogRbOp::ShortInt { unsigned, ty } => {
                let v = u16::from_le_bytes([raw[p], raw[p + 1]]);
                p += 2;
                let ok = if unsigned {
                    write_unsigned_int_rb(v as u64, ty, out)
                } else {
                    write_signed_int_rb((v as i16) as i64, ty, out)
                };
                if !ok {
                    return false;
                }
            }
            BinlogRbOp::Int24 { unsigned, ty } => {
                let v = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], 0]);
                p += 3;
                let ok = if unsigned {
                    write_unsigned_int_rb(v as u64, ty, out)
                } else {
                    let sv = if v & 0x80_0000 != 0 {
                        (v | 0xFF00_0000) as i32
                    } else {
                        v as i32
                    };
                    write_signed_int_rb(sv as i64, ty, out)
                };
                if !ok {
                    return false;
                }
            }
            BinlogRbOp::LongInt { unsigned, ty } => {
                let v = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]);
                p += 4;
                let ok = if unsigned {
                    write_unsigned_int_rb(v as u64, ty, out)
                } else {
                    write_signed_int_rb((v as i32) as i64, ty, out)
                };
                if !ok {
                    return false;
                }
            }
            BinlogRbOp::LongLongInt { unsigned, ty } => {
                let v = u64::from_le_bytes([
                    raw[p],
                    raw[p + 1],
                    raw[p + 2],
                    raw[p + 3],
                    raw[p + 4],
                    raw[p + 5],
                    raw[p + 6],
                    raw[p + 7],
                ]);
                p += 8;
                let ok = if unsigned {
                    write_unsigned_int_rb(v, ty, out)
                } else {
                    write_signed_int_rb(v as i64, ty, out)
                };
                if !ok {
                    return false;
                }
            }
            BinlogRbOp::Float32ToF32 => {
                let v = f32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]);
                if !v.is_finite() {
                    return false;
                }
                out.extend_from_slice(&raw[p..p + 4]);
                p += 4;
            }
            BinlogRbOp::Float32ToF64 => {
                let v = f32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]);
                p += 4;
                if !v.is_finite() {
                    return false;
                }
                out.extend_from_slice(&(v as f64).to_le_bytes());
            }
            BinlogRbOp::Float64ToF64 => {
                let v = f64::from_le_bytes([
                    raw[p],
                    raw[p + 1],
                    raw[p + 2],
                    raw[p + 3],
                    raw[p + 4],
                    raw[p + 5],
                    raw[p + 6],
                    raw[p + 7],
                ]);
                if !v.is_finite() {
                    return false;
                }
                out.extend_from_slice(&raw[p..p + 8]);
                p += 8;
            }
            BinlogRbOp::Float64ToF32 => {
                let v = f64::from_le_bytes([
                    raw[p],
                    raw[p + 1],
                    raw[p + 2],
                    raw[p + 3],
                    raw[p + 4],
                    raw[p + 5],
                    raw[p + 6],
                    raw[p + 7],
                ]);
                p += 8;
                if !v.is_finite() {
                    return false;
                }
                out.extend_from_slice(&(v as f32).to_le_bytes());
            }
            BinlogRbOp::Date32 => {
                let v = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], 0]);
                p += 3;
                let (y, m, d) = ((v >> 9) as i32, (v >> 5) & 0xF, v & 0x1F);
                if !(1900..=2299).contains(&y) || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
                    return false;
                }
                let days = text_days_from_civil(y, m, d, dc) as i32;
                out.extend_from_slice(&days.to_le_bytes());
            }
            BinlogRbOp::Ts2Us(fsp) => {
                let secs = u32::from_be_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]]) as i64;
                p += 4;
                let fl = bl::frac_len(fsp);
                let frac = decode_binlog_frac(&raw[p..p + fl], fsp);
                p += fl;
                if secs == 0 && frac == 0 {
                    return false;
                }
                let us = secs * 1_000_000 + frac as i64;
                out.extend_from_slice(&us.to_le_bytes());
            }
            BinlogRbOp::Dt2Us(fsp) => {
                let packed = ((raw[p] as u64) << 32)
                    | ((raw[p + 1] as u64) << 24)
                    | ((raw[p + 2] as u64) << 16)
                    | ((raw[p + 3] as u64) << 8)
                    | raw[p + 4] as u64;
                p += 5;
                let fl = bl::frac_len(fsp);
                let frac = decode_binlog_frac(&raw[p..p + fl], fsp);
                p += fl;
                let v = packed & ((1u64 << 39) - 1);
                let ym = (v >> 22) & 0x1_FFFF;
                let (y, mo) = ((ym / 13) as i32, (ym % 13) as u32);
                let d = ((v >> 17) & 0x1F) as u32;
                let h = ((v >> 12) & 0x1F) as u32;
                let mi = ((v >> 6) & 0x3F) as u32;
                let sec = (v & 0x3F) as u32;
                if !(1900..=2299).contains(&y)
                    || !(1..=12).contains(&mo)
                    || !(1..=31).contains(&d)
                    || h >= 24
                    || mi >= 60
                    || sec >= 60
                {
                    return false;
                }
                let days = text_days_from_civil(y, mo, d, dc);
                let secs = h as i64 * 3600 + mi as i64 * 60 + sec as i64;
                let us = (days * 86_400 + secs) * 1_000_000 + frac as i64;
                out.extend_from_slice(&us.to_le_bytes());
            }
            BinlogRbOp::Dec32Fast(fl) => {
                let nb = fl.nbytes as usize;
                let Some(v) = decode_binlog_decimal_fast(&raw[p..p + nb], &fl)
                    .and_then(|x| i32::try_from(x).ok())
                else {
                    return false;
                };
                p += nb;
                out.extend_from_slice(&v.to_le_bytes());
            }
            BinlogRbOp::Dec64Fast(fl) => {
                let nb = fl.nbytes as usize;
                let Some(v) = decode_binlog_decimal_fast(&raw[p..p + nb], &fl) else {
                    return false;
                };
                p += nb;
                out.extend_from_slice(&v.to_le_bytes());
            }
            BinlogRbOp::Dec32 {
                precision,
                scale,
                target_scale,
                nbytes,
            } => {
                let nb = nbytes as usize;
                let Some(v) = decode_binlog_decimal_i64(
                    &raw[p..p + nb],
                    precision as u32,
                    scale as u32,
                    target_scale as u32,
                )
                .and_then(|x| i32::try_from(x).ok()) else {
                    return false;
                };
                p += nb;
                out.extend_from_slice(&v.to_le_bytes());
            }
            BinlogRbOp::Dec64 {
                precision,
                scale,
                target_scale,
                nbytes,
            } => {
                let nb = nbytes as usize;
                let Some(v) = decode_binlog_decimal_i64(
                    &raw[p..p + nb],
                    precision as u32,
                    scale as u32,
                    target_scale as u32,
                ) else {
                    return false;
                };
                p += nb;
                out.extend_from_slice(&v.to_le_bytes());
            }
            BinlogRbOp::Dec128 {
                precision,
                scale,
                target_scale,
                nbytes,
            } => {
                let nb = nbytes as usize;
                let Some(v) = decode_binlog_decimal_i128(
                    &raw[p..p + nb],
                    precision as u32,
                    scale as u32,
                    target_scale as u32,
                ) else {
                    return false;
                };
                p += nb;
                out.extend_from_slice(&v.to_le_bytes());
            }
            BinlogRbOp::Var2Str => {
                let n = u16::from_le_bytes([raw[p], raw[p + 1]]) as usize;
                p += 2;
                push_leb128(n, out);
                out.extend_from_slice(&raw[p..p + n]);
                p += n;
            }
            BinlogRbOp::BlobStr(meta) => {
                let n = match meta {
                    1 => {
                        let l = raw[p] as usize;
                        p += 1;
                        l
                    }
                    2 => {
                        let l = u16::from_le_bytes([raw[p], raw[p + 1]]) as usize;
                        p += 2;
                        l
                    }
                    3 => {
                        let l = u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], 0]) as usize;
                        p += 3;
                        l
                    }
                    _ => {
                        let l =
                            u32::from_le_bytes([raw[p], raw[p + 1], raw[p + 2], raw[p + 3]])
                                as usize;
                        p += 4;
                        l
                    }
                };
                push_leb128(n, out);
                out.extend_from_slice(&raw[p..p + n]);
                p += n;
            }
        }
    }
    true
}

/// Transcode one zero-copy MySQL packed binary row slice (`TupleCells::BinlogRaw`)
/// straight into ClickHouse `RowBinary` with ZERO ASCII intermediate formatting
/// or parsing. Returns `Ok(false)` on any exotic value/type so the caller falls
/// back cleanly to text/TSV.
fn render_binlog_raw_row_rb(
    raw: &[u8],
    plan: &crate::wire::mybinlog::BinlogRawPlan,
    types: &[(TextRb, bool)],
    out: &mut Vec<u8>,
    dc: &mut TextDateCache,
) -> Result<bool> {
    if plan.cols.len() != types.len() {
        return Err(Error::Transfer(format!(
            "log_based: row has {} columns but the destination table declared {}",
            plan.cols.len(),
            types.len()
        )));
    }
    let Some(ops) = compile_binlog_rb_ops(plan, types) else {
        return Ok(false);
    };
    Ok(render_binlog_raw_ops_row(raw, plan, &ops, out, dc))
}

/// Minimum upsert count to switch from single-buffer upload to streaming
/// `2 MiB` chunked HTTP/1.1 upload (eliminates `~87 MiB` peak render buffer on
/// 1-window `250K`-row catch-up while overlapping client transcode with
/// ClickHouse server parsing).
const RB_STREAM_MIN_ROWS: usize = 4_096;
const RB_STREAM_CHUNK_BYTES: usize = 2 << 20;
const RB_PAR_STREAM_MIN_ROWS: usize = 16_384;
const RB_PAR_STREAM_LANES: usize = 4;
const RB_PAR_STREAM_CHUNK_BYTES: usize = 512 << 10;

/// Stream PG binary-mode CDC upserts into ClickHouse. On `insert_only`
/// (`ver_suffix.is_some()`) with `>= 16,384` rows, fans out across 4 concurrent
/// `ChOwnedRbStream` loaders (`512 KiB` recycled buffer each = `2 MiB` total)
/// so ClickHouse parses, sorts, and compresses 4 disjoint parts in parallel.
async fn stream_pg_rb_upserts_prepared<T>(
    u: &ChUnit<'_>,
    sql: &str,
    st: &[(&'static str, String)],
    rows: &[T],
    rt: &[(crate::wire::rowbinary::RbType, bool)],
    ver_suffix: Option<(u64, bool)>,
) -> Result<()>
where
    T: std::borrow::Borrow<crate::wire::pgoutput::Tuple>,
{
    let st_ref: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
    if ver_suffix.is_some() && rows.len() >= RB_PAR_STREAM_MIN_ROWS {
        let lanes = RB_PAR_STREAM_LANES.min(rows.len());
        let chunk_sz = rows.len().div_ceil(lanes);
        let futs = rows.chunks(chunk_sz).map(|slice| {
            let st_ref = &st_ref;
            async move {
                let mut stream = u.open_prepared_rb_stream(sql, st_ref).await?;
                let mut buf = Vec::with_capacity(RB_PAR_STREAM_CHUNK_BYTES + (64 << 10));
                for row in slice {
                    if let Err(e) = render_ch_row_rb(row.borrow(), rt, &mut buf) {
                        stream.abort();
                        return Err(e);
                    }
                    if let Some((ver, del)) = ver_suffix {
                        insert_only_suffix_rb(&mut buf, ver, del);
                    }
                    if buf.len() >= RB_PAR_STREAM_CHUNK_BYTES {
                        stream.send_slice(&buf).await?;
                        buf.clear();
                    }
                }
                if !buf.is_empty() {
                    stream.send_slice(&buf).await?;
                }
                stream.finish().await
            }
        });
        futures::future::try_join_all(futs).await?;
        return Ok(());
    }
    let mut stream = u.open_prepared_rb_stream(sql, &st_ref).await?;
    let mut buf = Vec::with_capacity(RB_STREAM_CHUNK_BYTES + (64 << 10));
    for row in rows {
        if let Err(e) = render_ch_row_rb(row.borrow(), rt, &mut buf) {
            stream.abort();
            return Err(e);
        }
        if let Some((ver, del)) = ver_suffix {
            insert_only_suffix_rb(&mut buf, ver, del);
        }
        if buf.len() >= RB_STREAM_CHUNK_BYTES {
            stream.send_slice(&buf).await?;
            buf.clear();
        }
    }
    if !buf.is_empty() {
        stream.send_slice(&buf).await?;
    }
    stream.finish().await
}

/// Stream PG binary-mode CDC upserts into ClickHouse in recycled `2 MiB`
/// `RowBinary` chunks (or 4×`512 KiB` parallel streams on `insert_only`).
async fn stream_pg_rb_upserts<T>(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    cols: &[String],
    rows: &[T],
    rt: &[(crate::wire::rowbinary::RbType, bool)],
    ver_suffix: Option<(u64, bool)>,
) -> Result<()>
where
    T: std::borrow::Borrow<crate::wire::pgoutput::Tuple>,
{
    let (sql, st) = u.prepare_owned_rb(dest_table, cols).await?;
    stream_pg_rb_upserts_prepared(u, &sql, &st, rows, rt, ver_suffix).await
}

/// Stream MySQL CDC upserts (`BinlogRaw` zero-copy OR text) into ClickHouse.
/// On `insert_only` (`ver_suffix.is_some()`) with `>= 16,384` rows, fans out
/// across 4 concurrent `ChOwnedRbStream` loaders (`512 KiB` recycled buffer
/// each = `2 MiB` total). Commits (`finish()`) ONLY after all 4 streams have
/// rendered 100% of rows cleanly without fallback (`ok == true`), so any
/// mid-batch fallback aborts all 4 uncommitted HTTP requests atomically.
async fn stream_text_rb_upserts_prepared<T>(
    u: &ChUnit<'_>,
    sql: &str,
    st: &[(&'static str, String)],
    rows: &[T],
    trt: &[(TextRb, bool)],
    ver_suffix: Option<(u64, bool)>,
) -> Result<bool>
where
    T: std::borrow::Borrow<crate::wire::pgoutput::Tuple>,
{
    let precompiled: Option<(usize, Vec<(BinlogRbOp, bool)>)> = rows
        .first()
        .and_then(|r| r.borrow().binlog_raw())
        .and_then(|(_, plan)| {
            compile_binlog_rb_ops(plan, trt).map(|ops| {
                (
                    plan as *const crate::wire::mybinlog::BinlogRawPlan as usize,
                    ops,
                )
            })
        });
    let st_ref: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
    if ver_suffix.is_some() && rows.len() >= RB_PAR_STREAM_MIN_ROWS {
        let lanes = RB_PAR_STREAM_LANES.min(rows.len());
        let chunk_sz = rows.len().div_ceil(lanes);
        let pre_ref = precompiled.as_ref();
        // Phase 1: open and stream all 4 lanes concurrently without committing
        // (`finish()`) yet, so a fallback in ANY lane aborts ALL 4 atomically.
        let futs = rows.chunks(chunk_sz).map(|slice| {
            let st_ref = &st_ref;
            async move {
                let mut stream = u.open_prepared_rb_stream(sql, st_ref).await?;
                let mut buf = Vec::with_capacity(RB_PAR_STREAM_CHUNK_BYTES + (64 << 10));
                let mut dc = TextDateCache::default();
                for row in slice {
                    let r = row.borrow();
                    let ok = if let Some((raw, plan)) = r.binlog_raw() {
                        if let Some((ptr_addr, ops)) = pre_ref {
                            if (plan as *const crate::wire::mybinlog::BinlogRawPlan as usize)
                                == *ptr_addr
                            {
                                render_binlog_raw_ops_row(raw, plan, ops, &mut buf, &mut dc)
                            } else {
                                match render_binlog_raw_row_rb(raw, plan, trt, &mut buf, &mut dc) {
                                    Ok(v) => v,
                                    Err(e) => {
                                        stream.abort();
                                        return Err(e);
                                    }
                                }
                            }
                        } else {
                            match render_binlog_raw_row_rb(raw, plan, trt, &mut buf, &mut dc) {
                                Ok(v) => v,
                                Err(e) => {
                                    stream.abort();
                                    return Err(e);
                                }
                            }
                        }
                    } else {
                        match render_ch_row_text_rb(r, trt, &mut buf, &mut dc) {
                            Ok(v) => v,
                            Err(e) => {
                                stream.abort();
                                return Err(e);
                            }
                        }
                    };
                    if !ok {
                        stream.abort();
                        return Ok(None);
                    }
                    if let Some((ver, del)) = ver_suffix {
                        insert_only_suffix_rb(&mut buf, ver, del);
                    }
                    if buf.len() >= RB_PAR_STREAM_CHUNK_BYTES {
                        stream.send_slice(&buf).await?;
                        buf.clear();
                    }
                }
                if !buf.is_empty() {
                    stream.send_slice(&buf).await?;
                }
                Ok(Some(stream))
            }
        });
        let ready = futures::future::try_join_all(futs).await?;
        if ready.iter().any(Option::is_none) {
            for s in ready.into_iter().flatten() {
                s.abort();
            }
            return Ok(false);
        }
        // Phase 2: commit all 4 streams concurrently.
        futures::future::try_join_all(ready.into_iter().flatten().map(|s| s.finish())).await?;
        return Ok(true);
    }
    let mut stream = u.open_prepared_rb_stream(sql, &st_ref).await?;
    let mut buf = Vec::with_capacity(RB_STREAM_CHUNK_BYTES + (64 << 10));
    let mut dc = TextDateCache::default();
    for row in rows {
        let r = row.borrow();
        let ok = if let Some((raw, plan)) = r.binlog_raw() {
            if let Some((ptr_addr, ref ops)) = precompiled {
                if (plan as *const crate::wire::mybinlog::BinlogRawPlan as usize) == ptr_addr {
                    render_binlog_raw_ops_row(raw, plan, ops, &mut buf, &mut dc)
                } else {
                    match render_binlog_raw_row_rb(raw, plan, trt, &mut buf, &mut dc) {
                        Ok(v) => v,
                        Err(e) => {
                            stream.abort();
                            return Err(e);
                        }
                    }
                }
            } else {
                match render_binlog_raw_row_rb(raw, plan, trt, &mut buf, &mut dc) {
                    Ok(v) => v,
                    Err(e) => {
                        stream.abort();
                        return Err(e);
                    }
                }
            }
        } else {
            match render_ch_row_text_rb(r, trt, &mut buf, &mut dc) {
                Ok(v) => v,
                Err(e) => {
                    stream.abort();
                    return Err(e);
                }
            }
        };
        if !ok {
            stream.abort();
            return Ok(false);
        }
        if let Some((ver, del)) = ver_suffix {
            insert_only_suffix_rb(&mut buf, ver, del);
        }
        if buf.len() >= RB_STREAM_CHUNK_BYTES {
            stream.send_slice(&buf).await?;
            buf.clear();
        }
    }
    if !buf.is_empty() {
        stream.send_slice(&buf).await?;
    }
    stream.finish().await?;
    Ok(true)
}

async fn stream_text_rb_upserts<T>(
    u: &mut ChUnit<'_>,
    dest_table: &str,
    cols: &[String],
    rows: &[T],
    trt: &[(TextRb, bool)],
    ver_suffix: Option<(u64, bool)>,
) -> Result<bool>
where
    T: std::borrow::Borrow<crate::wire::pgoutput::Tuple>,
{
    let (sql, st) = u.prepare_owned_rb(dest_table, cols).await?;
    stream_text_rb_upserts_prepared(u, &sql, &st, rows, trt, ver_suffix).await
}

#[inline]
fn rb_render_workers(n_rows: usize) -> usize {
    if n_rows < 16_384 {
        return 1;
    }
    let cores = crate::pipeline::cpu_limit_cores()
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(1.0, |n| n.get() as f64));
    if cores < 1.5 {
        1
    } else {
        (cores.floor() as usize).clamp(2, 4).min(n_rows)
    }
}

/// Render PG binary-mode CDC tuples into one or more ClickHouse `RowBinary`
/// chunks (parallelized across up to 4 threads on multi-core containers with
/// zero chunk-concatenation copy).
fn render_rows_pg_rb_chunks<T>(
    rows: &[T],
    rt: &[(crate::wire::rowbinary::RbType, bool)],
    ver_suffix: Option<(u64, bool)>,
    cap_hint: usize,
) -> Result<Vec<Vec<u8>>>
where
    T: std::borrow::Borrow<crate::wire::pgoutput::Tuple> + Sync,
{
    let n_workers = rb_render_workers(rows.len());
    if n_workers <= 1 {
        let mut out = Vec::with_capacity(cap_hint);
        for row in rows {
            render_ch_row_rb(row.borrow(), rt, &mut out)?;
            if let Some((ver, del)) = ver_suffix {
                insert_only_suffix_rb(&mut out, ver, del);
            }
        }
        return Ok(vec![out]);
    }
    let chunk_sz = rows.len().div_ceil(n_workers);
    let parts: Vec<Result<Vec<u8>>> = std::thread::scope(|s| {
        let handles: Vec<std::thread::ScopedJoinHandle<'_, Result<Vec<u8>>>> = rows
            .chunks(chunk_sz)
            .map(|slice| {
                let per_cap = (cap_hint / n_workers).max(4096);
                s.spawn(move || -> Result<Vec<u8>> {
                    let mut sub = Vec::with_capacity(per_cap);
                    for row in slice {
                        render_ch_row_rb(row.borrow(), rt, &mut sub)?;
                        if let Some((ver, del)) = ver_suffix {
                            insert_only_suffix_rb(&mut sub, ver, del);
                        }
                    }
                    Ok(sub)
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("pg rowbinary render worker"))
            .collect()
    });
    let mut chunks = Vec::with_capacity(parts.len());
    for p in parts {
        chunks.push(p?);
    }
    Ok(chunks)
}

/// Render a batch of MySQL CDC tuples (`BinlogRaw` zero-copy binary OR text)
/// into one or more ClickHouse `RowBinary` chunks without allocating or copying
/// into a combined buffer.
fn render_rows_text_rb_chunks<T>(
    rows: &[T],
    trt: &[(TextRb, bool)],
    ver_suffix: Option<(u64, bool)>,
    cap_hint: usize,
) -> Result<Option<Vec<Vec<u8>>>>
where
    T: std::borrow::Borrow<crate::wire::pgoutput::Tuple> + Sync,
{
    // Precompile the flat `[BinlogRbOp]` opcode table ONCE per batch when rows
    // share the same `BinlogRawPlan` (the 99.99% case on MySQL -> ClickHouse).
    let precompiled: Option<(usize, Vec<(BinlogRbOp, bool)>)> = rows
        .first()
        .and_then(|r| r.borrow().binlog_raw())
        .and_then(|(_, plan)| {
            compile_binlog_rb_ops(plan, trt).map(|ops| {
                (
                    plan as *const crate::wire::mybinlog::BinlogRawPlan as usize,
                    ops,
                )
            })
        });

    let n_workers = rb_render_workers(rows.len());
    if n_workers <= 1 {
        let mut out = Vec::with_capacity(cap_hint);
        let mut dc = TextDateCache::default();
        for row in rows {
            let r = row.borrow();
            let ok = if let Some((raw, plan)) = r.binlog_raw() {
                if let Some((ptr_addr, ref ops)) = precompiled {
                    if (plan as *const crate::wire::mybinlog::BinlogRawPlan as usize) == ptr_addr {
                        render_binlog_raw_ops_row(raw, plan, ops, &mut out, &mut dc)
                    } else {
                        render_binlog_raw_row_rb(raw, plan, trt, &mut out, &mut dc)?
                    }
                } else {
                    render_binlog_raw_row_rb(raw, plan, trt, &mut out, &mut dc)?
                }
            } else {
                render_ch_row_text_rb(r, trt, &mut out, &mut dc)?
            };
            if !ok {
                return Ok(None);
            }
            if let Some((ver, del)) = ver_suffix {
                insert_only_suffix_rb(&mut out, ver, del);
            }
        }
        return Ok(Some(vec![out]));
    }
    let pre_ref = precompiled.as_ref();
    let chunk_sz = rows.len().div_ceil(n_workers);
    let parts: Vec<Result<Option<Vec<u8>>>> = std::thread::scope(|s| {
        let handles: Vec<std::thread::ScopedJoinHandle<'_, Result<Option<Vec<u8>>>>> = rows
            .chunks(chunk_sz)
            .map(|slice| {
                let per_cap = (cap_hint / n_workers).max(4096);
                s.spawn(move || -> Result<Option<Vec<u8>>> {
                    let mut sub = Vec::with_capacity(per_cap);
                    let mut dc = TextDateCache::default();
                    for row in slice {
                        let r = row.borrow();
                        let ok = if let Some((raw, plan)) = r.binlog_raw() {
                            if let Some((ptr_addr, ops)) = pre_ref {
                                if (plan as *const crate::wire::mybinlog::BinlogRawPlan as usize)
                                    == *ptr_addr
                                {
                                    render_binlog_raw_ops_row(
                                        raw,
                                        plan,
                                        ops,
                                        &mut sub,
                                        &mut dc,
                                    )
                                } else {
                                    render_binlog_raw_row_rb(raw, plan, trt, &mut sub, &mut dc)?
                                }
                            } else {
                                render_binlog_raw_row_rb(raw, plan, trt, &mut sub, &mut dc)?
                            }
                        } else {
                            render_ch_row_text_rb(r, trt, &mut sub, &mut dc)?
                        };
                        if !ok {
                            return Ok(None);
                        }
                        if let Some((ver, del)) = ver_suffix {
                            insert_only_suffix_rb(&mut sub, ver, del);
                        }
                    }
                    Ok(Some(sub))
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("rowbinary render worker"))
            .collect()
    });
    let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(parts.len());
    for p in parts {
        match p? {
            Some(v) => chunks.push(v),
            None => return Ok(None),
        }
    }
    Ok(Some(chunks))
}

fn render_ch_row_text_rb(
    row: &crate::wire::pgoutput::Tuple,
    types: &[(TextRb, bool)],
    out: &mut Vec<u8>,
    dc: &mut TextDateCache,
) -> Result<bool> {
    if row.len() != types.len() {
        return Err(Error::Transfer(format!(
            "log_based: row has {} columns but the destination table declared {}",
            row.len(),
            types.len()
        )));
    }
    for (i, cell) in row.views().enumerate() {
        let (ty, nullable) = types[i];
        match cell {
            crate::wire::pgoutput::Cellv::Null => {
                if !nullable {
                    return Ok(false); // let TSV path produce exact CH error
                }
                out.push(1);
            }
            crate::wire::pgoutput::Cellv::Text(t) => {
                if nullable {
                    out.push(0);
                }
                if !encode_text_rb_cell(t, ty, out, dc) {
                    return Ok(false);
                }
            }
            crate::wire::pgoutput::Cellv::UnchangedToast => {
                return Err(Error::Transfer(
                    "log_based: unchanged-TOAST cell reached the bulk path — collapse bug".into(),
                ));
            }
        }
    }
    Ok(true)
}

fn render_ch_key_text_rb(
    key: &[Vec<u8>],
    types: &[(TextRb, bool)],
    out: &mut Vec<u8>,
    dc: &mut TextDateCache,
) -> Result<bool> {
    if key.len() != types.len() {
        return Ok(false);
    }
    for (i, cell) in key.iter().enumerate() {
        let (ty, nullable) = types[i];
        if nullable {
            out.push(0);
        }
        if !encode_text_rb_cell(cell, ty, out, dc) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// (RbType, nullable) per column from the destination table's DESCRIBE map;
/// `None` (→ the whole table stays TSV) when any column's type is outside
/// `rb_type_from_ch`'s covered set.
pub(crate) fn rb_types_for(
    cols: &[String],
    types: &std::collections::HashMap<String, String>,
    oids: &[u32],
) -> Option<Vec<(crate::wire::rowbinary::RbType, bool)>> {
    cols.iter()
        .enumerate()
        .map(|(i, c)| {
            let name = types.get(c)?;
            let (ch, nullable) = crate::wire::rowbinary::rb_type_from_ch(name)?;
            let ty = crate::wire::rowbinary::rb_type_for_cdc(*oids.get(i)?, ch, name)?;
            Some((ty, nullable))
        })
        .collect()
}

mod store {
    use super::{
        ch_engine_ok, ch_partition_expr, ch_rebuild_ok, current_view_sql, is_shape_ok, CL_AT,
        CL_BASELINE, CL_LSN, CL_OP, CL_SEQ, JOURNAL, PENDING, STATE_CURSOR,
    };
    use crate::error::{Error, Result};
    use crate::guard::GuardStore;
    use crate::lease::{
        no_longer_holds, owned_margin_secs, ttl_secs, Fence, LeaseStore, Watermark,
    };
    use crate::logbased::replay::{
        parse_ceiling, parse_facts, parse_pending, MarkerRow, Pending, StampFacts,
    };
    use crate::logbased::rowtext::copy_escape;
    use crate::naming::{artifact_ident, artifact_ident_tok, Artifact, ROOMY};
    use crate::sink::clickhouse::{ch_ident, ch_str, ChConn, ChGuard};
    use std::collections::{HashMap, HashSet};
    use std::sync::Mutex;

    pub(crate) struct ChStore {
        ch: ChConn,
        /// DDL this connection has already issued. `CREATE TABLE IF NOT
        /// EXISTS` is idempotent but not free: it is a full HTTP round trip
        /// against a window that only has ~7 of them, repeated for every
        /// window of every table. The first window creates; the rest remember.
        ensured: Mutex<HashSet<String>>,
        /// Once-per-run verdict of `patch_ok` (None = not probed yet).
        patch: Mutex<Option<bool>>,
        /// Column types per table, for `input()` structures. Invalidated by
        /// every op that changes a table's shape.
        structures: Mutex<HashMap<String, std::sync::Arc<HashMap<String, String>>>>,
        /// The last successful pin per key set, by the CLIENT clock. A unit
        /// opened inside the previous pin's early window reuses it instead of
        /// reading the lease again (see `cached_pin`).
        pins: Mutex<HashMap<String, CachedPin>>,
        /// Once-per-run insert-only verdict per destination table (design
        /// §14): a Replacing-family engine carrying `_apitap_ver` and
        /// `_apitap_deleted` takes the tombstone path instead of
        /// delete-then-insert. One catalog round trip per table, cached:
        /// the engine shape and the sorting key's columns.
        insert_only: Mutex<HashMap<String, (bool, Vec<String>, String)>>,
        /// The verdict an apply reached for a table, shape AND sorting key
        /// against the replica identity (deep review D9). The parallel gate
        /// reads it; a table not applied yet is not proven insert-only.
        insert_only_verdict: Mutex<HashMap<String, bool>>,
        #[cfg(test)]
        pub(super) ops: Mutex<Vec<&'static str>>,
    }

    /// A successful pin, kept across the units of one key set. `e0` is the
    /// deadline the lease read proved; `budget` is what it left at read time,
    /// by the client clock. Reuse is gated on the same early threshold `keep`
    /// uses, so the cache never outlives the proof window by more than
    /// `budget/8` — and a claim needs `expires_at <= now`, which the cached
    /// `e0` still refutes.
    struct CachedPin {
        e0: u64,
        budget: std::time::Duration,
        at: std::time::Instant,
    }

    /// One unit: a set of lease keys and the run that holds them. ClickHouse
    /// has no transaction to open, so the unit is the predicate every write
    /// carries.
    pub(crate) struct ChUnit<'a> {
        s: &'a ChStore,
        keys: Vec<String>,
        token: String,
        pin: Pin,
        /// An owned statement was sent since the pin: the next re-pin owes
        /// the proof that it ran under the pinned deadline (`repin`'s
        /// continuity). With none sent there is nothing to prove, and a
        /// re-pin is a fresh one — the changelog rebuild's CTAS is unfenced
        /// and unbounded, and a CTAS longer than the pin's budget used to fail
        /// a live claim on every run.
        owed: bool,
    }

    /// A unit's time fence, pinned. Every statement of the unit carries
    /// `now + margin < e0` (`pinned_pred`) besides the live `owner_pred`.
    ///
    /// The live margin alone is not monotone: it dips while renewals fail or
    /// the process is stopped, and comes back with the next renewal. A
    /// statement evaluated in the dip writes nothing and says nothing — an
    /// `INSERT … WHERE false` succeeds — so a later statement, the watermark
    /// INSERT included, could pass after an earlier one was fenced out, and
    /// record a window that never landed. Against a fixed `e0` the fence only
    /// ever closes: the first statement that fails it fails every statement
    /// after it, the watermark writes no row, and the window replays.
    ///
    /// Renewals only raise `expires_at`, so while the rows stay unclaimed the
    /// live `expires_at` is at least `e0`, and the pinned test is at least as
    /// strict as the live one.
    struct Pin {
        /// The lowest `expires_at` among the unit's rows, epoch micros by the
        /// SERVER clock, as of the last read that proved no gap.
        e0: u64,
        /// When it was pinned and what it leaves (`e0 - now - margin`), by the
        /// client clock. Only WHEN to re-pin is decided with these, never
        /// whether a statement may write.
        at: std::time::Instant,
        budget: std::time::Duration,
    }

    pub(super) fn pinned_pred(e0: u64, margin_us: u64) -> String {
        format!("toUnixTimestamp64Micro(now64(6)) + {margin_us} < {e0}")
    }

    /// The verdict of a pin read: the server's `now`, the lowest live
    /// `expires_at` among the unit's unclaimed rows and how many of its keys
    /// those are, against the deadline the unit carried until now (`prev`,
    /// none at open). `Some(new e0)` only when every row is still unclaimed
    /// with more than the margin left AND the read itself still passes the old
    /// deadline — which proves every earlier statement (each started before
    /// this read) passed it too. Otherwise one of them may have been fenced
    /// out without a word, and the unit must not go on to a watermark.
    pub(super) fn repin(
        now: u64,
        e: u64,
        owned: usize,
        keys: usize,
        margin_us: u64,
        prev: Option<u64>,
    ) -> Option<u64> {
        let live = owned == keys && now.saturating_add(margin_us) < e;
        let continuous = prev.map_or(true, |p| now.saturating_add(margin_us) < p);
        (live && continuous).then_some(e)
    }

    fn margin_us() -> u64 {
        owned_margin_secs() * 1_000_000
    }

    /// The reuse verdict for a cached pin: `Some((e0, remaining budget))`
    /// while less than an eighth of the budget has elapsed, `None` after —
    /// the same threshold that makes a long unit re-read its pin, applied
    /// across units. Pure, so the boundary is unit-tested.
    pub(super) fn reuse_cached(
        e0: u64,
        budget: std::time::Duration,
        elapsed: std::time::Duration,
    ) -> Option<(u64, std::time::Duration)> {
        (!repin_due(elapsed, budget, false)).then(|| (e0, budget.saturating_sub(elapsed)))
    }

    /// Whether a unit re-reads its pin before its next statement: when forced,
    /// or once an EIGHTH of the pin's budget is spent. Early, so an owned
    /// statement starts with most of the budget ahead of it: the re-pin after
    /// it must still pass the old deadline, and a statement that started with
    /// half the budget left (the rule until this) could not run past that half
    /// without failing a live claim — a lightweight DELETE of a minute at TTL
    /// 300 replayed its window for ever. Short windows still never re-read.
    pub(super) fn repin_due(
        elapsed: std::time::Duration,
        budget: std::time::Duration,
        force: bool,
    ) -> bool {
        force || elapsed >= budget / 8
    }

    /// The ownership predicate a statement carries: this run's lease row
    /// exists, is not collected, and has more than `margin` seconds of life.
    /// The margin is what makes a predicate evaluated at the statement's START
    /// good for its whole run: the statement is bounded to the same margin
    /// server-side (`owned_settings`), and a claim needs the row LAPSED.
    pub(super) fn owner_pred(key: &str, tok: &str, margin: u64) -> String {
        format!(
            "1 IN (SELECT toUInt8(count() > 0 AND argMax(collected, seq) = 0 AND \
             argMax(expires_at, seq) > now64(6) + INTERVAL {margin} SECOND) \
             FROM `{t}` WHERE dest_key = '{k}' AND token = '{tok}')",
            t = crate::lease::LEASE_TABLE,
            k = ch_str(key),
            tok = ch_str(tok),
        )
    }

    /// Every owned statement ends before its predicate could go stale.
    fn owned_settings() -> Vec<(&'static str, String)> {
        let m = owned_margin_secs().to_string();
        vec![
            ("max_execution_time", m.clone()),
            ("http_receive_timeout", m),
        ]
    }

    /// `input()`'s structure for `cols`, typed from the table. Quoted as a
    /// string literal: a type carries quotes of its own (`DateTime64(6, 'UTC')`,
    /// `Enum8('a' = 1)`).
    pub(super) fn structure(cols: &[String], types: &HashMap<String, String>) -> Result<String> {
        cols.iter()
            .map(|c| {
                types
                    .get(c)
                    .map(|t| format!("{} {t}", ch_ident(c)))
                    .ok_or_else(|| {
                        Error::Transfer(format!(
                            "log_based: column {c} is not in the destination table"
                        ))
                    })
            })
            .collect::<Result<Vec<_>>>()
            .map(|v| v.join(", "))
    }

    pub(super) fn insert_owned_sql(
        table: &str,
        cols: &[String],
        structure: &str,
        pred: &str,
    ) -> String {
        let cl = cols
            .iter()
            .map(|c| ch_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "INSERT INTO {t} ({cl}) SELECT {cl} FROM input('{s}') WHERE {pred} FORMAT TabSeparated",
            t = ch_ident(table),
            s = ch_str(structure),
        )
    }

    /// The P4 twin of `insert_owned_sql`: same `input()` structure, same
    /// ownership predicate, RowBinary body.
    pub(super) fn insert_owned_rb_sql(
        table: &str,
        cols: &[String],
        structure: &str,
        pred: &str,
    ) -> String {
        let cl = cols
            .iter()
            .map(|c| ch_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "INSERT INTO {t} ({cl}) SELECT {cl} FROM input('{s}') WHERE {pred} FORMAT RowBinary",
            t = ch_ident(table),
            s = ch_str(structure),
        )
    }

    /// The structure `input()` is told for the one-statement mark set.
    pub(super) const STATE_BATCH_INPUT: &str =
        "dest_key String, dest_table String, source_id String, watermark String, rows UInt64";

    /// One window's whole mark set as ONE `_apitap_state` INSERT: each member
    /// is a row of `input()`, and each row is fenced by ITS OWN lease row —
    /// the same "exists, not collected, more than the margin left" predicate
    /// `owner_pred` spells per key, lifted to set membership — plus the unit's
    /// pinned deadline, so the statement writes a row only where this run
    /// still owns the table and its proof is continuous. The count the server
    /// reports must equal the number of marks, or the window refuses and
    /// replays (`written_rows` semantics: partial = not owner).
    pub(super) fn state_batch_sql(
        token: &str,
        margin: u64,
        e0: u64,
        margin_us: u64,
        keys: &[(&str, &str)],
    ) -> String {
        format!(
            "INSERT INTO `_apitap_state` (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
             SELECT dest_table, source_id, '{cursor}', watermark, 'log_based', rows, {version} \
             FROM input('{structure}') \
             WHERE dest_key IN (SELECT dest_key FROM `{lease}` WHERE token = '{tok}' GROUP BY dest_key \
                   HAVING count() > 0 AND argMax(collected, seq) = 0 AND \
                   argMax(expires_at, seq) > now64(6) + INTERVAL {margin} SECOND) \
             AND {pinned} FORMAT TabSeparated",
            cursor = ch_str(STATE_CURSOR),
            structure = ch_str(STATE_BATCH_INPUT),
            lease = crate::lease::LEASE_TABLE,
            tok = ch_str(token),
            pinned = pinned_pred(e0, margin_us),
            version = crate::sink::clickhouse::state_version_expr(keys),
        )
    }

    /// One TabSeparated `_apitap_state` row of the batch's `input()` body.
    pub(super) fn render_state_batch_row(
        key: &str,
        table: &str,
        source_id: &str,
        watermark: &str,
        rows: u64,
        buf: &mut Vec<u8>,
    ) {
        copy_escape(key.as_bytes(), buf);
        buf.push(b'\t');
        copy_escape(table.as_bytes(), buf);
        buf.push(b'\t');
        copy_escape(source_id.as_bytes(), buf);
        buf.push(b'\t');
        copy_escape(watermark.as_bytes(), buf);
        buf.push(b'\t');
        buf.extend_from_slice(rows.to_string().as_bytes());
        buf.push(b'\n');
    }

    impl ChStore {
        pub(crate) fn connect(url: &str) -> Result<Self> {
            Ok(Self {
                ch: ChConn::parse(url)?,
                ensured: Default::default(),
                patch: Default::default(),
                structures: Default::default(),
                pins: Default::default(),
                insert_only: Default::default(),
                insert_only_verdict: Default::default(),
                #[cfg(test)]
                ops: Default::default(),
            })
        }

        fn note(&self, _op: &'static str) {
            #[cfg(test)]
            self.ops.lock().unwrap().push(_op);
        }

        /// The verdict an apply of `table` reached — the parallel-apply gate
        /// (review P0-7) asks it before a window opens its units. A table no
        /// window has applied yet is not proven, so its first window runs
        /// serially.
        pub(crate) async fn insert_only(&self, table: &str) -> bool {
            self.insert_only_verdict
                .lock()
                .unwrap()
                .get(table)
                .copied()
                .unwrap_or(false)
        }

        /// Whether `table` takes the tombstone path: the engine shape, AND a
        /// sorting key that is exactly the replica identity `pk`. A tombstone
        /// carries the key columns only and ReplacingMergeTree collapses by
        /// the WHOLE sorting key, so with ORDER BY (tenant_id, id) over key
        /// id a delete landed at (0, id) and the live row stayed, and a
        /// tenant change left two rows (deep review D9). Such a table applies
        /// by delete-then-insert, which addresses rows by the key.
        pub(crate) async fn insert_only_for(&self, table: &str, pk: &[String]) -> bool {
            let (shape, sorting, _) = self.detect_insert_only(table).await;
            let keyed = {
                let mut a: Vec<&str> = sorting.iter().map(String::as_str).collect();
                let mut b: Vec<&str> = pk.iter().map(String::as_str).collect();
                a.sort_unstable();
                b.sort_unstable();
                a == b
            };
            let v = shape && keyed;
            let first = self
                .insert_only_verdict
                .lock()
                .unwrap()
                .insert(table.to_string(), v)
                .is_none();
            if first && v {
                crate::progress::note(&format!(
                    "insert-only apply: {table} (ReplacingMergeTree with tombstones; \
                     readers need FINAL or __current)"
                ));
            } else if first && shape {
                crate::progress::note(&format!(
                    "{table} is ReplacingMergeTree(_apitap_ver, _apitap_deleted) but its \
                     ORDER BY ({}) is not the key ({}): a tombstone would miss the row, so \
                     it applies by delete-then-insert. If 0.62.x already applied to it, \
                     a deleted key may still show and a key moved off its ORDER BY may \
                     show twice: re-bootstrap the table to repair those",
                    sorting.join(", "),
                    pk.join(", ")
                ));
            }
            v
        }

        /// Insert-only detection (design §14): one catalog round trip per
        /// table per run. Any failure — unknown table, old server without
        /// `system.columns`, transport — reads as "not insert-only", which is
        /// exactly today's behaviour. The engine spelling rides along for the
        /// apply-time collapse check (`precheck_mode`): a lane's table is not
        /// insert-only and still must not be a collapsing engine over an
        /// empty sorting key.
        async fn detect_insert_only(&self, table: &str) -> (bool, Vec<String>, String) {
            if let Some(v) = self.insert_only.lock().unwrap().get(table) {
                return v.clone();
            }
            let tbl = ch_str(table);
            // A LEFT JOIN, not correlated subqueries: ClickHouse refuses a
            // subquery that reads the parent's non-constant columns
            // (UNSUPPORTED_METHOD on 24.8), and the silent failure cost a
            // build cycle — the error now reaches APITAP_DEBUG.
            let body = match self
                .ch
                .read(&format!(
                    "SELECT t.engine_full, countIf(c.name = '_apitap_ver' AND c.type = 'UInt64'), \
                            countIf(c.name = '_apitap_deleted' AND c.type = 'UInt8'), \
                            t.sorting_key \
                     FROM system.tables t \
                     LEFT JOIN system.columns c ON c.database = t.database AND c.table = t.name \
                     WHERE t.database = currentDatabase() AND t.name = '{tbl}' \
                     GROUP BY t.engine_full, t.sorting_key LIMIT 1 FORMAT TabSeparated"
                ))
                .await
            {
                Ok(b) => b,
                Err(e) => {
                    if std::env::var("APITAP_DEBUG").is_ok() {
                        eprintln!("[insert-only] detection query failed for {table}: {e}");
                    }
                    String::new()
                }
            };
            let mut f = body.trim().split('\t');
            let engine = f.next().unwrap_or("").trim();
            let has_ver = f.next().unwrap_or("0").trim() == "1";
            let has_deleted = f.next().unwrap_or("0").trim() == "1";
            let sorting = super::sorting_cols(f.next().unwrap_or(""));
            let v = (
                super::is_insert_only_shape(engine, has_ver, has_deleted),
                sorting,
                engine.to_string(),
            );
            self.insert_only
                .lock()
                .unwrap()
                .insert(table.to_string(), v.clone());
            v
        }

        pub(crate) fn ch_guard(&self) -> ChGuard {
            ChGuard::new(self.ch.clone(), None)
        }

        /// True the FIRST time this connection is asked about `key`.
        fn first_time(&self, key: &str) -> bool {
            self.ensured.lock().unwrap().insert(key.to_string())
        }

        fn patched(&self, table: &str) -> bool {
            self.ensured
                .lock()
                .unwrap()
                .contains(&format!("\u{1}patch\u{1}{table}"))
        }

        /// Patch-part deletes (`lightweight_delete_mode='lightweight_update'`)
        /// turn the per-window DELETE from a part REWRITE into a patch-part
        /// write. Probed once per run: server >= 25.7 required (the setting
        /// does not exist below), and correctness of OUR predicate shape —
        /// including parts born before the ALTER — was verified against
        /// 25.8.29. 24.8 LTS destinations keep the rewrite path untouched.
        /// `APITAP_PATCH_DELETE=0` is the kill switch (and the A/B lever).
        async fn patch_ok(&self) -> bool {
            if std::env::var("APITAP_PATCH_DELETE").as_deref() == Ok("0") {
                return false;
            }
            if let Some(v) = *self.patch.lock().unwrap() {
                return v;
            }
            let ok = match self.ch.read("SELECT version()").await {
                Ok(body) => {
                    let mut it = body.trim().split('.');
                    let maj: u32 = it.next().and_then(|x| x.parse().ok()).unwrap_or(0);
                    let min: u32 = it.next().and_then(|x| x.parse().ok()).unwrap_or(0);
                    maj > 25 || (maj == 25 && min >= 7)
                }
                Err(_) => false,
            };
            *self.patch.lock().unwrap() = Some(ok);
            ok
        }

        async fn ensure_journal_table(&self) -> Result<()> {
            if !self.first_time("\u{1}journal") {
                return Ok(());
            }
            self.ch
                .exec(&format!(
                    "CREATE TABLE IF NOT EXISTS {JOURNAL} (\
                       dest_table String, k String, row String, ver UInt64) \
                     ENGINE = ReplacingMergeTree(ver) ORDER BY (dest_table, k)"
                ))
                .await?;
            Ok(())
        }

        async fn ensure_state_table(&self) -> Result<()> {
            if !self.first_time("\u{1}state") {
                return Ok(());
            }
            self.ch
                .exec(
                    "CREATE TABLE IF NOT EXISTS `_apitap_state` (\
                       dest_table String, source_id String, cursor_col String, \
                       watermark String, mode String, last_rows UInt64, \
                       synced_at DateTime64(6, 'UTC') DEFAULT now64(6)) \
                     ENGINE = ReplacingMergeTree(synced_at) ORDER BY (dest_table, source_id)",
                )
                .await?;
            Ok(())
        }

        /// The changelog append's intent marker: "a window starting at `lsn`,
        /// drained to `end_lsn`, is appending its `events` from `seq_base`".
        /// Its own table rather than a row in `_apitap_state`, because that one
        /// is `ReplacingMergeTree ORDER BY (dest_table, source_id)` — a second
        /// row for the same pair does not sit beside the watermark, it
        /// REPLACES it.
        ///
        /// 0.56.0 created it with `lsn` alone: the three columns are added in
        /// place, and the rows it wrote read `events = 0`, which is how
        /// `replay::parse_pending` knows them for 0.56.0's (base 0, no count).
        /// Remembered only once both statements answered.
        async fn ensure_pending_table(&self) -> Result<()> {
            let key = "\u{1}pending";
            if self.ensured.lock().unwrap().contains(key) {
                return Ok(());
            }
            self.ch
                .exec(&format!(
                    "CREATE TABLE IF NOT EXISTS {PENDING} (\
                       dest_table String, source_id String, lsn UInt64, \
                       seq_base UInt32 DEFAULT 0, end_lsn UInt64 DEFAULT 0, events UInt64 DEFAULT 0, \
                       at DateTime64(6, 'UTC') DEFAULT now64(6)) \
                     ENGINE = ReplacingMergeTree(at) ORDER BY (dest_table, source_id)"
                ))
                .await?;
            self.ch
                .exec(&format!(
                    "ALTER TABLE {PENDING} ADD COLUMN IF NOT EXISTS seq_base UInt32 DEFAULT 0, \
                     ADD COLUMN IF NOT EXISTS end_lsn UInt64 DEFAULT 0, \
                     ADD COLUMN IF NOT EXISTS events UInt64 DEFAULT 0"
                ))
                .await?;
            self.ensured.lock().unwrap().insert(key.to_string());
            Ok(())
        }

        /// Refuse a clustered (Replicated*) destination table, loudly, before
        /// the CDC apply touches it.
        ///
        /// Every object this file creates for itself — the `_apitap_state`
        /// watermark, the per-run key table, the changelog rebuild and its
        /// `__current` view — is node-local DDL, no ON CLUSTER. The bootstrap
        /// rides the bulk sink, which DOES thread on_cluster, so on a cluster
        /// the destination table would exist on every node while apitap's
        /// sidecars existed only on whichever node the balancer routed. A later
        /// drain lands where they are missing — or reads a stale node-local
        /// watermark and silently skips a window. The verdict comes from the
        /// table's ENGINE, not the run's options: a pre-created Replicated
        /// table diverges exactly the same way with no options passed at all.
        /// Memoized per table once the table has been SEEN: a table that does
        /// not exist yet passes, and is asked again by the first state write.
        /// The changelog rebuild's own check: a Replicated destination is
        /// refused whatever APITAP_CH_CDC_ALLOW_REPLICATED says.
        pub(super) async fn refuse_replicated_rebuild(&self, dest_table: &str) -> Result<()> {
            let eng = self
                .ch
                .read(&format!(
                    "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = '{t}'",
                    t = ch_str(dest_table),
                ))
                .await?;
            ch_rebuild_ok(dest_table, eng.trim())
        }

        pub(super) async fn refuse_clustered(&self, dest_table: &str) -> Result<()> {
            let key = format!("\u{1}cluster\u{1}{dest_table}");
            if self.ensured.lock().unwrap().contains(&key) {
                return Ok(());
            }
            let eng = self
                .ch
                .read(&format!(
                    "SELECT engine FROM system.tables WHERE database = currentDatabase() AND name = '{t}'",
                    t = ch_str(dest_table),
                ))
                .await?;
            ch_engine_ok(dest_table, eng.trim())?;
            if !eng.trim().is_empty() {
                self.ensured.lock().unwrap().insert(key);
            }
            Ok(())
        }

        /// The table's columns, in order, with their types.
        pub(crate) async fn columns(&self, table: &str) -> Result<Vec<(String, String)>> {
            // TabSeparatedRaw, not TabSeparated: TSV escapes single quotes, so a
            // `DateTime64(6, 'UTC')` column would come back as
            // `DateTime64(6, \'UTC\')` and land verbatim in a CAST or input().
            let desc = self
                .ch
                .read(&format!(
                    "SELECT name, type FROM system.columns WHERE database = currentDatabase() \
                     AND table = '{t}' ORDER BY position FORMAT TabSeparatedRaw",
                    t = ch_str(table),
                ))
                .await?;
            let mut cols = Vec::new();
            for line in desc.lines().filter(|l| !l.is_empty()) {
                let mut it = line.splitn(2, '\t');
                let (Some(n), Some(ty)) = (it.next(), it.next()) else {
                    continue;
                };
                cols.push((n.to_string(), ty.to_string()));
            }
            Ok(cols)
        }

        async fn types(&self, table: &str) -> Result<std::sync::Arc<HashMap<String, String>>> {
            if let Some(t) = self.structures.lock().unwrap().get(table) {
                return Ok(t.clone());
            }
            let map: HashMap<String, String> = self.columns(table).await?.into_iter().collect();
            let t = std::sync::Arc::new(map);
            self.structures
                .lock()
                .unwrap()
                .insert(table.to_string(), t.clone());
            Ok(t)
        }

        fn forget_shape(&self, table: &str) {
            self.structures.lock().unwrap().remove(table);
        }

        /// This table's state row, whichever lane wrote it (the one read both
        /// lanes send: `sink::clickhouse::state_read_sql`).
        pub(crate) async fn read_state(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<crate::naming::StateRow>> {
            // Run admission: read_state is the FIRST thing a run asks this
            // destination, for every table — the moment to notice a clustered
            // target and refuse before a bootstrap or a drain moves any data.
            self.refuse_clustered(dest_table).await?;
            let body = match self
                .ch
                .read(&crate::sink::clickhouse::state_read_sql(
                    dest_table, source_id,
                ))
                .await
            {
                Ok(b) => b,
                // No state table at all = fresh destination.
                Err(Error::Transfer(m))
                    if m.contains("UNKNOWN_TABLE") || m.contains("doesn't exist") =>
                {
                    return Ok(None)
                }
                Err(e) => return Err(e),
            };
            crate::sink::clickhouse::state_row_of(&body)
        }

        /// Batched text-watermark lookup for a whole group in one round-trip
        /// per chunk (used for `server-identity:mysql-cols:` on 200+ table groups).
        pub(crate) async fn read_state_texts(
            &self,
            pairs: &[(&str, &str)],
        ) -> Result<HashMap<(String, String), String>> {
            let mut out = HashMap::new();
            if pairs.is_empty() {
                return Ok(out);
            }
            for chunk in pairs.chunks(400) {
                let mut tuple_list = String::new();
                for (i, (dt, sid)) in chunk.iter().enumerate() {
                    if i > 0 {
                        tuple_list.push(',');
                    }
                    tuple_list.push_str("('");
                    tuple_list.push_str(&ch_str(dt));
                    tuple_list.push_str("','");
                    tuple_list.push_str(&ch_str(sid));
                    tuple_list.push_str("')");
                }
                let sql = format!(
                    "SELECT dest_table, source_id, watermark FROM `_apitap_state` FINAL \
                     WHERE (dest_table, source_id) IN ({tuple_list}) FORMAT TabSeparated"
                );
                let body = match self.ch.read(&sql).await {
                    Ok(b) => b,
                    Err(Error::Transfer(m))
                        if m.contains("UNKNOWN_TABLE") || m.contains("doesn't exist") =>
                    {
                        return Ok(out);
                    }
                    Err(e) => return Err(e),
                };
                for line in body.lines().filter(|l| !l.is_empty()) {
                    let f: Vec<&str> = line.split('\t').collect();
                    if f.len() != 3 {
                        return Err(Error::Transfer(format!(
                            "malformed batched state row from ClickHouse: {line:?}"
                        )));
                    }
                    let text = |s: &str| {
                        crate::logbased::rowtext::tsv_unescape(s)
                            .map(|b| String::from_utf8_lossy(&b).into_owned())
                    };
                    if let (Some(dt), Some(sid), Some(wm)) = (text(f[0]), text(f[1]), text(f[2])) {
                        if !wm.is_empty() {
                            out.insert((dt, sid), wm);
                        }
                    }
                }
            }
            Ok(out)
        }

        /// The source relation oid this table was bootstrapped from (N7), if
        /// one was recorded — see `run::check_source_rels`. `FINAL`: keyed on
        /// exactly these two columns, so at most one row.
        pub(crate) async fn source_rel(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<u32>> {
            let body = match self
                .ch
                .read(&format!(
                    "SELECT relid FROM `_apitap_source_rel` FINAL \
                     WHERE dest_table = '{}' AND source_id = '{}' FORMAT TabSeparated",
                    ch_str(dest_table),
                    ch_str(source_id)
                ))
                .await
            {
                Ok(b) => b,
                Err(Error::Transfer(m))
                    if m.contains("UNKNOWN_TABLE") || m.contains("doesn't exist") =>
                {
                    return Ok(None)
                }
                Err(e) => return Err(e),
            };
            Ok(body.lines().next().and_then(|l| l.trim().parse().ok()))
        }

        /// Record (or move) the source relation oid of one table, beside
        /// `_apitap_state` and as node-local as it is.
        pub(crate) async fn set_source_rel(
            &self,
            dest_table: &str,
            source_id: &str,
            relid: u32,
        ) -> Result<()> {
            let key = "\u{1}source_rel";
            if !self.ensured.lock().unwrap().contains(key) {
                self.ch
                    .exec(
                        "CREATE TABLE IF NOT EXISTS `_apitap_source_rel` (\
                           dest_table String, source_id String, relid UInt32, \
                           at DateTime64(6, 'UTC') DEFAULT now64(6)) \
                         ENGINE = ReplacingMergeTree(at) ORDER BY (dest_table, source_id)",
                    )
                    .await?;
                self.ensured.lock().unwrap().insert(key.to_string());
            }
            self.ch
                .exec(&format!(
                    "INSERT INTO `_apitap_source_rel` (dest_table, source_id, relid) \
                     VALUES ('{}', '{}', {relid})",
                    ch_str(dest_table),
                    ch_str(source_id)
                ))
                .await
                .map(|_| ())
        }

        /// Ask ClickHouse itself whether these clauses resolve against the
        /// table's real columns. `SELECT <expr> FROM t LIMIT 0` reads no data
        /// and returns the same `UNKNOWN_IDENTIFIER` the CREATE would, so a
        /// typo or a column only some members of a group own is caught before
        /// anything is written.
        pub(crate) async fn validate_changelog_ddl(
            &self,
            dest_table: &str,
            partition_by: Option<&str>,
            order_by: Option<&str>,
        ) -> Result<()> {
            // Verify the destination table exists and has columns BEFORE any
            // member of the group is rebuilt into a partitioned changelog table
            // — even when partition_by and order_by are both default (None).
            let col_count = self
                .ch
                .read(&format!(
                    "SELECT count() FROM system.columns WHERE database = currentDatabase() \
                     AND table = '{}'",
                    ch_str(dest_table),
                ))
                .await?;
            if col_count.trim() == "0" {
                return Err(Error::Transfer(format!(
                    "log_based changelog: ClickHouse table {dest_table} has no columns — \
                     the bootstrap must run first"
                )));
            }
            let ft = ch_ident(dest_table);
            // partition_by is checked in its EXPANDED form — a bare column name
            // is a month, not a raw key — so validation and DDL can never
            // disagree.
            let pb = partition_by.map(|_| ch_partition_expr(partition_by));
            for (what, expr) in [("partition_by", pb.as_deref()), ("order_by", order_by)] {
                let Some(expr) = expr else { continue };
                // The meta columns exist only after the rebuild, so a clause
                // that uses them is checked against them explicitly.
                let probe = format!(
                    "SELECT {expr} FROM (SELECT *, CAST('{b}' AS String) AS {CL_OP}, \
                     CAST(0 AS UInt64) AS {CL_LSN}, CAST(0 AS UInt32) AS {CL_SEQ}, \
                     now64(3) AS {CL_AT} FROM {ft} LIMIT 0) LIMIT 0 FORMAT TabSeparatedRaw",
                    b = ch_str(CL_BASELINE),
                );
                if let Err(e) = self.ch.read(&probe).await {
                    return Err(Error::InvalidInput(format!(
                        "log_based changelog: {what}={expr:?} does not resolve against \
                         {dest_table}. In a multi-table run every table gets this same \
                         clause unless you pass a dict — give {what} per table, e.g. \
                         {what}={{\"orders\": \"…\", \"events\": \"…\"}}. ClickHouse said: {e}"
                    )));
                }
            }
            Ok(())
        }

        /// The destination's SHAPE must match the mode, checked ONCE at run
        /// start on a table that already has state (a fresh bootstrap builds
        /// the right shape by construction). Both directions are damage: a
        /// replica window landing on a changelog destroys the log it found; a
        /// changelog window landing on a replica has nowhere to put its meta
        /// columns.
        pub(crate) async fn precheck_mode(&self, dest_table: &str, changelog: bool) -> Result<()> {
            let has = self
                .ch
                .read(&format!(
                    "SELECT count() FROM system.columns WHERE database = currentDatabase() \
                     AND table = '{t}' AND name = '{c}'",
                    t = ch_str(dest_table),
                    c = ch_str(CL_OP),
                ))
                .await?;
            is_shape_ok(has.trim() != "0", changelog, "ClickHouse", dest_table)?;
            // A 0.62.x bootstrap could leave a Replacing-family destination
            // ORDER BY tuple() — D16's ORDER BY fix only shapes NEW
            // bootstraps, and a lane with state never re-bootstraps, so the
            // upgraded lane drains straight into the damage. An empty
            // sorting key means every row of the table shares it and the
            // engine's own background merges collapse them into one: silent
            // destination loss on green runs. Refused here, on the first
            // apply, with the only repair named (deep review 3, D16
            // finding 3 / R2). detect_insert_only already read both facts.
            let (_, sorting, engine_full) = self.detect_insert_only(dest_table).await;
            // engine_full carries the whole DDL — and the no-arg engine
            // renders WITHOUT its parentheses ("ReplacingMergeTree ORDER BY
            // tuple() SETTINGS …", captured on 24.8) — so the family ends
            // at the ORDER BY; collapses_by_key expects the engine alone.
            let engine = engine_full
                .split(" ORDER BY ")
                .next()
                .unwrap_or(engine_full.as_str());
            if super::unkeyed_collapsing(&sorting, engine) {
                return Err(Error::InvalidInput(format!(
                    "log_based: {dest_table} is {engine} over ORDER BY tuple() — a bootstrap \
                     from 0.62.x or earlier left it unkeyed, and ClickHouse's background merges \
                     collapse every row sharing the empty sorting key into one: the destination \
                     silently holds a fraction of the source while every run stays green. \
                     Re-bootstrap {dest_table} (clear its _apitap_state row and run \
                     again — with the engine= it was created with, if it had one), \
                     which rebuilds it ordered by its key"
                )));
            }
            Ok(())
        }

        /// Pin (or re-pin, with the deadline carried so far) the unit's time
        /// fence: one read of every key's row, decided by `repin`. Owner = the
        /// row exists, is not collected, and has more than the margin left —
        /// the same test `owner_pred` makes server-side.
        async fn pin(&self, keys: &[String], token: &str, prev: Option<u64>) -> Result<Pin> {
            let inlist = keys
                .iter()
                .map(|k| format!("'{}'", ch_str(k)))
                .collect::<Vec<_>>()
                .join(", ");
            let body = match self
                .ch
                .read(&format!(
                    "SELECT toUnixTimestamp64Micro(now64(6)), toUnixTimestamp64Micro(min(e)), count() \
                     FROM (SELECT argMax(expires_at, seq) AS e FROM `{t}` \
                           WHERE token = '{tok}' AND dest_key IN ({inlist}) \
                           GROUP BY dest_key HAVING argMax(collected, seq) = 0) \
                     FORMAT TabSeparated",
                    t = crate::lease::LEASE_TABLE,
                    tok = ch_str(token),
                ))
                .await
            {
                Ok(b) => b,
                // No lease store: no row, so not an owner.
                Err(Error::Transfer(m)) if m.contains("UNKNOWN_TABLE") => String::new(),
                Err(e) => return Err(e),
            };
            let mut f = body
                .trim()
                .split('\t')
                .map(|v| v.trim().parse::<u64>().unwrap_or(0));
            let (now, e, owned) = (
                f.next().unwrap_or(0),
                f.next().unwrap_or(0),
                f.next().unwrap_or(0),
            );
            let distinct = keys.iter().collect::<HashSet<_>>().len();
            match repin(now, e, owned as usize, distinct, margin_us(), prev) {
                Some(e0) => {
                    let pin = Pin {
                        e0,
                        at: std::time::Instant::now(),
                        budget: std::time::Duration::from_micros(e0 - now - margin_us()),
                    };
                    self.pins.lock().unwrap().insert(
                        pin_key(keys),
                        CachedPin {
                            e0: pin.e0,
                            budget: pin.budget,
                            at: pin.at,
                        },
                    );
                    Ok(pin)
                }
                None => Err(no_longer_holds(keys)),
            }
        }

        /// A pin for `keys` without a lease read when the last successful pin
        /// for the same key set still has more than seven eighths of its
        /// budget left. A unit boundary is not an ownership event: the run
        /// held the keys a moment ago, renewals only raise `expires_at`, and a
        /// claim needs the row to have LAPSED — which the cached `e0` still
        /// refutes. The saved statement is one lease read per member per
        /// window, the largest single class of statements the measured
        /// 30-table steady drain issued (`benchmarks/cdc-steady-30t-0.58.md`).
        fn cached_pin(&self, keys: &[String]) -> Option<Pin> {
            let cache = self.pins.lock().unwrap();
            let c = cache.get(&pin_key(keys))?;
            let elapsed = c.at.elapsed();
            reuse_cached(c.e0, c.budget, elapsed).map(|(e0, budget)| Pin {
                e0,
                at: std::time::Instant::now(),
                budget,
            })
        }
    }

    fn pin_key(keys: &[String]) -> String {
        keys.join("\u{1}")
    }

    impl ChUnit<'_> {
        fn pred(&self) -> String {
            let m = owned_margin_secs();
            let mut p: Vec<String> = self
                .keys
                .iter()
                .map(|k| owner_pred(k, &self.token, m))
                .collect();
            p.push(pinned_pred(self.pin.e0, margin_us()));
            p.join(" AND ")
        }

        /// Keep the pinned deadline ahead of the unit (`repin_due`), and move
        /// it only across no gap: when an owned statement was sent since the
        /// pin, the re-read must itself pass the old deadline. When none was,
        /// nothing written can have been fenced out, and the re-pin is fresh.
        ///
        /// The residual: one owned statement longer than the budget it started
        /// with fails the next re-pin although it may have run whole. Nothing
        /// finer is a proof — a mutation evaluates its predicate part by part,
        /// so a statement that STARTED inside the deadline may still have
        /// skipped its last parts — so the unit refuses and the window
        /// replays, loudly.
        async fn keep(&mut self, force: bool) -> Result<()> {
            if !repin_due(self.pin.at.elapsed(), self.pin.budget, force) {
                return Ok(());
            }
            let prev = self.owed.then_some(self.pin.e0);
            self.pin = self.s.pin(&self.keys, &self.token, prev).await?;
            self.owed = false;
            Ok(())
        }

        /// The pin's deadline. A group close reads every member unit's
        /// deadline after its continuity check and pins the one batch
        /// statement to the minimum, so the batch's fence is at least as
        /// strict per row as each member's own close would have been.
        pub(crate) fn pin_deadline(&self) -> u64 {
            self.pin.e0
        }

        pub(super) async fn exec_owned(&mut self, sql: &str) -> Result<String> {
            self.owed = true;
            let st = owned_settings();
            let st: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.s.ch.exec_with(sql, &st).await
        }

        async fn written_owned(&mut self, sql: &str) -> Result<Option<u64>> {
            self.owed = true;
            let st = owned_settings();
            let st: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.s.ch.exec_written(sql, &st).await
        }

        /// The window's batched state INSERT: `body` is the input() rows, the
        /// answer is the server's `written_rows`.
        async fn insert_state_batch(&mut self, sql: &str, body: Vec<u8>) -> Result<Option<u64>> {
            self.owed = true;
            let st = owned_settings();
            let st: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.s
                .ch
                .insert_bytes_written(sql, body, &st)
                .await
        }

        /// The cached insert-only verdict for this unit's destination table
        /// (design §14, deep review D9); the first call per run reads the
        /// catalog.
        pub(crate) async fn insert_only(&self, table: &str, pk: &[String]) -> bool {
            self.s.insert_only_for(table, pk).await
        }

        /// Whether the table has the tombstone engine shape, whatever path
        /// its apply takes (see `insert_only_for`).
        pub(crate) async fn tombstone_shape(&self, table: &str) -> bool {
            self.s.detect_insert_only(table).await.0
        }

        /// A read the server refuses to let write.
        pub(crate) async fn read(&mut self, sql: &str) -> Result<String> {
            self.s.note("read");
            self.s.ch.read(sql).await
        }

        pub(crate) async fn refuse_clustered(&self, dest_table: &str) -> Result<()> {
            self.s.refuse_clustered(dest_table).await
        }

        pub(crate) async fn refuse_replicated_rebuild(&self, dest_table: &str) -> Result<()> {
            self.s.refuse_replicated_rebuild(dest_table).await
        }

        pub(crate) async fn columns(&self, table: &str) -> Result<Vec<(String, String)>> {
            self.s.columns(table).await
        }

        /// `body` (TabSeparated rows of `cols`) into `table`, through
        /// `input()` so the statement can carry the predicate: an evicted
        /// run's INSERT writes no row.
        pub(crate) async fn insert_owned(
            &mut self,
            table: &str,
            cols: &[String],
            body: Vec<u8>,
        ) -> Result<()> {
            self.s.note("insert");
            self.keep(false).await?;
            let s = structure(cols, &*self.s.types(table).await?)?;
            let sql = insert_owned_sql(table, cols, &s, &self.pred());
            let st = owned_settings();
            let st: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.owed = true;
            self.s
                .ch
                .insert_bytes_with(&sql, body, &st)
                .await
        }

        /// A binary read the server refuses to let write (`readonly=2`).
        pub(crate) async fn read_raw_bytes(&self, sql: &str) -> Result<Vec<u8>> {
            self.s.note("read");
            self.s.ch.read_bytes(sql).await
        }

        pub(crate) async fn read_raw_stream(&self, sql: &str) -> Result<reqwest::Response> {
            self.s.note("read");
            self.s.ch.read_stream(sql).await
        }

        /// Prepare a fenced `RowBinary` insert statement once so multiple
        /// concurrent streams (`open_prepared_rb_stream` / `insert_prepared_rb`)
        /// can upload disjoint chunks in parallel under the same pin.
        pub(crate) async fn prepare_owned_rb(
            &mut self,
            table: &str,
            cols: &[String],
        ) -> Result<(String, Vec<(&'static str, String)>)> {
            self.s.note("insert");
            self.keep(false).await?;
            let s = structure(cols, &*self.s.types(table).await?)?;
            let sql = insert_owned_rb_sql(table, cols, &s, &self.pred());
            let st = owned_settings();
            self.owed = true;
            Ok((sql, st))
        }

        pub(crate) async fn open_prepared_rb_stream(
            &self,
            sql: &str,
            st: &[(&str, &str)],
        ) -> Result<crate::sink::clickhouse::ChOwnedRbStream> {
            self.s.ch.open_owned_rb_streamer(sql, st).await
        }

        pub(crate) async fn insert_prepared_rb(
            &self,
            sql: &str,
            st: &[(&str, &str)],
            body: Vec<u8>,
        ) -> Result<()> {
            self.s.ch.insert_bytes_with(sql, body, st).await
        }

        /// Open a streaming `RowBinary` upload for large CDC windows so chunks
        /// flush over chunked HTTP/1.1 from a single recycled `2 MiB` buffer.
        #[allow(dead_code)]
        pub(crate) async fn open_owned_rb_stream(
            &mut self,
            table: &str,
            cols: &[String],
        ) -> Result<crate::sink::clickhouse::ChOwnedRbStream> {
            self.s.note("insert");
            self.keep(false).await?;
            let s = structure(cols, &*self.s.types(table).await?)?;
            let sql = insert_owned_rb_sql(table, cols, &s, &self.pred());
            let st = owned_settings();
            let st_ref: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.owed = true;
            self.s.ch.open_owned_rb_streamer(&sql, &st_ref).await
        }

        /// The RowBinary twin of `insert_owned` (P4): `body` is RowBinary
        /// bytes per the same `input()` structure.
        pub(crate) async fn insert_owned_rb(
            &mut self,
            table: &str,
            cols: &[String],
            body: Vec<u8>,
        ) -> Result<()> {
            self.s.note("insert");
            self.keep(false).await?;
            let s = structure(cols, &*self.s.types(table).await?)?;
            let sql = insert_owned_rb_sql(table, cols, &s, &self.pred());
            let st = owned_settings();
            let st: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.owed = true;
            self.s
                .ch
                .insert_bytes_with(&sql, body, &st)
                .await
        }

        /// Upload one or more disjoint `RowBinary` chunks for the same window.
        /// On `insert_only` (`ReplacingMergeTree`), chunks carry the identical
        /// window `_apitap_ver` and ownership predicate so they upload
        /// concurrently without copying into one combined buffer.
        pub(crate) async fn insert_owned_rb_chunks(
            &mut self,
            table: &str,
            cols: &[String],
            chunks: Vec<Vec<u8>>,
            concurrent_ok: bool,
        ) -> Result<()> {
            if chunks.is_empty() {
                return Ok(());
            }
            if chunks.len() == 1 {
                return self
                    .insert_owned_rb(table, cols, chunks.into_iter().next().unwrap())
                    .await;
            }
            self.s.note("insert");
            self.keep(false).await?;
            let s = structure(cols, &*self.s.types(table).await?)?;
            let sql = insert_owned_rb_sql(table, cols, &s, &self.pred());
            let st = owned_settings();
            let st_ref: Vec<(&str, &str)> = st.iter().map(|(k, v)| (*k, v.as_str())).collect();
            self.owed = true;
            if concurrent_ok {
                let futs = chunks
                    .into_iter()
                    .filter(|b| !b.is_empty())
                    .map(|body| self.s.ch.insert_bytes_with(&sql, body, &st_ref));
                futures::future::try_join_all(futs).await?;
            } else {
                for body in chunks {
                    if !body.is_empty() {
                        self.s.ch.insert_bytes_with(&sql, body, &st_ref).await?;
                    }
                }
            }
            Ok(())
        }

        /// The destination table's column → ClickHouse type map (DESCRIBE,
        /// cached per run).
        pub(crate) async fn column_types(
            &self,
            table: &str,
        ) -> Result<std::sync::Arc<std::collections::HashMap<String, String>>> {
            self.s.types(table).await
        }

        /// Journal the rendered row a residue op is about to write BEFORE the
        /// op deletes anything. `k` names the op (`pos|n|key predicate`) and
        /// `ver` is its transaction's commit position. `after` is the window
        /// start: entries at or below it are ops a committed window applied,
        /// and are swept, once per table per run.
        pub(crate) async fn journal_put(
            &mut self,
            table: &str,
            k: &str,
            row: &[u8],
            ver: u64,
            after: u64,
        ) -> Result<()> {
            self.s.ensure_journal_table().await?;
            if self.s.first_time(&format!("\u{1}jsweep\u{1}{table}")) {
                let w = format!("dest_table = '{}' AND ver <= {after}", ch_str(table));
                self.delete_where(JOURNAL.trim_matches('`'), &w).await?;
            }
            let mut body = Vec::with_capacity(row.len() * 2 + k.len() + 64);
            for f in [table.as_bytes(), k.as_bytes()] {
                crate::wire::mytsv::tsv_escape(f, &mut body);
                body.push(b'\t');
            }
            body.extend_from_slice(hex::encode(row).as_bytes());
            body.extend_from_slice(format!("\t{ver}\n").as_bytes());
            let cols = ["dest_table", "k", "row", "ver"].map(String::from);
            self.insert_owned(JOURNAL.trim_matches('`'), &cols, body)
                .await
        }

        /// [`journal_put`](Self::journal_put) for many ops in one INSERT.
        pub(crate) async fn journal_put_many(&mut self, table: &str, entries: &[(String, Vec<u8>, u64)], after: u64) -> Result<()> {
            if entries.is_empty() {
                return Ok(());
            }
            self.s.ensure_journal_table().await?;
            if self.s.first_time(&format!("\u{1}jsweep\u{1}{table}")) {
                let w = format!("dest_table = '{}' AND ver <= {after}", ch_str(table));
                self.delete_where(JOURNAL.trim_matches('`'), &w).await?;
            }
            let mut body = Vec::with_capacity(entries.iter().map(|e| e.1.len() * 2 + e.0.len() + 64).sum());
            for (k, row, ver) in entries {
                for f in [table.as_bytes(), k.as_bytes()] {
                    crate::wire::mytsv::tsv_escape(f, &mut body);
                    body.push(b'\t');
                }
                body.extend_from_slice(hex::encode(row).as_bytes());
                body.extend_from_slice(format!("\t{ver}\n").as_bytes());
            }
            let cols = ["dest_table", "k", "row", "ver"].map(String::from);
            self.insert_owned(JOURNAL.trim_matches('`'), &cols, body).await
        }

        /// The journalled row for the op `k`, if an attempt wrote one and no
        /// committed window has applied the op since (`ver > after`).
        pub(crate) async fn journal_get(
            &mut self,
            table: &str,
            k: &str,
            after: u64,
        ) -> Result<Option<Vec<u8>>> {
            self.s.ensure_journal_table().await?;
            let body = self
                .read(&format!(
                    "SELECT row FROM {JOURNAL} FINAL WHERE dest_table = '{}' AND k = '{}' \
                     AND ver > {after} FORMAT TabSeparated",
                    ch_str(table),
                    ch_str(k)
                ))
                .await?;
            match body.lines().next() {
                None => Ok(None),
                Some(h) => hex::decode(h.trim()).map(Some).map_err(|e| {
                    Error::Transfer(format!(
                        "log_based: residue journal row for {table} is corrupt: {e}"
                    ))
                }),
            }
        }

        /// Whether an attempt at this window already journalled anything for
        /// `table` — i.e. this apply is a replay. Asked once per window, so a
        /// first attempt pays one cheap read and no per-op lookups.
        /// True once per run per table: the first residue window this run
        /// applies to it (R16).
        pub(crate) fn first_residue_window(&self, table: &str) -> bool {
            self.s.first_time(&format!("\u{1}jfirst\u{1}{table}"))
        }

        /// Drop the 0.62.0-keyed journal rows (`n|pred`; this release writes
        /// `pos|n|pred`, and a pred starts with a backquoted column): past the
        /// first window their count no longer names the op it did (R16).
        pub(crate) async fn drop_legacy_journal(&mut self, table: &str) -> Result<()> {
            let w = format!(
                "dest_table = '{}' AND match(k, '^[0-9]+\\\\|`')",
                ch_str(table)
            );
            self.delete_where(JOURNAL.trim_matches('`'), &w).await
        }

        pub(crate) async fn journal_live(&mut self, table: &str, after: u64) -> Result<bool> {
            self.s.ensure_journal_table().await?;
            let body = self
                .read(&format!(
                    "SELECT count() FROM {JOURNAL} WHERE dest_table = '{}' AND ver > {after}",
                    ch_str(table)
                ))
                .await?;
            Ok(body.trim() != "0")
        }

        fn delete_mode(&self, table: &str) -> &'static str {
            if self.s.patched(table) {
                " SETTINGS lightweight_delete_mode='lightweight_update'"
            } else {
                ""
            }
        }

        pub(crate) async fn delete_owned(&mut self, table: &str, where_sql: &str) -> Result<()> {
            self.s.note("delete");
            self.delete_where(table, where_sql).await
        }

        async fn delete_where(&mut self, table: &str, where_sql: &str) -> Result<()> {
            self.keep(false).await?;
            let sql = format!(
                "DELETE FROM {} WHERE ({where_sql}) AND {}{}",
                ch_ident(table),
                self.pred(),
                self.delete_mode(table)
            );
            self.exec_owned(&sql).await.map(|_| ())
        }

        /// A changelog replay's trim: this stamp's non-baseline rows from
        /// `from` up. A lightweight DELETE, and the log's parts are rewritten
        /// only here — on a replay, never on an ordinary window.
        pub(crate) async fn trim_owned(
            &mut self,
            table: &str,
            stamp: u64,
            from: u32,
        ) -> Result<()> {
            self.s.note("trim");
            let w = format!(
                "{CL_LSN} = {stamp} AND {CL_OP} != '{b}' AND {CL_SEQ} >= {from}",
                b = ch_str(CL_BASELINE)
            );
            self.delete_where(table, &w).await
        }

        /// A WAL TRUNCATE. A `DELETE` rather than `TRUNCATE TABLE`, because
        /// only a statement with a WHERE can carry the predicate.
        pub(crate) async fn clear_owned(&mut self, table: &str) -> Result<()> {
            self.s.note("clear");
            self.keep(false).await?;
            let sql = format!(
                "DELETE FROM {} WHERE {}{}",
                ch_ident(table),
                self.pred(),
                self.delete_mode(table)
            );
            self.exec_owned(&sql).await.map(|_| ())
        }

        /// This run's key table for `table`, empty and shaped like its key.
        ///
        /// Tokenized, so two runs never share one, and a collected run's is
        /// swept by its collector. Built ONCE per run and truncated per window:
        /// DROP → CREATE per window spent three round trips of ceremony on a
        /// window that only has ~7. The first time DROPs before creating rather
        /// than relying on IF NOT EXISTS — `AS SELECT … WHERE 0` freezes the
        /// key's columns and types at creation. For the same reason its
        /// `input()` structure is read once per run: a TRUNCATE empties the
        /// table and keeps its columns. It also owns the once-per-run
        /// patch-mode ALTER on servers that need it (>= 25.7).
        pub(crate) async fn key_table_reset(
            &mut self,
            table: &str,
            pk_cols: &[String],
        ) -> Result<String> {
            self.s.note("key_reset");
            let kt = artifact_ident_tok(table, Artifact::CdcDelete, ROOMY, &self.token);
            let (kq, ft) = (ch_ident(&kt), ch_ident(table));
            if self.s.first_time(&format!("\u{1}kt\u{1}{kt}")) {
                let pklist = pk_cols
                    .iter()
                    .map(|k| ch_ident(k))
                    .collect::<Vec<_>>()
                    .join(", ");
                self.s
                    .ch
                    .exec(&format!("DROP TABLE IF EXISTS {kq}"))
                    .await?;
                self.s
                    .ch
                    .exec(&format!("CREATE TABLE {kq} ENGINE = MergeTree ORDER BY tuple() AS SELECT {pklist} FROM {ft} WHERE 0"))
                    .await?;
                if self.s.patch_ok().await {
                    // Materializes block columns for parts written from here
                    // on; the probe showed pre-ALTER parts patch correctly too.
                    self.s
                        .ch
                        .exec(&format!(
                            "ALTER TABLE {ft} MODIFY SETTING enable_block_number_column=1, enable_block_offset_column=1"
                        ))
                        .await?;
                    self.s.first_time(&format!("\u{1}patch\u{1}{table}"));
                }
                self.s.forget_shape(&kt);
            } else {
                self.s.ch.exec(&format!("TRUNCATE TABLE {kq}")).await?;
            }
            Ok(kt)
        }

        /// The run's first look at a changelog table: the newest marker (ranked
        /// by `(lsn, at)`, not `at` alone — marker starts only rise for a
        /// table, so a clock stepping back cannot pick an older one here) and
        /// the log's highest non-baseline stamp, which bounds every row an
        /// earlier run can have left (`replay::Memo`). The ceiling scans
        /// `_apitap_lsn` once per table per run.
        pub(crate) async fn probe(
            &mut self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<(Option<Pending>, Option<u64>)> {
            self.s.ensure_pending_table().await?;
            let t = ch_ident(dest_table);
            let body = self
                .read(&format!(
                    "SELECT count(), toString(argMax(lsn, (lsn, at))), toString(argMax(seq_base, (lsn, at))), \
                     toString(argMax(events, (lsn, at))), \
                     (SELECT toString(count()) FROM {t} WHERE {CL_OP} != '{b}'), \
                     (SELECT toString(max({CL_LSN})) FROM {t} WHERE {CL_OP} != '{b}') \
                     FROM {PENDING} WHERE dest_table = '{dt}' AND source_id = '{sid}' FORMAT TabSeparatedRaw",
                    b = ch_str(CL_BASELINE),
                    dt = ch_str(dest_table),
                    sid = ch_str(source_id),
                ))
                .await?;
            let f: Vec<&str> = body.trim_end_matches('\n').split('\t').collect();
            let [n, lsn, base, events, rows, top] = f[..] else {
                return Err(Error::Transfer(format!(
                    "log_based changelog: {dest_table}: unreadable probe {body:?}"
                )));
            };
            Ok((
                parse_pending(n, lsn, base, events)?,
                parse_ceiling(rows, top)?,
            ))
        }

        /// What is at `stamp` already: every non-baseline row, the ones from
        /// `base` up, and how many distinct seqs. Baseline rows are excluded:
        /// the bootstrap stamps them with its consistent point, and the FIRST
        /// window after a bootstrap starts at exactly that point. Asked only on
        /// a replay, or where another writer's rows can be (`Memo::ask`).
        pub(crate) async fn facts(
            &mut self,
            dest_table: &str,
            stamp: u64,
            base: u32,
        ) -> Result<StampFacts> {
            let body = self
                .read(&format!(
                    "SELECT count(), if(count() = 0, -1, toInt64(max({CL_SEQ}))), \
                     countIf({CL_SEQ} >= {base}), \
                     if(countIf({CL_SEQ} >= {base}) = 0, -1, toInt64(maxIf({CL_SEQ}, {CL_SEQ} >= {base}))), \
                     uniqExact({CL_SEQ}) \
                     FROM {t} WHERE {CL_LSN} = {stamp} AND {CL_OP} != '{b}' FORMAT TabSeparatedRaw",
                    t = ch_ident(dest_table),
                    b = ch_str(CL_BASELINE),
                ))
                .await?;
            parse_facts(&body.trim_end_matches('\n').split('\t').collect::<Vec<_>>())
        }

        /// The changelog's intent marker for one attempt, written only by an
        /// owner: exactly one row, or this run no longer holds the table.
        pub(crate) async fn mark_pending_owned(
            &mut self,
            dest_table: &str,
            source_id: &str,
            m: &MarkerRow,
        ) -> Result<()> {
            self.s.note("mark_pending");
            self.s.ensure_pending_table().await?;
            self.keep(false).await?;
            let sql = format!(
                "INSERT INTO {PENDING} (dest_table, source_id, lsn, seq_base, end_lsn, events) \
                 SELECT '{}', '{}', {}, {}, {}, {} WHERE {}",
                ch_str(dest_table),
                ch_str(source_id),
                m.start,
                m.seq_base,
                m.end,
                m.events,
                self.pred()
            );
            match self.written_owned(&sql).await? {
                Some(1) => Ok(()),
                Some(_) => Err(no_longer_holds(&self.keys)),
                // A proxy stripped the summary header: ask the table. A
                // fenced-out marker is caught here or, at the latest, by the
                // watermark INSERT, which the same pinned deadline fences.
                None => {
                    let body = self
                        .s
                        .ch
                        .read(&format!(
                            "SELECT toString(argMax(lsn, (lsn, at))), toString(argMax(end_lsn, (lsn, at))) \
                             FROM {PENDING} WHERE dest_table = '{}' AND source_id = '{}' FORMAT TabSeparatedRaw",
                            ch_str(dest_table),
                            ch_str(source_id),
                        ))
                        .await?;
                    if body.trim() == format!("{}\t{}", m.start, m.end) {
                        Ok(())
                    } else {
                        Err(no_longer_holds(&self.keys))
                    }
                }
            }
        }

        /// Every marker of a table's stream, for whoever drops its state: a
        /// failed bootstrap's rollback (`Watermark::Clear`), and the changelog
        /// bootstrap that starts a new stream (brief R-B2). A destination that
        /// never had a changelog has no marker table, and nothing to clear.
        pub(crate) async fn clear_pending_owned(
            &mut self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<()> {
            self.s.note("clear_pending");
            self.keep(false).await?;
            let sql = format!(
                "ALTER TABLE {PENDING} DELETE WHERE dest_table = '{}' AND source_id = '{}' AND {} \
                 SETTINGS mutations_sync = 1",
                ch_str(dest_table),
                ch_str(source_id),
                self.pred(),
            );
            match self.exec_owned(&sql).await {
                Err(Error::Transfer(m)) if m.contains("UNKNOWN_TABLE") => Ok(()),
                r => r.map(|_| ()),
            }
        }

        /// Rebuild `table` as `SELECT {sel} FROM table` with a new layout,
        /// swapped in atomically. Non-destructive until the swap, and the swap
        /// is taken only by an owner; a run evicted right after it leaves the
        /// old table under its run-scoped name for its collector to sweep.
        ///
        /// The CTAS writes only this run's temp, so it is neither fenced nor
        /// bounded, and it may take minutes on a large table. The check before
        /// the EXCHANGE is therefore a FRESH pin (nothing owned ran before it
        /// in this unit — see `keep`): a live claim passes however long the
        /// copy took, and a claim taken meanwhile still refuses the swap.
        pub(crate) async fn changelog_rebuild(
            &mut self,
            table: &str,
            sel: &str,
            part: &str,
            order: &str,
        ) -> Result<()> {
            self.s.note("rebuild");
            let tmp = artifact_ident_tok(table, Artifact::ChangelogTmp, ROOMY, &self.token);
            self.s.first_time(&format!("\u{1}cltmp\u{1}{tmp}"));
            let (tq, ft) = (ch_ident(&tmp), ch_ident(table));
            // drop_own on both: a stale {tmp} from a failed rebuild holds
            // the RETIRED table, whole, and the post-swap drop drops this
            // run's — either can sit past the server's max_table_size_to_drop
            // (D20's finding 3: the plain DROP left them for the next run's
            // sweep to collect).
            crate::sink::clickhouse::drop_own(
                &self.s.ch,
                &format!("DROP TABLE IF EXISTS {tq}"),
            )
            .await?;
            self.s
                .ch
                .exec(&format!(
                    // allow_nullable_key: a changelog's rows are partial by
                    // nature — a TRUNCATE record carries no row at all, so even
                    // the key columns are Nullable. Without this ClickHouse
                    // refuses the sorting key outright (ILLEGAL_COLUMN 44).
                    "CREATE TABLE {tq} ENGINE = MergeTree PARTITION BY {part} ORDER BY ({order}) \
                     SETTINGS allow_nullable_key = 1 AS SELECT {sel} FROM {ft}"
                ))
                .await?;
            self.keep(true).await?;
            self.exec_owned(&format!("EXCHANGE TABLES {tq} AND {ft}"))
                .await?;
            self.s.forget_shape(table);
            if self.keep(true).await.is_err() {
                return Err(Error::Locked(format!(
                    "{}: this drain lost its claim right after rebuilding {table} as a changelog; \
                     the replaced table is kept as {tmp} for the run that collected it",
                    self.keys.join(", ")
                )));
            }
            // Published: the old table under the run's name goes best-effort.
            // Failing here failed a window whose rebuild already landed
            // (MASTER review M-62); a leftover is named by the next scan.
            if let Err(e) =
                crate::sink::clickhouse::drop_own(&self.s.ch, &format!("DROP TABLE {tq}")).await
            {
                crate::progress::warn(&format!(
                    "clickhouse: rebuilt {table}, but dropping {tmp} failed ({e}); drop it by hand"
                ));
            }
            Ok(())
        }

        pub(crate) async fn current_view(&mut self, table: &str, pk_cols: &[String]) -> Result<()> {
            self.s.note("view");
            self.s
                .ch
                .exec(&current_view_sql(table, pk_cols))
                .await
                .map(|_| ())
        }

        /// The scratch names releases before 0.57.0 used, untokenized. Only a
        /// bootstrap drops them: while a table bootstraps the guard excludes
        /// every live drain, so nothing else can be using them.
        pub(crate) async fn drop_legacy_scratch(&mut self, table: &str) -> Result<()> {
            for a in [Artifact::CdcDelete, Artifact::ChangelogTmp] {
                self.s
                    .ch
                    .exec(&format!(
                        "DROP TABLE IF EXISTS {}",
                        ch_ident(&artifact_ident(table, a, ROOMY))
                    ))
                    .await?;
            }
            Ok(())
        }
    }

    impl LeaseStore for ChStore {
        fn lease_key(&self, dest_table: &str) -> String {
            format!("{}.{dest_table}", self.ch.database())
        }

        async fn lease_open(&self, keys: &[String], token: &str) -> Result<()> {
            for k in keys {
                crate::sink::clickhouse::lease_write(&self.ch, k, token, ttl_secs() as i64, 0)
                    .await?;
            }
            Ok(())
        }

        async fn lease_renew(&self, keys: &[String], token: &str) -> Result<u64> {
            crate::sink::clickhouse::lease_renew(&self.ch, keys, token).await
        }

        async fn lease_unclaimed(&self, token: &str) -> Result<Vec<String>> {
            crate::sink::clickhouse::lease_unclaimed(&self.ch, token).await
        }

        async fn close_run(&self, _token: &str) -> Result<()> {
            Ok(())
        }
    }

    impl Fence for ChStore {
        type Unit<'a> = ChUnit<'a>;

        fn guard(&self, dest_table: &str) -> (Box<dyn GuardStore + '_>, String) {
            (Box::new(self.ch_guard()), dest_table.to_string())
        }

        fn own_scratch_clean(&self, dest_table: &str, token: &str) -> bool {
            let kt = artifact_ident_tok(dest_table, Artifact::CdcDelete, ROOMY, token);
            let tmp = artifact_ident_tok(dest_table, Artifact::ChangelogTmp, ROOMY, token);
            let ens = self.ensured.lock().unwrap();
            !ens.contains(&format!("\u{1}kt\u{1}{kt}"))
                && !ens.contains(&format!("\u{1}cltmp\u{1}{tmp}"))
        }

        /// No transaction to open: the unit is its keys and its pinned
        /// deadline, read once here so an evicted run stops before its first
        /// statement rather than sending a window of statements that each
        /// write nothing.
        async fn open_unit<'a>(&'a self, keys: &[String], token: &str) -> Result<ChUnit<'a>> {
            self.open_unit_at(keys, token, None).await
        }

        fn open_unit_at<'a>(
            &'a self,
            keys: &[String],
            token: &str,
            prev: Option<u64>,
        ) -> impl std::future::Future<Output = Result<ChUnit<'a>>> + Send {
            let keys = keys.to_vec();
            let token = token.to_string();
            async move {
                let pin = match prev {
                    // The ordinary open: a reused pin is only ever taken while
                    // the last read's deadline still has seven eighths of its
                    // budget left; past that the unit reads the lease itself,
                    // with no `prev` — a fresh read, exactly as 0.57.0 opened
                    // every unit (nothing ran in between to fence out, and a
                    // claim would need the lapsed row this read checks).
                    None => match self.cached_pin(&keys) {
                        Some(p) => p,
                        None => self.pin(&keys, &token, None).await?,
                    },
                    // A group close: the pin must CONTINUE the members'
                    // minimum deadline, so the read carries `prev` and a
                    // deadline that passed un-renewed refuses the open.
                    Some(p) => self.pin(&keys, &token, Some(p)).await?,
                };
                Ok(ChUnit {
                    s: self,
                    keys,
                    token,
                    pin,
                    owed: false,
                })
            }
        }

        /// The watermark, written only by an owner: the state INSERT carries
        /// the predicate — the pinned deadline included — and must write
        /// exactly one row. A window whose statements an eviction or a lapse
        /// emptied therefore never moves the cursor.
        async fn close_unit<'a>(
            &'a self,
            mut u: ChUnit<'a>,
            _token: &str,
            marks: Vec<Watermark>,
        ) -> Result<()> {
            self.ensure_state_table().await?;
            // A multi-member window's marks travel in ONE statement: every Set
            // mark is a row of one `_apitap_state` INSERT, each fenced by its
            // own lease row and the unit's pinned deadline — the same proof
            // the per-member INSERT carries, one round trip instead of one per
            // member (the measured largest statement class of the 30-table
            // steady drain, benchmarks/cdc-steady-30t-0.58.md §6). A Clear
            // mark (bootstrap rollback, single-table) and a single mark keep
            // the sequential path. A missing summary header falls back to it
            // too: the per-mark write is idempotent under ReplacingMergeTree.
            if marks.len() > 1
                && marks
                    .iter()
                    .all(|m| matches!(m, Watermark::Set { .. } | Watermark::SetText { .. }))
            {
                for m in &marks {
                    match m {
                        Watermark::Set { table, .. } | Watermark::SetText { table, .. } => {
                            self.refuse_clustered(table).await?;
                        }
                        Watermark::Clear { .. } => {}
                    }
                }
                u.keep(false).await?;
                let mut body = Vec::with_capacity(64 * marks.len());
                for m in &marks {
                    match m {
                        Watermark::Set {
                            table,
                            source_id,
                            lsn,
                            rows,
                        } => {
                            render_state_batch_row(
                                &self.lease_key(table),
                                table,
                                source_id,
                                &lsn.to_string(),
                                *rows,
                                &mut body,
                            );
                        }
                        Watermark::SetText {
                            table,
                            source_id,
                            value,
                        } => {
                            render_state_batch_row(
                                &self.lease_key(table),
                                table,
                                source_id,
                                value,
                                0,
                                &mut body,
                            );
                        }
                        Watermark::Clear { .. } => {}
                    }
                }
                let keys: Vec<(&str, &str)> = marks
                    .iter()
                    .filter_map(|m| match m {
                        Watermark::Set {
                            table, source_id, ..
                        }
                        | Watermark::SetText {
                            table, source_id, ..
                        } => Some((table.as_str(), source_id.as_str())),
                        _ => None,
                    })
                    .collect();
                let sql =
                    state_batch_sql(&u.token, owned_margin_secs(), u.pin.e0, margin_us(), &keys);
                match u.insert_state_batch(&sql, body).await? {
                    Some(n) if n as usize == marks.len() => return Ok(()),
                    Some(_) => return Err(no_longer_holds(&u.keys)),
                    None => {}
                }
            }
            for m in &marks {
                u.keep(false).await?;
                match m {
                    Watermark::Set {
                        table,
                        source_id,
                        lsn,
                        rows,
                    } => {
                        // Before the state table's first row for a fresh
                        // bootstrap: the table did not exist at run admission.
                        self.refuse_clustered(table).await?;
                        self.note("state");
                        let sql = format!(
                            "INSERT INTO `_apitap_state` \
                             (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
                             SELECT '{dt}', '{sid}', '{STATE_CURSOR}', '{lsn}', 'log_based', {rows}, {v} WHERE {p}",
                            dt = ch_str(table),
                            sid = ch_str(source_id),
                            v = crate::sink::clickhouse::state_version_expr(&[(table.as_str(), source_id.as_str())]),
                            p = u.pred(),
                        );
                        match u.written_owned(&sql).await? {
                            Some(1) => {}
                            Some(_) => return Err(no_longer_holds(&u.keys)),
                            // A proxy stripped the summary header. A window is
                            // only sent when its end is past the watermark, so
                            // the value itself says whether this row landed.
                            None => {
                                let now = self
                                    .ch
                                    .read(&format!(
                                        "SELECT argMax(watermark, synced_at) FROM `_apitap_state` \
                                         WHERE dest_table = '{}' AND source_id = '{}' FORMAT TabSeparatedRaw",
                                        ch_str(table),
                                        ch_str(source_id),
                                    ))
                                    .await?;
                                if now.trim() != lsn.to_string() {
                                    return Err(no_longer_holds(&u.keys));
                                }
                            }
                        }
                    }
                    Watermark::SetText {
                        table,
                        source_id,
                        value,
                    } => {
                        self.refuse_clustered(table).await?;
                        self.note("state");
                        let sql = format!(
                            "INSERT INTO `_apitap_state` \
                             (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
                             SELECT '{dt}', '{sid}', '{STATE_CURSOR}', '{wm}', 'log_based', 0, {v} WHERE {p}",
                            dt = ch_str(table),
                            sid = ch_str(source_id),
                            wm = ch_str(value),
                            v = crate::sink::clickhouse::state_version_expr(&[(table.as_str(), source_id.as_str())]),
                            p = u.pred(),
                        );
                        match u.written_owned(&sql).await? {
                            Some(1) => {}
                            Some(_) => return Err(no_longer_holds(&u.keys)),
                            None => {
                                let now = self
                                    .ch
                                    .read(&format!(
                                        "SELECT argMax(watermark, synced_at) FROM `_apitap_state` \
                                         WHERE dest_table = '{}' AND source_id = '{}' FORMAT TabSeparatedRaw",
                                        ch_str(table),
                                        ch_str(source_id),
                                    ))
                                    .await?;
                                if now.trim() != value.as_str() {
                                    return Err(no_longer_holds(&u.keys));
                                }
                            }
                        }
                    }
                    Watermark::Clear { table, source_id } => {
                        self.note("clear_state");
                        u.exec_owned(&format!(
                            "ALTER TABLE `_apitap_state` DELETE WHERE dest_table = '{}' \
                             AND source_id = '{}' AND {} SETTINGS mutations_sync = 1",
                            ch_str(table),
                            ch_str(source_id),
                            u.pred(),
                        ))
                        .await?;
                        // The markers go with the state (brief R-B2): a
                        // marker past the next stream's start is a rewind.
                        u.clear_pending_owned(table, source_id).await?;
                    }
                }
            }
            Ok(())
        }
    }
}

/// The changelog's `PARTITION BY` for ClickHouse.
///
/// A BARE COLUMN NAME means MONTHLY on that column — `"created_at"` becomes
/// `toYYYYMM(created_at)` — so the same `partition_by="created_at"` means the
/// same thing here as it does on BigQuery. Users should not have to remember
/// which engine wants which dialect, and the old literal reading of a bare name
/// was a footgun besides: `PARTITION BY created_at` on a DateTime column is ONE
/// PARTITION PER SECOND, which nobody wants and nothing warns about.
///
/// Anything that is not a plain identifier is passed through untouched, so the
/// full expression escape hatch (`toStartOfWeek(ts)`, `(toYYYYMM(ts), region)`)
/// still works for people who want it.
fn ch_partition_expr(spec: Option<&str>) -> String {
    let Some(spec) = spec.map(str::trim).filter(|s| !s.is_empty()) else {
        return format!("toYYYYMM({CL_AT})");
    };
    let bare = spec.trim_matches('`');
    let is_ident = !bare.is_empty()
        && !bare.starts_with(|c: char| c.is_ascii_digit())
        && bare.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if is_ident {
        format!("toYYYYMM({})", ch_ident(bare))
    } else {
        spec.to_string()
    }
}

/// The refusal itself, split from the probe so it can be unit-tested: given
/// the destination table's engine exactly as `system.tables` reports it, may
/// the CDC apply run against this table? `Replicated*` means a cluster, and
/// this file's sidecars are node-local (see [`ChDest::refuse_clustered`]).
/// An empty string — the table does not exist yet — passes. So does
/// ClickHouse Cloud's `Shared*` family: there the whole service shares one
/// catalog, so a node-local CREATE is visible from every node.
/// The changelog rebuild (CREATE .. AS SELECT, then EXCHANGE) on a
/// Replicated table would swap it, on the dialled node only, for a
/// node-local MergeTree — refused with no escape hatch.
fn ch_rebuild_ok(dest_table: &str, engine: &str) -> Result<()> {
    if engine.starts_with("Replicated") {
        return Err(Error::InvalidInput(format!(
            "log_based: changelog=True into ClickHouse {dest_table} ({engine}): the changelog \
             bootstrap rebuilds the table and EXCHANGEs it, which on a cluster swaps it on ONE \
             node for a node-local MergeTree. Not allowed for a Replicated table, \
             APITAP_CH_CDC_ALLOW_REPLICATED or not: write the changelog to a plain \
             MergeTree destination"
        )));
    }
    Ok(())
}

fn ch_engine_ok(dest_table: &str, engine: &str) -> Result<()> {
    if !engine.starts_with("Replicated") {
        return Ok(());
    }
    // The escape hatch exists because the refusal below is broader than the
    // defect. A Replicated destination reached through a BALANCER is genuinely
    // broken — the sidecars land wherever the balancer went. A Replicated
    // destination reached at a FIXED node is not: the data replicates through
    // the engine, the sidecars stay on that node, and every drain finds them
    // because every drain dials the same address. That configuration works
    // today, and refusing it outright would break a working pipeline to
    // protect it from a hazard it does not have.
    //
    // So: refuse by default, because a balancer is the common shape and silent
    // divergence is the worst outcome; and let an operator who knows their URL
    // names one node say so. Deliberately an env var and not a keyword
    // argument — it is a statement about the DEPLOYMENT, not about the
    // transfer, and the next person to write the same call in a different
    // place should not have to remember it.
    if std::env::var("APITAP_CH_CDC_ALLOW_REPLICATED").as_deref() == Ok("1") {
        crate::progress::note(&format!(
            "{dest_table} is {engine}; APITAP_CH_CDC_ALLOW_REPLICATED=1 — apitap's \
             own CDC objects stay node-local, so every run must reach the SAME \
             node or the watermark it reads will not be the one it wrote"
        ));
        return Ok(());
    }
    Err(Error::InvalidInput(format!(
        "log_based: ClickHouse destination {dest_table} is {engine} — a replicated \
         (cluster) table. The bootstrap's bulk load can ride on_cluster, but the \
         CDC apply cannot yet: the objects it creates for itself (the _apitap_state \
         watermark, the per-window __apitap_cdc_del key table, the changelog \
         rebuild and its __current view) are node-local, so on a cluster they \
         would exist only on the node the balancer routed — a later drain lands \
         where they are missing, or reads a stale watermark and silently skips a \
         window. Point log_based at a non-replicated destination table (bulk \
         modes keep full on_cluster support). If your URL names ONE node \
         rather than a balancer, apitap's node-local objects are consistent \
         there and you can set APITAP_CH_CDC_ALLOW_REPLICATED=1"
    )))
}

/// One verdict for "the destination's shape matches the mode", shared by both
/// analytical destinations so the two engines say the same thing.
pub(crate) fn is_shape_ok(
    is_changelog: bool,
    want_changelog: bool,
    engine: &str,
    dest_table: &str,
) -> Result<()> {
    match (is_changelog, want_changelog) {
        (true, true) | (false, false) => Ok(()),
        (true, false) => Err(Error::InvalidInput(format!(
            "log_based: {engine} target {dest_table} is a CHANGELOG (it has an \
             {CL_OP} column) but this run asked for a replica — pass changelog=True, \
             or point at a different dest_table"
        ))),
        (false, true) => Err(Error::InvalidInput(format!(
            "log_based: {engine} target {dest_table} is a REPLICA (no {CL_OP} column) \
             but this run asked for changelog=True — a changelog cannot be grafted \
             onto a replica's history. Use a different dest_table, or drop the table \
             and its _apitap_state row to re-bootstrap as a changelog"
        ))),
    }
}

/// A table whose engine collapses rows sharing a sorting key, with NO sorting
/// key at all: `ORDER BY tuple()` (system.tables reports it as an empty
/// string). Every row of the table then shares the one key, and the engine's
/// own merges fold them into one row per partition — the 0.62.x-bootstrap
/// shape a drain must refuse instead of feeding (deep review 3, D16
/// finding 3 / R2). `ORDER BY tuple()` on a plain MergeTree is harmless and
/// stays allowed; a keyed collapsing engine is the D9 note's business.
fn unkeyed_collapsing(sorting: &[String], engine: &str) -> bool {
    sorting.is_empty() && crate::sink::clickhouse::collapses_by_key(engine)
}

/// The Nullable form of an existing column type for the changelog rebuild, or
/// `None` when the column must be left exactly as it is.
///
/// A changelog's rows are partial by nature — a delete carries only the key, a
/// truncate carries nothing — so every data column has to accept NULL. Three
/// cases the naive `Nullable({ty})` gets wrong:
/// * already nullable, in either spelling — wrapping twice is an error;
/// * `LowCardinality(T)` — ClickHouse spells it `LowCardinality(Nullable(T))`,
///   with the Nullable INSIDE; the other order is rejected;
/// * containers (Array/Map/Tuple/Nested) and aggregate states cannot be
///   Nullable at all. Left alone: the log still works for I/U/D, and a
///   TRUNCATE against such a table fails loudly instead of silently.
fn cl_nullable(ty: &str) -> Option<String> {
    let t = ty.trim();
    let mut inner = t;
    let mut lc = 0usize;
    while let Some(r) = inner
        .strip_prefix("LowCardinality(")
        .and_then(|r| r.strip_suffix(')'))
    {
        inner = r.trim();
        lc += 1;
    }
    if inner.starts_with("Nullable(") {
        return None;
    }
    for c in [
        "Array(",
        "Map(",
        "Tuple(",
        "Nested(",
        "AggregateFunction(",
        "SimpleAggregateFunction(",
    ] {
        if inner.starts_with(c) {
            return None;
        }
    }
    let mut w = format!("Nullable({inner})");
    for _ in 0..lc {
        w = format!("LowCardinality({w})");
    }
    Some(w)
}

/// One changelog row's DATA columns, TabSeparated, WITHOUT the trailing newline
/// — the meta columns are appended after it. Padded to `ncols` with `\N` so a
/// delete's key-only old image still lines up with the table's column list.
fn render_ch_row_trim(
    row: &crate::wire::pgoutput::Tuple,
    oids: &[u32],
    ncols: usize,
    out: &mut Vec<u8>,
) -> Result<()> {
    for i in 0..ncols {
        if i > 0 {
            out.push(b'\t');
        }
        match row.get(i) {
            Some(crate::wire::pgoutput::Cellv::Text(t)) => render_ch_value(t, oids[i], out)?,
            // Missing (short old image) and NULL render the same: absent.
            Some(crate::wire::pgoutput::Cellv::Null) | None => out.extend_from_slice(b"\\N"),
            // An unchanged-TOAST cell in a changelog is honest information:
            // "this update did not carry that column". It lands NULL, and the
            // `U` record's presence tells the reader the row changed.
            Some(crate::wire::pgoutput::Cellv::UnchangedToast) => out.extend_from_slice(b"\\N"),
        }
    }
    Ok(())
}

/// `col = lit AND …` for one replica-identity key, typed by OID.
fn key_pred(pk_cols: &[String], key: &[Vec<u8>], pk_oids: &[u32], binary: bool) -> Result<String> {
    Ok(pk_cols
        .iter()
        .zip(key_literals(key, pk_oids, binary)?)
        .map(|(c, lit)| format!("{} = {}", ch_ident(c), lit))
        .collect::<Vec<_>>()
        .join(" AND "))
}

/// One ClickHouse literal per key column, as `key_pred` compares them.
fn key_literals(key: &[Vec<u8>], pk_oids: &[u32], binary: bool) -> Result<Vec<String>> {
    key.iter()
        .zip(pk_oids.iter())
        .map(|(v, &oid)| {
            // Binary streams store send-format key bytes: convert to the
            // Postgres text form before the literal (predicates are text).
            if binary {
                let mut t = Vec::new();
                crate::wire::pgbindec::render(oid, v, &mut t)?;
                ch_key_literal(&t, oid)
            } else {
                ch_key_literal(v, oid)
            }
        })
        .collect()
}

/// Render a residue row where the cells at `verbatim` indices came back from
/// the destination readback (already destination-dialect — escape only, no
/// OID translation); everything else is WAL text and translates as usual.
fn render_residue_row(
    row: &[Cell],
    oids: &[u32],
    verbatim: &[usize],
    binary: bool,
    out: &mut Vec<u8>,
) -> Result<()> {
    let mut tmp = Vec::new();
    for (i, cell) in row.iter().enumerate() {
        if i > 0 {
            out.push(b'\t');
        }
        match cell {
            Cell::Null => out.extend_from_slice(b"\\N"),
            Cell::Text(t) if verbatim.contains(&i) => crate::logbased::rowtext::copy_escape(t, out),
            // A binary stream's WAL cells are send-format bytes; the readback
            // cells (verbatim) are already destination-dialect text.
            Cell::Text(t) if binary => {
                tmp.clear();
                crate::wire::pgbindec::render(oids[i], t, &mut tmp)?;
                render_ch_value(&tmp, oids[i], out)?;
            }
            Cell::Text(t) => render_ch_value(t, oids[i], out)?,
            Cell::UnchangedToast => {
                return Err(Error::Transfer(
                    "log_based: unchanged-TOAST cell survived the readback — bug".into(),
                ))
            }
        }
    }
    out.push(b'\n');
    Ok(())
}

#[cfg(test)]
mod tests {
    /// D16 finding 3 / R2: the 0.62.x-bootstrap shape a drain refuses — a
    /// collapsing engine over an EMPTY sorting key (system.tables renders
    /// ORDER BY tuple() as ""). Harmless lookalikes stay allowed: plain
    /// MergeTree over tuple() (nothing collapses), a keyed collapsing
    /// engine (the D9 note's business, not a refusal). The spellings are
    /// `system.tables.engine_full` as 24.8 renders them, captured on the
    /// bench server — the no-arg engine has NO parentheses, so the family
    /// must be split off before the ORDER BY.
    #[test]
    fn unkeyed_collapsing_is_the_0_62_bootstrap_shape_alone() {
        use super::unkeyed_collapsing;
        fn family(engine_full: &str) -> &str {
            engine_full.split(" ORDER BY ").next().unwrap_or(engine_full)
        }
        for engine_full in [
            "ReplacingMergeTree ORDER BY tuple() SETTINGS index_granularity = 8192",
            "ReplacingMergeTree(updated_at) ORDER BY tuple()",
            "ReplicatedReplacingMergeTree('/z', '{r}') ORDER BY tuple()",
            "SummingMergeTree(x) ORDER BY tuple()",
        ] {
            assert!(unkeyed_collapsing(&[], family(engine_full)), "{engine_full}");
        }
        // A sorting key — any — means the engine collapses BY it, not
        // everything: allowed (insert_only_for decides the rest).
        assert!(!unkeyed_collapsing(
            &["id".to_string()],
            family("ReplacingMergeTree ORDER BY id")
        ));
        // No sorting key but nothing collapses either: allowed, just
        // unsorted.
        assert!(!unkeyed_collapsing(&[], family("MergeTree ORDER BY tuple()")));
        assert!(!unkeyed_collapsing(&[], family("ReplicatedMergeTree ORDER BY tuple()")));
    }

    /// The insert-only shape rule (design §14, MASTER M-26): the engine's
    /// version and is_deleted arguments must BE the bookkeeping pair. The
    /// spellings are `system.tables.engine_full` as ClickHouse 24.8 renders
    /// them (captured on the bench server).
    #[test]
    fn insert_only_needs_the_engine_to_name_the_pair() {
        let ours = "ReplacingMergeTree(_apitap_ver, _apitap_deleted) ORDER BY id SETTINGS index_granularity = 8192";
        assert!(super::is_insert_only_shape(ours, true, true));
        assert!(super::is_insert_only_shape(
            "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/t', '{replica}', _apitap_ver, _apitap_deleted) ORDER BY id",
            true,
            true
        ));
        // A user's own Replacing table, even after an older bootstrap added
        // the pair as plain columns: its merges never read a tombstone.
        let theirs = "ReplacingMergeTree(updated_at) ORDER BY id SETTINGS index_granularity = 8192";
        assert!(!super::is_insert_only_shape(theirs, true, true));
        assert!(!super::is_insert_only_shape(
            "ReplacingMergeTree ORDER BY id SETTINGS index_granularity = 8192",
            true,
            true
        ));
        assert!(!super::is_insert_only_shape(
            "ReplacingMergeTree(_apitap_ver) ORDER BY id",
            true,
            true
        ));
        assert!(!super::is_insert_only_shape(
            "MergeTree ORDER BY id SETTINGS index_granularity = 8192",
            true,
            true
        ));
        assert!(!super::is_insert_only_shape(ours, true, false));
        assert!(!super::is_insert_only_shape(ours, false, true));
        assert!(!super::is_insert_only_shape("", true, true));
    }

    /// ClickHouse 26.x renders `system.tables.sorting_key` wrapped in outer
    /// parentheses (`"(id)"`, `"(tenant_id, id)"`, or `"tuple()"`). Without
    /// unwrapping balanced outer parens, insert-only detection compares
    /// `["(id)"] != ["id"]` and silently falls back to delete-then-insert.
    #[test]
    fn sorting_cols_strips_clickhouse_26_outer_parens() {
        assert_eq!(super::sorting_cols("id"), vec!["id"]);
        assert_eq!(super::sorting_cols("(id)"), vec!["id"]);
        assert_eq!(super::sorting_cols("(`id`)"), vec!["id"]);
        assert_eq!(super::sorting_cols("((id))"), vec!["id"]);
        assert_eq!(super::sorting_cols("(tenant_id, id)"), vec!["tenant_id", "id"]);
        assert_eq!(super::sorting_cols("tenant_id, `id`"), vec!["tenant_id", "id"]);
        assert_eq!(super::sorting_cols("tuple()"), Vec::<String>::new());
        assert_eq!(super::sorting_cols(""), Vec::<String>::new());
        // Expressions must stay intact so they never falsely match a PK column.
        assert_eq!(
            super::sorting_cols("(toYYYYMM(ts), id)"),
            vec!["toYYYYMM(ts)", "id"]
        );
        assert_eq!(
            super::sorting_cols("toDate(ts), id"),
            vec!["toDate(ts)", "id"]
        );
    }

    /// The insert-only row shape: columns end with the bookkeeping pair, and
    /// the suffix carries the window LSN with the tombstone flag (design §14,
    /// slice 3).
    #[test]
    fn insert_only_rows_carry_the_bookkeeping_pair() {
        let cols = super::insert_only_cols(&["id".to_string(), "v".to_string()]);
        assert_eq!(cols, vec!["id", "v", "_apitap_ver", "_apitap_deleted"]);
        let mut buf = b"a\tb\n".to_vec();
        super::insert_only_suffix(&mut buf, 4242, false);
        assert_eq!(String::from_utf8(buf).unwrap(), "a\tb\t4242\t0\n");
        let mut buf = b"a\tb\n".to_vec();
        super::insert_only_suffix(&mut buf, 4242, true);
        assert_eq!(String::from_utf8(buf).unwrap(), "a\tb\t4242\t1\n");
    }

    use super::store::{insert_owned_sql, owner_pred, pinned_pred, repin, reuse_cached, structure};
    use super::*;
    use super::{ch_engine_ok, ch_partition_expr, ch_rebuild_ok, cl_nullable};
    use crate::lease::{owned_margin_secs, ttl_secs, Fence, LeaseStore};
    use crate::logbased::window::Layout;
    use crate::wire::pgoutput::Tuple;
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    #[test]
    fn owner_pred_requires_a_row_and_margin() {
        let p = owner_pred("default.t", "_tok", 150);
        assert!(p.contains("count() > 0"), "{p}");
        assert!(p.contains("argMax(collected, seq) = 0"), "{p}");
        assert!(
            p.contains("argMax(expires_at, seq) > now64(6) + INTERVAL 150 SECOND"),
            "{p}"
        );
        assert!(
            p.contains("dest_key = 'default.t' AND token = '_tok'"),
            "{p}"
        );
    }

    #[test]
    fn input_structure_escapes_quotes() {
        let cols = vec!["ts".to_string(), "e".to_string()];
        let types: HashMap<String, String> = [
            ("ts".to_string(), "DateTime64(6, 'UTC')".to_string()),
            ("e".to_string(), "Enum8('a' = 1)".to_string()),
        ]
        .into_iter()
        .collect();
        let sql = insert_owned_sql("t", &cols, &structure(&cols, &types).unwrap(), "1");
        assert!(sql.contains("\\'UTC\\'"), "{sql}");
        assert!(sql.contains("\\'a\\'"), "{sql}");
        assert!(
            sql.starts_with("INSERT INTO `t` (`ts`, `e`) SELECT `ts`, `e` FROM input('"),
            "{sql}"
        );
        assert!(structure(&["nope".to_string()], &types).is_err());
    }

    type Answer = Arc<dyn Fn(&str) -> (String, u64) + Send + Sync>;

    /// A ClickHouse stand-in on a local port. `answer` sees each request's SQL
    /// — the POST body, or the `query` URL parameter of an INSERT whose body
    /// is its rows — and returns the response body and the `written_rows` the
    /// summary header reports.
    async fn mock_with(answer: Answer) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        tokio::spawn(async move {
            loop {
                let Ok((mut s, _)) = l.accept().await else {
                    return;
                };
                let answer = answer.clone();
                tokio::spawn(async move {
                    let mut buf: Vec<u8> = Vec::new();
                    let mut tmp = [0u8; 8192];
                    loop {
                        let end = loop {
                            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break p + 4;
                            }
                            match s.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        };
                        let head_raw = String::from_utf8_lossy(&buf[..end]).to_string();
                        let head = head_raw.to_ascii_lowercase();
                        let len: usize = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse().ok())
                            .unwrap_or(0);
                        while buf.len() < end + len {
                            match s.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        }
                        let body = String::from_utf8_lossy(&buf[end..end + len]).to_string();
                        buf.drain(..end + len);
                        let path = head_raw
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or("/")
                            .to_string();
                        let url_query = reqwest::Url::parse(&format!("http://x{path}"))
                            .ok()
                            .and_then(|u| {
                                u.query_pairs()
                                    .find(|(k, _)| k == "query")
                                    .map(|(_, v)| v.into_owned())
                            })
                            .unwrap_or_default();
                        let sql = if url_query.is_empty() {
                            body
                        } else {
                            url_query
                        };
                        let (out, written) = answer(&sql);
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\
                             X-ClickHouse-Summary: {{\"written_rows\":\"{written}\"}}\r\n\r\n{out}",
                            out.len()
                        );
                        if s.write_all(resp.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        format!("clickhouse://default:x@127.0.0.1:{port}/default")
    }

    const T0: u64 = 1_000_000_000_000_000;

    /// Answers the reads a changelog window makes, reports one written row
    /// for every write, and a lease with a whole TTL of life. `probe` and
    /// `facts` are the replay reads' rows.
    async fn mock_ch_with(probe: &'static str, facts: &'static str) -> String {
        mock_with(Arc::new(move |sql: &str| {
            let out = if sql.contains("toUnixTimestamp64Micro(min(e))") {
                format!("{T0}\t{}\t1\n", T0 + ttl_secs() * 1_000_000)
            } else if sql.contains("argMax(seq_base, (lsn, at))") {
                probe.to_string()
            } else if sql.contains("uniqExact(_apitap_seq)") {
                facts.to_string()
            } else if sql.contains("SELECT engine FROM system.tables") {
                "MergeTree\n".to_string()
            } else if sql.contains("SELECT name, type FROM system.columns") {
                "id\tInt32\nv\tNullable(String)\n_apitap_op\tString\n_apitap_lsn\tUInt64\n\
                 _apitap_seq\tUInt32\n_apitap_at\tDateTime64(3)\n"
                    .to_string()
            } else {
                String::new()
            };
            (out, 1)
        }))
        .await
    }

    /// No marker, no event in the log yet.
    async fn mock_ch() -> String {
        mock_ch_with("0\t0\t0\t0\t0\t0\n", "").await
    }

    fn one_insert_window() -> TableWindow<Changes> {
        let mut ch = Changes::new(Layout::for_test(&["id", "v"], &[23, 25], &["id"]));
        ch.insert(Tuple::from_cells(&[
            Cell::Text(bytes::Bytes::from_static(b"1")),
            Cell::Text(bytes::Bytes::from_static(b"a")),
        ]));
        ch.seal("public.t").unwrap()
    }

    /// A changelog window: read (the run's first look: the probe), mark the
    /// attempt, insert, and only then the watermark. The mark before the
    /// insert is what lets a replay count what already landed.
    #[test]
    fn unit_order_mark_insert_state() {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let s = ChStore::connect(&mock_ch().await).unwrap();
                let w = one_insert_window();
                let keys = vec![s.lease_key("t")];
                let mut u = s.open_unit(&keys, "_tok").await.unwrap();
                let (n, mark, _) = apply_changelog_unit(
                    &mut u,
                    &Memo::default(),
                    "t",
                    Some(&w),
                    &WindowId::new(10, 20),
                    "sid",
                )
                .await
                .unwrap();
                assert_eq!(n, 1);
                s.close_unit(u, "_tok", vec![mark]).await.unwrap();
                let _ = Arc::new(Mutex::new(()));
                assert_eq!(
                    *s.ops.lock().unwrap(),
                    ["read", "mark_pending", "insert", "state"]
                );
            });
    }

    /// D8: a changelog window writes in one order — the trim, the marker, the
    /// rows — for every rule, and the watermark is the unit's close, never a
    /// step. A marker after the rows (the attack's "marker in close_unit")
    /// lets a kill between them leave rows no marker names, which the next
    /// run reads as another writer's and numbers above: every event twice.
    #[test]
    fn changelog_steps_order() {
        use crate::logbased::replay::{replay_plan, Landed, Pending, StampFacts};
        use ChStep::{Append, Mark, Trim};
        let id = WindowId::new(100, 200);
        let at = |count: u64, max: Option<u32>| {
            let l = Landed {
                count,
                max_seq: max,
            };
            StampFacts {
                all: l,
                from_base: l,
                distinct_seq: count,
            }
        };
        let torn = StampFacts {
            all: Landed {
                count: 2,
                max_seq: Some(4),
            },
            from_base: Landed {
                count: 2,
                max_seq: Some(4),
            },
            distinct_seq: 2,
        };
        let mark = |seq_base, events| {
            Mark(MarkerRow {
                start: 100,
                seq_base,
                end: 200,
                events,
            })
        };
        let here = Some(Pending::recorded(100, 0));
        let cases: Vec<(
            &str,
            Option<Pending>,
            Option<StampFacts>,
            usize,
            Vec<ChStep>,
        )> = vec![
            (
                "R1, another writer's rows",
                None,
                Some(at(3, Some(2))),
                5,
                vec![mark(3, 5), Append],
            ),
            (
                "R1, nothing at the stamp",
                None,
                None,
                5,
                vec![mark(0, 5), Append],
            ),
            (
                "R2 torn",
                here,
                Some(torn),
                5,
                vec![Trim(0), mark(0, 5), Append],
            ),
            (
                "R2 intact, resumed",
                here,
                Some(at(2, Some(1))),
                5,
                vec![mark(0, 5), Append],
            ),
            (
                "R2 intact, all landed",
                here,
                Some(at(5, Some(4))),
                5,
                vec![],
            ),
            (
                "R2 shorter replay",
                here,
                Some(at(8, Some(7))),
                5,
                vec![Trim(5)],
            ),
            (
                "R2 absent member",
                here,
                Some(at(8, Some(7))),
                0,
                vec![Trim(0)],
            ),
            ("R2 torn, absent member", here, Some(torn), 0, vec![Trim(0)]),
            ("absent, no attempt here", None, None, 0, vec![]),
        ];
        for (what, p, f, n_ev, want) in cases {
            let steps = changelog_steps(&replay_plan("t", p, f.as_ref(), &id, n_ev).unwrap());
            assert_eq!(steps, want, "{what}");
            let pos = |pred: fn(&ChStep) -> bool| steps.iter().position(pred);
            if let (Some(m), Some(a)) =
                (pos(|s| matches!(s, Mark(_))), pos(|s| matches!(s, Append)))
            {
                assert!(m < a, "{what}: the marker after the rows: {steps:?}");
            }
            if let Some(t) = pos(|s| matches!(s, Trim(_))) {
                assert_eq!(t, 0, "{what}: the trim after a write: {steps:?}");
            }
        }

        // The executor runs them in that order, reads first, and writes no
        // state: a torn replay of the window at 10, marked at 10 by 0.57.0.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let url = mock_ch_with("1\t10\t0\t3\t2\t10\n", "2\t4\t2\t4\t2\n").await;
                let s = ChStore::connect(&url).unwrap();
                let w = one_insert_window();
                let keys = vec![s.lease_key("t")];
                let mut u = s.open_unit(&keys, "_tok").await.unwrap();
                let (_, mark, plan) = apply_changelog_unit(
                    &mut u,
                    &Memo::default(),
                    "t",
                    Some(&w),
                    &WindowId::new(10, 20),
                    "sid",
                )
                .await
                .unwrap();
                assert_eq!(plan.trim_from(), Some(0));
                assert_eq!(
                    *s.ops.lock().unwrap(),
                    ["read", "read", "trim", "mark_pending", "insert"]
                );
                s.close_unit(u, "_tok", vec![mark]).await.unwrap();
                assert_eq!(s.ops.lock().unwrap().last(), Some(&"state"));
            });
    }

    /// A multi-member window's marks are ONE `_apitap_state` INSERT: every
    /// member is a row of it, fenced by its own lease key (the same
    /// exists/not-collected/margin test) and the unit's pinned deadline. The
    /// per-member state INSERT was the single largest statement class of the
    /// measured 30-table steady drain (`benchmarks/cdc-steady-30t-0.58.md`
    /// §6); the proof is the same, so only the statement count may change.
    /// RED control: making the batch ineligible (marks.len() > 1 -> false)
    /// issues one INSERT per mark and fails the count.
    #[test]
    fn a_windows_marks_are_one_state_statement() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let writes = Arc::new(AtomicUsize::new(0));
                let w2 = writes.clone();
                let url = mock_with(Arc::new(move |sql: &str| {
                    if sql.contains("toUnixTimestamp64Micro(min(e))") {
                        return (format!("{T0}\t{}\t3\n", T0 + ttl_secs() * 1_000_000), 0);
                    }
                    if sql.starts_with("INSERT INTO") && sql.contains("_apitap_state") {
                        w2.fetch_add(1, SeqCst);
                        // The batched form is one statement carrying three rows;
                        // the per-mark form carries one each.
                        let n = if sql.contains("dest_key String, dest_table String") {
                            3
                        } else {
                            1
                        };
                        return (String::new(), n);
                    }
                    (String::new(), 1)
                }))
                .await;
                let s = ChStore::connect(&url).unwrap();
                let keys = vec![s.lease_key("t1"), s.lease_key("t2"), s.lease_key("t3")];
                let u = s.open_unit(&keys, "_tok").await.unwrap();
                let marks: Vec<Watermark> = keys
                    .iter()
                    .map(|k| Watermark::Set {
                        table: k.split('.').nth(1).unwrap().to_string(),
                        source_id: "sid".into(),
                        lsn: 42,
                        rows: 7,
                    })
                    .collect();
                s.close_unit(u, "_tok", marks).await.unwrap();
                assert_eq!(
                    writes.load(SeqCst),
                    1,
                    "a window's marks are one state INSERT"
                );
            });
    }

    /// The key table is created once per run and TRUNCATEd per window, and
    /// its `input()` structure is read once. Forgetting the structure after
    /// every TRUNCATE re-read `system.columns` on every window — 51 extra
    /// round trips on the T9 receipt's 10M-row run. The subquery DELETE it
    /// feeds is kept on purpose: measured on 25.8, the inlined-list form ran
    /// 3.6x slower per statement with the real ownership predicate.
    #[test]
    fn key_table_shape_is_read_once_per_run() {
        use crate::naming::{artifact_ident_tok, Artifact, ROOMY};
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let kt = artifact_ident_tok("t", Artifact::CdcDelete, ROOMY, "_tok");
                let reads = Arc::new(AtomicUsize::new(0));
                let (r2, k2) = (reads.clone(), kt.clone());
                let url = mock_with(Arc::new(move |sql: &str| {
                    if sql.contains("toUnixTimestamp64Micro(min(e))") {
                        return (format!("{T0}\t{}\t1\n", T0 + ttl_secs() * 1_000_000), 0);
                    }
                    if sql.contains("SELECT name, type FROM system.columns")
                        && sql.contains(&format!("table = '{k2}'"))
                    {
                        r2.fetch_add(1, SeqCst);
                        return ("id\tInt32\n".into(), 0);
                    }
                    (String::new(), 1)
                }))
                .await;
                let s = ChStore::connect(&url).unwrap();
                let keys = vec![s.lease_key("t")];
                let mut u = s.open_unit(&keys, "_tok").await.unwrap();
                let id = ["id".to_string()];
                for _ in 0..3 {
                    assert_eq!(u.key_table_reset("t", &id).await.unwrap(), kt);
                    u.insert_owned(&kt, &id, b"1\n".to_vec()).await.unwrap();
                }
                assert_eq!(
                    reads.load(SeqCst),
                    1,
                    "the key table's columns were read again after a TRUNCATE"
                );
                assert_eq!(
                    s.ops
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|o| **o == "key_reset")
                        .count(),
                    3
                );
            });
    }

    /// A cached pin is reused only while less than an eighth of its budget
    /// has elapsed — the same early threshold `keep` uses inside a unit.
    #[test]
    fn pin_reuse_window_is_an_eighth_of_the_budget() {
        let b = std::time::Duration::from_secs(150);
        assert_eq!(
            reuse_cached(42, b, std::time::Duration::ZERO),
            Some((42, b))
        );
        let early = b / 16;
        assert_eq!(
            reuse_cached(42, b, early),
            Some((42, b - early)),
            "early reuse must shrink the budget"
        );
        assert_eq!(reuse_cached(42, b, b / 8), None, "a stale pin was reused");
        assert_eq!(reuse_cached(42, b, b), None);
    }

    /// Four units opened inside the first pin's window read the lease ONCE:
    /// the statement the 30-table steady drain issued most (one per member
    /// per window) is amortized across windows.
    #[test]
    fn pin_reads_are_amortized_across_units() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let pins = Arc::new(AtomicUsize::new(0));
                let p2 = pins.clone();
                let url = mock_with(Arc::new(move |sql: &str| {
                    if sql.contains("toUnixTimestamp64Micro(min(e))") {
                        p2.fetch_add(1, SeqCst);
                        return (format!("{T0}\t{}\t1\n", T0 + ttl_secs() * 1_000_000), 0);
                    }
                    (String::new(), 1)
                }))
                .await;
                let s = ChStore::connect(&url).unwrap();
                let keys = vec![s.lease_key("t")];
                for _ in 0..4 {
                    drop(s.open_unit(&keys, "_tok").await.unwrap());
                }
                assert_eq!(pins.load(SeqCst), 1, "a unit boundary re-read the lease");
            });
    }

    /// A re-pin extends the deadline only across no gap: a read that itself
    /// fails the OLD deadline cannot prove the statements before it passed,
    /// however much life the renewed row has now.
    #[test]
    fn repin_extends_only_a_continuous_deadline() {
        let m = 150_000_000;
        let (e0, far) = (T0 + 300_000_000, T0 + 900_000_000);
        // Open: owned with more than the margin; not owned; too little life.
        assert_eq!(repin(T0, e0, 1, 1, m, None), Some(e0));
        assert_eq!(repin(T0, e0, 0, 1, m, None), None);
        assert_eq!(repin(T0 + 200_000_000, e0, 1, 1, m, None), None);
        // Inside the old deadline, a renewed row moves it forward.
        assert_eq!(repin(T0 + 100_000_000, far, 1, 1, m, Some(e0)), Some(far));
        // Past it, the renewal does not help: something may have been skipped.
        assert_eq!(repin(T0 + 200_000_000, far, 1, 1, m, Some(e0)), None);
        // One key of two claimed.
        assert_eq!(repin(T0, far, 1, 2, m, Some(e0)), None);
        assert!(pinned_pred(e0, m).contains(&format!("+ {m} < {e0}")));
    }

    /// The fence closes for good inside a unit. A statement sent while the
    /// lease has less than the margin left writes nothing — and says nothing,
    /// an INSERT whose WHERE is false succeeds — and a renewal then restores
    /// the margin. The watermark INSERT must still write no row: against the
    /// live margin alone it would, recording a window whose rows never landed.
    #[test]
    fn a_fenced_statement_fails_the_close() {
        use std::sync::atomic::{AtomicU64, Ordering::SeqCst};
        fn num_after(sql: &str, pat: &str) -> Option<u64> {
            let at = sql.find(pat)? + pat.len();
            let rest = &sql[at..];
            let end = rest
                .find(|c: char| !c.is_ascii_digit())
                .unwrap_or(rest.len());
            rest[..end].parse().ok()
        }
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let now = Arc::new(AtomicU64::new(T0));
                let live = Arc::new(AtomicU64::new(T0 + ttl_secs() * 1_000_000));
                let written = Arc::new(Mutex::new(Vec::<(String, u64)>::new()));
                let (n2, l2, w2) = (now.clone(), live.clone(), written.clone());
                let url = mock_with(Arc::new(move |sql: &str| {
                    let (now, live) = (n2.load(SeqCst), l2.load(SeqCst));
                    if sql.contains("toUnixTimestamp64Micro(min(e))") {
                        return (format!("{now}\t{live}\t1\n"), 0);
                    }
                    if sql.contains("SELECT name, type FROM system.columns") {
                        return ("id\tInt32\nv\tNullable(String)\n".into(), 0);
                    }
                    if sql.contains("SELECT engine FROM system.tables") {
                        return ("MergeTree\n".into(), 0);
                    }
                    if !sql.contains("argMax(collected, seq) = 0") {
                        return (String::new(), 0);
                    }
                    // The fence as the server evaluates it, at `now`: the live
                    // margin, and the pinned deadline where the statement has one.
                    let live_ok =
                        num_after(sql, "INTERVAL ").map_or(true, |m| live > now + m * 1_000_000);
                    let pinned_ok = match (
                        num_after(sql, "toUnixTimestamp64Micro(now64(6)) + "),
                        sql.find("toUnixTimestamp64Micro(now64(6)) + ")
                            .and_then(|i| num_after(&sql[i..], " < ")),
                    ) {
                        (Some(x), Some(e0)) => now + x < e0,
                        _ => true,
                    };
                    let w = u64::from(live_ok && pinned_ok);
                    w2.lock().unwrap().push((
                        sql.split_whitespace().take(3).collect::<Vec<_>>().join(" "),
                        w,
                    ));
                    (String::new(), w)
                }))
                .await;
                let s = ChStore::connect(&url).unwrap();
                let keys = vec![s.lease_key("t")];
                let mut u = s.open_unit(&keys, "_tok").await.unwrap();
                // Stopped for longer than the margin allows, short of the TTL: no
                // claim is possible, but this statement is fenced out.
                now.store(
                    T0 + (ttl_secs() - owned_margin_secs() / 2) * 1_000_000,
                    SeqCst,
                );
                u.insert_owned(
                    "t",
                    &["id".to_string(), "v".to_string()],
                    b"1\ta\n".to_vec(),
                )
                .await
                .unwrap();
                // The keeper's tick lands on resume: a whole TTL again.
                live.store(now.load(SeqCst) + ttl_secs() * 1_000_000, SeqCst);
                let mark = Watermark::Set {
                    table: "t".into(),
                    source_id: "sid".into(),
                    lsn: 20,
                    rows: 1,
                };
                let r = s.close_unit(u, "_tok", vec![mark]).await;
                let w = written.lock().unwrap().clone();
                assert_eq!(
                    w.first().map(|x| x.1),
                    Some(0),
                    "the insert was not fenced out: {w:?}"
                );
                assert!(
                    matches!(r, Err(Error::Locked(_))),
                    "a window whose insert wrote nothing was recorded: {r:?} {w:?}"
                );
            });
    }

    /// The changelog rebuild's CTAS copies the whole table into this run's
    /// temp, unfenced and unbounded. A copy longer than the pin's budget —
    /// three minutes here, against 150 s at TTL 300 — while the keeper renews
    /// the lease must still swap: nothing owned ran before it, so nothing can
    /// have been fenced out. A claim taken meanwhile must still refuse it.
    #[test]
    fn a_slow_rebuild_keeps_a_live_claim() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let now = Arc::new(AtomicU64::new(T0));
                let live = Arc::new(AtomicU64::new(T0 + ttl_secs() * 1_000_000));
                let (claimed, claim_in_copy) = (
                    Arc::new(AtomicBool::new(false)),
                    Arc::new(AtomicBool::new(false)),
                );
                let sent = Arc::new(Mutex::new(Vec::<String>::new()));
                let (n2, l2, c2, cc2, s2) = (
                    now.clone(),
                    live.clone(),
                    claimed.clone(),
                    claim_in_copy.clone(),
                    sent.clone(),
                );
                let url = mock_with(Arc::new(move |sql: &str| {
                    if sql.contains("toUnixTimestamp64Micro(min(e))") {
                        let owned = u64::from(!c2.load(SeqCst));
                        return (
                            format!("{}\t{}\t{owned}\n", n2.load(SeqCst), l2.load(SeqCst)),
                            0,
                        );
                    }
                    s2.lock()
                        .unwrap()
                        .push(sql.split_whitespace().take(2).collect::<Vec<_>>().join(" "));
                    if sql.starts_with("CREATE TABLE") && sql.contains(" AS SELECT ") {
                        // The copy takes three minutes; the keeper renews under
                        // it — unless a collector claims the row meanwhile.
                        let t = n2.fetch_add(180_000_000, SeqCst) + 180_000_000;
                        l2.store(t + ttl_secs() * 1_000_000, SeqCst);
                        c2.store(cc2.load(SeqCst), SeqCst);
                    }
                    (String::new(), 0)
                }))
                .await;
                let s = ChStore::connect(&url).unwrap();
                let keys = vec![s.lease_key("t")];

                let mut u = s.open_unit(&keys, "_tok").await.unwrap();
                let r = u.changelog_rebuild("t", "`id`", "tuple()", "`id`").await;
                let log = sent.lock().unwrap().clone();
                assert!(
                    r.is_ok(),
                    "a live claim failed after a slow copy: {r:?} {log:?}"
                );
                assert!(log.iter().any(|l| l == "EXCHANGE TABLES"), "{log:?}");

                // The same copy, with the claim collected while it ran: no swap.
                sent.lock().unwrap().clear();
                let mut u = s.open_unit(&keys, "_tok").await.unwrap();
                claim_in_copy.store(true, SeqCst);
                let r = u.changelog_rebuild("t", "`id`", "tuple()", "`id`").await;
                let log = sent.lock().unwrap().clone();
                assert!(
                    matches!(r, Err(Error::Locked(_))),
                    "a collected claim swapped: {r:?} {log:?}"
                );
                assert!(!log.iter().any(|l| l == "EXCHANGE TABLES"), "{log:?}");
            });
    }

    /// A unit re-reads its pin early — an eighth of the budget — so an owned
    /// statement starts with most of the budget ahead of it; short windows
    /// never re-read at all.
    #[test]
    fn a_pin_is_renewed_early() {
        use super::store::repin_due;
        use std::time::Duration;
        let b = Duration::from_secs(120);
        assert!(
            !repin_due(Duration::from_secs(1), b, false),
            "a short window re-read its pin"
        );
        assert!(repin_due(Duration::from_secs(1), b, true));
        assert!(repin_due(Duration::from_secs(15), b, false));
        assert!(
            repin_due(Duration::from_secs(40), b, false),
            "a statement could start with a third of the budget gone"
        );
    }

    #[test]
    fn a_replicated_destination_is_refused_not_silently_diverged() {
        // The bulk sink only grants on_cluster to Replicated* engines, so a
        // Replicated destination IS the cluster case — and the apply's
        // node-local sidecars may not silently land on one node of it.
        assert!(ch_engine_ok("orders", "ReplicatedMergeTree").is_err());
        assert!(ch_engine_ok("orders", "ReplicatedReplacingMergeTree").is_err());
        // The near-miss that a sloppier prefix would also refuse: Replacing
        // is not Replicated.
        assert!(ch_engine_ok("orders", "ReplacingMergeTree").is_ok());
        assert!(ch_engine_ok("orders", "MergeTree").is_ok());
        // ClickHouse Cloud shares ONE catalog across the whole service, so a
        // node-local CREATE is visible everywhere — Shared* stays allowed.
        assert!(ch_engine_ok("orders", "SharedMergeTree").is_ok());
        // No table yet: nothing to diverge from, the bootstrap decides.
        assert!(ch_engine_ok("orders", "").is_ok());
    }

    /// P2: the changelog rebuild never runs on a Replicated table, whatever
    /// the escape hatch says.
    #[test]
    fn a_changelog_rebuild_refuses_replicated_even_with_the_escape_hatch() {
        // ch_rebuild_ok reads no environment: the hatch cannot reach it.
        let e = ch_rebuild_ok("orders", "ReplicatedMergeTree")
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("EXCHANGE") && e.contains("APITAP_CH_CDC_ALLOW_REPLICATED"),
            "{e}"
        );
        assert!(ch_rebuild_ok("orders", "MergeTree").is_ok());
        assert!(ch_rebuild_ok("orders", "").is_ok());
    }

    #[test]
    fn a_bare_column_name_means_monthly_on_clickhouse_too() {
        // The whole point: this is the spelling BigQuery already takes, and it
        // must mean the same thing here — a MONTH, never one partition per
        // timestamp, which is what the literal reading used to produce.
        assert_eq!(
            ch_partition_expr(Some("created_at")),
            "toYYYYMM(`created_at`)"
        );
        assert_eq!(
            ch_partition_expr(Some("  occurred_at  ")),
            "toYYYYMM(`occurred_at`)"
        );
        assert_eq!(
            ch_partition_expr(Some("`logged_at`")),
            "toYYYYMM(`logged_at`)"
        );
        assert_eq!(
            ch_partition_expr(Some("_apitap_at")),
            "toYYYYMM(`_apitap_at`)"
        );
        // Nothing given, or blank: the monthly default.
        assert_eq!(ch_partition_expr(None), "toYYYYMM(_apitap_at)");
        assert_eq!(ch_partition_expr(Some("   ")), "toYYYYMM(_apitap_at)");
        // Anything that is not a plain identifier stays the caller's own
        // expression — the escape hatch survives.
        assert_eq!(ch_partition_expr(Some("toYYYYMM(ts)")), "toYYYYMM(ts)");
        assert_eq!(
            ch_partition_expr(Some("toStartOfWeek(ts)")),
            "toStartOfWeek(ts)"
        );
        assert_eq!(
            ch_partition_expr(Some("(toYYYYMM(ts), region)")),
            "(toYYYYMM(ts), region)"
        );
        assert_eq!(ch_partition_expr(Some("tuple()")), "tuple()");
    }

    #[test]
    fn nullable_wrap_handles_every_shape() {
        // The bug this file shipped with: a tz-aware timestamp column.
        assert_eq!(
            cl_nullable("DateTime64(6, 'UTC')").as_deref(),
            Some("Nullable(DateTime64(6, 'UTC'))")
        );
        assert_eq!(cl_nullable("Int64").as_deref(), Some("Nullable(Int64)"));
        assert_eq!(
            cl_nullable("Decimal(12, 2)").as_deref(),
            Some("Nullable(Decimal(12, 2))")
        );
        // Nullable INSIDE LowCardinality — the other order is rejected by CH.
        assert_eq!(
            cl_nullable("LowCardinality(String)").as_deref(),
            Some("LowCardinality(Nullable(String))")
        );
        // Already nullable, in either spelling: leave it.
        assert_eq!(cl_nullable("Nullable(String)"), None);
        assert_eq!(cl_nullable("LowCardinality(Nullable(String))"), None);
        // Containers cannot be Nullable at all.
        assert_eq!(cl_nullable("Array(String)"), None);
        assert_eq!(cl_nullable("Map(String, UInt64)"), None);
        assert_eq!(cl_nullable("Tuple(UInt8, String)"), None);
    }
}

#[cfg(test)]
mod chunk_by_bytes_tests {
    use super::chunk_by_bytes;

    #[test]
    fn chunks_stay_within_the_cap_and_cover_every_key_once() {
        assert_eq!(
            chunk_by_bytes(&[], 10, 9),
            Vec::<std::ops::Range<usize>>::new()
        );
        assert_eq!(chunk_by_bytes(&[4, 4, 4], 10, 9), vec![0..2, 2..3]);
        assert_eq!(chunk_by_bytes(&[4, 4, 2], 10, 9), vec![0..3]);
        assert_eq!(
            chunk_by_bytes(&[1, 1, 1, 1, 1], 10, 2),
            vec![0..2, 2..4, 4..5]
        );
        // An item over the cap travels alone, never dropped.
        assert_eq!(chunk_by_bytes(&[3, 50, 3], 10, 9), vec![0..1, 1..2, 2..3]);
        let lens = vec![40; 7000];
        let r = chunk_by_bytes(&lens, 160 << 10, 1000);
        assert_eq!(r.iter().map(|r| r.len()).sum::<usize>(), 7000);
        assert!(r
            .iter()
            .all(|r| r.len() * 40 <= 160 << 10 && r.len() <= 1000));
        assert!(r.windows(2).all(|w| w[0].end == w[1].start));
    }

    #[test]
    fn binlog_raw_rowbinary_matches_text_rowbinary() {
        use super::{render_binlog_raw_row_rb, render_ch_row_text_rb, TextDateCache, TextRb};
        use crate::wire::mybinlog as bl;
        let col = |kind, meta, unsigned| bl::ColDef {
            kind,
            meta,
            nullable: true,
            unsigned,
            binary: false,
            labels: None,
            charset: bl::ColCharset::RawBytes,
        };
        let cols = vec![
            col(bl::MT_LONGLONG, 0, false),   // 0: id (i64)
            col(bl::MT_LONG, 0, true),        // 1: u32
            col(bl::MT_SHORT, 0, false),      // 2: i16
            col(bl::MT_TINY, 0, false),       // 3: bool/i8
            col(bl::MT_DOUBLE, 0, false),     // 4: f64
            col(bl::MT_NEWDECIMAL, (12 << 8) | 2, false), // 5: positive decimal(12,2)
            col(bl::MT_NEWDECIMAL, (12 << 8) | 2, false), // 6: negative decimal(12,2)
            col(bl::MT_DATE, 0, false),       // 7: date
            col(bl::MT_TIMESTAMP2, 6, false), // 8: timestamp(6)
            col(bl::MT_DATETIME2, 6, false),  // 9: datetime(6)
            col(bl::MT_VARCHAR, 200, false),  // 10: varchar (<256)
            col(bl::MT_VARCHAR, 500, false),  // 11: varchar (>=256) -> NULL
            col(bl::MT_BLOB, 2, false),       // 12: text/blob
        ];
        let plan = bl::BinlogRawPlan::new(&cols, &[0]).expect("plan");
        // Build one packed binary row image: col 11 is NULL (bit 11 -> byte 1 bit 3 = 0x08).
        let mut raw = vec![0x00u8, 0x08u8];
        raw.extend_from_slice(&42_000_000_123i64.to_le_bytes()); // col 0
        raw.extend_from_slice(&3_000_000_000u32.to_le_bytes()); // col 1
        raw.extend_from_slice(&(-1234i16).to_le_bytes()); // col 2
        raw.push(1u8); // col 3
        raw.extend_from_slice(&(-123.456f64).to_le_bytes()); // col 4
        // col 5: +1234567890.12 in NEWDECIMAL(12,2): int_digits=10 (1 rest + 1 full), frac_digits=2 (1 rest)
        // int_rest=1 (1B): 1, int_full=1 (4B): 234_567_890, frac_rest=2 (1B): 12; flip sign bit on byte 0
        let mut dpos = vec![1u8];
        dpos.extend_from_slice(&234_567_890u32.to_be_bytes());
        dpos.push(12u8);
        dpos[0] ^= 0x80;
        raw.extend_from_slice(&dpos);
        // col 6: -987654321.05 in NEWDECIMAL(12,2): int_rest=0, int_full=987_654_321, frac_rest=5; invert + flip sign bit
        let mut dneg = vec![0u8];
        dneg.extend_from_slice(&987_654_321u32.to_be_bytes());
        dneg.push(5u8);
        for x in &mut dneg {
            *x = !*x;
        }
        dneg[0] ^= 0x80;
        raw.extend_from_slice(&dneg);
        // col 7: 2026-12-10 -> (2026 << 9) | (12 << 5) | 10
        let dt = (2026u32 << 9) | (12u32 << 5) | 10u32;
        raw.extend_from_slice(&dt.to_le_bytes()[..3]);
        // col 8: TIMESTAMP2(6): 1_765_000_000 secs, 123_456 micros
        raw.extend_from_slice(&1_765_000_000u32.to_be_bytes());
        raw.extend_from_slice(&[0x01, 0xE2, 0x40]);
        // col 9: DATETIME2(6): 2026-12-10 14:35:09.654321
        let ym = 2026u64 * 13 + 12;
        let packed = (1u64 << 39) | (ym << 22) | (10 << 17) | (14 << 12) | (35 << 6) | 9;
        let pb = packed.to_be_bytes();
        raw.extend_from_slice(&pb[3..8]);
        raw.extend_from_slice(&[0x09, 0xFB, 0xF1]);
        // col 10: "hello-binlog" (len < 256)
        raw.push(12u8);
        raw.extend_from_slice(b"hello-binlog");
        // col 11: NULL (no bytes)
        // col 12: BLOB(2) "payload"
        raw.extend_from_slice(&7u16.to_le_bytes());
        raw.extend_from_slice(b"payload");

        let trt = [
            (TextRb::I64, false),
            (TextRb::U32, true),
            (TextRb::I16, true),
            (TextRb::Bool, true),
            (TextRb::F64, true),
            (TextRb::Dec64(2), true),
            (TextRb::Dec64(2), true),
            (TextRb::Date32, true),
            (TextRb::DateTime64Us, true),
            (TextRb::DateTime64Us, true),
            (TextRb::String, true),
            (TextRb::String, true),
            (TextRb::String, true),
        ];
        let mut out_raw = Vec::new();
        let mut dc1 = TextDateCache::default();
        assert!(render_binlog_raw_row_rb(&raw, &plan, &trt, &mut out_raw, &mut dc1).unwrap());

        let text_tuple = plan.decode_to_text(&raw).unwrap();
        let mut out_text = Vec::new();
        let mut dc2 = TextDateCache::default();
        assert!(render_ch_row_text_rb(&text_tuple, &trt, &mut out_text, &mut dc2).unwrap());

        assert_eq!(out_raw, out_text, "direct BinlogRaw->RowBinary must match text->RowBinary byte for byte");
        assert_eq!(
            super::decode_binlog_decimal_i64(&dpos, 12, 2, 2),
            super::decode_binlog_decimal_i128(&dpos, 12, 2, 2).map(|v| v as i64)
        );
        assert_eq!(
            super::decode_binlog_decimal_i64(&dneg, 12, 2, 2),
            super::decode_binlog_decimal_i128(&dneg, 12, 2, 2).map(|v| v as i64)
        );
        assert_eq!(
            super::decode_binlog_decimal_i64(&dpos, 12, 2, 4),
            Some(123_456_789_012_00i64)
        );
    }

    #[tokio::test]
    async fn changelog_group_preflight_fails_before_first_rebuild_when_any_table_has_no_columns() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen_bg = seen.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let seen_c = seen_bg.clone();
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
                    let body = String::from_utf8_lossy(
                        &buf[header_end..(header_end + content_len).min(buf.len())],
                    )
                    .to_string();
                    seen_c.lock().unwrap().push(body.clone());
                    let resp_body = if body.contains("table = 'tbl_a'") {
                        "3\n"
                    } else if body.contains("table = 'tbl_b'") {
                        "0\n"
                    } else {
                        ""
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let url = format!("clickhouse://127.0.0.1:{}/testdb", addr.port());
        let dest = super::ChDest::connect(&url).unwrap();

        let mut opts = crate::TransferOptions::default();
        dest.tweak_bootstrap_opts(&mut opts, &["id".into()]);
        assert!(opts.publish_empty, "log_based bootstrap must set publish_empty");
        assert_eq!(opts.order_by.as_deref(), Some("`id`"));

        // Validating [tbl_a, tbl_b] with default (None, None) DDL must pass tbl_a and
        // fail on tbl_b BEFORE any rebuild DDL is ever issued.
        dest.validate_changelog_ddl("tbl_a", None, None).await.unwrap();
        let err = dest
            .validate_changelog_ddl("tbl_b", None, None)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("ClickHouse table tbl_b has no columns"),
            "got: {err}"
        );
        let sqls = seen.lock().unwrap().clone();
        assert!(
            !sqls
                .iter()
                .any(|q| q.contains("CREATE TABLE") || q.contains("EXCHANGE TABLES")),
            "must fail before any table rebuild, got: {sqls:?}"
        );
    }

    #[test]
    fn compile_binlog_rb_ops_and_raw_plan_refuse_json() {
        use super::{compile_binlog_rb_ops, TextRb};
        use crate::wire::mybinlog as bl;

        let cols = vec![
            bl::ColDef {
                kind: bl::MT_LONGLONG,
                meta: 0,
                nullable: false,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
            bl::ColDef {
                kind: bl::MT_JSON,
                meta: 4,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
        ];
        assert!(
            bl::BinlogRawPlan::new(&cols, &[0]).is_none(),
            "BinlogRawPlan::new must refuse MT_JSON so raw binary JSON never bypasses decoding"
        );

        // Even if a BinlogRawPlan containing MT_JSON were constructed directly,
        // compile_binlog_rb_ops must still refuse it.
        let manual_plan = bl::BinlogRawPlan {
            cols,
            skips: vec![bl::ColSkip::Fixed(8), bl::ColSkip::Blob4],
            steps_before_pk: vec![],
            steps_after_pk: vec![bl::ColSkip::Blob4],
            fixed_before_pk: Some(0),
            fixed_after_pk: None,
            pk_col: 0,
            pk_kind: bl::PkIntKind::I64,
            nullbm_len: 1,
            tail_null_mask: 0x03,
        };
        let trt = [(TextRb::I64, false), (TextRb::String, true)];
        assert!(
            compile_binlog_rb_ops(&manual_plan, &trt).is_none(),
            "compile_binlog_rb_ops must return None for MT_JSON"
        );
    }

    #[test]
    fn compile_binlog_rb_ops_and_raw_plan_refuse_latin1_only_and_keep_ascii_fast() {
        use super::{compile_binlog_rb_ops, TextRb};
        use crate::wire::mybinlog as bl;

        let latin1_cols = vec![
            bl::ColDef {
                kind: bl::MT_LONGLONG,
                meta: 0,
                nullable: false,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
            bl::ColDef {
                kind: bl::MT_VARCHAR,
                meta: 100,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::Latin1,
            },
        ];
        assert!(
            bl::BinlogRawPlan::new(&latin1_cols, &[0]).is_none(),
            "BinlogRawPlan::new must refuse Latin1 so raw bytes never bypass transcoding"
        );
        let manual_latin1 = bl::BinlogRawPlan {
            cols: latin1_cols,
            skips: vec![bl::ColSkip::Fixed(8), bl::ColSkip::Var1],
            steps_before_pk: vec![],
            steps_after_pk: vec![bl::ColSkip::Var1],
            fixed_before_pk: Some(0),
            fixed_after_pk: None,
            pk_col: 0,
            pk_kind: bl::PkIntKind::I64,
            nullbm_len: 1,
            tail_null_mask: 0x03,
        };
        let trt = [(TextRb::I64, false), (TextRb::String, true)];
        assert!(
            compile_binlog_rb_ops(&manual_latin1, &trt).is_none(),
            "compile_binlog_rb_ops must return None for Latin1"
        );

        // `CHAR(36) CHARACTER SET ascii` and `VARCHAR ... ascii` stay on the fast path.
        for ascii_col in [
            bl::ColDef {
                kind: bl::MT_STRING,
                meta: ((bl::MT_STRING as u16) << 8) | 36,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::Ascii,
            },
            bl::ColDef {
                kind: bl::MT_VARCHAR,
                meta: 100,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::Ascii,
            },
        ] {
            let cols = vec![
                bl::ColDef {
                    kind: bl::MT_LONGLONG,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: bl::ColCharset::RawBytes,
                },
                ascii_col,
            ];
            let plan = bl::BinlogRawPlan::new(&cols, &[0])
                .expect("BinlogRawPlan::new must keep Ascii on the fast path");
            assert!(
                compile_binlog_rb_ops(&plan, &trt).is_some(),
                "compile_binlog_rb_ops must keep Ascii on the fast path"
            );
        }
    }
}
