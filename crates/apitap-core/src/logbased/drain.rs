//! One batch drain: consume the CopyBoth stream from the start watermark to
//! the stop-line, collapsing per table — transactions land atomically (a
//! tx's events buffer until its Commit; a drain can therefore stop ONLY at
//! commit boundaries, and `end_lsn` is always a `Commit.end_lsn`).
//!
//! The window it returns is a [`DrainOutcome`]: one sealed body per table,
//! each with the column layout its rows are in, and the window's identity —
//! `start` (the watermark it was drained FROM, the one position a re-drain
//! reproduces, and so the changelog's stamp) and `end` (the last complete
//! commit, the only valid next watermark).

use crate::error::{Error, Result};
use crate::logbased::changelog::Changes;
use crate::logbased::collapse::Collapser;
use crate::logbased::replay::WindowId;
use crate::logbased::window::{Bodies, DrainOutcome, Layout};
use crate::wire::pgoutput::{self, PgoMessage, Tuple};
use crate::wire::walsender::{WalEvent, Walsender};
use std::collections::HashMap;
use std::sync::Arc;

/// Marks the drain error a binary session raises on a historic Relation it
/// cannot render (D15); `run.rs` matches it to drain again on text.
pub(crate) const BINARY_HISTORIC: &str =
    "binary pgoutput cannot render a column type this stream still carries";

/// How long a replication stream may say nothing before the drain treats it
/// as a dead connection (system review 2026-10-07, G0.5). The client asks
/// for a keepalive every half budget, so two minutes with no answer is
/// unambiguous whatever the server's `wal_sender_timeout` (N10). `APITAP_REPLICATION_SILENCE_SECS` may lower it
/// (tests) but not disable it: zero or junk falls back to the default.
const REPLICATION_SILENCE: std::time::Duration = std::time::Duration::from_secs(120);

pub(crate) fn silence_budget() -> std::time::Duration {
    std::env::var("APITAP_REPLICATION_SILENCE_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map(std::time::Duration::from_secs)
        .filter(|d| !d.is_zero())
        .unwrap_or(REPLICATION_SILENCE)
}

/// The most one transaction may buffer before the drain refuses: the v1
/// protocol ships a transaction whole after its commit, so a giant write (an
/// UPDATE over a whole table) cannot be landed in parts — past this cap the
/// honest end is a refusal that names the cause, not an OOM (system review
/// 2026-10-07, G0.1). `APITAP_TX_BUF_BYTES` sets it. With no memory limit
/// this is the default; under one the default is the drain's own budget
/// ([`tx_budget`]).
const TX_BUF_LIMIT: usize = 256 << 20;

/// The cgroup/`APITAP_MEM_BUDGET` limit, read once: the drain asks per
/// window and the binlog reader per event, and the walk reads /proc.
fn cage() -> Option<u64> {
    static CAGE: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *CAGE.get_or_init(crate::pipeline::mem_limit_bytes)
}

/// `APITAP_TX_BUF_BYTES` as set (zero and junk: unset).
fn env_tx() -> Option<usize> {
    std::env::var("APITAP_TX_BUF_BYTES")
        .ok()
        .and_then(|v| crate::logbased::run::parse_size(&v))
        .and_then(|n| usize::try_from(n).ok())
        .filter(|n| *n > 0)
}

/// `APITAP_TX_BUF_BYTES` as set (zero and junk: unset).
pub(crate) fn env_tx_override() -> Option<usize> {
    env_tx()
}

/// Current anonymous resident bytes (`RssAnon`) on Linux, or `None` elsewhere.
pub(crate) fn anon_now_bytes() -> Option<u64> {
    anon_now()
}

/// The static cap, for the binlog reader's one-event bound: the knob, else
/// 7/8 of the cage (an event that size cannot be held with anything else),
/// else [`TX_BUF_LIMIT`].
pub(crate) fn tx_buf_limit() -> usize {
    env_tx().unwrap_or_else(|| cage().map_or(TX_BUF_LIMIT, |c| usize::try_from(c / 8 * 7).unwrap_or(usize::MAX).min(TX_BUF_LIMIT)))
}

/// This process's anonymous resident bytes (`RssAnon`), the memory a drain
/// starts from: the interpreter, the runtime, a view's loaded state. `None`
/// off Linux.
fn anon_now() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let l = s.lines().find(|l| l.starts_with("RssAnon:"))?;
    let kb: u64 = l.split_whitespace().nth(1)?.parse().ok()?;
    Some(kb << 10)
}

/// What a drain's buffered-transaction cap is and where it came from: the
/// refusal states it so a user can reproduce or raise it (round P, L14b).
#[derive(Clone, Copy, Debug)]
pub(crate) struct TxBudget {
    pub(crate) limit: usize,
    /// `Some((cage, held at the drain's start, planned beside the buffer))`
    /// when the cap is derived; `None` when `APITAP_TX_BUF_BYTES` set it or
    /// there is no memory limit.
    derived: Option<(u64, u64, u64)>,
    from_env: bool,
}

impl TxBudget {
    fn how(&self) -> String {
        match (self.derived, self.from_env) {
            (_, true) => format!("APITAP_TX_BUF_BYTES = {} MiB", self.limit >> 20),
            (Some((cage, held, planned)), false) => format!(
                "cap {} MiB = 7/8 of (memory limit {} MiB - {} MiB this process held when the drain began - {} MiB \
                 planned beside the transaction)",
                self.limit >> 20,
                cage >> 20,
                held >> 20,
                planned >> 20
            ),
            (None, false) => format!("cap {} MiB, the default with no memory limit", self.limit >> 20),
        }
    }
}

/// The buffered-transaction cap for one drain (round P, L14b): a changelog
/// lane refuses past it, the other lanes spill to disk past it (A2).
///
/// The cap is the drain's share of the cage, not the cage: 7/8 (allocator
/// slack) of the memory limit, minus the anonymous memory this process
/// already holds when the drain begins (measured), minus `planned` — what
/// the caller keeps beside the transaction (the window's other
/// transactions, an apply that overlaps the drain, the reader). The charge
/// it is compared with is resident bytes at the commit's peak ([`op_charge`]).
/// Through p11 the default was 256 MiB counted against a 256 MiB cage, so the
/// named refusal raced the OOM killer and lost (QA case M: exit 137).
///
/// `APITAP_TX_BUF_BYTES` still wins, but a value above the memory limit
/// cannot be honoured and is refused by name before anything is read.
///
/// `charged`: bytes the session already charges for buffered streamed
/// transactions that outlived an earlier window — they are in the measured
/// resident set, and counted again by the cap, so they are given back.
pub(crate) fn tx_budget(planned: usize, charged: usize) -> Result<TxBudget> {
    let cage = cage();
    if let Some(n) = check_tx_env()? {
        return Ok(TxBudget { limit: n, derived: None, from_env: true });
    }
    let Some(c) = cage else {
        return Ok(TxBudget { limit: TX_BUF_LIMIT, derived: None, from_env: false });
    };
    let held = anon_now().unwrap_or(0).saturating_sub(charged as u64);
    let room = c.saturating_sub(held).saturating_sub(planned as u64);
    let limit = usize::try_from(room / 8 * 7).unwrap_or(usize::MAX).max(1 << 20);
    Ok(TxBudget { limit, derived: Some((c, held, planned as u64)), from_env: false })
}

/// `APITAP_TX_BUF_BYTES` as set, refused by name when it is above this
/// process's memory limit: a transaction that large would be OOM-killed
/// before the cap could refuse it. Every log_based entry asks this when it
/// starts (round P, p13: a bootstrap run never reached a drain, so a 1G cap
/// in a 256 MiB cage passed silently and only the first drain refused it).
pub(crate) fn check_tx_env() -> Result<Option<usize>> {
    let Some(n) = env_tx() else { return Ok(None) };
    if let Some(c) = cage().filter(|c| n as u64 > *c) {
        return Err(Error::Transfer(format!(
            "log_based: APITAP_TX_BUF_BYTES = {} MiB is above this process's memory limit ({} MiB): a \
             transaction that large would be OOM-killed before the cap could refuse it. Set it below the \
             limit (bytes, or a K/M/G suffix), or give the process more memory",
            n >> 20,
            c >> 20
        )));
    }
    Ok(Some(n))
}

/// The streamed-transaction cap is the sum over every open stream (the
/// honest memory bound), so its refusal says so: it named one table and "one
/// transaction" for the combined size of several (P2).
fn streams_too_big(open: usize, bytes: usize, b: &TxBudget) -> Error {
    Error::Transfer(format!(
        "log_based: {open} streamed transaction(s) in flight on the source hold {} MiB of \
         changes together ({}) — each stays buffered until it \
         commits, and continuing would OOM. Commit or split the long transactions on the \
         source, or raise APITAP_TX_BUF_BYTES (bytes, or a K/M/G suffix) if this process \
         really has that much memory. The watermark is untouched: the next run re-reads them. \
         (A changelog=True lane cannot spill a transaction to disk yet; replica lanes do.)",
        bytes >> 20,
        b.how()
    ))
}

pub(crate) fn tx_too_big(table: &str, bytes: usize, b: &TxBudget) -> Error {
    Error::Transfer(format!(
        "log_based: one transaction's changes for {table} would hold {} MiB \
         ({}) — the source ships a transaction whole, so it \
         cannot land in parts, and continuing would OOM. Split the write on the \
         source, or raise APITAP_TX_BUF_BYTES (bytes, or a K/M/G suffix) if this \
         process really has that much memory. The watermark is untouched: the next run re-reads the transaction. \
         (A changelog=True lane cannot spill a transaction to disk yet; replica lanes do.)",
        bytes >> 20,
        b.how()
    ))
}

struct RelState {
    table: Arc<str>,
    tracked: bool,
}

/// Per-STREAM decode state that outlives one window: pgoutput announces a
/// Relation ONCE per walsender session, so a windowed drain (budget loop)
/// must carry the registry from window to window or the second window sees
/// "row event for unknown relation".
#[derive(Default)]
pub(crate) struct DrainSession {
    /// Dense relation slots (L4, design §4.2): pgoutput names a relation by
    /// oid on every row event, and the old registry answered with an
    /// `Arc<str>` clone per event plus a SipHash lookup — and flush looked
    /// the same table up by name again. Every row event now resolves
    /// `oid → u16` once (behind a last-rel cache) and every per-table
    /// structure is one `Vec` index away.
    rels: HashMap<u32, u16>,
    /// Table name → slot: a dropped-and-recreated table announces a NEW oid
    /// under the SAME name and reuses the slot its window state lives in.
    slot_by_name: HashMap<Arc<str>, u16>,
    /// Per-table state, indexed by slot; only grows when a new table
    /// appears.
    slots: Vec<RelState>,
    /// The last (oid, slot) resolved: the hot stream is one table, and this
    /// turns the per-row map lookup into one compare.
    last_rel: Option<(u32, u16)>,
    /// Column type OIDs by rel_id (every Relation seen, tracked or not) —
    /// the schema `pgoutput::decode` needs to render `binary 'true'` tuples
    /// back to text. Unused (empty lookups) on text-mode streams.
    rel_oids: pgoutput::RelOids,
    /// Column layout by "schema.table", from the latest Relation — later
    /// windows build their bodies from this (no Relation message re-arrives
    /// for them), and every body carries the one it was built with.
    layouts: HashMap<String, Arc<Layout>>,
    /// A committed transaction the previous window did not take, and its
    /// commit's end: a Relation inside it changed the layout of a table the
    /// window already held a body for, and one window never spans a layout
    /// change. It opens the next window, whose bodies start from the new one.
    carry: Option<(TxOps, u64)>,
    /// proto v2 streamed transactions in flight, by xid: the server ships a
    /// big transaction WHILE decoding it; its ops buffer here until Stream
    /// Commit makes them real (Abort drops them). May span windows — a
    /// budget break can only land between blocks, never inside one.
    /// Ops buffered per TOP-LEVEL xid, each tagged with the xid of the
    /// (sub)transaction that produced it — pgoutput prefixes every streamed
    /// change with that, and it is the only way to undo a savepoint rollback
    /// instead of refusing it.
    streams: HashMap<u32, Vec<(u16, StreamOp, u32)>>,
    /// Bytes held by `streams`. It lives on the SESSION and not in `drain`'s
    /// locals because the buffers do: a streamed transaction survives a
    /// window boundary, and a per-call counter forgets it the moment the next
    /// drain starts. The memory it holds does not go anywhere, so the budget
    /// that is supposed to bound this process's RSS has to keep counting it.
    stream_bytes: usize,
    /// The same buffers in resident bytes at their commit's peak
    /// ([`op_charge`]): what the transaction cap compares (round P, L14b).
    /// `stream_bytes` stays the window budget's measure.
    stream_charge: usize,
    /// Streamed transactions past `APITAP_TX_BUF_BYTES`, their ops so far on
    /// local disk by xid (A2); `streams` keeps only what arrived since the
    /// last spill. Before 0.66 the drain refused here.
    stream_spill: HashMap<u32, crate::logbased::spill::SpillFile>,
    /// Subtransactions of a spilled stream rolled back after their rows went
    /// to disk: the replay skips them.
    stream_aborted: HashMap<u32, std::collections::HashSet<u32>>,
    /// A committed spilled transaction, replayed in window-sized chunks by the
    /// next drains before the stream is read again.
    replay: Option<Replay>,
    /// Each tracked table's source oid when the run began, and its
    /// destination, by "schema.table" (N7). A Relation under a tracked name
    /// with any other oid is a table dropped and recreated inside the WAL
    /// this session drains — before the run began (the WAL still holds the
    /// old table's changes) or during a follow session — and is refused.
    /// Empty in tests: no expectation, no check.
    expected: HashMap<String, (u32, String)>,
    /// The same, by oid (R13): pgoutput publishes by oid, so a tracked table
    /// renamed away keeps streaming under its new name — read by name, its
    /// changes went to an untracked slot and were dropped while the slot
    /// was confirmed past them.
    expected_oid: HashMap<u32, String>,
    /// Incremental views: changelog bodies also keep each update's old image
    /// (`Changes::olds`).
    pub(crate) keep_old: bool,
    /// The caller applies a window only after `drain` returns it (a Postgres
    /// view): no applying window beside the buffer, so the transaction cap
    /// plans one window, not two (round P, p13).
    pub(crate) apply_after: bool,
    /// B339 / B342: changelog destination kind (BigQuery / ClickHouse) so
    /// in-stream recreate and rename refusals emit the history-safe recovery
    /// message.
    pub(crate) changelog_dest: crate::logbased::run::ChangelogDest,
}

impl DrainSession {
    pub(crate) fn expecting(expected: HashMap<String, (u32, String)>) -> Self {
        let expected_oid = expected
            .iter()
            .map(|(name, (oid, _))| (*oid, name.clone()))
            .collect();
        Self {
            expected,
            expected_oid,
            ..Self::default()
        }
    }

    /// Map a relation oid to its slot. A dropped-and-recreated table keeps
    /// its slot under a new oid; the old oid's entries were never removed, so
    /// DROP/CREATE churn grew both maps for the whole follow session (P2).
    fn register_rel(&mut self, rel_id: u32, slot: u16) {
        let stale: Vec<u32> = self
            .rels
            .iter()
            .filter(|&(&o, &s)| s == slot && o != rel_id)
            .map(|(&o, _)| o)
            .collect();
        for o in stale {
            self.rels.remove(&o);
            self.rel_oids.remove(&o);
        }
        self.rels.insert(rel_id, slot);
    }

    /// Dense slot (L4, §4.2) for a table name. A recreated table announces a
    /// new oid under the same name and must land in the slot its window
    /// state (collapsers, changelogs) already lives in.
    fn rel_slot(&mut self, table: &str, tracked: bool) -> Result<u16> {
        let slot = match self.slot_by_name.get(table) {
            Some(&s) => s,
            None => {
                let s = u16::try_from(self.slots.len()).map_err(|_| {
                    Error::Transfer(
                        "log_based: more than 65535 distinct tables in one session".into(),
                    )
                })?;
                self.slot_by_name.insert(Arc::from(table), s);
                self.slots.push(RelState {
                    table: Arc::from(table),
                    tracked,
                });
                s
            }
        };
        // A re-announce may flip `tracked` (the layout followed a column
        // change); the slot itself never changes.
        self.slots[usize::from(slot)].tracked = tracked;
        Ok(slot)
    }
}

/// Error when a tracked source table streams under a different `schema.name`
/// (renamed or moved schema while changes were pending).
/// BigQuery and ClickHouse changelog destinations get a history-safe message
/// instead of instructing `_apitap_state` deletion.
fn renamed_table_error(
    was: &str,
    table: &str,
    dest: &str,
    changelog_dest: crate::logbased::run::ChangelogDest,
) -> Error {
    if let Some((engine, new_target)) = changelog_dest.target_labels() {
        let history_loc = if dest.is_empty() { engine } else { dest };
        return Error::Transfer(format!(
            "log_based: the tracked table {was} streams under the name \
             {table} — it was renamed (or moved to another schema) \
             while its changes were pending, and they cannot be told \
             apart from another table's. Your existing changelog history \
             in {history_loc} is safe and untouched. Do not run Resync or \
             re-bootstrap, because re-bootstrapping replaces the existing \
             change history. Create a new pipeline pointing to {new_target} \
             to continue tracking {table}; other tables in this pipeline \
             can resume once {was} is removed via Edit."
        ));
    }
    Error::Transfer(format!(
        "log_based: the tracked table {was} streams under the name \
         {table} — it was renamed (or moved to another schema) \
         while its changes were pending, and they cannot be told \
         apart from another table's. Re-bootstrap {dest}: clear its \
         _apitap_state row and run again"
    ))
}

/// A committed transaction whose ops went to disk (A2), replayed in chunks:
/// the file front to back, then the ops that were still in memory, skipping
/// rolled-back subtransactions. Each drain takes one window-sized chunk, so a
/// transaction of any size is applied with the window budget's memory.
pub(crate) struct Replay {
    file: Option<crate::logbased::spill::SpillReader>,
    tail: std::vec::IntoIter<(u16, StreamOp, u32)>,
    aborted: std::collections::HashSet<u32>,
    commit: u64,
    /// Chunks already handed out.
    k: u64,
}

impl Replay {
    fn new(
        file: Option<crate::logbased::spill::SpillReader>,
        tail: Vec<(u16, StreamOp, u32)>,
        aborted: std::collections::HashSet<u32>,
        commit: u64,
    ) -> Self {
        Self {
            file,
            tail: tail.into_iter(),
            aborted,
            commit,
            k: 0,
        }
    }

    fn next_op(&mut self) -> Result<Option<(u16, StreamOp)>> {
        loop {
            let next = match self.file.as_mut() {
                Some(f) => match f.next_op()? {
                    Some(op) => Some(op),
                    None => {
                        self.file = None;
                        self.tail.next()
                    }
                },
                None => self.tail.next(),
            };
            match next {
                None => return Ok(None),
                Some((_, _, sub)) if self.aborted.contains(&sub) => continue,
                Some((t, op, _)) => return Ok(Some((t, op))),
            }
        }
    }
}

/// A streamed op lands in its stream's buffer; past `limit` every open
/// stream's buffer moves to its spill file (A2). changelog=True still refuses:
/// its replay rule cannot yet tell a transaction's chunks from re-drains of
/// one window.
fn stream_push(
    sess: &mut DrainSession,
    x: u32,
    op: (u16, StreamOp, u32),
    n: usize,
    b: &TxBudget,
    changelog: bool,
) -> Result<()> {
    let c = op_charge(&op.1, lane(sess, op.0, changelog));
    sess.stream_charge += c;
    sess.stream_bytes += n;
    open_stream(sess, x)?.push(op);
    if sess.stream_charge <= b.limit {
        return Ok(());
    }
    if changelog {
        return Err(streams_too_big(sess.streams.len(), sess.stream_charge, b));
    }
    for (xid, ops) in sess.streams.iter_mut() {
        if ops.is_empty() {
            continue;
        }
        let f = match sess.stream_spill.entry(*xid) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(e) => {
                e.insert(crate::logbased::spill::SpillFile::create()?)
            }
        };
        for (t, o, sub) in ops.drain(..) {
            f.push(t, &o, sub)?;
        }
    }
    sess.stream_bytes = 0;
    sess.stream_charge = 0;
    Ok(())
}

/// A non-streamed transaction's op lands in `tx_buf`; past the cap the buffer
/// moves to the transaction's spill file (A2). changelog=True still refuses.
/// `acct` is (this transaction's charge in resident bytes, its bytes in the
/// window budget's measure, the window's buffered bytes); `n` and `c` are
/// the op's in those two measures.
#[allow(clippy::too_many_arguments)]
fn tx_push(
    sess: &DrainSession,
    tx_buf: &mut TxOps,
    tx_spill: &mut Option<crate::logbased::spill::SpillFile>,
    acct: (&mut usize, &mut usize, &mut usize),
    op: (u16, StreamOp),
    n: usize,
    b: &TxBudget,
    changelog: bool,
) -> Result<()> {
    *acct.0 += op_charge(&op.1, lane(sess, op.0, changelog));
    *acct.1 += n;
    *acct.2 += n;
    let t = op.0;
    tx_buf.push(op);
    if *acct.0 <= b.limit {
        return Ok(());
    }
    if changelog {
        return Err(tx_too_big(&sess.slots[usize::from(t)].table, *acct.0, b));
    }
    if tx_spill.is_none() {
        *tx_spill = Some(crate::logbased::spill::SpillFile::create()?);
    }
    let f = tx_spill.as_mut().expect("spill just ensured");
    for (t, o) in tx_buf.drain(..) {
        f.push(t, &o, 0)?;
    }
    *acct.2 = acct.2.saturating_sub(*acct.1);
    *acct.1 = 0;
    *acct.0 = 0;
    Ok(())
}

/// Truthful residency: a buffered row pins its WHOLE frame plus the range
/// vec. (Old accounting summed cell lengths, which under-counted exactly when
/// Bytes cells began pinning frames.) At module scope so the session's
/// streamed-transaction accounting measures the same thing the window's does.
fn cells_bytes(row: &Tuple) -> usize {
    row.frame.len() + row.meta_bytes()
}

/// A malloc chunk's header and rounding, charged once per allocation.
const ALLOC: usize = 16;

/// Resident bytes a buffered tuple adds: its cells' allocation, and its
/// frame unless an earlier tuple of the same message already pins it.
pub(crate) fn tuple_resident(t: &Tuple, frame_seen: Option<&Tuple>) -> usize {
    let cells = t.cells_charge_bytes();
    let shared = frame_seen.is_some_and(|o| o.frame.as_ptr() == t.frame.as_ptr() && o.frame.len() == t.frame.len());
    cells + if shared { 0 } else { t.frame.len() + ALLOC }
}

/// What a lane builds from a buffered transaction at its commit, for
/// [`row_charge`]: a changelog body (`changelog`, with each update's old
/// image when `keep_old`: an incremental view), else the replica lane's
/// collapse, whose map is keyed by the table's key columns (`key`, their
/// positions; `None` when the layout is not known yet).
#[derive(Clone, Copy)]
pub(crate) struct Lane<'a> {
    pub(crate) changelog: bool,
    pub(crate) keep_old: bool,
    pub(crate) key: Option<&'a [usize]>,
}

/// The table's key positions for the replica lane's charge (the changelog
/// lanes do not key a map, so they skip the lookup).
fn lane(sess: &DrainSession, t: u16, changelog: bool) -> Lane<'_> {
    lane_of(&sess.slots, &sess.layouts, sess.keep_old, t, changelog)
}

/// [`lane`] from the session's fields, for a caller holding another field
/// mutably.
fn lane_of<'a>(slots: &'a [RelState], layouts: &'a HashMap<String, Arc<Layout>>, keep_old: bool, t: u16, changelog: bool) -> Lane<'a> {
    let key = if changelog { None } else { slots.get(usize::from(t)).and_then(|s| layouts.get(&*s.table)).map(|l| l.key_idx()) };
    Lane { changelog, keep_old, key }
}

/// What one op holds at its transaction's commit, in resident bytes (round
/// P, L14b; tuned p13 against the cgroup's anon in the 256 MiB cage): the
/// buffer's entry, the tuples' cells and frames (a frame once per message:
/// pgoutput's old and new images are ranges of one frame), and what the
/// commit builds while the buffer is still allocated ([`row_charge`]).
pub(crate) fn op_charge(op: &StreamOp, lane: Lane<'_>) -> usize {
    let entry = std::mem::size_of::<(u16, StreamOp, u32)>();
    match op {
        StreamOp::Insert(t) | StreamOp::Delete(t) => row_charge(entry, None, Some(t), false, lane),
        StreamOp::Update(old, new, _) => row_charge(entry, old.as_ref(), Some(new), true, lane),
        StreamOp::Truncate => row_charge(entry, None, None, false, lane),
    }
}

/// A replica lane's map key for a row: one integer column is held inline
/// (`K::I64`), any other key is its columns' bytes, a `Vec` a column.
fn key_heap(t: &Tuple, key: &[usize]) -> usize {
    use pgoutput::Cellv;
    if let [i] = key {
        if t.fast_pk_i64().is_some() {
            return 0;
        }
        if let Some(Cellv::Text(v)) = t.get(*i) {
            if v.len() <= 30 || crate::logbased::collapse::parse_i64_key(v).is_some() {
                return 0;
            }
        }
    }
    let cells: usize = key
        .iter()
        .map(|&i| match t.get(i) {
            Some(Cellv::Text(v)) => v.len() + ALLOC,
            _ => ALLOC,
        })
        .sum();
    cells + key.len() * std::mem::size_of::<Vec<u8>>() + ALLOC
}

/// [`op_charge`] for any lane's buffer: `entry` is the buffer's element
/// size for the op, `row` the new image (an insert's or a delete's only
/// one), `old` an update's old image.
///
/// Measured (p12, case M at 250 MiB, the view lane): ~0.93 KB a row
/// buffered and ~1.45 KB at the commit's peak against a charge of ~1.8 KB;
/// the pg→ClickHouse changelog lane 470 B a row at the peak against ~770;
/// the replica lane ~600 B a row at the peak against ~480 (its collapse was
/// not charged: a transaction just under the cap peaked at 240 MiB anon).
/// So: a `Vec` element at 1.5 entries (it doubles, and its peak is the copy;
/// 2 was the worst instant of every element at once), two changelog events
/// only for an update that carries an old image (a key that can move; one
/// otherwise), no copy of the old image's cells (p12 moves it into the
/// body), and the replica lane's map entry, its key's bytes and its upsert
/// slot.
pub(crate) fn row_charge(entry: usize, old: Option<&Tuple>, row: Option<&Tuple>, update: bool, lane: Lane<'_>) -> usize {
    row_charge_seen(entry, old, row, update, lane, None)
}

/// Like [`row_charge`], with an optional already-accounted tuple whose shared
/// frame backing this event has already been charged once.
pub(crate) fn row_charge_seen(
    entry: usize,
    old: Option<&Tuple>,
    row: Option<&Tuple>,
    update: bool,
    lane: Lane<'_>,
    frame_seen: Option<&Tuple>,
) -> usize {
    let slot = entry * 3 / 2;
    let o = old.map_or(0, |o| tuple_resident(o, frame_seen));
    let n = row.map_or(0, |r| tuple_resident(r, old.or(frame_seen)));
    // An update with an old image may move its key: a D and a U.
    let moves = update && old.is_some();
    let body = if lane.changelog {
        let events = if moves { 2 } else { 1 };
        let ev = 2 * events * std::mem::size_of::<crate::logbased::changelog::Change>();
        // A view keeps an old-image slot an event (the image itself is moved
        // into the body, not copied).
        let olds = if lane.keep_old { 2 * events * std::mem::size_of::<Option<Tuple>>() } else { 0 };
        // A key move's marker (`Change::moved_from`): a boxed empty key, or
        // the old key's bytes when the row has unchanged-TOAST cells (mask
        // resolution reads them there): at most the old frame, a Vec a cell.
        let moved = match (moves, old, row) {
            (true, Some(o), Some(r)) => {
                let masked = r.has_toast();
                2 * ALLOC
                    + std::mem::size_of::<crate::logbased::changelog::CKey>()
                    + if masked { o.frame.len() + o.len() * (std::mem::size_of::<Vec<u8>>() + ALLOC) } else { 0 }
            }
            _ => 0,
        };
        ev + olds + moved
    } else if row.is_some() {
        // The collapse: a map entry a key (a hashbrown slot and its control
        // byte, at twice for growth and load), the key's bytes, and the
        // upsert's slot. A moving update also keys its old identity.
        let map = 2 * (std::mem::size_of::<(crate::logbased::collapse::K, u64)>() + 1);
        let keys = |t: &Tuple| map + lane.key.map_or(0, |k| key_heap(t, k));
        let up = 2 * std::mem::size_of::<Option<Tuple>>();
        row.map_or(0, keys) + up + if moves { old.map_or(0, keys) } else { 0 }
    } else {
        0
    };
    slot + o + n + body
}

/// Bytes a buffered streamed op holds — the same measure `cells_bytes` takes
/// of a tuple, so the budget adds like with like.
fn op_bytes(op: &StreamOp) -> usize {
    match op {
        StreamOp::Insert(t) | StreamOp::Delete(t) => cells_bytes(t),
        StreamOp::Update(old, new, _) => cells_bytes(new) + old.as_ref().map_or(0, cells_bytes),
        StreamOp::Truncate => 0,
    }
}

/// One transaction's row ops, in WAL order, each with its relation slot
/// (L4, §4.2 — the slot is the table identity now, not an `Arc<str>`).
type TxOps = Vec<(u16, StreamOp)>;

/// Buffered op of a streamed (not-yet-committed) transaction.
pub(crate) enum StreamOp {
    Insert(Tuple),
    /// Old image (if any), new image, and whether the old image is FULL
    /// (`O`, REPLICA IDENTITY FULL) rather than the key alone (`K`).
    Update(Option<Tuple>, Tuple, bool),
    Delete(Tuple),
    Truncate,
}

/// `key_cols`: replica-identity/PK column NAMES per "schema.table" — chosen
/// by the caller from the destination plan (works for REPLICA IDENTITY FULL
/// tables too, where the WAL flags every column as key).
///
/// `max_buf_bytes` bounds the window's buffered row data so CDC fits small
/// containers: past the budget the drain stops at the NEXT COMMIT BOUNDARY
/// with `hit_budget` set (a single transaction larger than the budget still
/// buffers whole — Postgres only ships a v1-protocol transaction after its
/// commit, so sub-transaction spilling buys nothing upstream — but never past
/// the hard cap `APITAP_TX_BUF_BYTES`, where the drain refuses instead of
/// OOMing; system review G0.1).
///
/// It also stops, `hit_budget` set, before a transaction whose Relation
/// changed the layout of a table the window already holds: that transaction
/// opens the next window, so no window spans a layout change. A transaction
/// that changes a table's columns between two of its OWN row changes cannot be
/// split that way, and its window fails `TableWindow::seal`, loudly.
pub(crate) async fn drain(
    ws: &mut Walsender,
    sess: &mut DrainSession,
    start_lsn: u64,
    stop_line: u64,
    key_cols: &HashMap<String, Vec<String>>,
    max_secs: u64,
    max_buf_bytes: usize,
    applied: &tokio::sync::watch::Receiver<u64>,
    changelog: bool,
    follow: Option<(&sqlx::PgPool, usize, std::time::Instant)>,
    keep_binary: bool,
) -> Result<DrainOutcome> {
    let mut stop_line = stop_line;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(max_secs);
    // Dense per-slot window state (L4, §4.2): indexed by relation slot, so
    // the flush costs no per-op hash and no table-name clone.
    let mut collapsers: Vec<Option<Collapser>> = Vec::new();
    let mut changelogs: Vec<Option<Changes>> = Vec::new();
    // Current transaction's buffered row ops — flushed at Commit, discarded
    // if the drain aborts mid-transaction. `tx_bytes` is the current
    // transaction's own charge against the hard cap (system review G0.1).
    let mut tx_buf: TxOps = Vec::new();
    // The current transaction's ops past `tx_limit`, on disk (A2): replayed
    // in window-sized chunks after its commit instead of refused.
    let mut tx_spill: Option<crate::logbased::spill::SpillFile> = None;
    // This transaction's charge (resident bytes at its commit) and its bytes
    // in the window budget's measure.
    let mut tx_bytes = 0usize;
    let mut tx_win = 0usize;
    // The cap (round P, L14b): the drain's share of the cage. Beside the
    // transaction the drain keeps the window's other transactions (up to the
    // window budget) and, on the lanes whose apply overlaps the drain, one
    // more window being applied; plus the reader's refill and the apply's
    // chunk (4 MiB). A lane that applies after its drain returns
    // (`apply_after`: a Postgres view) plans the one window (p13).
    let windows = if sess.apply_after { 1 } else { 2 };
    let tx_limit = tx_budget(windows * max_buf_bytes + (4 << 20), sess.stream_charge)?;
    let mut end_lsn = start_lsn;
    // Approximate bytes buffered across tx_buf + collapsers. Collapse dedup
    // (last-write-wins) makes true memory smaller — the count is conservative.
    let mut buf_bytes = 0usize;
    let mut hit_budget = false;
    let dbg_stream = std::env::var("APITAP_DEBUG").is_ok();
    // APITAP_DEBUG phase timers: where the drain's wall actually goes
    // (recv/decode/flush/seal). `Instant::now()` per phase per event is ~60ns
    // and this path is debug-only.
    let mut t_recv = std::time::Duration::ZERO;
    let mut t_dec = std::time::Duration::ZERO;
    let mut t_flush = std::time::Duration::ZERO;

    // Raw tracked row-change messages decoded this window (APITAP_DEBUG):
    // compared against the collapsed event count to localise the ~14.5 %
    // accounting gap between witness, decode and collapse (design §14.6).
    let mut decoded = 0u64;
    let mut in_stream: Option<u32> = None;
    // A Relation in the transaction being read changed the layout of a table
    // this window already holds a body for: the transaction goes to the next
    // window at its commit (see `DrainSession::carry`).
    let mut relayout = false;

    // The transaction the previous window stopped short of opens this one,
    // under the layout its Relation announced.
    // A spilled transaction committed: hand out its next chunk and read
    // nothing from the stream until the last one is out (A2). The status
    // keeps the walsender session alive while no socket read happens.
    if let Some(mut rp) = sess.replay.take() {
        ws.standby_status(*applied.borrow(), false).await?;
        let mut done = false;
        loop {
            match rp.next_op()? {
                None => {
                    done = true;
                    break;
                }
                Some(op) => {
                    buf_bytes += op_bytes(&op.1);
                    flush_ops(std::iter::once(op), sess, &mut collapsers, &mut changelogs, changelog, rp.commit)?;
                    if buf_bytes >= max_buf_bytes {
                        break;
                    }
                }
            }
        }
        let id = WindowId::chunk(start_lsn, rp.commit, rp.k, done)?;
        if dbg_stream {
            eprintln!(
                "[log_based] spilled transaction: chunk {} {}..{} ver {}{}",
                rp.k,
                id.start(),
                id.end(),
                id.ver(),
                if done { " (last)" } else { "" }
            );
        }
        if !done {
            rp.k += 1;
            sess.replay = Some(rp);
        }
        return seal_outcome(sess, collapsers, changelogs, changelog, id, true, keep_binary);
    }

    let mut carried_to_stop = false;
    if let Some((ops, e)) = sess.carry.take() {
        buf_bytes += ops.iter().map(|(_, o)| op_bytes(o)).sum::<usize>();
        let t_ph = dbg_stream.then(std::time::Instant::now);
        flush_ops(ops, sess, &mut collapsers, &mut changelogs, changelog, e)?;
        if let Some(t) = t_ph {
            t_flush += t.elapsed();
        }
        end_lsn = e;
        carried_to_stop = e >= stop_line;
    }

    let mut last_status = std::time::Instant::now();
    let mut status_probe = 0u32;

    loop {
        if carried_to_stop {
            break;
        }
        if tx_buf.is_empty()
            && in_stream.is_none()
            && (std::time::Instant::now() > deadline || crate::shutdown::requested())
        {
            // Wall-clock stop, or a SIGTERM. Both leave the drain at the same
            // place: whatever transaction is mid-flight is discarded, and
            // `end_lsn` still points at the last COMPLETE commit — so the
            // window that gets applied is a whole one, and the watermark that
            // follows it is true.
            //
            // A scheduler that stops a task (Kubernetes evicting a pod,
            // Airflow clearing a run, systemd on `stop`) sends SIGTERM and
            // then, seconds later, SIGKILL. Ignoring the first one means the
            // second arrives mid-apply: correct, because the watermark is
            // written last and a replay is idempotent, but it throws away
            // every row the window had already collected. Reading it means the
            // run lands what it has and exits with its state consistent, which
            // is the difference between a redeploy costing nothing and costing
            // a window.
            //
            // NOT ^C: SIGINT is left to the interpreter, so Ctrl-C behaves
            // exactly as it always did — see `crate::shutdown`.
            //
            // BETWEEN TRANSACTIONS ONLY (MASTER M-4): a break mid-flight
            // dropped tx_buf while the STREAM kept flowing, and the next
            // window then read the transaction's tail without its BEGIN —
            // committing it and advancing the watermark and slot past the
            // lost head. Mid-flight, the deadline and SIGTERM defer to the
            // commit; the loop top re-checks with tx_buf empty.
            break;
        }
        // The scanner owns the read half and bounds its own refills with the
        // silence budget — one timer per ~1 MiB refill, not per event (L1b).
        // A quiet stream is asked for a keepalive every half budget (N10:
        // the server's own cadence is wal_sender_timeout/2, none at all when
        // it is 0); a server that answers none of them is dead (half-open
        // socket, NAT rebind) and the scanner errors at the last committed
        // watermark (system review 2026-10-07, G0.5).
        let t_ph = dbg_stream.then(std::time::Instant::now);
        let ev = ws.next_event().await?;
        if let Some(t) = t_ph {
            t_recv += t.elapsed();
        }
        match ev {
            None => break,
            Some(WalEvent::Keepalive {
                wal_end,
                reply_requested,
            }) => {
                if reply_requested {
                    // Never confirm progress mid-drain: report the last lsn
                    // the APPLY side committed (under overlap the previous
                    // window may still be in flight — start_lsn would lie).
                    ws.standby_status(*applied.borrow(), false).await?;
                    last_status = std::time::Instant::now();
                }
                // Between stream blocks, not "no stream open": a streamed
                // transaction left open on the source (a batch job, an idle
                // session) kept `streams` non-empty, and the one-shot idled
                // to the window deadline (an hour by default). Postgres
                // re-streams it whole once it commits (P2).
                if wal_end >= stop_line && tx_buf.is_empty() && in_stream.is_none() {
                    // Follow floor (design §14.2): the per-window DELETE cost
                    // is ~constant, so sealing every caught-up delta kept
                    // windows at ~4k changes and follow at 36k/s. Keep THIS
                    // window open, roll the stop line, and fill to the floor
                    // (or the follow deadline) before sealing.
                    if let Some((src, floor, deadline)) = follow {
                        let buffered = buf_bytes + sess.stream_bytes;
                        if buffered < floor && std::time::Instant::now() < deadline {
                            let now = crate::logbased::run::wal_end_now(src).await?;
                            let now = crate::wire::pgoutput::lsn_from_string(&now)?;
                            if now > stop_line {
                                stop_line = now;
                            } else {
                                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                            }
                            continue;
                        }
                    }
                    // Server has shipped everything up to the stop-line and
                    // we're at a boundary: caught up.
                    //
                    // The window's end is that point, not the last commit that
                    // happened to be ours. Everything between them was traffic
                    // for tables we do not track, so "applied up to here" is
                    // true of `wal_end` — and saying so is what lets an idle
                    // published table release WAL. Without it the watermark
                    // never moves, the slot is never told about progress, and
                    // a busy instance fills its disk while every scheduled run
                    // reports success.
                    //
                    // It has to be the WATERMARK that moves, not just the
                    // confirmation. Confirming a point the destination has not
                    // recorded makes the slot's confirmed LSN overtake the
                    // stored watermark, which the next run correctly reads as
                    // tampered state and refuses. Measured: 7 gate legs went
                    // red that way. The end_lsn below travels through the
                    // ordinary window path, so every destination writes it the
                    // same way it writes any other watermark.
                    //
                    // Never past the stop-line, though: a capped pass (members
                    // at different heights, MASTER review M-55) stops at a
                    // member's watermark, and a window ending beyond it would
                    // straddle that member — it could neither skip it nor
                    // apply it without replaying what it already holds.
                    let caught_up_to = wal_end.min(stop_line);
                    if caught_up_to > end_lsn {
                        end_lsn = caught_up_to;
                    }
                    break;
                }
            }
            Some(WalEvent::XLogData { payload, .. }) => {
                // Keep Postgres walsender alive during long-running windows or
                // large streamed transactions (default wal_sender_timeout=60s):
                // probe the clock every 1024 frames (~0% overhead) and send a
                // non-advancing standby_status with the last applied LSN every 10s.
                status_probe = status_probe.wrapping_add(1);
                if status_probe & 0x3FF == 0
                    && last_status.elapsed() >= std::time::Duration::from_secs(10)
                {
                    ws.standby_status(*applied.borrow(), false).await?;
                    last_status = std::time::Instant::now();
                }
                let t_ph = dbg_stream.then(std::time::Instant::now);
                let (msg, change_xid) =
                    pgoutput::decode(&payload, in_stream.is_some(), &sess.rel_oids, keep_binary)?;
                if let Some(t) = t_ph {
                    t_dec += t.elapsed();
                }
                // Inside a stream block every change names its own
                // (sub)transaction; outside one there is nothing to name.
                let sub = change_xid.or(in_stream);
                match msg {
                    PgoMessage::Begin { .. } => {
                        tx_buf.clear();
                        tx_spill = None;
                        tx_bytes = 0;
                        tx_win = 0;
                    }
                    PgoMessage::Commit { end_lsn: e, .. } => {
                        if let Some(f) = tx_spill.take() {
                            // A spilled transaction replays from the next
                            // window on, in chunks; this one ends at the
                            // previous commit.
                            let tail: Vec<_> = tx_buf.drain(..).map(|(t, o)| (t, o, 0)).collect();
                            sess.replay = Some(Replay::new(Some(f.into_reader()?), tail, Default::default(), e));
                            hit_budget = true;
                            break;
                        }
                        if relayout {
                            // The window ends at the previous commit; this one
                            // opens the next, whose bodies take the new layout.
                            sess.carry = Some((std::mem::take(&mut tx_buf), e));
                            hit_budget = true;
                            break;
                        }
                        let t_ph = dbg_stream.then(std::time::Instant::now);
                        flush_ops(
                            tx_buf.drain(..),
                            sess,
                            &mut collapsers,
                            &mut changelogs,
                            changelog,
                            e,
                        )?;
                        if let Some(t) = t_ph {
                            t_flush += t.elapsed();
                        }
                        tx_bytes = 0;
                        tx_win = 0;
                        end_lsn = e;
                        if e >= stop_line {
                            break;
                        }
                        if buf_bytes + sess.stream_bytes >= max_buf_bytes {
                            hit_budget = true;
                            break;
                        }
                    }
                    PgoMessage::StreamStart { xid } => {
                        in_stream = Some(xid);
                        sess.streams.entry(xid).or_default();
                    }
                    PgoMessage::StreamStop => in_stream = None,
                    PgoMessage::StreamCommit { xid, end_lsn: e } => {
                        let ops = sess.streams.remove(&xid).unwrap_or_default();
                        // The ops leave the session's buffer and land in this
                        // window's collapsers, so the charge moves with them.
                        let n: usize = ops.iter().map(|(_, o, _)| op_bytes(o)).sum();
                        let c: usize = ops.iter().map(|(t, o, _)| op_charge(o, lane(sess, *t, changelog))).sum();
                        sess.stream_bytes = sess.stream_bytes.saturating_sub(n);
                        sess.stream_charge = sess.stream_charge.saturating_sub(c);
                        if let Some(f) = sess.stream_spill.remove(&xid) {
                            // Spilled (A2): its head is on disk, `ops` is the
                            // tail still in memory. It replays from the next
                            // window on; this window ends at the last commit.
                            let aborted = sess.stream_aborted.remove(&xid).unwrap_or_default();
                            sess.replay = Some(Replay::new(Some(f.into_reader()?), ops, aborted, e));
                            hit_budget = true;
                            break;
                        }
                        let ops = ops.into_iter().map(|(t, o, _)| (t, o));
                        if relayout {
                            sess.carry = Some((ops.collect(), e));
                            hit_budget = true;
                            break;
                        }
                        buf_bytes += n;
                        let t_ph = dbg_stream.then(std::time::Instant::now);
                        flush_ops(ops, sess, &mut collapsers, &mut changelogs, changelog, e)?;
                        if let Some(t) = t_ph {
                            t_flush += t.elapsed();
                        }
                        end_lsn = e;
                        if e >= stop_line {
                            break;
                        }
                        if buf_bytes + sess.stream_bytes >= max_buf_bytes {
                            hit_budget = true;
                            break;
                        }
                    }
                    PgoMessage::StreamAbort { xid, sub_xid } => {
                        // Stream Abort names the top-level transaction and the
                        // (sub)transaction that aborted. Both cases are now
                        // handled by removing exactly what that xid produced:
                        // when they are equal the whole transaction goes, and
                        // when they differ only the rolled-back subtransaction's
                        // rows do.
                        //
                        // This is possible because every streamed change carries
                        // the xid that produced it and the buffer keeps it. The
                        // first version of this code read only the first xid and
                        // discarded the WHOLE transaction on any savepoint
                        // rollback — silently, watermark and all; the second
                        // refused the window, which was safe but stopped runs for
                        // rollbacks in traffic apitap does not even replicate.
                        // A spilled stream's head is on disk: the whole
                        // transaction's abort deletes it, a subtransaction's
                        // is remembered and skipped when the file replays.
                        if sub_xid == xid {
                            sess.stream_spill.remove(&xid);
                            sess.stream_aborted.remove(&xid);
                        } else if sess.stream_spill.contains_key(&xid) {
                            sess.stream_aborted.entry(xid).or_default().insert(sub_xid);
                        }
                        let (slots, layouts, keep_old) = (&sess.slots, &sess.layouts, sess.keep_old);
                        if let Some(ops) = sess.streams.get_mut(&xid) {
                            let before = ops.len();
                            let freed: usize = ops
                                .iter()
                                .filter(|(_, _, sx)| *sx == sub_xid || sub_xid == xid)
                                .map(|(_, o, _)| op_bytes(o))
                                .sum();
                            let freed_c: usize = ops
                                .iter()
                                .filter(|(_, _, sx)| *sx == sub_xid || sub_xid == xid)
                                .map(|(t, o, _)| op_charge(o, lane_of(slots, layouts, keep_old, *t, changelog)))
                                .sum();
                            if sub_xid == xid {
                                ops.clear();
                            } else {
                                ops.retain(|(_, _, sx)| *sx != sub_xid);
                            }
                            sess.stream_bytes = sess.stream_bytes.saturating_sub(freed);
                            sess.stream_charge = sess.stream_charge.saturating_sub(freed_c);
                            if dbg_stream && before != ops.len() {
                                eprintln!(
                                    "[log_based] stream {xid}: subtransaction {sub_xid} \
                                 rolled back, dropped {} of {before} buffered rows",
                                    before - ops.len()
                                );
                            }
                            if sub_xid == xid {
                                sess.streams.remove(&xid);
                            }
                        }
                    }
                    PgoMessage::Relation(r) => {
                        sess.rel_oids.insert(
                            r.rel_id,
                            Arc::new(r.cols.iter().map(|c| c.type_oid).collect()),
                        );
                        let table = format!("{}.{}", r.namespace, r.name);
                        let layout = Layout::from_relation(&r, key_cols)?;
                        let tracked = layout.is_some();
                        // D15: the binary decision read the CURRENT catalog,
                        // but this Relation is the historic one — a column
                        // altered from enum to text, or dropped, since these
                        // changes were made. Its cells cannot be rendered;
                        // the run restarts the drain on text (run.rs).
                        if tracked && ws.stream_binary() {
                            if let Some(c) = r
                                .cols
                                .iter()
                                .find(|c| !crate::wire::pgbindec::renders(c.type_oid))
                            {
                                return Err(Error::Transfer(format!(
                                    "log_based: {table}: {BINARY_HISTORIC} (column {} has type \
                                     OID {} in the WAL being drained)",
                                    c.name, c.type_oid
                                )));
                            }
                        }
                        if let Some(was) = sess.expected_oid.get(&r.rel_id) {
                            if *was != table {
                                let dest = sess.expected.get(was).map_or("", |(_, d)| d.as_str());
                                return Err(renamed_table_error(
                                    was,
                                    &table,
                                    dest,
                                    sess.changelog_dest,
                                ));
                            }
                        }
                        if let Some((want, dest)) = sess.expected.get(&table) {
                            if tracked && *want != r.rel_id {
                                return Err(crate::logbased::run::recreated_for_dest(
                                    &table,
                                    dest,
                                    r.rel_id,
                                    *want,
                                    sess.changelog_dest,
                                ));
                            }
                        }
                        let slot = sess.rel_slot(&table, tracked)?;
                        if let Some(new) = layout {
                            // pgoutput re-sends a Relation on every relcache
                            // invalidation, and most change nothing (an ANALYZE,
                            // a GRANT): only a different layout replaces the one
                            // the window's bodies were built with, and only then
                            // does a window holding a body of the table end.
                            if sess.layouts.get(&table).map_or(true, |old| **old != new) {
                                let i = usize::from(slot);
                                relayout |= collapsers.get(i).is_some_and(|c| c.is_some())
                                    || changelogs.get(i).is_some_and(|c| c.is_some());
                                sess.layouts.insert(table.clone(), Arc::new(new));
                            }
                        }
                        sess.register_rel(r.rel_id, slot);
                        sess.last_rel = Some((r.rel_id, slot));
                    }
                    PgoMessage::Insert { rel_id, new } => {
                        if let Some(t) = tracked(sess, rel_id)? {
                            decoded += 1;
                            let n = cells_bytes(&new);
                            let op = StreamOp::Insert(new);
                            match in_stream {
                                Some(x) => stream_push(
                                    sess,
                                    x,
                                    (t, op, sub.unwrap_or(x)),
                                    n,
                                    &tx_limit,
                                    changelog,
                                )?,
                                None => {
                                    tx_push(sess, &mut tx_buf, &mut tx_spill, (&mut tx_bytes, &mut tx_win, &mut buf_bytes), (t, op), n, &tx_limit, changelog)?
                                }
                            }
                        }
                    }
                    PgoMessage::Update { rel_id, old, new } => {
                        if let Some(t) = tracked(sess, rel_id)? {
                            decoded += 1;
                            let old_full = old.as_ref().is_some_and(|o| o.full);
                            let old = old.map(|o| o.tuple);
                            let n = cells_bytes(&new) + old.as_ref().map_or(0, cells_bytes);
                            let op = StreamOp::Update(old, new, old_full);
                            match in_stream {
                                Some(x) => stream_push(
                                    sess,
                                    x,
                                    (t, op, sub.unwrap_or(x)),
                                    n,
                                    &tx_limit,
                                    changelog,
                                )?,
                                None => {
                                    tx_push(sess, &mut tx_buf, &mut tx_spill, (&mut tx_bytes, &mut tx_win, &mut buf_bytes), (t, op), n, &tx_limit, changelog)?
                                }
                            }
                        }
                    }
                    PgoMessage::Delete { rel_id, old } => {
                        if let Some(t) = tracked(sess, rel_id)? {
                            decoded += 1;
                            let n = cells_bytes(&old.tuple);
                            let op = StreamOp::Delete(old.tuple);
                            match in_stream {
                                Some(x) => stream_push(
                                    sess,
                                    x,
                                    (t, op, sub.unwrap_or(x)),
                                    n,
                                    &tx_limit,
                                    changelog,
                                )?,
                                None => {
                                    tx_push(sess, &mut tx_buf, &mut tx_spill, (&mut tx_bytes, &mut tx_win, &mut buf_bytes), (t, op), n, &tx_limit, changelog)?
                                }
                            }
                        }
                    }
                    PgoMessage::Truncate { rel_ids, .. } => {
                        for rid in rel_ids {
                            if let Some(t) = tracked(sess, rid)? {
                                let op = StreamOp::Truncate;
                                match in_stream {
                                    Some(x) => {
                                        open_stream(sess, x)?.push((t, op, sub.unwrap_or(x)))
                                    }
                                    None => tx_buf.push((t, op)),
                                }
                            }
                        }
                    }
                    PgoMessage::Origin | PgoMessage::Type => {}
                }
            }
        }
    }

    let t_seal = std::time::Instant::now();
    let outcome = seal_outcome(
        sess,
        collapsers,
        changelogs,
        changelog,
        WindowId::new(start_lsn, end_lsn),
        hit_budget,
        keep_binary,
    )?;
    if dbg_stream {
        eprintln!("[events] decoded={decoded} collapsed={}", outcome.events());
        let t_seal = t_seal.elapsed();
        eprintln!(
            "[drain] recv={:.2}s decode={:.2}s flush={:.2}s seal={:.3}s total={:.2}s",
            t_recv.as_secs_f64(),
            t_dec.as_secs_f64(),
            t_flush.as_secs_f64(),
            t_seal.as_secs_f64(),
            (t_recv + t_dec + t_flush + t_seal).as_secs_f64(),
        );
    }
    Ok(outcome)
}

/// The window's bodies leave by table name (the destinations speak names);
/// the dense slots are the drain's internal form. One String per active table
/// at the seal is nothing next to the per-op hashing the slots removed from
/// the window.
fn seal_outcome(
    sess: &DrainSession,
    mut collapsers: Vec<Option<Collapser>>,
    mut changelogs: Vec<Option<Changes>>,
    changelog: bool,
    id: WindowId,
    hit_budget: bool,
    binary: bool,
) -> Result<DrainOutcome> {
    let collapsers: HashMap<String, Collapser> = sess
        .slots
        .iter()
        .enumerate()
        .filter_map(|(i, st)| {
            collapsers
                .get_mut(i)
                .and_then(Option::take)
                .map(|c| (st.table.to_string(), c))
        })
        .collect();
    let changelogs: HashMap<String, Changes> = sess
        .slots
        .iter()
        .enumerate()
        .filter_map(|(i, st)| {
            changelogs
                .get_mut(i)
                .and_then(Option::take)
                .map(|c| (st.table.to_string(), c))
        })
        .collect();
    Ok(DrainOutcome {
        bodies: Bodies::seal(changelog, collapsers, changelogs)?,
        id,
        hit_budget,
        binary,
        mysql_col_updates: HashMap::new(),
    })
}

/// The layout a table's first op of the window builds its body with.
fn layout_of(layouts: &HashMap<String, Arc<Layout>>, table: &str) -> Result<Arc<Layout>> {
    layouts.get(table).cloned().ok_or_else(|| {
        Error::Transfer(format!(
            "log_based: no column layout for {table} — decoder invariant broken"
        ))
    })
}

/// Land one committed transaction's buffered ops in the per-window
/// collapsers (lazy: the Relation may have arrived in an earlier window —
/// the session's layouts remember). Ops carry dense slots (L4, §4.2), so
/// neither the op's table nor its collapser costs a hash.
fn flush_ops(
    ops: impl IntoIterator<Item = (u16, StreamOp)>,
    sess: &DrainSession,
    collapsers: &mut Vec<Option<Collapser>>,
    changelogs: &mut Vec<Option<Changes>>,
    changelog: bool,
    pos: u64,
) -> Result<()> {
    let it = ops.into_iter();
    let hint = it.size_hint().0;
    for (slot, op) in it {
        let i = usize::from(slot);
        let table = &sess.slots[i].table;
        // changelog=true captures every operation verbatim; the collapser is
        // bypassed entirely (it exists to reduce a window to one image per key,
        // which is the opposite of an audit trail).
        if changelog {
            if changelogs.len() <= i {
                changelogs.resize_with(i + 1, || None);
            }
            if changelogs[i].is_none() {
                let l = layout_of(&sess.layouts, table)?;
                changelogs[i] = Some(if sess.keep_old { Changes::with_old(l) } else { Changes::new(l) });
            }
            let c = changelogs[i].as_mut().expect("changelog just ensured");
            match op {
                StreamOp::Insert(row) => c.insert(row),
                StreamOp::Update(old, row, _) => c.update(old, row),
                StreamOp::Delete(old) => c.delete(old),
                StreamOp::Truncate => c.truncate(),
            }
            continue;
        }
        if collapsers.len() <= i {
            collapsers.resize_with(i + 1, || None);
        }
        if collapsers[i].is_none() {
            let mut c = Collapser::new(layout_of(&sess.layouts, table)?);
            c.reserve_hint(hint);
            collapsers[i] = Some(c);
        }
        let c = collapsers[i].as_mut().expect("collapser just ensured");
        c.at(pos);
        match op {
            StreamOp::Insert(row) => c.insert(row)?,
            StreamOp::Update(old, row, full) => c.update_image(old.as_ref(), full, row)?,
            StreamOp::Delete(old) => c.delete(&old)?,
            StreamOp::Truncate => c.truncate(),
        }
    }
    Ok(())
}

/// Resolve a row event's relation to its dense slot (L4, §4.2). The
/// last-rel cache is a pure win because one table's stream is the hot case;
/// a miss costs one u32 hash. The oid must be known either way, or the
/// stream is desynced — an untracked table still resolves and reports
/// `None`.
fn tracked(sess: &mut DrainSession, rel_id: u32) -> Result<Option<u16>> {
    let slot = match sess.last_rel {
        Some((oid, slot)) if oid == rel_id => slot,
        _ => {
            let slot = *sess.rels.get(&rel_id).ok_or_else(|| {
                Error::Transfer(format!(
                    "log_based: row event for unknown relation {rel_id} — pgoutput \
                     must send Relation first; protocol desync?"
                ))
            })?;
            sess.last_rel = Some((rel_id, slot));
            slot
        }
    };
    Ok(sess.slots[usize::from(slot)].tracked.then_some(slot))
}

/// The open stream block a row change belongs to. StreamCommit and a whole
/// StreamAbort remove the entry but leave the block marker: a change after
/// one inside the same block (a protocol deviation) hit `expect` and killed
/// the process instead of failing the window (P2, T11).
fn open_stream(sess: &mut DrainSession, x: u32) -> Result<&mut Vec<(u16, StreamOp, u32)>> {
    sess.streams.get_mut(&x).ok_or_else(|| {
        Error::Transfer(format!(
            "log_based: row change for stream {x} after its commit or abort — pgoutput protocol desync"
        ))
    })
}

#[cfg(test)]
mod tests {
    /// P2/T11: a change for a stream that is not open is an error.
    #[test]
    fn a_change_for_a_closed_stream_is_an_error() {
        let mut s = DrainSession::default();
        let e = open_stream(&mut s, 7)
            .err()
            .expect("no stream 7 is open")
            .to_string();
        assert!(e.contains("desync"), "{e}");
        s.streams.insert(7, Vec::new());
        assert!(open_stream(&mut s, 7).is_ok());
    }

    use super::*;
    use crate::wire::pgoutput::Cell;

    /// L4 (§4.2): relations resolve to dense slots — a repeat resolution
    /// rides the last-rel cache, an unknown oid is a protocol error, an
    /// untracked table reports None, and a recreated table (new oid, same
    /// name) reuses its slot so name-scoped window state keeps working.
    #[test]
    fn relation_slots_are_dense_cached_and_name_stable() {
        let mut sess = DrainSession::default();
        assert_eq!(sess.rel_slot("public.t", true).unwrap(), 0);
        assert_eq!(sess.rel_slot("public.u", false).unwrap(), 1);
        assert_eq!(sess.rel_slot("public.t", true).unwrap(), 0);
        sess.rels.insert(100, 0);
        sess.rels.insert(101, 1);
        assert_eq!(tracked(&mut sess, 100).unwrap(), Some(0));
        // Cache hit on a repeat: with the map emptied after the first
        // resolution, only the cache can answer.
        sess.rels.clear();
        assert_eq!(tracked(&mut sess, 100).unwrap(), Some(0));
        sess.rels.insert(101, 1);
        assert_eq!(tracked(&mut sess, 101).unwrap(), None);
        assert!(tracked(&mut sess, 999).is_err());
        // Recreated table: new oid, same name, same slot.
        assert_eq!(sess.rel_slot("public.t", true).unwrap(), 0);
        assert_eq!(sess.slots.len(), 2);
    }

    /// P2: a recreated table's new oid replaces the old one in both maps.
    #[test]
    fn a_recreated_relation_drops_its_old_oid() {
        let mut sess = DrainSession::default();
        let slot = sess.rel_slot("public.t", true).unwrap();
        sess.rel_oids.insert(100, Arc::new(vec![23]));
        sess.register_rel(100, slot);
        let other = sess.rel_slot("public.u", true).unwrap();
        sess.register_rel(200, other);
        sess.rel_oids.insert(101, Arc::new(vec![23]));
        sess.register_rel(101, slot);
        assert!(!sess.rels.contains_key(&100) && !sess.rel_oids.contains_key(&100));
        assert_eq!(sess.rels.get(&101), Some(&slot));
        assert_eq!(
            sess.rels.get(&200),
            Some(&other),
            "another table's oid stays"
        );
    }

    /// P2: the streamed cap names how many transactions share it.
    #[test]
    fn the_stream_cap_names_every_open_stream() {
        let b = TxBudget { limit: 256 << 20, derived: None, from_env: true };
        let e = streams_too_big(2, 300 << 20, &b).to_string();
        assert!(
            e.contains("2 streamed transaction(s)") && !e.contains("one transaction"),
            "{e}"
        );
    }

    /// The knob may shorten the wait, but never removes it: zero and junk
    /// must fall back to the default or a half-open socket parks forever
    /// (system review 2026-10-07, G0.5).
    #[test]
    fn a_zero_or_junk_silence_budget_falls_back_to_the_default() {
        std::env::set_var("APITAP_REPLICATION_SILENCE_SECS", "0");
        assert_eq!(silence_budget(), REPLICATION_SILENCE);
        std::env::set_var("APITAP_REPLICATION_SILENCE_SECS", "not-a-number");
        assert_eq!(silence_budget(), REPLICATION_SILENCE);
        std::env::set_var("APITAP_REPLICATION_SILENCE_SECS", "5");
        assert_eq!(silence_budget(), std::time::Duration::from_secs(5));
        std::env::remove_var("APITAP_REPLICATION_SILENCE_SECS");
        assert_eq!(silence_budget(), REPLICATION_SILENCE);
    }

    /// The transaction cap may be tuned but not silently disabled: zero
    /// falls back to the default (system review 2026-10-07, G0.1); a value
    /// above the memory limit is refused by name (round P, L14b).
    #[test]
    fn a_zero_tx_cap_falls_back_to_the_default() {
        let dflt = cage().map_or(TX_BUF_LIMIT, |c| usize::try_from(c / 8 * 7).unwrap_or(usize::MAX).min(TX_BUF_LIMIT));
        std::env::remove_var("APITAP_TX_BUF_BYTES");
        assert_eq!(tx_buf_limit(), dflt);
        assert!(!tx_budget(0, 0).unwrap().from_env);
        std::env::set_var("APITAP_TX_BUF_BYTES", "0");
        assert_eq!(tx_buf_limit(), dflt);
        std::env::set_var("APITAP_TX_BUF_BYTES", "512M");
        assert_eq!(tx_buf_limit(), 512 << 20);
        match cage() {
            Some(c) if c < 512 << 20 => {
                let e = tx_budget(0, 0).unwrap_err().to_string();
                assert!(e.contains("above this process's memory limit"), "{e}");
            }
            _ => assert_eq!(tx_budget(0, 0).unwrap().limit, 512 << 20),
        }
        std::env::remove_var("APITAP_TX_BUF_BYTES");
    }

    /// The derived cap is 7/8 of what the cage leaves, and its refusal says
    /// how it was derived so a user can reproduce it (round P, L14b).
    #[test]
    fn the_derived_cap_says_how_it_was_derived() {
        let b = TxBudget { limit: 140 << 20, derived: Some((256 << 20, 20 << 20, 68 << 20)), from_env: false };
        let s = tx_too_big("public.qa_li", 150 << 20, &b).to_string();
        assert!(s.contains("cap 140 MiB") && s.contains("memory limit 256 MiB") && s.contains("20 MiB this process held"), "{s}");
        assert!(s.contains("68 MiB planned") && s.contains("APITAP_TX_BUF_BYTES"), "{s}");
    }

    /// The charge is resident bytes at the commit: one frame per message
    /// (old and new images share it), a buffer element at 1.5 entries, and
    /// what the commit builds on top.
    #[test]
    fn the_charge_counts_a_shared_frame_once_and_the_body() {
        let frame = bytes::Bytes::from(vec![b'x'; 1000]);
        let tup = |o: u32| Tuple::from_shared(frame.clone(), vec![pgoutput::CellR::Text(o, 10); 16]);
        let op = StreamOp::Update(Some(tup(0)), tup(500), true);
        let none = Lane { changelog: false, keep_old: false, key: None };
        let plain = op_charge(&op, none);
        let cells = 2 * (16 * std::mem::size_of::<pgoutput::CellR>() + ALLOC);
        let buf = std::mem::size_of::<(u16, StreamOp, u32)>() * 3 / 2 + cells + 1000 + ALLOC;
        assert!(plain > buf, "the collapse is charged on top of the buffer");
        let view = op_charge(&op, Lane { changelog: true, keep_old: true, key: None });
        assert!(view > buf + 2 * std::mem::size_of::<crate::logbased::changelog::Change>());
    }

    /// p13: an update without an old image cannot move its key, so its
    /// changelog body is one event, not a D and a U; with one it may move.
    #[test]
    fn an_update_without_an_old_image_is_charged_one_event() {
        let t = Tuple::from_cells(&[Cell::Text(bytes::Bytes::from_static(b"7")), Cell::Text(bytes::Bytes::from_static(b"abc"))]);
        let cl = Lane { changelog: true, keep_old: false, key: None };
        let one = op_charge(&StreamOp::Update(None, t.clone(), false), cl);
        let two = op_charge(&StreamOp::Update(Some(t.clone()), t.clone(), false), cl);
        let ev = std::mem::size_of::<crate::logbased::changelog::Change>();
        assert!(two >= one + 2 * ev + tuple_resident(&t, None), "{one} {two}");
    }

    /// p13: the replica lane's collapse is charged (a key's map entry, and a
    /// text key's bytes); a single integer key is held inline.
    #[test]
    fn the_replica_lane_charges_its_collapse_and_text_keys() {
        let int = Tuple::from_cells(&[Cell::Text(bytes::Bytes::from_static(b"123456")), Cell::Text(bytes::Bytes::from(vec![b'v'; 64]))]);
        let txt = Tuple::from_cells(&[Cell::Text(bytes::Bytes::from(vec![b'k'; 40])), Cell::Text(bytes::Bytes::from(vec![b'v'; 64]))]);
        let k = [0usize];
        let lane = Lane { changelog: false, keep_old: false, key: Some(&k) };
        let unknown = Lane { key: None, ..lane };
        let i = op_charge(&StreamOp::Insert(int.clone()), lane);
        assert_eq!(i, op_charge(&StreamOp::Insert(int), unknown), "an integer key is inline");
        let t = op_charge(&StreamOp::Insert(txt.clone()), lane);
        assert!(t >= op_charge(&StreamOp::Insert(txt), unknown) + 40, "a text key's bytes");
    }

    /// p13 calibration against the cgroup's anon in the 256 MiB cage (p12,
    /// explicit 250 MiB cap, no debug): the case-M view row (a 16-column
    /// REPLICA IDENTITY FULL lineitem update, ~480 B frame) peaked at
    /// ~1.45 KB a row; a 5-column pg→ClickHouse update (~150 B frame, int
    /// key) at ~470 B on the changelog lane and ~600 B on the replica lane.
    /// The charge stays at or above each, and within 1.3x (p12 charged the
    /// view 1.8 KB and the replica lane 480 B: refused early there, and an
    /// OOM risk here).
    #[test]
    fn the_charge_tracks_the_measured_peak() {
        let cells = |n: usize, w: &[u32]| -> Vec<pgoutput::CellR> { (0..n).map(|i| pgoutput::CellR::Text(0, w[i % w.len()])).collect() };
        let f = |n: usize| bytes::Bytes::from(vec![b'x'; n]);
        let li = f(480);
        let m = StreamOp::Update(
            Some(Tuple::from_shared(li.clone(), cells(16, &[8, 6, 4, 1, 5, 8, 4, 4, 1, 1, 10, 10, 10, 25, 10, 27]))),
            Tuple::from_shared(li, cells(16, &[8])),
            true,
        );
        let view = op_charge(&m, Lane { changelog: true, keep_old: true, key: None });
        assert!((1450..=1885).contains(&view), "view row {view}");
        let c = StreamOp::Update(None, Tuple::from_shared(f(150), cells(5, &[6, 7, 9, 65, 10])), false);
        let cl = op_charge(&c, Lane { changelog: true, keep_old: false, key: None });
        assert!((470..=611).contains(&cl), "changelog row {cl}");
        let k = [0usize];
        let mut fr = b"123456".to_vec();
        fr.resize(150, b'x');
        let row = Tuple::from_shared(
            bytes::Bytes::from(fr),
            [(0, 6), (6, 7), (13, 9), (22, 65), (87, 10)].iter().map(|&(o, l)| pgoutput::CellR::Text(o, l)).collect(),
        );
        let c = StreamOp::Update(None, row, false);
        let rep = op_charge(&c, Lane { changelog: false, keep_old: false, key: Some(&k) });
        eprintln!(
            "charge: view {view} changelog {cl} replica {rep}; sizes: entry {} Change {} Option<Tuple> {} CKey {} CellR {} K {}",
            std::mem::size_of::<(u16, StreamOp, u32)>(),
            std::mem::size_of::<crate::logbased::changelog::Change>(),
            std::mem::size_of::<Option<Tuple>>(),
            std::mem::size_of::<crate::logbased::changelog::CKey>(),
            std::mem::size_of::<pgoutput::CellR>(),
            std::mem::size_of::<(crate::logbased::collapse::K, u64)>()
        );
        assert!((600..=780).contains(&rep), "replica row {rep}");
    }

    /// The refusal must be actionable: it names the table, the size, and the
    /// knob that changes the cap (system review 2026-10-07, G0.1).
    #[test]
    fn the_refusal_names_the_table_the_size_and_the_knob() {
        let b = TxBudget { limit: TX_BUF_LIMIT, derived: None, from_env: false };
        let s = tx_too_big("public.big", 300 << 20, &b).to_string();
        assert!(s.contains("public.big"), "{s}");
        assert!(s.contains("300 MiB"), "{s}");
        assert!(s.contains("APITAP_TX_BUF_BYTES"), "{s}");
    }

    #[test]
    fn renamed_table_error_uses_safe_history_message_for_changelog_dests() {
        use crate::logbased::run::ChangelogDest;

        let ch = renamed_table_error(
            "public.orders",
            "public.orders_v2",
            "orders",
            ChangelogDest::ClickHouse,
        );
        assert!(matches!(ch, Error::Transfer(_)), "got {ch:?}");
        let cm = ch.to_string();
        assert!(cm.contains("public.orders"), "{cm}");
        assert!(cm.contains("public.orders_v2"), "{cm}");
        assert!(cm.contains("safe"), "{cm}");
        assert!(cm.contains("replaces the existing change history"), "{cm}");
        assert!(cm.contains("another ClickHouse table or database"), "{cm}");
        assert!(cm.contains("removed via Edit"), "{cm}");
        assert!(!cm.contains("_apitap_state"), "{cm}");

        let bq = renamed_table_error(
            "public.orders",
            "public.orders_v2",
            "orders",
            ChangelogDest::BigQuery,
        );
        assert!(matches!(bq, Error::Transfer(_)), "got {bq:?}");
        let bm = bq.to_string();
        assert!(bm.contains("safe"), "{bm}");
        assert!(bm.contains("another BigQuery dataset"), "{bm}");
        assert!(!bm.contains("_apitap_state"), "{bm}");

        let replica = renamed_table_error(
            "public.orders",
            "public.orders_v2",
            "orders",
            ChangelogDest::None,
        );
        assert!(matches!(replica, Error::Transfer(_)), "got {replica:?}");
        assert!(
            replica
                .to_string()
                .contains("Re-bootstrap orders: clear its _apitap_state row and run again"),
            "{replica}"
        );
    }
}
