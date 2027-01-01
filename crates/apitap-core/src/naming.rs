//! Every identifier apitap creates next to a user's table, in one place.
//!
//! # Why this module exists
//!
//! Names used to be built where they were needed: `format!("{bare}__apitap_
//! staging")` in the Postgres sink, the same string again in the MySQL sink,
//! `{dest_table}__apitap_cl` in two destinations, and so on. Nine distinct
//! suffixes across the tree. Nothing enumerated them, so nothing could check
//! anything about them as a set — and three separate defects came out of that
//! one gap:
//!
//! * **Truncation.** Postgres cuts identifiers at 63 bytes without complaint,
//!   so a 63-character destination produced a staging name identical to the
//!   destination. `prepare`'s unconditional DROP then aimed at the destination
//!   itself, and the run reported failure *after* replacing it.
//! * **Namespace drift.** `dispatch` reserved exactly two of the nine suffixes,
//!   so a user table named like any of the other seven artifacts would be
//!   silently destroyed by a sibling's run.
//! * **Patch-by-patch discovery.** The truncation was fixed for
//!   `__apitap_staging`, and only then did a test reveal `__apitap_old`
//!   overflowing too. There was no reason to believe there was not a third.
//!
//! The fix is not another careful `format!`. It is making the SET of artifacts
//! a thing the compiler knows about: [`Artifact::ALL`] is the source of truth,
//! every name goes through [`artifact_ident`], and the invariants are tested
//! across the whole enum rather than on the examples someone thought of. A new
//! artifact gets length safety, namespace reservation and discovery-exclusion
//! by existing, not by someone remembering three call sites.

use md5::Digest;

/// An object apitap creates beside a destination table.
///
/// **Adding a variant is the only supported way to add an artifact.** The
/// namespace reservation in `pipeline::dispatch`, the exclusion lists in table
/// discovery, and the length-safety tests all iterate [`Artifact::ALL`], so a
/// new one is covered the moment it is declared — and cannot be half-covered,
/// which is the state the tree was in before this module.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Artifact {
    /// Rows land here first; the swap renames it onto the destination.
    Staging,
    /// MySQL parks the outgoing table here between its two RENAMEs.
    Old,
    /// ClickHouse's swap target for a replace.
    New,
    /// Changelog scratch table for a window's apply.
    ChangelogTmp,
    /// The delete-marker sidecar the ClickHouse CDC apply keeps.
    CdcDelete,
    /// BigQuery's CDC staging table for one window's rows — tokenized by run,
    /// so two drains that share a dataset never load into one table.
    /// `CdcStaging1..3` are the same artifact's ROTATION buckets (review
    /// round 2 R2-7): BigQuery caps table-update operations per table per
    /// day, and a long follow-mode drain reloads its staging every window, so
    /// one name exhausts the quota in hours — `cdc_staging_family()` spreads
    /// one run over four tables.
    CdcStaging,
    CdcStaging1,
    CdcStaging2,
    CdcStaging3,
    /// The view that derives current state from a changelog table.
    Current,
    /// A run's declaration that it is working on this table — written FIRST,
    /// before any staging object, and by the CDC lane as well as the bulk one.
    ///
    /// It exists because the guard that reads staging objects is check-then-act:
    /// `prepare` lists the catalog and only afterwards creates staging, so two
    /// runs starting inside that gap both see an empty catalog and both
    /// proceed. Announcing first and scanning second inverts that — a run only
    /// ever proceeds on a scan taken AFTER its own announcement, so two of them
    /// cannot both proceed. (They can both YIELD, if each sees the other; that
    /// is a loud double failure with nothing written, and it is the trade.)
    ///
    /// Tokenized, not a single mutex name, because this matrix is reader/writer
    /// and not mutual exclusion: two `append` runs from DIFFERENT sources are
    /// fan-in and must both proceed. One shared name would refuse them.
    Lock,
}

impl Artifact {
    /// Every artifact kind. Iterate this; never write a literal list.
    pub(crate) const ALL: &'static [Artifact] = &[
        Artifact::Staging,
        Artifact::Old,
        Artifact::New,
        Artifact::ChangelogTmp,
        Artifact::CdcDelete,
        Artifact::CdcStaging,
        Artifact::CdcStaging1,
        Artifact::CdcStaging2,
        Artifact::CdcStaging3,
        Artifact::Current,
        Artifact::Lock,
    ];

    /// The CDC staging rotation buckets (review round 2 R2-7): a long
    /// follow-mode drain cycles its staging through all four names, staying
    /// under BigQuery's per-table daily operation cap.
    pub(crate) fn cdc_staging_family() -> [Artifact; 4] {
        [
            Artifact::CdcStaging,
            Artifact::CdcStaging1,
            Artifact::CdcStaging2,
            Artifact::CdcStaging3,
        ]
    }

    /// May apitap claim this suffix as its own?
    ///
    /// Every suffix but one contains the word `apitap`, which makes it a
    /// namespace: a user table ending in `__apitap_staging` is a collision
    /// worth refusing, and hiding such a name from discovery cannot hide
    /// anybody's real data.
    ///
    /// `__current` is different and must not be treated the same way. It is
    /// not namespaced, `orders__current` is a perfectly ordinary thing for a
    /// person to call a table, and reserving it would refuse to transfer real
    /// data. It also does not need reserving: the object apitap creates there
    /// is a VIEW, and discovery already lists only base tables and
    /// materialized views.
    ///
    /// The distinction is the reason this is a method and not a blanket rule
    /// over `ALL` — a hand-written list would have gotten it wrong in one
    /// direction or the other, and this one is wrong in the direction that
    /// loses data.
    pub(crate) const fn reserved(self) -> bool {
        !matches!(self, Artifact::Current)
    }

    pub(crate) const fn suffix(self) -> &'static str {
        match self {
            Artifact::Staging => "__apitap_staging",
            Artifact::Old => "__apitap_old",
            Artifact::New => "__apitap_new",
            Artifact::ChangelogTmp => "__apitap_cl",
            Artifact::CdcDelete => "__apitap_cdc_del",
            // Not a suffix of `__apitap_cdc_del`, nor it of this: the
            // ALL-driven tests pin that the two never share a name.
            // The rotation buckets share the family stem; none is a SUFFIX
            // of another (`ends_with` is the relation that matters), which
            // the ALL-driven tests pin.
            Artifact::CdcStaging => "__apitap_cdc",
            Artifact::CdcStaging1 => "__apitap_cdc1",
            Artifact::CdcStaging2 => "__apitap_cdc2",
            Artifact::CdcStaging3 => "__apitap_cdc3",
            Artifact::Current => "__current",
            Artifact::Lock => "__apitap_lock",
        }
    }
}

/// Identifier byte limits per dialect. Postgres is `NAMEDATALEN - 1`; MySQL
/// allows 64 bytes for a table name. ClickHouse and BigQuery are far longer
/// than anything reachable here, so they use [`ROOMY`].
pub(crate) const PG_IDENT_MAX: usize = 63;
pub(crate) const MY_IDENT_MAX: usize = 64;
pub(crate) const ROOMY: usize = 1024;

/// Bytes of md5 hex mixed in when a name has to be shortened.
const HASH: usize = 8;

/// `<bare><suffix>`, guaranteed to fit `limit` and to stay distinct.
///
/// When the whole name fits, it is exactly `bare + suffix` — the shape every
/// existing deployment already has on disk, so this is not a migration.
///
/// When it does not fit, the BARE part is what gives way. That direction is
/// deliberate and load-bearing: the suffix is what makes an object recognisable
/// as apitap's, which is what the sweeps, the namespace reservation and the
/// discovery-exclusion all match on. Truncating the suffix instead — which is
/// what the databases do on their own — is precisely how a staging name came to
/// equal the table it was staging.
pub(crate) fn artifact_ident(bare: &str, artifact: Artifact, limit: usize) -> String {
    let suffix = artifact.suffix();
    if bare.len() + suffix.len() <= limit {
        return format!("{bare}{suffix}");
    }
    // `limit` counts bytes and `bare` may be UTF-8, so cut on a char boundary.
    let room = limit.saturating_sub(suffix.len() + HASH + 1);
    let mut head = String::with_capacity(room);
    for c in bare.chars() {
        if head.len() + c.len_utf8() > room {
            break;
        }
        head.push(c);
    }
    // Hash the suffix in too: two artifacts of the same over-long table share a
    // head, and only the suffix would tell them apart otherwise.
    let h = hex::encode(md5::Md5::digest(format!("{bare}{suffix}").as_bytes()));
    format!("{head}_{}{suffix}", &h[..HASH])
}

// ───────────────────────────────────────────────────────────────────────────
// Run identity
// ───────────────────────────────────────────────────────────────────────────

/// Everything about a run that a CONCURRENT run needs to know, packed into
/// something a table name can carry.
///
/// # Why this is in the name rather than beside it
///
/// Two runs of one destination table share a staging object today, and the
/// interleave is destructive: A streams its rows in, B's `prepare` drops that
/// object and creates a fresh one, and A's `finalize` publishes B's empty table
/// over the destination — returning A's row count as a success. A green run and
/// an empty table.
///
/// The obvious fixes both fail on the destinations that need them most.
/// Advisory locks exist on Postgres and MySQL and nowhere else; ClickHouse,
/// BigQuery and the object stores have no lock to take and no transaction that
/// spans the statements a publish needs. A stamp written *beside* the staging
/// object has to be read and checked before publishing, and on those same
/// engines nothing can check-and-publish atomically, so the check is always
/// TOCTOU.
///
/// Putting the identity in the NAME needs neither. A run can only publish an
/// object whose name it minted, and that is enforced by the object system
/// itself — on every engine, with no extra round trip and no atomicity
/// requirement. What the peer listing then buys is not exclusion but a *loud
/// refusal*: seeing another run's live staging is how a `replace` learns it
/// should not proceed, rather than discovering it at the swap.
///
/// # What the token carries, and why each part is there
///
/// `_` + 7 (start) + 1 (mode) + 4 (source) + 3 (nonce) = 16 bytes, fixed width,
/// no inner separator, so it parses positionally from any name.
///
/// * **start**, base36 unix seconds. Postgres stores no table creation time —
///   MySQL has `create_time`, ClickHouse `metadata_modification_time`, BigQuery
///   `creationTime`, object stores their own — so the one place an age is
///   readable on EVERY engine is the name. It is what lets a sweep tell a
///   crashed run's leftovers from a live run's staging without asking the
///   catalog anything.
/// * **mode**, one letter. A `replace` publishes by swapping the whole table,
///   which cannot coexist with anything; an `append` adds rows, which can.
///   Refusing both alike would have shipped a regression dressed as a fix.
/// * **source**, 4 base36 chars of the source identity. This is the part a
///   first draft of the design left out, and it is the difference between a fix
///   and a duplicate-row bug: two `append` runs of the SAME (source, table)
///   pair both read watermark W and land the same delta twice, while two
///   appends from DIFFERENT sources into one table are the fan-in the manual
///   advertises. Only the source tells those apart.
/// * **nonce**, so two runs that start in the same second with the same mode
///   and source still mint different names. Within one process it is a
///   COUNTER, so uniqueness there is guaranteed rather than probable — a
///   collision is the exact bug this whole mechanism exists to prevent, and
///   "unlikely" is not the right guarantee for it. Across processes a
///   per-process base offsets the counter, so two processes collide only if
///   their offset-plus-counter land on the same value in the same second on
///   the same table, which is 1 in 36^4.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RunId {
    token: String,
    /// The token of the run this one was spawned INSIDE, in this process —
    /// the CDC bootstrap's full load, which is a bulk run of its own nested in
    /// the drain. `None` for every run a user started.
    parent: Option<String>,
}

/// How a run's landing operation behaves towards a concurrent one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LandKind {
    /// Swaps the whole table. Exclusive with everything, including itself.
    Swap,
    /// Adds rows against a watermark. Safe beside a DIFFERENT source; not
    /// beside the same one, which would read the same watermark twice.
    Incremental,
    /// A CDC drain. Exclusive: it owns a replication slot and a watermark.
    Cdc,
}

impl LandKind {
    const fn letter(self) -> char {
        match self {
            LandKind::Swap => 'r',
            LandKind::Incremental => 'a',
            LandKind::Cdc => 'l',
        }
    }

    fn from_letter(c: char) -> Option<Self> {
        match c {
            'r' => Some(LandKind::Swap),
            'a' => Some(LandKind::Incremental),
            'l' => Some(LandKind::Cdc),
            _ => None,
        }
    }
}

/// The two kinds a BULK run can be. A separate type from [`LandKind`] so that
/// "a bulk dispatch minted a CDC token" is a compile error rather than a
/// review comment: every Cdc token comes from [`RunId::mint_drain`], and the
/// guard's collection rule leans on that (an object named under a Cdc token is
/// an empty marker, never data — see [`collectable`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BulkKind {
    /// `replace`.
    Swap,
    /// `append` and `merge`.
    Incremental,
}

impl From<BulkKind> for LandKind {
    fn from(k: BulkKind) -> Self {
        match k {
            BulkKind::Swap => LandKind::Swap,
            BulkKind::Incremental => LandKind::Incremental,
        }
    }
}

/// Total token width, including its leading `_`.
pub(crate) const RUN_TOKEN_LEN: usize = 16;

/// The next nonce of THIS process (see the minting comment in `RunId`).
fn process_nonce() -> u64 {
    static STATE: NonceState = NonceState::new();
    STATE.next(std::process::id())
}

/// A nonce sequence bound to the pid it was derived for.
struct NonceState {
    pid: std::sync::atomic::AtomicU32,
    base: std::sync::atomic::AtomicU64,
    next: std::sync::atomic::AtomicU64,
    derive: std::sync::Mutex<()>,
}

impl NonceState {
    const fn new() -> Self {
        use std::sync::atomic::{AtomicU32, AtomicU64};
        Self {
            pid: AtomicU32::new(0),
            base: AtomicU64::new(0),
            next: AtomicU64::new(0),
            derive: std::sync::Mutex::new(()),
        }
    }

    fn next(&self, pid: u32) -> u64 {
        use std::sync::atomic::Ordering::SeqCst;
        if self.pid.load(SeqCst) != pid {
            let _g = self.derive.lock().unwrap_or_else(|e| e.into_inner());
            if self.pid.load(SeqCst) != pid {
                let ns = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.subsec_nanos() as u64)
                    .unwrap_or(0);
                self.base.store(
                    ns.wrapping_mul(0x9E37_79B9).wrapping_add(pid as u64),
                    SeqCst,
                );
                self.next.store(0, SeqCst);
                self.pid.store(pid, SeqCst);
            }
        }
        self.base
            .load(SeqCst)
            .wrapping_add(self.next.fetch_add(1, SeqCst))
    }
}

fn base36(mut n: u64, width: usize) -> String {
    const D: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut out = vec![b'0'; width];
    for i in (0..width).rev() {
        out[i] = D[(n % 36) as usize];
        n /= 36;
    }
    String::from_utf8(out).expect("base36 digits are ascii")
}

impl RunId {
    /// The identity of one bulk `transfer()` call.
    ///
    /// Deliberately NOT a process-wide global: two `apitap.transfer()` calls in
    /// one Python process are two runs and must not share a token. (The
    /// progress counters already have that bug and it is documented; this is
    /// not the place to add a second instance of it.)
    pub(crate) fn mint_bulk(kind: BulkKind, source_id: &str) -> Self {
        Self::mint_token(kind.into(), source_id)
    }

    /// The identity of one `log_based` drain — the ONLY way a Cdc token is made.
    pub(crate) fn mint_drain(source_id: &str) -> Self {
        Self::mint_token(LandKind::Cdc, source_id)
    }

    /// A run spawned INSIDE another run in this process: the CDC bootstrap's
    /// full load, and nothing else. It has its OWN token — its own staging, its
    /// own lock — and names `parent`, so the parent's announcement classifies
    /// as [`Found::Parent`]: not a peer to yield to, and never something to
    /// delete. That is what lets the drain keep its lock and lease through the
    /// whole first run instead of dropping them for the load and hoping nobody
    /// takes the table in between (0.56.0 did exactly that).
    pub(crate) fn mint_within(kind: BulkKind, source_id: &str, parent: &RunId) -> Self {
        RunId {
            parent: Some(parent.token.clone()),
            ..Self::mint_bulk(kind, source_id)
        }
    }

    fn mint_token(kind: LandKind, source_id: &str) -> Self {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let src = u64::from_str_radix(
            &hex::encode(md5::Md5::digest(source_id.as_bytes()))[..8],
            16,
        )
        .unwrap_or(0);
        // A COUNTER, not a hash of the clock. A hash gives collisions at the
        // birthday rate — 500 mints into 36^3 values collide 93% of the time,
        // which a test found immediately — and a collision here means two runs
        // share a staging object, which is the defect this mechanism exists to
        // prevent. Inside one process the counter makes that impossible.
        //
        // The per-process base is what separates processes: without it every
        // process would start at 0 and two of them would mint the same
        // sequence. It is derived once from the clock and the pid, which is
        // enough entropy for a name and needs no RNG dependency.
        //
        // Per PROCESS, not per first minter: a parent that minted before it
        // forked (a Celery prefork warm-up, multiprocessing after a first
        // transfer) handed every child the same base and counter, and two
        // children minting in the same second got the SAME token — one
        // staging object, both passing is_self (P2). The base is re-derived,
        // and the counter restarted, whenever the pid is not the one it was
        // derived for.
        let nonce = process_nonce();
        RunId {
            token: format!(
                "_{}{}{}{}",
                base36(secs, 7),
                kind.letter(),
                base36(src, 3),
                base36(nonce, 4),
            ),
            parent: None,
        }
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    /// What this run lands as, read back off its own token.
    // The guard reads it to choose a run's markers; until that lands, only the
    // tests do.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn kind(&self) -> LandKind {
        LandKind::from_letter(self.token.as_bytes()[8] as char).expect("minted")
    }

    /// Is `token` exactly this run's? The one test for "mine" that may decide
    /// a DELETE: anything wider than token equality would let a run drop an
    /// object another run is using.
    pub(crate) fn is_self(&self, token: &str) -> bool {
        self.token == token
    }

    /// Is `token` the run this one was spawned inside? One-directional: a
    /// parent never owns its child's artifacts.
    pub(crate) fn is_parent(&self, token: &str) -> bool {
        self.parent.as_deref() == Some(token)
    }
}

/// Did this run FLIP to Replace after probing the destination?
///
/// The token is minted before the state probe, so a bootstrap carries an
/// Incremental token while it lands as Replace — and its publish must not
/// destroy whatever appeared while it loaded: a concurrent bootstrap from
/// another source is LEGAL fan-in by peer rules (different source hashes),
/// but replacing it is not (review round 2 R2-2). The sinks use this to pick
/// a non-destructive publish or to refuse.
/// The refusal of a first run that lost its table to a peer. "Re-run: the
/// new state row makes this an incremental load" held only when the peer
/// loaded the SAME source; a different one (fan-in) leaves no state row for
/// this source, the re-run is refused again, and its advice — replace —
/// would erase the other source's rows (P2). Both cases, spelled out.
pub(crate) fn lost_first_run(table: &str, detail: &str) -> String {
    format!(
        "another run published {table} while this first run was loading it — the table now \
         exists and this run would have replaced it{detail}. If the other run loaded the SAME \
         source, re-run: it resumes incrementally from that run's state. If it was a \
         DIFFERENT source writing into this table, seed this source's _apitap_state row \
         first; do not use mode='replace', which drops the other source's rows."
    )
}

pub(crate) fn flipped_bootstrap(kind: LandKind, mode: crate::Mode) -> bool {
    mode == crate::Mode::Replace && kind == LandKind::Incremental
}

#[cfg(test)]
mod flipped_tests {
    use super::*;

    /// P2: a new pid (a forked child) derives its own base and restarts the
    /// counter, instead of continuing the parent's sequence.
    #[test]
    fn a_new_process_derives_its_own_nonce_base() {
        let st = NonceState::new();
        let a1 = st.next(4_000_001);
        let a2 = st.next(4_000_001);
        assert_eq!(a2, a1.wrapping_add(1), "one process counts up");
        std::thread::sleep(std::time::Duration::from_millis(2));
        let b1 = st.next(4_000_002);
        assert_ne!(
            b1,
            a2.wrapping_add(1),
            "a child does not continue the parent's count"
        );
        assert_eq!(st.next(4_000_002), b1.wrapping_add(1));
    }

    /// P2: the lost-first-run advice names both cases, and never offers
    /// replace for fan-in.
    #[test]
    fn a_lost_first_run_explains_both_cases() {
        let m = lost_first_run("orders", "");
        assert!(
            !m.contains("Re-run: the new state row makes this an incremental load"),
            "{m}"
        );
        assert!(
            m.contains("SAME")
                && m.contains("DIFFERENT")
                && m.contains("do not use mode='replace'"),
            "{m}"
        );
    }

    /// R2-2: only an Incremental token landing as Replace is a flipped
    /// bootstrap. A true replace keeps its destructive swap; append/merge
    /// land incrementally and never publish destructively.
    #[test]
    fn only_an_incremental_token_landing_as_replace_flips() {
        assert!(flipped_bootstrap(
            LandKind::Incremental,
            crate::Mode::Replace
        ));
        assert!(!flipped_bootstrap(LandKind::Swap, crate::Mode::Replace));
        assert!(!flipped_bootstrap(
            LandKind::Incremental,
            crate::Mode::Append
        ));
        assert!(!flipped_bootstrap(
            LandKind::Incremental,
            crate::Mode::Merge
        ));
        assert!(!flipped_bootstrap(LandKind::Cdc, crate::Mode::Replace));
    }
}

/// What a run can read off a PEER's artifact name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PeerRun {
    pub(crate) started_unix: u64,
    pub(crate) kind: LandKind,
    /// The peer's source identity, hashed. Comparable, not reversible — which
    /// is all the decision needs, and means a source URL never appears in a
    /// table name.
    pub(crate) source_hash: String,
    /// The whole token, so a run can recognise its OWN artifacts. One `RunId`
    /// is minted per dispatch and shared by every table in a multi-table run,
    /// so "is this mine?" is a question every sink has to be able to ask.
    pub(crate) token: String,
}

/// Read a token out of a name that carries one, or `None` for a name that does
/// not (an artifact from before this existed, or something that merely ends the
/// same way).
pub(crate) fn parse_peer(name: &str, artifact: Artifact) -> Option<PeerRun> {
    let head = name.strip_suffix(artifact.suffix())?;
    if head.len() < RUN_TOKEN_LEN {
        return None;
    }
    // `get`, not indexing: a non-ASCII object name (an S3 key `tablé…`) can
    // put the cut inside a character, and the slice panicked the run (P2).
    let tok = head.get(head.len() - RUN_TOKEN_LEN..)?;
    if !tok.is_ascii() {
        return None;
    }
    let b = tok.as_bytes();
    if b[0] != b'_' {
        return None;
    }
    let started = u64::from_str_radix(&tok[1..8], 36).ok()?;
    let kind = LandKind::from_letter(tok.as_bytes()[8] as char)?;
    Some(PeerRun {
        started_unix: started,
        kind,
        // 3 base36 chars = 46,656 buckets. Two different sources sharing a
        // bucket makes a fan-in pair refuse each other — an error in the safe
        // direction (refuse, never corrupt), which is the only direction a
        // hash this short is allowed to be wrong in.
        source_hash: tok[9..12].to_string(),
        token: tok.to_string(),
    })
}
/// The announce-then-check protocol, as one decision a sink can call.
///
/// Given every lock found beside the destination, does THIS run proceed?
///
/// The rule is "yield to any peer that blocks me", with no tie-break, and the
/// absence of a tie-break is the correctness argument. A tie-break ("lower
/// token wins") is only sound if both runs scanned after both announced; if A
/// scans before B announces, A proceeds, and a tie-break can then tell B it won
/// too — two winners, which is the defect. Yielding unconditionally cannot
/// produce two winners: a run proceeds only on a scan taken after its own
/// announcement, so if two ran concurrently at least one of them saw the other.
///
/// The cost is the case where each sees the other and BOTH yield. That is a
/// loud double failure with nothing written — strictly better than the double
/// success over a corrupted destination that check-then-act allows today, and
/// rare, because the window is one round-trip wide.
///
/// `Found::Mine` is not a peer (one RunId is shared by every table of a
/// multi-table run), nor is `Found::Parent` (a run nested in another — the CDC
/// bootstrap — must not be refused by the run that spawned it; one-directional,
/// a parent never owns its child's artifacts), and `Found::Legacy` is handled
/// by the caller, which has the destination name needed for its distinct
/// message.
pub(crate) fn lock_blocks<'a>(
    mine: &PeerRun,
    locks: impl IntoIterator<Item = &'a PeerRun>,
) -> Option<&'a PeerRun> {
    locks.into_iter().find(|peer| peer_blocks(mine, peer))
}

/// The artifact kinds a concurrency scan has to look at.
///
/// The lock, because that is what a run announces itself with; the staging
/// object, because a run started by an apitap that predates the lock announces
/// itself with nothing else, and an upgrade puts the two versions side by side.
/// Iterate this — never scan for one kind and assume the other cannot be there.
pub(crate) const GUARDED: &[Artifact] = &[Artifact::Lock, Artifact::Staging];

/// One reason this run may not proceed.
///
/// A caller that can do something about a blocker — ask whether its owner is
/// still alive, and collect it if not — needs the blockers themselves, not a
/// formatted error. [`blocker_error`] formats one for every caller that cannot.
#[derive(Debug)]
pub(crate) enum Blocker {
    /// The un-tokenized name an apitap older than 0.55.0 writes. Never
    /// collected, at any age, by anything: see [`Found::Legacy`].
    Legacy { name: String },
    /// A live run's artifact that blocks this one.
    Live {
        name: String,
        artifact: Artifact,
        peer: PeerRun,
        mine: PeerRun,
    },
}

impl Blocker {
    pub(crate) fn name(&self) -> &str {
        match self {
            Blocker::Legacy { name } | Blocker::Live { name, .. } => name,
        }
    }
}

/// What one scan of the catalog found: who blocks this run, and which of this
/// run's OWN objects a previous attempt left behind.
#[derive(Debug)]
pub(crate) struct Scan {
    pub(crate) blockers: Vec<Blocker>,
    /// RAW names (as listed, so they can be dropped as listed) of objects that
    /// carry exactly this run's token. Never a lock: a run's own lock is its
    /// announcement, and dropping it here would un-announce the run mid-scan.
    pub(crate) mine_leftovers: Vec<String>,
}

/// Every blocker beside this destination, in listing order, plus this run's
/// own leftovers.
///
/// `kinds` is what to classify each name as — the scan set, which is
/// [`GUARDED`] plus whatever extra kinds an engine's `prepare` also refuses
/// on. `listed` pairs each name's CANONICAL spelling (what classification
/// reads) with its RAW one (what is refused, dropped and printed). They differ
/// only where an engine decorates a name — BigQuery's per-worker `_N` tables —
/// and classifying the raw form there is what made a peer's workers look
/// foreign in 0.56.0's CDC twin of the bulk scan.
///
/// No error construction and no side effects — the caller decides what to do
/// with each one. Everything that decides WHETHER something blocks still lives
/// here and only here.
pub(crate) fn blockers<'a>(
    bare: &str,
    limit: usize,
    run: &RunId,
    kinds: &[Artifact],
    listed: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Scan {
    let now = now_unix();
    let mine: Vec<(Artifact, PeerRun)> = kinds
        .iter()
        .map(|&a| {
            let n = artifact_ident_run(bare, a, limit, run);
            (
                a,
                parse_peer(&n, a).expect("a name this process minted parses"),
            )
        })
        .collect();
    let mut out = Scan {
        blockers: Vec::new(),
        mine_leftovers: Vec::new(),
    };
    for (canonical, raw) in listed {
        for (a, me) in &mine {
            // A name of a DIFFERENT kind classifies as `Foreign` here — the
            // suffix does not match and the exact-length anchor fails — so
            // asking every kind about every name is safe, and it is the only
            // way a lock and a staging object both get seen.
            match classify(canonical, bare, *a, limit, run, now) {
                // The run that spawned this one: not a peer, and never ours to
                // delete — deleting is for `Mine`, by exact token, only.
                Found::Foreign | Found::Parent => {}
                Found::Mine => {
                    if *a != Artifact::Lock
                        && parse_peer(canonical, *a).is_some_and(|p| run.is_self(&p.token))
                    {
                        out.mine_leftovers.push(raw.to_string());
                    }
                }
                Found::Legacy => out.blockers.push(Blocker::Legacy {
                    name: raw.to_string(),
                }),
                Found::Live(peer) => {
                    if let Some(b) = lock_blocks(me, std::iter::once(&peer)) {
                        out.blockers.push(Blocker::Live {
                            name: raw.to_string(),
                            artifact: *a,
                            peer: b.clone(),
                            mine: me.clone(),
                        });
                    }
                }
            }
        }
    }
    out
}

/// The peer token of a blocker whose owner can be ASKED whether it is alive —
/// and therefore the only kind of blocker that may ever be collected.
///
/// Only what a DRAIN announces. Every Cdc token is minted by
/// [`RunId::mint_drain`] alone, and every object named under one is an EMPTY
/// marker that `guard::announce` created — its lock, and the staging-named
/// marker a 0.55.1 reader needs to see it (see [`compat`]). So removing one
/// whose owner is provably dead costs nothing, and the lease is what proves it.
///
/// Never a bulk run's staging: it holds data, and deleting a live run's
/// workspace is silent truncation on the object stores. Never a bulk lock
/// either — it carries no lease, and "no record of liveness" always means
/// refuse. Never `Legacy`: a pre-0.55.0 run writes no lease at all.
pub(crate) fn collectable(b: &Blocker) -> Option<&str> {
    match b {
        Blocker::Live { artifact, peer, .. }
            if peer.kind == LandKind::Cdc && compat::markers(LandKind::Cdc).contains(artifact) =>
        {
            Some(&peer.token)
        }
        _ => None,
    }
}

/// The refusal for one blocker. `lease` is what the caller learned about the
/// peer's liveness, if it was able to ask.
#[cfg(test)]
pub(crate) fn blocker_error(
    dest: &str,
    b: &Blocker,
    now: u64,
    lease: Option<&crate::lease::Lease>,
) -> crate::error::Error {
    match b {
        Blocker::Legacy { name } => legacy_error(dest, name),
        Blocker::Live {
            name, peer, mine, ..
        } => locked_error(dest, name, mine, peer, now, lease),
    }
}

/// [`blocker_error`] naming EVERY object of the blocker's run in one
/// refusal (p21, QA C2): a dead bulk run leaves its lock and each worker's
/// staging, and one name per refusal had the operator remove them one run
/// at a time. Only objects under the SAME run token are listed, so another
/// run's objects are never offered for removal; nothing is collected.
#[cfg(test)]
pub(crate) fn blocker_error_all(
    dest: &str,
    b: &Blocker,
    all: &[Blocker],
    now: u64,
    lease: Option<&crate::lease::Lease>,
) -> crate::error::Error {
    let Blocker::Live { peer, mine, .. } = b else {
        return blocker_error(dest, b, now, lease);
    };
    let mut names: Vec<&str> = Vec::new();
    for x in all {
        if let Blocker::Live { name, peer: p, .. } = x {
            if p.token == peer.token && !names.contains(&name.as_str()) {
                names.push(name);
            }
        }
    }
    if names.len() <= 1 {
        return blocker_error(dest, b, now, lease);
    }
    let listed = match names.split_last() {
        Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
        None => String::new(),
    };
    locked_error(dest, &listed, mine, peer, now, lease)
}

fn blocker_display_rank(a: Artifact) -> u8 {
    if a == Artifact::Lock {
        1
    } else {
        0
    }
}

/// [`blocker_error_all`] with destination-specific display formatting:
/// `fmt_name` lets a store qualify each object (e.g. BigQuery
/// `project.dataset.table`), staging/scratch objects are stable-sorted before
/// `Artifact::Lock` markers so deleting top-to-bottom never orphans staging,
/// and `cleanup_warning` is appended whenever the message asks the operator to
/// remove leftover helper tables.
pub(crate) fn blocker_error_all_formatted(
    dest: &str,
    b: &Blocker,
    all: &[Blocker],
    now: u64,
    lease: Option<&crate::lease::Lease>,
    fmt_name: &dyn Fn(&str) -> String,
    cleanup_warning: Option<&str>,
) -> crate::error::Error {
    let append_warning = |err: crate::error::Error| match (err, cleanup_warning) {
        (crate::error::Error::Locked(msg), Some(warn)) if msg.contains("remove ") => {
            crate::error::Error::Locked(format!("{msg} {warn}"))
        }
        (other, _) => other,
    };
    let Blocker::Live { peer, mine, .. } = b else {
        let Blocker::Legacy { name } = b else {
            unreachable!()
        };
        return append_warning(legacy_error(dest, &fmt_name(name)));
    };
    let mut items: Vec<(u8, String)> = Vec::new();
    for x in all {
        if let Blocker::Live {
            name,
            artifact,
            peer: p,
            ..
        } = x
        {
            if p.token == peer.token {
                let formatted = fmt_name(name);
                if !items.iter().any(|(_, existing)| existing == &formatted) {
                    items.push((blocker_display_rank(*artifact), formatted));
                }
            }
        }
    }
    if items.is_empty() {
        return append_warning(locked_error(dest, &fmt_name(b.name()), mine, peer, now, lease));
    }
    items.sort_by_key(|(rank, _)| *rank);
    let names: Vec<&str> = items.iter().map(|(_, s)| s.as_str()).collect();
    let listed = if names.len() == 1 {
        names[0].to_string()
    } else {
        match names.split_last() {
            Some((last, rest)) => format!("{} and {last}", rest.join(", ")),
            None => String::new(),
        }
    };
    append_warning(locked_error(dest, &listed, mine, peer, now, lease))
}

/// May `mine` proceed while `peer` is running?
///
/// The matrix, and the reasoning for each cell:
///
/// * A **swap** cannot coexist with anything, including another swap: it
///   replaces the whole table, so whatever the other run lands is thrown away
///   or throws this one away.
/// * A **CDC drain** cannot coexist with anything either: it owns a
///   replication slot and a watermark, and two drains of one destination fight
///   over both.
/// * Two **incremental** runs are the interesting cell, and the one a first
///   draft got wrong. From DIFFERENT sources they are the fan-in the manual
///   advertises — independent watermarks, per `_apitap_state`'s
///   `(dest_table, source_id)` key — and refusing them would remove a
///   documented capability. From the SAME source they both read watermark W
///   and both land every row past it: duplicate rows, silently, which
///   `usage.md` warns about in prose and nothing enforced.
pub(crate) fn peer_blocks(mine: &PeerRun, peer: &PeerRun) -> bool {
    use LandKind::*;
    match (mine.kind, peer.kind) {
        (Swap, _) | (_, Swap) => true,
        (Cdc, _) | (_, Cdc) => true,
        (Incremental, Incremental) => mine.source_hash == peer.source_hash,
    }
}

/// What a name found next to a destination table means to THIS run.
///
/// # Why this is one function and not one per sink
///
/// The first pass implemented this classification separately in seven sinks.
/// Six of them got it wrong, in six different ways, and the review found every
/// one: a pattern anchored at only one end reaped a *sibling table's* staging;
/// a run's own artifacts read as a foreign peer and refused the run that made
/// them; a horizon check placed before the ownership check deleted a live
/// peer's work. None of those were careless — they are all the same shape of
/// mistake, which is what a rule reimplemented seven times produces.
///
/// So the rule lives here, once, with the ordering that matters written down:
///
/// 1. **Is it even ours?** The token is fixed width and sits between a known
///    head and a known suffix, so the name's LENGTH is exact. Anchoring on
///    only `starts_with`/`ends_with` lets `orders` match
///    `orders_items<token>__apitap_staging` — a different table's workspace,
///    which a reap would then delete.
/// 2. **Is it MINE?** One `RunId` is minted per dispatch and shared by every
///    table in a multi-table run. Without this check a long run can outlive the
///    reap horizon and collect its own sibling's live staging, or read it as a
///    peer and refuse itself.
///
///    3a. **Is it my PARENT's?** A run nested in another (the CDC bootstrap)
///    must not be refused by, nor delete, the run that spawned it.
///    One-directional: a parent never owns its child's artifacts.
/// 3. **Is it dead?** Only then does age matter.
/// 4. Otherwise it is a live peer, and [`peer_blocks`] decides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Found {
    /// Not this table's artifact at all — a sibling's, or someone else's table.
    /// Leave it alone.
    Foreign,
    /// This run's own. Never reaped, never blocking.
    Mine,
    /// The PARENT run's artifact (see [`RunId::mint_within`]). Never blocking,
    /// NEVER deleted, never collected — deleting is for `Mine` only.
    Parent,
    /// The un-tokenized name an apitap older than 0.55.0 writes.
    ///
    /// Not "dead" — that is what it was called until 0.55.1, and every sink
    /// deleted it on sight. But a ≤0.54.0 run is USING that name while it
    /// loads, and the two versions meet in exactly the situation an upgrade
    /// creates: a rolling worker deploy, or a backfill from a laptop that still
    /// has the old wheel beside an upgraded cron. Deleting it mid-load kills
    /// the old run's work. On Postgres, MySQL and ClickHouse the old run then
    /// dies loudly; on BigQuery (`createDisposition: CREATE_IF_NEEDED`) and the
    /// object stores (per-part uploads) it silently re-creates the object and
    /// publishes the remainder as a full load — a green run over a truncated
    /// table, which is the exact defect 0.55.0 exists to remove.
    ///
    /// So it is refused like any other artifact that might be live. Nothing is
    /// collected on a guess; that rule has no exception for old names.
    Legacy,
    /// A live run's workspace.
    Live(PeerRun),
}

/// Classify one name found beside `bare`'s destination.
///
/// `now` is passed in rather than read here so a test can place a name at any
/// age without touching the clock.
pub(crate) fn classify(
    name: &str,
    bare: &str,
    artifact: Artifact,
    limit: usize,
    mine: &RunId,
    now: u64,
) -> Found {
    let (head, suffix) = artifact_match(bare, artifact, limit);
    // The un-tokenized name an apitap older than 0.55.0 writes. It carries no
    // token, so this run cannot tell a crashed old run's leftover from one an
    // old run is loading into RIGHT NOW — and during an upgrade both are
    // ordinary. Refuse; see `Found::Legacy`.
    if name == artifact_ident(bare, artifact, limit) {
        return Found::Legacy;
    }
    // Exact length is the anchor. Both ends matching is not enough.
    if name.len() != head.len() + RUN_TOKEN_LEN + suffix.len()
        || !name.starts_with(head.as_str())
        || !name.ends_with(suffix)
    {
        return Found::Foreign;
    }
    let Some(peer) = parse_peer(name, artifact) else {
        return Found::Foreign;
    };
    if mine.is_self(&peer.token) {
        return Found::Mine;
    }
    if mine.is_parent(&peer.token) {
        return Found::Parent;
    }
    // NOT aged out. This is where an age check used to be, and removing it is
    // the most important line in this module.
    //
    // The token carries the time the RUN started, which is not the age of the
    // object: an artifact is created at or after that moment, so `now - token`
    // is an UPPER bound on its age and can never prove it is old. For the
    // multi-hour loads this engine exists for, the two differ by the whole
    // duration of the load — table N of a long multi-table run mints its
    // artifact under a token that is already hours old, and a concurrent run
    // would then "collect" a workspace that is being written to. On Postgres
    // the victim dies loudly at its next statement; on BigQuery and the object
    // stores the deleted staging is silently re-created and the run reports a
    // full row count over a truncated table — which is the exact defect this
    // whole mechanism exists to remove, reintroduced one horizon later.
    //
    // So: refusing is the safe action and collecting is the dangerous one, and
    // they get different standards of proof. A live-looking artifact is
    // refused; only something PROVABLY dead is removed, and a timestamp that
    // records the wrong event proves nothing. Automatic collection needs a
    // liveness signal from the engine itself — an object mtime that advances
    // as the run writes, a catalog lock — which each engine has and each
    // spells differently; that is deliberate follow-up work rather than
    // something to guess at here.
    //
    // What this costs: a crashed run's artifact is not collected on its own,
    // and later runs of that table refuse until someone removes it. That is a
    // real operational cost, and it is the one the error message names in its
    // last sentence. It is the right trade against silently truncating a live
    // run's data.
    let _ = now;
    Found::Live(peer)
}

/// Seconds since the epoch, for [`classify`].
pub(crate) fn now_unix() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}
/// The refusal for an UN-TOKENIZED artifact — one an apitap older than 0.55.0
/// wrote, or is writing.
///
/// Separate from [`locked_error`] because the recovery is different and the
/// difference matters: there is no token, so there is no run to name, no age to
/// quote, and no way for this process to tell a crash from a load in progress.
/// The operator is the only one who can answer that, so the message asks the
/// question instead of pretending to know.
pub(crate) fn legacy_error(dest: &str, artifact_name: &str) -> crate::error::Error {
    crate::error::Error::Locked(format!(
        "{dest}: {artifact_name} is an apitap staging object from before 0.55.0 \
         — it carries no run identity, so this run cannot tell whether an older \
         apitap is still loading into it or crashed and left it. Deleting it \
         blind is what 0.55.0 exists to stop: on BigQuery and the object stores \
         the older run would silently re-create it and then publish a truncated \
         table while reporting a full row count. Check whether any apitap \
         older than 0.55.0 is running against this table. If none is, remove \
         {artifact_name} and re-run; if one is, let it finish first."
    ))
}

/// The refusal one run gives when another already holds the table.
///
/// Here rather than in each sink because it was written seven times and drifted
/// immediately: one copy told the operator their leftover would be "reaped
/// automatically after 0s" when `APITAP_STAGING_REAP_SECS=0` means reaping is
/// switched off entirely — advice that would have them waiting for a cleanup
/// that never comes. A message an operator reads at 3am is an interface, and
/// interfaces do not get seven implementations.
///
/// It names four things, because each answers a question the reader will
/// otherwise have to guess at: WHO holds the table, WHAT they are doing, WHY
/// the two cannot share it, and WHAT to do next.
pub(crate) fn locked_error(
    dest: &str,
    artifact_name: &str,
    mine: &PeerRun,
    peer: &PeerRun,
    now: u64,
    lease: Option<&crate::lease::Lease>,
) -> crate::error::Error {
    let age = now.saturating_sub(peer.started_unix);
    let doing = match peer.kind {
        LandKind::Swap => "replacing the whole table",
        LandKind::Incremental => "appending to it",
        LandKind::Cdc => "draining changes into it",
    };
    let why = match (mine.kind, peer.kind) {
        (LandKind::Swap, _) | (_, LandKind::Swap) => {
            "a replace swaps the whole table, so whichever finishes second \
             throws the other's work away"
        }
        (LandKind::Cdc, _) | (_, LandKind::Cdc) => {
            "a CDC drain owns the watermark and the replication slot, and two \
             of them cannot share either"
        }
        _ => "both read the same watermark and would land the same rows twice",
    };
    // What the operator should do, and it is genuinely three different things.
    //
    // The first branch is the one that has always been here and its words are
    // load-bearing: with no lease there is no record of liveness at all, so
    // nothing may ever collect this artifact and saying otherwise would be a
    // promise the code does not keep. That is the case for a staging object at
    // any age, for the un-tokenized pre-0.55.0 name, for a lock written by an
    // apitap older than the lease, and for a bulk lock, which carries none.
    let stale = match lease {
        None => format!(
            "If that run is dead rather than slow, remove {artifact_name} and \
             re-run — nothing collects it on its own, because a timestamp cannot \
             tell a crashed run from a slow one."
        ),
        // It renewed recently, on the DESTINATION's clock — so it is alive, and
        // the honest instruction is to do nothing at all.
        Some(l) if l.expires_in > 0 && !l.collected => format!(
            "That run renewed its claim on this destination's own clock and it \
             has about {}s left. If it dies, this clears by itself and the next \
             run resumes from the watermark — nothing for you to do. To clear it \
             now, stop that run and remove {artifact_name}.",
            l.expires_in
        ),
        // Lapsed, but the claim could not be taken: the owner holds the row,
        // which is affirmative evidence it is alive inside an apply right now.
        Some(_) => format!(
            "That run's claim has lapsed but it still holds it open, which means \
             it is applying a window right now. This clears by itself as soon as \
             that finishes — re-run then. Nothing for you to do."
        ),
    };
    crate::error::Error::Locked(format!(
        "{dest}: another apitap run is already loading this table — it started \
         {age}s ago and is {doing}. They cannot share one destination: {why}. \
         Run them one at a time; a scheduler's own concurrency setting is the \
         usual answer (Airflow max_active_runs=1, a cron flock). {stale}"
    ))
}

/// `<head><token><suffix>`, inside `limit`.
///
/// The token goes BEFORE the suffix so the suffix stays terminal — every sweep,
/// namespace reservation and discovery exclusion in the tree matches on it, and
/// `is_artifact` still works unchanged.
///
/// Note this is NOT a prefix extension of [`artifact_ident`]: the token sits in
/// the middle, so a sweep matches `head` + wildcard + suffix rather than a
/// prefix. [`artifact_match`] returns exactly that pair, and is the only
/// supported way to build the pattern.
pub(crate) fn artifact_ident_run(
    bare: &str,
    artifact: Artifact,
    limit: usize,
    run: &RunId,
) -> String {
    artifact_ident_tok(bare, artifact, limit, run.token())
}

/// [`artifact_ident_run`] for a token that is not this process's run — the
/// dead run whose scratch a collector sweeps, or the run a store method was
/// handed by token.
pub(crate) fn artifact_ident_tok(
    bare: &str,
    artifact: Artifact,
    limit: usize,
    token: &str,
) -> String {
    let (head, suffix) = artifact_match(bare, artifact, limit);
    format!("{head}{token}{suffix}")
}

/// BigQuery's per-run fence table is `_apitap_fence<token>`. Tokens begin with
/// `_`, so every one reads `_apitap_fence_…` — which is the prefix discovery
/// hides. A prefix and not a suffix because the table belongs to a RUN, not to
/// a destination table: one fence covers every table the drain holds.
pub(crate) const FENCE_PREFIX: &str = "_apitap_fence";

pub(crate) fn fence_ident(token: &str) -> String {
    format!("{FENCE_PREFIX}{token}")
}

/// Does `name` look like a run's fence table? The prefix plus the token's own
/// leading `_`, so `_apitap_fencepost` stays a user's table.
fn is_fence(name: &str) -> bool {
    name.strip_prefix("_apitap_fence")
        .is_some_and(|rest| rest.starts_with('_'))
}

/// The two fixed parts of every name this table+artifact can produce: the head
/// it always starts with, and the suffix it always ends with. A sweep is
/// `LIKE '<head>%<suffix>'`.
pub(crate) fn artifact_match(
    bare: &str,
    artifact: Artifact,
    limit: usize,
) -> (String, &'static str) {
    let suffix = artifact.suffix();
    // The token is part of the budget, so the head gives way sooner than it
    // does for an un-tokenized name. Everything else is `artifact_ident`'s
    // rule, unchanged — including hashing the suffix in, so two artifacts of
    // one over-long table stay distinct.
    let room = limit.saturating_sub(suffix.len() + RUN_TOKEN_LEN);
    if bare.len() <= room {
        return (bare.to_string(), suffix);
    }
    let keep = room.saturating_sub(HASH + 1);
    let mut head = String::with_capacity(keep);
    for c in bare.chars() {
        if head.len() + c.len_utf8() > keep {
            break;
        }
        head.push(c);
    }
    let h = hex::encode(md5::Md5::digest(format!("{bare}{suffix}").as_bytes()));
    (format!("{head}_{}", &h[..HASH]), suffix)
}

// There is deliberately no `reap_horizon_secs()` here any more, and its absence
// is load-bearing.
//
// It existed, every sink called it, and the review found all seven aging
// artifacts out on a number that cannot mean what it was being read to mean:
// the token records when the RUN started, so `now - token` is an upper bound on
// an object's age and can never prove the object is old (see `classify`). On
// BigQuery and the object stores, collecting a live peer's workspace is SILENT
// — the run reports a full row count over a truncated table, the exact defect
// the mechanism exists to remove.
//
// Deleting the function rather than leaving it unused is the point: a sink that
// reaches for an age horizon again does not compile. Automatic collection comes
// back when there is a real liveness signal per engine (an mtime that advances
// as the run writes, a catalog lock), and it will need a new name and new
// evidence, not this one.

/// Does this name look like something apitap made?
///
/// Used by table discovery and by the namespace reservation, so both answer the
/// question the same way and neither can fall behind [`Artifact::ALL`].
pub(crate) fn is_artifact(name: &str) -> bool {
    OWN_TABLES.contains(&name)
        || is_fence(name)
        || Artifact::ALL
            .iter()
            .filter(|a| a.reserved())
            .any(|a| name.ends_with(a.suffix()))
}

/// A SQL predicate that hides every apitap artifact from table discovery.
///
/// Generated, not written out. The hand-written versions listed three of the
/// eight artifacts, so a `schema=` transfer happily picked up
/// `orders__apitap_cl`, `orders__apitap_cdc_del`, `orders__apitap_new` and
/// `orders__current` and replicated apitap's own scratch objects as if a user
/// had made them. Deriving the clause from [`Artifact::ALL`] means a new
/// artifact disappears from discovery the moment it is declared.
///
/// `_` is a LIKE wildcard and every suffix is full of them, so each one is
/// escaped — with a backslash for Postgres, and with `|` plus an explicit
/// `ESCAPE` for MySQL, which does not enable backslash escaping by default
/// under `NO_BACKSLASH_ESCAPES`.
pub(crate) fn sql_exclusion(col: &str, dialect: Dialect) -> String {
    let mut out = String::new();
    for a in Artifact::ALL.iter().filter(|a| a.reserved()) {
        let (pat, esc) = match dialect {
            Dialect::Postgres => (a.suffix().replace('_', "\\_"), String::new()),
            Dialect::MySql => (a.suffix().replace('_', "|_"), " ESCAPE '|'".to_string()),
        };
        out.push_str(&format!(" AND {col} NOT LIKE '%{pat}'{esc}"));
    }
    for t in OWN_TABLES {
        out.push_str(&format!(" AND {col} <> '{t}'"));
    }
    // The per-run fence tables, by prefix (see `is_fence`).
    out.push_str(&match dialect {
        Dialect::Postgres => format!(" AND {col} NOT LIKE '\\_apitap\\_fence\\_%'"),
        Dialect::MySql => format!(" AND {col} NOT LIKE '|_apitap|_fence|_%' ESCAPE '|'"),
    });
    out
}

/// Which LIKE-escaping convention to generate for.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Dialect {
    Postgres,
    MySql,
}

/// The two spellings a Postgres `_apitap_state` key has historically had, and
/// which one is canonical now.
///
/// The bulk lane always keyed state rows by the schema-qualified name
/// (`public.orders`); the CDC lane keyed them by the name it was handed
/// (usually bare `orders`). Same table, same purpose, two vocabularies — and
/// the meeting points were exactly where it mattered: a bulk `replace` deleted
/// state rows under ITS spelling and missed the CDC row, so the next
/// `log_based` run resumed from a watermark that predated the replace; and a
/// mode switch read the other lane's row or missed it depending on which
/// spelling the caller used.
///
/// Nothing is rewritten. Each lane keeps the spelling it has always written —
/// the CDC lane the bare name, the bulk lane the qualified one — and every
/// READ and every DELETE covers both. That closes the defect without touching
/// a single row on anybody's disk.
///
/// Canonicalising instead was the first attempt, and it was wrong for a reason
/// worth keeping written down: these rows are not private. Error messages tell
/// operators to "clear the state row", runbooks and fixtures do it with
/// `DELETE FROM _apitap_state WHERE dest_table = 'orders'`, and moving the key
/// to `public.orders` would have made every one of those silently match
/// nothing. A tidier key is not worth breaking the recovery instructions the
/// software itself prints.
///
/// Returns (bare, qualified) — both spellings a row for this table may wear.
pub(crate) fn pg_state_keys(dest_table: &str) -> (String, String) {
    match dest_table.split_once('.') {
        Some((_, bare)) => (bare.to_string(), dest_table.to_string()),
        None => (dest_table.to_string(), format!("public.{dest_table}")),
    }
}

#[cfg(test)]
mod pg_state_key_tests {
    use super::*;

    /// The bug this exists for: the two lanes must produce the SAME canonical
    /// key for the same table, however the caller spelled it.
    /// However the caller spelled the table, the pair must contain BOTH
    /// spellings a row could wear — that is what lets one lane's delete reach
    /// the other lane's row.
    #[test]
    fn the_pair_covers_both_spellings_either_way_round() {
        assert_eq!(
            pg_state_keys("orders"),
            ("orders".into(), "public.orders".into())
        );
        assert_eq!(
            pg_state_keys("public.orders"),
            ("orders".into(), "public.orders".into())
        );
        assert_eq!(
            pg_state_keys("sales.orders"),
            ("orders".into(), "sales.orders".into())
        );
    }

    /// The bare name comes FIRST, because it is what the CDC lane writes and
    /// what every "clear the state row" instruction names.
    #[test]
    fn the_bare_name_is_the_one_operators_are_told_to_use() {
        assert_eq!(pg_state_keys("public.orders").0, "orders");
    }
}

// ── who may read a state row ────────────────────────────────────────────────

/// The `cursor_col` a CDC state row records: its watermark is a log position
/// (an LSN, or a packed binlog coordinate), not a value of any column.
pub(crate) const STATE_CURSOR_LSN: &str = "_lsn";
/// The `mode` a CDC state row records.
pub(crate) const STATE_MODE_CDC: &str = "log_based";

/// One `_apitap_state` row as a destination returned it, before anybody has
/// decided what it means.
///
/// Both lanes write the same table, and a watermark is only meaningful in the
/// terms it was written in: an LSN is not a cursor value, and a max(`id`) is
/// not a max(`n`). Until 0.57.0 eight reads each decided that on their own
/// terms, and they disagreed: the MySQL drain filtered `AND mode =
/// 'log_based'`, so a table an `append` had built looked like a fresh
/// destination and was silently re-bootstrapped; the MySQL, ClickHouse and
/// BigQuery bulk reads took `watermark` alone, so an `append` onto a drained
/// table resumed from an LSN as if it were an `id`. Every read now selects
/// the row's whole vocabulary, with no predicate on it, and [`state_verdict`]
/// alone decides — a row of the other lane is refused, never invisible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StateRow {
    watermark: Option<String>,
    cursor_col: String,
    mode: String,
}

impl StateRow {
    /// A NULL `cursor_col` or `mode` reads as "": a row an older writer left
    /// without them is judged on what it does say.
    pub(crate) fn new(
        watermark: Option<String>,
        cursor_col: Option<String>,
        mode: Option<String>,
    ) -> Self {
        Self {
            watermark,
            cursor_col: cursor_col.unwrap_or_default(),
            mode: mode.unwrap_or_default(),
        }
    }

    pub(crate) fn watermark(&self) -> Option<&str> {
        self.watermark.as_deref()
    }

    pub(crate) fn is_cdc(&self) -> bool {
        self.mode == STATE_MODE_CDC
    }
}

/// The lane asking. The cursor lane is `append`/`merge`, and it asks with the
/// cursor column this run filters on.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Lane<'a> {
    Cdc,
    Cursor { cursor: &'a str },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StateVerdict {
    /// No row: a fresh destination, as far as state goes.
    Absent,
    /// The asking lane wrote it, in the asking lane's terms.
    Mine(Option<String>),
    /// Somebody else's — refused, never read past.
    Foreign(StateRow),
}

/// The one rule for whose a state row is.
///
/// - CDC lane: only a `log_based` row that tracks `_lsn`.
/// - Cursor lane: never a `log_based` row, and never a row that tracks a
///   different cursor. A row with no recorded cursor is the lane's own (an
///   older bulk writer that did not record one).
pub(crate) fn state_verdict(row: Option<StateRow>, lane: Lane<'_>) -> StateVerdict {
    let Some(row) = row else {
        return StateVerdict::Absent;
    };
    let mine = match lane {
        Lane::Cdc => row.is_cdc() && row.cursor_col == STATE_CURSOR_LSN,
        Lane::Cursor { cursor } => {
            !row.is_cdc() && (row.cursor_col.is_empty() || row.cursor_col == cursor)
        }
    };
    if mine {
        StateVerdict::Mine(row.watermark)
    } else {
        StateVerdict::Foreign(row)
    }
}

/// A CDC watermark that went through the verdict. The constructor is private
/// to this module, so no destination can hand the run loop a position it
/// parsed past the rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct CdcWatermark(u64);

impl CdcWatermark {
    pub(crate) fn get(self) -> u64 {
        self.0
    }
}

/// The CDC lane's read of a state row. A NULL watermark on its own row is an
/// error on every destination: reading it as "no state" (BigQuery did until
/// 0.57.0) re-bootstraps a table whose drain has already confirmed its
/// position to the source.
pub(crate) fn cdc_watermark(
    dest: &str,
    row: Option<StateRow>,
) -> crate::error::Result<Option<CdcWatermark>> {
    use crate::error::Error;
    match state_verdict(row, Lane::Cdc) {
        StateVerdict::Absent => Ok(None),
        StateVerdict::Mine(None) => Err(Error::Transfer(format!(
            "log_based: {dest}: state row has NULL watermark"
        ))),
        StateVerdict::Mine(Some(w)) => w
            .parse::<u64>()
            .map(|v| Some(CdcWatermark(v)))
            .map_err(|_| Error::Transfer(format!("log_based: bad LSN state '{w}'"))),
        StateVerdict::Foreign(r) => Err(foreign_state_error(dest, Lane::Cdc, &r)),
    }
}

/// The cursor lane's read of a state row: `None` when there is none it may
/// use (the caller then falls back to the data, as before).
pub(crate) fn cursor_watermark(
    dest: &str,
    cursor: &str,
    row: Option<StateRow>,
) -> crate::error::Result<Option<String>> {
    match state_verdict(row, Lane::Cursor { cursor }) {
        StateVerdict::Absent => Ok(None),
        StateVerdict::Mine(w) => Ok(w),
        StateVerdict::Foreign(r) => Err(foreign_state_error(dest, Lane::Cursor { cursor }, &r)),
    }
}

/// Where an operator clears a table's state, on every destination.
const CLEAR_STATE: &str =
    "clear this table's apitap state (its _apitap_state rows; on Iceberg, its apitap.watermark* table properties)";

/// Why a row is not the asking lane's, in the words an operator acts on. The
/// three texts keep every phrase the state-contract leg asks for: "CDC-managed"
/// and "LSN", "cursor" and "LSN", and both quoted cursors.
pub(crate) fn foreign_state_error(
    dest: &str,
    lane: Lane<'_>,
    row: &StateRow,
) -> crate::error::Error {
    crate::error::Error::InvalidInput(match lane {
        Lane::Cursor { .. } if row.is_cdc() => format!(
            "{dest}: this destination table is CDC-managed — its state watermark is an LSN, \
             which a cursor-lane run (mode=\"append\" or \"merge\") cannot resume from. Keep \
             using mode=\"log_based\", or {CLEAR_STATE} to hand it to the cursor lane (the \
             next run then re-bootstraps)."
        ),
        Lane::Cursor { cursor } => format!(
            "{dest}: the state row tracks cursor '{row_cursor}' but this run uses cursor \
             '{cursor}' — a watermark in one column's terms cannot resume another's. Re-run \
             with cursor=\"{row_cursor}\", or {CLEAR_STATE} to restart from a full load.",
            row_cursor = row.cursor_col,
        ),
        Lane::Cdc => format!(
            "log_based: {dest} is managed by mode='{mode}' — its state watermark tracks cursor \
             '{cursor}', not an LSN, so a CDC drain cannot resume from it. Keep using that mode, \
             or {CLEAR_STATE}, under every spelling of its name, to hand it to CDC, which then \
             re-bootstraps with a full load.",
            mode = row.mode,
            cursor = row.cursor_col,
        ),
    })
}

/// The state table's name is fixed — it is per-destination, not per-table, so
/// it never needs shortening.
pub(crate) const STATE_TABLE: &str = "_apitap_state";

/// The ClickHouse changelog apply's intent marker, also per-destination.
///
/// Listed here beside `STATE_TABLE` and not in `dest_ch.rs`, because the only
/// thing every apitap-owned table name has in common is that discovery must not
/// pick it up: a ClickHouse SOURCE with `tables="*"` would otherwise replicate
/// apitap's own bookkeeping as if a user had made it.
pub(crate) const CDC_PENDING_TABLE: &str = "_apitap_cdc_pending";

/// The ClickHouse residue journal (MASTER review M-12/M-13): the image each
/// masked update / TOAST re-key computed, so a replay re-lands it instead of
/// reading the destination's later state. Per-destination, like the above.
pub(crate) const RESIDUE_JOURNAL_TABLE: &str = "_apitap_residue_journal";

/// Every table apitap owns whose name is a whole word rather than a suffix.
pub(crate) const OWN_TABLES: &[&str] = &[
    STATE_TABLE,
    CDC_PENDING_TABLE,
    crate::lease::LEASE_TABLE,
    RESIDUE_JOURNAL_TABLE,
];

/// What every SUPPORTED apitap writes beside a table and scans for — so a claim
/// about another version is a compiled fact with a test, not an assumption.
///
/// 0.56.0 shipped without this and paid for it twice: its drain announced with
/// a lock that a 0.55.1 bulk run (which scans for staging only) cannot see, so
/// in a rolling upgrade the two ran over each other; and a rollback to 0.55.1
/// replicated `_apitap_lease` and `_apitap_cdc_pending` as user data, because
/// 0.55.1 hides only `_apitap_state` from discovery. Neither fact appeared
/// anywhere in the tree.
pub(crate) mod compat {
    use super::{
        Artifact::{self, *},
        LandKind::{self, *},
        CDC_PENDING_TABLE, RESIDUE_JOURNAL_TABLE, STATE_TABLE,
    };

    /// What a SHIPPED apitap writes beside a table and what it scans for.
    /// Cells are facts about released wheels and are never edited; a release
    /// that changes either adds a row. They are spelled as literals — not as
    /// `GUARDED` or `OWN_TABLES` — so that a change to the current sets is a
    /// test failure here rather than a silent rewrite of history.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    // The table is read by the tests below, which are what fail the build when
    // a supported reader cannot see a current run; outside them only `markers`
    // is called.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) enum Generation {
        G0,
        G1,
        G2,
        G3,
        G4,
    }

    #[cfg_attr(not(test), allow(dead_code))]
    impl Generation {
        pub(crate) const CURRENT: Generation = Generation::G4;
        /// G0 (<0.55.0) writes the un-tokenized name, which is `Found::Legacy`
        /// and refused — never coexisted with. 0.55.0 is not a neighbour:
        /// the stability page says upgrade it to 0.55.1 first.
        pub(crate) const SUPPORTED: &'static [Generation] = &[
            Generation::G1,
            Generation::G2,
            Generation::G3,
            Generation::G4,
        ];
        pub(crate) const fn versions(self) -> &'static str {
            match self {
                Self::G0 => "<0.55.0",
                Self::G1 => "0.55.1",
                Self::G2 => "0.56.0",
                Self::G3 => "0.57.0–0.61.x",
                Self::G4 => "0.62.0+",
            }
        }

        /// On disk while a run of `kind` must be visible to a peer, from the
        /// end of `prepare` on, on the SQL catalogs and BigQuery. (The object
        /// stores see staging only from a run's first part.)
        pub(crate) const fn announces(self, kind: LandKind) -> &'static [Artifact] {
            match (self, kind) {
                (Self::G0, _) => &[],
                // the hole: a 0.55.1 drain writes nothing at all
                (Self::G1, Cdc) => &[],
                (Self::G1, _) => &[Staging],
                (Self::G2, Cdc) => &[Lock],
                // G3 Cdc: the lock plus an empty staging MARKER, for G1 readers
                (Self::G2, _) | (Self::G3, _) | (Self::G4, _) => &[Lock, Staging],
            }
        }

        pub(crate) const fn scans(self) -> &'static [Artifact] {
            match self {
                Self::G0 => &[],
                Self::G1 => &[Staging],
                Self::G2 | Self::G3 | Self::G4 => &[Lock, Staging],
            }
        }

        /// The whole-word tables it hides from table discovery.
        pub(crate) const fn excludes(self) -> &'static [&'static str] {
            match self {
                Self::G0 | Self::G1 => &[STATE_TABLE],
                Self::G2 | Self::G3 => &[STATE_TABLE, CDC_PENDING_TABLE, crate::lease::LEASE_TABLE],
                Self::G4 => &[
                    STATE_TABLE,
                    CDC_PENDING_TABLE,
                    crate::lease::LEASE_TABLE,
                    RESIDUE_JOURNAL_TABLE,
                ],
            }
        }
    }

    /// Writer/kind pairs the CURRENT scan cannot see, each one documented in
    /// failure-modes.md#upgrading-and-rolling-back with the order that avoids it.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) const KNOWN_HOLES: &[(Generation, LandKind)] = &[(Generation::G1, Cdc)];

    /// What rolling back to a generation replicates as if it were user data:
    /// the current bookkeeping tables it does not know to hide.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) const ROLLBACK_LEAKS: &[(Generation, &[&str])] = &[
        (
            Generation::G1,
            &[
                CDC_PENDING_TABLE,
                crate::lease::LEASE_TABLE,
                RESIDUE_JOURNAL_TABLE,
            ],
        ),
        (Generation::G2, &[RESIDUE_JOURNAL_TABLE]),
        (Generation::G3, &[RESIDUE_JOURNAL_TABLE]),
    ];

    /// The ONLY place a marker set is chosen. `guard::announce` creates exactly
    /// these, empty. A bulk run's staging is not a marker: the sink's own
    /// `prepare` creates it, with data.
    pub(crate) const fn markers(kind: LandKind) -> &'static [Artifact] {
        match kind {
            Cdc => &[Lock, Staging],
            _ => &[Lock],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// R2-7: the CDC staging rotation buckets mint four DISTINCT names for
    /// the same (table, run), and every one is a reserved apitap suffix.
    #[test]
    fn the_staging_family_rotates_over_four_distinct_names() {
        let fam = Artifact::cdc_staging_family();
        assert_eq!(fam.len(), 4);
        let names: std::collections::HashSet<String> = fam
            .iter()
            .map(|a| artifact_ident_tok("orders", *a, 63, "_0000000l000abcd"))
            .collect();
        assert_eq!(names.len(), 4, "every bucket must name a different table");
        for a in fam {
            assert!(a.reserved(), "{a:?} must stay a reserved namespace");
        }
    }

    /// The invariants below run over `Artifact::ALL`, not over a handful of
    /// examples. That is the point of the enum: a new artifact is tested by
    /// existing, so the next `__apitap_old` cannot slip through by being one
    /// nobody thought to write a case for.
    const LIMITS: &[usize] = &[PG_IDENT_MAX, MY_IDENT_MAX];

    #[test]
    fn every_artifact_fits_every_limit_at_every_length() {
        for &a in Artifact::ALL {
            for &lim in LIMITS {
                for n in [1usize, 10, 40, 46, 47, 48, 62, 63, 64, 100, 500] {
                    let bare = "t".repeat(n);
                    let out = artifact_ident(&bare, a, lim);
                    assert!(
                        out.len() <= lim,
                        "{:?} at bare={n} limit={lim}: {} bytes",
                        a,
                        out.len()
                    );
                }
            }
        }
    }

    /// The failure that started this module: a name that shortens onto the
    /// table it belongs to. `DROP TABLE IF EXISTS <staging>` then drops the
    /// destination.
    #[test]
    fn an_artifact_is_never_equal_to_the_table_it_belongs_to() {
        for &a in Artifact::ALL {
            for &lim in LIMITS {
                for n in 1..=(lim + 20) {
                    let bare = "t".repeat(n);
                    assert_ne!(
                        artifact_ident(&bare, a, lim),
                        bare,
                        "{:?} at bare={n} limit={lim}",
                        a
                    );
                }
            }
        }
    }

    /// Two artifacts of the SAME table must never collide, or a swap renames
    /// the wrong object onto the destination.
    #[test]
    fn two_artifacts_of_one_table_never_share_a_name() {
        for &lim in LIMITS {
            for n in [10usize, 50, 63, 64, 200] {
                let bare = "t".repeat(n);
                let mut seen = std::collections::HashSet::new();
                for &a in Artifact::ALL {
                    let name = artifact_ident(&bare, a, lim);
                    assert!(
                        seen.insert(name.clone()),
                        "{:?} collides at bare={n} limit={lim}: {name}",
                        a
                    );
                }
            }
        }
    }

    /// Two DIFFERENT tables must never share an artifact, however long a
    /// prefix they have in common — that was the second half of the same bug.
    #[test]
    fn two_tables_never_share_an_artifact() {
        for &a in Artifact::ALL {
            for &lim in LIMITS {
                let x = format!("{}alpha", "p".repeat(lim));
                let y = format!("{}beta1", "p".repeat(lim));
                assert_ne!(
                    artifact_ident(&x, a, lim),
                    artifact_ident(&y, a, lim),
                    "{:?} at limit={lim}",
                    a
                );
            }
        }
    }

    /// The suffix has to survive at the END, because every sweep, reservation
    /// and exclusion in the tree matches on it.
    #[test]
    fn the_suffix_always_survives_and_stays_terminal() {
        for &a in Artifact::ALL {
            for &lim in LIMITS {
                for n in [1usize, 63, 300] {
                    let out = artifact_ident(&"z".repeat(n), a, lim);
                    assert!(out.ends_with(a.suffix()), "{:?}: {out}", a);
                    // Only the namespaced ones are recognised as apitap's —
                    // `__current` is deliberately not, so that a user table
                    // called `orders__current` is left alone.
                    assert_eq!(
                        is_artifact(&out),
                        a.reserved(),
                        "{:?} recognition disagrees with reserved(): {out}",
                        a
                    );
                }
            }
        }
    }

    /// Deterministic, or a crashed run's leftovers can never be swept.
    #[test]
    fn the_same_inputs_always_give_the_same_name() {
        for &a in Artifact::ALL {
            let bare = "z".repeat(200);
            assert_eq!(
                artifact_ident(&bare, a, PG_IDENT_MAX),
                artifact_ident(&bare, a, PG_IDENT_MAX)
            );
        }
    }

    /// A short name keeps exactly the shape deployments already have on disk,
    /// so adopting this module is not a migration.
    #[test]
    fn short_names_are_unchanged_from_the_historical_format() {
        assert_eq!(
            artifact_ident("orders", Artifact::Staging, PG_IDENT_MAX),
            "orders__apitap_staging"
        );
        assert_eq!(
            artifact_ident("orders", Artifact::Old, MY_IDENT_MAX),
            "orders__apitap_old"
        );
    }

    /// The generated exclusion must name EVERY artifact, in both dialects.
    /// The hand-written clauses it replaces listed three of eight; this test is
    /// the thing that makes that impossible to repeat.
    #[test]
    fn the_sql_exclusion_covers_every_artifact() {
        for d in [Dialect::Postgres, Dialect::MySql] {
            let sql = sql_exclusion("c.relname", d);
            for a in Artifact::ALL.iter().filter(|a| a.reserved()) {
                // The suffix appears with its underscores escaped, so compare
                // on the escaped form rather than the raw one.
                let esc = match d {
                    Dialect::Postgres => a.suffix().replace('_', "\\_"),
                    Dialect::MySql => a.suffix().replace('_', "|_"),
                };
                assert!(sql.contains(&esc), "{:?} missing from {:?}: {sql}", a, d);
            }
            // Every whole-word table apitap owns, not just the state one: the
            // changelog's `_apitap_cdc_pending` joined the set in 0.56.0, and a
            // hand-written list is exactly how three of the eight suffixes were
            // missing before this was derived.
            for t in OWN_TABLES {
                assert!(sql.contains(t), "{t} missing from {d:?}: {sql}");
                assert!(is_artifact(t), "{t} must be hidden from discovery");
            }
        }
    }

    /// `__current` must stay OUT of the reserved set: it is not namespaced,
    /// and refusing every `*__current` table would refuse real user data.
    #[test]
    fn the_unnamespaced_suffix_is_not_reserved() {
        assert!(!Artifact::Current.reserved());
        assert!(!is_artifact("orders__current"), "would refuse a real table");
        assert!(is_artifact("orders__apitap_staging"));
        for a in Artifact::ALL.iter().filter(|a| a.reserved()) {
            assert!(
                a.suffix().contains("apitap"),
                "{:?} is reserved but not namespaced — reserving it could \
                     hide a user's table",
                a
            );
        }
    }

    // ── run identity ──────────────────────────────────────────────────────

    fn peer(kind: LandKind, src: &str) -> PeerRun {
        let id = RunId::mint_token(kind, src);
        parse_peer(
            &artifact_ident_run("t", Artifact::Staging, PG_IDENT_MAX, &id),
            Artifact::Staging,
        )
        .expect("a name this module minted must parse")
    }

    /// The lock protocol, at the level where it is decidable: given the peers a
    /// scan returned, does this run go?
    ///
    /// Pins the matrix — including the row that must stay ALLOWED, without
    /// which "refuse everything" would pass every other assertion here and
    /// silently delete fan-in.
    #[test]
    fn a_lock_yields_to_any_blocking_peer_and_to_nothing_else() {
        let replace_a = peer(LandKind::Swap, "postgres://h:5432/db");
        let cdc_a = peer(LandKind::Cdc, "postgres://h:5432/db");
        let app_a = peer(LandKind::Incremental, "postgres://h:5432/db");
        let app_b = peer(LandKind::Incremental, "postgres://other:5432/db");

        // exclusive against everything
        assert!(
            lock_blocks(&replace_a, [&app_b]).is_some(),
            "replace yields to any peer"
        );
        assert!(
            lock_blocks(&app_b, [&replace_a]).is_some(),
            "…and any peer yields to replace"
        );
        assert!(
            lock_blocks(&cdc_a, [&app_b]).is_some(),
            "a CDC drain is exclusive"
        );
        assert!(
            lock_blocks(&app_b, [&cdc_a]).is_some(),
            "…in both directions"
        );

        // same source: two appends would read one watermark twice
        assert!(lock_blocks(&app_a, [&app_a]).is_some());

        // FAN-IN stays allowed. Delete this assertion and "refuse everything"
        // passes the whole test.
        assert!(
            lock_blocks(&app_a, [&app_b]).is_none(),
            "fan-in must proceed"
        );
        assert!(lock_blocks(&app_b, [&app_a]).is_none());

        // an empty scan is the common case
        assert!(lock_blocks(&replace_a, []).is_none());
        // the FIRST blocker is what the error will name
        let found = lock_blocks(&replace_a, [&app_b, &cdc_a]).expect("blocked");
        assert_eq!(found.kind, LandKind::Incremental);
    }

    /// What a sink actually calls: given the names a scan returned, does this
    /// run proceed?
    ///
    /// The point of the whole 0.56.0 change is the FIRST case — a peer that has
    /// announced itself and not yet created any staging object. The 0.55.x scan
    /// looked only at staging, so that peer was invisible and both runs went.
    /// The verdict the old `guard_verdict` wrapper gave: the first blocker of a
    /// scan over the guarded kinds, as the error a sink would raise.
    fn verdict(run: &RunId, names: &[&str]) -> crate::error::Result<()> {
        let scan = blockers(
            "orders",
            PG_IDENT_MAX,
            run,
            GUARDED,
            names.iter().map(|n| (*n, *n)),
        );
        match scan.blockers.first() {
            None => Ok(()),
            Some(b) => Err(blocker_error("public.orders", b, now_unix(), None)),
        }
    }

    /// p21 (QA C2): a dead run's lock and every one of its staging objects
    /// are named in the FIRST refusal, and another run's objects are not.
    #[test]
    fn one_refusal_names_every_object_of_the_dead_run() {
        let mine = RunId::mint_token(LandKind::Swap, "postgres://h:5432/db");
        let dead = RunId::mint_token(LandKind::Incremental, "postgres://other:5432/db");
        let other = RunId::mint_token(LandKind::Incremental, "postgres://third:5432/db");
        let lock = artifact_ident_run("orders", Artifact::Lock, PG_IDENT_MAX, &dead);
        let staging = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &dead);
        let theirs = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &other);
        let scan = blockers(
            "orders",
            PG_IDENT_MAX,
            &mine,
            GUARDED,
            [lock.as_str(), staging.as_str(), theirs.as_str()].into_iter().map(|n| (n, n)),
        );
        let first = scan.blockers.iter().find(|b| matches!(b, Blocker::Live { peer, .. } if peer.token == dead.token())).expect("the dead run blocks");
        let msg = blocker_error_all("public.orders", first, &scan.blockers, now_unix(), None).to_string();
        assert!(msg.contains(&lock) && msg.contains(&staging), "every object of the dead run: {msg}");
        assert!(!msg.contains(&theirs), "never another run's object: {msg}");
        assert!(msg.contains(" and "), "{msg}");
        // One object: the refusal reads exactly as before.
        let one = blockers("orders", PG_IDENT_MAX, &mine, GUARDED, std::iter::once((lock.as_str(), lock.as_str())));
        assert_eq!(
            blocker_error_all("public.orders", &one.blockers[0], &one.blockers, 7, None).to_string(),
            blocker_error("public.orders", &one.blockers[0], 7, None).to_string()
        );
    }

    #[test]
    fn a_scan_sees_a_peer_that_has_only_announced_itself() {
        let mine = RunId::mint_token(LandKind::Swap, "postgres://h:5432/db");
        let peer_run = RunId::mint_token(LandKind::Incremental, "postgres://other:5432/db");
        let their_lock = artifact_ident_run("orders", Artifact::Lock, PG_IDENT_MAX, &peer_run);
        let their_staging =
            artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &peer_run);

        // A lock ALONE refuses. This is the new capability; drop Artifact::Lock
        // from GUARDED and only this assertion fails.
        let e = verdict(&mine, &[their_lock.as_str()])
            .expect_err("a replace must yield to a peer that has announced itself");
        assert!(format!("{e}").contains("locked:"), "{e}");
        // …and so does staging alone, exactly as before.
        assert!(verdict(&mine, &[their_staging.as_str()]).is_err());

        // This run's OWN announcement is not a peer — it is the thing the scan
        // is taken after. If it were, every run would refuse itself.
        let my_lock = artifact_ident_run("orders", Artifact::Lock, PG_IDENT_MAX, &mine);
        let my_staging = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &mine);
        verdict(&mine, &[my_lock.as_str(), my_staging.as_str()])
            .expect("a run must not refuse itself");

        // FAN-IN survives the lock: two appends from DIFFERENT sources share a
        // table on purpose, and each one announces. Delete this and "refuse
        // anything with a lock beside it" passes everything above.
        let fanin = RunId::mint_token(LandKind::Incremental, "postgres://h:5432/db");
        verdict(&fanin, &[their_lock.as_str()])
            .expect("two appends from different sources must both proceed");

        // A sibling table's lock is not this table's business.
        let sibling = artifact_ident_run("orders_archive", Artifact::Lock, PG_IDENT_MAX, &peer_run);
        verdict(&mine, &[sibling.as_str()])
            .expect("a prefix-sharing sibling is a different destination");

        // An un-tokenized name still refuses with the LEGACY message, whichever
        // kind it is: an apitap that predates the lock is loading into it.
        for legacy in [
            artifact_ident("orders", Artifact::Staging, PG_IDENT_MAX),
            artifact_ident("orders", Artifact::Lock, PG_IDENT_MAX),
        ] {
            let e = verdict(&mine, &[legacy.as_str()])
                .expect_err("an un-tokenized artifact is refused, never collected");
            assert!(
                format!("{e}").contains("older than 0.55.0") || format!("{e}").contains("legacy"),
                "{legacy}: {e}"
            );
        }
    }

    /// A BigQuery fence table is apitap's: discovery hides it and the namespace
    /// reservation refuses it — and a user's `_apitap_fencepost` is left alone.
    #[test]
    fn a_fence_table_is_an_artifact_and_discovery_hides_it() {
        let tok = RunId::mint_drain("s").token().to_string();
        let fence = fence_ident(&tok);
        assert!(fence.starts_with("_apitap_fence_"), "{fence}");
        assert!(is_artifact(&fence), "{fence}");
        assert!(is_artifact("_apitap_fence_0abcdefl123wxyz"));
        assert!(
            !is_artifact("_apitap_fencepost"),
            "only the prefix plus a token's own `_`"
        );
        for d in [Dialect::Postgres, Dialect::MySql] {
            let clause = sql_exclusion("table_name", d);
            assert!(
                clause.contains("apitap") && clause.contains("fence"),
                "{d:?}: {clause}"
            );
        }
        assert!(sql_exclusion("t", Dialect::Postgres).contains(r"NOT LIKE '\_apitap\_fence\_%'"));
        assert!(
            sql_exclusion("t", Dialect::MySql).contains("NOT LIKE '|_apitap|_fence|_%' ESCAPE '|'")
        );
    }

    /// The tokenized name the stores build for someone else's token is the
    /// same name that run built for itself.
    #[test]
    fn a_name_built_from_a_token_is_the_runs_own_name() {
        let run = RunId::mint_drain("s");
        for &a in Artifact::ALL {
            assert_eq!(
                artifact_ident_tok("orders", a, ROOMY, run.token()),
                artifact_ident_run("orders", a, ROOMY, &run),
                "{a:?}"
            );
        }
    }

    /// A lock is a first-class artifact: reserved, namespaced, and fitting
    /// every identifier limit at every length, like the other five.
    #[test]
    fn the_lock_artifact_obeys_the_artifact_contract() {
        assert!(Artifact::ALL.contains(&Artifact::Lock));
        assert!(
            Artifact::Lock.reserved(),
            "__apitap_lock is namespaced, so reserve it"
        );
        let run = RunId::mint_token(LandKind::Swap, "postgres://h:5432/db");
        for &lim in &[PG_IDENT_MAX, MY_IDENT_MAX, ROOMY] {
            let name = artifact_ident_run("orders", Artifact::Lock, lim, &run);
            assert!(name.len() <= lim, "{lim}: {} bytes", name.len());
            let p = parse_peer(&name, Artifact::Lock).expect("a lock name must parse");
            assert_eq!(p.token, run.token());
            assert!(is_artifact(&name), "discovery must exclude it: {name}");
        }
        // and it is not confused with any other kind
        assert_eq!(
            classify(
                &artifact_ident_run("orders", Artifact::Lock, PG_IDENT_MAX, &run),
                "orders",
                Artifact::Lock,
                PG_IDENT_MAX,
                &run,
                now_unix()
            ),
            Found::Mine
        );
    }

    /// The guard and the watermark must mean the same thing by "source".
    ///
    /// 0.55.0 minted from the RAW url while `_apitap_state` keyed on the
    /// normalized origin, so these two spellings of ONE server shared a
    /// watermark and got different `source_hash` values. `peer_blocks` then
    /// called them fan-in — two unrelated sources into one table, which IS
    /// allowed — and refused neither, so both read watermark W and both landed
    /// the same delta. A destination without a unique key kept every row twice
    /// under two green runs.
    ///
    /// It drives `dispatch::mint_run`, the function the transfer path actually
    /// calls, NOT `source_origin` directly: a test that normalizes the URL
    /// itself passes even when the production call site does not, which is the
    /// shape of bug this release is fixing elsewhere. Revert `mint_run` to
    /// `src_url` and this test fails.
    #[test]
    fn aliased_urls_share_one_source_hash() {
        use crate::pipeline::dispatch::mint_run;
        use crate::Mode;

        fn hash_of(mode: Mode, url: &str) -> String {
            let id = mint_run(mode, url).expect("a bulk mode mints");
            parse_peer(
                &artifact_ident_run("t", Artifact::Staging, PG_IDENT_MAX, &id),
                Artifact::Staging,
            )
            .expect("a name this module minted must parse")
            .source_hash
        }

        // Every way ONE server gets spelled differently: scheme alias, elided
        // default port, different credentials, an added query parameter.
        let spellings = [
            "postgres://bench:pw@127.0.0.1:5432/bench",
            "postgresql://bench:pw@127.0.0.1:5432/bench",
            "postgres://bench:pw@127.0.0.1/bench",
            "postgresql://other:different@127.0.0.1/bench?application_name=x",
        ];
        let want = hash_of(Mode::Append, spellings[0]);
        for u in &spellings {
            assert_eq!(
                hash_of(Mode::Append, u),
                want,
                "one server, one source hash: {u}"
            );
        }

        // …and the peers built from them refuse each other rather than reading
        // as fan-in.
        let a = peer(
            LandKind::Incremental,
            &crate::pipeline::source_origin(spellings[0]),
        );
        let b = peer(
            LandKind::Incremental,
            &crate::pipeline::source_origin(spellings[3]),
        );
        assert!(
            peer_blocks(&a, &b),
            "same source must be refused, not read as fan-in"
        );

        // The other half of the matrix must still hold: a genuinely DIFFERENT
        // server is fan-in and stays ALLOWED. Without this assertion the fix
        // "refuse everything" would pass, and that removes a capability the
        // manual advertises.
        let elsewhere = hash_of(Mode::Append, "postgres://bench:pw@10.0.0.9:5432/bench");
        assert_ne!(
            elsewhere, want,
            "two servers must not collapse into one hash"
        );
        let far = peer(
            LandKind::Incremental,
            &crate::pipeline::source_origin("postgres://bench:pw@10.0.0.9:5432/bench"),
        );
        assert!(
            !peer_blocks(&a, &far),
            "fan-in from two servers must still pass"
        );
    }

    /// Everything a concurrent run needs must survive the round trip through a
    /// table name — that is the whole premise, and if it does not hold the
    /// peer check silently degrades to "no peers found".
    #[test]
    fn a_minted_token_round_trips_through_the_name() {
        for &a in Artifact::ALL {
            for &lim in &[PG_IDENT_MAX, MY_IDENT_MAX, ROOMY] {
                let id = RunId::mint_token(LandKind::Incremental, "postgres://h/db::orders");
                let name = artifact_ident_run("orders", a, lim, &id);
                assert!(name.len() <= lim, "{:?} at {lim}: {} bytes", a, name.len());
                let p = parse_peer(&name, a).expect("must parse");
                assert_eq!(p.kind, LandKind::Incremental);
                assert!(name.ends_with(a.suffix()), "suffix stays terminal: {name}");
                assert_eq!(is_artifact(&name), a.reserved());
            }
        }
    }

    /// The invariants `artifact_ident` has, the tokenized form must have too —
    /// at every length, or a long table name loses them exactly where the
    /// original bug lived.
    #[test]
    fn a_tokenized_name_keeps_every_naming_invariant() {
        for &a in Artifact::ALL {
            for &lim in &[PG_IDENT_MAX, MY_IDENT_MAX] {
                for n in [1usize, 30, 31, 32, 46, 47, 63, 64, 200] {
                    let bare = "t".repeat(n);
                    let id = RunId::mint_token(LandKind::Swap, "s");
                    let name = artifact_ident_run(&bare, a, lim, &id);
                    assert!(
                        name.len() <= lim,
                        "{:?} bare={n} lim={lim}: {}",
                        a,
                        name.len()
                    );
                    assert_ne!(name, bare, "never equal to its own table");
                    assert!(name.ends_with(a.suffix()));
                    assert!(parse_peer(&name, a).is_some(), "{name}");
                }
            }
        }
    }

    /// Two runs must never mint the same name — that is the entire defence,
    /// so this asserts a guarantee rather than a likelihood. It failed on the
    /// first draft, which hashed the clock into 36^3 values: 500 mints collide
    /// 93% of the time at that width. Inside one process the nonce is now a
    /// counter, so the property is exact.
    #[test]
    fn two_runs_never_mint_the_same_name() {
        let mut seen = std::collections::HashSet::new();
        for _ in 0..50_000 {
            let id = RunId::mint_token(LandKind::Swap, "postgres://h/db::orders");
            let name = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &id);
            assert!(seen.insert(name.clone()), "collision: {name}");
        }
    }

    /// The sweep pattern has to match what the minter produces. These two are
    /// used in different files and drift apart silently if nothing pins them.
    #[test]
    fn the_match_pattern_brackets_every_name_the_minter_makes() {
        for &a in Artifact::ALL {
            for n in [5usize, 40, 100] {
                let bare = "x".repeat(n);
                let (head, suffix) = artifact_match(&bare, a, PG_IDENT_MAX);
                let id = RunId::mint_token(LandKind::Cdc, "s");
                let name = artifact_ident_run(&bare, a, PG_IDENT_MAX, &id);
                assert!(name.starts_with(&head), "head {head} vs {name}");
                assert!(name.ends_with(suffix), "suffix {suffix} vs {name}");
                assert_eq!(name.len(), head.len() + RUN_TOKEN_LEN + suffix.len());
            }
        }
    }

    /// A name from before tokens existed must not parse as a peer — otherwise
    /// an old orphan reads as a live run and blocks every future run forever.
    #[test]
    fn an_untokenized_name_is_not_mistaken_for_a_peer() {
        let old = artifact_ident("orders", Artifact::Staging, PG_IDENT_MAX);
        assert_eq!(old, "orders__apitap_staging");
        assert!(parse_peer(&old, Artifact::Staging).is_none());
        // And something that merely ends the same way is not one either.
        assert!(parse_peer("__apitap_staging", Artifact::Staging).is_none());
        assert!(parse_peer("x__apitap_staging", Artifact::Staging).is_none());
    }

    /// The matrix. Fan-in — two DIFFERENT sources appending into one table — is
    /// a capability the manual advertises, and the first draft of this design
    /// would have removed it. Same-source appends are the duplicate-row bug.
    #[test]
    fn the_matrix_refuses_what_collides_and_permits_fan_in() {
        let a1 = peer(LandKind::Incremental, "postgres://h/db::orders");
        let a2 = peer(LandKind::Incremental, "postgres://h/db::orders");
        let b = peer(LandKind::Incremental, "mysql://other/db::orders");
        let r = peer(LandKind::Swap, "postgres://h/db::orders");
        let c = peer(LandKind::Cdc, "postgres://h/db::orders");

        assert!(
            peer_blocks(&a1, &a2),
            "same source appending twice = duplicate rows"
        );
        assert!(
            !peer_blocks(&a1, &b),
            "fan-in from two sources must stay allowed"
        );
        assert!(!peer_blocks(&b, &a1), "and it is symmetric");

        for other in [&a1, &b, &c] {
            assert!(peer_blocks(&r, other), "a swap coexists with nothing");
            assert!(peer_blocks(other, &r), "and nothing coexists with a swap");
        }
        assert!(peer_blocks(&c, &a1), "a CDC drain owns the watermark");
        assert!(peer_blocks(&c, &c), "including against another drain");
    }

    /// The age gate the reap depends on: a token minted now must read as now.
    #[test]
    fn the_start_time_is_readable_from_the_name() {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let p = peer(LandKind::Swap, "s");
        assert!(
            p.started_unix <= now && now - p.started_unix < 5,
            "started {} vs now {now}",
            p.started_unix
        );
    }

    // ── classification ────────────────────────────────────────────────────

    /// The bug the review found in six sinks at once: a pattern anchored at
    /// only one end lets a run reap a DIFFERENT table's workspace.
    #[test]
    fn a_siblings_artifact_is_never_mistaken_for_ours() {
        let run = RunId::mint_token(LandKind::Swap, "s");
        let now = now_unix();
        for &a in Artifact::ALL {
            // `orders` and `orders_items` share a prefix, which is entirely
            // ordinary, and their artifacts must not see each other.
            let theirs = artifact_ident_run("orders_items", a, PG_IDENT_MAX, &run);
            assert_eq!(
                classify(&theirs, "orders", a, PG_IDENT_MAX, &run, now),
                Found::Foreign,
                "{:?}: {theirs}",
                a
            );
            // And the reverse: the longer name must not claim the shorter's.
            let ours = artifact_ident_run("orders", a, PG_IDENT_MAX, &run);
            assert_eq!(
                classify(&ours, "orders_items", a, PG_IDENT_MAX, &run, now),
                Found::Foreign,
                "{:?}: {ours}",
                a
            );
        }
    }

    /// One RunId is shared by every table in a multi-table run, so a run must
    /// recognise its own work — otherwise a long run outlives the horizon and
    /// collects its own sibling's LIVE staging, or reads it as a peer and
    /// refuses itself.
    #[test]
    fn a_run_recognises_its_own_artifacts_however_old_they_are() {
        let run = RunId::mint_token(LandKind::Swap, "s");
        let mine = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &run);
        // Far past any horizon: ownership is checked before age, on purpose.
        let much_later = now_unix() + 10_000_000;
        assert_eq!(
            classify(
                &mine,
                "orders",
                Artifact::Staging,
                PG_IDENT_MAX,
                &run,
                much_later
            ),
            Found::Mine
        );
    }

    /// A foreign artifact is NEVER collected on age, however old its token
    /// looks. The token records when the RUN started, not when the object was
    /// made, so on a long load the two are hours apart — and collecting a live
    /// workspace is silent data loss on BigQuery and the object stores.
    /// Refusing is the safe action; collecting needs evidence this does not
    /// have.
    #[test]
    fn a_foreign_artifact_is_never_collected_on_age_alone() {
        let ours = RunId::mint_token(LandKind::Swap, "a");
        let theirs = RunId::mint_token(LandKind::Swap, "b");
        let name = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &theirs);
        for at in [now_unix(), now_unix() + 10_000_000] {
            assert!(
                matches!(
                    classify(&name, "orders", Artifact::Staging, PG_IDENT_MAX, &ours, at),
                    Found::Live(_)
                ),
                "a peer stays a peer at every age — see classify's comment"
            );
        }
    }

    /// The one name an older apitap wrote is REFUSED, not collected.
    ///
    /// It said `Found::Dead` until 0.55.1 and every sink deleted it on sight.
    /// But an apitap ≤0.54.0 is USING that name while it loads, and the two
    /// versions meet in exactly the situation an upgrade creates. Deleting it
    /// mid-load is silent truncation on BigQuery and the object stores — the
    /// defect this whole mechanism exists to remove, committed by the version
    /// that removes it.
    ///
    /// The cost is a manual drop for a genuine pre-0.55 orphan, once. That is
    /// the same cost already accepted for tokenized leftovers, and the rule is
    /// the same rule: nothing is collected on a guess.
    #[test]
    fn the_pre_token_name_is_refused_not_collected() {
        let run = RunId::mint_token(LandKind::Swap, "s");
        for &a in Artifact::ALL {
            let legacy = artifact_ident("orders", a, PG_IDENT_MAX);
            assert_eq!(
                classify(&legacy, "orders", a, PG_IDENT_MAX, &run, now_unix()),
                Found::Legacy,
                "{:?}: {legacy}",
                a
            );
        }
        // And the refusal has to be actionable: it names the object and tells
        // the operator what to check before removing it.
        let msg = format!(
            "{}",
            legacy_error("public.orders", "orders__apitap_staging")
        );
        assert!(
            msg.contains("orders__apitap_staging"),
            "names the object: {msg}"
        );
        assert!(
            msg.contains("older than 0.55.0"),
            "names what to look for: {msg}"
        );
    }

    /// Anything else beside the table is none of our business.
    #[test]
    fn an_unrelated_name_is_left_alone() {
        let run = RunId::mint_token(LandKind::Swap, "s");
        let now = now_unix();
        for name in [
            "orders",
            "orders_backup",
            "orders__apitap_stagingX",
            "totally_unrelated",
            "__apitap_staging",
        ] {
            assert_eq!(
                classify(name, "orders", Artifact::Staging, PG_IDENT_MAX, &run, now),
                Found::Foreign,
                "{name}"
            );
        }
    }

    /// The wording bug the review found: with reaping switched off, six sinks
    /// told the operator to wait 0 seconds for a cleanup that never happens.
    #[test]
    fn the_refusal_tells_the_truth_about_collection() {
        let mine = PeerRun {
            started_unix: 100,
            kind: LandKind::Swap,
            source_hash: "aaa".into(),
            token: "_x".into(),
        };
        let peer = PeerRun {
            started_unix: 40,
            kind: LandKind::Incremental,
            source_hash: "bbb".into(),
            token: "_y".into(),
        };
        // NO LEASE — a staging object, a pre-lease lock, an operator's plant.
        // Nothing will ever collect it, and the words must not suggest otherwise.
        let msg = format!(
            "{}",
            locked_error(
                "public.orders",
                "orders_x__apitap_staging",
                &mine,
                &peer,
                100,
                None
            )
        );
        assert!(msg.contains("60s ago"), "{msg}");
        assert!(
            msg.contains("appending to it"),
            "names what the peer is doing: {msg}"
        );
        assert!(
            msg.contains("throws the other's work away"),
            "names why: {msg}"
        );
        assert!(msg.contains("max_active_runs"), "names the remedy: {msg}");
        // The recovery instruction must name the object and must not promise a
        // cleanup that does not exist — an earlier draft told the operator to
        // wait N seconds for one.
        assert!(
            msg.contains("orders_x__apitap_staging"),
            "names the object: {msg}"
        );
        assert!(msg.contains("remove"), "{msg}");
        assert!(
            !msg.contains("nothing for you to do"),
            "promises no cleanup: {msg}"
        );

        // A LIVE lease: the peer is renewing, so the honest instruction is to
        // do nothing, and the deadline has to be in the message or an operator
        // cannot tell a wait from a wedge.
        let live = crate::lease::Lease {
            expires_in: 58,
            collected: false,
        };
        let msg = format!(
            "{}",
            locked_error(
                "public.orders",
                "orders_y__apitap_lock",
                &mine,
                &peer,
                100,
                Some(&live)
            )
        );
        assert!(msg.contains("58s"), "names the deadline: {msg}");
        assert!(msg.contains("nothing for you to do"), "{msg}");
        assert!(
            !msg.contains("nothing collects it on its own"),
            "must not repeat the no-collection sentence when there IS one: {msg}"
        );

        // A LAPSED lease whose claim could not be taken: the owner holds the
        // row, which is evidence it is alive INSIDE an apply.
        let busy = crate::lease::Lease {
            expires_in: -5,
            collected: false,
        };
        let msg = format!(
            "{}",
            locked_error(
                "public.orders",
                "orders_y__apitap_lock",
                &mine,
                &peer,
                100,
                Some(&busy)
            )
        );
        assert!(msg.contains("applying a window right now"), "{msg}");
        assert!(msg.contains("Nothing for you to do"), "{msg}");
    }

    /// What a DRAIN announces may be collected — its lock AND its staging
    /// marker, both empty by construction. What a bulk run leaves may not, at
    /// any age: its staging holds data, its lock carries no lease. Neither may
    /// a pre-lease name. This is the line between "self-healing" and "silent
    /// truncation", and it is one function.
    ///
    /// Until 0.57.0 this said "only a lock": a drain wrote no staging, so a
    /// Cdc-token staging object could not exist. It does now (the marker a
    /// 0.55.1 reader needs), so that assertion is deliberately reversed here.
    #[test]
    fn only_a_drains_markers_are_collectable() {
        let mine = RunId::mint_bulk(BulkKind::Swap, "postgres://h:5432/db");
        let drain = RunId::mint_drain("postgres://other:5432/db");
        let swap = RunId::mint_bulk(BulkKind::Swap, "postgres://other:5432/db");
        let app = RunId::mint_bulk(BulkKind::Incremental, "postgres://other:5432/db");
        let name = |a, r: &RunId| artifact_ident_run("orders", a, PG_IDENT_MAX, r);
        let cases = [
            (
                name(Artifact::Lock, &drain),
                Some(drain.token().to_string()),
            ),
            (
                name(Artifact::Staging, &drain),
                Some(drain.token().to_string()),
            ),
            (name(Artifact::Lock, &swap), None),
            (name(Artifact::Staging, &swap), None),
            (name(Artifact::Staging, &app), None),
            (
                artifact_ident("orders", Artifact::Staging, PG_IDENT_MAX),
                None,
            ),
        ];
        for (n, want) in &cases {
            let scan = blockers(
                "orders",
                PG_IDENT_MAX,
                &mine,
                GUARDED,
                [(n.as_str(), n.as_str())],
            );
            assert_eq!(scan.blockers.len(), 1, "{n} must block a replace: {scan:?}");
            let got = collectable(&scan.blockers[0]).map(str::to_string);
            assert_eq!(&got, want, "{n}");
        }
        // The token handed back is the PEER's, never this run's: the claim is
        // made against the row the dead run wrote.
        assert_ne!(cases[0].1.as_deref(), Some(mine.token()));
    }

    /// A leftover is "mine" only by EXACT token, and a lock is never one: a
    /// run's own lock is its announcement, and deleting it mid-scan would
    /// un-announce the run. A different run of the same table is a peer.
    #[test]
    fn mine_leftovers_is_exact_token() {
        let run = RunId::mint_bulk(BulkKind::Swap, "postgres://h:5432/db");
        let other = RunId::mint_bulk(BulkKind::Swap, "postgres://h:5432/db");
        let kinds = [Artifact::Lock, Artifact::Staging, Artifact::Old];
        let n = |a, r: &RunId| artifact_ident_run("orders", a, MY_IDENT_MAX, r);
        let (my_staging, my_old, my_lock) = (
            n(Artifact::Staging, &run),
            n(Artifact::Old, &run),
            n(Artifact::Lock, &run),
        );
        let their_staging = n(Artifact::Staging, &other);
        let listed = [&my_staging, &my_old, &my_lock, &their_staging];
        let scan = blockers(
            "orders",
            MY_IDENT_MAX,
            &run,
            &kinds,
            listed.iter().map(|x| (x.as_str(), x.as_str())),
        );
        assert_eq!(
            scan.mine_leftovers,
            vec![my_staging.clone(), my_old.clone()],
            "own staging and own Old are leftovers; own lock is not"
        );
        assert_eq!(
            scan.blockers.len(),
            1,
            "the other run's staging blocks: {scan:?}"
        );
        assert_eq!(scan.blockers[0].name(), their_staging);
    }

    /// The listing's RAW name is what gets refused and dropped; the CANONICAL
    /// one is what gets classified. They differ on BigQuery (`_N` workers).
    #[test]
    fn a_blocker_carries_the_raw_name_it_was_listed_as() {
        let run = RunId::mint_bulk(BulkKind::Swap, "s");
        let peer = RunId::mint_bulk(BulkKind::Swap, "t");
        let canonical = artifact_ident_run("orders", Artifact::Staging, ROOMY, &peer);
        let raw = format!("{canonical}_3");
        let scan = blockers(
            "orders",
            ROOMY,
            &run,
            GUARDED,
            [(canonical.as_str(), raw.as_str())],
        );
        assert_eq!(scan.blockers.len(), 1);
        assert_eq!(scan.blockers[0].name(), raw);
    }

    // ── lineage: a run nested in another ─────────────────────────────────

    /// The CDC bootstrap's full load is a child of the drain. It must neither
    /// yield to the drain's lock nor be yielded to by it — and a third run is a
    /// peer to both, as it always was.
    #[test]
    fn a_child_run_owns_its_parents_lock_one_way() {
        let src = "postgres://h:5432/db";
        let parent = RunId::mint_drain(src);
        let child = RunId::mint_within(BulkKind::Swap, src, &parent);
        let other = RunId::mint_drain(src);
        let lock = |r: &RunId| artifact_ident_run("orders", Artifact::Lock, PG_IDENT_MAX, r);
        let (parent_lock, child_lock, other_lock) = (lock(&parent), lock(&child), lock(&other));
        let now = now_unix();
        assert_eq!(
            classify(
                &parent_lock,
                "orders",
                Artifact::Lock,
                PG_IDENT_MAX,
                &child,
                now
            ),
            Found::Parent,
            "the child must not yield to the drain that spawned it"
        );
        assert!(
            matches!(
                classify(
                    &child_lock,
                    "orders",
                    Artifact::Lock,
                    PG_IDENT_MAX,
                    &parent,
                    now
                ),
                Found::Live(_)
            ),
            "one-directional: the parent does not own its child"
        );
        assert!(
            matches!(
                classify(
                    &other_lock,
                    "orders",
                    Artifact::Lock,
                    PG_IDENT_MAX,
                    &child,
                    now
                ),
                Found::Live(_)
            ),
            "an unrelated drain is still a peer"
        );
        let scan = blockers(
            "orders",
            PG_IDENT_MAX,
            &child,
            GUARDED,
            [
                (parent_lock.as_str(), parent_lock.as_str()),
                (other_lock.as_str(), other_lock.as_str()),
            ],
        );
        assert_eq!(scan.blockers.len(), 1, "{scan:?}");
        assert_eq!(scan.blockers[0].name(), other_lock);
        assert!(
            scan.mine_leftovers.is_empty(),
            "the parent's lock is never the child's to drop"
        );
    }

    /// What keeps every "delete my leftovers" path away from the parent's
    /// marker: the child sees it as `Parent`, never `Mine`.
    #[test]
    fn a_childs_view_of_its_parents_staging_is_never_mine() {
        let src = "postgres://h:5432/db";
        let parent = RunId::mint_drain(src);
        let child = RunId::mint_within(BulkKind::Swap, src, &parent);
        let marker = artifact_ident_run("orders", Artifact::Staging, PG_IDENT_MAX, &parent);
        assert_eq!(
            classify(
                &marker,
                "orders",
                Artifact::Staging,
                PG_IDENT_MAX,
                &child,
                now_unix()
            ),
            Found::Parent
        );
        let scan = blockers(
            "orders",
            PG_IDENT_MAX,
            &child,
            GUARDED,
            [(marker.as_str(), marker.as_str())],
        );
        assert!(
            scan.blockers.is_empty() && scan.mine_leftovers.is_empty(),
            "{scan:?}"
        );
    }

    // ── compatibility across releases ────────────────────────────────────

    use compat::{Generation, KNOWN_HOLES, ROLLBACK_LEAKS};

    fn meets(a: &[Artifact], b: &[Artifact]) -> bool {
        a.iter().any(|x| b.contains(x))
    }

    /// Every supported older reader must see a run of every kind this release
    /// can start — or a rolling upgrade runs two writers over one table.
    #[test]
    fn every_supported_reader_sees_a_current_run() {
        // <0.55.0 is refused as Legacy, never coexisted with, so it is no reader
        // this table has to satisfy — and it scans nothing.
        assert!(!Generation::SUPPORTED.contains(&Generation::G0));
        assert!(Generation::G0.scans().is_empty());
        for &reader in Generation::SUPPORTED {
            for kind in [LandKind::Swap, LandKind::Incremental, LandKind::Cdc] {
                assert!(
                    meets(Generation::CURRENT.announces(kind), reader.scans()),
                    "a {} reader scans {:?} and cannot see a current {kind:?} run, \
                         which announces {:?}",
                    reader.versions(),
                    reader.scans(),
                    Generation::CURRENT.announces(kind)
                );
            }
        }
    }

    /// The current scan sees every supported writer, except the holes this
    /// table declares — and a declared hole really is a writer that leaves
    /// nothing to see, not a stale excuse.
    #[test]
    fn current_scans_every_supported_writer_or_the_hole_is_declared() {
        for &writer in Generation::SUPPORTED {
            for kind in [LandKind::Swap, LandKind::Incremental, LandKind::Cdc] {
                let seen = meets(writer.announces(kind), Generation::CURRENT.scans());
                assert!(
                    seen || KNOWN_HOLES.contains(&(writer, kind)),
                    "a {} {kind:?} run announces {:?}, which the current scan \
                         {:?} cannot see, and no hole is declared",
                    writer.versions(),
                    writer.announces(kind),
                    Generation::CURRENT.scans()
                );
            }
        }
        for &(g, k) in KNOWN_HOLES {
            assert!(
                g.announces(k).is_empty(),
                "({}, {k:?}) is declared a hole but announces {:?} — a hole that \
                     closed must leave KNOWN_HOLES",
                g.versions(),
                g.announces(k)
            );
        }
    }

    /// What `guard::announce` creates for a run is its whole announcement minus
    /// what `prepare` creates with data: the bulk run's staging. A drain has no
    /// prepare that makes staging, so its markers are the whole announcement.
    #[test]
    fn markers_are_announced_minus_prepare() {
        for kind in [LandKind::Swap, LandKind::Incremental, LandKind::Cdc] {
            let rest: Vec<Artifact> = Generation::CURRENT
                .announces(kind)
                .iter()
                .filter(|a| !compat::markers(kind).contains(a))
                .copied()
                .collect();
            let want: &[Artifact] = if kind == LandKind::Cdc {
                &[]
            } else {
                &[Artifact::Staging]
            };
            assert_eq!(rest, want, "{kind:?}");
        }
    }

    #[test]
    fn guarded_is_the_current_scan_set() {
        assert_eq!(GUARDED, Generation::CURRENT.scans());
    }

    /// The whole-word tables the current release hides are exactly OWN_TABLES,
    /// and what a rollback to 0.55.1 leaks is derived, not remembered.
    #[test]
    fn own_tables_is_the_current_exclusion_and_rollback_leaks_are_derived() {
        assert_eq!(OWN_TABLES, Generation::CURRENT.excludes());
        for &(g, leaks) in ROLLBACK_LEAKS {
            let derived: Vec<&str> = OWN_TABLES
                .iter()
                .filter(|t| !g.excludes().contains(t))
                .copied()
                .collect();
            assert_eq!(derived, leaks, "rolling back to {}", g.versions());
        }
    }

    #[test]
    fn own_tables_are_frozen_at_four_names() {
        assert_eq!(
            OWN_TABLES,
            &[
                "_apitap_state",
                "_apitap_cdc_pending",
                "_apitap_lease",
                "_apitap_residue_journal"
            ],
            "every whole-word bookkeeping table is replicated as user data by every \
                    older generation on rollback; adding one updates ROLLBACK_LEAKS and \
                    failure-modes.md#upgrading-and-rolling-back in the same commit."
        );
        assert_eq!(OWN_TABLES.len(), 4);
    }

    /// A token says what it is, and a bulk constructor cannot say Cdc.
    #[test]
    fn a_token_reads_back_its_kind() {
        assert_eq!(RunId::mint_bulk(BulkKind::Swap, "s").kind(), LandKind::Swap);
        assert_eq!(
            RunId::mint_bulk(BulkKind::Incremental, "s").kind(),
            LandKind::Incremental
        );
        assert_eq!(RunId::mint_drain("s").kind(), LandKind::Cdc);
        let r = RunId::mint_drain("s");
        assert!(r.is_self(r.token()));
        assert!(!r.is_self(RunId::mint_drain("s").token()));
    }

    /// The lease's own arithmetic, which decides whether a lock may go.
    #[test]
    fn a_lease_is_lapsed_when_it_has_run_out_or_was_already_taken() {
        use crate::lease::Lease;
        assert!(
            !Lease {
                expires_in: 1,
                collected: false
            }
            .lapsed(),
            "still alive"
        );
        assert!(
            Lease {
                expires_in: 0,
                collected: false
            }
            .lapsed(),
            "exactly out"
        );
        assert!(Lease {
            expires_in: -1,
            collected: false
        }
        .lapsed());
        // Already collected counts as lapsed ON PURPOSE. Two collectors racing
        // one dead lock must BOTH succeed: collecting is not proceeding, and
        // each then meets the other's lock and at least one yields. Tighten this
        // to `AND NOT collected` and the second collector refuses over a lock
        // that no longer exists.
        assert!(
            Lease {
                expires_in: 9_999,
                collected: true
            }
            .lapsed(),
            "an already-taken lease must not block the second collector"
        );
    }

    /// The renewal must fit inside the TTL many times over, at every setting the
    /// env var can produce — a keeper that gets one chance is a keeper that
    /// declares a live run dead the first time a tick is late.
    #[test]
    fn a_lease_outlives_at_least_eight_renewals() {
        assert!(
            crate::lease::ttl_secs() >= 8 * crate::lease::renew_secs(),
            "ttl {} vs renew {}",
            crate::lease::ttl_secs(),
            crate::lease::renew_secs()
        );
    }

    /// Multi-byte names must not be cut through a character.
    #[test]
    fn a_utf8_name_is_cut_on_a_character_boundary() {
        for &a in Artifact::ALL {
            let out = artifact_ident(&"é".repeat(100), a, PG_IDENT_MAX);
            assert!(out.len() <= PG_IDENT_MAX);
            assert!(out.ends_with(a.suffix()));
        }
    }

    // ── state_verdict: who may read a state row (E1-E5) ──────────────────────

    fn row(wm: Option<&str>, cursor: Option<&str>, mode: Option<&str>) -> Option<StateRow> {
        Some(StateRow::new(
            wm.map(String::from),
            cursor.map(String::from),
            mode.map(String::from),
        ))
    }

    /// E1. An `append` row is the cursor lane's, and a drain is REFUSED it —
    /// never shown nothing. 0.56.0's MySQL drain filtered on mode, read no row
    /// and re-bootstrapped a table an append had built.
    #[test]
    fn state_verdict_a_cursor_row_is_foreign_to_cdc() {
        let r = row(Some("500"), Some("id"), Some("append"));
        assert!(matches!(
            state_verdict(r.clone(), Lane::Cdc),
            StateVerdict::Foreign(_)
        ));
        assert_eq!(
            state_verdict(r.clone(), Lane::Cursor { cursor: "id" }),
            StateVerdict::Mine(Some("500".into()))
        );
        let e = cdc_watermark("t", r).unwrap_err().to_string();
        assert!(
            e.contains("mode='append'") && e.contains("'id'") && e.contains("LSN"),
            "{e}"
        );
        // merge is the cursor lane too, and a row with no mode is nobody's drain
        assert!(matches!(
            state_verdict(row(Some("5"), Some("id"), Some("merge")), Lane::Cdc),
            StateVerdict::Foreign(_)
        ));
        assert!(matches!(
            state_verdict(row(Some("5"), Some("_lsn"), None), Lane::Cdc),
            StateVerdict::Foreign(_)
        ));
    }

    /// E2. A `log_based` row is the drain's, and the cursor lane is refused it
    /// whatever cursor it asks with. 0.56.0's MySQL, ClickHouse and BigQuery
    /// bulk reads took `watermark` alone and resumed from an LSN as a cursor.
    #[test]
    fn state_verdict_a_cdc_row_is_foreign_to_the_cursor_lane() {
        let r = row(Some("123456"), Some("_lsn"), Some("log_based"));
        assert_eq!(
            state_verdict(r.clone(), Lane::Cdc),
            StateVerdict::Mine(Some("123456".into()))
        );
        for cursor in ["id", "_lsn", ""] {
            assert!(
                matches!(
                    state_verdict(r.clone(), Lane::Cursor { cursor }),
                    StateVerdict::Foreign(_)
                ),
                "cursor {cursor:?} read a CDC row"
            );
        }
        let e = cursor_watermark("t", "id", r).unwrap_err().to_string();
        assert!(e.contains("CDC-managed") && e.contains("LSN"), "{e}");
        // log_based that does not track `_lsn` is not a position a drain can use
        assert!(matches!(
            state_verdict(row(Some("1"), Some("id"), Some("log_based")), Lane::Cdc),
            StateVerdict::Foreign(_)
        ));
    }

    /// E3. A cursor switch is refused naming both cursors; a row that recorded
    /// no cursor is the lane's own, and a row with no watermark falls back to
    /// the data exactly like no row.
    #[test]
    fn state_verdict_a_cursor_switch_is_foreign_and_an_unrecorded_cursor_is_not() {
        let r = row(Some("77"), Some("id"), Some("append"));
        assert!(matches!(
            state_verdict(r.clone(), Lane::Cursor { cursor: "n" }),
            StateVerdict::Foreign(_)
        ));
        let e = cursor_watermark("t", "n", r).unwrap_err().to_string();
        assert!(e.contains("'id'") && e.contains("'n'"), "{e}");
        assert_eq!(
            cursor_watermark("t", "n", row(Some("77"), None, Some("append"))).unwrap(),
            Some("77".into())
        );
        assert_eq!(
            cursor_watermark("t", "n", row(Some("77"), Some(""), None)).unwrap(),
            Some("77".into())
        );
        assert_eq!(
            cursor_watermark("t", "n", row(None, Some("n"), Some("append"))).unwrap(),
            None
        );
        assert_eq!(cursor_watermark("t", "n", None).unwrap(), None);
    }

    /// E4. The drain's own row parses; a NULL or a junk watermark is an error,
    /// never "no state" — BigQuery answered `Ok(None)` for a NULL until 0.57.0,
    /// which re-bootstraps a table whose slot has already moved on.
    #[test]
    fn state_verdict_cdc_watermark_parses_and_refuses_null_and_junk() {
        assert_eq!(cdc_watermark("t", None).unwrap(), None);
        let w = cdc_watermark("t", row(Some("42"), Some("_lsn"), Some("log_based"))).unwrap();
        assert_eq!(w.map(CdcWatermark::get), Some(42));
        let e = cdc_watermark("orders", row(None, Some("_lsn"), Some("log_based")))
            .unwrap_err()
            .to_string();
        assert!(e.contains("orders") && e.contains("NULL watermark"), "{e}");
        let e = cdc_watermark("t", row(Some("0/16B3748"), Some("_lsn"), Some("log_based")))
            .unwrap_err()
            .to_string();
        assert!(e.contains("bad LSN state '0/16B3748'"), "{e}");
        // the group drains from its minimum
        let a = cdc_watermark("a", row(Some("9"), Some("_lsn"), Some("log_based"))).unwrap();
        let b = cdc_watermark("b", row(Some("10"), Some("_lsn"), Some("log_based"))).unwrap();
        assert_eq!(
            [b, a].into_iter().flatten().min().map(CdcWatermark::get),
            Some(9)
        );
    }

    /// E5. Every `_apitap_state` read selects `watermark, cursor_col, mode`
    /// with NO predicate on the vocabulary, and `state_verdict` decides. A
    /// predicate hides the other lane's row, and a hidden row reads as a fresh
    /// destination: 0.56.0's MySQL drain (`AND mode = 'log_based'`) re-
    /// bootstrapped a table an append had built, sentinel rows and all.
    ///
    /// Comment lines are skipped; the rest of each file is lowercased with
    /// every whitespace removed, so a predicate a string continuation splits
    /// across two lines is still one needle.
    #[test]
    fn no_state_read_filters_on_mode() {
        const FILES: &[(&str, &str)] = &[
            ("logbased/dest_pg.rs", include_str!("logbased/dest_pg.rs")),
            ("logbased/dest_my.rs", include_str!("logbased/dest_my.rs")),
            ("logbased/dest_ch.rs", include_str!("logbased/dest_ch.rs")),
            ("logbased/dest_bq.rs", include_str!("logbased/dest_bq.rs")),
            ("sink/postgres.rs", include_str!("sink/postgres.rs")),
            ("sink/mysql.rs", include_str!("sink/mysql.rs")),
            ("sink/clickhouse.rs", include_str!("sink/clickhouse.rs")),
            ("sink/bigquery.rs", include_str!("sink/bigquery.rs")),
        ];
        let mut hits = Vec::new();
        for (name, src) in FILES {
            let code: String = src
                .lines()
                .filter(|l| !l.trim_start().starts_with("//"))
                .flat_map(str::chars)
                .filter(|c| !c.is_whitespace())
                .flat_map(char::to_lowercase)
                .collect();
            for kw in ["and", "where"] {
                for col in ["mode", "cursor_col"] {
                    for op in ["=", "!=", "<>", "in(", "like"] {
                        let needle = format!("{kw}{col}{op}");
                        if let Some(at) = code.find(&needle) {
                            let from = code[..at]
                                .char_indices()
                                .rev()
                                .nth(40)
                                .map_or(0, |(i, _)| i);
                            let to = (at + 60).min(code.len());
                            let to = (to..=code.len())
                                .find(|&i| code.is_char_boundary(i))
                                .unwrap();
                            hits.push(format!("{name}: …{}…", &code[from..to]));
                        }
                    }
                }
            }
        }
        assert!(
            hits.is_empty(),
            "a state read filters on the row's vocabulary:\n{}",
            hits.join("\n")
        );
    }
}
