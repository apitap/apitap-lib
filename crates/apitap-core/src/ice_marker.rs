//! Structured `v:2` Iceberg run markers, permanent `apitap.epoch` table leases,
//! background lease renewal (`MarkerKeeper`), and process-local monotonic
//! proof-of-death observation (`ProofOfDeath`).
//!
//! B328 part B (0.75.23) Commit 1 introduced the `v:2` marker, keeper, and
//! observer primitives. Commit 2 adds permanent per-table `apitap.epoch`
//! fencing, typed renewal outcomes (`Fenced` vs `MarkerRemoved`), bounded
//! renewal/stop timeouts, and outage-safe `ProofOfDeath`.

use crate::error::{Error, Result};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

/// Structured run-marker format version understood by 0.75.23+.
pub(crate) const MARKER_VERSION_V2: u32 = 2;

/// Renewal cadence on direct object stores (S3/MinIO/R2/GCS).
/// 10 missed renewals = 300s proof-of-death horizon.
pub(crate) const OBJECT_STORE_RENEW_SECS: u64 = 30;

/// Renewal cadence on managed catalog properties (e.g. AWS S3 Tables).
/// Inside the 60s-75s spec so a 10h copy produces at most ~600 lightweight
/// metadata commits. 10 missed renewals = 600s proof-of-death horizon.
pub(crate) const CATALOG_PROPS_RENEW_SECS: u64 = 60;

/// Number of missed renewal intervals required before a fresh read proves a
/// holder dead on the observer's monotonic clock.
pub(crate) const DEAD_RENEWAL_MULTIPLIER: u64 = 10;

/// Single permanent per-table Iceberg property key carrying the fencing lease.
/// Never carries `source_id` or `<group_key>` because `Mode::Replace` clears
/// every source's state on the table. Never deleted.
pub(crate) const EPOCH_PROP_KEY: &str = "apitap.epoch";

/// Permanent per-table fencing lease stored in `apitap.epoch` as
/// `"{epoch}:{holder}"`. `from_takeover` is process-local metadata indicating
/// whether this run acquired the lease via dead-holder takeover (so `prepare()`
/// fences newly-appeared tables without adding extra 0-file snapshots on normal
/// healthy runs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct EpochLease {
    pub(crate) epoch: u64,
    pub(crate) holder: String,
    pub(crate) from_takeover: bool,
}

impl EpochLease {
    pub(crate) fn new(epoch: u64, holder: impl Into<String>) -> Result<Self> {
        let holder = holder.into();
        if holder.trim().is_empty() {
            return Err(Error::InvalidInput(
                "iceberg epoch lease holder must not be empty".into(),
            ));
        }
        Ok(Self {
            epoch,
            holder,
            from_takeover: false,
        })
    }

    pub(crate) fn for_takeover(epoch: u64, holder: impl Into<String>) -> Result<Self> {
        let mut lease = Self::new(epoch, holder)?;
        lease.from_takeover = true;
        Ok(lease)
    }

    /// Compare wire identity (`epoch` and `holder`), ignoring process-local
    /// `from_takeover`.
    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.epoch == other.epoch && self.holder == other.holder
    }

    pub(crate) fn to_prop_value(&self) -> String {
        format!("{}:{}", self.epoch, self.holder)
    }

    pub(crate) fn parse(raw: &str) -> Result<Self> {
        let (epoch_str, holder) = raw.split_once(':').ok_or_else(|| {
            Error::Transfer(format!(
                "iceberg: malformed {EPOCH_PROP_KEY} value '{raw}' (expected '<epoch>:<holder>')"
            ))
        })?;
        if epoch_str.is_empty()
            || epoch_str.trim() != epoch_str
            || !epoch_str.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(Error::Transfer(format!(
                "iceberg: malformed {EPOCH_PROP_KEY} epoch in '{raw}'"
            )));
        }
        let epoch = epoch_str.parse::<u64>().map_err(|e| {
            Error::Transfer(format!(
                "iceberg: invalid {EPOCH_PROP_KEY} epoch in '{raw}': {e}"
            ))
        })?;
        if holder.trim().is_empty() {
            return Err(Error::Transfer(format!(
                "iceberg: empty {EPOCH_PROP_KEY} holder in '{raw}'"
            )));
        }
        Ok(Self {
            epoch,
            holder: holder.to_string(),
            from_takeover: false,
        })
    }
}

/// Loss rule for `apitap.epoch`: returns `true` when `(meta_epoch, meta_holder)`
/// supersedes `(my_epoch, my_holder)`.
pub(crate) fn is_fenced_by(
    meta_epoch: u64,
    meta_holder: &str,
    my_epoch: u64,
    my_holder: &str,
) -> bool {
    meta_epoch > my_epoch || (meta_epoch == my_epoch && meta_holder != my_holder)
}

#[allow(dead_code)]
pub(crate) fn parse_table_epoch(props: &HashMap<String, String>) -> Option<EpochLease> {
    props
        .get(EPOCH_PROP_KEY)
        .and_then(|raw| EpochLease::parse(raw).ok())
}

pub(crate) fn parse_table_epoch_strict(
    props: &HashMap<String, String>,
) -> Result<Option<EpochLease>> {
    match props.get(EPOCH_PROP_KEY) {
        None => Ok(None),
        Some(raw) => EpochLease::parse(raw).map(Some),
    }
}

pub(crate) fn check_epoch_props(
    props: &HashMap<String, String>,
    mine: &EpochLease,
) -> Result<()> {
    if let Some(cur) = parse_table_epoch_strict(props)? {
        if is_fenced_by(cur.epoch, &cur.holder, mine.epoch, &mine.holder) {
            return Err(Error::Fenced(format!(
                "table {EPOCH_PROP_KEY} advanced to {}:{} (ours is {}:{})",
                cur.epoch, cur.holder, mine.epoch, mine.holder
            )));
        }
    }
    Ok(())
}

pub(crate) fn epoch_hook_for(mine: &EpochLease) -> CatalogEpochHook {
    let mine = mine.clone();
    Arc::new(move |props| check_epoch_props(props, &mine))
}

/// Active `v:2` lease lock error formatted for `agent-0.75.23`'s
/// `dead_after + 180s` warning gate and `agent-rs` quiet waiting handover.
/// Intentionally omits `metadata/apitap-runs/`, `apitap.run.*`, and any manual
/// deletion instruction so no console delete CTA is ever triggered.
pub(crate) fn v2_active_lock_error(
    dest_label: &str,
    marker: &RunMarkerV2,
    observed_for: Duration,
) -> Error {
    let dead_secs = marker.dead_after().as_secs();
    let observed_secs = observed_for.as_secs();
    Error::Locked(format!(
        "{dest_label}: another apitap run is already loading this table — \
         iceberg v2 lease active (renew_secs={}, dead_after={dead_secs}s, \
         observed_unchanged={observed_secs}s). If that run stops renewing, \
         takeover happens automatically after {dead_secs}s — nothing for you to do.",
        marker.renew_secs,
    ))
}

pub(crate) fn compute_next_epoch(
    table_epochs: impl IntoIterator<Item = u64>,
    marker_epochs: impl IntoIterator<Item = u64>,
) -> u64 {
    table_epochs
        .into_iter()
        .chain(marker_epochs)
        .max()
        .unwrap_or(0)
        .saturating_add(1)
}

/// Structured `v:2` marker payload written to `metadata/apitap-runs/<marker>`
/// (ObjectStore) or `apitap.run.<marker>` (CatalogProperties).
///
/// Canonical wire shape:
/// `{"v":2,"holder":"<my_holder>","epoch":<my_epoch>,"seq":<u64>,"renew_secs":<u64>,"takeover":<bool>}`.
///
/// Missing `"takeover"` in older `v:2` JSON deserializes as `true` so ambiguous
/// markers are never deleted by the fast-path stale-marker cleanup.
fn default_takeover_true() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunMarkerV2 {
    pub(crate) v: u32,
    pub(crate) holder: String,
    pub(crate) epoch: u64,
    pub(crate) seq: u64,
    pub(crate) renew_secs: u64,
    #[serde(default = "default_takeover_true")]
    pub(crate) takeover: bool,
}

impl RunMarkerV2 {
    /// Construct a validated `v:2` marker (`holder` non-empty, `renew_secs > 0`).
    pub(crate) fn new(
        holder: impl Into<String>,
        epoch: u64,
        seq: u64,
        renew_secs: u64,
    ) -> Result<Self> {
        let holder = holder.into();
        if holder.trim().is_empty() {
            return Err(Error::InvalidInput(
                "iceberg run marker holder must not be empty".into(),
            ));
        }
        if renew_secs == 0 {
            return Err(Error::InvalidInput(
                "iceberg run marker renew_secs must be > 0".into(),
            ));
        }
        Ok(Self {
            v: MARKER_VERSION_V2,
            holder,
            epoch,
            seq,
            renew_secs,
            takeover: false,
        })
    }

    pub(crate) fn with_takeover(mut self, takeover: bool) -> Self {
        self.takeover = takeover;
        self
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.v == MARKER_VERSION_V2 && !self.holder.trim().is_empty() && self.renew_secs > 0
    }

    /// Automatic dead-holder takeover is permitted ONLY for `v:2` markers with
    /// `epoch >= 1`. `epoch == 0` belongs to Append/Merge runs that do not
    /// check `apitap.epoch` on commit and must stay manual-only.
    pub(crate) fn is_auto_recoverable(&self) -> bool {
        self.is_valid() && self.epoch >= 1
    }

    pub(crate) fn with_seq(&self, seq: u64) -> Self {
        Self {
            v: self.v,
            holder: self.holder.clone(),
            epoch: self.epoch,
            seq,
            renew_secs: self.renew_secs,
            takeover: self.takeover,
        }
    }

    /// Monotonic silence horizon (`10 * renew_secs`, saturating on overflow).
    pub(crate) fn dead_after(&self) -> Duration {
        Duration::from_secs(self.renew_secs.saturating_mul(DEAD_RENEWAL_MULTIPLIER))
    }

    pub(crate) fn to_json(&self) -> String {
        serde_json::to_string(self).expect("RunMarkerV2 serializes")
    }

    pub(crate) fn to_json_bytes(&self) -> Vec<u8> {
        self.to_json().into_bytes()
    }
}

/// Result of parsing a marker body/property value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ParsedRunMarker {
    /// Valid structured `v:2` JSON marker.
    V2(RunMarkerV2),
    /// Legacy `<= 0.75.21` ASCII / non-JSON marker; never auto-recoverable.
    Legacy,
    /// JSON object (or non-UTF-8 bytes) with unknown `v != 2`, empty `holder`,
    /// `renew_secs == 0`, or malformed/unknown fields; never auto-recoverable.
    Invalid(String),
}

impl ParsedRunMarker {
    #[allow(dead_code)]
    pub(crate) fn as_v2(&self) -> Option<&RunMarkerV2> {
        match self {
            Self::V2(m) => Some(m),
            Self::Legacy | Self::Invalid(_) => None,
        }
    }

    #[allow(dead_code)]
    pub(crate) fn is_manual_only(&self) -> bool {
        !matches!(self, Self::V2(_))
    }
}

/// Strictly parse a marker payload string.
///
/// Non-JSON payloads (not starting with `{` after trimming) are classified as
/// [`ParsedRunMarker::Legacy`] so `<= 0.75.21` markers stay manual-only forever.
/// JSON objects must strictly match `v == 2`, non-empty `holder`,
/// `renew_secs > 0`, and contain no unknown fields.
pub(crate) fn parse_run_marker(raw: &str) -> ParsedRunMarker {
    let trimmed = raw.trim();
    if !trimmed.starts_with('{') {
        return ParsedRunMarker::Legacy;
    }
    match serde_json::from_str::<RunMarkerV2>(trimmed) {
        Err(e) => ParsedRunMarker::Invalid(format!("malformed v2 marker JSON: {e}")),
        Ok(m) if m.v != MARKER_VERSION_V2 => {
            ParsedRunMarker::Invalid(format!("unsupported marker version {}", m.v))
        }
        Ok(m) if m.holder.trim().is_empty() => {
            ParsedRunMarker::Invalid("marker holder must not be empty".into())
        }
        Ok(m) if m.renew_secs == 0 => {
            ParsedRunMarker::Invalid("marker renew_secs must be > 0".into())
        }
        Ok(m) => ParsedRunMarker::V2(m),
    }
}

pub(crate) fn parse_run_marker_bytes(raw: &[u8]) -> ParsedRunMarker {
    match std::str::from_utf8(raw) {
        Ok(s) => parse_run_marker(s),
        Err(_) => ParsedRunMarker::Invalid("non-UTF-8 marker payload".into()),
    }
}

/// Outcome of a conditional object-store write (`If-Match` on S3-compatible
/// stores, `ifGenerationMatch` on GCS).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ConditionalPut {
    /// Object was updated; carries the new ETag / generation when returned.
    Written { etag: Option<String> },
    /// Precondition failed (412/409/404): another writer changed or deleted it.
    PreconditionFailed,
    /// Backend does not support conditional PUT (501 / S3 `NotImplemented`).
    Unsupported,
}

/// Hook evaluated against `TableMetadata::properties()` from the exact same
/// `meta` read whose `uuid()` and `current_snapshot_id()` are attached to
/// `TableRequirement`. Returning `Err(Error::Fenced(_))` stops renewal with
/// [`RenewOutcome::Fenced`]; corrupt/non-`Fenced` errors propagate as errors
/// without falsely claiming takeover.
pub(crate) type CatalogEpochHook =
    Arc<dyn Fn(&HashMap<String, String>) -> Result<()> + Send + Sync>;

/// Shared early-abort signal tripped strictly on [`RenewOutcome::Fenced`] or
/// an `Error::Fenced` response from the catalog.
#[derive(Clone, Default)]
pub(crate) struct FenceSignal {
    fenced: Arc<AtomicBool>,
    reason: Arc<Mutex<Option<String>>>,
    on_fence: Arc<Mutex<Option<Arc<dyn Fn(&str) + Send + Sync>>>>,
}

impl FenceSignal {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn with_callback(cb: Arc<dyn Fn(&str) + Send + Sync>) -> Self {
        Self {
            fenced: Arc::new(AtomicBool::new(false)),
            reason: Arc::new(Mutex::new(None)),
            on_fence: Arc::new(Mutex::new(Some(cb))),
        }
    }

    pub(crate) fn set_callback(&self, cb: Arc<dyn Fn(&str) + Send + Sync>) {
        *self.on_fence.lock().unwrap_or_else(|e| e.into_inner()) = Some(cb.clone());
        if self.is_fenced() {
            let reason = self
                .reason()
                .unwrap_or_else(|| "table lease superseded".into());
            cb(&reason);
        }
    }

    pub(crate) fn trip(&self, reason: impl Into<String>) {
        let msg = reason.into();
        let effective = {
            let mut slot = self.reason.lock().unwrap_or_else(|e| e.into_inner());
            if slot.is_none() {
                *slot = Some(msg);
            }
            slot.clone().unwrap_or_default()
        };
        self.fenced.store(true, Ordering::Release);
        let cb = self
            .on_fence
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(f) = cb {
            f(&effective);
        }
    }

    pub(crate) fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    pub(crate) fn reason(&self) -> Option<String> {
        self.reason
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn check(&self) -> Result<()> {
        if self.is_fenced() {
            return Err(Error::Fenced(
                self.reason()
                    .unwrap_or_else(|| "table lease superseded".into()),
            ));
        }
        Ok(())
    }
}

/// Outcome of one renewal tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RenewOutcome {
    Renewed,
    /// Table `apitap.epoch` lost or marker superseded by another holder/epoch.
    /// Stops renewal AND trips [`FenceSignal`] to abort the copy early with
    /// [`Error::Fenced`].
    Fenced(String),
    /// Marker object/property (or table) vanished without epoch loss (e.g.
    /// deleted manually). Stops renewal without aborting the copy early.
    MarkerRemoved(String),
}

#[async_trait::async_trait]
pub(crate) trait MarkerRenewer: Send + Sync + 'static {
    async fn renew(&self, seq: u64) -> Result<RenewOutcome>;

    /// Called when a renewal tick hits the per-renewal timeout so backends
    /// with cached precondition tokens (e.g. S3 ETags / GCS generations) can
    /// clear them and force a fresh read on the next tick.
    async fn reset_uncertain(&self) {}
}

/// Background marker renewal task with bounded per-renewal timeout and
/// deterministic bounded `stop().await`.
///
/// On both `ObjectStore` and `CatalogProperties`, the keeper runs through the
/// final commit (`CatalogProperties` serializes individual `commit_table`
/// attempts with renewals via a shared per-attempt mutex) and is stopped and
/// joined before releasing the marker.
pub(crate) struct MarkerKeeper {
    every: Duration,
    stop_tx: tokio::sync::watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
    fence_signal: FenceSignal,
    marker_removed: Arc<AtomicBool>,
    last_seq: Arc<AtomicU64>,
}

impl MarkerKeeper {
    const EXIT_STOP_CAP: Duration = Duration::from_millis(2000);
    const NORMAL_STOP_MAX: Duration = Duration::from_secs(30);

    #[allow(dead_code)]
    pub(crate) fn start(every: Duration, renewer: Arc<dyn MarkerRenewer>) -> Self {
        Self::start_with_signal(every, renewer, FenceSignal::new())
    }

    pub(crate) fn start_with_signal(
        every: Duration,
        renewer: Arc<dyn MarkerRenewer>,
        fence_signal: FenceSignal,
    ) -> Self {
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let marker_removed = Arc::new(AtomicBool::new(false));
        let last_seq = Arc::new(AtomicU64::new(0));
        let fence_bg = fence_signal.clone();
        let removed_bg = Arc::clone(&marker_removed);
        let last_seq_bg = Arc::clone(&last_seq);
        let handle = tokio::spawn(async move {
            let mut seq = 0u64;
            loop {
                if *stop_rx.borrow() || crate::shutdown::process_exit_requested() {
                    break;
                }
                tokio::select! {
                    biased;
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = crate::shutdown::wait_process_exit() => {
                        break;
                    }
                    _ = tokio::time::sleep(every) => {}
                }
                if *stop_rx.borrow() || crate::shutdown::process_exit_requested() {
                    break;
                }
                seq = seq.saturating_add(1);
                match tokio::time::timeout(every, renewer.renew(seq)).await {
                    Ok(Ok(RenewOutcome::Renewed)) => {
                        last_seq_bg.store(seq, Ordering::Release);
                    }
                    Ok(Ok(RenewOutcome::Fenced(reason))) => {
                        fence_bg.trip(reason.clone());
                        if std::env::var("APITAP_DEBUG").is_ok() {
                            eprintln!("[ice_marker] renewal stopped (fenced): {reason}");
                        }
                        break;
                    }
                    Ok(Ok(RenewOutcome::MarkerRemoved(reason))) => {
                        removed_bg.store(true, Ordering::Release);
                        if std::env::var("APITAP_DEBUG").is_ok() {
                            eprintln!("[ice_marker] renewal stopped (marker removed): {reason}");
                        }
                        break;
                    }
                    Ok(Err(e)) => {
                        if std::env::var("APITAP_DEBUG").is_ok() {
                            eprintln!("[ice_marker] renewal failed, retrying next tick: {e}");
                        }
                    }
                    Err(_) => {
                        renewer.reset_uncertain().await;
                        if std::env::var("APITAP_DEBUG").is_ok() {
                            eprintln!(
                                "[ice_marker] renewal timed out after {every:?}, clearing uncertain state"
                            );
                        }
                    }
                }
                if *stop_rx.borrow() || crate::shutdown::process_exit_requested() {
                    break;
                }
            }
        });
        Self {
            every,
            stop_tx,
            handle: Some(handle),
            fence_signal,
            marker_removed,
            last_seq,
        }
    }

    /// Signal the renewal task to stop and wait for its `JoinHandle` to exit.
    /// Always bounded: by [`crate::shutdown::exit_remaining`] when process
    /// exit has been requested (or fires during wait), and by
    /// `min(every, 30s)` otherwise so a blackholed renewal socket can never
    /// hang `finalize()`.
    pub(crate) async fn stop(&mut self) {
        let _ = self.stop_tx.send(true);
        let Some(mut handle) = self.handle.take() else {
            return;
        };
        let exited_during_stop = if crate::shutdown::process_exit_requested() {
            true
        } else {
            let normal_budget = self.every.min(Self::NORMAL_STOP_MAX);
            tokio::select! {
                biased;
                res = tokio::time::timeout(normal_budget, &mut handle) => {
                    if res.is_err() {
                        handle.abort();
                        let _ = handle.await;
                    }
                    return;
                }
                _ = crate::shutdown::wait_process_exit() => true,
            }
        };
        if exited_during_stop {
            let budget = crate::shutdown::exit_remaining(Self::EXIT_STOP_CAP);
            if budget.is_zero() || tokio::time::timeout(budget, &mut handle).await.is_err() {
                handle.abort();
                let _ = handle.await;
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn is_fenced(&self) -> Option<String> {
        if self.fence_signal.is_fenced() {
            Some(
                self.fence_signal
                    .reason()
                    .unwrap_or_else(|| "table lease superseded".into()),
            )
        } else {
            None
        }
    }

    #[allow(dead_code)]
    pub(crate) fn is_marker_removed(&self) -> bool {
        self.marker_removed.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub(crate) fn fence_signal(&self) -> FenceSignal {
        self.fence_signal.clone()
    }

    #[allow(dead_code)]
    pub(crate) fn last_seq(&self) -> u64 {
        self.last_seq.load(Ordering::Acquire)
    }
}

impl Drop for MarkerKeeper {
    fn drop(&mut self) {
        let _ = self.stop_tx.send(true);
        if let Some(h) = self.handle.take() {
            h.abort();
        }
    }
}

/// One observed `v:2` marker snapshot anchored on this process's monotonic clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MarkerObservation {
    pub(crate) holder: String,
    pub(crate) epoch: u64,
    pub(crate) seq: u64,
    pub(crate) renew_secs: u64,
    pub(crate) first_observed_at: Instant,
    pub(crate) last_observed_at: Instant,
}

/// Liveness verdict produced strictly from fresh reads and monotonic `Instant`.
#[allow(dead_code)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LivenessVerdict {
    Alive {
        marker: RunMarkerV2,
        observed_for: Duration,
        dead_after: Duration,
    },
    ProvenDead {
        marker: RunMarkerV2,
        observed_for: Duration,
        dead_after: Duration,
    },
    /// Legacy `<= 0.75.21` or invalid marker; never enters the observer and
    /// never becomes `ProvenDead`.
    LegacyManualOnly,
}

pub(crate) fn observer_key(catalog_scope: &str, table: &str, marker_name: &str) -> String {
    format!("{catalog_scope}\x1f{table}\x1f{marker_name}")
}

#[allow(dead_code)]
pub(crate) fn observer_table_prefix(catalog_scope: &str, table: &str) -> String {
    format!("{catalog_scope}\x1f{table}\x1f")
}

/// Process-local monotonic proof-of-death observer shared across cycles.
///
/// Never consults catalog `last-updated-ms`, HTTP `Date` headers, or Postgres
/// replication slot state (`active` / `active_pid`).
#[derive(Default)]
pub(crate) struct ProofOfDeath {
    entries: Mutex<HashMap<String, MarkerObservation>>,
}

impl ProofOfDeath {
    pub(crate) fn new() -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn observe_at(
        &self,
        key: &str,
        marker: &RunMarkerV2,
        now: Instant,
    ) -> LivenessVerdict {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if !marker.is_valid() {
            entries.remove(key);
            return LivenessVerdict::LegacyManualOnly;
        }
        let dead_after = marker.dead_after();
        if let Some(prev) = entries.get_mut(key) {
            if prev.holder == marker.holder
                && prev.epoch == marker.epoch
                && prev.seq == marker.seq
                && prev.renew_secs == marker.renew_secs
            {
                let gap = now.saturating_duration_since(prev.last_observed_at);
                if gap > dead_after / 2 {
                    prev.first_observed_at = now;
                    prev.last_observed_at = now;
                    return LivenessVerdict::Alive {
                        marker: marker.clone(),
                        observed_for: Duration::ZERO,
                        dead_after,
                    };
                }
                prev.last_observed_at = now;
                let observed_for = now.saturating_duration_since(prev.first_observed_at);
                return if observed_for >= dead_after {
                    LivenessVerdict::ProvenDead {
                        marker: marker.clone(),
                        observed_for,
                        dead_after,
                    }
                } else {
                    LivenessVerdict::Alive {
                        marker: marker.clone(),
                        observed_for,
                        dead_after,
                    }
                };
            }
        }
        entries.insert(
            key.to_string(),
            MarkerObservation {
                holder: marker.holder.clone(),
                epoch: marker.epoch,
                seq: marker.seq,
                renew_secs: marker.renew_secs,
                first_observed_at: now,
                last_observed_at: now,
            },
        );
        LivenessVerdict::Alive {
            marker: marker.clone(),
            observed_for: Duration::ZERO,
            dead_after,
        }
    }

    pub(crate) fn observe_parsed_at(
        &self,
        key: &str,
        parsed: ParsedRunMarker,
        now: Instant,
    ) -> LivenessVerdict {
        match parsed {
            ParsedRunMarker::V2(m) => self.observe_at(key, &m, now),
            ParsedRunMarker::Legacy | ParsedRunMarker::Invalid(_) => {
                let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
                entries.remove(key);
                LivenessVerdict::LegacyManualOnly
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn observe_str_at(&self, key: &str, raw: &str, now: Instant) -> LivenessVerdict {
        self.observe_parsed_at(key, parse_run_marker(raw), now)
    }

    pub(crate) fn observe_raw_at(&self, key: &str, raw: &[u8], now: Instant) -> LivenessVerdict {
        self.observe_parsed_at(key, parse_run_marker_bytes(raw), now)
    }

    #[allow(dead_code)]
    pub(crate) fn observe(&self, key: &str, marker: &RunMarkerV2) -> LivenessVerdict {
        self.observe_at(key, marker, Instant::now())
    }

    #[allow(dead_code)]
    pub(crate) fn observe_str(&self, key: &str, raw: &str) -> LivenessVerdict {
        self.observe_str_at(key, raw, Instant::now())
    }

    pub(crate) fn observe_raw(&self, key: &str, raw: &[u8]) -> LivenessVerdict {
        self.observe_raw_at(key, raw, Instant::now())
    }

    pub(crate) fn clear(&self, key: &str) -> bool {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.remove(key).is_some()
    }

    #[allow(dead_code)]
    pub(crate) fn retain_prefix(&self, prefix: &str, live_keys: &HashSet<String>) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|k, _| !k.starts_with(prefix) || live_keys.contains(k));
    }

    #[allow(dead_code)]
    pub(crate) fn clear_prefix(&self, prefix: &str) {
        let mut entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.retain(|k, _| !k.starts_with(prefix));
    }

    #[allow(dead_code)]
    pub(crate) fn get(&self, key: &str) -> Option<MarkerObservation> {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.get(key).cloned()
    }

    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        let entries = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        entries.len()
    }
}

#[allow(dead_code)]
pub(crate) fn global_proof_of_death() -> &'static ProofOfDeath {
    static OBSERVER: OnceLock<ProofOfDeath> = OnceLock::new();
    OBSERVER.get_or_init(ProofOfDeath::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn marker_v2_roundtrip_and_strict_validation() {
        let m0 = RunMarkerV2::new("holder-a", 0, 0, OBJECT_STORE_RENEW_SECS).unwrap();
        let json0 = m0.to_json();
        assert_eq!(
            json0,
            r#"{"v":2,"holder":"holder-a","epoch":0,"seq":0,"renew_secs":30,"takeover":false}"#
        );
        assert!(!m0.with_seq(5).takeover);
        assert_eq!(parse_run_marker(&json0), ParsedRunMarker::V2(m0.clone()));
        assert!(!parse_run_marker(&json0).is_manual_only());
        assert_eq!(parse_run_marker(&json0).as_v2(), Some(&m0));

        let mt = m0.clone().with_takeover(true);
        assert!(mt.to_json().contains(r#""takeover":true"#));
        assert!(mt.with_seq(9).takeover);
        assert_eq!(
            parse_run_marker(&mt.to_json()),
            ParsedRunMarker::V2(mt.clone())
        );

        // Older v:2 JSON missing "takeover" defaults to takeover == true so
        // fast-path stale-marker cleanup never removes an ambiguous marker.
        let missing_takeover =
            r#"{"v":2,"holder":"holder-a","epoch":1,"seq":0,"renew_secs":30}"#;
        match parse_run_marker(missing_takeover) {
            ParsedRunMarker::V2(m) => assert!(
                m.takeover,
                "missing takeover field must deserialize as true"
            ),
            other => panic!("expected V2 for missing takeover, got {other:?}"),
        }

        let m7 = RunMarkerV2::new("holder-b", 7, 42, CATALOG_PROPS_RENEW_SECS).unwrap();
        assert_eq!(
            parse_run_marker_bytes(&m7.to_json_bytes()),
            ParsedRunMarker::V2(m7)
        );

        assert!(RunMarkerV2::new("", 0, 0, 30).is_err());
        assert!(RunMarkerV2::new("   ", 0, 0, 30).is_err());
        assert!(RunMarkerV2::new("holder-a", 0, 0, 0).is_err());

        let legacy = "apitap run claim for analytics.orders — safe to delete once no run is loading this table\n";
        assert_eq!(parse_run_marker(legacy), ParsedRunMarker::Legacy);
        assert!(parse_run_marker(legacy).is_manual_only());
        assert_eq!(parse_run_marker("held"), ParsedRunMarker::Legacy);
        assert_eq!(parse_run_marker(""), ParsedRunMarker::Legacy);

        for bad in [
            r#"{"v":1,"holder":"h","epoch":0,"seq":0,"renew_secs":30}"#,
            r#"{"v":3,"holder":"h","epoch":0,"seq":0,"renew_secs":30}"#,
            r#"{"v":2,"holder":"","epoch":0,"seq":0,"renew_secs":30}"#,
            r#"{"v":2,"holder":"   ","epoch":0,"seq":0,"renew_secs":30}"#,
            r#"{"v":2,"holder":"h","epoch":0,"seq":0,"renew_secs":0}"#,
            r#"{"v":2,"holder":"h","epoch":0,"seq":0}"#,
            r#"{"v":2,"holder":"h","epoch":0,"seq":0,"renew_secs":30,"extra":1}"#,
            r#"{"v":2,"holder":"h","epoch":"0","seq":0,"renew_secs":30}"#,
            r#"{not json"#,
        ] {
            let parsed = parse_run_marker(bad);
            assert!(
                matches!(parsed, ParsedRunMarker::Invalid(_)),
                "expected Invalid for {bad}, got {parsed:?}"
            );
            assert!(parsed.is_manual_only());
            assert!(parsed.as_v2().is_none());
        }

        let non_utf8 = parse_run_marker_bytes(&[0xff, 0xfe]);
        assert!(matches!(non_utf8, ParsedRunMarker::Invalid(_)));
        assert!(non_utf8.is_manual_only());
    }

    #[test]
    fn epoch_lease_parse_format_loss_rule_and_compute_next_epoch() {
        let lease = EpochLease::new(7, "holder-a").unwrap();
        assert_eq!(lease.to_prop_value(), "7:holder-a");
        assert_eq!(EpochLease::parse("7:holder-a").unwrap(), lease);
        // Holder containing ':' round-trips cleanly.
        let colon_holder = EpochLease::new(12, "node:1:run").unwrap();
        assert_eq!(
            EpochLease::parse(&colon_holder.to_prop_value()).unwrap(),
            colon_holder
        );
        assert!(EpochLease::new(1, "").is_err());
        assert!(EpochLease::new(1, "   ").is_err());
        for bad in ["", "7", ":holder", "abc:holder", " 7:holder", "7: ", "7:"] {
            assert!(EpochLease::parse(bad).is_err(), "expected err for {bad:?}");
        }

        // Loss rule: meta > mine || (meta == mine && holder != mine)
        assert!(is_fenced_by(8, "h1", 7, "h1"));
        assert!(is_fenced_by(7, "h2", 7, "h1"));
        assert!(!is_fenced_by(7, "h1", 7, "h1"));
        assert!(!is_fenced_by(6, "h2", 7, "h1"));

        let mut props = HashMap::new();
        assert!(check_epoch_props(&props, &lease).is_ok());
        assert_eq!(parse_table_epoch(&props), None);
        props.insert(EPOCH_PROP_KEY.into(), "6:old".into());
        assert!(check_epoch_props(&props, &lease).is_ok());
        props.insert(EPOCH_PROP_KEY.into(), "7:holder-a".into());
        assert!(check_epoch_props(&props, &lease).is_ok());
        props.insert(EPOCH_PROP_KEY.into(), "7:other".into());
        assert!(matches!(
            check_epoch_props(&props, &lease),
            Err(Error::Fenced(_))
        ));
        props.insert(EPOCH_PROP_KEY.into(), "8:holder-a".into());
        assert!(matches!(
            check_epoch_props(&props, &lease),
            Err(Error::Fenced(_))
        ));

        let hook = epoch_hook_for(&lease);
        assert!(matches!(hook(&props), Err(Error::Fenced(_))));

        props.insert(EPOCH_PROP_KEY.into(), "malformed".into());
        assert!(matches!(
            check_epoch_props(&props, &lease),
            Err(Error::Transfer(_))
        ));
        assert!(matches!(hook(&props), Err(Error::Transfer(_))));

        // Takeover flag is process-local and ignored by matches().
        let takeover = EpochLease::for_takeover(7, "holder-a").unwrap();
        assert!(takeover.from_takeover);
        assert!(!lease.from_takeover);
        assert!(takeover.matches(&lease));
        assert!(lease.matches(&EpochLease::parse("7:holder-a").unwrap()));
        assert!(!takeover.matches(&EpochLease::new(7, "other").unwrap()));

        // Only epoch >= 1 markers are auto-recoverable (epoch 0 = Append/Merge).
        let m0 = RunMarkerV2::new("h", 0, 0, OBJECT_STORE_RENEW_SECS).unwrap();
        let m1 = RunMarkerV2::new("h", 1, 0, OBJECT_STORE_RENEW_SECS).unwrap();
        assert!(!m0.is_auto_recoverable());
        assert!(m1.is_auto_recoverable());

        assert_eq!(compute_next_epoch([], []), 1);
        assert_eq!(compute_next_epoch([0, 2, 0], []), 3);
        assert_eq!(compute_next_epoch([2], [5, 1]), 6);
        assert_eq!(compute_next_epoch([u64::MAX], []), u64::MAX);
    }

    #[test]
    fn v2_active_lock_error_format_has_lease_tokens_and_no_path_or_delete_cta() {
        let m_obj = RunMarkerV2::new("h1", 2, 3, OBJECT_STORE_RENEW_SECS).unwrap();
        let e_obj = v2_active_lock_error("analytics.orders", &m_obj, Duration::from_secs(45));
        assert!(matches!(e_obj, Error::Locked(_)));
        let msg_obj = e_obj.to_string();
        assert!(msg_obj.contains("another apitap run is already loading"));
        assert!(
            msg_obj.contains("iceberg v2 lease active (renew_secs=30, dead_after=300s, observed_unchanged=45s)"),
            "{msg_obj}"
        );
        for forbidden in ["metadata/apitap-runs", "apitap.run.", "remove", "delete"] {
            assert!(
                !msg_obj.to_ascii_lowercase().contains(forbidden),
                "forbidden token {forbidden:?} in {msg_obj}"
            );
        }

        let m_cat = RunMarkerV2::new("h2", 4, 1, CATALOG_PROPS_RENEW_SECS).unwrap();
        let msg_cat = v2_active_lock_error("analytics.events", &m_cat, Duration::from_secs(120))
            .to_string();
        assert!(
            msg_cat.contains("iceberg v2 lease active (renew_secs=60, dead_after=600s, observed_unchanged=120s)"),
            "{msg_cat}"
        );
        for forbidden in ["metadata/apitap-runs", "apitap.run.", "remove", "delete"] {
            assert!(
                !msg_cat.to_ascii_lowercase().contains(forbidden),
                "forbidden token {forbidden:?} in {msg_cat}"
            );
        }
    }

    #[test]
    fn proof_of_death_state_machine_object_store_and_catalog_props() {
        let obs = ProofOfDeath::new();
        let t0 = Instant::now();
        let key_obj = observer_key("cat1", "analytics.orders", "m_obj");
        let m_obj = RunMarkerV2::new("h1", 1, 0, OBJECT_STORE_RENEW_SECS).unwrap();

        assert_eq!(
            obs.observe_at(&key_obj, &m_obj, t0),
            LivenessVerdict::Alive {
                marker: m_obj.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );
        for step in [60u64, 120, 180, 240, 299] {
            assert!(matches!(
                obs.observe_at(&key_obj, &m_obj, t0 + Duration::from_secs(step)),
                LivenessVerdict::Alive { .. }
            ));
        }

        // seq advances at 9 * renew_secs -> resets first_observed_at / last_observed_at
        let m_seq1 = m_obj.with_seq(1);
        let t_seq1 = t0 + Duration::from_secs(270);
        assert_eq!(
            obs.observe_at(&key_obj, &m_seq1, t_seq1),
            LivenessVerdict::Alive {
                marker: m_seq1.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );
        for step in [60u64, 120, 180, 240, 299] {
            assert!(matches!(
                obs.observe_at(&key_obj, &m_seq1, t_seq1 + Duration::from_secs(step)),
                LivenessVerdict::Alive { .. }
            ));
        }

        // holder changes -> resets first_observed_at / last_observed_at
        let m_h2 = RunMarkerV2::new("h2", 2, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        let t_h2 = t_seq1 + Duration::from_secs(299);
        assert_eq!(
            obs.observe_at(&key_obj, &m_h2, t_h2),
            LivenessVerdict::Alive {
                marker: m_h2.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );
        for step in [60u64, 120, 180, 240, 299] {
            assert!(matches!(
                obs.observe_at(&key_obj, &m_h2, t_h2 + Duration::from_secs(step)),
                LivenessVerdict::Alive { .. }
            ));
        }
        assert_eq!(
            obs.observe_at(&key_obj, &m_h2, t_h2 + Duration::from_secs(300)),
            LivenessVerdict::ProvenDead {
                marker: m_h2,
                observed_for: Duration::from_secs(300),
                dead_after: Duration::from_secs(300),
            }
        );

        // CatalogProperties renew_secs = 60 -> 10x = 600s, steps <= 300s (dead_after / 2)
        let key_cat = observer_key("cat1", "analytics.events", "m_cat");
        let m_cat = RunMarkerV2::new("hc", 3, 5, CATALOG_PROPS_RENEW_SECS).unwrap();
        assert!(matches!(
            obs.observe_at(&key_cat, &m_cat, t0),
            LivenessVerdict::Alive { .. }
        ));
        for step in [150u64, 300, 450, 599] {
            assert!(matches!(
                obs.observe_at(&key_cat, &m_cat, t0 + Duration::from_secs(step)),
                LivenessVerdict::Alive { .. }
            ));
        }
        assert_eq!(
            obs.observe_at(&key_cat, &m_cat, t0 + Duration::from_secs(600)),
            LivenessVerdict::ProvenDead {
                marker: m_cat,
                observed_for: Duration::from_secs(600),
                dead_after: Duration::from_secs(600),
            }
        );
    }

    #[test]
    fn proof_of_death_resets_clock_on_outage_or_host_freeze_gap() {
        let obs = ProofOfDeath::new();
        let t0 = Instant::now();
        let key = observer_key("cat1", "analytics.orders", "m_gap");
        let m = RunMarkerV2::new("h1", 1, 0, OBJECT_STORE_RENEW_SECS).unwrap();

        // Jump straight from t=0 to t=400s (> dead_after=300s): gap 400s > 150s
        // resets the observer clock and returns Alive with observed_for == 0.
        assert_eq!(
            obs.observe_at(&key, &m, t0),
            LivenessVerdict::Alive {
                marker: m.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );
        assert_eq!(
            obs.observe_at(&key, &m, t0 + Duration::from_secs(400)),
            LivenessVerdict::Alive {
                marker: m.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );

        // Prior progress (0 -> 60 -> 120) followed by gap 151s (> 150s) resets at 271.
        let key2 = observer_key("cat1", "analytics.orders", "m_gap2");
        let _ = obs.observe_at(&key2, &m, t0);
        let _ = obs.observe_at(&key2, &m, t0 + Duration::from_secs(60));
        let _ = obs.observe_at(&key2, &m, t0 + Duration::from_secs(120));
        assert_eq!(
            obs.observe_at(&key2, &m, t0 + Duration::from_secs(271)),
            LivenessVerdict::Alive {
                marker: m.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );
        // Consecutive reads spaced 60s apart from 271 reach ProvenDead at 571.
        for step in [331u64, 391, 451, 511] {
            assert!(matches!(
                obs.observe_at(&key2, &m, t0 + Duration::from_secs(step)),
                LivenessVerdict::Alive { .. }
            ));
        }
        assert_eq!(
            obs.observe_at(&key2, &m, t0 + Duration::from_secs(571)),
            LivenessVerdict::ProvenDead {
                marker: m,
                observed_for: Duration::from_secs(300),
                dead_after: Duration::from_secs(300),
            }
        );
    }

    #[test]
    fn proof_of_death_legacy_and_invalid_never_enter_observer_or_become_dead() {
        let obs = ProofOfDeath::new();
        let t0 = Instant::now();
        let key = observer_key("cat1", "analytics.orders", "m1");

        assert_eq!(
            obs.observe_str_at(&key, "apitap run claim legacy", t0),
            LivenessVerdict::LegacyManualOnly
        );
        assert_eq!(
            obs.observe_str_at(
                &key,
                "apitap run claim legacy",
                t0 + Duration::from_secs(3000)
            ),
            LivenessVerdict::LegacyManualOnly
        );
        assert_eq!(
            obs.observe_str_at(
                &key,
                "apitap run claim legacy",
                t0 + Duration::from_secs(6000)
            ),
            LivenessVerdict::LegacyManualOnly
        );
        assert_eq!(obs.len(), 0);

        for bad in [
            r#"{"v":3,"holder":"h","epoch":0,"seq":0,"renew_secs":30}"#,
            r#"{"v":2,"holder":"h","epoch":0,"seq":0,"renew_secs":0}"#,
        ] {
            assert_eq!(
                obs.observe_str_at(&key, bad, t0 + Duration::from_secs(10_000)),
                LivenessVerdict::LegacyManualOnly
            );
            assert_eq!(obs.len(), 0);
        }

        // Replacing a previously tracked v:2 marker with legacy evicts it.
        let m = RunMarkerV2::new("h1", 0, 0, OBJECT_STORE_RENEW_SECS).unwrap();
        assert!(matches!(
            obs.observe_at(&key, &m, t0),
            LivenessVerdict::Alive { .. }
        ));
        assert_eq!(obs.len(), 1);
        assert_eq!(
            obs.observe_str_at(&key, "legacy text", t0 + Duration::from_secs(500)),
            LivenessVerdict::LegacyManualOnly
        );
        assert_eq!(obs.len(), 0);

        // Overflow guard on renew_secs = u64::MAX.
        let huge = RunMarkerV2::new("h1", 0, 0, u64::MAX).unwrap();
        assert_eq!(huge.dead_after(), Duration::from_secs(u64::MAX));
        assert!(matches!(
            obs.observe_at(&key, &huge, t0),
            LivenessVerdict::Alive { .. }
        ));
        assert!(matches!(
            obs.observe_at(&key, &huge, t0 + Duration::from_secs(3600)),
            LivenessVerdict::Alive { .. }
        ));
    }

    #[test]
    fn proof_of_death_clear_and_retain_prefix_evict_disappeared_markers() {
        let obs = ProofOfDeath::new();
        let t0 = Instant::now();
        let m = RunMarkerV2::new("h1", 0, 0, OBJECT_STORE_RENEW_SECS).unwrap();
        let k1 = observer_key("cat1", "analytics.t1", "a");
        let k2 = observer_key("cat1", "analytics.t1", "b");
        let k_other = observer_key("cat1", "analytics.t2", "a");

        let _ = obs.observe_at(&k1, &m, t0);
        let _ = obs.observe_at(&k2, &m, t0);
        let _ = obs.observe_at(&k_other, &m, t0);
        assert_eq!(obs.len(), 3);

        assert!(obs.clear(&k1));
        assert!(!obs.clear(&k1));
        assert_eq!(
            obs.observe_at(&k1, &m, t0 + Duration::from_secs(1000)),
            LivenessVerdict::Alive {
                marker: m.clone(),
                observed_for: Duration::ZERO,
                dead_after: Duration::from_secs(300),
            }
        );

        let prefix_t1 = observer_table_prefix("cat1", "analytics.t1");
        let live: HashSet<String> = [k1.clone()].into_iter().collect();
        obs.retain_prefix(&prefix_t1, &live);
        assert!(obs.get(&k1).is_some());
        assert!(obs.get(&k2).is_none());
        assert!(obs.get(&k_other).is_some());

        obs.clear_prefix(&prefix_t1);
        assert!(obs.get(&k1).is_none());
        assert!(obs.get(&k_other).is_some());
    }

    struct SeqRenewer {
        seqs: Arc<Mutex<Vec<u64>>>,
        notify: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl MarkerRenewer for SeqRenewer {
        async fn renew(&self, seq: u64) -> Result<RenewOutcome> {
            self.seqs.lock().unwrap().push(seq);
            self.notify.notify_one();
            Ok(RenewOutcome::Renewed)
        }
    }

    #[test]
    fn keeper_monotonic_seq_deterministic_stop_and_zero_post_stop_renewals() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let seqs = Arc::new(Mutex::new(Vec::new()));
            let renewer = Arc::new(SeqRenewer {
                seqs: Arc::clone(&seqs),
                notify: tokio::sync::Notify::new(),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_millis(8),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            while seqs.lock().unwrap().len() < 3 {
                renewer.notify.notified().await;
            }
            keeper.stop().await;
            let after_stop = seqs.lock().unwrap().clone();
            assert!(after_stop.len() >= 3);
            let expected: Vec<u64> = (1..=after_stop.len() as u64).collect();
            assert_eq!(after_stop, expected);
            assert_eq!(keeper.last_seq(), after_stop.len() as u64);
            assert!(keeper.is_fenced().is_none());
            assert!(!keeper.is_marker_removed());

            tokio::time::sleep(Duration::from_millis(40)).await;
            assert_eq!(*seqs.lock().unwrap(), after_stop);
            keeper.stop().await;
            assert_eq!(*seqs.lock().unwrap(), after_stop);
        });
    }

    struct BlockingRenewer {
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
        completed: Arc<AtomicU64>,
        calls: Arc<AtomicU64>,
    }

    #[async_trait::async_trait]
    impl MarkerRenewer for BlockingRenewer {
        async fn renew(&self, _seq: u64) -> Result<RenewOutcome> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.started.notify_one();
            self.release.notified().await;
            self.completed.fetch_add(1, Ordering::SeqCst);
            Ok(RenewOutcome::Renewed)
        }
    }

    #[test]
    fn keeper_stop_waits_for_in_flight_renewal_before_returning() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let renewer = Arc::new(BlockingRenewer {
                started: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                completed: Arc::new(AtomicU64::new(0)),
                calls: Arc::new(AtomicU64::new(0)),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_millis(150),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            renewer.started.notified().await;

            let stop_task = tokio::spawn(async move {
                keeper.stop().await;
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            assert!(
                !stop_task.is_finished(),
                "stop() must wait for the in-flight renewal to finish"
            );
            renewer.release.notify_one();
            stop_task.await.unwrap();
            assert_eq!(renewer.completed.load(Ordering::SeqCst), 1);
            assert_eq!(renewer.calls.load(Ordering::SeqCst), 1);
        });
    }

    struct OutcomeOnSecondRenewer {
        outcome: RenewOutcome,
        calls: Arc<AtomicU64>,
        done: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl MarkerRenewer for OutcomeOnSecondRenewer {
        async fn renew(&self, seq: u64) -> Result<RenewOutcome> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if seq == 2 {
                self.done.notify_one();
                return Ok(self.outcome.clone());
            }
            Ok(RenewOutcome::Renewed)
        }
    }

    #[test]
    fn keeper_distinguishes_fenced_vs_marker_removed() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            // Fenced trips FenceSignal and is_fenced().
            let calls = Arc::new(AtomicU64::new(0));
            let cb_hit = Arc::new(AtomicBool::new(false));
            let cb_hit_c = Arc::clone(&cb_hit);
            let signal = FenceSignal::with_callback(Arc::new(move |_| {
                cb_hit_c.store(true, Ordering::Release);
            }));
            let renewer = Arc::new(OutcomeOnSecondRenewer {
                outcome: RenewOutcome::Fenced("superseded".into()),
                calls: Arc::clone(&calls),
                done: tokio::sync::Notify::new(),
            });
            let mut keeper = MarkerKeeper::start_with_signal(
                Duration::from_millis(10),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
                signal.clone(),
            );
            renewer.done.notified().await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            keeper.stop().await;
            assert_eq!(keeper.is_fenced().as_deref(), Some("superseded"));
            assert!(!keeper.is_marker_removed());
            assert!(signal.is_fenced());
            assert!(cb_hit.load(Ordering::Acquire));
            assert!(matches!(signal.check(), Err(Error::Fenced(_))));
            assert_eq!(keeper.last_seq(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 2);

            // MarkerRemoved stops renewing without tripping FenceSignal.
            let calls2 = Arc::new(AtomicU64::new(0));
            let signal2 = FenceSignal::new();
            let renewer2 = Arc::new(OutcomeOnSecondRenewer {
                outcome: RenewOutcome::MarkerRemoved("deleted".into()),
                calls: Arc::clone(&calls2),
                done: tokio::sync::Notify::new(),
            });
            let mut keeper2 = MarkerKeeper::start_with_signal(
                Duration::from_millis(10),
                Arc::clone(&renewer2) as Arc<dyn MarkerRenewer>,
                signal2.clone(),
            );
            renewer2.done.notified().await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            keeper2.stop().await;
            assert!(keeper2.is_fenced().is_none());
            assert!(keeper2.is_marker_removed());
            assert!(!signal2.is_fenced());
            assert!(signal2.check().is_ok());
            assert_eq!(keeper2.last_seq(), 1);
            assert_eq!(calls2.load(Ordering::SeqCst), 2);
        });
    }

    struct TimeoutThenOkThenHangRenewer {
        calls: Arc<AtomicU64>,
        resets: Arc<AtomicU64>,
        seqs: Arc<Mutex<Vec<u64>>>,
        second_ok: tokio::sync::Notify,
        third_started: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl MarkerRenewer for TimeoutThenOkThenHangRenewer {
        async fn renew(&self, seq: u64) -> Result<RenewOutcome> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.seqs.lock().unwrap().push(seq);
            match call {
                1 => {
                    std::future::pending::<()>().await;
                    Ok(RenewOutcome::Renewed)
                }
                2 => {
                    self.second_ok.notify_one();
                    Ok(RenewOutcome::Renewed)
                }
                _ => {
                    self.third_started.notify_one();
                    std::future::pending::<()>().await;
                    Ok(RenewOutcome::Renewed)
                }
            }
        }

        async fn reset_uncertain(&self) {
            self.resets.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn keeper_timeout_resets_uncertain_and_stop_is_bounded() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let calls = Arc::new(AtomicU64::new(0));
            let resets = Arc::new(AtomicU64::new(0));
            let seqs = Arc::new(Mutex::new(Vec::new()));
            let renewer = Arc::new(TimeoutThenOkThenHangRenewer {
                calls: Arc::clone(&calls),
                resets: Arc::clone(&resets),
                seqs: Arc::clone(&seqs),
                second_ok: tokio::sync::Notify::new(),
                third_started: tokio::sync::Notify::new(),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_millis(25),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            renewer.second_ok.notified().await;
            assert_eq!(resets.load(Ordering::SeqCst), 1);
            assert_eq!(*seqs.lock().unwrap(), vec![1, 2]);
            renewer.third_started.notified().await;

            // Normal (non-exit) stop().await must stay bounded even while call 3 hangs.
            let t0 = Instant::now();
            keeper.stop().await;
            assert!(
                t0.elapsed() < Duration::from_millis(500),
                "non-exit keeper stop hung: {:?}",
                t0.elapsed()
            );
            assert_eq!(keeper.last_seq(), 2);
            assert_eq!(calls.load(Ordering::SeqCst), 3);
        });
    }

    struct ForeverRenewer {
        started: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl MarkerRenewer for ForeverRenewer {
        async fn renew(&self, _seq: u64) -> Result<RenewOutcome> {
            self.started.notify_one();
            std::future::pending::<()>().await;
            Ok(RenewOutcome::Renewed)
        }
    }

    #[test]
    fn keeper_stop_respects_process_exit_budget() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let renewer = Arc::new(ForeverRenewer {
                started: tokio::sync::Notify::new(),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_millis(200),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            renewer.started.notified().await;

            crate::shutdown::request_process_exit();
            crate::shutdown::set_process_exit_at_for_test(
                Instant::now() - Duration::from_millis(7450),
            );
            let t0 = Instant::now();
            keeper.stop().await;
            assert!(
                t0.elapsed() < Duration::from_millis(500),
                "keeper stop exceeded exit budget: {:?}",
                t0.elapsed()
            );
        });
    }

    #[test]
    fn keeper_drop_aborts_without_stop() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let seqs = Arc::new(Mutex::new(Vec::new()));
            let renewer = Arc::new(SeqRenewer {
                seqs: Arc::clone(&seqs),
                notify: tokio::sync::Notify::new(),
            });
            let keeper = MarkerKeeper::start(
                Duration::from_millis(5),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            renewer.notify.notified().await;
            drop(keeper);
            tokio::task::yield_now().await;
            let snapped = seqs.lock().unwrap().len();
            tokio::time::sleep(Duration::from_millis(35)).await;
            assert_eq!(seqs.lock().unwrap().len(), snapped);
        });
    }

    #[test]
    fn keeper_exits_renewal_loop_promptly_on_process_exit_and_keeps_2s_cap() {
        assert_eq!(MarkerKeeper::EXIT_STOP_CAP, Duration::from_secs(2));
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let seqs = Arc::new(Mutex::new(Vec::new()));
            let renewer = Arc::new(SeqRenewer {
                seqs: Arc::clone(&seqs),
                notify: tokio::sync::Notify::new(),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_secs(60),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
            let t0 = Instant::now();
            crate::shutdown::request_process_exit();
            let h = keeper.handle.take().expect("keeper handle");
            tokio::time::timeout(Duration::from_millis(500), h).await.expect("keeper must exit loop promptly").unwrap();
            assert!(t0.elapsed() < Duration::from_millis(500));
            assert!(seqs.lock().unwrap().is_empty(), "must start no renewal after process exit");
            keeper.stop().await;
        });
    }
}
