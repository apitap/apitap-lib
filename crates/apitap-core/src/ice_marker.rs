//! Structured `v:2` Iceberg run markers, background lease renewal (`MarkerKeeper`),
//! and process-local monotonic proof-of-death observation (`ProofOfDeath`).
//!
//! B328 part B (0.75.23) Commit 1 introduces this foundation without changing
//! 0.75.22 refusal or publish semantics. Commits 2 and 3 wire `apitap.epoch`
//! table fencing and automatic takeover on top of these primitives.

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

/// Structured `v:2` marker payload written to `metadata/apitap-runs/<marker>`
/// (ObjectStore) or `apitap.run.<marker>` (CatalogProperties).
///
/// Field declaration order matches the canonical wire shape:
/// `{"v":2,"holder":"<my_holder>","epoch":<my_epoch>,"seq":<u64>,"renew_secs":<u64>}`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RunMarkerV2 {
    pub(crate) v: u32,
    pub(crate) holder: String,
    pub(crate) epoch: u64,
    pub(crate) seq: u64,
    pub(crate) renew_secs: u64,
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
        })
    }

    pub(crate) fn is_valid(&self) -> bool {
        self.v == MARKER_VERSION_V2 && !self.holder.trim().is_empty() && self.renew_secs > 0
    }

    pub(crate) fn with_seq(&self, seq: u64) -> Self {
        Self {
            v: self.v,
            holder: self.holder.clone(),
            epoch: self.epoch,
            seq,
            renew_secs: self.renew_secs,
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

/// Commit 2 hook evaluated against `TableMetadata::properties()` from the
/// exact same `meta` read whose `uuid()` and `current_snapshot_id()` are
/// attached to `TableRequirement`. Returning `Err(reason)` stops renewal with
/// [`RenewOutcome::Lost`].
pub(crate) type CatalogEpochHook =
    Arc<dyn Fn(&HashMap<String, String>) -> std::result::Result<(), String> + Send + Sync>;

/// Outcome of one renewal tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RenewOutcome {
    Renewed,
    /// Marker was deleted, superseded by another holder/epoch, or rejected by
    /// the catalog epoch hook. Stops the keeper immediately.
    Lost(String),
}

#[async_trait::async_trait]
pub(crate) trait MarkerRenewer: Send + Sync + 'static {
    async fn renew(&self, seq: u64) -> Result<RenewOutcome>;
}

/// Background marker renewal task with deterministic `stop().await`.
///
/// Callers MUST await [`MarkerKeeper::stop`] before the final commit and before
/// releasing the marker so no late `PutObject` or `SetProperties` lands after
/// release and no self-renewal 409 burns `commit_inner`'s retry budget.
pub(crate) struct MarkerKeeper {
    stop_tx: tokio::sync::watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
    lost: Arc<AtomicBool>,
    last_seq: Arc<AtomicU64>,
}

impl MarkerKeeper {
    const EXIT_STOP_CAP: Duration = Duration::from_millis(2000);

    pub(crate) fn start(every: Duration, renewer: Arc<dyn MarkerRenewer>) -> Self {
        let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
        let lost = Arc::new(AtomicBool::new(false));
        let last_seq = Arc::new(AtomicU64::new(0));
        let lost_bg = Arc::clone(&lost);
        let last_seq_bg = Arc::clone(&last_seq);
        let handle = tokio::spawn(async move {
            let mut seq = 0u64;
            loop {
                tokio::select! {
                    biased;
                    changed = stop_rx.changed() => {
                        if changed.is_err() || *stop_rx.borrow() {
                            break;
                        }
                    }
                    _ = tokio::time::sleep(every) => {}
                }
                if *stop_rx.borrow() {
                    break;
                }
                seq = seq.saturating_add(1);
                match renewer.renew(seq).await {
                    Ok(RenewOutcome::Renewed) => {
                        last_seq_bg.store(seq, Ordering::Release);
                    }
                    Ok(RenewOutcome::Lost(reason)) => {
                        lost_bg.store(true, Ordering::Release);
                        if std::env::var("APITAP_DEBUG").is_ok() {
                            eprintln!("[ice_marker] renewal stopped (lost): {reason}");
                        }
                        break;
                    }
                    Err(e) => {
                        if std::env::var("APITAP_DEBUG").is_ok() {
                            eprintln!("[ice_marker] renewal failed, retrying next tick: {e}");
                        }
                    }
                }
                if *stop_rx.borrow() {
                    break;
                }
            }
        });
        Self {
            stop_tx,
            handle: Some(handle),
            lost,
            last_seq,
        }
    }

    /// Signal the renewal task to stop and wait for its `JoinHandle` to exit.
    /// When process exit has been requested (or fires while waiting), bounds
    /// the join by [`crate::shutdown::exit_remaining`] before aborting.
    pub(crate) async fn stop(&mut self) {
        let _ = self.stop_tx.send(true);
        let Some(mut handle) = self.handle.take() else {
            return;
        };
        if crate::shutdown::process_exit_requested() {
            let budget = crate::shutdown::exit_remaining(Self::EXIT_STOP_CAP);
            if budget.is_zero() || tokio::time::timeout(budget, &mut handle).await.is_err() {
                handle.abort();
                let _ = handle.await;
            }
            return;
        }
        let exited_during_stop = tokio::select! {
            biased;
            _ = &mut handle => false,
            _ = crate::shutdown::wait_process_exit() => true,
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
    pub(crate) fn is_lost(&self) -> bool {
        self.lost.load(Ordering::Acquire)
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
        if let Some(prev) = entries.get(key) {
            if prev.holder == marker.holder
                && prev.epoch == marker.epoch
                && prev.seq == marker.seq
                && prev.renew_secs == marker.renew_secs
            {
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
            r#"{"v":2,"holder":"holder-a","epoch":0,"seq":0,"renew_secs":30}"#
        );
        assert_eq!(parse_run_marker(&json0), ParsedRunMarker::V2(m0.clone()));
        assert!(!parse_run_marker(&json0).is_manual_only());
        assert_eq!(parse_run_marker(&json0).as_v2(), Some(&m0));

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
        assert!(matches!(
            obs.observe_at(&key_obj, &m_obj, t0 + Duration::from_secs(299)),
            LivenessVerdict::Alive { .. }
        ));

        // seq advances at 9 * renew_secs -> resets first_observed_at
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
        assert!(matches!(
            obs.observe_at(&key_obj, &m_seq1, t_seq1 + Duration::from_secs(299)),
            LivenessVerdict::Alive { .. }
        ));

        // holder changes -> resets first_observed_at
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
        assert!(matches!(
            obs.observe_at(&key_obj, &m_h2, t_h2 + Duration::from_secs(299)),
            LivenessVerdict::Alive { .. }
        ));
        assert_eq!(
            obs.observe_at(&key_obj, &m_h2, t_h2 + Duration::from_secs(300)),
            LivenessVerdict::ProvenDead {
                marker: m_h2,
                observed_for: Duration::from_secs(300),
                dead_after: Duration::from_secs(300),
            }
        );

        // CatalogProperties renew_secs = 60 -> 10x = 600s
        let key_cat = observer_key("cat1", "analytics.events", "m_cat");
        let m_cat = RunMarkerV2::new("hc", 3, 5, CATALOG_PROPS_RENEW_SECS).unwrap();
        assert!(matches!(
            obs.observe_at(&key_cat, &m_cat, t0),
            LivenessVerdict::Alive { .. }
        ));
        assert!(matches!(
            obs.observe_at(&key_cat, &m_cat, t0 + Duration::from_secs(599)),
            LivenessVerdict::Alive { .. }
        ));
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
            assert!(!keeper.is_lost());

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
        rt().block_on(async {
            let renewer = Arc::new(BlockingRenewer {
                started: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                completed: Arc::new(AtomicU64::new(0)),
                calls: Arc::new(AtomicU64::new(0)),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_millis(5),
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

    struct LoseOnSecondRenewer {
        calls: Arc<AtomicU64>,
        done: tokio::sync::Notify,
    }

    #[async_trait::async_trait]
    impl MarkerRenewer for LoseOnSecondRenewer {
        async fn renew(&self, seq: u64) -> Result<RenewOutcome> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if seq == 2 {
                self.done.notify_one();
                return Ok(RenewOutcome::Lost("superseded".into()));
            }
            Ok(RenewOutcome::Renewed)
        }
    }

    #[test]
    fn keeper_stops_immediately_on_renew_outcome_lost() {
        rt().block_on(async {
            let calls = Arc::new(AtomicU64::new(0));
            let renewer = Arc::new(LoseOnSecondRenewer {
                calls: Arc::clone(&calls),
                done: tokio::sync::Notify::new(),
            });
            let mut keeper = MarkerKeeper::start(
                Duration::from_millis(5),
                Arc::clone(&renewer) as Arc<dyn MarkerRenewer>,
            );
            renewer.done.notified().await;
            tokio::time::sleep(Duration::from_millis(30)).await;
            keeper.stop().await;
            assert!(keeper.is_lost());
            assert_eq!(keeper.last_seq(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 2);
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
                Duration::from_millis(5),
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
}
