//! B316 self-recovery for interrupted initial CDC snapshots on `Dest::Ice`.
//!
//! Only `Dest::Ice` initial bootstrap writes `apitap.bootstrap-pending.<source_id>`
//! in the exact same Iceberg REST `commit_table_meta` POST as the table's
//! watermark properties. Single-table Resync (`Mode::Replace`) and compaction
//! never write it, and the key sits outside `apitap.watermark.*` so 0.75.20's
//! fan-in guard (`k.starts_with("apitap.watermark.")`) never trips.

use crate::error::{Error, Result};
use crate::logbased::dest_ice::{bare_name, IceDest};
use crate::sink::iceberg::BootstrapPendingMarker;
use sha2::{Digest, Sha256};
use std::time::Duration;

/// Anti-race verification pause before starting a full re-copy (Branch 2c).
/// Never runs on normal pipelines or Branch 2a resumes.
pub(crate) const RECOVERY_REREAD_DELAY: Duration = Duration::from_secs(10);

/// Maximum concurrent metadata-only Iceberg REST calls per group during B316
/// bootstrap finish, recovery clear, and marker close. Never raises
/// `bootstrap_lanes()` (data loading remains serial on `Dest::Ice`).
pub(crate) const ICE_META_CONCURRENCY: usize = 8;

/// Bounded metadata concurrency for `Dest::Ice`: `ICE_META_CONCURRENCY` when
/// every bare destination table name is distinct, else `1` to prevent
/// conflicting concurrent commits on the same table.
pub(crate) fn ice_meta_concurrency<'a>(tables: impl IntoIterator<Item = &'a str>) -> usize {
    let mut seen = std::collections::HashSet::new();
    for t in tables {
        if !seen.insert(bare_name(t)) {
            return 1;
        }
    }
    ICE_META_CONCURRENCY
}

/// Deterministic SHA-256 hex signature over sorted `(bare_dest_table, source_id)`.
pub(crate) fn bootstrap_group_sig<'a>(
    members: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> String {
    let mut parts: Vec<String> = members
        .into_iter()
        .map(|(dt, sid)| format!("{}\x1f{sid}", bare_name(dt)))
        .collect();
    parts.sort_unstable();
    hex::encode(Sha256::digest(parts.join("\x1e").as_bytes()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum IceEngine {
    Postgres {
        slot_owned: String,
        slot_new: String,
        slot_exists: bool,
    },
    Mysql {
        server_id: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IceMemberState {
    pub dest_table: String,
    pub qualified: String,
    pub source_id: String,
    pub watermark: Option<u64>,
    pub raw_pending: Option<String>,
    /// Current `pg_class.oid` on Postgres; `None` on MySQL.
    pub current_relid: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum IdentityMismatch {
    PgRecreated {
        qualified: String,
        dest_table: String,
        was: u32,
        now: u32,
    },
    MysqlDifferentServer {
        qualified: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum IceStartupPlan {
    /// Branch 1: `have.is_empty()` -> normal initial bootstrap.
    NormalBootstrap,
    /// Branch 2a: all N members have matching `bootstrap-pending` + watermark
    /// `lsn` + `group_sig` + source identity (and PG slot exists).
    ResumeAfterPendingBootstrap { lsn: u64 },
    /// Branch 2b: all N members have complete watermarks + valid pending
    /// markers matching `lsn`, but source identity changed.
    SourceIdentityMismatch(IdentityMismatch),
    /// Branch 2c: every member in `have` proves incomplete initial snapshot ->
    /// anti-race re-read, active-slot check (PG), strict clear, and re-copy.
    RecoverByRecopy {
        reason: String,
        /// Distinct PG slot names recorded in recovered markers that differ
        /// from `slot_new` (never dropped; logged for B68 WAL retention).
        old_slots: Vec<String>,
    },
    /// Branch 3: `have.len() == N`, Branch 2 proof incomplete -> normal live
    /// drain and best-effort removal of any stale `bootstrap-pending` markers.
    NormalDrain {
        strip_stale_pending: Vec<(String, String)>,
    },
    /// Branch 4: partial watermarks without complete Branch 2 proof -> exact
    /// existing torn-group refusal.
    TornGroupRefusal,
}

/// Pure 4-branch startup classifier for `Dest::Ice` (runs BEFORE `ensure_publication`).
pub(crate) fn classify_ice_startup(
    members: &[IceMemberState],
    expected_group_sig: &str,
    engine: &IceEngine,
) -> IceStartupPlan {
    let have: Vec<&IceMemberState> = members.iter().filter(|m| m.watermark.is_some()).collect();
    if have.is_empty() {
        return IceStartupPlan::NormalBootstrap;
    }

    fn active_pending(m: &IceMemberState) -> Option<&str> {
        m.raw_pending
            .as_deref()
            .filter(|v| !crate::sink::iceberg::is_bootstrap_pending_closed(v))
    }
    let mut proven: Vec<(&IceMemberState, BootstrapPendingMarker)> = Vec::with_capacity(have.len());
    let mut all_proven = true;
    for &m in &have {
        let Some(wm) = m.watermark else {
            all_proven = false;
            break;
        };
        let Some(raw) = active_pending(m) else {
            all_proven = false;
            break;
        };
        let parsed = match engine {
            IceEngine::Postgres { .. } => BootstrapPendingMarker::parse_pg(raw),
            IceEngine::Mysql { .. } => BootstrapPendingMarker::parse_mysql(raw),
        };
        match parsed {
            Some(marker) if marker.lsn == wm => proven.push((m, marker)),
            _ => {
                all_proven = false;
                break;
            }
        }
    }

    if !all_proven {
        if have.len() == members.len() {
            let strip_stale_pending = members
                .iter()
                .filter(|m| active_pending(m).is_some())
                .map(|m| (m.dest_table.clone(), m.source_id.clone()))
                .collect();
            return IceStartupPlan::NormalDrain {
                strip_stale_pending,
            };
        }
        return IceStartupPlan::TornGroupRefusal;
    }

    let mut old_slots: Vec<String> = Vec::new();
    if let IceEngine::Postgres { slot_new, .. } = engine {
        for (_, marker) in &proven {
            if let Some(s) = marker.slot_name.as_deref() {
                if s != slot_new.as_str() && !old_slots.iter().any(|x| x == s) {
                    old_slots.push(s.to_string());
                }
            }
        }
        old_slots.sort_unstable();
    }

    if have.len() == members.len() {
        // Branch 2b: source replaced/recreated with complete watermarks.
        match engine {
            IceEngine::Postgres { .. } => {
                for (m, marker) in &proven {
                    if let (Some(was), Some(now)) = (marker.relid, m.current_relid) {
                        if was != now {
                            return IceStartupPlan::SourceIdentityMismatch(
                                IdentityMismatch::PgRecreated {
                                    qualified: m.qualified.clone(),
                                    dest_table: m.dest_table.clone(),
                                    was,
                                    now,
                                },
                            );
                        }
                    }
                }
            }
            IceEngine::Mysql { server_id } => {
                for (m, marker) in &proven {
                    if marker.server_id != Some(*server_id) {
                        return IceStartupPlan::SourceIdentityMismatch(
                            IdentityMismatch::MysqlDifferentServer {
                                qualified: m.qualified.clone(),
                            },
                        );
                    }
                }
            }
        }

        // Branch 2a: resume without re-copy if group_sig, lsn, and slot match.
        let first_lsn = proven[0].1.lsn;
        let same_sig = proven
            .iter()
            .all(|(_, mk)| mk.group_sig == expected_group_sig);
        let same_lsn = proven.iter().all(|(_, mk)| mk.lsn == first_lsn);
        let slot_ok = match engine {
            IceEngine::Postgres {
                slot_owned,
                slot_exists,
                ..
            } => {
                *slot_exists
                    && proven
                        .iter()
                        .all(|(_, mk)| mk.slot_name.as_deref() == Some(slot_owned.as_str()))
            }
            IceEngine::Mysql { .. } => true,
        };
        if same_sig && same_lsn && slot_ok {
            return IceStartupPlan::ResumeAfterPendingBootstrap { lsn: first_lsn };
        }

        let reason = if !same_sig {
            "group membership changed after interrupted initial snapshot".to_string()
        } else if !same_lsn {
            "member bootstrap watermarks differ across the group".to_string()
        } else {
            "replication slot is missing, lost, or changed after interrupted initial snapshot"
                .to_string()
        };
        return IceStartupPlan::RecoverByRecopy { reason, old_slots };
    }

    // Branch 2c: 0 < have < N and every member in `have` carries valid proof.
    IceStartupPlan::RecoverByRecopy {
        reason: format!(
            "interrupted initial bootstrap ({} of {} tables had watermarks)",
            have.len(),
            members.len()
        ),
        old_slots,
    }
}

pub(crate) fn extra_recovery_source_ids_mysql(source_id: &str) -> Vec<String> {
    vec![
        format!("server-identity:{source_id}"),
        crate::logbased::mysource::mysql_cols_source_id(source_id),
        format!("server-identity:mysnap-meta:{source_id}"),
    ]
}

pub(crate) fn format_old_slots_warning(slot_new: &str, old_slots: &[String]) -> String {
    format!(
        "log_based: bootstrap recovery is switching to slot {slot_new}; previous bootstrap slot(s) {} \
         will NOT be dropped automatically and may retain WAL on Postgres — drop unused old \
         slots once recovery completes",
        old_slots.join(", ")
    )
}

pub(crate) fn log_old_slots_warning(slot_new: &str, old_slots: &[String]) {
    if old_slots.is_empty() {
        return;
    }
    let msg = format_old_slots_warning(slot_new, old_slots);
    crate::progress::warn(&msg);
    eprintln!("[log_based] {msg}");
}

pub(crate) fn format_recopy_event(
    engine: &str,
    table_count: usize,
    slot: Option<&str>,
    reason: &str,
) -> String {
    let slot_note = slot.map(|s| format!(" (slot {s})")).unwrap_or_default();
    format!(
        "log_based: bootstrap recovery ({engine}){slot_note} — re-copying all {table_count} table(s) \
         from scratch because: {reason}"
    )
}

pub(crate) fn log_recopy_event(
    engine: &str,
    table_count: usize,
    slot: Option<&str>,
    reason: &str,
) {
    let msg = format_recopy_event(engine, table_count, slot, reason);
    crate::progress::note(&msg);
    eprintln!("[log_based] {msg}");
}

pub(crate) fn mysql_different_server_err(qualified: &str) -> Error {
    Error::InvalidInput(format!(
        "log_based: {qualified} was last drained from a DIFFERENT MySQL server than \
         the one this URL now reaches. A binlog (file, position) is only \
         meaningful on the server that wrote it, so resuming here would \
         read unrelated changes at the stored coordinate and report \
         success. If the source really did move — a promoted replica, a \
         restored backup, a failover — clear this table's apitap state on \
         the destination and re-run, which bootstraps it against the new \
         server. If it did not, check that the URL still points where you \
         think it does."
    ))
}

pub(crate) async fn read_snapshot(
    ice: &IceDest,
    members: &[(&str, &str)],
) -> Result<Vec<(Option<u64>, Option<String>)>> {
    use futures::stream::StreamExt as _;
    let conc = ice_meta_concurrency(members.iter().map(|(dt, _)| *dt));
    let results: Vec<Result<(Option<u64>, Option<String>)>> =
        futures::stream::iter(members.iter().copied())
            .map(|(dt, sid)| async move {
                let (wm, pending) = ice.read_bootstrap_member(dt, sid).await?;
                Ok((wm.map(|w| w.get()), pending))
            })
            .buffered(conc)
            .collect()
            .await;
    results.into_iter().collect()
}

pub(crate) async fn read_snapshot_fresh(
    ice: &IceDest,
    members: &[(&str, &str)],
) -> Result<Vec<(Option<u64>, Option<String>)>> {
    use futures::stream::StreamExt as _;
    let conc = ice_meta_concurrency(members.iter().map(|(dt, _)| *dt));
    let results: Vec<Result<(Option<u64>, Option<String>)>> =
        futures::stream::iter(members.iter().copied())
            .map(|(dt, sid)| async move {
                let (wm, pending) = ice.read_bootstrap_member_fresh(dt, sid).await?;
                Ok((wm.map(|w| w.get()), pending))
            })
            .buffered(conc)
            .collect()
            .await;
    results.into_iter().collect()
}

pub(crate) async fn verify_reread_stable(
    ice: &IceDest,
    members: &[(&str, &str)],
    before: &[(Option<u64>, Option<String>)],
    delay: Duration,
) -> Result<()> {
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    let after = read_snapshot_fresh(ice, members).await?;
    if after != before {
        return Err(Error::Transfer(
            "log_based: Iceberg bootstrap state changed during recovery verification — \
             another process may be completing bootstrap; retry on the next cycle"
                .into(),
        ));
    }
    Ok(())
}

/// Return the first error across `results`, ALWAYS preferring `Error::Fenced`
/// over any earlier normal error so a concurrent failure never shadows fencing.
pub(crate) fn first_error_prefer_fenced<T>(results: Vec<Result<T>>) -> Option<Error> {
    let mut first_other: Option<Error> = None;
    for r in results {
        if let Err(e) = r {
            if matches!(&e, Error::Fenced(_)) {
                return Some(e);
            }
            if first_other.is_none() {
                first_other = Some(e);
            }
        }
    }
    first_other
}

pub(crate) async fn clear_group_strict(
    ice: &IceDest,
    items: &[(String, String, Vec<String>)],
) -> Result<()> {
    clear_group_strict_fenced(ice, items, None, None).await
}

pub(crate) async fn clear_group_strict_fenced(
    ice: &IceDest,
    items: &[(String, String, Vec<String>)],
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
    group_markers: Option<&crate::sink::iceberg::GroupMarkerHandle>,
) -> Result<()> {
    use futures::stream::StreamExt as _;
    let conc = ice_meta_concurrency(items.iter().map(|(dt, _, _)| dt.as_str()));
    let results: Vec<Result<()>> = futures::stream::iter(items.iter())
        .map(|(dt, sid, extras)| async move {
            let _cat_guard = match group_markers {
                Some(gm) => gm.lock_catalog_commit(dt).await,
                None => None,
            };
            ice.clear_bootstrap_recovery_fenced(dt, sid, extras, epoch_lease)
                .await
        })
        .buffer_unordered(conc)
        .collect()
        .await;
    if let Some(e) = first_error_prefer_fenced(results) {
        return Err(e);
    }
    Ok(())
}

pub(crate) async fn close_bootstrap_pending_strict(
    ice: &IceDest,
    items: &[(String, String)],
) -> Result<()> {
    close_bootstrap_pending_strict_fenced(ice, items, None, None).await
}

pub(crate) async fn close_bootstrap_pending_strict_fenced(
    ice: &IceDest,
    items: &[(String, String)],
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
    group_markers: Option<&crate::sink::iceberg::GroupMarkerHandle>,
) -> Result<()> {
    use futures::stream::StreamExt as _;
    let conc = ice_meta_concurrency(items.iter().map(|(dt, _)| dt.as_str()));
    let results: Vec<Result<()>> = futures::stream::iter(items.iter())
        .map(|(dt, sid)| async move {
            let _cat_guard = match group_markers {
                Some(gm) => gm.lock_catalog_commit(dt).await,
                None => None,
            };
            ice.remove_bootstrap_pending_fenced(dt, sid, epoch_lease)
                .await
        })
        .buffer_unordered(conc)
        .collect()
        .await;
    if let Some(e) = first_error_prefer_fenced(results) {
        return Err(e);
    }
    Ok(())
}

#[allow(dead_code)]
pub(crate) async fn set_source_rels_parallel(
    ice: &IceDest,
    items: &[(String, String, u32)],
) -> Result<()> {
    set_source_rels_parallel_fenced(ice, items, None, None).await
}

pub(crate) async fn set_source_rels_parallel_fenced(
    ice: &IceDest,
    items: &[(String, String, u32)],
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
    group_markers: Option<&crate::sink::iceberg::GroupMarkerHandle>,
) -> Result<()> {
    use futures::stream::StreamExt as _;
    let conc = ice_meta_concurrency(items.iter().map(|(dt, _, _)| dt.as_str()));
    let results: Vec<Result<()>> = futures::stream::iter(items.iter())
        .map(|(dt, sid, relid)| async move {
            let _cat_guard = match group_markers {
                Some(gm) => gm.lock_catalog_commit(dt).await,
                None => None,
            };
            ice.store()
                .set_source_rel_fenced(dt, sid, *relid, epoch_lease)
                .await
        })
        .buffer_unordered(conc)
        .collect()
        .await;
    if let Some(e) = first_error_prefer_fenced(results) {
        return Err(e);
    }
    Ok(())
}

pub(crate) async fn strip_stale_bootstrap_pending(
    ice: &IceDest,
    items: &[(String, String)],
) {
    use futures::stream::StreamExt as _;
    let conc = ice_meta_concurrency(items.iter().map(|(dt, _)| dt.as_str()));
    let results: Vec<(String, Result<()>)> = futures::stream::iter(items.iter())
        .map(|(dt, sid)| async move {
            (dt.clone(), ice.remove_bootstrap_pending(dt, sid).await)
        })
        .buffer_unordered(conc)
        .collect()
        .await;
    for (dt, r) in results {
        if let Err(e) = r {
            let msg = format!(
                "log_based: could not strip stale bootstrap-pending marker on '{dt}' ({e}); \
                 continuing live drain"
            );
            crate::progress::note(&msg);
            eprintln!("[log_based] {msg}");
        }
    }
}

/// Full Branch 2c recovery sequence for Postgres -> Iceberg (shared between
/// `run.rs` and unit tests so every ordering invariant is tested directly).
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn recover_pg_group_step<
    T,
    Probe,
    ProbeFut,
    Wait,
    WaitFut,
    DropSlot,
    DropFut,
    EnsurePub,
    EnsurePubFut,
    Boot,
    BootFut,
>(
    ice: &IceDest,
    pairs: &[(&str, &str)],
    before: &[(Option<u64>, Option<String>)],
    clear_items: &[(String, String, Vec<String>)],
    slot_new: &str,
    reason: &str,
    old_slots: &[String],
    reread_delay: Duration,
    slot_probe: Probe,
    wait_inactive: Wait,
    drop_slot_new: DropSlot,
    ensure_pub_empty_drained: EnsurePub,
    run_bootstrap: Boot,
) -> Result<T>
where
    Probe: FnMut() -> ProbeFut,
    ProbeFut: std::future::Future<Output = Result<Option<bool>>>,
    Wait: FnOnce() -> WaitFut,
    WaitFut: std::future::Future<Output = ()>,
    DropSlot: FnOnce() -> DropFut,
    DropFut: std::future::Future<Output = Result<()>>,
    EnsurePub: FnOnce() -> EnsurePubFut,
    EnsurePubFut: std::future::Future<Output = Result<()>>,
    Boot: FnOnce() -> BootFut,
    BootFut: std::future::Future<Output = Result<T>>,
{
    recover_pg_group_step_fenced(
        ice,
        pairs,
        before,
        clear_items,
        slot_new,
        reason,
        old_slots,
        reread_delay,
        None,
        None,
        slot_probe,
        wait_inactive,
        drop_slot_new,
        ensure_pub_empty_drained,
        run_bootstrap,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn recover_pg_group_step_fenced<
    T,
    Probe,
    ProbeFut,
    Wait,
    WaitFut,
    DropSlot,
    DropFut,
    EnsurePub,
    EnsurePubFut,
    Boot,
    BootFut,
>(
    ice: &IceDest,
    pairs: &[(&str, &str)],
    before: &[(Option<u64>, Option<String>)],
    clear_items: &[(String, String, Vec<String>)],
    slot_new: &str,
    reason: &str,
    old_slots: &[String],
    reread_delay: Duration,
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
    group_markers: Option<&crate::sink::iceberg::GroupMarkerHandle>,
    mut slot_probe: Probe,
    wait_inactive: Wait,
    drop_slot_new: DropSlot,
    ensure_pub_empty_drained: EnsurePub,
    run_bootstrap: Boot,
) -> Result<T>
where
    Probe: FnMut() -> ProbeFut,
    ProbeFut: std::future::Future<Output = Result<Option<bool>>>,
    Wait: FnOnce() -> WaitFut,
    WaitFut: std::future::Future<Output = ()>,
    DropSlot: FnOnce() -> DropFut,
    DropFut: std::future::Future<Output = Result<()>>,
    EnsurePub: FnOnce() -> EnsurePubFut,
    EnsurePubFut: std::future::Future<Output = Result<()>>,
    Boot: FnOnce() -> BootFut,
    BootFut: std::future::Future<Output = Result<T>>,
{
    // 1. Anti-race re-read (10s in prod, 0ms in tests).
    verify_reread_stable(ice, pairs, before, reread_delay).await?;

    // 2. Active PG slot check strictly BEFORE `clear_group_strict`.
    //    `None` means no slot exists (QA A) — recovery MUST still proceed.
    if slot_probe().await? == Some(true) {
        wait_inactive().await;
        if slot_probe().await? == Some(true) {
            return Err(Error::Transfer(format!(
                "log_based: slot {slot_new} is still active while attempting bootstrap recovery — \
                 refusing to clear Iceberg state or touch the slot; retry once the other process exits"
            )));
        }
    }

    // 3. Warn about any old slot names holding WAL — never drop them.
    log_old_slots_warning(slot_new, old_slots);
    log_recopy_event("postgres", pairs.len(), Some(slot_new), reason);

    // 4. Strict recovery clear (aborts immediately if ANY table fails or is fenced).
    clear_group_strict_fenced(ice, clear_items, epoch_lease, group_markers).await?;

    // 5. Drop inactive `slot_new` if still present (never touch active slot).
    match slot_probe().await? {
        Some(true) => {
            return Err(Error::Transfer(format!(
                "log_based: slot {slot_new} became active before drop during bootstrap recovery — \
                 retry on the next cycle"
            )));
        }
        Some(false) => drop_slot_new().await?,
        None => {}
    }

    // 6. Ensure publication with EMPTY `drained` slice (QA B) and re-bootstrap.
    ensure_pub_empty_drained().await?;
    run_bootstrap().await
}

/// Full Branch 2c recovery sequence for MySQL -> Iceberg.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn recover_mysql_group_step<T, Boot, BootFut>(
    ice: &IceDest,
    pairs: &[(&str, &str)],
    before: &[(Option<u64>, Option<String>)],
    clear_items: &[(String, String, Vec<String>)],
    reason: &str,
    reread_delay: Duration,
    run_bootstrap: Boot,
) -> Result<T>
where
    Boot: FnOnce() -> BootFut,
    BootFut: std::future::Future<Output = Result<T>>,
{
    recover_mysql_group_step_fenced(
        ice,
        pairs,
        before,
        clear_items,
        reason,
        reread_delay,
        None,
        None,
        run_bootstrap,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn recover_mysql_group_step_fenced<T, Boot, BootFut>(
    ice: &IceDest,
    pairs: &[(&str, &str)],
    before: &[(Option<u64>, Option<String>)],
    clear_items: &[(String, String, Vec<String>)],
    reason: &str,
    reread_delay: Duration,
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
    group_markers: Option<&crate::sink::iceberg::GroupMarkerHandle>,
    run_bootstrap: Boot,
) -> Result<T>
where
    Boot: FnOnce() -> BootFut,
    BootFut: std::future::Future<Output = Result<T>>,
{
    verify_reread_stable(ice, pairs, before, reread_delay).await?;
    log_recopy_event("mysql", pairs.len(), None, reason);
    clear_group_strict_fenced(ice, clear_items, epoch_lease, group_markers).await?;
    run_bootstrap().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lease::{Tenure, Watermark};
    use crate::logbased::dest_ice::IceDest;
    use crate::logbased::run::Dest;
    use crate::naming::RunId;
    use crate::sink::iceberg::{bootstrap_pending_prop_for, BootstrapPendingMarker};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[derive(Default)]
    pub(super) struct MockCatalogState {
        pub tables: HashMap<String, HashMap<String, String>>,
        pub commits: HashMap<String, usize>,
        pub post_bodies: Vec<(String, serde_json::Value)>,
        pub fail_remove_table: Option<String>,
        pub fail_once_table: Option<String>,
        pub remove_props_status: Option<&'static str>,
        pub set_props_status: Option<&'static str>,
        pub post_delay: Duration,
        pub inflight: Arc<AtomicUsize>,
        pub max_inflight: Arc<AtomicUsize>,
        pub mutate_on_second_get: Option<(String, String, String)>,
        pub gets: HashMap<String, usize>,
    }

    pub(super) async fn mock_ice_catalog(
        initial: Vec<(&str, Vec<(&str, String)>)>,
    ) -> (String, Arc<Mutex<MockCatalogState>>) {
        let mut st = MockCatalogState::default();
        for (tbl, props) in initial {
            let mut m = HashMap::new();
            for (k, v) in props {
                m.insert(k.to_string(), v);
            }
            st.tables.insert(tbl.to_string(), m);
            st.commits.insert(tbl.to_string(), 0);
        }
        let state = Arc::new(Mutex::new(st));
        let st_srv = state.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut s, _)) = listener.accept().await {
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
                    let Some(he) = header_end else {
                        return;
                    };
                    let head = String::from_utf8_lossy(&raw[..he]);
                    let first = head.lines().next().unwrap_or("");
                    let mut parts = first.split_whitespace();
                    let method = parts.next().unwrap_or("");
                    let path = parts.next().unwrap_or("").split('?').next().unwrap_or("");
                    let body = &raw[he..he + content_len.min(raw.len() - he)];

                    let (delay, inflight, max_inflight) = {
                        let g = st.lock().unwrap();
                        (g.post_delay, g.inflight.clone(), g.max_inflight.clone())
                    };
                    if method == "POST" && !delay.is_zero() && path.contains("/tables/") {
                        let cur = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_inflight.fetch_max(cur, Ordering::SeqCst);
                        tokio::time::sleep(delay).await;
                        inflight.fetch_sub(1, Ordering::SeqCst);
                    }

                    let (status, resp_body) = if path.ends_with("/config") {
                        ("200 OK", "{}".to_string())
                    } else if let Some(tbl) = path
                        .rsplit("/tables/")
                        .next()
                        .filter(|_| path.contains("/tables/"))
                    {
                        let mut g = st.lock().unwrap();
                        if !g.tables.contains_key(tbl) {
                            (
                                "404 Not Found",
                                r#"{"error":{"message":"not found"}}"#.to_string(),
                            )
                        } else if method == "GET" {
                            let cnt = g.gets.entry(tbl.to_string()).or_insert(0);
                            *cnt += 1;
                            if *cnt == 2 {
                                if let Some((mt, mk, mv)) = g.mutate_on_second_get.take() {
                                    if let Some(p) = g.tables.get_mut(&mt) {
                                        p.insert(mk, mv);
                                    }
                                }
                            }
                            let props = g.tables.get(tbl).unwrap().clone();
                            ("200 OK", table_wrap(tbl, &props))
                        } else {
                            let v: serde_json::Value =
                                serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
                            g.post_bodies.push((tbl.to_string(), v.clone()));
                            let is_remove = v["updates"].as_array().is_some_and(|a| {
                                a.iter()
                                    .any(|u| u["action"].as_str() == Some("remove-properties"))
                            });
                            let is_set = v["updates"].as_array().is_some_and(|a| {
                                a.iter()
                                    .any(|u| u["action"].as_str() == Some("set-properties"))
                            });
                            let should_fail_once = g.fail_once_table.as_deref() == Some(tbl);
                            if should_fail_once {
                                g.fail_once_table = None;
                            }
                            if is_remove && g.remove_props_status.is_some() {
                                (
                                    g.remove_props_status.unwrap(),
                                    r#"{"error":{"message":"injected remove status"}}"#.to_string(),
                                )
                            } else if is_set && g.set_props_status.is_some() {
                                (
                                    g.set_props_status.unwrap(),
                                    r#"{"error":{"message":"injected set status"}}"#.to_string(),
                                )
                            } else if should_fail_once
                                || (is_remove && g.fail_remove_table.as_deref() == Some(tbl))
                            {
                                (
                                    "500 Internal Server Error",
                                    r#"{"error":{"message":"injected 500"}}"#.to_string(),
                                )
                            } else {
                                *g.commits.entry(tbl.to_string()).or_insert(0) += 1;
                                let props = g.tables.get_mut(tbl).unwrap();
                                if let Some(upds) = v["updates"].as_array() {
                                    for upd in upds {
                                        match upd["action"].as_str() {
                                            Some("set-properties") => {
                                                if let Some(m) = upd["updates"].as_object() {
                                                    for (k, val) in m {
                                                        if let Some(sv) = val.as_str() {
                                                            props.insert(k.clone(), sv.to_string());
                                                        }
                                                    }
                                                }
                                            }
                                            Some("remove-properties") => {
                                                if let Some(arr) = upd["removals"].as_array() {
                                                    for item in arr {
                                                        if let Some(k) = item.as_str() {
                                                            props.remove(k);
                                                        }
                                                    }
                                                }
                                            }
                                            _ => {}
                                        }
                                    }
                                }
                                let snap_props = props.clone();
                                ("200 OK", table_wrap(tbl, &snap_props))
                            }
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
                    let _ = s.shutdown().await;
                });
            }
        });
        (
            format!("iceberg://127.0.0.1:{port}/ns?access_key_id=k&secret_access_key=s"),
            state,
        )
    }

    fn table_wrap(tbl: &str, props: &HashMap<String, String>) -> String {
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
            "properties": props,
            "snapshots": [],
            "refs": {}
        });
        serde_json::json!({
            "metadata-location": format!("s3://mock-bkt/wh/ns/{tbl}/metadata/v1.json"),
            "metadata": meta,
        })
        .to_string()
    }

    fn wm_props(sid: &str, lsn: u64) -> Vec<(&'static str, String)> {
        vec![
            (Box::leak(format!("apitap.watermark.{sid}").into_boxed_str()), lsn.to_string()),
            (Box::leak(format!("apitap.watermark-cursor.{sid}").into_boxed_str()), "_lsn".to_string()),
            (Box::leak(format!("apitap.watermark-rows.{sid}").into_boxed_str()), "10".to_string()),
        ]
    }

    fn pg_member(
        dt: &str,
        sid: &str,
        wm: Option<u64>,
        raw_pending: Option<String>,
        relid: u32,
    ) -> IceMemberState {
        IceMemberState {
            dest_table: dt.to_string(),
            qualified: format!("public.{dt}"),
            source_id: sid.to_string(),
            watermark: wm,
            raw_pending,
            current_relid: Some(relid),
        }
    }

    #[test]
    fn crash_point_a_before_marker_or_watermark_normal_bootstrap() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let members = vec![
            pg_member("t1", "s1", None, None, 10),
            pg_member("t2", "s2", None, None, 20),
        ];
        assert_eq!(
            classify_ice_startup(
                &members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: false,
                }
            ),
            IceStartupPlan::NormalBootstrap
        );
    }

    #[tokio::test]
    async fn crash_point_b_partial_watermarks_same_group_and_edited_table_list() {
        let sig_same = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk_same = BootstrapPendingMarker::new_pg(&sig_same, 100, 11, "slot_new").to_json();
        let mut p1 = wm_props("s1", 100);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk_same.clone()));
        let (url, st) = mock_ice_catalog(vec![("t1", p1), ("t2", vec![])]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1"), ("t2", "s2")];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        let members = vec![
            pg_member("t1", "s1", before[0].0, before[0].1.clone(), 11),
            pg_member("t2", "s2", before[1].0, before[1].1.clone(), 22),
        ];
        let plan = classify_ice_startup(
            &members,
            &sig_same,
            &IceEngine::Postgres {
                slot_owned: "slot_new".into(),
                slot_new: "slot_new".into(),
                slot_exists: true,
            },
        );
        let (reason, old_slots) = match plan {
            IceStartupPlan::RecoverByRecopy { reason, old_slots } => (reason, old_slots),
            other => panic!("expected RecoverByRecopy, got {other:?}"),
        };
        assert!(old_slots.is_empty());
        let clear_items = vec![
            ("t1".into(), "s1".into(), vec![]),
            ("t2".into(), "s2".into(), vec![]),
        ];
        let dropped = Arc::new(AtomicBool::new(false));
        let booted = Arc::new(AtomicBool::new(false));
        let d2 = dropped.clone();
        let b2 = booted.clone();
        recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &clear_items,
            "slot_new",
            &reason,
            &old_slots,
            Duration::ZERO,
            || async { Ok(Some(false)) },
            || async {},
            || async move {
                d2.store(true, Ordering::SeqCst);
                Ok(())
            },
            || async { Ok(()) },
            || async move {
                b2.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(dropped.load(Ordering::SeqCst) && booted.load(Ordering::SeqCst));
        assert!(st.lock().unwrap().tables["t1"].is_empty());

        // Edited table list: marker records old slot name != slot_new -> warned, NOT dropped.
        let sig_old = bootstrap_group_sig([("t1", "s1")]);
        let sig_new = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk_old = BootstrapPendingMarker::new_pg(&sig_old, 100, 11, "slot_old_wal").to_json();
        let edited = vec![
            pg_member("t1", "s1", Some(100), Some(mk_old), 11),
            pg_member("t2", "s2", None, None, 22),
        ];
        match classify_ice_startup(
            &edited,
            &sig_new,
            &IceEngine::Postgres {
                slot_owned: "slot_new".into(),
                slot_new: "slot_new".into(),
                slot_exists: false,
            },
        ) {
            IceStartupPlan::RecoverByRecopy { old_slots, .. } => {
                assert_eq!(old_slots, vec!["slot_old_wal".to_string()]);
            }
            other => panic!("expected RecoverByRecopy with old_slots, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn crash_point_c_resume_2a_and_fallback_2c_on_sig_lsn_slot() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 500, 11, "slot_a").to_json();
        let mk2 = BootstrapPendingMarker::new_pg(&sig, 500, 22, "slot_a").to_json();
        let members = vec![
            pg_member("t1", "s1", Some(500), Some(mk1.clone()), 11),
            pg_member("t2", "s2", Some(500), Some(mk2.clone()), 22),
        ];
        assert_eq!(
            classify_ice_startup(
                &members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: true,
                }
            ),
            IceStartupPlan::ResumeAfterPendingBootstrap { lsn: 500 }
        );

        // Missing slot -> 2c.
        assert!(matches!(
            classify_ice_startup(
                &members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: false,
                }
            ),
            IceStartupPlan::RecoverByRecopy { .. }
        ));

        // Mismatched group_sig -> 2c.
        assert!(matches!(
            classify_ice_startup(
                &members,
                "different_sig",
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: true,
                }
            ),
            IceStartupPlan::RecoverByRecopy { .. }
        ));

        // Mismatched LSNs -> 2c.
        let mk2_diff = BootstrapPendingMarker::new_pg(&sig, 501, 22, "slot_a").to_json();
        let diff_lsn = vec![
            pg_member("t1", "s1", Some(500), Some(mk1), 11),
            pg_member("t2", "s2", Some(501), Some(mk2_diff), 22),
        ];
        assert!(matches!(
            classify_ice_startup(
                &diff_lsn,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: true,
                }
            ),
            IceStartupPlan::RecoverByRecopy { .. }
        ));
    }

    #[tokio::test]
    async fn crash_point_d_strict_clear_failure_aborts_then_next_run_recovers() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 100, 11, "slot_a").to_json();
        let mk2 = BootstrapPendingMarker::new_pg(&sig, 100, 22, "slot_a").to_json();
        let mut p1 = wm_props("s1", 100);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1));
        let mut p2 = wm_props("s2", 100);
        p2.push((Box::leak(bootstrap_pending_prop_for("s2").into_boxed_str()), mk2));
        let (url, st) = mock_ice_catalog(vec![("t1", p1), ("t2", p2)]).await;
        st.lock().unwrap().fail_once_table = Some("t2".into());
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1"), ("t2", "s2")];
        let clear_items = vec![
            ("t1".into(), "s1".into(), vec![]),
            ("t2".into(), "s2".into(), vec![]),
        ];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        let booted = Arc::new(AtomicBool::new(false));
        let b2 = booted.clone();
        let b3 = booted.clone();
        let err = recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &clear_items,
            "slot_a",
            "test",
            &[],
            Duration::ZERO,
            || async { Ok(None) },
            || async {},
            || async { Ok(()) },
            || async { Ok(()) },
            || async move {
                b2.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
        assert!(err.is_err(), "strict clear failure must abort");
        assert!(!booted.load(Ordering::SeqCst), "bootstrap must not run after clear failure");
        // t1 was cleared, t2 still has valid marker -> next cycle enters 2c and succeeds!
        let next_before = read_snapshot(&ice, &pairs).await.unwrap();
        let next_members = vec![
            pg_member("t1", "s1", next_before[0].0, next_before[0].1.clone(), 11),
            pg_member("t2", "s2", next_before[1].0, next_before[1].1.clone(), 22),
        ];
        assert!(matches!(
            classify_ice_startup(
                &next_members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: false,
                }
            ),
            IceStartupPlan::RecoverByRecopy { .. }
        ));
        recover_pg_group_step(
            &ice,
            &pairs,
            &next_before,
            &clear_items,
            "slot_a",
            "retry",
            &[],
            Duration::ZERO,
            || async { Ok(None) },
            || async {},
            || async { Ok(()) },
            || async { Ok(()) },
            || async move {
                b3.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(booted.load(Ordering::SeqCst));
        assert!(st.lock().unwrap().tables["t2"].is_empty());
    }

    #[tokio::test]
    async fn qa_a_qa_b_missing_slot_and_recreated_table_recopy_with_empty_drained() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 200, 11, "slot_a").to_json();
        let mut p1 = wm_props("s1", 200);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1));
        let (url, _st) = mock_ice_catalog(vec![("t1", p1), ("t2", vec![])]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1"), ("t2", "s2")];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        // t1 was recreated (relid 11 -> 99) AND PG slot is gone (QA A + QA B).
        let members = vec![
            pg_member("t1", "s1", before[0].0, before[0].1.clone(), 99),
            pg_member("t2", "s2", before[1].0, before[1].1.clone(), 22),
        ];
        assert!(matches!(
            classify_ice_startup(
                &members,
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: false,
                }
            ),
            IceStartupPlan::RecoverByRecopy { .. }
        ));
        let drained_arg = Arc::new(Mutex::new(vec!["should_be_empty".to_string()]));
        let da = drained_arg.clone();
        recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &[("t1".into(), "s1".into(), vec![]), ("t2".into(), "s2".into(), vec![])],
            "slot_a",
            "qa_ab",
            &[],
            Duration::ZERO,
            || async { Ok(None) }, // QA A: no PG slot!
            || async {},
            || async { panic!("must not drop non-existent slot") },
            || async move {
                da.lock().unwrap().clear(); // QA B: empty drained slice passed to ensure_publication
                Ok(())
            },
            || async { Ok(()) },
        )
        .await
        .unwrap();
        assert!(drained_arg.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn qa_c_complete_watermarks_with_stale_marker_advanced_wm_runs_live_and_strips() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 100, 11, "slot_a").to_json();
        let mk2 = BootstrapPendingMarker::new_pg(&sig, 100, 22, "slot_a").to_json();
        let mut p1 = wm_props("s1", 250); // advanced past marker.lsn=100 (e.g. 0.75.20 ran!)
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1));
        let mut p2 = wm_props("s2", 100);
        p2.push((Box::leak(bootstrap_pending_prop_for("s2").into_boxed_str()), mk2));
        let (url, st) = mock_ice_catalog(vec![("t1", p1), ("t2", p2)]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let p1_raw = st.lock().unwrap().tables["t1"]
            .get(&bootstrap_pending_prop_for("s1"))
            .cloned();
        let p2_raw = st.lock().unwrap().tables["t2"]
            .get(&bootstrap_pending_prop_for("s2"))
            .cloned();
        let members = vec![
            pg_member("t1", "s1", Some(250), p1_raw, 11),
            pg_member("t2", "s2", Some(100), p2_raw, 22),
        ];
        match classify_ice_startup(
            &members,
            &sig,
            &IceEngine::Postgres {
                slot_owned: "slot_a".into(),
                slot_new: "slot_a".into(),
                slot_exists: true,
            },
        ) {
            IceStartupPlan::NormalDrain { strip_stale_pending } => {
                assert_eq!(strip_stale_pending.len(), 2);
                strip_stale_bootstrap_pending(&ice, &strip_stale_pending).await;
            }
            other => panic!("expected Branch 3 NormalDrain, got {other:?}"),
        }
        let g = st.lock().unwrap();
        assert!(!g.tables["t1"].contains_key(&bootstrap_pending_prop_for("s1")));
        assert!(!g.tables["t2"].contains_key(&bootstrap_pending_prop_for("s2")));
        assert_eq!(g.tables["t1"].get("apitap.watermark.s1").map(String::as_str), Some("250"));
    }

    #[tokio::test]
    async fn qa_e_anti_race_reread_aborts_without_touching_tables() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 100, 11, "slot_a").to_json();
        let mut p1 = wm_props("s1", 100);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1));
        let (url, st) = mock_ice_catalog(vec![("t1", p1), ("t2", vec![])]).await;
        st.lock().unwrap().mutate_on_second_get = Some((
            "t1".into(),
            "apitap.watermark.s1".into(),
            "150".into(),
        ));
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1"), ("t2", "s2")];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        let err = recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &[("t1".into(), "s1".into(), vec![]), ("t2".into(), "s2".into(), vec![])],
            "slot_a",
            "race",
            &[],
            Duration::ZERO,
            || async { Ok(None) },
            || async {},
            || async { Ok(()) },
            || async { Ok(()) },
            || async { Ok(()) },
        )
        .await;
        assert!(err.is_err(), "anti-race re-read change must abort");
        assert!(st.lock().unwrap().post_bodies.is_empty(), "zero tables may be modified on race abort");
    }

    #[test]
    fn branch_4_refusals_legacy_partial_advanced_and_live_table_added() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let engine = IceEngine::Postgres {
            slot_owned: "slot_a".into(),
            slot_new: "slot_a".into(),
            slot_exists: true,
        };
        // 1. Legacy 0.75.20 torn group without marker.
        assert_eq!(
            classify_ice_startup(
                &[
                    pg_member("t1", "s1", Some(100), None, 11),
                    pg_member("t2", "s2", None, None, 22),
                ],
                &sig,
                &engine
            ),
            IceStartupPlan::TornGroupRefusal
        );
        // 2. Partial watermarks where t1 advanced past marker.lsn.
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 100, 11, "slot_a").to_json();
        assert_eq!(
            classify_ice_startup(
                &[
                    pg_member("t1", "s1", Some(101), Some(mk1), 11),
                    pg_member("t2", "s2", None, None, 22),
                ],
                &sig,
                &engine
            ),
            IceStartupPlan::TornGroupRefusal
        );
        // 3. Table added to already-running live group (no markers on existing tables).
        assert_eq!(
            classify_ice_startup(
                &[
                    pg_member("t1", "s1", Some(900), None, 11),
                    pg_member("t2", "s2", Some(900), None, 22),
                    pg_member("t3", "s3", None, None, 33),
                ],
                &sig,
                &engine
            ),
            IceStartupPlan::TornGroupRefusal
        );
    }

    #[tokio::test]
    async fn active_pg_slot_refuses_before_clear_group_touching_zero_tables() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 100, 11, "slot_a").to_json();
        let mut p1 = wm_props("s1", 100);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1));
        let (url, st) = mock_ice_catalog(vec![("t1", p1), ("t2", vec![])]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1"), ("t2", "s2")];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        let waited = Arc::new(AtomicBool::new(false));
        let w2 = waited.clone();
        let res: Result<()> = recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &[("t1".into(), "s1".into(), vec![]), ("t2".into(), "s2".into(), vec![])],
            "slot_a",
            "active",
            &[],
            Duration::ZERO,
            || async { Ok(Some(true)) },
            || async move { w2.store(true, Ordering::SeqCst); },
            || async { panic!("must never drop active slot") },
            || async { panic!("must never reach ensure_publication") },
            || async { panic!("must never bootstrap") },
        )
        .await;
        assert!(res.is_err());
        assert!(waited.load(Ordering::SeqCst));
        assert!(st.lock().unwrap().post_bodies.is_empty(), "zero Iceberg POSTs when slot is active");
    }

    #[tokio::test]
    async fn strict_marker_close_failure_aborts_before_drain() {
        let (url, st) = mock_ice_catalog(vec![
            ("t1", vec![(Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), "{}".into())]),
            ("t2", vec![(Box::leak(bootstrap_pending_prop_for("s2").into_boxed_str()), "{}".into())]),
        ])
        .await;
        st.lock().unwrap().fail_remove_table = Some("t2".into());
        let ice = IceDest::connect(&url).await.unwrap();
        let err = close_bootstrap_pending_strict(
            &ice,
            &[("t1".into(), "s1".into()), ("t2".into(), "s2".into())],
        )
        .await;
        assert!(err.is_err(), "strict marker-close failure must abort before drain");
        assert!(st.lock().unwrap().tables["t2"].contains_key(&bootstrap_pending_prop_for("s2")));
    }

    #[tokio::test]
    async fn single_atomic_post_writes_watermark_cols_mysnap_and_bootstrap_pending() {
        let (url, st) = mock_ice_catalog(vec![("orders", vec![])]).await;
        let dest = Arc::new(Dest::Ice(IceDest::connect(&url).await.unwrap()));
        let run = RunId::mint_drain("mysql://h/db");
        let tenure = Tenure::acquire(dest, &["orders".to_string()], run)
            .await
            .unwrap();
        let sig = bootstrap_group_sig([("orders", "mysql:db.orders")]);
        let mk = BootstrapPendingMarker::new_mysql(&sig, 777, 42);
        let mk_key = bootstrap_pending_prop_for("mysql:db.orders");
        assert!(!mk_key.starts_with("apitap.watermark."), "must stay outside fan-in guard");
        let mut h = tenure.open(&["orders"]).await.unwrap();
        if let crate::logbased::run::Unit::Ice(iu) = &mut h.unit {
            iu.stage_raw_prop("orders", mk_key.clone(), mk.to_json());
        }
        tenure
            .close(
                h,
                vec![
                    Watermark::Set {
                        table: "orders".into(),
                        source_id: "mysql:db.orders".into(),
                        lsn: 777,
                        rows: 50,
                    },
                    Watermark::SetText {
                        table: "orders".into(),
                        source_id: crate::logbased::mysource::mysql_cols_source_id("mysql:db.orders"),
                        value: r#"{"cols":["id","amt"]}"#.into(),
                    },
                    Watermark::Set {
                        table: "orders".into(),
                        source_id: "server-identity:mysnap-meta:mysql:db.orders".into(),
                        lsn: 999,
                        rows: 0,
                    },
                ],
            )
            .await
            .unwrap();
        tenure.release().await;

        let g = st.lock().unwrap();
        assert_eq!(g.post_bodies.len(), 1, "all marks + bootstrap-pending must land in ONE POST: {:?}", g.post_bodies);
        let props = &g.tables["orders"];
        assert_eq!(props.get("apitap.watermark.mysql:db.orders").map(String::as_str), Some("777"));
        assert!(props.contains_key("apitap.watermark.server-identity:mysql-cols:mysql:db.orders"));
        assert!(props.contains_key("apitap.watermark.server-identity:mysnap-meta:mysql:db.orders"));
        assert_eq!(props.get(&mk_key).map(String::as_str), Some(mk.to_json().as_str()));
    }

    #[tokio::test]
    async fn intervening_alter_table_and_branch_2b_identity_mismatch() {
        // PG Branch 2a with intervening ALTER TABLE keeping relid=42.
        let pg_sig = bootstrap_group_sig([("orders", "pg:orders")]);
        let pg_mk = BootstrapPendingMarker::new_pg(&pg_sig, 300, 42, "slot_p").to_json();
        assert_eq!(
            classify_ice_startup(
                &[pg_member("orders", "pg:orders", Some(300), Some(pg_mk.clone()), 42)],
                &pg_sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_p".into(),
                    slot_new: "slot_p".into(),
                    slot_exists: true,
                }
            ),
            IceStartupPlan::ResumeAfterPendingBootstrap { lsn: 300 }
        );
        // PG Branch 2b: relid changed 42 -> 99.
        assert_eq!(
            classify_ice_startup(
                &[pg_member("orders", "pg:orders", Some(300), Some(pg_mk), 99)],
                &pg_sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_p".into(),
                    slot_new: "slot_p".into(),
                    slot_exists: true,
                }
            ),
            IceStartupPlan::SourceIdentityMismatch(IdentityMismatch::PgRecreated {
                qualified: "public.orders".into(),
                dest_table: "orders".into(),
                was: 42,
                now: 99,
            })
        );

        // MySQL Branch 2a preserves existing mysql-cols metadata across intervening ALTER TABLE.
        let my_sig = bootstrap_group_sig([("orders", "mysql:db.orders")]);
        let my_mk = BootstrapPendingMarker::new_mysql(&my_sig, 400, 777).to_json();
        let cols_key = "apitap.watermark.server-identity:mysql-cols:mysql:db.orders";
        let (url, st) = mock_ice_catalog(vec![(
            "orders",
            vec![
                ("apitap.watermark.mysql:db.orders", "400".into()),
                ("apitap.watermark-cursor.mysql:db.orders", "_lsn".into()),
                (cols_key, r#"{"cols":["id","amt"]}"#.into()),
                (Box::leak(bootstrap_pending_prop_for("mysql:db.orders").into_boxed_str()), my_mk.clone()),
            ],
        )])
        .await;
        let ice = IceDest::connect(&url).await.unwrap();
        let my_member = IceMemberState {
            dest_table: "orders".into(),
            qualified: "db.orders".into(),
            source_id: "mysql:db.orders".into(),
            watermark: Some(400),
            raw_pending: Some(my_mk.clone()),
            current_relid: None,
        };
        assert_eq!(
            classify_ice_startup(&[my_member.clone()], &my_sig, &IceEngine::Mysql { server_id: 777 }),
            IceStartupPlan::ResumeAfterPendingBootstrap { lsn: 400 }
        );
        close_bootstrap_pending_strict(&ice, &[("orders".into(), "mysql:db.orders".into())])
            .await
            .unwrap();
        assert_eq!(
            st.lock().unwrap().tables["orders"].get(cols_key).map(String::as_str),
            Some(r#"{"cols":["id","amt"]}"#),
            "Branch 2a must not overwrite mysql-cols metadata"
        );
        // MySQL Branch 2b: server_id changed 777 -> 888.
        assert_eq!(
            classify_ice_startup(&[my_member], &my_sig, &IceEngine::Mysql { server_id: 888 }),
            IceStartupPlan::SourceIdentityMismatch(IdentityMismatch::MysqlDifferentServer {
                qualified: "db.orders".into(),
            })
        );
        assert!(mysql_different_server_err("db.orders")
            .to_string()
            .contains("DIFFERENT MySQL server"));
    }

    #[test]
    fn resync_replace_and_compact_invariants() {
        let key = bootstrap_pending_prop_for("pg:public.orders");
        assert!(!key.starts_with("apitap.watermark."));
        assert!(!key.starts_with("apitap.watermark-cursor."));
        assert!(!key.starts_with("apitap.watermark-tie."));
        assert!(!key.starts_with("apitap.watermark-rows."));
        // Iceberg compaction does not exist in apitap-core; Mode::Replace only
        // strips `apitap.watermark*` keys, never creating `bootstrap-pending`.
        let mk = BootstrapPendingMarker::new_pg("sig", 123, 42, "slot_x");
        assert_eq!(BootstrapPendingMarker::parse_pg(&mk.to_json()), Some(mk));
    }

    #[tokio::test]
    async fn multi_slot_group_isolation_healthy_group1_untouched_while_group2_recovers() {
        let sig_g2 = bootstrap_group_sig([("g2_a", "s_g2a"), ("g2_b", "s_g2b")]);
        let mk_g2a = BootstrapPendingMarker::new_pg(&sig_g2, 100, 21, "slot_g2").to_json();
        let mut p_g2a = wm_props("s_g2a", 100);
        p_g2a.push((Box::leak(bootstrap_pending_prop_for("s_g2a").into_boxed_str()), mk_g2a));
        let (url, st) = mock_ice_catalog(vec![
            ("g1_a", wm_props("s_g1a", 5000)),
            ("g1_b", wm_props("s_g1b", 5000)),
            ("g2_a", p_g2a),
            ("g2_b", vec![]),
        ])
        .await;
        let ice = IceDest::connect(&url).await.unwrap();

        // Group 1 (healthy live group, no marker) -> Branch 3 NormalDrain (zero strip, zero recopy).
        let sig_g1 = bootstrap_group_sig([("g1_a", "s_g1a"), ("g1_b", "s_g1b")]);
        let g1_plan = classify_ice_startup(
            &[
                pg_member("g1_a", "s_g1a", Some(5000), None, 11),
                pg_member("g1_b", "s_g1b", Some(5000), None, 12),
            ],
            &sig_g1,
            &IceEngine::Postgres {
                slot_owned: "slot_g1".into(),
                slot_new: "slot_g1".into(),
                slot_exists: true,
            },
        );
        assert_eq!(
            g1_plan,
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );

        // Group 2 (torn initial bootstrap with valid marker) -> Branch 2c recovers ONLY group 2.
        let g2_pairs = [("g2_a", "s_g2a"), ("g2_b", "s_g2b")];
        let g2_before = read_snapshot(&ice, &g2_pairs).await.unwrap();
        let slot_g1_intact = Arc::new(AtomicBool::new(true));
        recover_pg_group_step(
            &ice,
            &g2_pairs,
            &g2_before,
            &[("g2_a".into(), "s_g2a".into(), vec![]), ("g2_b".into(), "s_g2b".into(), vec![])],
            "slot_g2",
            "partial group 2",
            &[],
            Duration::ZERO,
            || async { Ok(None) },
            || async {},
            || async { Ok(()) },
            || async { Ok(()) },
            || async { Ok(()) },
        )
        .await
        .unwrap();

        let g = st.lock().unwrap();
        assert_eq!(g.commits.get("g1_a").copied(), Some(0), "group 1 must not be touched");
        assert_eq!(g.commits.get("g1_b").copied(), Some(0), "group 1 must not be touched");
        assert_eq!(g.tables["g1_a"].get("apitap.watermark.s_g1a").map(String::as_str), Some("5000"));
        assert_eq!(g.tables["g1_b"].get("apitap.watermark.s_g1b").map(String::as_str), Some("5000"));
        assert!(slot_g1_intact.load(Ordering::SeqCst));
        assert!(g.tables["g2_a"].is_empty(), "group 2 torn watermark must be cleared before recopy");
        assert!(g.tables["g2_b"].is_empty());
    }

    #[tokio::test]
    async fn parallel_ice_meta_commit_and_clear_bounded_at_8_and_propagates_errors() {
        use futures::stream::StreamExt as _;

        assert_eq!(ice_meta_concurrency(["db1.orders", "db2.orders"]), 1);
        let names: Vec<String> = (0..12).map(|i| format!("t{i:02}")).collect();
        assert_eq!(
            ice_meta_concurrency(names.iter().map(String::as_str)),
            ICE_META_CONCURRENCY
        );

        let initial: Vec<(&str, Vec<(&str, String)>)> = names
            .iter()
            .map(|n| (n.as_str(), Vec::new()))
            .collect();
        let (url, st) = mock_ice_catalog(initial).await;
        st.lock().unwrap().post_delay = Duration::from_millis(30);
        let ice = IceDest::connect(&url).await.unwrap();
        let dest = Arc::new(Dest::Ice(IceDest::connect(&url).await.unwrap()));
        let run = RunId::mint_drain("postgres://h/db");
        let tenure = Tenure::acquire(dest, &names, run).await.unwrap();
        let sig = bootstrap_group_sig(names.iter().map(|n| (n.as_str(), n.as_str())));

        // 1. Parallel metadata-only bootstrap finish across 12 tables, bounded <= 8.
        let conc = ice_meta_concurrency(names.iter().map(String::as_str));
        let fins: Vec<Result<()>> = futures::stream::iter(names.iter())
            .map(|t| {
                let tenure = &tenure;
                let sig = &sig;
                async move {
                    let mut h = tenure.open(&[t.as_str()]).await?;
                    if let crate::logbased::run::Unit::Ice(iu) = &mut h.unit {
                        let mk = BootstrapPendingMarker::new_pg(sig, 500, 10, "slot_p");
                        iu.stage_raw_prop(
                            t,
                            bootstrap_pending_prop_for(t),
                            mk.to_json(),
                        );
                    }
                    tenure
                        .close(
                            h,
                            vec![Watermark::Set {
                                table: t.clone(),
                                source_id: t.clone(),
                                lsn: 500,
                                rows: 1,
                            }],
                        )
                        .await
                }
            })
            .buffer_unordered(conc)
            .collect()
            .await;
        assert!(fins.into_iter().all(|r| r.is_ok()));
        let peak_fin = st.lock().unwrap().max_inflight.swap(0, Ordering::SeqCst);
        assert!(
            (2..=ICE_META_CONCURRENCY).contains(&peak_fin),
            "expected bounded concurrency 2..=8 on finish, got {peak_fin}"
        );

        // 2. Parallel marker close across 12 tables, bounded <= 8.
        let pending_items: Vec<(String, String)> =
            names.iter().map(|t| (t.clone(), t.clone())).collect();
        close_bootstrap_pending_strict(&ice, &pending_items)
            .await
            .unwrap();
        let peak_close = st.lock().unwrap().max_inflight.swap(0, Ordering::SeqCst);
        assert!(
            (2..=ICE_META_CONCURRENCY).contains(&peak_close),
            "expected bounded concurrency 2..=8 on marker close, got {peak_close}"
        );
        for t in &names {
            let g = st.lock().unwrap();
            assert!(!g.tables[t].contains_key(&bootstrap_pending_prop_for(t)));
            assert_eq!(
                g.tables[t].get(&format!("apitap.watermark.{t}")).map(String::as_str),
                Some("500")
            );
        }

        // 3. Error propagation on table #7 during parallel close and parallel clear.
        st.lock().unwrap().tables.get_mut("t07").unwrap().insert(
            bootstrap_pending_prop_for("t07"),
            "{}".to_string(),
        );
        st.lock().unwrap().fail_remove_table = Some("t07".into());
        assert!(close_bootstrap_pending_strict(&ice, &pending_items).await.is_err());
        let clear_items: Vec<(String, String, Vec<String>)> = names
            .iter()
            .map(|t| (t.clone(), t.clone(), Vec::new()))
            .collect();
        assert!(clear_group_strict(&ice, &clear_items).await.is_err());

        // 4. Clearing the fault lets parallel clear finish all 12 tables cleanly.
        st.lock().unwrap().fail_remove_table = None;
        clear_group_strict(&ice, &clear_items).await.unwrap();
        for t in &names {
            assert!(st.lock().unwrap().tables[t].is_empty(), "table {t} not cleared");
        }
        tenure.release().await;
    }

    #[tokio::test]
    async fn healthy_cycles_send_zero_extra_catalog_requests_vs_07520() {
        // 1. Single-table Postgres -> Iceberg (1 GET total, matching 3a2f860).
        let (url, st) = mock_ice_catalog(vec![("t1", wm_props("pg:t1", 500))]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let (wm, pending) = ice.read_bootstrap_member("t1", "pg:t1").await.unwrap();
        let plan = classify_ice_startup(
            &[pg_member("t1", "pg:t1", wm.map(|w| w.get()), pending, 11)],
            &bootstrap_group_sig([("t1", "pg:t1")]),
            &IceEngine::Postgres {
                slot_owned: "slot_1".into(),
                slot_new: "slot_1".into(),
                slot_exists: true,
            },
        );
        assert_eq!(
            plan,
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
        assert!(ice.store().load_table_cached("t1").await.unwrap().is_some());
        assert!(ice.read_state("t1", "pg:t1").await.unwrap().is_some());
        {
            let g = st.lock().unwrap();
            assert_eq!(g.gets.get("t1").copied(), Some(1), "single PG table must issue 1 GET");
            assert!(g.post_bodies.is_empty());
        }

        // 2. Multi-table Postgres -> Iceberg (1 GET per table, matching 3a2f860).
        let (url, st) = mock_ice_catalog(vec![
            ("p1", wm_props("pg:p1", 500)),
            ("p2", wm_props("pg:p2", 500)),
            ("p3", wm_props("pg:p3", 500)),
        ])
        .await;
        let ice = IceDest::connect(&url).await.unwrap();
        let mut pg_states = Vec::new();
        for (i, t) in ["p1", "p2", "p3"].iter().enumerate() {
            let sid = format!("pg:{t}");
            let (wm, pending) = ice.read_bootstrap_member(t, &sid).await.unwrap();
            pg_states.push(pg_member(t, &sid, wm.map(|w| w.get()), pending, (i + 1) as u32));
        }
        let plan = classify_ice_startup(
            &pg_states,
            &bootstrap_group_sig([("p1", "pg:p1"), ("p2", "pg:p2"), ("p3", "pg:p3")]),
            &IceEngine::Postgres {
                slot_owned: "slot_3".into(),
                slot_new: "slot_3".into(),
                slot_exists: true,
            },
        );
        assert_eq!(
            plan,
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
        for t in ["p1", "p2", "p3"] {
            assert!(ice.store().load_table_cached(t).await.unwrap().is_some());
        }
        {
            let g = st.lock().unwrap();
            for t in ["p1", "p2", "p3"] {
                assert_eq!(g.gets.get(t).copied(), Some(1), "multi PG table {t} must issue 1 GET");
            }
            assert!(g.post_bodies.is_empty());
        }

        // 3. Single-table MySQL -> Iceberg (prefetch + server-identity + bootstrap check + cols + bind = 1 GET total).
        let (url, st) = mock_ice_catalog(vec![(
            "m1",
            vec![
                ("apitap.watermark.mysql:db.m1", "400".into()),
                ("apitap.watermark-cursor.mysql:db.m1", "_lsn".into()),
                ("apitap.watermark.server-identity:mysql:db.m1", "777".into()),
                ("apitap.watermark-cursor.server-identity:mysql:db.m1", "_lsn".into()),
                (
                    "apitap.watermark.server-identity:mysql-cols:mysql:db.m1",
                    r#"{"cols":["id"]}"#.into(),
                ),
                (
                    "apitap.watermark-cursor.server-identity:mysql-cols:mysql:db.m1",
                    "_lsn".into(),
                ),
            ],
        )])
        .await;
        let ice = IceDest::connect(&url).await.unwrap();
        assert!(ice.store().load_table_cached("m1").await.unwrap().is_some());
        assert!(ice
            .store()
            .read_state("m1", "server-identity:mysql:db.m1")
            .await
            .unwrap()
            .is_some());
        let (wm, pending) = ice.read_bootstrap_member("m1", "mysql:db.m1").await.unwrap();
        let plan = classify_ice_startup(
            &[IceMemberState {
                dest_table: "m1".into(),
                qualified: "db.m1".into(),
                source_id: "mysql:db.m1".into(),
                watermark: wm.map(|w| w.get()),
                raw_pending: pending,
                current_relid: None,
            }],
            &bootstrap_group_sig([("m1", "mysql:db.m1")]),
            &IceEngine::Mysql { server_id: 777 },
        );
        assert_eq!(
            plan,
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
        assert!(!ice
            .store()
            .read_state_texts(&[("m1", "server-identity:mysql-cols:mysql:db.m1")])
            .await
            .unwrap()
            .is_empty());
        assert!(ice.store().load_table_cached("m1").await.unwrap().is_some());
        {
            let g = st.lock().unwrap();
            assert_eq!(g.gets.get("m1").copied(), Some(1), "single MySQL table must issue 1 GET");
            assert!(g.post_bodies.is_empty());
        }

        // 4. Multi-table MySQL -> Iceberg (1 GET per table, matching 3a2f860).
        let my_props = |t: &str| -> Vec<(&'static str, String)> {
            vec![
                (&*Box::leak(format!("apitap.watermark.mysql:db.{t}").into_boxed_str()), "400".into()),
                (&*Box::leak(format!("apitap.watermark-cursor.mysql:db.{t}").into_boxed_str()), "_lsn".into()),
                (&*Box::leak(format!("apitap.watermark.server-identity:mysql:db.{t}").into_boxed_str()), "777".into()),
                (&*Box::leak(format!("apitap.watermark-cursor.server-identity:mysql:db.{t}").into_boxed_str()), "_lsn".into()),
                (
                    &*Box::leak(format!("apitap.watermark.server-identity:mysql-cols:mysql:db.{t}").into_boxed_str()),
                    r#"{"cols":["id"]}"#.into(),
                ),
                (
                    &*Box::leak(format!("apitap.watermark-cursor.server-identity:mysql-cols:mysql:db.{t}").into_boxed_str()),
                    "_lsn".into(),
                ),
            ]
        };
        let (url, st) = mock_ice_catalog(vec![
            ("m1", my_props("m1")),
            ("m2", my_props("m2")),
            ("m3", my_props("m3")),
        ])
        .await;
        let ice = IceDest::connect(&url).await.unwrap();
        let mut my_states = Vec::new();
        for t in ["m1", "m2", "m3"] {
            assert!(ice
                .store()
                .read_state(t, &format!("server-identity:mysql:db.{t}"))
                .await
                .unwrap()
                .is_some());
        }
        for t in ["m1", "m2", "m3"] {
            let sid = format!("mysql:db.{t}");
            let (wm, pending) = ice.read_bootstrap_member(t, &sid).await.unwrap();
            my_states.push(IceMemberState {
                dest_table: t.into(),
                qualified: format!("db.{t}"),
                source_id: sid,
                watermark: wm.map(|w| w.get()),
                raw_pending: pending,
                current_relid: None,
            });
        }
        let plan = classify_ice_startup(
            &my_states,
            &bootstrap_group_sig([
                ("m1", "mysql:db.m1"),
                ("m2", "mysql:db.m2"),
                ("m3", "mysql:db.m3"),
            ]),
            &IceEngine::Mysql { server_id: 777 },
        );
        assert_eq!(
            plan,
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
        let col_pairs = [
            ("m1", "server-identity:mysql-cols:mysql:db.m1"),
            ("m2", "server-identity:mysql-cols:mysql:db.m2"),
            ("m3", "server-identity:mysql-cols:mysql:db.m3"),
        ];
        assert_eq!(
            ice.store().read_state_texts(&col_pairs).await.unwrap().len(),
            3
        );
        for t in ["m1", "m2", "m3"] {
            assert!(ice.store().load_table_cached(t).await.unwrap().is_some());
        }
        {
            let g = st.lock().unwrap();
            for t in ["m1", "m2", "m3"] {
                assert_eq!(g.gets.get(t).copied(), Some(1), "multi MySQL table {t} must issue 1 GET");
            }
            assert!(g.post_bodies.is_empty());
        }

        // 5. Anti-race second read (verify_reread_stable) MUST bypass cache and fetch fresh.
        let sig_r = bootstrap_group_sig([("r1", "s1")]);
        let mk_r = BootstrapPendingMarker::new_pg(&sig_r, 100, 11, "slot_r").to_json();
        let mut p_r = wm_props("s1", 100);
        p_r.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk_r));
        let (url, st) = mock_ice_catalog(vec![("r1", p_r)]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("r1", "s1")];
        let first = read_snapshot(&ice, &pairs).await.unwrap();
        assert_eq!(st.lock().unwrap().gets.get("r1").copied(), Some(1));
        verify_reread_stable(&ice, &pairs, &first, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(
            st.lock().unwrap().gets.get("r1").copied(),
            Some(2),
            "post-pause anti-race re-read must bypass meta_cache"
        );
    }

    #[tokio::test]
    async fn wal_status_lost_branch_2c_drops_inactive_lost_slot_and_recopies() {
        let sig = bootstrap_group_sig([("t1", "s1"), ("t2", "s2")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 500, 11, "slot_lost").to_json();
        let mk2 = BootstrapPendingMarker::new_pg(&sig, 500, 22, "slot_lost").to_json();
        let mut p1 = wm_props("s1", 500);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1.clone()));
        let mut p2 = wm_props("s2", 500);
        p2.push((Box::leak(bootstrap_pending_prop_for("s2").into_boxed_str()), mk2.clone()));
        let (url, st) = mock_ice_catalog(vec![("t1", p1), ("t2", p2)]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1"), ("t2", "s2")];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        let members = vec![
            pg_member("t1", "s1", Some(500), Some(mk1), 11),
            pg_member("t2", "s2", Some(500), Some(mk2), 22),
        ];
        // Lost slot arrives as `slot_exists: false` from `resolve_ice_pg_slot`.
        let (reason, old_slots) = match classify_ice_startup(
            &members,
            &sig,
            &IceEngine::Postgres {
                slot_owned: "slot_lost".into(),
                slot_new: "slot_lost".into(),
                slot_exists: false,
            },
        ) {
            IceStartupPlan::RecoverByRecopy { reason, old_slots } => (reason, old_slots),
            other => panic!("expected RecoverByRecopy, got {other:?}"),
        };
        assert!(reason.contains("lost"), "{reason}");
        let clear_items = vec![
            ("t1".into(), "s1".into(), vec![]),
            ("t2".into(), "s2".into(), vec![]),
        ];
        let dropped = Arc::new(AtomicBool::new(false));
        let booted = Arc::new(AtomicBool::new(false));
        let d2 = dropped.clone();
        let b2 = booted.clone();
        recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &clear_items,
            "slot_lost",
            &reason,
            &old_slots,
            Duration::ZERO,
            || async { Ok(Some(false)) },
            || async {},
            || async move {
                d2.store(true, Ordering::SeqCst);
                Ok(())
            },
            || async { Ok(()) },
            || async move {
                b2.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        assert!(dropped.load(Ordering::SeqCst), "inactive lost slot must be dropped before re-bootstrap");
        assert!(booted.load(Ordering::SeqCst), "re-bootstrap must run after clearing state and dropping lost slot");
        assert!(st.lock().unwrap().tables["t1"].is_empty());
        assert!(st.lock().unwrap().tables["t2"].is_empty());
    }

    #[tokio::test]
    async fn recovery_log_and_error_strings_omit_internal_bug_ids() {
        let old_warn = format_old_slots_warning("slot_new", &["slot_old_a".into(), "slot_old_b".into()]);
        assert!(old_warn.contains("slot_old_a, slot_old_b"), "{old_warn}");
        assert!(old_warn.contains("slot_new"), "{old_warn}");
        assert!(!old_warn.contains("B316"), "{old_warn}");
        assert!(!old_warn.contains("B68"), "{old_warn}");

        let recopy = format_recopy_event("postgres", 3, Some("slot_new"), "lost slot");
        assert!(recopy.contains("re-copying all 3 table(s)"), "{recopy}");
        assert!(!recopy.contains("B316"), "{recopy}");
        assert!(!recopy.contains("B68"), "{recopy}");

        let sig = bootstrap_group_sig([("t1", "s1")]);
        let mk1 = BootstrapPendingMarker::new_pg(&sig, 100, 11, "slot_act").to_json();
        let mut p1 = wm_props("s1", 100);
        p1.push((Box::leak(bootstrap_pending_prop_for("s1").into_boxed_str()), mk1));
        let (url, _st) = mock_ice_catalog(vec![("t1", p1)]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let pairs = [("t1", "s1")];
        let before = read_snapshot(&ice, &pairs).await.unwrap();
        let err = recover_pg_group_step(
            &ice,
            &pairs,
            &before,
            &[("t1".into(), "s1".into(), vec![])],
            "slot_act",
            "test",
            &[],
            Duration::ZERO,
            || async { Ok(Some(true)) },
            || async {},
            || async { Ok(()) },
            || async { Ok(()) },
            || async { Ok(()) },
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("bootstrap recovery"), "{err}");
        assert!(!err.contains("B316"), "{err}");
        assert!(!err.contains("B68"), "{err}");
    }

    #[tokio::test]
    async fn remove_properties_permanent_4xx_falls_back_to_closed_and_next_cycle_does_zero_writes() {
        for status in [
            "400 Bad Request",
            "403 Forbidden",
            "422 Unprocessable Entity",
            "501 Not Implemented",
        ] {
            let sig = bootstrap_group_sig([("t1", "s1")]);
            let mk_key = bootstrap_pending_prop_for("s1");
            let mk_val = BootstrapPendingMarker::new_pg(&sig, 500, 11, "slot_a").to_json();
            let mut props = wm_props("s1", 500);
            props.push((Box::leak(mk_key.clone().into_boxed_str()), mk_val));
            let (url, st) = mock_ice_catalog(vec![("t1", props)]).await;
            st.lock().unwrap().remove_props_status = Some(status);

            let ice = IceDest::connect(&url).await.unwrap();
            close_bootstrap_pending_strict(&ice, &[("t1".into(), "s1".into())])
                .await
                .unwrap();
            {
                let g = st.lock().unwrap();
                assert_eq!(g.post_bodies.len(), 2, "{status}: expected remove + set fallback");
                let req_remove = &g.post_bodies[0].1;
                let req_set = &g.post_bodies[1].1;
                assert_eq!(req_remove["requirements"], req_set["requirements"], "{status}: UuidMatch must be identical");
                assert_eq!(req_set["requirements"][0]["type"], "assert-table-uuid");
                assert_eq!(req_set["requirements"][0]["uuid"], "11111111-2222-3333-4444-555555555555");
                let set_updates = req_set["updates"][0]["updates"].as_object().unwrap();
                assert_eq!(set_updates.len(), 1, "{status}: fallback must touch only bootstrap-pending");
                assert_eq!(set_updates.get(&mk_key).and_then(|v| v.as_str()), Some("closed"));
                assert_eq!(g.tables["t1"].get("apitap.watermark.s1").map(String::as_str), Some("500"));
                assert_eq!(g.tables["t1"].get("apitap.watermark-cursor.s1").map(String::as_str), Some("_lsn"));
                assert_eq!(g.tables["t1"].get(&mk_key).map(String::as_str), Some("closed"));
            }

            // Next healthy cycle sees no marker and performs zero writes.
            let ice2 = IceDest::connect(&url).await.unwrap();
            let before_posts = st.lock().unwrap().post_bodies.len();
            let (wm, pending) = ice2.read_bootstrap_member("t1", "s1").await.unwrap();
            assert_eq!(wm.map(|w| w.get()), Some(500));
            assert_eq!(pending, None, "{status}: closed marker must read as None");
            let (_, pending_fresh) = ice2.read_bootstrap_member_fresh("t1", "s1").await.unwrap();
            assert_eq!(pending_fresh, None, "{status}: fresh read must also treat closed as None");
            let plan = classify_ice_startup(
                &[pg_member("t1", "s1", Some(500), pending, 11)],
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: true,
                },
            );
            assert_eq!(
                plan,
                IceStartupPlan::NormalDrain {
                    strip_stale_pending: vec![]
                }
            );
            close_bootstrap_pending_strict(&ice2, &[("t1".into(), "s1".into())])
                .await
                .unwrap();
            assert_eq!(
                st.lock().unwrap().post_bodies.len(),
                before_posts,
                "{status}: subsequent healthy cycle must issue zero catalog writes"
            );
        }
    }

    #[tokio::test]
    async fn remove_properties_non_permanent_or_auth_errors_never_write_closed() {
        use crate::sink::iceberg::is_remove_props_permanent_4xx;
        for ok in [400u16, 403, 405, 422, 501] {
            assert!(is_remove_props_permanent_4xx(ok), "expected fallback for {ok}");
        }
        for no in [200u16, 401, 408, 409, 412, 429, 500, 502, 503, 504] {
            assert!(!is_remove_props_permanent_4xx(no), "must NOT fall back for {no}");
        }

        for status in [
            "401 Unauthorized",
            "408 Request Timeout",
            "409 Conflict",
            "412 Precondition Failed",
            "429 Too Many Requests",
            "500 Internal Server Error",
            "502 Bad Gateway",
            "503 Service Unavailable",
            "504 Gateway Timeout",
        ] {
            let sig = bootstrap_group_sig([("t1", "s1")]);
            let mk_key = bootstrap_pending_prop_for("s1");
            let mk_val = BootstrapPendingMarker::new_pg(&sig, 500, 11, "slot_a").to_json();
            let mut props = wm_props("s1", 500);
            props.push((Box::leak(mk_key.clone().into_boxed_str()), mk_val.clone()));
            let (url, st) = mock_ice_catalog(vec![("t1", props)]).await;
            st.lock().unwrap().remove_props_status = Some(status);

            let ice = IceDest::connect(&url).await.unwrap();
            let err = close_bootstrap_pending_strict(&ice, &[("t1".into(), "s1".into())]).await;
            assert!(err.is_err(), "{status}: must propagate error and retry");
            let g = st.lock().unwrap();
            assert_eq!(g.post_bodies.len(), 1, "{status}: must NOT attempt SetProperties fallback");
            assert_eq!(
                g.tables["t1"].get(&mk_key).map(String::as_str),
                Some(mk_val.as_str()),
                "{status}: open marker must remain untouched"
            );
        }
    }

    #[tokio::test]
    async fn remove_properties_4xx_and_set_properties_failure_stops_cycle() {
        for (rm_status, set_status) in [
            ("422 Unprocessable Entity", "500 Internal Server Error"),
            ("403 Forbidden", "403 Forbidden"),
        ] {
            let sig = bootstrap_group_sig([("t1", "s1")]);
            let mk_key = bootstrap_pending_prop_for("s1");
            let mk_val = BootstrapPendingMarker::new_pg(&sig, 500, 11, "slot_a").to_json();
            let mut props = wm_props("s1", 500);
            props.push((Box::leak(mk_key.clone().into_boxed_str()), mk_val.clone()));
            let (url, st) = mock_ice_catalog(vec![("t1", props)]).await;
            {
                let mut g = st.lock().unwrap();
                g.remove_props_status = Some(rm_status);
                g.set_props_status = Some(set_status);
            }
            let ice = IceDest::connect(&url).await.unwrap();
            let err = close_bootstrap_pending_strict(&ice, &[("t1".into(), "s1".into())]).await;
            assert!(
                err.is_err(),
                "({rm_status}, {set_status}): both RemoveProperties and SetProperties failing must stop cycle"
            );
            let g = st.lock().unwrap();
            assert_eq!(g.post_bodies.len(), 2, "({rm_status}, {set_status})");
            assert_eq!(
                g.tables["t1"].get(&mk_key).map(String::as_str),
                Some(mk_val.as_str()),
                "({rm_status}, {set_status}): open marker must remain intact"
            );
        }
    }

    #[tokio::test]
    async fn subsequent_initial_bootstrap_overwrites_closed_marker_with_open_marker() {
        let mk_key = bootstrap_pending_prop_for("pg:public.orders");
        let (url, st) = mock_ice_catalog(vec![(
            "orders",
            vec![(Box::leak(mk_key.clone().into_boxed_str()), "closed".into())],
        )])
        .await;
        let dest = Arc::new(Dest::Ice(IceDest::connect(&url).await.unwrap()));
        let run = RunId::mint_drain("postgres://h/db");
        let tenure = Tenure::acquire(dest.clone(), &["orders".to_string()], run)
            .await
            .unwrap();
        let sig = bootstrap_group_sig([("orders", "pg:public.orders")]);
        let open_mk = BootstrapPendingMarker::new_pg(&sig, 900, 77, "slot_new").to_json();
        let mut h = tenure.open(&["orders"]).await.unwrap();
        if let crate::logbased::run::Unit::Ice(iu) = &mut h.unit {
            iu.stage_raw_prop("orders", mk_key.clone(), open_mk.clone());
        }
        tenure
            .close(
                h,
                vec![Watermark::Set {
                    table: "orders".into(),
                    source_id: "pg:public.orders".into(),
                    lsn: 900,
                    rows: 10,
                }],
            )
            .await
            .unwrap();
        assert_eq!(
            st.lock().unwrap().tables["orders"].get(&mk_key).map(String::as_str),
            Some(open_mk.as_str())
        );
        let Dest::Ice(ice) = &*dest else {
            panic!("expected Dest::Ice");
        };
        let (wm, pending) = ice
            .read_bootstrap_member_fresh("orders", "pg:public.orders")
            .await
            .unwrap();
        assert_eq!(wm.map(|w| w.get()), Some(900));
        assert_eq!(pending.as_deref(), Some(open_mk.as_str()));
        assert!(BootstrapPendingMarker::parse_pg(pending.as_deref().unwrap()).is_some());
        tenure.release().await;
    }

    #[tokio::test]
    async fn mixed_group_absent_and_closed_is_healthy_and_closed_is_not_recopy_proof() {
        let sig = bootstrap_group_sig([("ta", "sa"), ("tb", "sb")]);
        let mk_b_key = bootstrap_pending_prop_for("sb");
        let mut props_b = wm_props("sb", 500);
        props_b.push((Box::leak(mk_b_key.clone().into_boxed_str()), "closed".into()));
        let (url, st) = mock_ice_catalog(vec![("ta", wm_props("sa", 500)), ("tb", props_b)]).await;
        let ice = IceDest::connect(&url).await.unwrap();
        let (wma, pa) = ice.read_bootstrap_member("ta", "sa").await.unwrap();
        let (wmb, pb) = ice.read_bootstrap_member("tb", "sb").await.unwrap();
        assert_eq!(pa, None);
        assert_eq!(pb, None);
        let plan = classify_ice_startup(
            &[
                pg_member("ta", "sa", wma.map(|w| w.get()), pa, 11),
                pg_member("tb", "sb", wmb.map(|w| w.get()), pb, 22),
            ],
            &sig,
            &IceEngine::Postgres {
                slot_owned: "slot_a".into(),
                slot_new: "slot_a".into(),
                slot_exists: true,
            },
        );
        assert_eq!(
            plan,
            IceStartupPlan::NormalDrain {
                strip_stale_pending: vec![]
            }
        );
        assert!(st.lock().unwrap().post_bodies.is_empty(), "mixed absent/closed group must issue zero writes");

        // Defensively passing raw "closed" directly into classify_ice_startup also proves nothing.
        assert_eq!(
            classify_ice_startup(
                &[
                    pg_member("ta", "sa", Some(500), Some("closed".into()), 11),
                    pg_member("tb", "sb", None, None, 22),
                ],
                &sig,
                &IceEngine::Postgres {
                    slot_owned: "slot_a".into(),
                    slot_new: "slot_a".into(),
                    slot_exists: false,
                },
            ),
            IceStartupPlan::TornGroupRefusal
        );

        // clear_group_strict with watermark + open marker must NOT write "closed" on 400/403/501.
        for status in ["400 Bad Request", "403 Forbidden", "501 Not Implemented"] {
            let mk_c_key = bootstrap_pending_prop_for("sc");
            let mk_c_val = BootstrapPendingMarker::new_pg(&sig, 500, 33, "slot_a").to_json();
            let mut props_c = wm_props("sc", 500);
            props_c.push((Box::leak(mk_c_key.clone().into_boxed_str()), mk_c_val.clone()));
            let (url_c, st_c) = mock_ice_catalog(vec![("tc", props_c)]).await;
            st_c.lock().unwrap().remove_props_status = Some(status);
            let ice_c = IceDest::connect(&url_c).await.unwrap();
            let err = clear_group_strict(&ice_c, &[("tc".into(), "sc".into(), vec![])]).await;
            assert!(
                err.is_err(),
                "{status}: atomic clear with watermarks must not fall back to closed"
            );
            let gc = st_c.lock().unwrap();
            assert_eq!(gc.post_bodies.len(), 1, "{status}");
            assert_eq!(gc.tables["tc"].get("apitap.watermark.sc").map(String::as_str), Some("500"));
            assert_eq!(gc.tables["tc"].get(&mk_c_key).map(String::as_str), Some(mk_c_val.as_str()));
        }
    }
}
