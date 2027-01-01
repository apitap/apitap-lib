//! The MySQL side of `mode="log_based"`: a binlog replica session that
//! fills the SAME [`DrainOutcome`] the Postgres drain produces, so collapse,
//! the four destination appliers and the watermark machinery never learn
//! which database the window came from.
//!
//! Two connections by design: `MyWire` is TERMINAL once it issues
//! COM_BINLOG_DUMP (it can only stream events afterwards), so schema
//! resolution — mandatory because `binlog_row_metadata=MINIMAL` omits
//! column names — runs on an ordinary sqlx pool alongside it.
//!
//! The watermark packs MySQL's (file, position) into the u64 every state
//! row, stop-line comparison and `>=` check already speaks:
//! `file_index << 32 | log_pos`. Binlog file names end in a zero-padded
//! ordinal (`binlog.000007`), so the packing is monotonic exactly when the
//! stream is — and `log_pos` is a u32 by protocol, so nothing is lost.

use crate::error::{Error, Result};
use crate::logbased::changelog::Changes;
use crate::logbased::collapse::Collapser;
use crate::logbased::replay::WindowId;
use crate::logbased::window::{Bodies, DrainOutcome, Layout};
use crate::wire::mybinlog::{self as bl, BinlogState, TableSchema};
use crate::wire::mywire::{BinlogRead, MyWire};
use crate::wire::pgoutput::Tuple;
use std::collections::HashMap;
use std::sync::Arc;

/// Pack a binlog coordinate into the pipeline's u64 watermark.
pub(crate) fn pack_pos(file: &str, pos: u32) -> u64 {
    let idx: u64 = file
        .rsplit('.')
        .next()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    (idx << 32) | pos as u64
}

/// The file ordinal a packed watermark refers to.
pub(crate) fn unpack(mark: u64) -> (u64, u32) {
    (mark >> 32, (mark & 0xFFFF_FFFF) as u32)
}

/// Render a binlog file name for an ordinal, matching the server's own
/// zero-padded 6-digit convention (`binlog.000007`).
pub(crate) fn file_name(prefix: &str, idx: u64) -> String {
    format!("{prefix}.{idx:06}")
}

/// A binlog position as the v4 protocol carries it. A file passes 4 GiB when
/// one transaction outgrows max_binlog_size; `as u32` wrapped the position
/// and the next run resumed mid-event (P2).
fn pos_u32(file: &str, pos: u64) -> Result<u32> {
    u32::try_from(pos).map_err(|_| {
        Error::Transfer(format!(
            "binlog file {file} is past 4 GiB (position {pos}): the binlog v4 position \
             field cannot address it. Rotate the binlog (FLUSH BINARY LOGS), keep \
             transactions under max_binlog_size, and re-bootstrap the table."
        ))
    })
}

/// A rows event's 6-byte table id. The event split guarantees only the
/// header, so a body under 6 bytes indexed out of bounds (P2, T1).
fn rows_table_id(body: &[u8]) -> Result<u64> {
    let head = body.get(..6).ok_or_else(|| {
        Error::Transfer("mysql binlog: rows event shorter than its table id".into())
    })?;
    let mut b = [0u8; 8];
    b[..6].copy_from_slice(head);
    Ok(u64::from_le_bytes(b))
}

/// Current coordinates + the binlog file prefix, from the control pool.
pub(crate) async fn master_position(pool: &sqlx::MySqlPool) -> Result<(String, u32)> {
    // 8.4 renamed the statement; try the modern spelling first unless a prior
    // call in this process already saw MySQL 8.0 / MariaDB accept SHOW MASTER
    // STATUS, while always falling back to the alternate spelling on syntax
    // error so mixed servers in one process stay supported.
    static MASTER_POS_HINT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
    let order: [(&str, u8); 2] = if MASTER_POS_HINT.load(std::sync::atomic::Ordering::Relaxed) == 2 {
        [("SHOW MASTER STATUS", 2), ("SHOW BINARY LOG STATUS", 1)]
    } else {
        [("SHOW BINARY LOG STATUS", 1), ("SHOW MASTER STATUS", 2)]
    };
    for (sql, hint) in order {
        // Only the first two columns (File, Position) are ours. The rest of
        // the row differs per server — MySQL 5.6+ appends Executed_Gtid_Set,
        // MariaDB stops at Binlog_Ignore_DB — and binding all five turned a
        // MariaDB source into "column index out of bounds".
        match sqlx::query_as::<_, (String, u64)>(sql)
            .fetch_one(pool)
            .await
        {
            Ok(r) => {
                MASTER_POS_HINT.store(hint, std::sync::atomic::Ordering::Relaxed);
                let pos = pos_u32(&r.0, r.1)?;
                return Ok((r.0, pos));
            }
            Err(e) => {
                let msg = e.to_string();
                if !msg.contains("You have an error in your SQL syntax") {
                    return Err(Error::Transfer(format!("{sql}: {e}")));
                }
            }
        }
    }
    Err(Error::Transfer(
        "cannot read binlog coordinates (tried SHOW BINARY LOG STATUS and SHOW MASTER STATUS)"
            .into(),
    ))
}

/// Semi-sync and group-commit settings queried from `SHOW GLOBAL VARIABLES` and
/// `SHOW GLOBAL STATUS` without elevated server privileges for the B388
/// post-coordinate bootstrap visibility wait.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MysqlB388Settings {
    pub semi_sync_active: bool,
    pub semi_sync_timeout_ms: u64,
    pub sync_delay_us: u64,
}

const B388_DEFAULT_SEMI_SYNC_TIMEOUT_MS: u64 = 10_000;
const B388_MAX_SYNC_DELAY_US: u64 = 1_000_000;

fn parse_mysql_bool_on(val: &str) -> bool {
    let s = val.trim();
    s.eq_ignore_ascii_case("ON") || s == "1" || s.eq_ignore_ascii_case("TRUE")
}

fn lookup_kv_prefer<'a>(
    rows: &'a [(String, String)],
    primary: &str,
    fallback: &str,
) -> Option<&'a str> {
    if let Some((_, v)) = rows.iter().find(|(k, _)| k.eq_ignore_ascii_case(primary)) {
        return Some(v.as_str());
    }
    rows.iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(fallback))
        .map(|(_, v)| v.as_str())
}

/// Parse semi-sync and group-commit settings from `SHOW GLOBAL VARIABLES` and
/// `SHOW GLOBAL STATUS` `(Variable_name, Value)` rows. Prefers MySQL 8.0.26+
/// `source_*` names over legacy/MariaDB `master_*` names.
pub(crate) fn parse_b388_settings(
    vars: &[(String, String)],
    status: &[(String, String)],
) -> MysqlB388Settings {
    let enabled_on = lookup_kv_prefer(
        vars,
        "rpl_semi_sync_source_enabled",
        "rpl_semi_sync_master_enabled",
    )
    .is_some_and(parse_mysql_bool_on);
    let status_on = lookup_kv_prefer(
        status,
        "Rpl_semi_sync_source_status",
        "Rpl_semi_sync_master_status",
    )
    .is_some_and(parse_mysql_bool_on);
    let semi_sync_active = enabled_on && status_on;
    let semi_sync_timeout_ms = lookup_kv_prefer(
        vars,
        "rpl_semi_sync_source_timeout",
        "rpl_semi_sync_master_timeout",
    )
    .and_then(|v| v.trim().parse::<u64>().ok())
    .unwrap_or(B388_DEFAULT_SEMI_SYNC_TIMEOUT_MS);
    // MySQL `binlog_group_commit_sync_delay` is capped at 1s (0 on MariaDB,
    // where this variable does not exist; MariaDB `binlog_commit_wait_usec`
    // waits before binlog write and is intentionally excluded).
    let sync_delay_us = vars
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("binlog_group_commit_sync_delay"))
        .and_then(|(_, v)| v.trim().parse::<u64>().ok())
        .unwrap_or(0)
        .min(B388_MAX_SYNC_DELAY_US);
    MysqlB388Settings {
        semi_sync_active,
        semi_sync_timeout_ms,
        sync_delay_us,
    }
}

/// Parse `Rpl_semi_sync_*_wait_sessions` from `SHOW GLOBAL STATUS` rows,
/// preferring `source_wait_sessions` over `master_wait_sessions`.
pub(crate) fn parse_b388_wait_sessions(status: &[(String, String)]) -> u64 {
    lookup_kv_prefer(
        status,
        "Rpl_semi_sync_source_wait_sessions",
        "Rpl_semi_sync_master_wait_sessions",
    )
    .and_then(|v| v.trim().parse::<u64>().ok())
    .unwrap_or(0)
}

pub(crate) async fn query_global_kv_rows(
    pool: &sqlx::MySqlPool,
    sql: &'static str,
) -> Result<Vec<(String, String)>> {
    use sqlx::Row;
    let rows = sqlx::raw_sql(sql)
        .fetch_all(pool)
        .await
        .map_err(|e| Error::Transfer(format!("{sql}: {e}")))?;
    let mut out = Vec::with_capacity(rows.len());
    for (idx, r) in rows.into_iter().enumerate() {
        let name = r
            .try_get::<String, _>(0)
            .or_else(|_| {
                r.try_get::<Vec<u8>, _>(0)
                    .map(|b| String::from_utf8_lossy(&b).into_owned())
            })
            .map_err(|e| Error::Transfer(format!("{sql}: decode row {idx} name: {e}")))?;
        if name.trim().is_empty() {
            return Err(Error::Transfer(format!("{sql}: empty variable name at row {idx}")));
        }
        let val = r
            .try_get::<Option<String>, _>(1)
            .or_else(|_| {
                r.try_get::<Option<Vec<u8>>, _>(1)
                    .map(|opt| opt.map(|b| String::from_utf8_lossy(&b).into_owned()))
            })
            .map_err(|e| Error::Transfer(format!("{sql}: decode row {idx} value for '{name}': {e}")))?
            .unwrap_or_default();
        out.push((name, val));
    }
    Ok(out)
}

/// Query semi-sync and group-commit settings without requiring elevated server
/// privileges.
pub(crate) async fn query_b388_settings(pool: &sqlx::MySqlPool) -> Result<MysqlB388Settings> {
    let vars = query_global_kv_rows(
        pool,
        "SHOW GLOBAL VARIABLES WHERE Variable_name IN (\
            'rpl_semi_sync_source_enabled',\
            'rpl_semi_sync_master_enabled',\
            'rpl_semi_sync_source_timeout',\
            'rpl_semi_sync_master_timeout',\
            'binlog_group_commit_sync_delay'\
        )",
    )
    .await?;
    let status = query_global_kv_rows(
        pool,
        "SHOW GLOBAL STATUS WHERE Variable_name IN (\
            'Rpl_semi_sync_source_status',\
            'Rpl_semi_sync_master_status',\
            'Rpl_semi_sync_source_wait_sessions',\
            'Rpl_semi_sync_master_wait_sessions'\
        )",
    )
    .await?;
    Ok(parse_b388_settings(&vars, &status))
}

/// Poll `Rpl_semi_sync_*_wait_sessions` without requiring elevated server
/// privileges.
pub(crate) async fn query_b388_wait_sessions(pool: &sqlx::MySqlPool) -> Result<u64> {
    let status = query_global_kv_rows(
        pool,
        "SHOW GLOBAL STATUS WHERE Variable_name IN (\
            'Rpl_semi_sync_source_wait_sessions',\
            'Rpl_semi_sync_master_wait_sessions'\
        )",
    )
    .await?;
    Ok(parse_b388_wait_sessions(&status))
}

/// Is the binlog file our watermark points at still on the server?
///
/// MySQL and MariaDB purge binlogs on their own schedule
/// (`binlog_expire_logs_seconds`, `expire_logs_days`, `PURGE BINARY LOGS`), and
/// they do not care that a consumer still needs one. If a scheduled drain is
/// paused longer than that retention — a paused DAG, a long weekend, a broken
/// cron — the position we stored is simply gone. The server then answers
/// COM_BINLOG_DUMP with error 1236, whose text ("Could not find first log file
/// name in binary log index file") says nothing about what a user should do,
/// and the honest answer is that the change stream has a HOLE: the only correct
/// recovery is a fresh bootstrap, not a resume.
///
/// This is the mirror image of the Postgres risk. A Postgres slot keeps WAL
/// until it is consumed, so an abandoned consumer threatens the source's DISK.
/// MySQL keeps nothing, so an abandoned consumer threatens the DATA.
/// Report how much binlog retention this pipeline has left, every run.
///
/// The Postgres lane prints the WAL its slot is holding on every drain, so an
/// operator watching logs sees trouble coming. The MySQL lane printed nothing
/// at all until the position it needed was already purged — at which point the
/// only honest answer is a full re-bootstrap. The difference is not the
/// engine's, it is ours: MySQL will happily tell you what it still has.
///
/// The number that matters is not "how many bytes of binlog exist" — that grows
/// with write traffic and says nothing about safety. It is **how many files
/// stand between the one we must resume from and the one the server will purge
/// next**. At zero, the file we need IS the oldest the server has: one rotation
/// from a bootstrap.
///
/// Best-effort, and silent on failure. `SHOW BINARY LOGS` needs REPLICATION
/// CLIENT, and a source that withholds it must still be drainable — a
/// diagnostic that can fail a transfer is worse than no diagnostic.
pub(crate) async fn binlog_retention_report(pool: &sqlx::MySqlPool, our_file: &str) {
    use sqlx::Row;
    let Ok(rows) = sqlx::query("SHOW BINARY LOGS").fetch_all(pool).await else {
        return;
    };
    let names: Vec<String> = rows
        .iter()
        .filter_map(|r| r.try_get::<String, _>(0).ok())
        .collect();
    // Empty means "no privilege" rather than "no logs" — the same reading
    // `binlog_file_present` makes, and the same reason not to say anything.
    if names.is_empty() {
        return;
    }
    let Some(idx) = names.iter().position(|n| n == our_file) else {
        // Not listed: either already purged (the drain's own check refuses
        // that loudly a moment later and says what to do) or the server renamed
        // the series. Either way this gauge has nothing true to report.
        return;
    };
    let total: u64 = rows
        .iter()
        .filter_map(|r| r.try_get::<u64, _>(1).ok())
        .sum();
    crate::progress::gauge(
        "binlog.retention",
        &[
            ("resume_file", our_file.to_string()),
            ("files_retained", names.len().to_string()),
            // Files between us and the purge edge. 0 = we are the edge.
            ("files_before_ours", idx.to_string()),
            ("retained_bytes", total.to_string()),
            ("at_purge_edge", (idx == 0).to_string()),
        ],
    );
    if idx == 0 && names.len() > 1 {
        crate::progress::warn(&format!(
            "binlog retention: this pipeline resumes from {our_file}, which is \
             the OLDEST binlog the server still has ({} retained). The next \
             rotation plus purge takes the position out from under it, and the \
             recovery from that is a full re-bootstrap, not a retry. Either \
             drain more often or raise the server's retention \
             (binlog_expire_logs_seconds) above the longest gap between runs.",
            names.len(),
        ));
    }
}

/// Single-RTT combined check + retention gauge over one `SHOW BINARY LOGS` call:
/// returns `Ok(false)` when `require_present` is true and `our_file` is no
/// longer retained (purged), otherwise emits the `binlog.retention` gauge/warn
/// and returns `Ok(true)`.
pub(crate) async fn check_and_report_binlog(
    pool: &sqlx::MySqlPool,
    our_file: &str,
    require_present: bool,
) -> Result<bool> {
    use sqlx::Row;
    let rows = sqlx::query("SHOW BINARY LOGS")
        .fetch_all(pool)
        .await
        .map_err(|e| Error::Transfer(format!("SHOW BINARY LOGS: {e}")))?;
    if rows.is_empty() {
        return Ok(true);
    }
    let names: Vec<String> = rows
        .iter()
        .filter_map(|r| r.try_get::<String, _>(0).ok())
        .collect();
    if names.is_empty() {
        return Ok(true);
    }
    let Some(idx) = names.iter().position(|n| n == our_file) else {
        return Ok(!require_present);
    };
    let total: u64 = rows
        .iter()
        .filter_map(|r| r.try_get::<u64, _>(1).ok())
        .sum();
    crate::progress::gauge(
        "binlog.retention",
        &[
            ("resume_file", our_file.to_string()),
            ("files_retained", names.len().to_string()),
            ("files_before_ours", idx.to_string()),
            ("retained_bytes", total.to_string()),
            ("at_purge_edge", (idx == 0).to_string()),
        ],
    );
    if idx == 0 && names.len() > 1 {
        crate::progress::warn(&format!(
            "binlog retention: this pipeline resumes from {our_file}, which is \
             the OLDEST binlog the server still has ({} retained). The next \
             rotation plus purge takes the position out from under it, and the \
             recovery from that is a full re-bootstrap, not a retry. Either \
             drain more often or raise the server's retention \
             (binlog_expire_logs_seconds) above the longest gap between runs.",
            names.len(),
        ));
    }
    Ok(true)
}

#[allow(dead_code)]
pub(crate) async fn binlog_file_present(pool: &sqlx::MySqlPool, file: &str) -> Result<bool> {
    // SHOW BINARY LOGS lists Log_name plus File_size (and Encrypted on newer
    // servers), so bind by name and read the first column only.
    use sqlx::Row;
    let rows = sqlx::query("SHOW BINARY LOGS")
        .fetch_all(pool)
        .await
        .map_err(|e| Error::Transfer(format!("SHOW BINARY LOGS: {e}")))?;
    // An empty listing means the privilege is missing rather than that no logs
    // exist (log_bin=ON is already checked); do not turn that into a refusal.
    if rows.is_empty() {
        return Ok(true);
    }
    Ok(rows
        .iter()
        .filter_map(|r| r.try_get::<String, _>(0).ok())
        .any(|name| name == file))
}

/// A stable 64-bit fingerprint of the server this pool is connected to.
///
/// The watermark is a `(file, position)` pair, and those numbers mean nothing
/// outside the server that issued them. Point the same URL at a different
/// server — a promoted replica, a restored backup, a DNS record moved during
/// a failover — and `binlog.000042 @ 1500` is a perfectly valid coordinate on
/// the new one, pointing at completely different changes. The existing
/// "position is AHEAD of the server" guard catches the case where the new
/// server happens to be behind; this catches the rest, which is the more
/// dangerous half because it resumes quietly.
///
/// MySQL has `@@server_uuid`, which survives restarts and is unique per
/// server. MariaDB does not, so `@@server_id` is used there — weaker (an
/// operator can set two servers to the same id) but it is what the dialect
/// offers, and a distinct id still catches the common failover.
pub(crate) async fn server_identity(pool: &sqlx::MySqlPool) -> Result<u64> {
    let raw = match sqlx::query_as::<_, (String,)>("SELECT @@server_uuid")
        .fetch_one(pool)
        .await
    {
        Ok((v,)) => format!("uuid:{v}"),
        Err(_) => {
            // Read it as text: `@@server_id` is BIGINT UNSIGNED on MariaDB and
            // BIGINT on MySQL, and binding the wrong one is a decode error, not
            // a number. The value is only ever hashed, so its spelling is all
            // this needs.
            let (id,): (String,) = sqlx::query_as("SELECT CAST(@@server_id AS CHAR)")
                .fetch_one(pool)
                .await
                .map_err(|e| Error::Transfer(format!("probe server identity: {e}")))?;
            format!("id:{id}")
        }
    };
    Ok(fnv1a(raw.as_bytes()))
}

/// FNV-1a. Explicitly written out rather than reached for from `std`, because
/// this value is WRITTEN to a destination and compared on later runs: it has
/// to mean the same thing next month, on another machine, under another
/// compiler. `DefaultHasher` promises none of that.
fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= *b as u64;
        h = h.wrapping_mul(0x1000_0000_01b3);
    }
    // 0 is the "no marker stored" sentinel on the destination side, so the
    // one input that would collide with it is nudged.
    if h == 0 {
        1
    } else {
        h
    }
}

fn is_unknown_sysvar_errno_or_msg(errno: Option<u16>, msg: &str) -> bool {
    errno == Some(1193) || msg.contains("Unknown system variable")
}

fn is_unknown_sysvar_err(err: &sqlx::Error) -> bool {
    is_unknown_sysvar_errno_or_msg(mysql_error_number(err), &err.to_string())
}

/// Refuse non-empty `binlog_row_value_options` (e.g. `PARTIAL_JSON`), checking
/// BOTH `@@global` and `@@session` so a `SET GLOBAL ...` enabled mid-run after
/// a pool connection opened is still caught. Only MySQL `Unknown system variable`
/// (error 1193 / matching message) falls back / returns `Ok(())`; network and
/// permission errors propagate loudly.
pub(crate) async fn check_binlog_row_value_options(pool: &sqlx::MySqlPool) -> Result<()> {
    match sqlx::query_as::<_, (String, String)>(
        "SELECT CAST(IFNULL(@@global.binlog_row_value_options, '') AS CHAR), \
                CAST(IFNULL(@@session.binlog_row_value_options, '') AS CHAR)",
    )
    .fetch_one(pool)
    .await
    {
        Ok((global_v, session_v)) => {
            for v in [global_v.as_str(), session_v.as_str()] {
                if !v.is_empty() {
                    return Err(Error::InvalidInput(format!(
                        "log_based: binlog_row_value_options={v} ships JSON diffs — set it empty"
                    )));
                }
            }
            return Ok(());
        }
        Err(ref e) if is_unknown_sysvar_err(e) => {}
        Err(e) => {
            return Err(Error::Transfer(format!(
                "probe binlog_row_value_options: {e}"
            )));
        }
    }
    for stmt in [
        "SHOW GLOBAL VARIABLES LIKE 'binlog_row_value_options'",
        "SHOW VARIABLES LIKE 'binlog_row_value_options'",
    ] {
        match sqlx::query_as::<_, (String, String)>(stmt)
            .fetch_optional(pool)
            .await
        {
            Ok(Some((_, v))) if !v.is_empty() => {
                return Err(Error::InvalidInput(format!(
                    "log_based: binlog_row_value_options={v} ships JSON diffs — set it empty"
                )));
            }
            Ok(_) => {}
            Err(ref e) if is_unknown_sysvar_err(e) => {}
            Err(e) => {
                return Err(Error::Transfer(format!(
                    "probe binlog_row_value_options: {e}"
                )));
            }
        }
    }
    Ok(())
}

/// Refuse loudly the server settings that would silently corrupt a CDC
/// stream, instead of decoding garbage.
pub(crate) async fn precheck(pool: &sqlx::MySqlPool) -> Result<()> {
    // Single-RTT fast path for MySQL 8.0+ (avoids 6 sequential
    // `SHOW VARIABLES LIKE ...` scans of `performance_schema.session_variables`).
    // MariaDB or older MySQL lacking any variable falls through cleanly below.
    if let Ok((ver, lb, bf, bri, rvo, btc)) = sqlx::query_as::<
        _,
        (String, String, String, String, String, String),
    >(
        "SELECT CAST(VERSION() AS CHAR), \
                IF(@@log_bin, 'ON', 'OFF'), \
                CAST(@@binlog_format AS CHAR), \
                CAST(@@binlog_row_image AS CHAR), \
                COALESCE( \
                    NULLIF(CAST(IFNULL(@@global.binlog_row_value_options, '') AS CHAR), ''), \
                    CAST(IFNULL(@@session.binlog_row_value_options, '') AS CHAR) \
                ), \
                IF(@@binlog_transaction_compression, 'ON', 'OFF')",
    )
    .fetch_one(pool)
    .await
    {
        if !ver.to_ascii_lowercase().contains("mariadb") {
            let want = [
                ("log_bin", lb.as_str(), "ON", "binary logging is off — set log_bin=ON"),
                ("binlog_format", bf.as_str(), "ROW", "binlog_format must be ROW"),
                (
                    "binlog_row_image",
                    bri.as_str(),
                    "FULL",
                    "binlog_row_image must be FULL — MINIMAL and NOBLOB omit the primary key \
                     and unchanged columns from the after-image, which cannot be replicated \
                     faithfully. SET GLOBAL binlog_row_image = 'FULL' (and restart writers so \
                     their sessions pick it up)",
                ),
            ];
            for (var, val, expect, hint) in want {
                if !val.eq_ignore_ascii_case(expect) {
                    return Err(Error::InvalidInput(format!(
                        "log_based: {var}={val} — {hint}"
                    )));
                }
            }
            if !rvo.is_empty() {
                return Err(Error::InvalidInput(format!(
                    "log_based: binlog_row_value_options={rvo} ships JSON diffs — set it empty"
                )));
            }
            if btc.eq_ignore_ascii_case("ON") {
                return Err(Error::InvalidInput(
                    "log_based: binlog_transaction_compression=ON wraps events in \
                     compressed payloads — turn it off for this source"
                        .into(),
                ));
            }
            return Ok(());
        }
    }
    let (ver,): (String,) = sqlx::query_as("SELECT VERSION()")
        .fetch_one(pool)
        .await
        .map_err(|e| Error::Transfer(format!("probe version: {e}")))?;
    let is_mariadb = ver.to_lowercase().contains("mariadb");
    if is_mariadb {
        // MariaDB's dialect (v1 rows events, GTID-as-transaction-start,
        // ANNOTATE_ROWS frames) is decoded by the same reader — but its
        // event compression is a separate binlog encoding we do not speak,
        // and it is a MariaDB-only variable, so probe it here.
        if let Ok((_, v)) =
            sqlx::query_as::<_, (String, String)>("SHOW VARIABLES LIKE 'log_bin_compress'")
                .fetch_one(pool)
                .await
        {
            if v.eq_ignore_ascii_case("ON") {
                return Err(Error::InvalidInput(
                    "log_based: log_bin_compress=ON writes compressed binlog \
                     events — set it OFF for this source"
                        .into(),
                ));
            }
        }
    }
    let want = [
        ("log_bin", "ON", "binary logging is off — set log_bin=ON"),
        ("binlog_format", "ROW", "binlog_format must be ROW"),
        // MINIMAL/NOBLOB ship a PARTIAL after-image: the unchanged primary key
        // is omitted, so the row an UPDATE refers to cannot be identified from
        // the event alone, and unchanged columns arrive as holes rather than
        // values. Both modes silently produce wrong rows rather than an error,
        // which is exactly the failure a CDC tool must never have.
        (
            "binlog_row_image",
            "FULL",
            "binlog_row_image must be FULL — MINIMAL and NOBLOB omit the primary key \
             and unchanged columns from the after-image, which cannot be replicated \
             faithfully. SET GLOBAL binlog_row_image = 'FULL' (and restart writers so \
             their sessions pick it up)",
        ),
    ];
    for (var, expect, hint) in want {
        let (_, val): (String, String) = sqlx::query_as(&format!("SHOW VARIABLES LIKE '{var}'"))
            .fetch_one(pool)
            .await
            .map_err(|e| Error::Transfer(format!("probe {var}: {e}")))?;
        if !val.eq_ignore_ascii_case(expect) {
            return Err(Error::InvalidInput(format!(
                "log_based: {var}={val} — {hint}"
            )));
        }
    }
    // Row images must carry the key columns; MINIMAL only ships the PK for
    // before-images, which the collapse layer handles, but NOBLOB/PARTIAL
    // JSON diffs would arrive unreadable.
    check_binlog_row_value_options(pool).await?;
    if let Ok((_, v)) = sqlx::query_as::<_, (String, String)>(
        "SHOW VARIABLES LIKE 'binlog_transaction_compression'",
    )
    .fetch_one(pool)
    .await
    {
        if v.eq_ignore_ascii_case("ON") {
            return Err(Error::InvalidInput(
                "log_based: binlog_transaction_compression=ON wraps events in \
                 compressed payloads — turn it off for this source"
                    .into(),
            ));
        }
    }
    Ok(())
}

/// Column names, PK membership and signedness for one table — the facts
/// `binlog_row_metadata=MINIMAL` leaves out.
/// A tracked table missing from the source catalog. Usually it was dropped
/// (or renamed) after changes the binlog still holds — "db.t not found"
/// stopped every rerun with no word on recovery (P2) — or the name is wrong.
fn dropped_mid_backlog(db: &str, table: &str) -> Error {
    Error::InvalidInput(format!(
        "log_based: {db}.{table} is not in the source catalog. If this pipeline \
         tracked it and it was dropped or renamed since, the binlog still holds \
         changes written to it, and their columns can only be matched by position \
         against a table that exists — re-running stops here again. Recovery: drop \
         {db}.{table} from tables= (or track its new name) and clear its apitap \
         state on the destination. Otherwise check the table name."
    ))
}

pub(crate) async fn fetch_schema(
    pool: &sqlx::MySqlPool,
    db: &str,
    table: &str,
) -> Result<TableSchema> {
    let rows: Vec<(
        String,
        String,
        String,
        String,
        Option<String>,
        String,
        Option<i64>,
        Option<i64>,
    )> = sqlx::query_as(
        "SELECT CAST(COLUMN_NAME AS CHAR), CAST(COLUMN_KEY AS CHAR), \
         CAST(COLUMN_TYPE AS CHAR), CAST(DATA_TYPE AS CHAR), \
         CAST(CHARACTER_SET_NAME AS CHAR), CAST(IS_NULLABLE AS CHAR), \
         CAST(NUMERIC_PRECISION AS SIGNED), CAST(NUMERIC_SCALE AS SIGNED) \
         FROM information_schema.columns \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
    )
    .bind(db)
    .bind(table)
    .fetch_all(pool)
    .await
    .map_err(|e| Error::Transfer(format!("schema of {db}.{table}: {e}")))?;
    if rows.is_empty() {
        return Err(dropped_mid_backlog(db, table));
    }
    // Tier 1 charsets (`utf8`, `utf8mb3`, `utf8mb4`, `ascii`, `latin1`) are
    // decoded strictly in `wire/mybinlog_charset.rs`. Any other charset on a
    // string/enum/set column is refused loudly naming both column and charset.
    let bad_charset = unsupported_charset_columns(
        rows.iter()
            .map(|r| (r.0.as_str(), r.3.as_str(), r.4.as_deref())),
    );
    if !bad_charset.is_empty() {
        return Err(Error::InvalidInput(format!(
            "log_based: {db}.{table} has string column(s) in an unsupported charset: {}. \
             Supported charsets for MySQL CDC are utf8, utf8mb3, utf8mb4, ascii, and latin1. \
             Convert the column(s) at the source (ALTER TABLE … MODIFY <col> … CHARACTER SET utf8mb4), \
             expose them through a view that casts them, or use mode='replace'/'append' for this table.",
            bad_charset
                .iter()
                .map(|(n, cs)| format!("{n} ({cs})"))
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    // Re-check `binlog_row_value_options` (global + session) whenever a table
    // has a MySQL binary `json` column (MariaDB aliases JSON to `longtext`),
    // catching `SET GLOBAL binlog_row_value_options='PARTIAL_JSON'` enabled
    // mid-run before `ALTER TABLE ADD COLUMN j JSON` or on window-cut refresh.
    if rows.iter().any(|r| r.3.eq_ignore_ascii_case("json")) {
        check_binlog_row_value_options(pool).await?;
    }
    // COLUMN_KEY='PRI' marks primary-key members.
    Ok(TableSchema {
        names: rows.iter().map(|r| r.0.clone()).collect(),
        kinds: rows
            .iter()
            .map(|r| crate::wire::mybinlog::catalog_kind(&r.3))
            .collect(),
        binaries: rows
            .iter()
            .map(|r| r.3.eq_ignore_ascii_case("binary"))
            .collect(),
        key: rows.iter().map(|r| r.1 == "PRI").collect(),
        unsigned: rows
            .iter()
            .map(|r| r.2.to_lowercase().contains("unsigned"))
            .collect(),
        // COLUMN_TYPE already carried these; the old code read the column and
        // threw the labels away, which is why a CDC update wrote "3" where the
        // bulk load had written 'shipped'.
        labels: rows.iter().map(|r| enum_set_labels(&r.2)).collect(),
        charsets: rows
            .iter()
            .map(|r| catalog_col_charset(&r.3, r.4.as_deref()))
            .collect(),
        cols: rows
            .iter()
            .map(|r| crate::plan::ColumnPlan {
                name: r.0.clone(),
                nullable: r.5 == "YES",
                int_pk: r.1 == "PRI",
                native_ddl: Some(r.2.clone()),
                udt: r.3.to_ascii_lowercase(),
                precision: r.6.map(|v| v as i32),
                scale: r.7.map(|v| v as i32),
                base: None,
            })
            .collect(),
    })
}

/// Pull the member list out of a catalog COLUMN_TYPE like
/// `enum('new','paid','shipped')` or `set('read','write')`. MySQL escapes an
/// embedded quote by doubling it, and the labels may contain commas, so this
/// walks the string rather than splitting on punctuation. It also writes a
/// label's `\` as `\\`, LF as `\n`, CR as `\r`, NUL as `\0` and 0x1A as `\Z`
/// (probed on MySQL 8.0 and MariaDB 10.6; a tab stays raw): kept as written,
/// a CDC row carried `a\\b` where the bulk load wrote `a\b` (P2).
fn enum_set_labels(column_type: &str) -> Option<std::sync::Arc<Vec<String>>> {
    let lower = column_type.trim_start().to_ascii_lowercase();
    if !(lower.starts_with("enum(") || lower.starts_with("set(")) {
        return None;
    }
    let body = column_type
        .find('(')
        .and_then(|i| column_type.rfind(')').map(|j| &column_type[i + 1..j]))?;
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quote = false;
    let mut chars = body.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' if in_quote && chars.peek() == Some(&'\'') => {
                chars.next();
                cur.push('\'');
            }
            '\'' => {
                if in_quote {
                    out.push(std::mem::take(&mut cur));
                }
                in_quote = !in_quote;
            }
            '\\' if in_quote => match chars.next() {
                Some('0') => cur.push('\0'),
                Some('n') => cur.push('\n'),
                Some('r') => cur.push('\r'),
                Some('Z') => cur.push('\x1a'),
                Some(c) => cur.push(c),
                None => cur.push('\\'),
            },
            c if in_quote => cur.push(c),
            _ => {}
        }
    }
    Some(std::sync::Arc::new(out))
}

/// Per-session decode state that outlives one window (TABLE_MAP ids and
/// resolved schemas are announced per event group, but caching them across
/// windows keeps the second window from re-fetching information_schema).
#[derive(Clone)]
pub(crate) struct CachedTableMap {
    raw: Vec<u8>,
    tracked: Option<TrackedTableMap>,
}

#[derive(Clone)]
pub(crate) struct TrackedTableMap {
    qname: Arc<str>,
    slot: u32,
    layout: Arc<Layout>,
    pk_mask: Arc<Vec<bool>>,
    raw_plan: Option<Arc<bl::BinlogRawPlan>>,
}

/// Reserved `source_id` prefix for per-table MySQL column-list metadata stored
/// alongside the binlog watermark in `_apitap_state` (and Iceberg table properties).
/// Starting with `server-identity:` keeps older agent releases from reading it as
/// a primary binlog watermark on rollback.
pub(crate) const MYSQL_COLS_PREFIX: &str = "server-identity:mysql-cols:";

pub(crate) fn mysql_cols_source_id(source_id: &str) -> String {
    format!("{MYSQL_COLS_PREFIX}{source_id}")
}

/// Maximum character count for inline `cols` JSON before compacting to a
/// SHA-256 fingerprint (`{"cols":[],"n":N,"h":"<64 hex>",...}`, <= 127 chars),
/// ensuring column-order metadata always fits inside legacy `VARCHAR(255)`
/// `_apitap_state.watermark` columns across all five destinations without `ALTER`.
pub(crate) const MYSQL_COLS_JSON_INLINE_LIMIT: usize = 255;

fn mysql_cols_digest(cols: &[String]) -> String {
    use sha2::Digest as _;
    let json = serde_json::to_string(cols).unwrap_or_else(|_| "[]".into());
    hex::encode(sha2::Sha256::digest(json.as_bytes()))
}

/// Persisted ordered source column list (or SHA-256 fingerprint for wide
/// tables) and DDL state for one MySQL CDC table.
///
/// All column-order comparisons go through the methods on `MyColState` so
/// callers never read `cols` directly.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct MyColState {
    #[serde(default)]
    cols: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    n: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    h: Option<String>,
    #[serde(default)]
    pub ddl_pending: bool,
    #[serde(default)]
    pub refused: bool,
    /// When refusal was caused by a column rename on non-changelog CDC, persist
    /// `(old_name, new_name)` so subsequent latched attempts repeat the exact
    /// rename message naming both columns (preventing accidental Resync before
    /// adding a PII rule for `new_name`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub renamed: Option<(String, String)>,
    /// Compact per-column charset signature (`-`/`u`/`a`/`l` for `<= 64` cols,
    /// or `"h:<16 hex>"` SHA-256 prefix for wider tables) so servers that omit
    /// `TABLE_MAP` TLV 2/3 (MySQL 5.7, MariaDB) fail closed when a column's
    /// charset changes mid-stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cs: Option<String>,
}

fn encode_charsets_sig(charsets: &[bl::ColCharset]) -> String {
    use sha2::Digest as _;
    let raw: String = charsets.iter().map(|c| c.sig_code()).collect();
    if raw.len() <= 64 {
        raw
    } else {
        let digest = hex::encode(sha2::Sha256::digest(raw.as_bytes()));
        if raw.contains('l') {
            format!("hl:{}", &digest[..16])
        } else {
            format!("h:{}", &digest[..16])
        }
    }
}

impl MyColState {
    pub(crate) fn from_cols(cols: &[String], ddl_pending: bool, refused: bool) -> Self {
        Self::from_cols_with_mode(cols, ddl_pending, refused, false)
    }

    pub(crate) fn from_cols_with_mode(
        cols: &[String],
        ddl_pending: bool,
        refused: bool,
        force_digest: bool,
    ) -> Self {
        Self::from_cols_full(cols, None, ddl_pending, refused, force_digest)
    }

    pub(crate) fn from_cols_and_charsets(
        cols: &[String],
        charsets: &[bl::ColCharset],
        ddl_pending: bool,
        refused: bool,
    ) -> Self {
        let cs = (!charsets.is_empty()).then(|| encode_charsets_sig(charsets));
        Self::from_cols_full(cols, cs, ddl_pending, refused, false)
    }

    fn from_cols_full(
        cols: &[String],
        cs: Option<String>,
        ddl_pending: bool,
        refused: bool,
        force_digest: bool,
    ) -> Self {
        if cols.is_empty() {
            return Self {
                cols: Vec::new(),
                n: None,
                h: None,
                ddl_pending,
                refused,
                renamed: None,
                cs,
            };
        }
        if !force_digest {
            let inline = Self {
                cols: cols.to_vec(),
                n: None,
                h: None,
                ddl_pending,
                refused,
                renamed: None,
                cs: cs.clone(),
            };
            if inline.to_json().chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT {
                return inline;
            }
        }
        Self {
            cols: Vec::new(),
            n: Some(cols.len()),
            h: Some(mysql_cols_digest(cols)),
            ddl_pending,
            refused,
            renamed: None,
            cs,
        }
    }

    pub(crate) fn with_charsets(&self, charsets: &[bl::ColCharset]) -> Self {
        if charsets.is_empty() {
            return self.clone();
        }
        let cs = Some(encode_charsets_sig(charsets));
        let mut out = if !self.cols.is_empty() {
            Self::from_cols_full(&self.cols, cs, self.ddl_pending, self.refused, false)
        } else {
            let mut c = self.clone();
            c.cs = cs;
            c
        };
        out.renamed = self.renamed.clone();
        out
    }

    pub(crate) fn with_cs_sig(&self, cs: Option<String>) -> Self {
        let mut out = if !self.cols.is_empty() {
            Self::from_cols_full(&self.cols, cs, self.ddl_pending, self.refused, false)
        } else {
            let mut c = self.clone();
            c.cs = cs;
            c
        };
        out.renamed = self.renamed.clone();
        out
    }

    /// Returns `true` when the persisted charset signature records at least
    /// one `Latin1` column. Absent (`None`, upgraded from `<= 0.75.21`, which
    /// refused `latin1`) is guaranteed non-`Latin1`.
    pub(crate) fn has_latin1(&self) -> bool {
        match self.cs.as_deref() {
            None => false,
            Some(s) if s.starts_with("hl:") => true,
            Some(s) if s.starts_with("h:") => false,
            Some(s) => s.contains('l'),
        }
    }

    pub(crate) fn charsets_compatible_prefix(&self, live_charsets: &[bl::ColCharset]) -> bool {
        let n = self.col_count();
        if n == 0 || live_charsets.len() < n {
            return self.cs.is_none();
        }
        let live_prefix = &live_charsets[..n];
        let Some(ref saved) = self.cs else {
            // Upgraded from `<= 0.75.21` (no `latin1` allowed): safe unless
            // an existing column became `latin1`.
            return !live_prefix.contains(&bl::ColCharset::Latin1);
        };
        if saved.starts_with("h:") || saved.starts_with("hl:") {
            return encode_charsets_sig(live_prefix) == *saved;
        }
        // Normalize legacy inline `'u'`/`'a'` codes written by Commit 4 to `'-'`
        // so `utf8`/`ascii`/`raw` transitions remain compatible like `0.75.21`.
        let saved_norm: String = saved
            .chars()
            .map(|c| if c == 'l' { 'l' } else { '-' })
            .collect();
        encode_charsets_sig(live_prefix) == saved_norm
    }

    pub(crate) fn refused_only() -> Self {
        Self {
            cols: Vec::new(),
            n: None,
            h: None,
            ddl_pending: false,
            refused: true,
            renamed: None,
            cs: None,
        }
    }

    pub(crate) fn with_ddl_pending(&self, ddl_pending: bool) -> Self {
        let mut out = if !self.cols.is_empty() {
            Self::from_cols_full(
                &self.cols,
                self.cs.clone(),
                ddl_pending,
                self.refused,
                false,
            )
        } else {
            Self {
                cols: Vec::new(),
                n: self.n,
                h: self.h.clone(),
                ddl_pending,
                refused: self.refused,
                renamed: None,
                cs: self.cs.clone(),
            }
        };
        out.renamed = self.renamed.clone();
        out
    }

    pub(crate) fn with_refused(&self) -> Self {
        self.with_refused_rename(None)
    }

    pub(crate) fn with_refused_rename(&self, renamed: Option<(String, String)>) -> Self {
        let mut out = if !self.cols.is_empty() {
            Self::from_cols_full(&self.cols, self.cs.clone(), self.ddl_pending, true, false)
        } else {
            Self {
                cols: Vec::new(),
                n: self.n,
                h: self.h.clone(),
                ddl_pending: self.ddl_pending,
                refused: true,
                renamed: None,
                cs: self.cs.clone(),
            }
        };
        out.renamed = renamed.or_else(|| self.renamed.clone());
        out
    }

    pub(crate) fn validate(&self) -> std::result::Result<(), String> {
        if self.n.is_some() != self.h.is_some() {
            return Err("incomplete mysql-cols digest: both n and h are required".into());
        }
        if !self.cols.is_empty() && self.n.is_some() {
            return Err("ambiguous mysql-cols state: both cols and digest present".into());
        }
        if let Some(ref h) = self.h {
            if h.len() != 64 || !h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
                return Err("invalid mysql-cols sha256 digest".into());
            }
        }
        if let Some(ref cs) = self.cs {
            let valid_hash = cs
                .strip_prefix("hl:")
                .or_else(|| cs.strip_prefix("h:"))
                .is_some_and(|h| {
                    h.len() == 16 && h.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                });
            let valid_inline = !cs.is_empty() && cs.chars().all(|c| matches!(c, '-' | 'u' | 'a' | 'l'));
            if !valid_hash && !valid_inline {
                return Err("invalid mysql-cols charset signature".into());
            }
        }
        if self.n == Some(0) {
            return Err("invalid mysql-cols digest with zero columns".into());
        }
        if self.cols.is_empty() && self.n.is_none() && !self.refused && !self.ddl_pending {
            return Err("corrupt mysql-cols state: empty column list without digest".into());
        }
        Ok(())
    }

    pub(crate) fn parse_json(raw: &str) -> std::result::Result<Self, String> {
        let st: Self = serde_json::from_str(raw).map_err(|e| e.to_string())?;
        st.validate()?;
        Ok(st)
    }

    pub(crate) fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| {
            format!(
                r#"{{"cols":[],"ddl_pending":{},"refused":{}}}"#,
                self.ddl_pending, self.refused
            )
        })
    }

    pub(crate) fn col_count(&self) -> usize {
        self.n.unwrap_or(self.cols.len())
    }

    pub(crate) fn is_prefix_of(&self, catalog: &[String]) -> bool {
        if let (Some(n), Some(h)) = (self.n, self.h.as_deref()) {
            n > 0 && catalog.len() >= n && mysql_cols_digest(&catalog[..n]) == h
        } else if !self.cols.is_empty() {
            catalog.starts_with(&self.cols)
        } else {
            false
        }
    }

    pub(crate) fn matches_exact(&self, catalog: &[String]) -> bool {
        if let (Some(n), Some(h)) = (self.n, self.h.as_deref()) {
            n > 0 && catalog.len() == n && mysql_cols_digest(catalog) == h
        } else if !self.cols.is_empty() {
            self.cols == catalog
        } else {
            false
        }
    }

    pub(crate) fn format_tracked_summary(&self) -> String {
        if !self.cols.is_empty() {
            format_col_preview(&self.cols)
        } else if let Some(n) = self.n {
            format!("{n} columns")
        } else {
            "0 columns".into()
        }
    }

    pub(crate) fn initial_live_cols(&self, live_catalog: &[String]) -> LiveColState {
        if self.ddl_pending {
            LiveColState::Uncertain("prior unverified DDL is still pending".into())
        } else if !self.cols.is_empty() {
            LiveColState::Exact(self.cols.clone())
        } else if self.n.is_some() && self.h.is_some() {
            if self.is_prefix_of(live_catalog) {
                LiveColState::Exact(live_catalog[..self.col_count()].to_vec())
            } else {
                LiveColState::Uncertain(
                    "wide-table digest no longer matches live catalog prefix".into(),
                )
            }
        } else {
            LiveColState::LegacyFallback
        }
    }
}

/// Canonical JSON representation for a freshly captured MySQL ordered source
/// column list (`ddl_pending: false, refused: false`).
pub fn mysql_cols_state_json(cols: &[String]) -> String {
    MyColState::from_cols(cols, false, false).to_json()
}

fn format_col_preview(cols: &[String]) -> String {
    const MAX_SHOWN: usize = 10;
    if cols.len() <= MAX_SHOWN {
        format!("[{}]", cols.join(", "))
    } else {
        let shown = cols[..MAX_SHOWN].join(", ");
        format!("[{shown}, and {} more]", cols.len() - MAX_SHOWN)
    }
}

fn mysql_recovery_text(changelog: bool) -> &'static str {
    if changelog {
        "Recovery: run Resync all (which permanently deletes the change history \
         already stored in ClickHouse) to re-bootstrap from its current schema."
    } else {
        "Recovery: run Resync for this table (or Resync all, or clear this table's \
         apitap state) to re-bootstrap from its current schema."
    }
}

/// Error message when a MySQL CDC or changelog table hits a refused column rename.
/// Preserves the exact substrings matched by the console `errorDoctor.js`:
/// ``log_based: {q} renamed column `{old_n}` to `{new_n}` in the binlog``
/// and `changing columns again will not recover it`.
pub(crate) fn mysql_renamed_error(q: &str, old_n: &str, new_n: &str, changelog: bool) -> String {
    let recovery = mysql_recovery_text(changelog);
    if changelog {
        format!(
            "log_based: {q} renamed column `{old_n}` to `{new_n}` in the binlog — \
             `{old_n}` still exists in the source catalog, so applying rows across this \
             change could mix column values or hide a PII rename, and changing columns \
             again will not recover it. {recovery}"
        )
    } else {
        format!(
            "log_based: {q} renamed column `{old_n}` to `{new_n}` in the binlog — existing \
             destination rows keep values under `{old_n}` and would be NULL under `{new_n}`, \
             so changing columns again will not recover it. {recovery}"
        )
    }
}

/// Error message when a table is already latched as refused after an unsafe
/// schema change.
pub(crate) fn mysql_refused_error(q: &str, catalog_len: usize, changelog: bool) -> String {
    let recovery = mysql_recovery_text(changelog);
    format!(
        "log_based: {q} has {catalog_len} columns in the source catalog but the binlog \
         events in this window cannot be applied because this table was previously refused \
         after a schema change while rows were being written — changing columns again will \
         not recover it. {recovery}"
    )
}

pub(crate) fn mysql_refused_error_for_state(
    q: &str,
    catalog_len: usize,
    st: &MyColState,
    changelog: bool,
) -> String {
    if let Some((ref old_n, ref new_n)) = st.renamed {
        mysql_renamed_error(q, old_n, new_n, changelog)
    } else {
        mysql_refused_error(q, catalog_len, changelog)
    }
}

/// Find a column name in `cols`, preferring an exact case-sensitive match
/// before falling back to an ASCII case-insensitive match (so a destination
/// holding both `email` and `EMAIL` from an earlier version matches `EMAIL`
/// verbatim instead of falsely matching `email`).
fn find_prior_col<'a>(cols: &'a [String], target: &str) -> Option<&'a str> {
    cols.iter()
        .find(|c| c.as_str() == target)
        .or_else(|| cols.iter().find(|c| c.eq_ignore_ascii_case(target)))
        .map(String::as_str)
}

/// Collect `(old_name, new_name)` rename pairs from `ops`.
/// When `cdc_case_sensitive` is true (non-changelog CDC into ClickHouse or Postgres),
/// case-only changes — including `MODIFY COLUMN EMAIL` when the prior column was `email`
/// (B237) — are reported as renames because MySQL/MariaDB updates the catalog casing and
/// case-sensitive destinations would create a second empty column.
///
/// `exact_before` is the authoritative tracked source column list (`LiveColState::Exact`).
/// `dest_fallback` (`dest_user_cols`, when `exact_before` is unavailable) is used ONLY
/// to look up prior column casing — never to treat an `IF EXISTS` clause as a no-op,
/// because a column absent from the destination may still exist at the source.
fn collect_mysql_renamed_pairs<'a>(
    ops: &'a [crate::logbased::myalter::ColOp],
    exact_before: Option<&'a [String]>,
    dest_fallback: Option<&'a [String]>,
    cdc_case_sensitive: bool,
) -> Vec<(&'a str, &'a str)> {
    let casing_source = exact_before.or(dest_fallback);
    ops.iter()
        .filter_map(|op| match op {
            crate::logbased::myalter::ColOp::Rename {
                old_name,
                new_name,
                if_exists,
            }
            | crate::logbased::myalter::ColOp::Change {
                old_name,
                new_name,
                if_exists,
                ..
            } => {
                if *if_exists
                    && exact_before.is_some_and(|cols| find_prior_col(cols, old_name).is_none())
                {
                    return None;
                }
                let prior_match = casing_source.and_then(|cols| find_prior_col(cols, old_name));
                let eff_old = prior_match.unwrap_or(old_name.as_str());
                let is_rename = if cdc_case_sensitive {
                    eff_old != new_name.as_str()
                } else {
                    !eff_old.eq_ignore_ascii_case(new_name)
                };
                if is_rename {
                    Some((eff_old, new_name.as_str()))
                } else {
                    None
                }
            }
            crate::logbased::myalter::ColOp::Modify {
                name, if_exists, ..
            } if cdc_case_sensitive => {
                if *if_exists
                    && exact_before.is_some_and(|cols| find_prior_col(cols, name).is_none())
                {
                    return None;
                }
                let prior_match = casing_source.and_then(|cols| find_prior_col(cols, name));
                prior_match
                    .filter(|eff_old| *eff_old != name.as_str())
                    .map(|eff_old| (eff_old, name.as_str()))
            }
            _ => None,
        })
        .collect()
}

/// Extract column names dropped by `ops` that actually existed before the ALTER
/// (skipping no-op MariaDB `DROP COLUMN IF EXISTS` when `exact_before` proves the
/// column was absent), and check whether any dropped column still exists in the
/// live source catalog (`DROP` followed by re-adding the same name).
fn check_mysql_dropped_readd(
    q: &str,
    ops: &[crate::logbased::myalter::ColOp],
    exact_before: Option<&[String]>,
    live_catalog_cols: &[String],
    changelog: bool,
) -> std::result::Result<(), String> {
    let dropped_names = collect_mysql_dropped_names(ops, exact_before);
    for dname in dropped_names {
        if live_catalog_cols
            .iter()
            .any(|c| c.eq_ignore_ascii_case(dname))
        {
            let recovery = mysql_recovery_text(changelog);
            return Err(format!(
                "log_based: {q} has {} columns in the source catalog but the binlog \
                 events in this window include DROP COLUMN {dname} followed by re-adding \
                 that column — applying rows across a drop-and-readd would corrupt the \
                 table, so changing columns again will not recover it. {recovery}",
                live_catalog_cols.len()
            ));
        }
    }
    Ok(())
}

fn collect_mysql_dropped_names<'a>(
    ops: &'a [crate::logbased::myalter::ColOp],
    exact_before: Option<&[String]>,
) -> Vec<&'a str> {
    ops.iter()
        .filter_map(|op| match op {
            crate::logbased::myalter::ColOp::Drop { name, if_exists } => {
                if *if_exists
                    && exact_before.is_some_and(|cols| {
                        !cols.iter().any(|c| c.eq_ignore_ascii_case(name))
                    })
                {
                    None
                } else {
                    Some(name.as_str())
                }
            }
            _ => None,
        })
        .collect()
}

/// Validate a MySQL `TABLE_MAP` column count against the live source catalog and
/// our persisted ordered column state (`MyColState`), refusing before a single
/// row is decoded whenever positional matching could shift columns or leak PII.
pub(crate) fn check_mysql_table_map_cols(
    q: &str,
    map_ncols: usize,
    sc_names: &[String],
    stored: Option<&MyColState>,
    dest_user_cols: Option<&[String]>,
    ddl_seen_in_stream: bool,
) -> std::result::Result<(), String> {
    check_mysql_table_map_cols_with_mode(
        q,
        map_ncols,
        sc_names,
        stored,
        dest_user_cols,
        ddl_seen_in_stream,
        false,
    )
}

pub(crate) fn check_mysql_table_map_cols_with_mode(
    q: &str,
    map_ncols: usize,
    sc_names: &[String],
    stored: Option<&MyColState>,
    dest_user_cols: Option<&[String]>,
    ddl_seen_in_stream: bool,
    changelog: bool,
) -> std::result::Result<(), String> {
    let recovery = mysql_recovery_text(changelog);
    if let Some(st) = stored.filter(|st| st.refused) {
        return Err(mysql_refused_error_for_state(
            q,
            sc_names.len(),
            st,
            changelog,
        ));
    }
    if map_ncols > sc_names.len() {
        return Err(format!(
            "log_based: {q} has {} columns in the source catalog \
             but the binlog events in this window describe {} — \
             the table's definition changed while rows were being written, \
             so changing columns again will not recover it. {recovery}",
            sc_names.len(),
            map_ncols
        ));
    }
    if map_ncols < sc_names.len() {
        if let Some(st) = stored {
            if st.ddl_pending {
                return Err(format!(
                    "log_based: {q} has {} columns in the source catalog \
                     but the binlog events in this window describe {} while a \
                     prior DDL on this table is still pending — matching by \
                     position across concurrent column changes is unsafe, and \
                     changing columns again will not recover it. {recovery}",
                    sc_names.len(),
                    map_ncols
                ));
            }
            if !st.is_prefix_of(sc_names) || map_ncols < st.col_count() {
                return Err(format!(
                    "log_based: {q} has {} columns in the source catalog \
                     but the binlog events in this window describe {} — a column \
                     was added or moved before the end of the table while rows \
                     were being written, so changing columns again will not \
                     recover it. {recovery} (previously tracked columns: {})",
                    sc_names.len(),
                    map_ncols,
                    st.format_tracked_summary()
                ));
            }
        } else {
            // First run after upgrading a table bootstrapped by an older version
            // without a stored column list: compare the destination's surviving
            // user columns (filtered to columns still present in the source
            // catalog) as a set against the source catalog's first `map_ncols`
            // columns. Fail closed if destination columns cannot be read.
            let Some(dcols) = dest_user_cols else {
                return Err(format!(
                    "log_based: {q} has {} columns in the source catalog \
                     but the binlog events in this window describe {} and no \
                     saved source column order or destination column list is \
                     available to verify that new columns were added at the end — \
                     changing columns again will not recover it. {recovery}",
                    sc_names.len(),
                    map_ncols
                ));
            };
            let filtered: Vec<&str> = dcols
                .iter()
                .map(String::as_str)
                .filter(|c| sc_names.iter().any(|s| s == c))
                .collect();
            let prefix_ok = filtered.len() >= map_ncols && {
                let dset: std::collections::HashSet<&str> =
                    filtered[..map_ncols].iter().copied().collect();
                let sset: std::collections::HashSet<&str> =
                    sc_names[..map_ncols].iter().map(String::as_str).collect();
                dset == sset
            };
            if !prefix_ok {
                return Err(format!(
                    "log_based: {q} has {} columns in the source catalog \
                     but the binlog events in this window describe {} and the \
                     leading catalog columns do not match the destination table's \
                     columns — a column was added or moved before the end of the \
                     table while rows were being written, so changing columns \
                     again will not recover it. {recovery}",
                    sc_names.len(),
                    map_ncols
                ));
            }
        }
    } else if let Some(st) = stored {
        // map_ncols == sc_names.len(): if the catalog order differs from our
        // stored column list and is NOT a pure end-append, accept ONLY after
        // the table's DDL has actually passed in the stream (or ddl_pending was
        // persisted across a window boundary).
        if !st.matches_exact(sc_names)
            && !st.is_prefix_of(sc_names)
            && !st.ddl_pending
            && !ddl_seen_in_stream
        {
            return Err(format!(
                "log_based: {q} has {} columns in the source catalog \
                 but the binlog events in this window were written before a \
                 column-order change — matching pre-DDL rows against the \
                 reordered catalog would shift values into the wrong columns, \
                 so changing columns again will not recover it. {recovery} \
                 (previously tracked layout: {})",
                sc_names.len(),
                st.format_tracked_summary()
            ));
        }
    }
    Ok(())
}

/// Compute the next persisted `MyColState` for one table at the end of a drained
/// window (or caught-up / verification check). Returns `Some(next)` only when
/// the state changes (zero extra writes during steady-state CDC).
///
/// Principal invariant: a full catalog list may ONLY be persisted when
/// `proof_cols` is `Some(R)` AND `reached_stop` is true — meaning `R` was read
/// strictly before the live position `P`, the stream drained all the way to `P`
/// (not to a `cap < P`), and no DDL for this table (nor any unparseable
/// ALTER/RENAME) occurred since `R` was read. Without proof, the stored list
/// may only grow by the column count of events genuinely applied, or latch
/// `ddl_pending` when this table's own DDL passed in the stream.
#[allow(clippy::too_many_arguments)]
pub(crate) fn next_mysql_col_state(
    prev: Option<&MyColState>,
    proof_cols: Option<&[String]>,
    sc_names: Option<&[String]>,
    dest_user_cols: Option<&[String]>,
    applied_ncols: Option<usize>,
    ddl_passed_in_window: bool,
    ddl_seen_in_stream: bool,
    reached_stop: bool,
) -> Option<MyColState> {
    next_mysql_col_state_with_mode(
        prev,
        proof_cols,
        sc_names,
        dest_user_cols,
        applied_ncols,
        ddl_passed_in_window,
        ddl_seen_in_stream,
        reached_stop,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn next_mysql_col_state_with_mode(
    prev: Option<&MyColState>,
    proof_cols: Option<&[String]>,
    sc_names: Option<&[String]>,
    dest_user_cols: Option<&[String]>,
    applied_ncols: Option<usize>,
    ddl_passed_in_window: bool,
    ddl_seen_in_stream: bool,
    reached_stop: bool,
    force_digest: bool,
) -> Option<MyColState> {
    if prev.is_some_and(|st| st.refused) {
        return None;
    }
    if reached_stop {
        if let Some(proved) = proof_cols {
            let next = MyColState::from_cols_with_mode(proved, false, false, force_digest);
            return (prev != Some(&next)).then_some(next);
        }
    }
    let next = match prev {
        Some(st) => match sc_names {
            Some(sc) => {
                if st.is_prefix_of(sc) {
                    let prev_len = st.col_count();
                    let new_len = applied_ncols
                        .unwrap_or(prev_len)
                        .max(prev_len)
                        .min(sc.len());
                    MyColState::from_cols_with_mode(
                        &sc[..new_len],
                        st.ddl_pending,
                        false,
                        force_digest,
                    )
                } else if ddl_passed_in_window || st.ddl_pending || ddl_seen_in_stream {
                    st.with_ddl_pending(true)
                } else {
                    return None;
                }
            }
            None => {
                if ddl_passed_in_window || st.ddl_pending {
                    st.with_ddl_pending(true)
                } else {
                    return None;
                }
            }
        },
        None => match sc_names {
            Some(sc) => {
                if ddl_passed_in_window || ddl_seen_in_stream {
                    let base = if let Some(n) = applied_ncols {
                        &sc[..n.min(sc.len())]
                    } else if let Some(dc) = dest_user_cols {
                        dc
                    } else {
                        &[]
                    };
                    MyColState::from_cols_with_mode(base, true, false, force_digest)
                } else if let Some(n) = applied_ncols {
                    if n == 0 {
                        return None;
                    }
                    MyColState::from_cols_with_mode(
                        &sc[..n.min(sc.len())],
                        false,
                        false,
                        force_digest,
                    )
                } else {
                    return None;
                }
            }
            None => {
                if ddl_passed_in_window {
                    let base = dest_user_cols.unwrap_or(&[]);
                    MyColState::from_cols_with_mode(base, true, false, force_digest)
                } else {
                    return None;
                }
            }
        },
    };
    (prev != Some(&next)).then_some(next)
}

/// Read one MySQL identifier (backtick-quoted with `\`\`` escapes,
/// double-quoted with `""` escapes, or unquoted), returning `(ident, rest)`.
fn read_mysql_ident(s: &str) -> Option<(String, &str)> {
    let s = s.trim_start();
    let first = s.chars().next()?;
    if first == '`' || first == '"' {
        let q = first;
        let mut out = String::new();
        let mut chars = s[q.len_utf8()..].char_indices().peekable();
        while let Some((idx, ch)) = chars.next() {
            if ch == q {
                if let Some(&(_, next_ch)) = chars.peek() {
                    if next_ch == q {
                        chars.next();
                        out.push(q);
                        continue;
                    }
                }
                let rest = &s[q.len_utf8() + idx + q.len_utf8()..];
                return (!out.is_empty()).then_some((out, rest));
            }
            out.push(ch);
        }
        None
    } else {
        let end = s
            .find(|c: char| c.is_whitespace() || matches!(c, '.' | ',' | ';' | '(' | '`' | '"'))
            .unwrap_or(s.len());
        if end == 0 {
            return None;
        }
        Some((s[..end].to_string(), &s[end..]))
    }
}

/// Extract the target `db.table` of an `ALTER TABLE` statement, if any.
fn alter_target(sql: &str, db: &str) -> Option<String> {
    let owned = strip_comments(sql);
    let mut s = strip_leading_noise(&owned);
    let word = |s: &mut &str, w: &str| -> bool {
        if starts_with_word(s, w) {
            *s = s[w.len()..].trim_start();
            true
        } else {
            false
        }
    };
    if !word(&mut s, "alter") {
        return None;
    }
    loop {
        if word(&mut s, "ignore")
            || word(&mut s, "online")
            || word(&mut s, "offline")
            || word(&mut s, "local")
        {
            continue;
        }
        break;
    }
    if !word(&mut s, "table") {
        return None;
    }
    if word(&mut s, "if") {
        word(&mut s, "exists");
    }
    let (first, rest) = read_mysql_ident(s)?;
    let rest = rest.trim_start();
    if let Some(after_dot) = rest.strip_prefix('.') {
        let (second, _) = read_mysql_ident(after_dot)?;
        Some(format!("{first}.{second}"))
    } else {
        Some(format!("{db}.{first}"))
    }
}

/// Resolve a trustworthy binlog coordinate for an event.
///
/// MariaDB 11.4+ (`binlog_legacy_event_pos=OFF`, the default) writes `log_pos = 0`
/// on in-transaction events (`TABLE_MAP`, `ROWS`, `ANNOTATE_ROWS`) while keeping
/// the real byte offset on the opening `GTID` (or `BEGIN`) event and the closing
/// `XID` / `QUERY COMMIT` event. When `log_pos == 0`, fall back to `tx_start_pos`.
/// Returns `None` when neither is non-zero so callers never silently drop an event
/// as "at or below member floor" without a trustworthy coordinate.
pub(crate) fn effective_event_pos(
    file: &str,
    log_pos: u32,
    tx_start_pos: Option<u64>,
) -> Option<u64> {
    if log_pos > 0 {
        Some(pack_pos(file, log_pos))
    } else {
        tx_start_pos
    }
}

/// Resolve the binlog commit coordinate for an `XID` or `QUERY COMMIT` event.
///
/// MariaDB 11.4+ writes `log_pos > 0` on the opening GTID and/or the closing
/// commit event. If BOTH the commit event (`log_pos == 0`) AND the opening
/// `GTID`/`BEGIN` (`tx_start_pos == None`) are at position 0, stop with an
/// error instead of stalling or silently mis-advancing the watermark.
pub(crate) fn resolve_commit_pos(
    file: &str,
    log_pos: u32,
    tx_start_pos: Option<u64>,
    end_mark: u64,
) -> Result<u64> {
    let raw = effective_event_pos(file, log_pos, tx_start_pos).ok_or_else(|| {
        Error::Transfer(format!(
            "binlog: commit event (XID/COMMIT) in {file} has log_pos=0 and no \
             non-zero GTID/BEGIN position — refusing to advance watermark without a \
             trustworthy binlog coordinate"
        ))
    })?;
    Ok(raw.max(end_mark))
}

/// Whether an event for tracked table `q` is provably at or below `q`'s stored
/// watermark floor. Returns `false` when `ev_pos` is `None` so an event without
/// a trustworthy position is never silently dropped (re-sent rows are still
/// filtered at apply time, and schema mismatches fail closed instead of dropping).
pub(crate) fn should_skip_by_member_floor(
    member_floors: &HashMap<String, u64>,
    q: &str,
    ev_pos: Option<u64>,
) -> bool {
    ev_pos.is_some_and(|pos| member_floors.get(q).is_some_and(|&fl| pos <= fl))
}

/// Pure proof-invalidation helper for a DDL event in the binlog stream.
/// Returns `Some(qualified)` when the DDL is a recognized `ALTER TABLE` targeting
/// a tracked table past its `member_floors` entry (removing only that table's
/// proof). An `ALTER` or `RENAME` whose target cannot be resolved clears proofs
/// for all tracked tables.
pub(crate) fn apply_ddl_to_col_proofs(
    col_proofs: &mut HashMap<String, Vec<String>>,
    sql: &str,
    db: &str,
    tracked_keys: &[String],
    member_floors: &HashMap<String, u64>,
    ddl_pos: Option<u64>,
) -> Option<String> {
    let owned = strip_comments(sql);
    let stmt = strip_leading_noise(&owned);
    if starts_with_word(stmt, "alter") {
        if let Some(target) = alter_target(sql, db) {
            let matched = tracked_keys
                .iter()
                .find(|k| *k == &target)
                .or_else(|| tracked_keys.iter().find(|k| k.eq_ignore_ascii_case(&target)))
                .cloned();
            if let Some(q) = matched {
                if !should_skip_by_member_floor(member_floors, &q, ddl_pos) {
                    col_proofs.remove(&q);
                    return Some(q);
                }
            }
            None
        } else {
            // Unparseable ALTER statement (or non-table ALTER): conservatively clear all proofs.
            if starts_with_word(stmt.trim_start_matches(|c: char| !c.is_whitespace()).trim_start(), "table")
                || stmt.to_ascii_lowercase().contains("table")
            {
                col_proofs.clear();
            }
            None
        }
    } else if starts_with_word(stmt, "rename") {
        col_proofs.clear();
        None
    } else {
        None
    }
}

/// Per-table tracked binlog column layout during a MySQL CDC session (B204).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LiveColState {
    /// Exact ordered column names at the current binlog stream position.
    Exact(Vec<String>),
    /// An unparseable/ambiguous DDL passed (or digest-only state diverged from
    /// live catalog). Fail closed on any MINIMAL `TABLE_MAP` until a fresh
    /// proof establishes exact state or the table is Resynced.
    Uncertain(String),
    /// Pre-0.75.12 upgrade table with no persisted `MyColState` yet.
    LegacyFallback,
}

#[derive(Default)]
pub(crate) struct MySession {
    pub st: BinlogState,
    /// The binlog file the stream is currently in.
    pub file: String,
    /// Tables we care about, as "db.table" — everything else is skipped
    /// before it is ever decoded — with the run's key columns for each.
    pub tracked: HashMap<String, Vec<String>>,
    /// Column layout per tracked "db.table", built from `st.schemas` and the
    /// run's keys; every body a window builds carries the one it was built
    /// with. Cleared in the same statement as the schemas, at every DDL.
    pub layouts: HashMap<String, Arc<Layout>>,
    /// Dense table-name slots referenced by `tx_buf` (`(u32, TxOp)`), avoiding
    /// per-row `Arc<str>` atomic clones/drops.
    pub slot_names: Vec<Arc<str>>,
    /// Raw TABLE_MAP cache keyed by `table_id`: MySQL repeats the identical
    /// TABLE_MAP before every ROWS event; matching raw bytes skip re-parsing,
    /// re-validating, and re-allocating. Cleared at every DDL alongside schemas.
    pub map_cache: HashMap<u64, CachedTableMap>,
    /// The current binlog file carries no event checksums
    /// (binlog_checksum=NONE when it was written), as its FORMAT_DESCRIPTION
    /// said. Per file, not per server: the setting can change between files.
    pub no_checksum: bool,
    /// Incremental views: changelog bodies also keep each update's old
    /// image (`Changes::olds`).
    pub keep_old: bool,
    /// ClickHouse replica mode: allow zero-copy `TupleCells::BinlogRaw` rows.
    pub raw_binlog: bool,
    /// Destination treats column names case-sensitively (ClickHouse, Postgres):
    /// on non-changelog CDC, case-only renames (`Email` -> `email`) create a
    /// distinct column at the destination and must be refused like any rename.
    pub dest_case_sensitive: bool,
    /// A committed transaction whose ops went to disk past
    /// `APITAP_TX_BUF_BYTES` (A2), replayed in window-sized chunks by the next
    /// drains before the binlog is read again.
    pub replay: Option<MyReplay>,
    /// Persisted / current per-table source column-order state (`db.table` -> state).
    pub col_states: HashMap<String, MyColState>,
    /// Destination user columns (excluding `_apitap_*`) for tables bootstrapped
    /// before `server-identity:mysql-cols:` existed.
    pub dest_user_cols: HashMap<String, Vec<String>>,
    /// Per-member stored watermark floor (`db.table` -> floor). Events at or
    /// below a member's own floor are already applied and skipped before schema
    /// validation so single-table Resync recovers multi-table CDC groups.
    pub member_floors: HashMap<String, u64>,
    /// Per-table catalog column list proved to have been read strictly before
    /// the current live `stop_line` (never populated while capped by `cap < live`,
    /// kept separate from `st.schemas` so an unrelated table's DDL does not
    /// invalidate it; cleared for a table when its own DDL passes or for all
    /// tables on an unparseable ALTER/RENAME).
    pub col_proofs: HashMap<String, Vec<String>>,
    /// Tracked tables whose DDL event has passed in this binlog stream.
    pub ddl_seen_in_stream: std::collections::HashSet<String>,
    /// B204: live per-table binlog column layout replayed left-to-right across
    /// `ALTER TABLE` events (or updated directly from `binlog_row_metadata=FULL`).
    pub live_cols: HashMap<String, LiveColState>,
    /// B204: cached `(reordered_schema, layout, force_named_decode)` keyed by
    /// `(qualified_table, binlog_full_col_names)` so `binlog_row_metadata=FULL`
    /// avoids rebuilding `reorder_by_names` and `Layout::from_mysql` on every
    /// `TABLE_MAP` when `table_id` rotates. Cleared together with `st.schemas` on DDL.
    pub full_meta_cache: HashMap<(String, Vec<String>), (Arc<TableSchema>, Arc<Layout>, bool)>,
    /// Shared sink recording any table refused for a positional schema mismatch
    /// (with optional `(old_col, new_col)` when refused due to a column rename)
    /// so the caller can persist `"refused": true` without advancing watermarks.
    pub refused_tables: Option<Arc<std::sync::Mutex<Vec<(String, Option<(String, String)>)>>>>,
    /// Cached `information_schema.collations` (`ID -> CHARACTER_SET_NAME`) loaded
    /// lazily once per session if a `TABLE_MAP` TLV 2/3 carries a collation ID
    /// outside the static Tier 1 lookup table.
    pub collation_cache: Option<HashMap<u32, String>>,
    /// Tracked tables that have seen an `ALTER TABLE` modifying/converting
    /// column charset(s) in this stream; cleared when a subsequent `TABLE_MAP`
    /// supplies TLV 2/3, or refused loudly if the server omits TLV 2/3.
    pub charset_ddl_seen: std::collections::HashSet<String>,
    /// Server reported MariaDB in `VERSION()` — controls MariaDB-specific
    /// `TABLE_MAP` TLV 2/3 field counting (`GEOMETRY`, `COMPRESSED`).
    pub is_mariadb: bool,
    /// Tracked tables whose observed charset-changing `ALTER TABLE` SQL in this
    /// stream explicitly mentioned `latin1` / `latin1_*` (catches
    /// `utf8 -> latin1 -> utf8` within a single binlog window on non-TLV servers).
    pub charset_ddl_latin1_seen: std::collections::HashSet<String>,
    /// B335: `post_header_len` for `PARTIAL_UPDATE_ROWS_EVENT` (39) from the
    /// most recent `FORMAT_DESCRIPTION_EVENT`. Must be `Some(10)` (MySQL 8 v2
    /// rows post-header) before any event 39 for an untracked table is skipped.
    pub fde_ev39_post_header_len: Option<u8>,
}

/// B335: Per-transaction table-map classification used strictly to decide
/// whether a `PARTIAL_UPDATE_ROWS_EVENT` (39) may be skipped safely.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TxTableMapKind {
    Untracked,
    Tracked(String),
    FloorSkipped(String),
}

#[derive(Default)]
struct Ev39TxState {
    maps: HashMap<u64, TxTableMapKind>,
}

impl Ev39TxState {
    fn clear(&mut self) {
        self.maps.clear();
    }

    fn on_table_map_id(&mut self, table_id: u64) {
        if table_id == 0x00ff_ffff {
            self.maps.clear();
        }
    }

    fn record(&mut self, table_id: u64, kind: TxTableMapKind) {
        if table_id == 0x00ff_ffff {
            self.maps.clear();
        } else {
            self.maps.insert(table_id, kind);
        }
    }

    fn check_ev39(
        &self,
        is_mariadb: bool,
        fde_ev39_post_header_len: Option<u8>,
        body: &[u8],
        member_floors: &HashMap<String, u64>,
        ev_pos: Option<u64>,
    ) -> Result<()> {
        if is_mariadb || fde_ev39_post_header_len != Some(10) {
            return Err(bl::unhandled(bl::TYPE_PARTIAL_UPDATE_ROWS));
        }
        let Some(tid) = bl::partial_update_rows_table_id(body) else {
            return Err(bl::unhandled(bl::TYPE_PARTIAL_UPDATE_ROWS));
        };
        match self.maps.get(&tid) {
            Some(TxTableMapKind::Untracked) => Ok(()),
            Some(TxTableMapKind::FloorSkipped(q))
                if should_skip_by_member_floor(member_floors, q, ev_pos) =>
            {
                Ok(())
            }
            Some(TxTableMapKind::FloorSkipped(q)) | Some(TxTableMapKind::Tracked(q)) => {
                Err(bl::unhandled_partial_json_table(q))
            }
            None => Err(bl::unhandled(bl::TYPE_PARTIAL_UPDATE_ROWS)),
        }
    }
}

impl MySession {
    fn slot_for(&mut self, qname: &Arc<str>) -> u32 {
        if let Some(i) = self
            .slot_names
            .iter()
            .position(|s| s.as_ref() == qname.as_ref())
        {
            return i as u32;
        }
        let idx = self.slot_names.len() as u32;
        self.slot_names.push(qname.clone());
        idx
    }

    fn note_refused(&self, q: &str) {
        self.note_refused_rename(q, None);
    }

    fn note_refused_rename(&self, q: &str, renamed: Option<(String, String)>) {
        if let Some(ref sink) = self.refused_tables {
            if let Ok(mut guard) = sink.lock() {
                if let Some(existing) = guard.iter_mut().find(|(t, _)| t == q) {
                    if existing.1.is_none() && renamed.is_some() {
                        existing.1 = renamed;
                    }
                } else {
                    guard.push((q.to_string(), renamed));
                }
            }
        }
    }
}

/// A spilled MySQL transaction being replayed: the file front to back, then
/// the ops still in memory at its commit. The file records tables by their
/// index in `names`.
pub(crate) struct MyReplay {
    file: Option<crate::logbased::spill::SpillReader>,
    tail: std::vec::IntoIter<(Arc<str>, TxOp)>,
    names: Vec<Arc<str>>,
    commit: u64,
    k: u64,
    ncols: HashMap<String, usize>,
}

impl MyReplay {
    fn next_op(&mut self) -> Result<Option<(Arc<str>, TxOp)>> {
        if let Some(f) = self.file.as_mut() {
            match f.next_op()? {
                Some((slot, op, _)) => {
                    let t = self.names.get(usize::from(slot)).cloned().ok_or_else(|| {
                        Error::Transfer(format!("log_based: transaction spill names table #{slot}, unknown"))
                    })?;
                    return Ok(Some((t, from_stream(op))));
                }
                None => self.file = None,
            }
        }
        Ok(self.tail.next())
    }
}

/// The open transaction's spill: the file and the tables its records index.
type TxSpill = (crate::logbased::spill::SpillFile, Vec<Arc<str>>);

fn to_stream(op: TxOp) -> crate::logbased::drain::StreamOp {
    use crate::logbased::drain::StreamOp as S;
    match op {
        TxOp::Insert(t) => S::Insert(t),
        TxOp::Update(old, new) => S::Update(old, new, false),
        TxOp::Delete(t) => S::Delete(t),
        TxOp::Truncate => S::Truncate,
    }
}

fn from_stream(op: crate::logbased::drain::StreamOp) -> TxOp {
    use crate::logbased::drain::StreamOp as S;
    match op {
        S::Insert(t) => TxOp::Insert(t),
        S::Update(old, new, _) => TxOp::Update(old, new),
        S::Delete(t) => TxOp::Delete(t),
        S::Truncate => TxOp::Truncate,
    }
}

/// Move the open transaction's buffered ops to its spill file (A2).
fn spill_tx(
    tx_buf: &mut Vec<(u32, TxOp)>,
    slot_names: &[Arc<str>],
    spill: &mut Option<TxSpill>,
) -> Result<()> {
    if spill.is_none() {
        *spill = Some((crate::logbased::spill::SpillFile::create()?, Vec::new()));
    }
    let (f, names) = spill.as_mut().expect("spill just ensured");
    for (tslot, op) in tx_buf.drain(..) {
        let t = &slot_names[tslot as usize];
        let slot = match names.iter().position(|n| n.as_ref() == t.as_ref()) {
            Some(i) => i,
            None => {
                names.push(t.clone());
                names.len() - 1
            }
        };
        let slot = u16::try_from(slot)
            .map_err(|_| Error::Transfer("log_based: one transaction past 65535 tables".into()))?;
        f.push(slot, &to_stream(op), 0)?;
    }
    Ok(())
}

/// The layout of tracked table `q`: cached, else from the schema cache, else
/// from information_schema. The TABLE_MAP arm and the TRUNCATE arm both ask
/// here, so a table's first op of a window always finds one — a TRUNCATE is
/// often the only event a table has in its window, and it carries no columns.
async fn layout_for(sess: &mut MySession, pool: &sqlx::MySqlPool, q: &str) -> Result<Arc<Layout>> {
    if let Some(l) = sess.layouts.get(q) {
        return Ok(l.clone());
    }
    let (db, tb) = q
        .split_once('.')
        .ok_or_else(|| Error::Transfer(format!("log_based: {q} is not db.table")))?;
    if !sess.st.schemas.contains_key(q) {
        let sc = fetch_schema(pool, db, tb).await?;
        sess.st.schemas.insert(q.to_string(), sc);
    }
    let keys = sess
        .tracked
        .get(q)
        .ok_or_else(|| Error::Transfer(format!("log_based: {q} is not tracked")))?;
    let l = Arc::new(Layout::from_mysql(q, &sess.st.schemas[q], keys)?);
    sess.layouts.insert(q.to_string(), l.clone());
    Ok(l)
}

/// How often the stream asks the server for a heartbeat. Mirrored into
/// `binlog_dump`'s argument by `myrun`, and used here to reason about silence.
pub(crate) const HEARTBEAT_SECS: u64 = 5;

/// How long a read may see NOTHING — not an event, not a heartbeat — before the
/// peer is declared gone. Six heartbeats: wide enough that a loaded server or a
/// brief network stall never trips it, narrow enough that a scheduled run fails
/// in seconds instead of hanging until someone notices.
const EVENT_SILENCE_LIMIT: std::time::Duration = std::time::Duration::from_secs(HEARTBEAT_SECS * 6);

/// B243: Total in-memory budget for overlapped MySQL raw-binlog CDC (`inflight_apply` +
/// current `drain_binlog` collapsers) under a container cgroup memory limit.
/// Reserves half the cgroup limit for runtime, HTTP apply buffers, glibc arena overhead,
/// and kernel page/socket cache so 256 MB agents catch up large binlog backlogs without
/// OOM-killing while keeping 1 GiB+ and small-backlog 256 MB throughput at full speed.
pub(crate) fn mysql_live_ram_cap(cage: Option<u64>, held_base: u64) -> Option<usize> {
    cage.map(|c| {
        usize::try_from((c / 2).saturating_sub(held_base))
            .unwrap_or(usize::MAX)
            .max(8 << 20)
    })
}

/// B243: Per-window `live_ram_bytes()` cut limit for `use_live_ram` MySQL CDC.
/// Under tight cages (<= 384 MiB, e.g. 256 MB), caps each window to 68 MiB (paired
/// with `mysql_inflight_reserve` serializing large windows and the 60% RSS valve) so
/// backlogs that already fit in 1 window (~50 MiB wide rows or 200k × 200B small rows)
/// stay at 1 window (0% slowdown) while 234+ MiB backlogs catch up cleanly with >80 MiB
/// OOM headroom.
pub(crate) fn mysql_window_ram_limit(
    dyn_cap: Option<usize>,
    inflight_now: usize,
    cage: Option<u64>,
) -> usize {
    let Some(cap) = dyn_cap else {
        return 256 << 20;
    };
    let room = cap.saturating_sub(inflight_now);
    let raw = (room * 3 / 4).max(4 << 20);
    if cage.is_some_and(|c| c <= (384 << 20)) {
        raw.min(68 << 20)
    } else if cage.is_some_and(|c| c <= (512 << 20)) {
        raw.min(96 << 20)
    } else {
        raw
    }
}

/// B243: Decide whether to read `/proc/self/status` (`RssAnon`) on this commit.
/// Never reads on every commit even when the window is >50% full: only every 256
/// commits or after the window has grown by at least 1 MiB since the previous check.
pub(crate) fn mysql_should_check_rss(
    commits_in_window: u32,
    cur_bytes: usize,
    last_rss_check_bytes: usize,
) -> bool {
    commits_in_window % 256 == 0
        || cur_bytes.saturating_sub(last_rss_check_bytes) >= (1 << 20)
}

/// B243: Unified window-full check shared by both `QUERY COMMIT` and `XID` arms
/// in `drain_binlog`.
#[allow(clippy::too_many_arguments)]
fn mysql_check_window_full(
    use_live_ram: bool,
    dyn_cap: Option<usize>,
    inflight_apply_bytes: Option<&std::sync::atomic::AtomicUsize>,
    max_buf_bytes: usize,
    buf_bytes: usize,
    cage: Option<u64>,
    commits_in_window: &mut u32,
    last_rss_check_bytes: &mut usize,
    collapsers: &mut HashMap<String, Collapser>,
) -> bool {
    *commits_in_window = commits_in_window.wrapping_add(1);
    if use_live_ram {
        let inflight_now =
            inflight_apply_bytes.map_or(0, |a| a.load(std::sync::atomic::Ordering::Acquire));
        let limit = mysql_window_ram_limit(dyn_cap, inflight_now, cage);
        let mut cur: usize = collapsers.values().map(|c| c.live_ram_bytes()).sum();
        let rss_hot = if cage.is_some()
            && cur > 0
            && mysql_should_check_rss(*commits_in_window, cur, *last_rss_check_bytes)
        {
            *last_rss_check_bytes = cur;
            mysql_anon_rss_over_limit(cage, crate::logbased::drain::anon_now_bytes())
        } else {
            false
        };
        if cur >= limit || rss_hot {
            for c in collapsers.values_mut() {
                c.compact_slabs();
            }
            cur = collapsers.values().map(|c| c.live_ram_bytes()).sum();
            *last_rss_check_bytes = cur;
        }
        cur >= limit || rss_hot
    } else {
        let rss_hot = if cage.is_some()
            && buf_bytes > 0
            && mysql_should_check_rss(*commits_in_window, buf_bytes, *last_rss_check_bytes)
        {
            *last_rss_check_bytes = buf_bytes;
            mysql_anon_rss_over_limit(cage, crate::logbased::drain::anon_now_bytes())
        } else {
            false
        };
        buf_bytes >= max_buf_bytes || rss_hot
    }
}

/// B243: Headroom reserve used by `myrun::drain_windows` before starting the next
/// overlapped MySQL CDC drain window. On tight cages (<= 512 MiB), reserves half of
/// `cap` so a full window (~56 MiB at 256 MB) finishes applying before the next large
/// window drains (preventing two 56+ MiB windows from overlapping past 256 MiB).
pub(crate) fn mysql_inflight_reserve(cap: usize, cage: Option<u64>) -> usize {
    if cage.is_some_and(|c| c <= (512 << 20)) {
        (cap / 2).max(4 << 20)
    } else {
        (cap / 2).min(48 << 20)
    }
}

/// B243: Hard anonymous-RSS safety valve (60% of cgroup limit) to cut a window
/// before allocator/encode overhead can trigger a cgroup OOM-kill.
pub(crate) fn mysql_anon_rss_over_limit(cage: Option<u64>, anon_now: Option<u64>) -> bool {
    match (cage, anon_now) {
        (Some(c), Some(a)) => a >= (c * 3 / 5),
        _ => false,
    }
}

/// One drain window off a live binlog stream.
///
/// Mirrors `logbased::drain::drain`: buffer a transaction's ops, flush them
/// into per-table collapsers at XID (the commit boundary), stop only at a
/// commit — at the stop-line, the byte budget, or the wall clock.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn drain_binlog(
    w: &mut MyWire,
    pool: &sqlx::MySqlPool,
    sess: &mut MySession,
    start: u64,
    stop_line: u64,
    max_secs: u64,
    max_buf_bytes: usize,
    changelog: bool,
    inflight_apply_bytes: Option<&std::sync::atomic::AtomicUsize>,
) -> Result<DrainOutcome> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(max_secs);
    w.set_binlog_catching_up(start < stop_line);
    let mut collapsers: HashMap<String, Collapser> = HashMap::new();
    // changelog=true captures every operation verbatim instead of collapsing
    // the window; the layout's key is what lets a PK-changing update emit
    // D-then-U exactly like the Postgres lane does.
    let mut changelogs: HashMap<String, Changes> = HashMap::new();
    let mut tx_buf: Vec<(u32, TxOp)> = Vec::new();
    let mut raw_tx: Vec<RawTxEvent> = Vec::new();
    let mut raw_tx_bytes = 0usize;
    let mut raw_tx_raw_bytes = 0usize;
    let mut raw_tx_body_bytes = 0usize;
    let mut raw_tx_bpr = 0usize;
    let use_live_ram = !changelog
        && !sess.keep_old
        && sess.raw_binlog
        && std::env::var("APITAP_CDC_WINDOW_BYTES").is_err();
    let explicit_tx_cap = crate::logbased::drain::env_tx_override();
    let cage = crate::pipeline::mem_limit_bytes();
    let dyn_cap: Option<usize> = if use_live_ram {
        let inflight_now = inflight_apply_bytes
            .map_or(0, |a| a.load(std::sync::atomic::Ordering::Acquire))
            as u64;
        let held_base = crate::logbased::drain::anon_now_bytes()
            .unwrap_or(40 << 20)
            .saturating_sub(inflight_now);
        mysql_live_ram_cap(cage, held_base)
    } else {
        None
    };
    let mut commits_in_window: u32 = 0;
    let mut last_rss_check_bytes: usize = 0;
    // A transaction is open, tracked OR NOT (deep review 3, R18): an
    // untracked one's rows are skipped below and never enter `tx_buf`, so an
    // empty `tx_buf` on its own cannot tell "between transactions" from
    // "inside one that has nothing for us". The deadline breaking on that
    // difference gained nothing — every scheduled run re-read the same bytes
    // and broke again while the tracked tables' later changes sat behind
    // them, on green runs — so the deadline and SIGTERM wait for the end of
    // ANY transaction, and this flag is the fact for the transactions
    // `tx_buf` cannot see.
    let mut in_tx = false;
    let mut end_mark = start;
    let mut buf_bytes = 0usize;
    // The open transaction's bytes, capped like the Postgres lane's
    // (APITAP_TX_BUF_BYTES): the window budget is only checked at a commit,
    // so one big transaction buffered without bound and a 2 GB UPDATE was
    // OOM-killed, re-run from the same watermark, and killed again (P1-3).
    // It restarts whenever tx_buf is empty — every clear and drain empties it.
    // The cap is the drain's share of the cage, compared with resident
    // bytes at the commit (round P, L14b; `drain::tx_budget`): beside the
    // transaction the window's others, one window applying, the reader.
    let tx_limit = crate::logbased::drain::tx_budget(2 * max_buf_bytes + (4 << 20), 0)?;
    // This transaction's charge, and its bytes in the window budget's measure.
    let mut tx_bytes = 0usize;
    let mut tx_win = 0usize;
    let mut hit_budget = false;
    // The open transaction's ops past `tx_limit`, on disk (A2).
    let mut tx_spill: Option<TxSpill> = None;
    let mut tx_ncols: HashMap<String, usize> = HashMap::new();
    let mut tx_table_maps = Ev39TxState::default();
    let mut tx_start_pos: Option<u64> = None;
    let mut window_last_applied_ncols: HashMap<String, usize> = HashMap::new();
    let mut window_ddl_passed: std::collections::HashSet<String> =
        std::collections::HashSet::new();

    // A spilled transaction committed: hand out its next chunk and read
    // nothing from the binlog until the last one is out (A2).
    if let Some(mut rp) = sess.replay.take() {
        let mut chunk: Vec<(u32, TxOp)> = Vec::new();
        let mut done = false;
        loop {
            match rp.next_op()? {
                None => {
                    done = true;
                    break;
                }
                Some((tname, op)) => {
                    buf_bytes += match &op {
                        TxOp::Insert(t) | TxOp::Delete(t) => cells_bytes(t),
                        TxOp::Update(o, n) => cells_bytes(n) + o.as_ref().map_or(0, cells_bytes),
                        TxOp::Truncate => 0,
                    };
                    let slot = sess.slot_for(&tname);
                    chunk.push((slot, op));
                    if buf_bytes >= max_buf_bytes {
                        break;
                    }
                }
            }
        }
        drain_tx(
            &mut chunk,
            &sess.slot_names,
            changelog,
            sess.keep_old,
            &sess.layouts,
            &mut changelogs,
            &mut collapsers,
            rp.commit,
        )?;
        let id = WindowId::chunk(start, rp.commit, rp.k, done)?;
        if std::env::var("APITAP_DEBUG").is_ok() {
            eprintln!(
                "[log_based] spilled transaction: chunk {} {}..{} ver {}{}",
                rp.k,
                id.start(),
                id.end(),
                id.ver(),
                if done { " (last)" } else { "" }
            );
        }
        let mut mysql_col_updates = HashMap::new();
        if !done {
            rp.k += 1;
            sess.replay = Some(rp);
        } else {
            for (q, n) in rp.ncols {
                if sess.member_floors.get(&q).is_some_and(|&fl| rp.commit <= fl) {
                    continue;
                }
                let sc_names = sess.st.schemas.get(&q).map(|s| s.names.as_slice());
                let prev = sess.col_states.get(&q);
                let dcols = sess.dest_user_cols.get(&q).map(Vec::as_slice);
                if let Some(next) = next_mysql_col_state(
                    prev,
                    None,
                    sc_names,
                    dcols,
                    Some(n),
                    false,
                    sess.ddl_seen_in_stream.contains(&q),
                    false,
                ) {
                    let json = next.to_json();
                    sess.col_states.insert(q.clone(), next);
                    mysql_col_updates.insert(q, json);
                }
            }
        }
        return Ok(DrainOutcome {
            binary: false,
            bodies: Bodies::seal(changelog, collapsers, changelogs)?,
            id,
            hit_budget: true,
            mysql_col_updates,
        });
    }

    loop {
        if tx_buf.is_empty() && raw_tx.is_empty() && !in_tx {
            if crate::shutdown::requested() {
                break;
            }
            if std::time::Instant::now() > deadline {
                // Wall-clock cap flushes the current window and continues
                // draining until `stop_line` (P) is reached; only SIGTERM ends
                // a cycle early.
                hit_budget = end_mark < stop_line;
                break;
            }
        }
        let raw = match w.next_binlog_event_in(EVENT_SILENCE_LIMIT).await? {
            BinlogRead::Event(ev) => ev,
            BinlogRead::Eof => {
                if end_mark < stop_line {
                    return Err(Error::Transfer(format!(
                        "mysql binlog: server closed the binlog stream before reaching target \
                         position (at {end_mark}, target {stop_line}) — connection closed before \
                         message completed; will resume from stored position on next cycle"
                    )));
                }
                break;
            }
            BinlogRead::TimedOut => {
                return Err(Error::Transfer(format!(
                    "mysql binlog: no event and no heartbeat for {}s — the \
                     stream asks the server for a heartbeat every {}s, so this \
                     is a peer that is gone rather than a source that is quiet \
                     (half-open socket: NAT or firewall reaped the flow, or the \
                     host vanished without closing). Re-run: the drain resumes \
                     from its stored position.",
                    EVENT_SILENCE_LIMIT.as_secs(),
                    HEARTBEAT_SECS,
                )));
            }
        };
        // `raw` is an owned Bytes now — the old borrowed-slice shape forced a
        // full copy of every event here.
        // The checksum is the file's, and its FORMAT_DESCRIPTION says which:
        // the algorithm byte sits 5 bytes from the end, and an FDE always
        // keeps 4 trailing checksum bytes itself. Assuming CRC32 everywhere
        // cut 4 real bytes off every event of a binlog_checksum=NONE file —
        // a ROTATE's file name lost its tail and the watermark went
        // BACKWARDS, a TRUNCATE's table name was cut (MASTER M-39).
        let checksummed = if raw.get(4) == Some(&bl::TYPE_FDE) {
            sess.no_checksum = raw.len() >= 5 && raw[raw.len() - 5] == 0;
            true
        } else {
            !sess.no_checksum
        };
        let (h, body) = bl::split_event(&raw, checksummed)?;

        match h.event_type {
            bl::TYPE_ROTATE => {
                let (_, name) = bl::parse_rotate(body)?;
                // Artificial rotate (ts=0) only restates where we are.
                if !name.is_empty() {
                    sess.file = name;
                    tx_start_pos = None;
                }
                if h.timestamp != 0 || h.log_pos != 0 {
                    tx_table_maps.clear();
                }
            }
            bl::TYPE_FDE => {
                sess.fde_ev39_post_header_len =
                    bl::fde_post_header_len(body, bl::TYPE_PARTIAL_UPDATE_ROWS);
                tx_table_maps.clear();
            }
            bl::TYPE_TX_PAYLOAD => {
                return Err(Error::InvalidInput(
                    "log_based: compressed transaction payload — set \
                     binlog_transaction_compression=OFF"
                        .into(),
                ))
            }
            bl::TYPE_TABLE_MAP => {
                let table_id = rows_table_id(body)?;
                tx_table_maps.on_table_map_id(table_id);
                let ev_pos = effective_event_pos(&sess.file, h.log_pos, tx_start_pos);
                if let Some(cached) = sess.map_cache.get(&table_id) {
                    if cached.raw.as_slice() == body {
                        tx_table_maps.record(
                            table_id,
                            match &cached.tracked {
                                Some(t) => TxTableMapKind::Tracked(t.qname.to_string()),
                                None => TxTableMapKind::Untracked,
                            },
                        );
                        continue;
                    }
                }
                let map = bl::parse_table_map(body)?;
                let q = format!("{}.{}", map.db, map.table);
                if sess.tracked.contains_key(&q) {
                    // Events at or below this table's own stored watermark
                    // (e.g. a sibling catching up after single-table Resync)
                    // will be discarded by apply_member anyway; skip them
                    // before schema checks so an old pre-Resync layout does not
                    // block recovery. Do not insert into `map_cache` so any
                    // later event with the same table_id past the floor is
                    // parsed and validated normally. Never skip when `ev_pos`
                    // is `None` (no trustworthy non-zero coordinate).
                    if should_skip_by_member_floor(&sess.member_floors, &q, ev_pos) {
                        sess.st.maps.remove(&map.table_id);
                        sess.map_cache.remove(&table_id);
                        tx_table_maps.record(table_id, TxTableMapKind::FloorSkipped(q));
                        continue;
                    }
                    if !sess.st.schemas.contains_key(&q) {
                        let sc = fetch_schema(pool, &map.db, &map.table).await?;
                        sess.st.schemas.insert(q.clone(), sc);
                    }
                    // Signedness and ENUM/SET members come from
                    // information_schema (binlog metadata omits both) — stamp
                    // them onto the column defs.
                    let mut map = map;
                    let mut custom_layout: Option<Arc<Layout>> = None;
                    let mut force_named_decode = false;
                    if let Some(sc) = sess.st.schemas.get(&q).cloned() {
                        if let Some(st) = sess.col_states.get(&q).filter(|st| st.refused) {
                            sess.note_refused_rename(&q, st.renamed.clone());
                            return Err(Error::InvalidInput(mysql_refused_error_for_state(
                                &q,
                                sc.names.len(),
                                st,
                                changelog,
                            )));
                        }
                        if let Some(ref full_names) = map.col_names {
                            // B204 Proposal 1: `binlog_row_metadata=FULL` gives
                            // authoritative column names directly from MySQL.
                            // Reuse cached `(reordered_schema, layout, force_named_decode)`
                            // per `(table, full_names)` so repeated TABLE_MAPs with new
                            // `table_id`s do not rebuild `Layout::from_mysql` on every tx.
                            let cache_key = (q.clone(), full_names.clone());
                            let (reordered, fl, needs_named) = if let Some(hit) =
                                sess.full_meta_cache.get(&cache_key)
                            {
                                (Arc::clone(&hit.0), Arc::clone(&hit.1), hit.2)
                            } else {
                                let (reordered_arc, needs_named) = if *full_names == sc.names {
                                    (Arc::new(sc.clone()), false)
                                } else {
                                    if !changelog && sess.dest_case_sensitive {
                                        for want in full_names {
                                            if !sc.names.iter().any(|c| c == want) {
                                                if let Some(new_n) = sc
                                                    .names
                                                    .iter()
                                                    .find(|c| c.eq_ignore_ascii_case(want))
                                                {
                                                    sess.note_refused_rename(
                                                        &q,
                                                        Some((want.clone(), new_n.clone())),
                                                    );
                                                    return Err(Error::InvalidInput(
                                                        mysql_renamed_error(&q, want, new_n, changelog),
                                                    ));
                                                }
                                            }
                                        }
                                    }
                                    let r = sc.reorder_by_names(full_names).map_err(|missing| {
                                        sess.note_refused(&q);
                                        Error::InvalidInput(format!(
                                            "log_based: {q} has {} columns in the source catalog \
                                             but the binlog events in this window include a column \
                                             ({missing}) that no longer exists in the source catalog — \
                                             changing columns again will not recover it. {}",
                                            sc.names.len(),
                                            mysql_recovery_text(changelog),
                                        ))
                                    })?;
                                    (Arc::new(r), true)
                                };
                                let keys = sess.tracked.get(&q).ok_or_else(|| {
                                    Error::Transfer(format!("log_based: {q} is not tracked"))
                                })?;
                                let fl = Arc::new(Layout::from_mysql(&q, &reordered_arc, keys).map_err(
                                    |_| {
                                        sess.note_refused(&q);
                                        Error::InvalidInput(format!(
                                            "log_based: {q} has {} columns in the source catalog \
                                             but the binlog events in this window describe {} and do not \
                                             cover the primary key ({}) — changing columns again will not \
                                             recover it. {}",
                                            sc.names.len(),
                                            map.cols.len(),
                                            keys.join(", "),
                                            mysql_recovery_text(changelog),
                                        ))
                                    },
                                )?);
                                sess.full_meta_cache.insert(
                                    cache_key,
                                    (Arc::clone(&reordered_arc), Arc::clone(&fl), needs_named),
                                );
                                (reordered_arc, fl, needs_named)
                            };
                            for (i, c) in map.cols.iter().enumerate() {
                                if let Some((expected, real)) =
                                    reordered.kinds.get(i).copied().flatten()
                                {
                                    let got = crate::wire::mybinlog::event_real_type(c);
                                    let real_ok = real.is_none_or(|r| got == r);
                                    if expected != c.kind || !real_ok {
                                        sess.note_refused(&q);
                                        return Err(Error::InvalidInput(format!(
                                            "log_based: {q} column {i} ({}) is type 0x{expected:02x} \
                                             in the source catalog, but the binlog events in this \
                                             window describe it as 0x{:02x} — the table was altered \
                                             while these changes were being written, so the event \
                                             and the catalog describe different shapes of it. \
                                             Matching them by position across that gap is silent, \
                                             wrong corruption; apitap refuses instead of guessing, \
                                             and changing columns again will not recover it. \
                                             Recovery: clear this table's apitap state on the \
                                             destination and re-run (or run Resync), which bootstraps \
                                             it from the schema it has now.",
                                            reordered.names.get(i).map(String::as_str).unwrap_or("?"),
                                            c.kind
                                        )));
                                    }
                                }
                            }
                            for (i, c) in map.cols.iter_mut().enumerate() {
                                c.unsigned = reordered.unsigned.get(i).copied().unwrap_or(false);
                                c.binary = reordered.binaries.get(i).copied().unwrap_or(false);
                                c.labels = reordered.labels.get(i).cloned().flatten();
                            }
                            stamp_table_map_charsets(
                                sess,
                                pool,
                                &q,
                                &mut map,
                                &reordered.names,
                                &reordered.charsets,
                                changelog,
                            )
                            .await?;
                            if needs_named {
                                force_named_decode = true;
                            }
                            sess.live_cols
                                .insert(q.clone(), LiveColState::Exact(reordered.names.clone()));
                            custom_layout = Some(fl);
                        } else {
                            // B204 Proposal 2 (`binlog_row_metadata=MINIMAL`):
                            // verify replayed `live_cols` against BOTH the event's
                            // column count AND the live catalog prefix, failing
                            // closed before a single row is decoded or written.
                            match sess.live_cols.get(&q) {
                                Some(LiveColState::Exact(live)) => {
                                    if live.len() != map.cols.len() {
                                        sess.note_refused(&q);
                                        return Err(Error::InvalidInput(format!(
                                            "log_based: {q} has {} columns in the source catalog \
                                             but the binlog events in this window describe {} \
                                             columns while tracked binlog layout has {} — an \
                                             unlogged or out-of-band schema change occurred while \
                                             rows were being written, so changing columns again \
                                             will not recover it. {} (previously tracked layout: {}).",
                                            sc.names.len(),
                                            map.cols.len(),
                                            live.len(),
                                            mysql_recovery_text(changelog),
                                            format_col_preview(live)
                                        )));
                                    }
                                    let matches_prefix = live.len() <= sc.names.len()
                                        && live
                                            .iter()
                                            .zip(sc.names.iter())
                                            .all(|(a, b)| a.eq_ignore_ascii_case(b));
                                    if matches_prefix && !changelog && sess.dest_case_sensitive {
                                        if let Some((old_n, new_n)) = live
                                            .iter()
                                            .zip(sc.names.iter())
                                            .find(|(a, b)| a != b)
                                        {
                                            sess.note_refused_rename(
                                                &q,
                                                Some((old_n.clone(), new_n.clone())),
                                            );
                                            return Err(Error::InvalidInput(mysql_renamed_error(
                                                &q, old_n, new_n, changelog,
                                            )));
                                        }
                                    }
                                    if !matches_prefix {
                                        sess.note_refused(&q);
                                        return Err(Error::InvalidInput(format!(
                                            "log_based: {q} has {} columns in the source catalog \
                                             but the binlog events in this window describe {} \
                                             columns in a different column layout after multiple \
                                             or reordering schema changes — changing columns again \
                                             will not recover it. {} (previously tracked layout: {}; \
                                             catalog: {}).",
                                            sc.names.len(),
                                            map.cols.len(),
                                            mysql_recovery_text(changelog),
                                            format_col_preview(live),
                                            format_col_preview(&sc.names)
                                        )));
                                    }
                                }
                                Some(LiveColState::Uncertain(reason)) => {
                                    sess.note_refused(&q);
                                    return Err(Error::InvalidInput(format!(
                                        "log_based: {q} has {} columns in the source catalog \
                                         but the binlog events in this window follow an \
                                         unrecognized or ambiguous ALTER TABLE on this table \
                                         ({reason}) — matching columns by position is unsafe, so \
                                         changing columns again will not recover it. {}",
                                        sc.names.len(),
                                        mysql_recovery_text(changelog),
                                    )));
                                }
                                Some(LiveColState::LegacyFallback) | None => {
                                    if let Err(msg) = check_mysql_table_map_cols_with_mode(
                                        &q,
                                        map.cols.len(),
                                        &sc.names,
                                        sess.col_states.get(&q),
                                        sess.dest_user_cols.get(&q).map(Vec::as_slice),
                                        sess.ddl_seen_in_stream.contains(&q),
                                        changelog,
                                    ) {
                                        sess.note_refused(&q);
                                        return Err(Error::InvalidInput(msg));
                                    }
                                }
                            }
                            for (i, c) in map.cols.iter().enumerate() {
                                if let Some((expected, real)) = sc.kinds.get(i).copied().flatten() {
                                    let got = crate::wire::mybinlog::event_real_type(c);
                                    let real_ok = real.is_none_or(|r| got == r);
                                    if expected != c.kind || !real_ok {
                                        sess.note_refused(&q);
                                        return Err(Error::InvalidInput(format!(
                                            "log_based: {q} column {i} ({}) is type 0x{expected:02x} \
                                             in the source catalog, but the binlog events in this \
                                             window describe it as 0x{:02x} — the table was altered \
                                             while these changes were being written, so the event \
                                             and the catalog describe different shapes of it. \
                                             Matching them by position across that gap is silent, \
                                             wrong corruption; apitap refuses instead of guessing, \
                                             and changing columns again will not recover it. \
                                             Recovery: clear this table's apitap state on the \
                                             destination and re-run (or run Resync), which bootstraps \
                                             it from the schema it has now.",
                                            sc.names.get(i).map(String::as_str).unwrap_or("?"),
                                            c.kind
                                        )));
                                    }
                                }
                            }
                            for (i, c) in map.cols.iter_mut().enumerate() {
                                c.unsigned = sc.unsigned.get(i).copied().unwrap_or(false);
                                c.binary = sc.binaries.get(i).copied().unwrap_or(false);
                                c.labels = sc.labels.get(i).cloned().flatten();
                            }
                            stamp_table_map_charsets(
                                sess,
                                pool,
                                &q,
                                &mut map,
                                &sc.names,
                                &sc.charsets,
                                changelog,
                            )
                            .await?;
                            if map.cols.len() < sc.names.len() {
                                // Pre-ALTER ADD COLUMN events in the backlog: prefix 0..map.cols.len()
                                // matched our tracked column order and every catalog type above.
                                // Require all PK columns to sit inside this prefix and build a
                                // matching prefix layout; the subsequent DDL QUERY event will cut
                                // the window and refresh the full layout.
                                let keys = sess.tracked.get(&q).ok_or_else(|| {
                                    Error::Transfer(format!("log_based: {q} is not tracked"))
                                })?;
                                let psc = sc.prefix(map.cols.len());
                                let pl = Arc::new(Layout::from_mysql(&q, &psc, keys).map_err(|_| {
                                    sess.note_refused(&q);
                                    Error::InvalidInput(format!(
                                        "log_based: {q} has {} columns in the source catalog \
                                         but the binlog events in this window describe {} and do not \
                                         cover the primary key ({}) — changing columns again will not \
                                         recover it. Clear this table's apitap state (or run Resync) \
                                         to bootstrap from its current schema.",
                                        sc.names.len(),
                                        map.cols.len(),
                                        keys.join(", ")
                                    ))
                                })?);
                                custom_layout = Some(pl);
                            }
                        }
                    }
                    // Registered only with its layout: a rows event can only
                    // decode against a map, so every op of a table reaches
                    // `drain_tx` with a layout for it.
                    let layout = if let Some(pl) = custom_layout {
                        sess.layouts.insert(q.clone(), pl.clone());
                        pl
                    } else {
                        if sess
                            .layouts
                            .get(&q)
                            .is_some_and(|l| l.cols().len() != map.cols.len())
                        {
                            sess.layouts.remove(&q);
                        }
                        layout_for(sess, pool, &q).await?
                    };
                    let pk_mask: Arc<Vec<bool>> = Arc::new(
                        (0..layout.cols().len())
                            .map(|i| layout.key_idx().contains(&i))
                            .collect(),
                    );
                    let raw_plan = if sess.raw_binlog && !force_named_decode {
                        bl::BinlogRawPlan::new(&map.cols, layout.key_idx()).map(Arc::new)
                    } else {
                        None
                    };
                    let qname: Arc<str> = Arc::from(q.as_str());
                    let slot = sess.slot_for(&qname);
                    sess.st.maps.insert(map.table_id, map);
                    tx_table_maps.record(table_id, TxTableMapKind::Tracked(q.clone()));
                    sess.map_cache.insert(
                        table_id,
                        CachedTableMap {
                            raw: body.to_vec(),
                            tracked: Some(TrackedTableMap {
                                qname,
                                slot,
                                layout,
                                pk_mask,
                                raw_plan,
                            }),
                        },
                    );
                } else {
                    sess.st.maps.remove(&map.table_id);
                    tx_table_maps.record(table_id, TxTableMapKind::Untracked);
                    sess.map_cache.insert(
                        table_id,
                        CachedTableMap {
                            raw: body.to_vec(),
                            tracked: None,
                        },
                    );
                }
            }
            bl::TYPE_PARTIAL_UPDATE_ROWS => {
                let ev_pos = effective_event_pos(&sess.file, h.log_pos, tx_start_pos);
                tx_table_maps.check_ev39(
                    sess.is_mariadb,
                    sess.fde_ev39_post_header_len,
                    body,
                    &sess.member_floors,
                    ev_pos,
                )?;
                continue;
            }
            t if bl::is_rows(t) => {
                // Cheap skip for untracked tables: the TABLE_MAP was never
                // registered, so there is nothing to decode against.
                let table_id = rows_table_id(body)?;
                let Some(map) = sess.st.maps.get(&table_id) else {
                    continue;
                };
                let Some(tm) = sess
                    .map_cache
                    .get(&table_id)
                    .and_then(|c| c.tracked.as_ref())
                else {
                    continue;
                };
                tx_ncols.insert(tm.qname.to_string(), tm.layout.cols().len());
                let op_kind = bl::row_op(t)?;
                // Event-level zero-copy fast path for ClickHouse replica mode:
                // buffer raw `ROWS` event Bytes (~150 rows per entry!) until
                // commit, then decode in parallel across cores straight into
                // `Collapser::*_i64` without per-row `tx_buf` / `tx_charge_seen`
                // or `before_img` Tuple allocations.
                let use_raw_tx = !changelog
                    && !sess.keep_old
                    && sess.raw_binlog
                    && tx_buf.is_empty()
                    && tx_spill.is_none()
                    && tm.raw_plan.is_some();
                if use_raw_tx {
                    const RAW_ROW_COLLAPSE_BYTES: usize = 192;
                    let plan = tm.raw_plan.as_ref().unwrap().clone();
                    // Calibrate bytes-per-row on the first bulk event (>= 2 KiB)
                    // and periodically every 256 events so `raw_tx` accurately
                    // prices both pinned `MyWire` bytes AND per-row `Collapser`
                    // commit overhead (map_i64 + upserts + finish Vec<Tuple>).
                    if (raw_tx_bpr == 0 && body.len() >= 2048)
                        || (raw_tx.len() & 255) == 16
                    {
                        if let Some((rows, payload)) = bl::count_raw_rows(body, t, &plan) {
                            if payload > 0 {
                                let bpr = (payload / rows.max(1)).max(1);
                                raw_tx_bpr = if raw_tx_bpr == 0 {
                                    bpr
                                } else {
                                    raw_tx_bpr.min(bpr)
                                };
                                raw_tx_bytes = raw_tx_raw_bytes
                                    .saturating_add(
                                        raw_tx
                                            .len()
                                            .saturating_mul(std::mem::size_of::<RawTxEvent>()),
                                    )
                                    .saturating_add(
                                        (raw_tx_body_bytes / raw_tx_bpr)
                                            .saturating_mul(RAW_ROW_COLLAPSE_BYTES),
                                    );
                            }
                        }
                    }
                    let min_bpr = if op_kind == bl::RowOp::Update { 10 } else { 5 };
                    let bpr_eff = if raw_tx_bpr > 0 { raw_tx_bpr } else { min_bpr };
                    let est_rows = (body.len() / bpr_eff).max(1);
                    let ev_charge = raw
                        .len()
                        .saturating_add(std::mem::size_of::<RawTxEvent>())
                        .saturating_add(est_rows.saturating_mul(RAW_ROW_COLLAPSE_BYTES));
                    let raw_tx_cap = if let Some(env_cap) = explicit_tx_cap {
                        env_cap
                    } else if let Some(cap) = dyn_cap {
                        let inflight_now = inflight_apply_bytes
                            .map_or(0, |a| a.load(std::sync::atomic::Ordering::Acquire));
                        let cur_live: usize =
                            collapsers.values().map(|c| c.live_ram_bytes()).sum();
                        let room = cap.saturating_sub(inflight_now).saturating_sub(cur_live);
                        let cap_eff = if cage.is_some_and(|c| c <= (512 << 20)) {
                            (room * 3 / 4).min(max_buf_bytes.saturating_mul(2))
                        } else {
                            room * 3 / 4
                        };
                        cap_eff.max(1 << 20)
                    } else {
                        tx_limit.limit
                    };
                    if raw_tx_bytes.saturating_add(ev_charge) <= raw_tx_cap {
                        raw_tx_bytes = raw_tx_bytes.saturating_add(ev_charge);
                        raw_tx_raw_bytes = raw_tx_raw_bytes.saturating_add(raw.len());
                        raw_tx_body_bytes = raw_tx_body_bytes.saturating_add(body.len());
                        raw_tx.push(RawTxEvent {
                            slot: tm.slot,
                            table_id,
                            kind: t,
                            body_len: body.len() as u32,
                            raw,
                            plan,
                            pk_mask: tm.pk_mask.clone(),
                        });
                        continue;
                    }
                    // Giant single transaction past `tx_limit`: stream buffered
                    // raw events directly to `SpillFile` one event at a time
                    // (releasing each `MyWire` buffer immediately, never
                    // materializing a second giant `tx_buf` in RAM).
                    spill_raw_tx(
                        &mut raw_tx,
                        &sess.st.maps,
                        &sess.slot_names,
                        &mut tx_spill,
                    )?;
                    raw_tx_bytes = 0;
                    raw_tx_raw_bytes = 0;
                    raw_tx_body_bytes = 0;
                    raw_tx_bpr = 0;
                    tx_bytes = 0;
                    tx_win = 0;
                } else if !raw_tx.is_empty() {
                    // Mixed transaction (a non-raw_plan table joined after raw
                    // events): materialize `raw_tx` first to preserve exact order.
                    materialize_raw_tx_into_buf(
                        &mut raw_tx,
                        &sess.st.maps,
                        &mut tx_buf,
                        &mut buf_bytes,
                        &mut tx_win,
                    )?;
                    tx_bytes += raw_tx_bytes;
                    raw_tx_bytes = 0;
                    raw_tx_raw_bytes = 0;
                    raw_tx_body_bytes = 0;
                    raw_tx_bpr = 0;
                }
                let old_keep = (!changelog && !sess.keep_old).then_some(tm.pk_mask.as_slice());
                let ev = bl::parse_rows_filtered(body, t, map, old_keep)?;
                if tx_buf.is_empty() {
                    tx_bytes = 0;
                    tx_win = 0;
                }
                let before = buf_bytes;
                let first = tx_buf.len();
                let key_idx = Some(tm.layout.key_idx());
                let tslot = tm.slot;
                // Charge the ONE shared event arena once (not once per row!).
                buf_bytes += ev.arena_bytes;
                tx_buf.reserve(ev.rows.len());
                for (before_img, after) in ev.rows {
                    match op_kind {
                        bl::RowOp::Insert => {
                            let new = after.ok_or_else(|| {
                                Error::Transfer("mysql binlog: insert without image".into())
                            })?;
                            buf_bytes += tuple_meta_bytes(&new);
                            tx_buf.push((tslot, TxOp::Insert(new)));
                        }
                        bl::RowOp::Update => {
                            let new = after.ok_or_else(|| {
                                Error::Transfer("mysql binlog: update without after-image".into())
                            })?;
                            buf_bytes += tuple_meta_bytes(&new)
                                + before_img.as_ref().map_or(0, tuple_meta_bytes);
                            tx_buf.push((tslot, TxOp::Update(before_img, new)));
                        }
                        bl::RowOp::Delete => {
                            let old = before_img.ok_or_else(|| {
                                Error::Transfer("mysql binlog: delete without image".into())
                            })?;
                            buf_bytes += tuple_meta_bytes(&old);
                            tx_buf.push((tslot, TxOp::Delete(old)));
                        }
                    }
                }
                tx_win += buf_bytes - before;
                let first_tuple = tx_buf.get(first).and_then(|(_, op)| match op {
                    TxOp::Insert(t) | TxOp::Delete(t) => Some(t),
                    TxOp::Update(o, n) => o.as_ref().or(Some(n)),
                    TxOp::Truncate => None,
                });
                tx_bytes += tx_buf[first..]
                    .iter()
                    .enumerate()
                    .map(|(idx, (_, op))| {
                        tx_charge_seen(
                            op,
                            changelog,
                            sess.keep_old,
                            key_idx,
                            if idx == 0 { None } else { first_tuple },
                        )
                    })
                    .sum::<usize>();
                let eff_tx_limit = if !changelog && tx_spill.is_some() {
                    tx_limit.limit.min(8 << 20)
                } else {
                    tx_limit.limit
                };
                if tx_bytes > eff_tx_limit {
                    if changelog {
                        return Err(crate::logbased::drain::tx_too_big(
                            &tm.qname, tx_bytes, &tx_limit,
                        ));
                    }
                    spill_tx(&mut tx_buf, &sess.slot_names, &mut tx_spill)?;
                    buf_bytes = buf_bytes.saturating_sub(tx_win);
                    tx_bytes = 0;
                    tx_win = 0;
                }
            }
            bl::TYPE_QUERY => {
                if bl::is_begin_query(body) {
                    tx_buf.clear();
                    raw_tx.clear();
                    raw_tx_bytes = 0;
                    raw_tx_raw_bytes = 0;
                    raw_tx_body_bytes = 0;
                    raw_tx_bpr = 0;
                    tx_spill = None;
                    tx_ncols.clear();
                    tx_table_maps.clear();
                    if h.log_pos > 0 {
                        tx_start_pos = Some(pack_pos(&sess.file, h.log_pos));
                    } else if !in_tx {
                        tx_start_pos = None;
                    }
                    in_tx = true;
                    continue;
                }
                let (db, sql) = bl::parse_query(body)?;
                let head = sql.trim_start();
                let verb = query_verb(head);
                if verb == QueryVerb::Begin {
                    // Transaction opens: anything buffered from a torn
                    // previous attempt is stale.
                    tx_buf.clear();
                    raw_tx.clear();
                    raw_tx_bytes = 0;
                    raw_tx_raw_bytes = 0;
                    raw_tx_body_bytes = 0;
                    raw_tx_bpr = 0;
                    tx_spill = None;
                    tx_ncols.clear();
                    tx_table_maps.clear();
                    if h.log_pos > 0 {
                        tx_start_pos = Some(pack_pos(&sess.file, h.log_pos));
                    } else if !in_tx {
                        tx_start_pos = None;
                    }
                    in_tx = true;
                } else if verb == QueryVerb::Rollback {
                    // The transaction never happened. Left in the buffer, its
                    // rows were applied by whatever drained next — a DDL's
                    // implicit commit (MASTER M-39).
                    tx_buf.clear();
                    raw_tx.clear();
                    raw_tx_bytes = 0;
                    raw_tx_raw_bytes = 0;
                    raw_tx_body_bytes = 0;
                    raw_tx_bpr = 0;
                    tx_spill = None;
                    tx_ncols.clear();
                    tx_table_maps.clear();
                    in_tx = false;
                    tx_start_pos = None;
                } else if verb == QueryVerb::RollbackTo {
                    // Which of the buffered rows the savepoint undid is not in
                    // the event. Guessing either way is wrong data, so a
                    // partial rollback over tracked changes stops the run.
                    if !tx_buf.is_empty() || !raw_tx.is_empty() || tx_spill.is_some() {
                        return Err(Error::Transfer(format!(
                            "binlog: a transaction touching a tracked table rolled back \
                             to a savepoint ({head:?}) at {}:{} — the binlog does not say \
                             which of its rows the savepoint undid, so it cannot be \
                             replicated faithfully. Re-bootstrap the table (clear its \
                             _apitap_state row), and avoid ROLLBACK TO SAVEPOINT in \
                             transactions that mix non-transactional tables",
                            sess.file, h.log_pos
                        )));
                    }
                } else if verb == QueryVerb::Dml {
                    // A session with binlog_format=STATEMENT or MIXED writes
                    // its DML as statement text: no rows event, no values.
                    // Ignored, those rows vanished from the destination
                    // (MASTER M-38). A statement naming a tracked table is
                    // refused; one that names none is not ours.
                    if let Some(t) = names_tracked(head, &db, &sess.tracked) {
                        return Err(Error::Transfer(format!(
                            "binlog: a change to the tracked table {t} was written as \
                             statement text ({}) at {}:{}, not as row events — a \
                             session ran with binlog_format=STATEMENT or MIXED. Its \
                             rows cannot be read from the binlog. Make every writer \
                             use ROW (SET GLOBAL binlog_format='ROW', and reconnect \
                             the sessions), then re-bootstrap {t} (clear its \
                             _apitap_state row)",
                            crate::sink::char_excerpt(head, 120),
                            sess.file,
                            h.log_pos
                        )));
                    }
                } else if verb == QueryVerb::Commit {
                    // A non-transactional engine (MyISAM, Aria, MEMORY) commits
                    // with an explicit `COMMIT` QUERY event and no XID: the
                    // buffered ops are real and the watermark advances past this
                    // event, exactly as for TYPE_XID. Without this arm MariaDB's
                    // next GTID event cleared the buffer before it was drained
                    // (the rows vanished silently) and MySQL held them until the
                    // next XID (system review 2026-10-07, R1).
                    tx_table_maps.clear();
                    let commit_pos =
                        resolve_commit_pos(&sess.file, h.log_pos, tx_start_pos, end_mark)?;
                    if let Some((f, names)) = tx_spill.take() {
                        // Spilled (A2): it replays from the next window on, in
                        // chunks; this window ends at the previous commit.
                        let tail: Vec<_> = tx_buf
                            .drain(..)
                            .map(|(s, op)| (sess.slot_names[s as usize].clone(), op))
                            .collect();
                        sess.replay = Some(MyReplay {
                            file: Some(f.into_reader()?),
                            tail: tail.into_iter(),
                            names,
                            commit: commit_pos,
                            k: 0,
                            ncols: std::mem::take(&mut tx_ncols),
                        });
                        tx_start_pos = None;
                        hit_budget = true;
                        break;
                    }
                    if !raw_tx.is_empty() {
                        drain_raw_tx(
                            &mut raw_tx,
                            &sess.slot_names,
                            &sess.st.maps,
                            &sess.layouts,
                            &mut collapsers,
                            commit_pos,
                            &mut buf_bytes,
                        )?;
                        raw_tx_bytes = 0;
                        raw_tx_raw_bytes = 0;
                        raw_tx_body_bytes = 0;
                        raw_tx_bpr = 0;
                    }
                    drain_tx(
                        &mut tx_buf,
                        &sess.slot_names,
                        changelog,
                        sess.keep_old,
                        &sess.layouts,
                        &mut changelogs,
                        &mut collapsers,
                        commit_pos,
                    )?;
                    for (t, n) in tx_ncols.drain() {
                        window_last_applied_ncols.insert(t, n);
                    }
                    in_tx = false;
                    tx_start_pos = None;
                    if commit_pos > end_mark {
                        end_mark = commit_pos;
                    }
                    if end_mark >= stop_line {
                        w.set_binlog_catching_up(false);
                        break;
                    }
                    let window_full = mysql_check_window_full(
                        use_live_ram,
                        dyn_cap,
                        inflight_apply_bytes,
                        max_buf_bytes,
                        buf_bytes,
                        cage,
                        &mut commits_in_window,
                        &mut last_rss_check_bytes,
                        &mut collapsers,
                    );
                    if window_full {
                        hit_budget = true;
                        break;
                    }
                } else if verb == QueryVerb::Ddl {
                    tx_table_maps.clear();
                    let ddl_pos_opt = effective_event_pos(&sess.file, h.log_pos, tx_start_pos);
                    let ddl_pos = ddl_pos_opt.unwrap_or(end_mark).max(end_mark);
                    // A DDL that removes rows without row events (D13): the
                    // destination cannot follow it, so the run stops before
                    // anything of it is applied, naming the fix.
                    for (t, what) in data_ddl(head, &db) {
                        // `db.*` (DROP DATABASE) is every tracked table in db.
                        let hit = |k: &&String| match t.strip_suffix(".*") {
                            Some(d) => k
                                .split_once('.')
                                .is_some_and(|(kd, _)| kd.eq_ignore_ascii_case(d)),
                            None => k.eq_ignore_ascii_case(&t),
                        };
                        let Some(q) = sess.tracked.keys().find(hit) else {
                            continue;
                        };
                        if should_skip_by_member_floor(&sess.member_floors, q, ddl_pos_opt) {
                            continue;
                        }
                        return Err(Error::Transfer(format!(
                            "binlog: {what} on the tracked table {q} ({}) at {}:{} \
                             removes or swaps rows without row events, so the \
                             destination cannot follow it and would keep rows the \
                             source no longer has. Re-bootstrap {q} (clear its \
                             _apitap_state row) to copy it fresh{}",
                            crate::sink::char_excerpt(head, 120),
                            sess.file,
                            h.log_pos,
                            if what == "RENAME TABLE" {
                                ". An online schema change's cut-over (gh-ost, \
                                 pt-online-schema-change) is such a rename: \
                                 re-bootstrap after each one"
                            } else {
                                ""
                            }
                        )));
                    }
                    // Anything already buffered belongs to the transaction this
                    // DDL implicitly committed, so it lands FIRST, under the
                    // layouts it was decoded against.
                    if tx_spill.is_some() {
                        // Its head is on disk and would replay after this DDL
                        // dropped the layouts it was decoded against.
                        return Err(Error::Transfer(format!(
                            "binlog: a transaction past APITAP_TX_BUF_BYTES ({} MiB) was \
                             committed implicitly by a DDL ({}) at {}:{} — its spilled rows \
                             cannot replay under the layouts the DDL changes. Raise \
                             APITAP_TX_BUF_BYTES so it fits in memory, or COMMIT before the DDL \
                             on the source",
                            tx_limit.limit >> 20,
                            crate::sink::char_excerpt(head, 120),
                            sess.file,
                            h.log_pos
                        )));
                    }
                    if !raw_tx.is_empty() {
                        drain_raw_tx(
                            &mut raw_tx,
                            &sess.slot_names,
                            &sess.st.maps,
                            &sess.layouts,
                            &mut collapsers,
                            ddl_pos,
                            &mut buf_bytes,
                        )?;
                        raw_tx_bytes = 0;
                        raw_tx_raw_bytes = 0;
                        raw_tx_body_bytes = 0;
                        raw_tx_bpr = 0;
                    }
                    drain_tx(
                        &mut tx_buf,
                        &sess.slot_names,
                        changelog,
                        sess.keep_old,
                        &sess.layouts,
                        &mut changelogs,
                        &mut collapsers,
                        ddl_pos,
                    )?;
                    for (t, n) in tx_ncols.drain() {
                        window_last_applied_ncols.insert(t, n);
                    }
                    // The implicit commit is a transaction boundary too.
                    in_tx = false;
                    tx_start_pos = None;
                    // B204: Replay ALTER TABLE strictly left-to-right onto
                    // per-table `live_cols` so multi-ALTER sequences are caught
                    // fail-closed, while clearly non-column ALTERs (indexes,
                    // partitions, engine, comments, AUTO_INCREMENT, ALGORITHM/LOCK)
                    // never interrupt healthy pipelines.
                    let tracked_keys: Vec<String> = sess.tracked.keys().cloned().collect();
                    match crate::logbased::myalter::parse_mysql_alter_table(head, &db) {
                        crate::logbased::myalter::AlterParseResult::Parsed { target, actions } => {
                            let matched = tracked_keys
                                .iter()
                                .find(|k| *k == &target)
                                .or_else(|| {
                                    tracked_keys
                                        .iter()
                                        .find(|k| k.eq_ignore_ascii_case(&target))
                                })
                                .cloned();
                            if let Some(q) = matched {
                                if !should_skip_by_member_floor(
                                    &sess.member_floors,
                                    &q,
                                    ddl_pos_opt,
                                ) {
                                    match actions {
                                        crate::logbased::myalter::AlterActions::NoColumnChange => {
                                            // Non-column ALTER: keep col_proofs and live_cols intact.
                                        }
                                        crate::logbased::myalter::AlterActions::ColumnOps(ops) => {
                                            // On non-changelog CDC pipelines, refuse column renames
                                            // and DROP+readd so previously copied destination rows
                                            // do not silently read NULL under the renamed column or
                                            // retain stale pre-DROP values. On `changelog` pipelines
                                            // normal renames keep historical rows intact without
                                            // forcing Resync all, EXCEPT when `old_name` still
                                            // exists in the live source catalog (column swap or
                                            // RENAME a TO b followed by ADD COLUMN a), which agent
                                            // B233 PII checks cannot detect because `a` is not
                                            // missing from the source schema.
                                            let exact_before: Option<&[String]> =
                                                match sess.live_cols.get(&q) {
                                                    Some(LiveColState::Exact(c)) => Some(c.as_slice()),
                                                    _ => None,
                                                };
                                            // For CDC on case-sensitive destinations (ClickHouse,
                                            // Postgres), a case-only rename (`Email` -> `email`,
                                            // including `CHANGE email email` or `MODIFY COLUMN EMAIL`
                                            // (B237) when the prior column was `email`) creates a
                                            // distinct column at the destination and must be refused.
                                            // When `exact_before` is absent (legacy fallback), check
                                            // `dest_user_cols` so prior destination casing is still caught.
                                            let cdc_case_sensitive =
                                                !changelog && sess.dest_case_sensitive;
                                            let dest_fallback: Option<&[String]> = sess
                                                .dest_user_cols
                                                .get(&q)
                                                .map(Vec::as_slice);
                                            let renamed_pairs = collect_mysql_renamed_pairs(
                                                &ops,
                                                exact_before,
                                                dest_fallback,
                                                cdc_case_sensitive,
                                            );
                                            if !changelog {
                                                if let Some(&(old_n, new_n)) = renamed_pairs.first() {
                                                    sess.note_refused_rename(
                                                        &q,
                                                        Some((old_n.to_string(), new_n.to_string())),
                                                    );
                                                    return Err(Error::InvalidInput(
                                                        mysql_renamed_error(&q, old_n, new_n, changelog),
                                                    ));
                                                }
                                            }
                                            let dropped_names =
                                                collect_mysql_dropped_names(&ops, exact_before);
                                            let need_live_schema = (changelog && !renamed_pairs.is_empty())
                                                || !dropped_names.is_empty();
                                            if need_live_schema {
                                                if let Some((db_n, bare_n)) = q.split_once('.') {
                                                    // Always read the live source catalog here:
                                                    // `sess.st.schemas` was seeded during
                                                    // `resolve()` before `master_position`, so
                                                    // a plain `DROP COLUMN` in that gap still
                                                    // appears in the cached schema and would be
                                                    // falsely rejected as drop-and-readd.
                                                    // Transient `fetch_schema` errors return
                                                    // without calling `note_refused`, so they
                                                    // retry rather than latching refusal.
                                                    let sc = fetch_schema(pool, db_n, bare_n).await?;
                                                    if changelog {
                                                        // Changelog mode: refuse RENAME a TO b when `a`
                                                        // still exists in the live source catalog (column
                                                        // swap or RENAME a TO b followed by ADD COLUMN a).
                                                        for &(old_n, new_n) in &renamed_pairs {
                                                            if sc
                                                                .names
                                                                .iter()
                                                                .any(|c| c.eq_ignore_ascii_case(old_n))
                                                            {
                                                                sess.note_refused_rename(
                                                                    &q,
                                                                    Some((
                                                                        old_n.to_string(),
                                                                        new_n.to_string(),
                                                                    )),
                                                                );
                                                                return Err(Error::InvalidInput(
                                                                    mysql_renamed_error(
                                                                        &q, old_n, new_n, changelog,
                                                                    ),
                                                                ));
                                                            }
                                                        }
                                                    }
                                                    if let Err(msg) = check_mysql_dropped_readd(
                                                        &q,
                                                        &ops,
                                                        exact_before,
                                                        &sc.names,
                                                        changelog,
                                                    ) {
                                                        sess.note_refused(&q);
                                                        return Err(Error::InvalidInput(msg));
                                                    }
                                                }
                                            }
                                            sess.col_proofs.remove(&q);
                                            sess.ddl_seen_in_stream.insert(q.clone());
                                            window_ddl_passed.insert(q.clone());
                                            if ops.iter().any(|op| op.changes_charset()) {
                                                sess.charset_ddl_seen.insert(q.clone());
                                                if crate::logbased::myalter::alter_mentions_latin1(
                                                    head,
                                                ) {
                                                    sess.charset_ddl_latin1_seen.insert(q.clone());
                                                }
                                            }
                                            let all_pos_preserving = ops.iter().all(|op| {
                                                matches!(
                                                    op,
                                                    crate::logbased::myalter::ColOp::Add {
                                                        pos: crate::logbased::myalter::ColPos::End,
                                                        ..
                                                    } | crate::logbased::myalter::ColOp::Modify {
                                                        pos: None,
                                                        ..
                                                    } | crate::logbased::myalter::ColOp::ConvertCharset
                                                ) || matches!(
                                                    op,
                                                    crate::logbased::myalter::ColOp::Change {
                                                        old_name,
                                                        new_name,
                                                        pos: None,
                                                        ..
                                                    } if old_name == new_name
                                                )
                                            });
                                            match sess.live_cols.get_mut(&q) {
                                                Some(LiveColState::Exact(cols)) => {
                                                    if let Err(why) =
                                                        crate::logbased::myalter::apply_col_ops(
                                                            cols, &ops,
                                                        )
                                                    {
                                                        sess.live_cols.insert(
                                                            q,
                                                            LiveColState::Uncertain(why),
                                                        );
                                                    }
                                                }
                                                Some(LiveColState::Uncertain(_)) => {}
                                                Some(LiveColState::LegacyFallback) | None => {
                                                    if !all_pos_preserving {
                                                        sess.live_cols.insert(
                                                            q,
                                                            LiveColState::Uncertain(
                                                                "non-append ALTER arrived before \
                                                                 initial column order was saved"
                                                                    .into(),
                                                            ),
                                                        );
                                                    }
                                                }
                                            }
                                        }
                                        crate::logbased::myalter::AlterActions::Uncertain(why) => {
                                            sess.col_proofs.remove(&q);
                                            sess.ddl_seen_in_stream.insert(q.clone());
                                            window_ddl_passed.insert(q.clone());
                                            sess.live_cols
                                                .insert(q, LiveColState::Uncertain(why));
                                        }
                                    }
                                }
                            }
                        }
                        crate::logbased::myalter::AlterParseResult::UnparseableTarget(why) => {
                            // First try the existing lightweight `alter_target()` extractor:
                            // if it names a specific table, only touch that table (and ignore
                            // completely if it is NOT a tracked table!). Mark all tracked
                            // tables Uncertain only when the target table itself is unreadable.
                            let owned = strip_comments(head);
                            let stmt = strip_leading_noise(&owned);
                            if let Some(target) = alter_target(stmt, &db) {
                                let matched = tracked_keys
                                    .iter()
                                    .find(|k| *k == &target)
                                    .or_else(|| {
                                        tracked_keys
                                            .iter()
                                            .find(|k| k.eq_ignore_ascii_case(&target))
                                    })
                                    .cloned();
                                if let Some(q) = matched {
                                    if !should_skip_by_member_floor(
                                        &sess.member_floors,
                                        &q,
                                        ddl_pos_opt,
                                    ) {
                                        sess.col_proofs.remove(&q);
                                        sess.ddl_seen_in_stream.insert(q.clone());
                                        window_ddl_passed.insert(q.clone());
                                        sess.live_cols
                                            .insert(q, LiveColState::Uncertain(why));
                                    }
                                }
                            } else {
                                sess.col_proofs.clear();
                                for q in &tracked_keys {
                                    if !should_skip_by_member_floor(
                                        &sess.member_floors,
                                        q,
                                        ddl_pos_opt,
                                    ) {
                                        sess.ddl_seen_in_stream.insert(q.clone());
                                        window_ddl_passed.insert(q.clone());
                                        sess.live_cols
                                            .insert(q.clone(), LiveColState::Uncertain(why.clone()));
                                    }
                                }
                            }
                        }
                        crate::logbased::myalter::AlterParseResult::NotAlterTable => {
                            if let Some(q) = apply_ddl_to_col_proofs(
                                &mut sess.col_proofs,
                                head,
                                &db,
                                &tracked_keys,
                                &sess.member_floors,
                                ddl_pos_opt,
                            ) {
                                sess.ddl_seen_in_stream.insert(q.clone());
                                window_ddl_passed.insert(q);
                            }
                        }
                    }
                    // A DDL may change any table's columns, and the QUERY
                    // event's `db` is the session's default database, not
                    // necessarily the altered table's (`ALTER TABLE other.t`),
                    // so every cached layout goes — with the schemas they were
                    // built from, in the same statement, so no layout can
                    // outlive the catalog read it came from. `col_proofs` is
                    // kept separate above so an unrelated table keeps its proof.
                    sess.st.schemas.clear();
                    sess.full_meta_cache.clear();
                    sess.layouts.clear();
                    sess.st.maps.clear();
                    sess.map_cache.clear();
                    tx_table_maps.clear();
                    // …and a TRUNCATE is not only a schema event: it empties the
                    // table, and the destination has to hear about it. MySQL
                    // writes it as a QUERY, so there is no rows event and no XID
                    // — it is DDL, it auto-commits, and it is its own commit
                    // boundary. Apply it here or it is lost, which is exactly
                    // what happened until 0.56.0.
                    // Past the leading comments, as `query_verb` reads it: a
                    // `/* app */ TRUNCATE t` was classed DDL and then not
                    // recognised as a truncate here — skipped silently, the
                    // destination kept the rows (P2).
                    let unc = strip_comments(head);
                    let stmt = strip_leading_noise(&unc);
                    if starts_with_word(stmt, "truncate") {
                        // The statement spells the table as the user typed it;
                        // on a lower_case_table_names=1/2 server `Orders` IS
                        // the tracked `orders`, and the exact lookup skipped
                        // its truncate silently (R19). On a case-sensitive
                        // server they are two tables.
                        let target = match truncate_target(stmt, &db) {
                            Some(t) if !sess.tracked.contains_key(&t) => {
                                let lctn: Option<i64> = sqlx::query_scalar(
                                    "SELECT CAST(@@lower_case_table_names AS SIGNED)",
                                )
                                .fetch_one(pool)
                                .await
                                .ok();
                                match lctn {
                                    Some(n) if n != 0 => Some(
                                        sess.tracked
                                            .keys()
                                            .find(|k| k.eq_ignore_ascii_case(&t))
                                            .cloned()
                                            .unwrap_or(t),
                                    ),
                                    _ => Some(t),
                                }
                            }
                            other => other,
                        };
                        match target {
                            // `sess.tracked` is the authority on what this run
                            // follows. The first draft asked `collapsers` instead
                            // — and those are populated lazily, by the first ROWS
                            // event for a table. A window shaped
                            // `TRUNCATE t; INSERT …` puts the truncate BEFORE any
                            // rows event, so the map was still empty and the
                            // truncate was skipped exactly as before the fix. The
                            // unit test passed; the e2e leg caught it.
                            Some(t) if sess.tracked.contains_key(&t) => {
                                if !should_skip_by_member_floor(
                                    &sess.member_floors,
                                    &t,
                                    ddl_pos_opt,
                                ) {
                                    // The truncate needs the table's layout like any
                                    // op: often it is the table's only event in the
                                    // window, and it carries no columns. 0.56.0 had
                                    // none to give it, and every apply of such a
                                    // window failed for want of a column list.
                                    layout_for(sess, pool, &t).await?;
                                    let qname: Arc<str> = Arc::from(t.as_str());
                                    let slot = sess.slot_for(&qname);
                                    tx_buf.push((slot, TxOp::Truncate));
                                    drain_tx(
                                        &mut tx_buf,
                                        &sess.slot_names,
                                        changelog,
                                        sess.keep_old,
                                        &sess.layouts,
                                        &mut changelogs,
                                        &mut collapsers,
                                        ddl_pos,
                                    )?;
                                }
                            }
                            // A truncate of a table this run does not track is
                            // none of our business.
                            Some(_) => {}
                            // A TRUNCATE we cannot read is refused, not skipped.
                            // Skipping is the bug; a second spelling of it would
                            // be no improvement, and this lane's standing rule is
                            // that an event it does not understand stops the run.
                            None => {
                                return Err(Error::Transfer(format!(
                                    "binlog: a TRUNCATE was seen but its table could not be \
                                     read from the statement: {head:?}. Refusing rather than \
                                     skipping it — a dropped TRUNCATE leaves the destination \
                                     holding rows the source no longer has, silently. Please \
                                     report the statement text."
                                )));
                            }
                        }
                    }
                    // The DDL is its own commit boundary, so a window can end
                    // right after it — and one holding a body must: its bodies
                    // were built with layouts this DDL may just have changed,
                    // and one window never spans a layout change. The next
                    // window starts at the next event, under fresh layouts. At
                    // the stop-line there is no next window to ask for.
                    if let Some(p) = ddl_pos_opt {
                        if p > end_mark {
                            end_mark = p;
                        }
                    }
                    if !collapsers.is_empty() || !changelogs.is_empty() || end_mark >= stop_line {
                        hit_budget = end_mark < stop_line;
                        break;
                    }
                }
            }
            bl::TYPE_XID => {
                tx_table_maps.clear();
                // Commit boundary: the buffered ops become real, and the
                // watermark advances to the position AFTER this event.
                let commit_pos =
                    resolve_commit_pos(&sess.file, h.log_pos, tx_start_pos, end_mark)?;
                if let Some((f, names)) = tx_spill.take() {
                    // Spilled (A2): it replays from the next window on, in
                    // chunks; this window ends at the previous commit.
                    let tail: Vec<_> = tx_buf
                        .drain(..)
                        .map(|(s, op)| (sess.slot_names[s as usize].clone(), op))
                        .collect();
                    sess.replay = Some(MyReplay {
                        file: Some(f.into_reader()?),
                        tail: tail.into_iter(),
                        names,
                        commit: commit_pos,
                        k: 0,
                        ncols: std::mem::take(&mut tx_ncols),
                    });
                    tx_start_pos = None;
                    hit_budget = true;
                    break;
                }
                if !raw_tx.is_empty() {
                    drain_raw_tx(
                        &mut raw_tx,
                        &sess.slot_names,
                        &sess.st.maps,
                        &sess.layouts,
                        &mut collapsers,
                        commit_pos,
                        &mut buf_bytes,
                    )?;
                    raw_tx_bytes = 0;
                    raw_tx_raw_bytes = 0;
                    raw_tx_body_bytes = 0;
                    raw_tx_bpr = 0;
                }
                drain_tx(
                    &mut tx_buf,
                    &sess.slot_names,
                    changelog,
                    sess.keep_old,
                    &sess.layouts,
                    &mut changelogs,
                    &mut collapsers,
                    commit_pos,
                )?;
                for (t, n) in tx_ncols.drain() {
                    window_last_applied_ncols.insert(t, n);
                }
                in_tx = false;
                tx_start_pos = None;
                if commit_pos > end_mark {
                    end_mark = commit_pos;
                }
                if end_mark >= stop_line {
                    w.set_binlog_catching_up(false);
                    break;
                }
                let window_full = mysql_check_window_full(
                    use_live_ram,
                    dyn_cap,
                    inflight_apply_bytes,
                    max_buf_bytes,
                    buf_bytes,
                    cage,
                    &mut commits_in_window,
                    &mut last_rss_check_bytes,
                    &mut collapsers,
                );
                if window_full {
                    hit_budget = true;
                    break;
                }
            }
            t if bl::is_tx_start(t) => {
                // MariaDB opens a transaction with a GTID event — there is no
                // `BEGIN` QUERY event to clear a torn attempt's leftovers.
                tx_buf.clear();
                raw_tx.clear();
                raw_tx_bytes = 0;
                raw_tx_raw_bytes = 0;
                raw_tx_body_bytes = 0;
                raw_tx_bpr = 0;
                tx_spill = None;
                tx_ncols.clear();
                tx_table_maps.clear();
                in_tx = true;
                tx_start_pos = (h.log_pos > 0).then(|| pack_pos(&sess.file, h.log_pos));
            }
            t if bl::skippable(t) => {
                // Heartbeats carry the live position: they let an idle
                // stream reach the stop-line (and the deadline check above).
                if h.log_pos > 0 && tx_buf.is_empty() && raw_tx.is_empty() {
                    let m = pack_pos(&sess.file, h.log_pos);
                    if m > end_mark {
                        end_mark = m;
                    }
                    if end_mark >= stop_line {
                        break;
                    }
                }
            }
            // Anything left is REFUSED, never skipped: the old silent arm is
            // what made MariaDB sources apply zero changes without an error.
            t => return Err(bl::unhandled(t)),
        }
    }

    w.set_binlog_catching_up(false);
    let reached_stop = !hit_budget && end_mark >= stop_line;
    let mut mysql_col_updates = HashMap::new();
    let tracked_keys: Vec<String> = sess.tracked.keys().cloned().collect();
    for q in tracked_keys {
        if sess.member_floors.get(&q).is_some_and(|&fl| end_mark <= fl) {
            continue;
        }
        let ddl_passed = window_ddl_passed.contains(&q);
        let ddl_ever = sess.ddl_seen_in_stream.contains(&q);
        let proof_cols = if reached_stop {
            sess.col_proofs.get(&q).map(Vec::as_slice)
        } else {
            None
        };
        let need_schema = proof_cols.is_none()
            && !sess.st.schemas.contains_key(&q)
            && (ddl_passed
                || (reached_stop
                    && (sess.col_states.get(&q).is_none_or(|s| s.ddl_pending) || ddl_ever)));
        if need_schema {
            if let Some((db, bare)) = q.split_once('.') {
                let sc = fetch_schema(pool, db, bare).await?;
                sess.st.schemas.insert(q.clone(), sc);
            }
        }
        let prev = sess.col_states.get(&q);
        let sc_ref = sess.st.schemas.get(&q);
        let sc_names = sc_ref.map(|s| s.names.as_slice());
        let dcols = sess.dest_user_cols.get(&q).map(Vec::as_slice);
        let applied_ncols = window_last_applied_ncols.get(&q).copied();
        let can_stamp_live_cs =
            !sess.charset_ddl_seen.contains(&q) && (reached_stop || ddl_passed);
        let attach_cs = |st: MyColState| -> Option<MyColState> {
            let n = st.col_count();
            let with_cs = if can_stamp_live_cs
                && n > 0
                && sc_ref.is_some_and(|s| s.charsets.len() >= n)
            {
                st.with_charsets(&sc_ref.unwrap().charsets[..n])
            } else if prev.is_some_and(|p| p.col_count() == n && p.cs.is_some()) {
                st.with_cs_sig(prev.and_then(|p| p.cs.clone()))
            } else {
                st
            };
            (prev != Some(&with_cs)).then_some(with_cs)
        };
        let next_opt = if prev.is_some_and(|st| st.refused) {
            None
        } else if reached_stop && proof_cols.is_some() {
            let proved = proof_cols.unwrap();
            sess.live_cols
                .insert(q.clone(), LiveColState::Exact(proved.to_vec()));
            attach_cs(MyColState::from_cols(proved, false, false))
        } else if let Some(LiveColState::Exact(live)) = sess.live_cols.get(&q) {
            if ddl_passed || applied_ncols.is_some() {
                attach_cs(MyColState::from_cols(live, false, false))
            } else if can_stamp_live_cs
                && prev.is_some_and(|p| {
                    p.cs.is_none()
                        && p.col_count() > 0
                        && sc_ref.is_some_and(|s| s.charsets.len() >= p.col_count())
                })
            {
                let p = prev.unwrap();
                let with_cs = p.with_charsets(&sc_ref.unwrap().charsets[..p.col_count()]);
                (prev != Some(&with_cs)).then_some(with_cs)
            } else {
                None
            }
        } else {
            match next_mysql_col_state(
                prev,
                proof_cols,
                sc_names,
                dcols,
                applied_ncols,
                ddl_passed,
                ddl_ever,
                reached_stop,
            ) {
                Some(next) => attach_cs(next),
                None if can_stamp_live_cs
                    && prev.is_some_and(|p| {
                        !p.refused
                            && p.cs.is_none()
                            && p.col_count() > 0
                            && sc_ref.is_some_and(|s| s.charsets.len() >= p.col_count())
                    }) =>
                {
                    let p = prev.unwrap();
                    let with_cs = p.with_charsets(&sc_ref.unwrap().charsets[..p.col_count()]);
                    (prev != Some(&with_cs)).then_some(with_cs)
                }
                None => None,
            }
        };
        if let Some(next) = next_opt {
            let json = next.to_json();
            sess.col_states.insert(q.clone(), next);
            mysql_col_updates.insert(q, json);
        }
    }
    Ok(DrainOutcome {
        // The MySQL lane is text-native end to end; RowBinary bodies are a
        // Postgres-source feature (P4).
        binary: false,
        bodies: Bodies::seal(changelog, collapsers, changelogs)?,
        id: WindowId::new(start, end_mark),
        hit_budget,
        mysql_col_updates,
    })
}

struct RawTxEvent {
    slot: u32,
    table_id: u64,
    kind: u8,
    body_len: u32,
    raw: bytes::Bytes,
    plan: Arc<bl::BinlogRawPlan>,
    pk_mask: Arc<Vec<bool>>,
}

/// Stream buffered `raw_tx` events directly into the transaction's spill file
/// one event at a time, dropping each event's `MyWire` buffer immediately so
/// spilling a giant single transaction never materializes a second full
/// `tx_buf` in RAM.
fn spill_raw_tx(
    raw_tx: &mut Vec<RawTxEvent>,
    maps: &HashMap<u64, bl::TableMap>,
    slot_names: &[Arc<str>],
    spill: &mut Option<TxSpill>,
) -> Result<()> {
    if spill.is_none() {
        *spill = Some((crate::logbased::spill::SpillFile::create()?, Vec::new()));
    }
    let (f, names) = spill.as_mut().expect("spill just ensured");
    for ev in std::mem::take(raw_tx) {
        let map = maps.get(&ev.table_id).ok_or_else(|| {
            Error::Transfer(format!(
                "mysql binlog: missing table map {} during raw tx spill",
                ev.table_id
            ))
        })?;
        let t = &slot_names[ev.slot as usize];
        let slot = match names.iter().position(|n| n.as_ref() == t.as_ref()) {
            Some(i) => i,
            None => {
                names.push(t.clone());
                names.len() - 1
            }
        };
        let slot = u16::try_from(slot)
            .map_err(|_| Error::Transfer("log_based: one transaction past 65535 tables".into()))?;
        let op_kind = bl::row_op(ev.kind)?;
        let parsed = {
            let body = &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
            bl::parse_rows_filtered(body, ev.kind, map, Some(ev.pk_mask.as_slice()))?
        };
        // Release this event's refcount on the 1 MiB MyWire buffer before
        // writing its rows to disk so RSS drops progressively during spill.
        drop(ev);
        for (before_img, after) in parsed.rows {
            let op = match op_kind {
                bl::RowOp::Insert => {
                    let new = after.ok_or_else(|| {
                        Error::Transfer("mysql binlog: insert without image".into())
                    })?;
                    TxOp::Insert(new)
                }
                bl::RowOp::Update => {
                    let new = after.ok_or_else(|| {
                        Error::Transfer("mysql binlog: update without after-image".into())
                    })?;
                    TxOp::Update(before_img, new)
                }
                bl::RowOp::Delete => {
                    let old = before_img.ok_or_else(|| {
                        Error::Transfer("mysql binlog: delete without image".into())
                    })?;
                    TxOp::Delete(old)
                }
            };
            f.push(slot, &to_stream(op), 0)?;
        }
    }
    Ok(())
}

fn materialize_raw_tx_into_buf(
    raw_tx: &mut Vec<RawTxEvent>,
    maps: &HashMap<u64, bl::TableMap>,
    tx_buf: &mut Vec<(u32, TxOp)>,
    buf_bytes: &mut usize,
    tx_win: &mut usize,
) -> Result<()> {
    let before = *buf_bytes;
    for ev in raw_tx.drain(..) {
        let map = maps.get(&ev.table_id).ok_or_else(|| {
            Error::Transfer(format!(
                "mysql binlog: missing table map {} during raw tx fallback",
                ev.table_id
            ))
        })?;
        let body = &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
        let op_kind = bl::row_op(ev.kind)?;
        let parsed = bl::parse_rows_filtered(body, ev.kind, map, Some(ev.pk_mask.as_slice()))?;
        *buf_bytes += parsed.arena_bytes;
        tx_buf.reserve(parsed.rows.len());
        for (before_img, after) in parsed.rows {
            match op_kind {
                bl::RowOp::Insert => {
                    let new = after.ok_or_else(|| {
                        Error::Transfer("mysql binlog: insert without image".into())
                    })?;
                    *buf_bytes += tuple_meta_bytes(&new);
                    tx_buf.push((ev.slot, TxOp::Insert(new)));
                }
                bl::RowOp::Update => {
                    let new = after.ok_or_else(|| {
                        Error::Transfer("mysql binlog: update without after-image".into())
                    })?;
                    *buf_bytes += tuple_meta_bytes(&new)
                        + before_img.as_ref().map_or(0, tuple_meta_bytes);
                    tx_buf.push((ev.slot, TxOp::Update(before_img, new)));
                }
                bl::RowOp::Delete => {
                    let old = before_img.ok_or_else(|| {
                        Error::Transfer("mysql binlog: delete without image".into())
                    })?;
                    *buf_bytes += tuple_meta_bytes(&old);
                    tx_buf.push((ev.slot, TxOp::Delete(old)));
                }
            }
        }
    }
    *tx_win += *buf_bytes - before;
    Ok(())
}

/// Fold one decoded raw binlog ROWS event into `collapsers`, copying only
/// surviving after-images into `Collapser`'s compact 256 KiB `TupleSlab` (so
/// `ev.raw` and its dead `before_img` bytes drop immediately) and falling back
/// to `parse_rows_filtered` when `parse_rows_raw_idx` returned `None`.
#[allow(clippy::too_many_arguments)]
fn fold_raw_tx_event(
    ev: RawTxEvent,
    res: Result<Option<Vec<bl::RawRowIdxOp>>>,
    reserve_est: usize,
    cur_slot: &mut Option<u32>,
    slot_names: &[Arc<str>],
    maps: &HashMap<u64, bl::TableMap>,
    layouts: &HashMap<String, Arc<Layout>>,
    collapsers: &mut HashMap<String, Collapser>,
    pos: u64,
    buf_bytes: &mut usize,
) -> Result<()> {
    let table = &slot_names[ev.slot as usize];
    if *cur_slot != Some(ev.slot) {
        if !collapsers.contains_key(table.as_ref()) {
            let l = layouts.get(table.as_ref()).cloned().ok_or_else(|| {
                Error::Transfer(format!(
                    "log_based: no column layout for {table} — decoder invariant broken"
                ))
            })?;
            let mut c = Collapser::new(l);
            if reserve_est > 0 {
                c.reserve_hint_i64(reserve_est);
            }
            collapsers.insert(table.to_string(), c);
        }
        *cur_slot = Some(ev.slot);
    }
    let c = collapsers
        .get_mut(table.as_ref())
        .expect("collapser just ensured");
    c.at(pos);
    let body = &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
    match res? {
        Some(ops) => {
            *buf_bytes += ev.body_len as usize + ops.len() * 48;
            let plan_id = c.intern_binlog_plan(&ev.plan);
            for op in ops {
                match op {
                    bl::RawRowIdxOp::Insert {
                        pk,
                        off,
                        len,
                        pk_rel,
                    } => {
                        let slice = &body[off as usize..(off + len) as usize];
                        c.upsert_binlog_raw_i64(pk, slice, pk_rel, plan_id);
                    }
                    bl::RawRowIdxOp::UpdateSame {
                        pk,
                        off,
                        len,
                        pk_rel,
                    } => {
                        let slice = &body[off as usize..(off + len) as usize];
                        c.upsert_binlog_raw_i64(pk, slice, pk_rel, plan_id);
                    }
                    bl::RawRowIdxOp::Rekey {
                        old_pk,
                        new_pk,
                        off,
                        len,
                        pk_rel,
                    } => {
                        let slice = &body[off as usize..(off + len) as usize];
                        c.rekey_binlog_raw_i64(old_pk, new_pk, slice, pk_rel, plan_id);
                    }
                    bl::RawRowIdxOp::Delete(pk) => c.delete_i64(pk),
                }
            }
        }
        None => {
            // Fallback for partial-bitmap, NULL PK, or UNSIGNED BIGINT > i64::MAX.
            let map = maps.get(&ev.table_id).ok_or_else(|| {
                Error::Transfer(format!(
                    "mysql binlog: missing table map {} during raw tx fallback",
                    ev.table_id
                ))
            })?;
            let op_kind = bl::row_op(ev.kind)?;
            let parsed =
                bl::parse_rows_filtered(body, ev.kind, map, Some(ev.pk_mask.as_slice()))?;
            *buf_bytes += parsed.arena_bytes;
            for (before_img, after) in parsed.rows {
                match op_kind {
                    bl::RowOp::Insert => {
                        let new = after.ok_or_else(|| {
                            Error::Transfer("mysql binlog: insert without image".into())
                        })?;
                        *buf_bytes += tuple_meta_bytes(&new);
                        c.insert(new)?;
                    }
                    bl::RowOp::Update => {
                        let new = after.ok_or_else(|| {
                            Error::Transfer("mysql binlog: update without after-image".into())
                        })?;
                        *buf_bytes += tuple_meta_bytes(&new)
                            + before_img.as_ref().map_or(0, tuple_meta_bytes);
                        c.update(before_img.as_ref(), new)?;
                    }
                    bl::RowOp::Delete => {
                        let old = before_img.ok_or_else(|| {
                            Error::Transfer("mysql binlog: delete without image".into())
                        })?;
                        *buf_bytes += tuple_meta_bytes(&old);
                        c.delete(&old)?;
                    }
                }
            }
        }
    }
    Ok(())
}

type RawDecodeOut = Vec<Result<Option<Vec<bl::RawRowIdxOp>>>>;
type RawDecodeJob = (Arc<Vec<RawTxEvent>>, std::ops::Range<usize>);

/// Lazy persistent 3-worker pool for multi-core raw binlog ROWS event decoding:
/// initialized ONLY on containers with `>= 1.75` cores (zero threads / zero RAM
/// on `0.5c / 256m`). Eliminates `120+` `pthread_create` + `mmap(2 MiB)` +
/// `munmap(2 MiB)` syscalls per run from per-commit `std::thread::scope`.
struct RawDecodePool {
    workers: Vec<(
        std::sync::mpsc::SyncSender<RawDecodeJob>,
        std::sync::mpsc::Receiver<RawDecodeOut>,
    )>,
}

impl RawDecodePool {
    fn new(n_bg: usize) -> Self {
        let mut workers = Vec::with_capacity(n_bg);
        for idx in 0..n_bg {
            let (job_tx, job_rx) = std::sync::mpsc::sync_channel::<RawDecodeJob>(1);
            let (res_tx, res_rx) = std::sync::mpsc::sync_channel::<RawDecodeOut>(1);
            let _ = std::thread::Builder::new()
                .name(format!("apitap-mybinlog-{idx}"))
                .spawn(move || {
                    while let Ok((events, range)) = job_rx.recv() {
                        let out: RawDecodeOut = events[range]
                            .iter()
                            .map(|ev| {
                                let body =
                                    &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
                                bl::parse_rows_raw_idx(body, ev.kind, &ev.plan)
                            })
                            .collect();
                        // Release this worker's Arc refcount BEFORE unblocking
                        // the caller's `res_rx.recv()` -> `Arc::try_unwrap`.
                        drop(events);
                        if res_tx.send(out).is_err() {
                            break;
                        }
                    }
                });
            workers.push((job_tx, res_rx));
        }
        Self { workers }
    }

    fn decode_batch(
        &self,
        batch: Vec<RawTxEvent>,
        workers: usize,
    ) -> (Vec<RawTxEvent>, RawDecodeOut) {
        let batch_len = batch.len();
        let n_total = workers.min(self.workers.len() + 1).min(batch_len);
        let chunk_sz = batch_len.div_ceil(n_total);
        let batch_arc = Arc::new(batch);
        let mut active_bg = 0usize;
        let mut start = chunk_sz;
        while start < batch_len && active_bg < self.workers.len() {
            let end = (start + chunk_sz).min(batch_len);
            self.workers[active_bg]
                .0
                .send((batch_arc.clone(), start..end))
                .expect("raw binlog decode worker alive");
            active_bg += 1;
            start = end;
        }
        // Caller thread decodes slice 0 directly while the 1..3 background
        // workers decode slices 1..n_total concurrently.
        let mut out: RawDecodeOut = Vec::with_capacity(batch_len);
        let first_end = chunk_sz.min(batch_len);
        for ev in &batch_arc[..first_end] {
            let body = &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
            out.push(bl::parse_rows_raw_idx(body, ev.kind, &ev.plan));
        }
        for i in 0..active_bg {
            let part = self.workers[i]
                .1
                .recv()
                .expect("raw binlog decode worker result");
            out.extend(part);
        }
        let batch_owned = Arc::try_unwrap(batch_arc)
            .ok()
            .expect("all raw binlog decode workers returned");
        (batch_owned, out)
    }
}

fn raw_decode_pool() -> &'static std::sync::Mutex<RawDecodePool> {
    static POOL: std::sync::OnceLock<std::sync::Mutex<RawDecodePool>> = std::sync::OnceLock::new();
    POOL.get_or_init(|| std::sync::Mutex::new(RawDecodePool::new(3)))
}

/// Decode all buffered raw binlog ROWS events of one committed transaction
/// (streaming one event at a time on single-core cages, or in L3-friendly
/// 256-event batches across a persistent 3-worker pool + caller thread on
/// multi-core containers) and fold them straight into `Collapser::*_i64` in
/// exact event order.
fn drain_raw_tx(
    raw_tx: &mut Vec<RawTxEvent>,
    slot_names: &[Arc<str>],
    maps: &HashMap<u64, bl::TableMap>,
    layouts: &HashMap<String, Arc<Layout>>,
    collapsers: &mut HashMap<String, Collapser>,
    pos: u64,
    buf_bytes: &mut usize,
) -> Result<()> {
    let events = std::mem::take(raw_tx);
    let n_ev = events.len();
    let n_workers = if n_ev >= 8 {
        let cores = crate::pipeline::cpu_limit_cores().unwrap_or_else(|| {
            std::thread::available_parallelism().map_or(1.0, |n| n.get() as f64)
        });
        if cores < 1.75 {
            1
        } else {
            (cores.floor() as usize).clamp(2, 4).min(n_ev)
        }
    } else {
        1
    };

    let mut cur_slot: Option<u32> = None;

    if n_workers <= 1 {
        struct DirectCollapserSink<'a> {
            c: &'a mut Collapser,
            plan_id: u16,
        }
        impl bl::RawRowSink for DirectCollapserSink<'_> {
            #[inline]
            fn on_insert(&mut self, _row_ord: u32, pk: i64, row_bytes: &[u8], pk_rel: u16) {
                self.c.upsert_binlog_raw_i64(pk, row_bytes, pk_rel, self.plan_id);
            }
            #[inline]
            fn on_update_same(&mut self, _row_ord: u32, pk: i64, row_bytes: &[u8], pk_rel: u16) {
                self.c.upsert_binlog_raw_i64(pk, row_bytes, pk_rel, self.plan_id);
            }
            #[inline]
            fn on_rekey(
                &mut self,
                _row_ord: u32,
                old_pk: i64,
                new_pk: i64,
                row_bytes: &[u8],
                pk_rel: u16,
            ) {
                self.c
                    .rekey_binlog_raw_i64(old_pk, new_pk, row_bytes, pk_rel, self.plan_id);
            }
            #[inline]
            fn on_delete(&mut self, _row_ord: u32, pk: i64) {
                self.c.delete_i64(pk);
            }
        }
        for ev in events {
            let table = &slot_names[ev.slot as usize];
            if cur_slot != Some(ev.slot) {
                if !collapsers.contains_key(table.as_ref()) {
                    let l = layouts.get(table.as_ref()).cloned().ok_or_else(|| {
                        Error::Transfer(format!(
                            "log_based: no column layout for {table} — decoder invariant broken"
                        ))
                    })?;
                    let mut c = Collapser::new(l);
                    c.reserve_hint_i64(n_ev.saturating_mul(16).min(262_144));
                    collapsers.insert(table.to_string(), c);
                }
                cur_slot = Some(ev.slot);
            }
            let c = collapsers
                .get_mut(table.as_ref())
                .expect("collapser just ensured");
            c.at(pos);
            let plan_id = c.intern_binlog_plan(&ev.plan);
            let body = &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
            let mut sink = DirectCollapserSink { c, plan_id };
            match bl::fold_rows_raw_direct(body, ev.kind, &ev.plan, &mut sink)? {
                Some(nrows) => {
                    *buf_bytes += ev.body_len as usize + (nrows as usize) * 48;
                }
                None => {
                    fold_raw_tx_event(
                        ev,
                        Ok(None),
                        0,
                        &mut cur_slot,
                        slot_names,
                        maps,
                        layouts,
                        collapsers,
                        pos,
                        buf_bytes,
                    )?;
                }
            }
        }
        return Ok(());
    }

    const BATCH_EVENTS: usize = 256;
    let mut it = events.into_iter();
    loop {
        let batch: Vec<RawTxEvent> = it.by_ref().take(BATCH_EVENTS).collect();
        if batch.is_empty() {
            break;
        }
        let batch_len = batch.len();
        let workers = n_workers.min(batch_len);
        let (batch, decoded): (Vec<RawTxEvent>, RawDecodeOut) = if workers <= 1 {
            let dec = batch
                .iter()
                .map(|ev| {
                    let body = &ev.raw[bl::HEADER_LEN..bl::HEADER_LEN + ev.body_len as usize];
                    bl::parse_rows_raw_idx(body, ev.kind, &ev.plan)
                })
                .collect();
            (batch, dec)
        } else {
            raw_decode_pool()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .decode_batch(batch, workers)
        };

        let mut batch_ops: usize = 0;
        for res in &decoded {
            if let Ok(Some(ops)) = res {
                batch_ops += ops.len();
            }
        }
        let reserve_est = batch_ops.saturating_mul(n_ev.div_ceil(batch_len));

        for (ev, res) in batch.into_iter().zip(decoded.into_iter()) {
            fold_raw_tx_event(
                ev,
                res,
                reserve_est,
                &mut cur_slot,
                slot_names,
                maps,
                layouts,
                collapsers,
                pos,
                buf_bytes,
            )?;
        }
    }
    Ok(())
}

enum TxOp {
    Insert(Tuple),
    Update(Option<Tuple>, Tuple),
    Delete(Tuple),
    /// MySQL writes `TRUNCATE TABLE` into the binlog as a QUERY event, not as a
    /// rows event — so until 0.56.0 it was parsed, recognised as DDL, used to
    /// invalidate the schema cache, and then dropped. The window never carried
    /// `truncate`, no destination ever emptied the table, and the run reported
    /// success over a destination that kept every row the source had discarded.
    Truncate,
}

/// What one buffered binlog op holds at its transaction's commit, in
/// resident bytes ([`crate::logbased::drain::row_charge`]): the buffer's
/// entry (the table name's `Arc` is shared, a refcount, not a copy), the
/// images, and what the commit builds from them (`key`: the table's key
/// positions, for the replica lane's collapse).
fn tx_charge_seen(
    op: &TxOp,
    changelog: bool,
    keep_old: bool,
    key: Option<&[usize]>,
    frame_seen: Option<&Tuple>,
) -> usize {
    use crate::logbased::drain::{row_charge_seen, Lane};
    let entry = std::mem::size_of::<(u32, TxOp)>();
    let lane = Lane {
        changelog,
        keep_old,
        key: if changelog { None } else { key },
    };
    match op {
        TxOp::Insert(t) | TxOp::Delete(t) => row_charge_seen(entry, None, Some(t), false, lane, frame_seen),
        TxOp::Update(old, new) => row_charge_seen(entry, old.as_ref(), Some(new), true, lane, frame_seen),
        TxOp::Truncate => row_charge_seen(entry, None, None, false, lane, frame_seen),
    }
}

/// Per-tuple metadata charge excluding the shared event arena (which is charged
/// once per `RowsEvent` via `ev.arena_bytes`).
#[inline]
fn tuple_meta_bytes(row: &Tuple) -> usize {
    row.meta_bytes()
}

fn cells_bytes(row: &Tuple) -> usize {
    row.frame.len() + row.meta_bytes()
}

/// Build a collation-ID -> charset-name lookup map, skipping NULL/negative
/// IDs and NULL/empty charset names (MariaDB 11.4 emits NULLs in
/// `information_schema.collations` for `uca1400` entries).
fn build_collation_cache(
    rows: impl IntoIterator<Item = (Option<i64>, Option<String>)>,
) -> HashMap<u32, String> {
    let mut cache = HashMap::new();
    for (id_opt, cs_opt) in rows {
        let (Some(id), Some(cs_name)) = (id_opt, cs_opt) else {
            continue;
        };
        if cs_name.is_empty() {
            continue;
        }
        if let Ok(uid) = u32::try_from(id) {
            cache.entry(uid).or_insert(cs_name);
        }
    }
    cache
}

/// Resolve a `TABLE_MAP` TLV 2/3 collation ID against the static Tier 1 table
/// and a loaded collation cache. Known unsupported charsets are refused naming
/// both column and charset. An ID absent from both falls back to
/// `catalog_fallback` unless `table_has_latin1` is true (where ambiguity could
/// silently corrupt or mis-transcode `latin1` bytes).
fn resolve_collation_from_cache(
    cache: &HashMap<u32, String>,
    q: &str,
    col_name: &str,
    coll_id: u32,
    catalog_fallback: bl::ColCharset,
    table_has_latin1: bool,
) -> Result<bl::ColCharset> {
    if let Some(cs) = bl::collation_id_to_charset(coll_id) {
        return Ok(cs);
    }
    let Some(cs_name) = cache.get(&coll_id) else {
        if !table_has_latin1 {
            return Ok(catalog_fallback);
        }
        return Err(Error::InvalidInput(format!(
            "log_based: {q} column '{col_name}' uses unrecognized collation id {coll_id} \
             in binlog TABLE_MAP optional metadata on a table containing latin1 column(s)."
        )));
    };
    bl::charset_from_name(cs_name).ok_or_else(|| {
        Error::InvalidInput(format!(
            "log_based: {q} column '{col_name}' uses unsupported charset '{cs_name}' \
             (collation id {coll_id}) in binlog TABLE_MAP. Supported charsets for MySQL \
             CDC are utf8, utf8mb3, utf8mb4, ascii, and latin1."
        ))
    })
}

/// Returns `true` when `VERSION()` identifies a MariaDB server.
pub(crate) fn is_mariadb_version(version: &str) -> bool {
    version.to_ascii_lowercase().contains("mariadb")
}

fn mysql_error_number(err: &sqlx::Error) -> Option<u16> {
    match err {
        sqlx::Error::Database(db_err) => db_err
            .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .map(sqlx::mysql::MySqlDatabaseError::number),
        _ => None,
    }
}

/// Filter the result of querying `ID` on
/// `information_schema.COLLATION_CHARACTER_SET_APPLICABILITY`: ignore ONLY
/// MySQL/MariaDB error `1054` (`ER_BAD_FIELD_ERROR`, unknown column on
/// MySQL 8.0/8.4 and older MariaDB); propagate all other DB/auth/network errors.
fn filter_applicability_rows(
    res: std::result::Result<Vec<(Option<i64>, Option<String>)>, sqlx::Error>,
) -> Result<Vec<(Option<i64>, Option<String>)>> {
    filter_applicability_result(res, mysql_error_number)
}

fn filter_applicability_result<E: std::fmt::Display>(
    res: std::result::Result<Vec<(Option<i64>, Option<String>)>, E>,
    errno_of: impl FnOnce(&E) -> Option<u16>,
) -> Result<Vec<(Option<i64>, Option<String>)>> {
    match res {
        Ok(rows) => Ok(rows),
        Err(e) if errno_of(&e) == Some(1054) => Ok(Vec::new()),
        Err(e) => Err(Error::Transfer(format!(
            "fetch information_schema.COLLATION_CHARACTER_SET_APPLICABILITY: {e}"
        ))),
    }
}

/// Load `ID -> CHARACTER_SET_NAME` from `information_schema.collations` (and
/// `information_schema.COLLATION_CHARACTER_SET_APPLICABILITY` on MariaDB 11.4+
/// where `uca1400` mappings carry `ID`).
pub(crate) async fn load_collation_cache(pool: &sqlx::MySqlPool) -> Result<HashMap<u32, String>> {
    let rows: Vec<(Option<i64>, Option<String>)> = sqlx::query_as(
        "SELECT CAST(ID AS SIGNED), CAST(CHARACTER_SET_NAME AS CHAR) \
         FROM information_schema.collations \
         WHERE ID IS NOT NULL AND CHARACTER_SET_NAME IS NOT NULL",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| Error::Transfer(format!("fetch information_schema.collations: {e}")))?;
    // MariaDB 11.4+ publishes `uca1400` collation IDs here while leaving
    // `ID`/`CHARACTER_SET_NAME` NULL in `information_schema.collations`.
    // MySQL 8.0/8.4 and older MariaDB lack an `ID` column on this view (error 1054).
    let extra_res: std::result::Result<Vec<(Option<i64>, Option<String>)>, sqlx::Error> =
        sqlx::query_as(
            "SELECT CAST(ID AS SIGNED), CAST(CHARACTER_SET_NAME AS CHAR) \
             FROM information_schema.COLLATION_CHARACTER_SET_APPLICABILITY \
             WHERE ID IS NOT NULL AND CHARACTER_SET_NAME IS NOT NULL",
        )
        .fetch_all(pool)
        .await;
    let extra = filter_applicability_rows(extra_res)?;
    Ok(build_collation_cache(rows.into_iter().chain(extra)))
}

/// Fail-closed check for servers that omit `TABLE_MAP` TLV 2/3 charset
/// metadata (MySQL 5.7, MariaDB 10.x) when a charset change occurred mid-stream.
///
/// Only refuses when any column's charset class is `Latin1` before OR after
/// the change (or an observed ALTER in this window targeted `latin1`, catching
/// `utf8 -> latin1 -> utf8` inside one window); transitions among
/// `utf8`/`utf8mb3`/`utf8mb4`/`ascii`/`RawBytes` proceed identically to
/// `0.75.21`. Absent `stored.cs` (`None`, upgraded from `<= 0.75.21`, which
/// refused `latin1`) is treated as non-`Latin1`.
fn check_non_tlv_charset_guard(
    q: &str,
    charset_ddl_seen: bool,
    charset_ddl_latin1_seen: bool,
    stored: Option<&MyColState>,
    schema_charsets: &[bl::ColCharset],
    changelog: bool,
) -> std::result::Result<(), String> {
    let recovery = mysql_recovery_text(changelog);
    let old_has_latin1 = stored.is_some_and(MyColState::has_latin1);
    let new_has_latin1 = schema_charsets.iter().any(|&c| c == bl::ColCharset::Latin1);
    if charset_ddl_seen && (old_has_latin1 || new_has_latin1 || charset_ddl_latin1_seen) {
        return Err(format!(
            "log_based: {q} altered column charset(s) involving latin1 in the binlog, \
             but this server omits TABLE_MAP charset metadata (TLV 2/3), so decoding \
             pre- and post-ALTER rows safely is not possible without risking silent \
             mojibake. {recovery}"
        ));
    }
    if let Some(st) = stored {
        if !st.charsets_compatible_prefix(schema_charsets) {
            return Err(format!(
                "log_based: {q} column charset(s) changed involving latin1 compared to \
                 persisted state, and this server omits TABLE_MAP charset metadata \
                 (TLV 2/3) — refusing to avoid silent mojibake. {recovery}"
            ));
        }
    }
    Ok(())
}

/// Apply catalog fallback charsets to `cols`, always keeping `MT_GEOMETRY` as
/// `RawBytes` regardless of dialect.
fn apply_catalog_charsets(cols: &mut [bl::ColDef], schema_charsets: &[bl::ColCharset]) {
    for (i, c) in cols.iter_mut().enumerate() {
        c.charset = if c.kind == bl::MT_GEOMETRY {
            bl::ColCharset::RawBytes
        } else {
            schema_charsets
                .get(i)
                .copied()
                .unwrap_or(bl::ColCharset::RawBytes)
        };
    }
}

/// Apply already-decoded `TABLE_MAP` TLV 2/3 collation IDs using a loaded
/// collation cache, keeping `MT_GEOMETRY` as `RawBytes` even on MariaDB where
/// it occupies a TLV slot.
fn apply_decoded_colls_with_cache(
    cache: &HashMap<u32, String>,
    q: &str,
    cols: &mut [bl::ColDef],
    colls: &[Option<u32>],
    schema_names: &[String],
    schema_charsets: &[bl::ColCharset],
    table_has_latin1: bool,
) -> Result<()> {
    for (i, c) in cols.iter_mut().enumerate() {
        if c.kind == bl::MT_GEOMETRY {
            c.charset = bl::ColCharset::RawBytes;
            continue;
        }
        let fallback = schema_charsets
            .get(i)
            .copied()
            .unwrap_or(bl::ColCharset::RawBytes);
        c.charset = if let Some(cid) = colls.get(i).copied().flatten() {
            let col_name = schema_names.get(i).map(String::as_str).unwrap_or("?");
            resolve_collation_from_cache(cache, q, col_name, cid, fallback, table_has_latin1)?
        } else {
            fallback
        };
    }
    Ok(())
}

/// Decode and apply a tracked table's deferred `TABLE_MAP` charset TLV using
/// an already-loaded collation cache. If TLV decoding fails, non-`latin1`
/// tables fall back cleanly to `schema_charsets` while any table involving
/// `latin1` (catalog, persisted state, or an ALTER seen in this window) fails
/// closed.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
fn apply_raw_charset_tlv_with_cache(
    cache: &HashMap<u32, String>,
    q: &str,
    cols: &mut [bl::ColDef],
    raw_tlv: &bl::RawCharsetTlv,
    is_mariadb: bool,
    schema_names: &[String],
    schema_charsets: &[bl::ColCharset],
    table_has_latin1: bool,
    changelog: bool,
) -> Result<()> {
    let colls = match bl::decode_table_map_charsets(cols, raw_tlv, is_mariadb) {
        Ok(c) => c,
        Err(why) => {
            if table_has_latin1 {
                return Err(Error::InvalidInput(format!(
                    "log_based: {q} has unreadable or mismatched TABLE_MAP charset \
                     metadata ({why}) on a table involving latin1 — refusing to avoid \
                     silent mojibake. {}",
                    mysql_recovery_text(changelog)
                )));
            }
            apply_catalog_charsets(cols, schema_charsets);
            return Ok(());
        }
    };
    apply_decoded_colls_with_cache(
        cache,
        q,
        cols,
        &colls,
        schema_names,
        schema_charsets,
        table_has_latin1,
    )
}

/// Stamp per-column `ColCharset` onto a tracked table's `TableMap`.
///
/// On MySQL 8.0+ / MariaDB with TLV 2/3 present, deferred raw TLV bytes are
/// decoded using `sess.is_mariadb` so `GEOMETRY` and compressed columns align
/// cleanly (while `MT_GEOMETRY` always stays `RawBytes`), clearing
/// `sess.charset_ddl_seen` / `sess.charset_ddl_latin1_seen`. If TLV decoding
/// fails on a tracked table, non-`latin1` tables fall back to catalog charsets
/// while any table involving `latin1` (catalog, state, or window ALTER) fails
/// closed. When TLV 2/3 is absent (MySQL 5.7 / older MariaDB), any detected
/// `latin1` charset change fails closed, while `utf8`/`ascii`/`raw` tables
/// continue cleanly as in `0.75.21`.
async fn stamp_table_map_charsets(
    sess: &mut MySession,
    pool: &sqlx::MySqlPool,
    q: &str,
    map: &mut bl::TableMap,
    schema_names: &[String],
    schema_charsets: &[bl::ColCharset],
    changelog: bool,
) -> Result<()> {
    let table_has_latin1 = sess.col_states.get(q).is_some_and(MyColState::has_latin1)
        || schema_charsets.iter().any(|&c| c == bl::ColCharset::Latin1)
        || sess.charset_ddl_latin1_seen.contains(q);
    if let Some(raw_tlv) = map.raw_charset_tlv.clone() {
        let colls = match bl::decode_table_map_charsets(&map.cols, &raw_tlv, sess.is_mariadb) {
            Ok(c) => c,
            Err(why) => {
                if table_has_latin1 {
                    sess.note_refused(q);
                    return Err(Error::InvalidInput(format!(
                        "log_based: {q} has unreadable or mismatched TABLE_MAP charset \
                         metadata ({why}) on a table involving latin1 — refusing to avoid \
                         silent mojibake. {}",
                        mysql_recovery_text(changelog)
                    )));
                }
                sess.charset_ddl_seen.remove(q);
                sess.charset_ddl_latin1_seen.remove(q);
                apply_catalog_charsets(&mut map.cols, schema_charsets);
                return Ok(());
            }
        };
        sess.charset_ddl_seen.remove(q);
        sess.charset_ddl_latin1_seen.remove(q);
        let need_cache = sess.collation_cache.is_none()
            && map.cols.iter().enumerate().any(|(i, c)| {
                c.kind != bl::MT_GEOMETRY
                    && colls
                        .get(i)
                        .copied()
                        .flatten()
                        .is_some_and(|cid| bl::collation_id_to_charset(cid).is_none())
            });
        if need_cache {
            sess.collation_cache = Some(load_collation_cache(pool).await?);
        }
        let empty = HashMap::new();
        let cache = sess.collation_cache.as_ref().unwrap_or(&empty);
        return apply_decoded_colls_with_cache(
            cache,
            q,
            &mut map.cols,
            &colls,
            schema_names,
            schema_charsets,
            table_has_latin1,
        );
    }
    if let Err(msg) = check_non_tlv_charset_guard(
        q,
        sess.charset_ddl_seen.contains(q),
        sess.charset_ddl_latin1_seen.contains(q),
        sess.col_states.get(q),
        schema_charsets,
        changelog,
    ) {
        sess.note_refused(q);
        return Err(Error::InvalidInput(msg));
    }
    sess.charset_ddl_seen.remove(q);
    sess.charset_ddl_latin1_seen.remove(q);
    apply_catalog_charsets(&mut map.cols, schema_charsets);
    Ok(())
}

/// Tier 1 charsets supported by MySQL CDC (`utf8`, `utf8mb3`, `utf8mb4`,
/// `ascii`, `latin1`).
fn charset_is_supported(cs: &str) -> bool {
    bl::charset_from_name(cs).is_some()
}

/// Map a catalog `(DATA_TYPE, CHARACTER_SET_NAME)` pair to its binlog
/// `ColCharset`. Only `CHAR`/`VARCHAR`/`*TEXT` carry character bytes in binlog
/// row cells; `*BLOB`, `BINARY`, `VARBINARY`, `BIT`, `GEOMETRY`, `JSON`,
/// numeric, temporal, and `ENUM`/`SET` (index/bitmask into UTF-8 catalog
/// labels) remain `RawBytes`.
fn catalog_col_charset(data_type: &str, charset: Option<&str>) -> bl::ColCharset {
    const TEXT_TYPES: &[&str] = &[
        "char",
        "varchar",
        "tinytext",
        "text",
        "mediumtext",
        "longtext",
    ];
    if TEXT_TYPES.iter().any(|t| data_type.eq_ignore_ascii_case(t)) {
        charset
            .and_then(bl::charset_from_name)
            .unwrap_or(bl::ColCharset::RawBytes)
    } else {
        bl::ColCharset::RawBytes
    }
}

/// String/ENUM/SET columns whose charset is outside Tier 1, in catalog order:
/// `(name, charset)`. Input rows are `(name, data_type, charset)`.
fn unsupported_charset_columns<'a>(
    rows: impl Iterator<Item = (&'a str, &'a str, Option<&'a str>)>,
) -> Vec<(String, String)> {
    const STRING_TYPES: &[&str] = &[
        "char",
        "varchar",
        "tinytext",
        "text",
        "mediumtext",
        "longtext",
        "enum",
        "set",
    ];
    rows.filter(|(_, dt, cs)| {
        STRING_TYPES.iter().any(|t| dt.eq_ignore_ascii_case(t))
            && cs.is_some_and(|c| !charset_is_supported(c))
    })
    .map(|(n, _, cs)| (n.to_string(), cs.unwrap_or_default().to_string()))
    .collect()
}

/// Apply one transaction's buffered ops to whichever accumulator this run uses.
///
/// Extracted so the XID commit boundary and the TRUNCATE one cannot drift: a
/// `TRUNCATE` is DDL and auto-commits, so it is its own boundary and never
/// reaches an XID event. The first draft of the truncate fix pushed onto
/// `tx_buf` and relied on XID to drain it, which meant the record sat in the
/// buffer until the NEXT ordinary transaction committed — or was cleared by the
/// next `BEGIN`, losing it again.
///
/// A table's first op of the window builds its body with the table's layout,
/// whatever the op is. Until 0.57.0 the replica body was built by the first
/// ROWS event, so an op arriving before one — a TRUNCATE — found no body and
/// was skipped (`continue`), or was parked and wiped at the window's end into
/// a body with no layout that every apply refused. An op with no layout at all
/// is a broken decoder invariant (a map is registered only with its layout,
/// and the TRUNCATE arm resolves one first), and is an error, never a skip.
fn drain_tx(
    tx_buf: &mut Vec<(u32, TxOp)>,
    slot_names: &[Arc<str>],
    changelog: bool,
    keep_old: bool,
    layouts: &HashMap<String, Arc<Layout>>,
    changelogs: &mut HashMap<String, Changes>,
    collapsers: &mut HashMap<String, Collapser>,
    pos: u64,
) -> Result<()> {
    let layout_of = |t: &str| {
        layouts.get(t).cloned().ok_or_else(|| {
            Error::Transfer(format!(
                "log_based: no column layout for {t} — decoder invariant broken"
            ))
        })
    };
    let mut it = tx_buf.drain(..).peekable();
    while let Some((slot, first_op)) = it.next() {
        let table = &slot_names[slot as usize];
        if changelog {
            if !changelogs.contains_key(table.as_ref()) {
                let l = layout_of(table)?;
                changelogs.insert(
                    table.to_string(),
                    if keep_old {
                        Changes::with_old(l)
                    } else {
                        Changes::new(l)
                    },
                );
            }
            let c = changelogs
                .get_mut(table.as_ref())
                .expect("changelog just ensured");
            let apply_cl = |c: &mut Changes, op: TxOp| match op {
                TxOp::Insert(row) => c.insert(row),
                TxOp::Update(old, row) => c.update(old, row),
                TxOp::Delete(old) => c.delete(old),
                TxOp::Truncate => c.truncate(),
            };
            apply_cl(c, first_op);
            while it.peek().is_some_and(|(ns, _)| *ns == slot) {
                let (_, op) = it.next().unwrap();
                apply_cl(c, op);
            }
            continue;
        }
        if !collapsers.contains_key(table.as_ref()) {
            collapsers.insert(table.to_string(), Collapser::new(layout_of(table)?));
        }
        let c = collapsers
            .get_mut(table.as_ref())
            .expect("collapser just ensured");
        c.at(pos);
        let apply_col = |c: &mut Collapser, op: TxOp| -> Result<()> {
            match op {
                TxOp::Insert(row) => c.insert(row)?,
                TxOp::Update(old, row) => c.update(old.as_ref(), row)?,
                TxOp::Delete(old) => c.delete(&old)?,
                TxOp::Truncate => c.truncate(),
            }
            Ok(())
        };
        apply_col(c, first_op)?;
        while it.peek().is_some_and(|(ns, _)| *ns == slot) {
            let (_, op) = it.next().unwrap();
            apply_col(c, op)?;
        }
    }
    Ok(())
}

/// The table a `TRUNCATE` statement names, qualified the way the rows-event
/// path qualifies its own (`db.table`), or `None` if this is not a TRUNCATE.
///
/// Deliberately strict about the shapes it accepts. An unrecognised TRUNCATE
/// must not read as "not a truncate" — the caller turns a None-on-a-truncate
/// into a loud refusal, because silently continuing is the defect being fixed
/// and a second spelling of it would be no better than the first.
fn truncate_target(sql: &str, db: &str) -> Option<String> {
    let s = sql.trim_start();
    let rest = s.get(..8).filter(|h| h.eq_ignore_ascii_case("truncate"))?;
    let _ = rest;
    let mut rest = s[8..].trim_start();
    // The TABLE keyword is optional in MySQL. As a WORD: a fixed 5-byte
    // slice panicked inside a multi-byte name (`TRUNCATE 表名`) and read
    // `TRUNCATE tablex` as table `x` (P2, T2).
    if starts_with_word(rest, "table") {
        rest = rest[5..].trim_start();
    }
    // `db`.`t`, db.t, `t`, t — stop at whitespace or a statement terminator.
    let name: String = rest
        .chars()
        .take_while(|c| !c.is_whitespace() && *c != ';')
        .filter(|c| *c != '`' && *c != '"')
        .collect();
    if name.is_empty() {
        return None;
    }
    Some(if name.contains('.') {
        name
    } else {
        format!("{db}.{name}")
    })
}

/// A statement with every comment taken out, quotes respected (R6). An
/// executable comment (`/*!50100 ...*/`, MariaDB `/*M!100100 ...*/`) is SQL
/// the server runs, so its body stays; `/* .. */`, `-- ..` and `# ..` go.
fn strip_comments(sql: &str) -> String {
    let c: Vec<char> = sql.chars().collect();
    let mut out = String::with_capacity(sql.len());
    let mut quote: Option<char> = None;
    let mut i = 0;
    while i < c.len() {
        let ch = c[i];
        if let Some(q) = quote {
            out.push(ch);
            if ch == '\\' && q != '`' && i + 1 < c.len() {
                out.push(c[i + 1]);
                i += 2;
                continue;
            }
            if ch == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        match ch {
            '\'' | '"' | '`' => {
                quote = Some(ch);
                out.push(ch);
                i += 1;
            }
            '/' if c.get(i + 1) == Some(&'*') => {
                let mut j = i + 2;
                let exec = match (c.get(j), c.get(j + 1)) {
                    (Some('!'), _) => {
                        j += 1;
                        true
                    }
                    (Some('M'), Some('!')) => {
                        j += 2;
                        true
                    }
                    _ => false,
                };
                if exec {
                    while j < c.len() && c[j].is_ascii_digit() {
                        j += 1;
                    }
                }
                let body = j;
                while j + 1 < c.len() && !(c[j] == '*' && c[j + 1] == '/') {
                    j += 1;
                }
                if exec {
                    out.extend(&c[body..j.min(c.len())]);
                }
                out.push(' ');
                i = (j + 2).min(c.len());
            }
            '-' if c.get(i + 1) == Some(&'-')
                && c.get(i + 2).map_or(true, |x| x.is_whitespace()) =>
            {
                while i < c.len() && c[i] != '\n' {
                    i += 1;
                }
                out.push(' ');
            }
            '#' => {
                while i < c.len() && c[i] != '\n' {
                    i += 1;
                }
                out.push(' ');
            }
            _ => {
                out.push(ch);
                i += 1;
            }
        }
    }
    out
}

/// The tables a DDL statement removes or swaps rows of WITHOUT row events,
/// with what it does (deep review D13). MySQL and MariaDB log every DDL as a
/// QUERY, even under binlog_format=ROW, so a dropped partition's rows never
/// reach the drain as deletes; treated as schema-only, the destination kept
/// them forever. TRUNCATE is applied (`truncate_target`); these are refused:
/// `ALTER TABLE [IF EXISTS] t DROP|TRUNCATE|EXCHANGE PARTITION` (both tables
/// of an exchange), MariaDB's `CONVERT PARTITION|TABLE`, `DISCARD|IMPORT
/// TABLESPACE`, `DROP TABLE t[, u]`, `DROP DATABASE|SCHEMA d` (as `d.*`) and
/// MariaDB's `CREATE OR REPLACE TABLE t` (N5 added the ones D13 missed),
/// and a RENAME onto or away from a tracked name, `RENAME TABLE a TO b[, ..]`
/// or `ALTER TABLE a RENAME [TO] b` (N16): the name then holds another
/// table's rows, none of them sent as events. That includes the gh-ost and
/// pt-osc cut-over; the refusal says so and names the re-bootstrap.
fn data_ddl(sql: &str, db: &str) -> Vec<(String, &'static str)> {
    // Every comment out, not only the leading ones: gh-ost writes its
    // cut-over as `rename /* gh-ost */ table ...`, and a comment between
    // two words hid every statement below (R6).
    let owned = strip_comments(sql);
    let mut s = strip_leading_noise(&owned);
    let word = |s: &mut &str, w: &str| -> bool {
        if starts_with_word(s, w) {
            *s = s[w.len()..].trim_start();
            true
        } else {
            false
        }
    };
    // One table name: `db`.`t`, db.t, `t` or t, up to a separator.
    let name = |s: &mut &str| -> Option<String> {
        let end = s
            .find(|c: char| c.is_whitespace() || matches!(c, ',' | ';' | '('))
            .unwrap_or(s.len());
        let n: String = s[..end]
            .chars()
            .filter(|c| *c != '`' && *c != '"')
            .collect();
        *s = s[end..].trim_start();
        (!n.is_empty()).then(|| {
            if n.contains('.') {
                n
            } else {
                format!("{db}.{n}")
            }
        })
    };
    if word(&mut s, "drop") {
        // Every table of the database goes, with no row events (N5): `db.*`
        // stands for each tracked table in it.
        if word(&mut s, "database") || word(&mut s, "schema") {
            if word(&mut s, "if") {
                word(&mut s, "exists");
            }
            let end = s
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(s.len());
            let d: String = s[..end]
                .chars()
                .filter(|c| *c != '`' && *c != '"')
                .collect();
            return if d.is_empty() {
                Vec::new()
            } else {
                vec![(format!("{d}.*"), "DROP DATABASE")]
            };
        }
        if word(&mut s, "temporary") || !word(&mut s, "table") {
            return Vec::new();
        }
        if word(&mut s, "if") {
            word(&mut s, "exists");
        }
        let mut out = Vec::new();
        while let Some(t) = name(&mut s) {
            out.push((t, "DROP TABLE"));
            if !s.starts_with(',') {
                break;
            }
            s = s[1..].trim_start();
        }
        return out;
    }
    if word(&mut s, "rename") {
        if !word(&mut s, "table") && !word(&mut s, "tables") {
            return Vec::new();
        }
        // MariaDB 10.5.2+: `RENAME TABLE IF EXISTS a TO b` (R8).
        if word(&mut s, "if") {
            word(&mut s, "exists");
        }
        let mut out = Vec::new();
        loop {
            let Some(from) = name(&mut s) else { break };
            // MariaDB: `a WAIT n TO b`, `a NOWAIT TO b` (R8).
            if word(&mut s, "wait") {
                let _ = name(&mut s);
            } else {
                word(&mut s, "nowait");
            }
            if !word(&mut s, "to") {
                break;
            }
            let Some(to) = name(&mut s) else { break };
            out.push((from, "RENAME TABLE"));
            out.push((to, "RENAME TABLE"));
            if !s.starts_with(',') {
                break;
            }
            s = s[1..].trim_start();
        }
        return out;
    }
    if word(&mut s, "create") {
        if !(word(&mut s, "or") && word(&mut s, "replace")) {
            return Vec::new();
        }
        // MariaDB `CREATE OR REPLACE DATABASE d` drops every table of d first,
        // with no row events, like DROP DATABASE (R9).
        if word(&mut s, "database") || word(&mut s, "schema") {
            let end = s
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(s.len());
            let d: String = s[..end]
                .chars()
                .filter(|c| *c != '`' && *c != '"')
                .collect();
            return if d.is_empty() {
                Vec::new()
            } else {
                vec![(format!("{d}.*"), "CREATE OR REPLACE DATABASE")]
            };
        }
        word(&mut s, "temporary");
        if !word(&mut s, "table") {
            return Vec::new();
        }
        return name(&mut s)
            .map(|t| vec![(t, "CREATE OR REPLACE TABLE")])
            .unwrap_or_default();
    }
    if word(&mut s, "alter") {
        while word(&mut s, "online") || word(&mut s, "ignore") {}
        if !word(&mut s, "table") {
            return Vec::new();
        }
        // MariaDB 10.5+: `ALTER TABLE IF EXISTS t ...` (N5).
        if word(&mut s, "if") {
            word(&mut s, "exists");
        }
        let Some(t) = name(&mut s) else {
            return Vec::new();
        };
        let lower = s.to_ascii_lowercase();
        let words: Vec<&str> = lower
            .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .filter(|w| !w.is_empty())
            .collect();
        // `DISCARD|IMPORT [PARTITION p[, q]] TABLESPACE`: the per-partition
        // form puts words between the two (R9).
        for (i, w) in words.iter().enumerate() {
            if matches!(*w, "discard" | "import") && words[i + 1..].contains(&"tablespace") {
                let what = if *w == "discard" {
                    "DISCARD TABLESPACE"
                } else {
                    "IMPORT TABLESPACE"
                };
                return vec![(t, what)];
            }
        }
        // The table named right after `kw1 kw2` (in the statement's own
        // spelling), for the forms that move rows into or out of a second
        // table.
        let after = |kw1: &str, kw2: &[&str]| -> Option<String> {
            let toks: Vec<&str> = s.split_whitespace().collect();
            let i = toks.iter().position(|w| w.eq_ignore_ascii_case(kw1))?;
            let mut j = i + 1;
            while j < toks.len() && kw2.iter().any(|k| toks[j].eq_ignore_ascii_case(k)) {
                j += 1;
            }
            let mut rest = *toks.get(j)?;
            name(&mut rest)
        };
        for w in words.windows(2) {
            let what = match w {
                ["drop", "partition"] => "DROP PARTITION",
                ["truncate", "partition"] => "TRUNCATE PARTITION",
                // MariaDB 10.7+: rows leave as a table, or arrive from one.
                ["convert", "partition"] => "CONVERT PARTITION",
                // The converted table's rows leave it too (R9).
                ["convert", "table"] => {
                    let mut out = vec![(t.clone(), "CONVERT TABLE")];
                    out.extend(after("convert", &["table"]).map(|x| (x, "CONVERT TABLE")));
                    return out;
                }
                // `ALTER TABLE t RENAME [TO|AS] x`: t's rows leave the name (N16),
                // and x now holds them (R8). `RENAME COLUMN|INDEX|KEY` only
                // renames inside the table.
                ["rename", w] if !matches!(*w, "column" | "index" | "key") => {
                    let mut out = vec![(t.clone(), "RENAME TABLE")];
                    out.extend(after("rename", &["to", "as"]).map(|x| (x, "RENAME TABLE")));
                    return out;
                }
                ["exchange", "partition"] => {
                    // Both tables swap rows: the WITH TABLE side too (N5).
                    let mut out = vec![(t.clone(), "EXCHANGE PARTITION")];
                    let toks: Vec<&str> = s.split_whitespace().collect();
                    let other = toks.windows(3).find_map(|p| {
                        (p[0].eq_ignore_ascii_case("with") && p[1].eq_ignore_ascii_case("table"))
                            .then_some(p[2])
                    });
                    if let Some(mut rest) = other {
                        if let Some(t2) = name(&mut rest) {
                            out.push((t2, "EXCHANGE PARTITION"));
                        }
                    }
                    return out;
                }
                _ => continue,
            };
            return vec![(t, what)];
        }
    }
    Vec::new()
}

/// Case-insensitive WORD-prefix test: `s` starts with `w` and the following
/// character (if any) is not alphanumeric/underscore. The old spellings
/// (`s[..k.len()].eq_ignore_ascii_case(k)`) compared a fixed slice, which
/// could panic on a non-ASCII byte boundary — and the `begin` check even
/// compared SIX bytes to a five-letter word, so a transaction-open never
/// matched and a torn attempt's leftovers were never cleared.
fn starts_with_word(s: &str, w: &str) -> bool {
    s.get(..w.len()).is_some_and(|p| p.eq_ignore_ascii_case(w))
        && s[w.len()..]
            .chars()
            .next()
            .map_or(true, |c| !c.is_alphanumeric() && c != '_')
}

/// What a binlog QUERY event's statement means to the drain loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum QueryVerb {
    Begin,
    Commit,
    Ddl,
    /// `ROLLBACK` (the whole transaction).
    Rollback,
    /// `ROLLBACK TO [SAVEPOINT] x`.
    RollbackTo,
    /// INSERT/UPDATE/DELETE/REPLACE/LOAD DATA written as statement text — a
    /// session running binlog_format=STATEMENT or MIXED.
    Dml,
    Other,
}

/// Classify the QUERY statement. `COMMIT` matters because a non-transactional
/// engine (MyISAM, Aria, MEMORY) ends its implicit transaction with an
/// explicit `COMMIT` QUERY event and no XID — treating it as `Other` left the
/// buffered rows to be cleared by the NEXT transaction's GTID event (MariaDB:
/// silently lost) or held until the next XID (MySQL). See system review
/// 2026-10-07, R1.
/// Skip the whitespace and comments (`/* … */`, `-- …`, `# …`) a client may
/// prepend: `/* DBeaver */ TRUNCATE t` classified as `Other`, so the
/// TRUNCATE was silently dropped and a commented ALTER never cleared the
/// schema cache (MASTER M-37). An unterminated comment leaves nothing to
/// classify.
fn strip_leading_noise(mut s: &str) -> &str {
    loop {
        let t = s.trim_start();
        if let Some(rest) = t.strip_prefix("/*") {
            match rest.find("*/") {
                Some(i) => {
                    s = &rest[i + 2..];
                    continue;
                }
                None => return "",
            }
        }
        if let Some(rest) = t.strip_prefix("--").or_else(|| t.strip_prefix('#')) {
            match rest.find('\n') {
                Some(i) => {
                    s = &rest[i + 1..];
                    continue;
                }
                None => return "",
            }
        }
        return t;
    }
}

pub(crate) fn query_verb(head: &str) -> QueryVerb {
    let head = strip_leading_noise(head);
    if starts_with_word(head, "begin") {
        QueryVerb::Begin
    } else if starts_with_word(head, "commit") {
        QueryVerb::Commit
    } else if starts_with_word(head, "rollback") {
        let rest = head["rollback".len()..].trim_start();
        let rest = rest
            .strip_prefix("work")
            .map(str::trim_start)
            .unwrap_or(rest);
        if starts_with_word(rest, "to") {
            QueryVerb::RollbackTo
        } else {
            QueryVerb::Rollback
        }
    } else if ["insert", "update", "delete", "replace", "load"]
        .iter()
        .any(|k| starts_with_word(head, k))
    {
        QueryVerb::Dml
    } else if is_ddl(head) {
        QueryVerb::Ddl
    } else {
        QueryVerb::Other
    }
}

/// The tracked table (`db.t`) a DML statement names, if any: its bare name
/// as a word anywhere in the text (case-insensitive, with or without
/// backticks or a schema). A false match only refuses a run that could have
/// gone on; a missed one is silent loss, so this errs toward matching.
fn names_tracked(
    sql: &str,
    default_db: &str,
    tracked: &HashMap<String, Vec<String>>,
) -> Option<String> {
    let lower = sql.to_ascii_lowercase();
    let words: Vec<&str> = lower
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '$'))
        .filter(|w| !w.is_empty())
        .collect();
    tracked.keys().find_map(|q| {
        let (db, t) = q.split_once('.')?;
        let t = t.to_ascii_lowercase();
        let named = words.iter().any(|w| *w == t);
        let same_db =
            db.eq_ignore_ascii_case(default_db) || lower.contains(&db.to_ascii_lowercase());
        (named && same_db).then(|| q.clone())
    })
}

fn is_ddl(sql: &str) -> bool {
    let s = sql.trim_start();
    ["alter", "create", "drop", "rename", "truncate"]
        .iter()
        .any(|k| starts_with_word(s, k))
}

#[cfg(test)]
mod charset_tests {
    use super::{
        apply_raw_charset_tlv_with_cache, bl, build_collation_cache, catalog_col_charset,
        charset_is_supported, check_mysql_table_map_cols, check_non_tlv_charset_guard,
        collect_mysql_renamed_pairs, filter_applicability_result, filter_applicability_rows,
        is_mariadb_version, resolve_collation_from_cache, unsupported_charset_columns, MyColState,
        MYSQL_COLS_JSON_INLINE_LIMIT,
    };

    /// Tier 1 charsets (`utf8`, `utf8mb3`, `utf8mb4`, `ascii`, `latin1`) pass
    /// the CDC precheck; all others are refused naming both column and charset.
    #[test]
    fn only_tier1_charsets_pass_the_cdc_precheck() {
        assert!(charset_is_supported("utf8mb4"));
        assert!(charset_is_supported("UTF8"));
        assert!(charset_is_supported("utf8mb3"));
        assert!(charset_is_supported("ascii"));
        assert!(charset_is_supported("latin1"));
        assert!(charset_is_supported("LATIN1"));
        for bad_cs in ["gbk", "sjis", "big5", "latin2", "cp1251", "utf16", "ucs2", "gb18030"] {
            assert!(!charset_is_supported(bad_cs), "{bad_cs}");
        }

        let rows = [
            ("a", "varchar", Some("latin1")),
            ("b", "int", Some("latin1")), // not a string type
            ("c", "text", Some("utf8mb4")),
            ("d", "enum", Some("latin1")),
            ("e", "varchar", None), // no charset reported: not a string column
            ("f", "varchar", Some("ascii")),
            ("g", "varchar", Some("gbk")),
            ("h", "text", Some("cp1251")),
            ("i", "enum", Some("latin2")),
            ("j", "set", Some("ucs2")),
        ];
        let bad = unsupported_charset_columns(rows.into_iter());
        assert_eq!(
            bad,
            vec![
                ("g".to_string(), "gbk".to_string()),
                ("h".to_string(), "cp1251".to_string()),
                ("i".to_string(), "latin2".to_string()),
                ("j".to_string(), "ucs2".to_string()),
            ]
        );

        // `catalog_col_charset` keeps binary, ENUM/SET, JSON, numeric, temporal raw.
        assert_eq!(catalog_col_charset("varchar", Some("latin1")), bl::ColCharset::Latin1);
        assert_eq!(catalog_col_charset("char", Some("latin1")), bl::ColCharset::Latin1);
        assert_eq!(catalog_col_charset("tinytext", Some("latin1")), bl::ColCharset::Latin1);
        assert_eq!(catalog_col_charset("text", Some("ascii")), bl::ColCharset::Ascii);
        assert_eq!(catalog_col_charset("mediumtext", Some("utf8mb4")), bl::ColCharset::Utf8);
        assert_eq!(catalog_col_charset("longtext", Some("utf8mb3")), bl::ColCharset::Utf8);
        for raw_dt in [
            "tinyblob",
            "blob",
            "mediumblob",
            "longblob",
            "binary",
            "varbinary",
            "bit",
            "geometry",
            "enum",
            "set",
            "json",
            "int",
        ] {
            assert_eq!(
                catalog_col_charset(raw_dt, Some("latin1")),
                bl::ColCharset::RawBytes,
                "{raw_dt}"
            );
        }
    }

    #[test]
    fn my_col_state_charset_signature_and_non_tlv_fail_closed_guard() {
        let cols: Vec<String> = ["id", "name", "note"].iter().map(|s| s.to_string()).collect();
        let cs_lat = [
            bl::ColCharset::RawBytes,
            bl::ColCharset::Latin1,
            bl::ColCharset::Utf8,
        ];
        let st = MyColState::from_cols_and_charsets(&cols, &cs_lat, false, false);
        assert_eq!(st.cs.as_deref(), Some("-l-"));
        assert!(st.has_latin1());
        let json = st.to_json();
        assert!(json.chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT, "{json}");
        let parsed = MyColState::parse_json(&json).expect("valid cs state");
        assert_eq!(parsed, st);

        // Legacy Commit 4 inline signature `"-lu"` normalizes cleanly to `"-l-"`.
        let legacy_c4 =
            MyColState::parse_json(r#"{"cols":["id","name","note"],"ddl_pending":false,"refused":false,"cs":"-lu"}"#)
                .expect("legacy Commit 4 cs");
        assert!(legacy_c4.has_latin1());
        assert!(legacy_c4.charsets_compatible_prefix(&cs_lat));

        // ADD COLUMN preserves prefix compatibility; latin1 -> utf8mb4 without TLV fails closed.
        let cs_added = [
            bl::ColCharset::RawBytes,
            bl::ColCharset::Latin1,
            bl::ColCharset::Utf8,
            bl::ColCharset::Latin1,
        ];
        assert!(parsed.charsets_compatible_prefix(&cs_added));
        let cs_altered = [
            bl::ColCharset::RawBytes,
            bl::ColCharset::Utf8,
            bl::ColCharset::Utf8,
        ];
        assert!(!parsed.charsets_compatible_prefix(&cs_altered));
        assert!(check_non_tlv_charset_guard("app.t", false, false, Some(&parsed), &cs_lat, false).is_ok());
        assert!(check_non_tlv_charset_guard("app.t", false, false, Some(&parsed), &cs_altered, false).is_err());
        assert!(check_non_tlv_charset_guard("app.t", true, false, Some(&parsed), &cs_lat, false).is_err());

        // Non-latin1 tables (`utf8` <-> `ascii` <-> `RawBytes`) never fail without TLV.
        let cs_utf = [
            bl::ColCharset::RawBytes,
            bl::ColCharset::Utf8,
            bl::ColCharset::Ascii,
        ];
        let st_utf = MyColState::from_cols_and_charsets(&cols, &cs_utf, false, false);
        assert_eq!(st_utf.cs.as_deref(), Some("---"));
        assert!(!st_utf.has_latin1());
        assert!(st_utf.charsets_compatible_prefix(&cs_altered));
        assert!(check_non_tlv_charset_guard("app.t", true, false, Some(&st_utf), &cs_altered, false).is_ok());
        assert!(check_non_tlv_charset_guard("app.t", true, false, Some(&st_utf), &cs_utf, false).is_ok());

        // Legacy 0.75.21 state (`cs == None`) is non-latin1: utf8/ascii OK, latin1 refused.
        let legacy = MyColState::from_cols(&cols, false, false);
        assert!(!legacy.has_latin1());
        assert!(legacy.charsets_compatible_prefix(&cs_altered));
        assert!(check_non_tlv_charset_guard("app.t", true, false, Some(&legacy), &cs_altered, false).is_ok());
        assert!(!legacy.charsets_compatible_prefix(&cs_lat));
        assert!(check_non_tlv_charset_guard("app.t", true, false, Some(&legacy), &cs_lat, false).is_err());

        // Wide table (> 64 cols): `"hl:<16 hex>"` when latin1 present, `"h:<16 hex>"` otherwise.
        let wide_cols: Vec<String> = (0..70).map(|i| format!("c{i}")).collect();
        let mut wide_cs = vec![bl::ColCharset::Utf8; 70];
        wide_cs[12] = bl::ColCharset::Latin1;
        let wst = MyColState::from_cols_and_charsets(&wide_cols, &wide_cs, false, false);
        assert!(wst.cs.as_deref().is_some_and(|s| s.starts_with("hl:") && s.len() == 19));
        assert!(wst.has_latin1());
        let wjson = wst.to_json();
        assert!(wjson.chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT, "{wjson}");
        let wparsed = MyColState::parse_json(&wjson).expect("valid wide cs state");
        let mut wide_cs_add = wide_cs.clone();
        wide_cs_add.push(bl::ColCharset::Latin1);
        assert!(wparsed.charsets_compatible_prefix(&wide_cs_add));
        let mut wide_cs_chg = wide_cs;
        wide_cs_chg[12] = bl::ColCharset::Utf8;
        assert!(!wparsed.charsets_compatible_prefix(&wide_cs_chg));

        let wide_utf_cs = vec![bl::ColCharset::Ascii; 70];
        let wst_utf = MyColState::from_cols_and_charsets(&wide_cols, &wide_utf_cs, false, false);
        assert!(wst_utf.cs.as_deref().is_some_and(|s| s.starts_with("h:") && s.len() == 18));
        assert!(!wst_utf.has_latin1());
        assert!(wst_utf.charsets_compatible_prefix(&vec![bl::ColCharset::Utf8; 70]));

        // Invalid `cs` values are rejected by parse_json/validate.
        assert!(MyColState::parse_json(r#"{"cols":["id"],"ddl_pending":false,"refused":false,"cs":"xyz"}"#).is_err());
        assert!(MyColState::parse_json(r#"{"cols":["id"],"ddl_pending":false,"refused":false,"cs":"h:short"}"#).is_err());
        assert!(MyColState::parse_json(r#"{"cols":["id"],"ddl_pending":false,"refused":false,"cs":"hl:short"}"#).is_err());
    }

    #[test]
    fn upgrade_from_0_75_21_utf8_ascii_alters_zero_refusal() {
        use crate::logbased::myalter::{
            apply_col_ops, parse_mysql_alter_table, AlterActions, AlterParseResult,
        };

        let saved = MyColState::parse_json(
            r#"{"cols":["id","c"],"ddl_pending":false,"refused":false}"#,
        )
        .expect("0.75.21 state");
        assert!(saved.cs.is_none());
        assert!(!saved.has_latin1());

        let alters = [
            "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4",
            "ALTER TABLE t MODIFY c VARCHAR(64) CHARACTER SET utf8mb4",
            "ALTER TABLE t CHANGE c c VARCHAR(64) COLLATE utf8mb4_unicode_ci",
        ];
        for sql in alters {
            let AlterParseResult::Parsed {
                actions: AlterActions::ColumnOps(ops),
                ..
            } = parse_mysql_alter_table(sql, "app")
            else {
                panic!("expected ColumnOps (never Uncertain) for `{sql}`");
            };
            let mut live_cols = vec!["id".to_string(), "c".to_string()];
            apply_col_ops(&mut live_cols, &ops).expect("apply preserves columns");
            assert_eq!(live_cols, vec!["id", "c"], "{sql}");
            assert!(
                collect_mysql_renamed_pairs(&ops, Some(&live_cols), None, true).is_empty(),
                "{sql}"
            );
            assert!(
                check_mysql_table_map_cols("app.t", 2, &live_cols, Some(&saved), None, true)
                    .is_ok(),
                "{sql}"
            );
            // Non-TLV servers (MySQL 5.7 / MariaDB) continue cleanly for utf8/ascii.
            for new_cs in [
                [bl::ColCharset::RawBytes, bl::ColCharset::Utf8],
                [bl::ColCharset::RawBytes, bl::ColCharset::Ascii],
            ] {
                assert!(
                    check_non_tlv_charset_guard("app.t", true, false, Some(&saved), &new_cs, false)
                        .is_ok(),
                    "{sql} -> {new_cs:?}"
                );
            }
            // Altering into latin1 without TLV still fails closed.
            let to_lat = [bl::ColCharset::RawBytes, bl::ColCharset::Latin1];
            assert!(
                check_non_tlv_charset_guard("app.t", true, false, Some(&saved), &to_lat, false).is_err(),
                "{sql} -> latin1 must refuse without TLV"
            );
        }
    }

    #[test]
    fn mariadb_11_4_null_collations_and_unknown_collation_fallback() {
        let rows = vec![
            (None, Some("utf8mb4".to_string())),
            (Some(2304), None),
            (None, None),
            (Some(-5), Some("utf8mb4".to_string())),
            (Some(2304), Some(String::new())),
            // From COLLATION_CHARACTER_SET_APPLICABILITY on MariaDB 11.4:
            (Some(2304), Some("utf8mb4".to_string())),
            (Some(248), Some("gb18030".to_string())),
            (Some(28), Some("gbk".to_string())),
        ];
        let cache = build_collation_cache(rows);
        assert_eq!(
            resolve_collation_from_cache(
                &cache,
                "app.t",
                "note",
                2304,
                bl::ColCharset::RawBytes,
                false
            )
            .unwrap(),
            bl::ColCharset::Utf8
        );

        // Unknown collation ID falls back to catalog charset for non-latin1 tables,
        // and fails closed if the table has any latin1 column.
        assert_eq!(
            resolve_collation_from_cache(
                &cache,
                "app.t",
                "note",
                9999,
                bl::ColCharset::Utf8,
                false
            )
            .unwrap(),
            bl::ColCharset::Utf8
        );
        assert!(resolve_collation_from_cache(
            &cache,
            "app.t",
            "note",
            9999,
            bl::ColCharset::Latin1,
            true
        )
        .is_err());

        // Known unsupported charsets stay rejected naming both column and charset.
        for (cid, name) in [(248u32, "gb18030"), (28u32, "gbk")] {
            let err = resolve_collation_from_cache(
                &cache,
                "app.t",
                "bad_col",
                cid,
                bl::ColCharset::Utf8,
                false,
            )
            .unwrap_err()
            .to_string();
            assert!(err.contains("bad_col") && err.contains(name), "{err}");
        }
    }

    #[test]
    fn mid_stream_alter_latin1_to_utf8mb4_tlv_vs_non_tlv() {
        use crate::logbased::myalter::{
            apply_col_ops, parse_mysql_alter_table, AlterActions, AlterParseResult,
        };

        let cols = vec!["id".to_string(), "c".to_string()];
        let pre_cs = [bl::ColCharset::RawBytes, bl::ColCharset::Latin1];
        let post_cs = [bl::ColCharset::RawBytes, bl::ColCharset::Utf8];
        let stored = MyColState::from_cols_and_charsets(&cols, &pre_cs, false, false);
        let cache = std::collections::HashMap::new();

        for sql in [
            "ALTER TABLE t MODIFY c VARCHAR(64) CHARACTER SET utf8mb4",
            "ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4",
        ] {
            let AlterParseResult::Parsed {
                actions: AlterActions::ColumnOps(ops),
                ..
            } = parse_mysql_alter_table(sql, "app")
            else {
                panic!("expected ColumnOps for `{sql}`");
            };
            assert!(ops.iter().any(|op| op.changes_charset()), "{sql}");
            let mut live_cols = cols.clone();
            apply_col_ops(&mut live_cols, &ops).expect("apply preserves columns");
            assert_eq!(live_cols, cols);

            // MySQL 8 (TLV 2/3): pre-ALTER latin1 (8) and post-ALTER utf8mb4 (255)
            // resolve cleanly and decode both rows accurately.
            let pre_charset = resolve_collation_from_cache(
                &cache, "app.t", "c", 8, bl::ColCharset::Utf8, true,
            )
            .unwrap();
            let post_charset = resolve_collation_from_cache(
                &cache, "app.t", "c", 255, bl::ColCharset::Latin1, true,
            )
            .unwrap();
            let mut pre_buf = Vec::new();
            crate::wire::mybinlog_charset::decode_text_into(&[0x80, 0x81, 0xE9], pre_charset, &mut pre_buf);
            assert_eq!(pre_buf, "€\u{0081}é".as_bytes());
            let mut post_buf = Vec::new();
            crate::wire::mybinlog_charset::decode_text_into(
                "🎉日本語".as_bytes(),
                post_charset,
                &mut post_buf,
            );
            assert_eq!(post_buf, "🎉日本語".as_bytes());

            // MariaDB / MySQL 5.7 (no TLV 2/3): fails closed clearly.
            let err = check_non_tlv_charset_guard("app.t", true, false, Some(&stored), &post_cs, false)
                .unwrap_err();
            assert!(err.contains("latin1") && err.contains("TLV 2/3"), "{err}");
        }
    }

    #[test]
    fn untracked_mariadb_geometry_table_map_never_fails() {
        assert!(is_mariadb_version("11.4.2-MariaDB-ubu2404"));
        assert!(!is_mariadb_version("8.4.3"));
        // Untracked MariaDB table with GEOMETRY + TEXT under MINIMAL TLV 2,
        // FULL TLV 3, and intentionally corrupt/out-of-range TLV payloads.
        let build = |tlv: &[u8]| -> Vec<u8> {
            let mut b = vec![90, 0, 0, 0, 0, 0, 0, 0];
            b.extend_from_slice(&[
                5, b'o', b't', b'h', b'e', b'r', 0,
                4, b'g', b'e', b'o', b'm', 0,
                2,
                bl::MT_GEOMETRY, bl::MT_BLOB,
                2, 4, 2,
                0x03,
            ]);
            b.extend_from_slice(tlv);
            b
        };
        assert!(bl::parse_table_map(&build(&[2, 3, 8, 0, 63])).is_ok());
        assert!(bl::parse_table_map(&build(&[3, 2, 63, 8])).is_ok());
        assert!(bl::parse_table_map(&build(&[2, 3, 8, 99, 63])).is_ok());
        assert!(bl::parse_table_map(&build(&[3, 4, 63, 8, 8, 8])).is_ok());
    }

    #[test]
    fn tracked_mariadb_geometry_plus_three_latin1_text_not_shifted() {
        let mut b = vec![91, 0, 0, 0, 0, 0, 0, 0];
        b.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            4, b'g', b'e', b'o', b'm', 0,
            4,
            bl::MT_GEOMETRY, bl::MT_BLOB, bl::MT_BLOB, bl::MT_BLOB,
            4, 4, 2, 2, 2,
            0x0F,
            // MINIMAL TLV 2: default=latin1 (8), slot 0 (GEOMETRY)=binary (63).
            2, 3, 8, 0, 63,
        ]);
        let mut map = bl::parse_table_map(&b).unwrap();
        let names = vec!["g".into(), "a".into(), "b".into(), "c".into()];
        let cat = vec![
            bl::ColCharset::RawBytes,
            bl::ColCharset::Latin1,
            bl::ColCharset::Latin1,
            bl::ColCharset::Latin1,
        ];
        let cache = std::collections::HashMap::new();
        apply_raw_charset_tlv_with_cache(
            &cache,
            "app.geom",
            &mut map.cols,
            map.raw_charset_tlv.as_ref().unwrap(),
            true,
            &names,
            &cat,
            true,
            false,
        )
        .unwrap();
        assert_eq!(map.cols[0].charset, bl::ColCharset::RawBytes);
        assert_eq!(map.cols[1].charset, bl::ColCharset::Latin1);
        assert_eq!(map.cols[2].charset, bl::ColCharset::Latin1);
        assert_eq!(map.cols[3].charset, bl::ColCharset::Latin1);
    }

    #[test]
    fn tracked_table_tlv_mismatch_non_latin1_fallback_vs_latin1_refusal() {
        let mut b = vec![92, 0, 0, 0, 0, 0, 0, 0];
        b.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            1, b't', 0,
            2,
            bl::MT_LONG, bl::MT_VARCHAR,
            2, 32, 0,
            0x02,
            // Mismatched TLV 3: 3 entries for only 1 char column.
            3, 3, 8, 8, 8,
        ]);
        let map = bl::parse_table_map(&b).unwrap();
        let names = vec!["id".into(), "c".into()];
        let cache = std::collections::HashMap::new();
        let utf8_cat = [bl::ColCharset::RawBytes, bl::ColCharset::Utf8];
        let lat_cat = [bl::ColCharset::RawBytes, bl::ColCharset::Latin1];
        let lat_state = MyColState::from_cols_and_charsets(&names, &lat_cat, false, false);
        let utf8_state = MyColState::from_cols_and_charsets(&names, &utf8_cat, false, false);

        // Non-latin1 (catalog AND state): falls back cleanly to catalog charsets.
        let mut cols_ok = map.cols.clone();
        let has_lat_ok = utf8_state.has_latin1() || utf8_cat.contains(&bl::ColCharset::Latin1);
        apply_raw_charset_tlv_with_cache(
            &cache,
            "app.t",
            &mut cols_ok,
            map.raw_charset_tlv.as_ref().unwrap(),
            true,
            &names,
            &utf8_cat,
            has_lat_ok,
            false,
        )
        .unwrap();
        assert_eq!(cols_ok[1].charset, bl::ColCharset::Utf8);

        // latin1 in catalog: fails closed.
        let mut cols_lat = map.cols.clone();
        let err = apply_raw_charset_tlv_with_cache(
            &cache,
            "app.t",
            &mut cols_lat,
            map.raw_charset_tlv.as_ref().unwrap(),
            true,
            &names,
            &lat_cat,
            true,
            false,
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("latin1") && err.contains("TABLE_MAP"), "{err}");

        // latin1 ONLY in persisted state (catalog says utf8): still fails closed!
        let mut cols_state_lat = map.cols;
        let has_lat_state = lat_state.has_latin1() || utf8_cat.contains(&bl::ColCharset::Latin1);
        assert!(has_lat_state);
        assert!(apply_raw_charset_tlv_with_cache(
            &cache,
            "app.t",
            &mut cols_state_lat,
            map.raw_charset_tlv.as_ref().unwrap(),
            true,
            &names,
            &utf8_cat,
            has_lat_state,
            false,
        )
        .is_err());
    }

    #[test]
    fn tracked_mariadb_compressed_column_tlv_alignment() {
        let mut b = vec![93, 0, 0, 0, 0, 0, 0, 0];
        b.extend_from_slice(&[
            3, b'a', b'p', b'p', 0,
            4, b'c', b'o', b'm', b'p', 0,
            4,
            bl::MT_LONG, bl::MT_BLOB_COMPRESSED, bl::MT_VARCHAR_COMPRESSED, bl::MT_BLOB,
            4, 2, 40, 0, 2,
            0x0E,
            // TLV 2: default=latin1 (8), slot 0 (cb)=binary (63), slot 1 (cv)=utf8mb4 (255).
            2, 5, 8, 0, 63, 1, 255,
        ]);
        let mut map = bl::parse_table_map(&b).unwrap();
        let names = vec!["id".into(), "cb".into(), "cv".into(), "t".into()];
        let cat = vec![
            bl::ColCharset::RawBytes,
            bl::ColCharset::RawBytes,
            bl::ColCharset::Utf8,
            bl::ColCharset::Latin1,
        ];
        let cache = std::collections::HashMap::new();
        apply_raw_charset_tlv_with_cache(
            &cache,
            "app.comp",
            &mut map.cols,
            map.raw_charset_tlv.as_ref().unwrap(),
            true,
            &names,
            &cat,
            true,
            false,
        )
        .unwrap();
        assert_eq!(map.cols[1].charset, bl::ColCharset::RawBytes);
        assert_eq!(map.cols[2].charset, bl::ColCharset::Utf8);
        assert_eq!(map.cols[3].charset, bl::ColCharset::Latin1);
    }

    #[test]
    fn collation_applicability_error_handling_ignores_only_1054() {
        let sample = vec![(Some(2304), Some("utf8mb4".to_string()))];
        assert_eq!(
            filter_applicability_result::<&str>(Ok(sample.clone()), |_| None).unwrap(),
            sample
        );
        // Error 1054 (unknown column ID on MySQL 8.0/8.4 and older MariaDB) -> ignored.
        assert!(filter_applicability_result(Err("unknown col"), |_| Some(1054))
            .unwrap()
            .is_empty());
        // Error 1146, auth 1045, server gone 2006, and unknown error -> propagated.
        for code in [Some(1146), Some(1045), Some(2006), None] {
            assert!(
                filter_applicability_result(Err("db error"), |_| code).is_err(),
                "error code {code:?} must propagate"
            );
        }
        // Real non-database sqlx errors must propagate through filter_applicability_rows.
        assert!(filter_applicability_rows(Err(sqlx::Error::PoolTimedOut)).is_err());
        assert!(filter_applicability_rows(Err(sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "reset"
        ))))
        .is_err());
    }

    #[test]
    fn non_tlv_utf8_to_latin1_to_utf8_in_one_window_fails_closed() {
        let cols = vec!["id".to_string(), "c".to_string()];
        let utf8_cat = [bl::ColCharset::RawBytes, bl::ColCharset::Utf8];
        let utf8_state = MyColState::from_cols_and_charsets(&cols, &utf8_cat, false, false);
        assert!(crate::logbased::myalter::alter_mentions_latin1(
            "ALTER TABLE t MODIFY c VARCHAR(64) CHARACTER SET latin1"
        ));
        assert!(check_non_tlv_charset_guard(
            "app.t",
            true,
            true,
            Some(&utf8_state),
            &utf8_cat,
            false
        )
        .is_err());
        assert!(check_non_tlv_charset_guard(
            "app.t",
            true,
            false,
            Some(&utf8_state),
            &utf8_cat,
            false
        )
        .is_ok());
    }
}

#[cfg(test)]
mod query_verbs_tests {
    use super::{data_ddl, is_ddl, query_verb, starts_with_word, QueryVerb};

    /// D13: the DDL that removes or swaps rows without row events, by table.
    #[test]
    fn data_changing_ddl_names_its_tables() {
        let t = |v: &[(&str, &'static str)]| -> Vec<(String, &'static str)> {
            v.iter().map(|(a, b)| (a.to_string(), *b)).collect()
        };
        assert_eq!(
            data_ddl("ALTER TABLE events DROP PARTITION p2026_01", "app"),
            t(&[("app.events", "DROP PARTITION")])
        );
        assert_eq!(
            data_ddl(
                "/* job */ alter online table `app`.`events` truncate partition p1, p2",
                "x"
            ),
            t(&[("app.events", "TRUNCATE PARTITION")])
        );
        assert_eq!(
            data_ddl("ALTER TABLE e EXCHANGE PARTITION p WITH TABLE e_old", "app"),
            t(&[
                ("app.e", "EXCHANGE PARTITION"),
                ("app.e_old", "EXCHANGE PARTITION")
            ])
        );
        assert_eq!(
            data_ddl("DROP TABLE IF EXISTS `a`, other.b;", "app"),
            t(&[("app.a", "DROP TABLE"), ("other.b", "DROP TABLE")])
        );
        assert_eq!(
            data_ddl("CREATE OR REPLACE TABLE t (id int)", "app"),
            t(&[("app.t", "CREATE OR REPLACE TABLE")])
        );
        // N16: a rename onto or away from a name.
        assert_eq!(
            data_ddl("RENAME TABLE t TO t_old, t_new TO t", "app"),
            t(&[
                ("app.t", "RENAME TABLE"),
                ("app.t_old", "RENAME TABLE"),
                ("app.t_new", "RENAME TABLE"),
                ("app.t", "RENAME TABLE")
            ])
        );
        assert_eq!(
            data_ddl("ALTER TABLE t RENAME TO t2", "app"),
            t(&[("app.t", "RENAME TABLE"), ("app.t2", "RENAME TABLE")])
        );
        // R6: a comment after the verb (gh-ost's own cut-over spelling).
        assert_eq!(
            data_ddl(
                "rename /* gh-ost */ table app.t to app._t_del, app._t_gho to app.t",
                "x"
            ),
            t(&[
                ("app.t", "RENAME TABLE"),
                ("app._t_del", "RENAME TABLE"),
                ("app._t_gho", "RENAME TABLE"),
                ("app.t", "RENAME TABLE")
            ])
        );
        assert_eq!(
            data_ddl(
                "ALTER /* cron */ TABLE events -- nightly\n DROP PARTITION p1",
                "app"
            ),
            t(&[("app.events", "DROP PARTITION")])
        );
        // An executable comment is SQL: its body counts.
        assert_eq!(
            data_ddl("ALTER TABLE events /*!50100 DROP PARTITION p1 */", "app"),
            t(&[("app.events", "DROP PARTITION")])
        );
        // R8: MariaDB's IF EXISTS and WAIT/NOWAIT.
        assert_eq!(
            data_ddl(
                "RENAME TABLE IF EXISTS events TO events_old, events_new TO events",
                "app"
            ),
            t(&[
                ("app.events", "RENAME TABLE"),
                ("app.events_old", "RENAME TABLE"),
                ("app.events_new", "RENAME TABLE"),
                ("app.events", "RENAME TABLE")
            ])
        );
        assert_eq!(
            data_ddl("RENAME TABLE events WAIT 5 TO e1", "app"),
            t(&[("app.events", "RENAME TABLE"), ("app.e1", "RENAME TABLE")])
        );
        assert_eq!(
            data_ddl("RENAME TABLE events NOWAIT TO e1", "app"),
            t(&[("app.events", "RENAME TABLE"), ("app.e1", "RENAME TABLE")])
        );
        assert!(data_ddl("ALTER TABLE t RENAME COLUMN a TO b", "app").is_empty());
        assert!(data_ddl("ALTER TABLE t RENAME INDEX i TO j", "app").is_empty());
        // N5: what D13's first parser let through.
        assert_eq!(
            data_ddl("DROP DATABASE IF EXISTS `shop`", "app"),
            t(&[("shop.*", "DROP DATABASE")])
        );
        assert_eq!(
            data_ddl("DROP SCHEMA shop;", "app"),
            t(&[("shop.*", "DROP DATABASE")])
        );
        assert_eq!(
            data_ddl("ALTER TABLE IF EXISTS events DROP PARTITION p1", "app"),
            t(&[("app.events", "DROP PARTITION")])
        );
        assert_eq!(
            data_ddl(
                "ALTER TABLE e EXCHANGE PARTITION p WITH TABLE `arch`.e_old",
                "app"
            ),
            t(&[
                ("app.e", "EXCHANGE PARTITION"),
                ("arch.e_old", "EXCHANGE PARTITION")
            ])
        );
        assert_eq!(
            data_ddl("ALTER TABLE e CONVERT PARTITION p1 TO TABLE e_p1", "app"),
            t(&[("app.e", "CONVERT PARTITION")])
        );
        assert_eq!(
            data_ddl(
                "ALTER TABLE e CONVERT TABLE e_new TO PARTITION p9 VALUES LESS THAN (9)",
                "app"
            ),
            t(&[("app.e", "CONVERT TABLE"), ("app.e_new", "CONVERT TABLE")])
        );
        // R9: the per-partition tablespace forms, and MariaDB's
        // CREATE OR REPLACE DATABASE.
        assert_eq!(
            data_ddl(
                "ALTER TABLE events IMPORT PARTITION p2026_01 TABLESPACE",
                "app"
            ),
            t(&[("app.events", "IMPORT TABLESPACE")])
        );
        assert_eq!(
            data_ddl(
                "ALTER TABLE events DISCARD PARTITION p1, p2 TABLESPACE",
                "app"
            ),
            t(&[("app.events", "DISCARD TABLESPACE")])
        );
        assert_eq!(
            data_ddl("CREATE OR REPLACE DATABASE shop", "app"),
            t(&[("shop.*", "CREATE OR REPLACE DATABASE")])
        );
        assert_eq!(
            data_ddl("ALTER TABLE e IMPORT TABLESPACE", "app"),
            t(&[("app.e", "IMPORT TABLESPACE")])
        );
        // Schema-only, or not data-losing: none of these.
        for sql in [
            "ALTER TABLE events ADD COLUMN v int",
            "ALTER TABLE events ADD PARTITION (PARTITION p3 VALUES LESS THAN (3))",
            "ALTER TABLE events REORGANIZE PARTITION p1 INTO (PARTITION p1a VALUES LESS THAN (5))",
            "DROP TEMPORARY TABLE t",
            "DROP INDEX i ON t",
            "CREATE TABLE t (id int)",
            "TRUNCATE t",
        ] {
            assert!(data_ddl(sql, "app").is_empty(), "{sql}");
        }
    }

    /// The old `begin` check compared SIX bytes to a five-letter word (so a
    /// transaction-open never matched) and `is_ddl` sliced fixed prefixes (a
    /// panic on a non-ASCII boundary). The classifier must be
    /// case-insensitive, word-bounded, and total — and `COMMIT` must be its
    /// own verb, because a non-transactional engine commits through it with
    /// no XID (system review 2026-10-07, R1).
    #[test]
    fn query_verbs_are_classified_by_word_not_by_fixed_slices() {
        // MASTER M-37: leading comments/whitespace are skipped.
        assert_eq!(query_verb("/* DBeaver */ TRUNCATE t"), QueryVerb::Ddl);
        assert_eq!(query_verb("-- note\nBEGIN"), QueryVerb::Begin);
        assert_eq!(query_verb("# c\nCOMMIT"), QueryVerb::Commit);
        assert_eq!(query_verb("/* unterminated"), QueryVerb::Other);
        assert_eq!(query_verb("BEGIN"), QueryVerb::Begin);
        assert_eq!(query_verb("begin;"), QueryVerb::Begin);
        assert_eq!(query_verb("start transaction"), QueryVerb::Other);
        assert_eq!(query_verb("COMMIT"), QueryVerb::Commit);
        assert_eq!(query_verb("commit /*x*/"), QueryVerb::Commit);
        assert_eq!(query_verb("COMMITMENT"), QueryVerb::Other);
        assert_eq!(query_verb("TRUNCATE TABLE t"), QueryVerb::Ddl);
        // MASTER M-38/M-39: statement-format DML and rollbacks.
        assert_eq!(query_verb("INSERT INTO t VALUES (1)"), QueryVerb::Dml);
        assert_eq!(query_verb("/* app */ update t set v = 1"), QueryVerb::Dml);
        assert_eq!(query_verb("DELETE FROM t"), QueryVerb::Dml);
        assert_eq!(query_verb("REPLACE INTO t VALUES (1)"), QueryVerb::Dml);
        assert_eq!(
            query_verb("LOAD DATA INFILE 'x' INTO TABLE t"),
            QueryVerb::Dml
        );
        assert_eq!(query_verb("ROLLBACK"), QueryVerb::Rollback);
        assert_eq!(query_verb("rollback work"), QueryVerb::Rollback);
        assert_eq!(
            query_verb("ROLLBACK TO SAVEPOINT s1"),
            QueryVerb::RollbackTo
        );
        assert_eq!(query_verb("ROLLBACK TO `s1`"), QueryVerb::RollbackTo);
        assert_eq!(query_verb("INSERTION"), QueryVerb::Other);
        assert_eq!(query_verb("create table t (id int)"), QueryVerb::Ddl);
        // The first cut pinned the bug here: a leading comment made the
        // verb Other and the TRUNCATE was silently dropped (MASTER M-37).
        assert_eq!(query_verb("/* leading */ TRUNCATE t"), QueryVerb::Ddl);
        // A byte at the old fixed-slice boundary that is not a char boundary:
        // the fixed-slice spellings panicked here; the classifier must not.
        assert_eq!(query_verb("12345é"), QueryVerb::Other);
        assert!(starts_with_word("truncate t", "truncate"));
        assert!(!starts_with_word("truncated", "truncate"));
        assert!(!starts_with_word("beginning", "begin"));
        assert!(is_ddl("drop table t"));
        assert!(!is_ddl("commit"));
    }
}

#[cfg(test)]
mod truncate_tests {
    use super::*;
    use crate::wire::pgoutput::Cell;

    /// P2/T2: a multi-byte name never panics, `tablex` is a table name, and a
    /// leading comment is skipped the way query_verb skips it.
    #[test]
    fn a_truncate_target_survives_multibyte_names_and_comments() {
        assert_eq!(
            truncate_target("TRUNCATE 表名", "bench").as_deref(),
            Some("bench.表名")
        );
        assert_eq!(
            truncate_target("TRUNCATE tablex", "b").as_deref(),
            Some("b.tablex")
        );
        assert_eq!(
            truncate_target("TRUNCATE TABLE tablex", "b").as_deref(),
            Some("b.tablex")
        );
        assert_eq!(
            truncate_target(strip_leading_noise("/* app */ TRUNCATE t"), "b").as_deref(),
            Some("b.t")
        );
    }

    /// MySQL writes TRUNCATE as a QUERY event, so the table name has to come out
    /// of the statement text. These are the spellings a server actually emits —
    /// the binlog carries what the client wrote, so all of them occur.
    #[test]
    fn a_truncate_names_its_table_in_every_spelling_mysql_emits() {
        for (sql, want) in [
            ("TRUNCATE TABLE t", "bench.t"),
            ("truncate table t", "bench.t"),
            ("TRUNCATE t", "bench.t"),
            ("TRUNCATE TABLE `t`", "bench.t"),
            ("TRUNCATE TABLE `bench`.`t`", "bench.t"),
            ("TRUNCATE TABLE other.t", "other.t"),
            ("  TRUNCATE   TABLE   t ;", "bench.t"),
        ] {
            assert_eq!(
                truncate_target(sql, "bench").as_deref(),
                Some(want),
                "{sql}"
            );
        }
        // Not a truncate at all.
        for sql in [
            "DROP TABLE t",
            "ALTER TABLE t ADD c INT",
            "INSERT INTO t VALUES (1)",
        ] {
            assert_eq!(truncate_target(sql, "bench"), None, "{sql}");
        }
        // A truncate whose target cannot be read returns None — the caller turns
        // that into a refusal, never a skip.
        assert_eq!(truncate_target("TRUNCATE TABLE", "bench"), None);
        assert_eq!(truncate_target("TRUNCATE", "bench"), None);
    }

    /// A2. A window holding a table's TRUNCATE and nothing else of it: the
    /// op builds the table's body itself, on both lanes, and the sealed window
    /// carries the table's layout. 0.56.0's replica lane found no collapser (the
    /// first ROWS event built it) and skipped the op, or parked it and wiped
    /// into a body with no layout at the window's end; every apply then failed
    /// for want of a column list, on every run (audit §3.4).
    #[test]
    fn drain_tx_truncate_only_builds_window() {
        use std::collections::HashMap;
        let l = Layout::for_test(&["id", "v"], &[], &["id"]);
        let layouts: HashMap<String, Arc<Layout>> =
            [("bench.t".to_string(), l.clone())].into_iter().collect();
        let slots: Vec<Arc<str>> = vec![Arc::from("bench.t"), Arc::from("bench.other")];

        // replica lane: no body yet, only the truncate
        let mut collapsers: HashMap<String, Collapser> = HashMap::new();
        let mut buf = vec![(0u32, TxOp::Truncate)];
        drain_tx(
            &mut buf,
            &slots,
            false,
            false,
            &layouts,
            &mut HashMap::new(),
            &mut collapsers,
            0,
        )
        .expect("drain");
        let w = collapsers
            .remove("bench.t")
            .expect("the truncate built the table's body")
            .seal("bench.t")
            .unwrap();
        assert!(
            w.body().truncate,
            "the replica window must carry the truncate"
        );
        assert_eq!(w.layout(), &*l, "…and the table's layout");

        // changelog lane: one T record, and the layout
        let mut changelogs: HashMap<String, Changes> = HashMap::new();
        let mut buf = vec![(0u32, TxOp::Truncate)];
        drain_tx(
            &mut buf,
            &slots,
            true,
            false,
            &layouts,
            &mut changelogs,
            &mut HashMap::new(),
            0,
        )
        .expect("drain");
        let w = changelogs
            .remove("bench.t")
            .expect("the truncate built the table's body")
            .seal("bench.t")
            .unwrap();
        let ops: Vec<_> = w.body().events.iter().map(|e| e.op).collect();
        assert_eq!(ops, [crate::logbased::changelog::ChangeOp::Truncate]);
        assert_eq!(w.layout(), &*l);

        // An op of a table with no layout is a broken invariant, and says so:
        // 0.56.0 dropped it without a word.
        for changelog in [false, true] {
            let cell = |s: &str| Cell::Text(bytes::Bytes::copy_from_slice(s.as_bytes()));
            let mut buf = vec![(
                1u32,
                TxOp::Insert(Tuple::from_cells(&[cell("1"), cell("x")])),
            )];
            let e = drain_tx(
                &mut buf,
                &slots,
                changelog,
                false,
                &layouts,
                &mut HashMap::new(),
                &mut HashMap::new(),
                0,
            )
            .expect_err("an op with no layout");
            assert!(e.to_string().contains("bench.other"), "{e}");
        }
    }

    /// The truncate lands IN ORDER with the rows around it: rows before it are
    /// wiped with the table, rows after it survive.
    #[test]
    fn a_truncate_lands_between_the_rows_around_it() {
        use std::collections::HashMap;
        let cell = |s: &str| Cell::Text(bytes::Bytes::copy_from_slice(s.as_bytes()));
        let ins = |k: &str| TxOp::Insert(Tuple::from_cells(&[cell(k), cell("x")]));
        let l = Layout::for_test(&["id", "v"], &[], &["id"]);
        let layouts: HashMap<String, Arc<Layout>> =
            [("bench.t".to_string(), l)].into_iter().collect();
        let slots: Vec<Arc<str>> = vec![Arc::from("bench.t")];
        let mut collapsers: HashMap<String, Collapser> = HashMap::new();
        let mut buf = vec![(0u32, ins("1")), (0u32, TxOp::Truncate), (0u32, ins("2"))];
        drain_tx(
            &mut buf,
            &slots,
            false,
            false,
            &layouts,
            &mut HashMap::new(),
            &mut collapsers,
            0,
        )
        .expect("drain");
        let w = collapsers
            .remove("bench.t")
            .unwrap()
            .seal("bench.t")
            .unwrap();
        assert!(w.body().truncate);
        assert_eq!(
            w.body()
                .upserts
                .iter()
                .map(|t| t.to_cells()[0].clone())
                .collect::<Vec<_>>(),
            [cell("2")]
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P2: a table dropped after its changes names the drop and the recovery.
    #[test]
    fn a_dropped_table_says_how_to_recover() {
        let m = dropped_mid_backlog("bench", "t").to_string();
        assert!(
            m.contains("dropped or renamed") && m.contains("tables="),
            "{m}"
        );
    }

    /// P2: a position past 4 GiB is refused, not wrapped.
    #[test]
    fn a_position_past_u32_is_refused() {
        assert_eq!(pos_u32("binlog.000001", 5).unwrap(), 5);
        let e = pos_u32("binlog.000001", (1 << 32) | 5)
            .unwrap_err()
            .to_string();
        assert!(e.contains("4 GiB") && e.contains("binlog.000001"), "{e}");
    }

    /// P2/T1: a rows body under its 6-byte table id is an error, not a panic.
    #[test]
    fn a_short_rows_body_is_refused() {
        assert!(rows_table_id(&[1, 2, 3]).is_err());
        assert_eq!(rows_table_id(&[7, 0, 0, 0, 0, 0, 0xAA]).unwrap(), 7);
    }

    /// P2: COLUMN_TYPE as MySQL 8.0 / MariaDB 10.6 write it for labels
    /// a\b, x'y, n<LF>l, z<NUL>z (captured live).
    #[test]
    fn enum_labels_are_unescaped_the_way_the_server_escaped_them() {
        let got = enum_set_labels("enum('a\\\\b','x''y','n\\nl','z\\0z')").unwrap();
        assert_eq!(*got, vec!["a\\b", "x'y", "n\nl", "z\0z"]);
        assert_eq!(*enum_set_labels("set('t\tab')").unwrap(), vec!["t\tab"]);
    }

    #[test]
    fn watermarks_pack_monotonically_across_files() {
        let a = pack_pos("binlog.000007", 4);
        let b = pack_pos("binlog.000007", 900);
        let c = pack_pos("binlog.000008", 4);
        assert!(a < b && b < c, "{a} {b} {c}");
        assert_eq!(unpack(b), (7, 900));
        // A 4 GiB-1 position still fits beside the file ordinal.
        let big = pack_pos("binlog.000009", u32::MAX);
        assert_eq!(unpack(big), (9, u32::MAX));
        assert!(big > c);
        assert_eq!(file_name("binlog", 9), "binlog.000009");
    }

    #[test]
    fn ddl_is_recognised_but_dml_and_begin_are_not() {
        for s in [
            "ALTER TABLE t ADD c INT",
            "create table x(i int)",
            "  DROP TABLE t",
            "TRUNCATE t",
        ] {
            assert!(is_ddl(s), "{s}");
        }
        for s in ["BEGIN", "INSERT INTO t VALUES (1)", "COMMIT", "SAVEPOINT s"] {
            assert!(!is_ddl(s), "{s}");
        }
    }

    #[test]
    fn raw_decode_pool_releases_arc_before_try_unwrap() {
        let cols = vec![bl::ColDef {
            kind: 3, // MT_LONG
            meta: 0,
            nullable: false,
            unsigned: false,
            binary: false,
            labels: None,
            charset: bl::ColCharset::RawBytes,
        }];
        let plan = Arc::new(bl::BinlogRawPlan::new(&cols, &[0]).expect("plan"));
        let pk_mask = Arc::new(vec![true]);
        // Minimal 1-row WRITE_ROWS_V2 event (19-byte header + body).
        let mut raw = vec![0u8; bl::HEADER_LEN];
        raw.extend_from_slice(&[1, 0, 0, 0, 0, 0]); // table_id
        raw.extend_from_slice(&[0, 0]); // flags
        raw.extend_from_slice(&[2, 0]); // extra len = 2
        raw.push(1); // ncols = 1
        raw.push(0x01); // present bitmap
        raw.push(0x00); // null bitmap
        raw.extend_from_slice(&42i32.to_le_bytes()); // row pk = 42
        let body_len = (raw.len() - bl::HEADER_LEN) as u32;
        let raw_bytes = bytes::Bytes::from(raw);
        let pool = RawDecodePool::new(3);
        for _ in 0..200 {
            let batch: Vec<RawTxEvent> = (0..16)
                .map(|_| RawTxEvent {
                    slot: 0,
                    table_id: 1,
                    kind: 30, // EV_WRITE_ROWS
                    body_len,
                    raw: raw_bytes.clone(),
                    plan: plan.clone(),
                    pk_mask: pk_mask.clone(),
                })
                .collect();
            let (returned, decoded) = pool.decode_batch(batch, 4);
            assert_eq!(returned.len(), 16);
            assert_eq!(decoded.len(), 16);
            for r in decoded {
                let ops = r.unwrap().unwrap();
                assert_eq!(ops.len(), 1);
            }
        }
    }

    #[test]
    fn spill_raw_tx_streams_to_disk_and_replays_in_order() {
        let cols = vec![
            bl::ColDef {
                kind: 3, // MT_LONG
                meta: 0,
                nullable: false,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
            bl::ColDef {
                kind: 8, // MT_LONGLONG
                meta: 0,
                nullable: true,
                unsigned: false,
                binary: false,
                labels: None,
                charset: bl::ColCharset::RawBytes,
            },
        ];
        let plan = Arc::new(bl::BinlogRawPlan::new(&cols, &[0]).expect("plan"));
        let pk_mask = Arc::new(vec![true, false]);
        let mut maps = HashMap::new();
        maps.insert(
            1u64,
            bl::TableMap {
                table_id: 1,
                db: "bench".to_string(),
                table: "tc_y".to_string(),
                cols,
                col_names: None,
                raw_charset_tlv: None,
            },
        );
        let slot_names: Vec<Arc<str>> = vec![Arc::from("bench.tc_y")];
        let mut raw_tx = Vec::new();
        for ev_idx in 0..3i32 {
            let mut raw = vec![0u8; bl::HEADER_LEN];
            raw.extend_from_slice(&[1, 0, 0, 0, 0, 0]); // table_id
            raw.extend_from_slice(&[0, 0]); // flags
            raw.extend_from_slice(&[2, 0]); // extra len = 2
            raw.push(2); // ncols = 2
            raw.push(0x03); // present1
            raw.push(0x03); // present2 (UPDATE)
            for row_i in 0..2i32 {
                let id = ev_idx * 2 + row_i + 1;
                // before image
                raw.push(0x00);
                raw.extend_from_slice(&id.to_le_bytes());
                raw.extend_from_slice(&(i64::from(id) * 10).to_le_bytes());
                // after image
                raw.push(0x00);
                raw.extend_from_slice(&id.to_le_bytes());
                raw.extend_from_slice(&(i64::from(id) * 10 + 1).to_le_bytes());
            }
            let body_len = (raw.len() - bl::HEADER_LEN) as u32;
            let body = &raw[bl::HEADER_LEN..];
            let (rows, payload) = bl::count_raw_rows(body, 31, &plan).expect("count_raw_rows");
            assert_eq!(rows, 2);
            assert!(payload > 0);
            raw_tx.push(RawTxEvent {
                slot: 0,
                table_id: 1,
                kind: 31, // EV_UPDATE_ROWS
                body_len,
                raw: bytes::Bytes::from(raw),
                plan: plan.clone(),
                pk_mask: pk_mask.clone(),
            });
        }
        let mut spill: Option<TxSpill> = None;
        spill_raw_tx(&mut raw_tx, &maps, &slot_names, &mut spill).expect("spill_raw_tx");
        assert!(raw_tx.is_empty());
        let (f, names) = spill.take().expect("spill created");
        let mut replay = MyReplay {
            file: Some(f.into_reader().expect("reader")),
            tail: Vec::new().into_iter(),
            names,
            commit: 99,
            k: 0,
            ncols: HashMap::new(),
        };
        let mut seen = Vec::new();
        while let Some((tname, op)) = replay.next_op().expect("next_op") {
            assert_eq!(tname.as_ref(), "bench.tc_y");
            match op {
                TxOp::Update(_, after) => {
                    let id = match after.get(0) {
                        Some(crate::wire::pgoutput::Cellv::Text(b)) => {
                            std::str::from_utf8(b).unwrap().to_string()
                        }
                        other => panic!("unexpected pk cell: {other:?}"),
                    };
                    let val = match after.get(1) {
                        Some(crate::wire::pgoutput::Cellv::Text(b)) => {
                            std::str::from_utf8(b).unwrap().to_string()
                        }
                        other => panic!("unexpected val cell: {other:?}"),
                    };
                    seen.push((id, val));
                }
                _ => panic!("expected Update op"),
            }
        }
        assert_eq!(
            seen,
            vec![
                ("1".to_string(), "11".to_string()),
                ("2".to_string(), "21".to_string()),
                ("3".to_string(), "31".to_string()),
                ("4".to_string(), "41".to_string()),
                ("5".to_string(), "51".to_string()),
                ("6".to_string(), "61".to_string()),
            ]
        );
    }

    #[test]
    fn mysql_col_state_refuses_first_and_after_while_writing() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let st = MyColState::from_cols(&s(&["id", "email", "note"]), false, false);
        // ADD s0 FIRST: catalog [s0, id, email, note], pre-DDL event N=3 -> REFUSED.
        let err = check_mysql_table_map_cols(
            "app.users",
            3,
            &s(&["s0", "id", "email", "note"]),
            Some(&st),
            None,
            false,
        )
        .unwrap_err();
        assert!(err.contains("in the source catalog"), "{err}");
        assert!(err.contains("the binlog events in this window"), "{err}");
        assert!(err.to_ascii_lowercase().contains("changing columns again will not recover it"), "{err}");

        // ADD s0 AFTER id: catalog [id, s0, email, note], pre-DDL event N=3 -> REFUSED.
        assert!(check_mysql_table_map_cols(
            "app.users",
            3,
            &s(&["id", "s0", "email", "note"]),
            Some(&st),
            None,
            false,
        )
        .is_err());

        // ADD extra at end: catalog [id, email, note, extra], pre-DDL event N=3 -> ACCEPTED.
        assert!(check_mysql_table_map_cols(
            "app.users",
            3,
            &s(&["id", "email", "note", "extra"]),
            Some(&st),
            None,
            false,
        )
        .is_ok());

        // Multiple ADD at end: catalog [id, email, note, a, b], events N=3 and N=4 -> ACCEPTED.
        assert!(check_mysql_table_map_cols(
            "app.users",
            3,
            &s(&["id", "email", "note", "a", "b"]),
            Some(&st),
            None,
            false,
        )
        .is_ok());
        assert!(check_mysql_table_map_cols(
            "app.users",
            4,
            &s(&["id", "email", "note", "a", "b"]),
            Some(&st),
            None,
            false,
        )
        .is_ok());

        // ADD a at end, then ADD b AFTER id: catalog [id, b, email, note, a], event N=4 -> REFUSED.
        assert!(check_mysql_table_map_cols(
            "app.users",
            4,
            &s(&["id", "b", "email", "note", "a"]),
            Some(&st),
            None,
            false,
        )
        .is_err());
    }

    #[test]
    fn mysql_col_state_refusal_latch_blocks_self_fix_modify_after() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // After ADD s0 FIRST was refused and latched, customer runs MODIFY s0 AFTER v:
        // catalog [id, v, s0] now starts with [id, v] and N=3 matches len, yet latch MUST refuse!
        let latched = MyColState::from_cols(&s(&["id", "v"]), false, true);
        let err = check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["id", "v", "s0"]),
            Some(&latched),
            None,
            true,
        )
        .unwrap_err();
        assert!(err.contains("changing columns again will not recover it"), "{err}");
        // next_mysql_col_state never clears a refused latch.
        assert!(next_mysql_col_state(
            Some(&latched),
            Some(&s(&["id", "v", "s0"])),
            Some(&s(&["id", "v", "s0"])),
            None,
            Some(3),
            true,
            true,
            true,
        )
        .is_none());
    }

    #[test]
    fn mysql_col_state_reorder_idle_vs_writing_and_small_window_ddl_pending() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let st = MyColState::from_cols(&s(&["id", "a", "b"]), false, false);
        let reordered = s(&["id", "b", "a"]);

        // Pre-DDL row (N=3) arriving BEFORE DDL passes -> REFUSED.
        assert!(
            check_mysql_table_map_cols("app.t", 3, &reordered, Some(&st), None, false).is_err()
        );
        // Idle table: DDL passed first -> post-DDL row (N=3) ACCEPTED.
        assert!(
            check_mysql_table_map_cols("app.t", 3, &reordered, Some(&st), None, true).is_ok()
        );

        // Small window cut AFTER DDL on idle table, BEFORE stop_line -> sets ddl_pending=true.
        let cut = next_mysql_col_state(
            Some(&st),
            None,
            Some(&reordered),
            None,
            None,
            true,
            true,
            false,
        )
        .expect("ddl_pending update");
        assert_eq!(
            cut,
            MyColState::from_cols(&s(&["id", "a", "b"]), true, false)
        );

        // Next window (even after restart, ddl_seen_in_stream=false):
        // N == catalog len accepted, N < catalog len refused!
        assert!(
            check_mysql_table_map_cols("app.t", 3, &reordered, Some(&cut), None, false).is_ok()
        );
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["id", "b", "a", "extra"]),
            Some(&cut),
            None,
            false,
        )
        .is_err());

        // Reaching stop_line with proof_cols=Some(reordered) clears ddl_pending and stores reordered.
        let done = next_mysql_col_state(
            Some(&cut),
            Some(&reordered),
            Some(&reordered),
            None,
            Some(3),
            false,
            false,
            true,
        )
        .expect("clear ddl_pending");
        assert_eq!(
            done,
            MyColState::from_cols(&reordered, false, false)
        );
    }

    #[test]
    fn mysql_col_state_add_between_stop_line_and_fetch_schema_does_not_grow_early() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let st = MyColState::from_cols(&s(&["id", "v"]), false, false);
        // ADD a at end occurred AFTER stop_line was captured, BEFORE fetch_schema ran.
        // Proof read before stop_line was [id, v] (or None if capped).
        // Window only applied 2-col events (or 0 events) up to stop_line -> cols MUST stay [id, v]!
        assert_eq!(
            next_mysql_col_state(
                Some(&st),
                Some(&s(&["id", "v"])),
                Some(&s(&["id", "v", "a"])),
                None,
                Some(2),
                false,
                false,
                true,
            ),
            None
        );
        assert_eq!(
            next_mysql_col_state(
                Some(&st),
                None,
                Some(&s(&["id", "v", "a"])),
                None,
                None,
                false,
                false,
                true,
            ),
            None
        );
        // Once a 3-col event actually applies (without proof), cols grows to [id, v, a].
        assert_eq!(
            next_mysql_col_state(
                Some(&st),
                None,
                Some(&s(&["id", "v", "a"])),
                None,
                Some(3),
                false,
                false,
                true,
            ),
            Some(MyColState::from_cols(&s(&["id", "v", "a"]), false, false))
        );
        // Non-prefix catalog change without proof (ddl_seen=false): must NOT overwrite stored cols!
        assert_eq!(
            next_mysql_col_state(
                Some(&st),
                None,
                Some(&s(&["s0", "id", "v"])),
                None,
                None,
                false,
                false,
                true,
            ),
            None
        );
    }

    #[test]
    fn mysql_col_state_upgrade_fallback_handles_dropped_col_and_refuses_first() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // Destination has leftover dropped column `old`: [id, old, v].
        // Source dropped `old` earlier, now ran ADD extra at end -> [id, v, extra], event N=2.
        // Filtered dest cols = [id, v], set matches [id, v] -> ACCEPTED (no false refusal!).
        assert!(check_mysql_table_map_cols(
            "app.t",
            2,
            &s(&["id", "v", "extra"]),
            None,
            Some(&s(&["id", "old", "v"])),
            false,
        )
        .is_ok());

        // Same upgraded table, but ADD s0 FIRST -> [s0, id, v], event N=2.
        // Filtered dest [id, v] != {s0, id} -> REFUSED!
        assert!(check_mysql_table_map_cols(
            "app.t",
            2,
            &s(&["s0", "id", "v"]),
            None,
            Some(&s(&["id", "old", "v"])),
            false,
        )
        .is_err());

        // Destination columns unreadable -> fail closed (REFUSED)!
        assert!(check_mysql_table_map_cols(
            "app.t",
            2,
            &s(&["id", "v", "extra"]),
            None,
            None,
            false,
        )
        .is_err());
    }

    #[test]
    fn alter_target_parses_mysql_and_mariadb_forms() {
        assert_eq!(
            alter_target("ALTER TABLE orders ADD COLUMN x INT FIRST", "app").as_deref(),
            Some("app.orders")
        );
        assert_eq!(
            alter_target("/* app */ ALTER IGNORE TABLE `shop`.`items` MODIFY v INT AFTER id", "app")
                .as_deref(),
            Some("shop.items")
        );
        assert_eq!(
            alter_target("ALTER TABLE IF EXISTS `users` ADD COLUMN a INT", "app").as_deref(),
            Some("app.users")
        );
        // Quoted identifiers with spaces, escaped backticks, double quotes, and spaced dot:
        assert_eq!(
            alter_target("ALTER TABLE `my table` ADD COLUMN x INT", "app").as_deref(),
            Some("app.my table")
        );
        assert_eq!(
            alter_target("ALTER TABLE `a``b` ADD COLUMN x INT", "app").as_deref(),
            Some("app.a`b")
        );
        assert_eq!(
            alter_target("ALTER TABLE `shop` . `my items` ADD COLUMN x INT", "app").as_deref(),
            Some("shop.my items")
        );
        assert_eq!(
            alter_target("ALTER TABLE \"shop\".\"my items\" MODIFY x INT FIRST", "app").as_deref(),
            Some("shop.my items")
        );
        assert_eq!(alter_target("CREATE TABLE t (id INT)", "app"), None);
        assert_eq!(alter_target("ALTER TABLE `unterminated", "app"), None);
    }

    #[test]
    fn mysql_col_proof_handles_idle_add_window_cut_and_capped_passes() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let tracked = vec!["app.t".to_string(), "app.other".to_string()];
        let floors = HashMap::new();

        // Idle ADD a at end -> Cycle 1 verifies & stores [id, v, a] (writes NOTHING
        // when unchanged). Then row N=3 + ADD b AFTER v -> Cycle 2 REFUSES!
        let init = MyColState::from_cols(&s(&["id", "v"]), false, false);
        // Verification round after ADD a at end proves [id, v, a].
        let after_c1 = next_mysql_col_state(
            Some(&init),
            Some(&s(&["id", "v", "a"])),
            Some(&s(&["id", "v", "a"])),
            None,
            None,
            false,
            true,
            true,
        )
        .expect("idle ADD at end must advance stored cols on proof");
        assert!(after_c1.matches_exact(&s(&["id", "v", "a"])));
        // Next idle cycle with same proof -> None (zero writes!).
        assert_eq!(
            next_mysql_col_state(
                Some(&after_c1),
                Some(&s(&["id", "v", "a"])),
                Some(&s(&["id", "v", "a"])),
                None,
                None,
                false,
                false,
                true,
            ),
            None
        );
        // Cycle 2: row N=3 written, then ADD b AFTER v -> catalog [id, v, b, a]. Must REFUSE!
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["id", "v", "b", "a"]),
            Some(&after_c1),
            None,
            false,
        )
        .is_err());

        // Idle ADD a, c -> Cycle 1 proves [id, v, a, c];
        // then MODIFY c AFTER v -> catalog [id, v, c, a], row N=4 before DDL -> REFUSED!
        let after_ac = next_mysql_col_state(
            Some(&init),
            Some(&s(&["id", "v", "a", "c"])),
            Some(&s(&["id", "v", "a", "c"])),
            None,
            None,
            false,
            true,
            true,
        )
        .unwrap();
        assert!(check_mysql_table_map_cols(
            "app.t",
            4,
            &s(&["id", "v", "c", "a"]),
            Some(&after_ac),
            None,
            false,
        )
        .is_err());

        // Window cut right after DDL: R = [id, v]; before stop_line: row (N=2), ADD s FIRST, row (N=3).
        // Window 1 cuts right after ADD s FIRST -> proof for app.t is REMOVED (sibling keeps proof!).
        let mut proofs = HashMap::from([
            ("app.t".to_string(), s(&["id", "v"])),
            ("app.other".to_string(), s(&["id", "x"])),
        ]);
        let hit = apply_ddl_to_col_proofs(
            &mut proofs,
            "ALTER TABLE `t` ADD COLUMN s INT FIRST",
            "app",
            &tracked,
            &floors,
            Some(200),
        );
        assert_eq!(hit.as_deref(), Some("app.t"));
        assert!(!proofs.contains_key("app.t"));
        assert_eq!(proofs.get("app.other"), Some(&s(&["id", "x"])));
        // Window 1 saves ddl_pending=true.
        let w1 = next_mysql_col_state(
            Some(&init),
            None,
            Some(&s(&["s", "id", "v"])),
            None,
            Some(2),
            true,
            true,
            false,
        )
        .unwrap();
        assert!(w1.ddl_pending);
        // Window 2 reaches stop_line with NO proof for app.t -> MUST NOT overwrite with stale R=[id, v]!
        let w2 = next_mysql_col_state(
            Some(&w1),
            proofs.get("app.t").map(Vec::as_slice),
            Some(&s(&["s", "id", "v"])),
            None,
            Some(3),
            false,
            true,
            true,
        );
        assert!(w2.is_none()); // stays w1 (ddl_pending=true), never reverts to stale R!
        // Verification round reads fresh R'=[s, id, v] and proves it -> clears ddl_pending!
        let verified = next_mysql_col_state(
            Some(&w1),
            Some(&s(&["s", "id", "v"])),
            Some(&s(&["s", "id", "v"])),
            None,
            None,
            false,
            true,
            true,
        )
        .unwrap();
        assert_eq!(
            verified,
            MyColState::from_cols(&s(&["s", "id", "v"]), false, false)
        );
        // Next cycle: N=3 with [s, id, v] -> ACCEPTED!
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["s", "id", "v"]),
            Some(&verified),
            None,
            false,
        )
        .is_ok());

        // Capped pass (cap < live) -> NO proof! Lagging table [id, v] idle before cap;
        // after cap: row N=2 then ADD a -> R=[id, v, a]. Stored MUST stay [id, v]!
        assert_eq!(
            next_mysql_col_state(
                Some(&init),
                None, // cap < live -> no proof
                Some(&s(&["id", "v", "a"])),
                None,
                None,
                false,
                false,
                true,
            ),
            None
        );
        // Next cycle (no cap): pre-DDL row N=2 with catalog [id, v, a] -> ACCEPTED!
        assert!(check_mysql_table_map_cols(
            "app.t",
            2,
            &s(&["id", "v", "a"]),
            Some(&init),
            None,
            false,
        )
        .is_ok());

        // Capped pass (cap < live) -> NO proof! Lagging table [id, a, b] idle before cap;
        // after cap: row N=3 then MODIFY b AFTER id -> R=[id, b, a]. Stored MUST stay [id, a, b]!
        let ab = MyColState::from_cols(&s(&["id", "a", "b"]), false, false);
        assert_eq!(
            next_mysql_col_state(
                Some(&ab),
                None, // cap < live -> no proof
                Some(&s(&["id", "b", "a"])),
                None,
                None,
                false,
                false,
                true,
            ),
            None
        );
        // Next cycle: pre-DDL row N=3 with catalog [id, b, a] vs stored [id, a, b] -> REFUSED!
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["id", "b", "a"]),
            Some(&ab),
            None,
            false,
        )
        .is_err());

        // Unparseable ALTER/RENAME clears ALL proofs!
        let mut proofs2 = HashMap::from([
            ("app.t".to_string(), s(&["id", "v"])),
            ("app.other".to_string(), s(&["id", "x"])),
        ]);
        apply_ddl_to_col_proofs(&mut proofs2, "ALTER TABLE `broken", "app", &tracked, &floors, Some(300));
        assert!(proofs2.is_empty());
        let mut proofs3 = HashMap::from([("app.t".to_string(), s(&["id", "v"]))]);
        apply_ddl_to_col_proofs(&mut proofs3, "RENAME TABLE x TO y", "app", &tracked, &floors, Some(300));
        assert!(proofs3.is_empty());
    }

    fn run_mysql_col_proof_randomized_oracle(force_digest: bool) {
        #[derive(Clone, Debug)]
        enum Ev {
            Row(Vec<String>),
            Ddl {
                cols_after: Vec<String>,
                sql: String,
                non_prefix: bool,
            },
        }
        // Simple deterministic xorshift64 PRNG (zero extra dev-dependencies).
        let mut seed: u64 = 0x5EED_2026_1225_0001;
        let mut next_u64 = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        for trial in 0..250usize {
            let mut live_cols = vec!["id".to_string(), "v".to_string()];
            let mut col_seq = 0usize;
            let mut binlog: Vec<Ev> = Vec::new();
            let mut wm = 0usize;
            let mut stored = MyColState::from_cols_with_mode(&live_cols, false, false, force_digest);
            assert!(stored.to_json().chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT);
            let mut ever_non_prefix = false;
            let tracked = vec!["app.t".to_string()];
            let floors = HashMap::new();

            // Run 12 simulated cycles per trial.
            for _cycle in 0..12 {
                // Emit 0..6 events before resolve().
                let n_pre = (next_u64() % 6) as usize;
                let mut ddls_in_gap = 0usize;
                let mut writes_between_ddls = false;
                let mut saw_write_since_ddl = false;
                for _ in 0..n_pre {
                    let roll = next_u64() % 10;
                    if roll < 6 {
                        binlog.push(Ev::Row(live_cols.clone()));
                        if ddls_in_gap > 0 {
                            saw_write_since_ddl = true;
                        }
                    } else if roll < 8 {
                        // ADD at end
                        col_seq += 1;
                        let name = format!("c{col_seq}");
                        live_cols.push(name.clone());
                        if saw_write_since_ddl {
                            writes_between_ddls = true;
                        }
                        ddls_in_gap += 1;
                        saw_write_since_ddl = false;
                        binlog.push(Ev::Ddl {
                            cols_after: live_cols.clone(),
                            sql: format!("ALTER TABLE `t` ADD COLUMN `{name}` INT"),
                            non_prefix: false,
                        });
                    } else if roll == 8 {
                        // ADD FIRST or AFTER id
                        col_seq += 1;
                        let name = format!("m{col_seq}");
                        let pos = if next_u64() % 2 == 0 { 0 } else { 1 };
                        live_cols.insert(pos, name.clone());
                        ever_non_prefix = true;
                        if saw_write_since_ddl {
                            writes_between_ddls = true;
                        }
                        ddls_in_gap += 1;
                        saw_write_since_ddl = false;
                        binlog.push(Ev::Ddl {
                            cols_after: live_cols.clone(),
                            sql: format!("ALTER TABLE `t` ADD COLUMN `{name}` INT FIRST"),
                            non_prefix: true,
                        });
                    } else if live_cols.len() >= 3 {
                        // MODIFY reorder: move last column to index 1
                        let last = live_cols.pop().unwrap();
                        live_cols.insert(1, last.clone());
                        ever_non_prefix = true;
                        if saw_write_since_ddl {
                            writes_between_ddls = true;
                        }
                        ddls_in_gap += 1;
                        saw_write_since_ddl = false;
                        binlog.push(Ev::Ddl {
                            cols_after: live_cols.clone(),
                            sql: format!("ALTER TABLE `t` MODIFY COLUMN `{last}` INT AFTER `id`"),
                            non_prefix: true,
                        });
                    }
                }
                // Possibly inject 1 event between resolve() and stop_line (25% chance).
                let mut r_cols = live_cols.clone();
                if next_u64() % 4 == 0 {
                    if next_u64() % 2 == 0 {
                        binlog.push(Ev::Row(live_cols.clone()));
                        if ddls_in_gap > 0 {
                            saw_write_since_ddl = true;
                        }
                    } else {
                        col_seq += 1;
                        let name = format!("e{col_seq}");
                        live_cols.push(name.clone());
                        if saw_write_since_ddl {
                            writes_between_ddls = true;
                        }
                        ddls_in_gap += 1;
                        saw_write_since_ddl = false;
                        binlog.push(Ev::Ddl {
                            cols_after: live_cols.clone(),
                            sql: format!("ALTER TABLE `t` ADD COLUMN `{name}` INT"),
                            non_prefix: false,
                        });
                    }
                }
                let two_alters_with_writes = ddls_in_gap >= 2 && writes_between_ddls;
                let live_pos = binlog.len();
                // Sometimes start the cycle with cap < live_pos (25% chance when backlog >= 2),
                // then continue in the SAME cycle with an uncapped pass to live!
                let initial_cap = if live_pos > wm + 1 && next_u64() % 4 == 0 {
                    Some(wm + 1 + ((next_u64() as usize) % (live_pos - wm - 1)))
                } else {
                    None
                };
                let mut refused_this_cycle = false;
                let pass_caps: Vec<Option<usize>> = match initial_cap {
                    Some(c) => vec![Some(c), None],
                    None => vec![None],
                };

                for (pass_idx, cap) in pass_caps.into_iter().enumerate() {
                    if pass_idx > 0 {
                        // Each subsequent pass reads fresh R strictly before P!
                        r_cols = live_cols.clone();
                    }
                    let pass_live = binlog.len();
                    let mut stop_line = cap.map_or(pass_live, |c| c.min(pass_live));
                    let at_live = cap.is_none_or(|c| c >= pass_live);

                    // Caught-up shortcut
                    if wm >= stop_line {
                        if at_live && !stored.refused {
                            if let Some(next) = next_mysql_col_state(
                                Some(&stored),
                                Some(&r_cols),
                                Some(&r_cols),
                                None,
                                None,
                                false,
                                false,
                                true,
                            ) {
                                stored = next;
                            }
                        }
                        continue;
                    }

                    let mut proofs: HashMap<String, Vec<String>> = HashMap::new();
                    if at_live {
                        proofs.insert("app.t".to_string(), r_cols.clone());
                    }
                    let mut ddl_seen_in_stream = false;
                    let mut verify_rounds = 0u8;

                    // Drain windows up to stop_line (with random window cuts and verification rounds).
                    loop {
                        let win_budget = 1 + ((next_u64() % 3) as usize);
                        let mut taken = 0usize;
                        let mut ddl_passed_in_window = false;
                        let mut applied_ncols: Option<usize> = None;
                        let mut hit_budget = false;

                        while wm < stop_line {
                            match &binlog[wm] {
                                Ev::Row(true_cols) => {
                                    if stored.refused {
                                        refused_this_cycle = true;
                                        break;
                                    }
                                    let sc = &live_cols;
                                    let chk = check_mysql_table_map_cols(
                                        "app.t",
                                        true_cols.len(),
                                        sc,
                                        Some(&stored),
                                        None,
                                        ddl_seen_in_stream,
                                    );
                                    match chk {
                                        Ok(()) => {
                                            // ORACLE ASSERTION: Every accepted row MUST map every
                                            // column position 0..true_cols.len() to the EXACT same
                                            // column name in `sc` (unless 2 ALTERs with writes in 1 gap)!
                                            let mapped_prefix = &sc[..true_cols.len()];
                                            if !two_alters_with_writes {
                                                assert_eq!(
                                                    mapped_prefix,
                                                    true_cols.as_slice(),
                                                    "trial={trial} SILENT COLUMN SHIFT! stored={stored:?} \
                                                     true={true_cols:?} sc={sc:?} ddl_seen={ddl_seen_in_stream}"
                                                );
                                            }
                                            applied_ncols = Some(true_cols.len());
                                        }
                                        Err(_) => {
                                            // Single pure end-append trial must NEVER false-refuse!
                                            if !ever_non_prefix {
                                                panic!(
                                                    "trial={trial} FALSE REFUSAL on pure end-append! \
                                                     stored={stored:?} true={true_cols:?} sc={sc:?}"
                                                );
                                            }
                                            stored.refused = true;
                                            refused_this_cycle = true;
                                            break;
                                        }
                                    }
                                    wm += 1;
                                    taken += 1;
                                    if taken >= win_budget && wm < stop_line {
                                        hit_budget = true;
                                        break;
                                    }
                                }
                                Ev::Ddl { sql, .. } => {
                                    if apply_ddl_to_col_proofs(
                                        &mut proofs,
                                        sql,
                                        "app",
                                        &tracked,
                                        &floors,
                                        Some((wm + 1) as u64),
                                    )
                                    .is_some()
                                    {
                                        ddl_seen_in_stream = true;
                                        ddl_passed_in_window = true;
                                    }
                                    wm += 1;
                                    // Window cuts right after DDL if anything was taken (or randomly).
                                    if wm < stop_line && (taken > 0 || next_u64() % 2 == 0) {
                                        hit_budget = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if refused_this_cycle {
                            break;
                        }
                        let reached_stop = !hit_budget && wm >= stop_line;
                        let proof_opt = if reached_stop {
                            proofs.get("app.t").map(Vec::as_slice)
                        } else {
                            None
                        };
                        if let Some(next) = next_mysql_col_state_with_mode(
                            Some(&stored),
                            proof_opt,
                            Some(&live_cols),
                            None,
                            applied_ncols,
                            ddl_passed_in_window,
                            ddl_seen_in_stream,
                            reached_stop,
                            force_digest,
                        ) {
                            let j = next.to_json();
                            assert!(j.chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT, "{j}");
                            stored = MyColState::parse_json(&j).expect("round-trip valid");
                        }
                        if reached_stop {
                            if at_live && !proofs.contains_key("app.t") && verify_rounds < 3 {
                                verify_rounds += 1;
                                r_cols = live_cols.clone();
                                proofs.insert("app.t".to_string(), r_cols.clone());
                                let p_new = binlog.len();
                                if p_new <= wm {
                                    if let Some(next) = next_mysql_col_state_with_mode(
                                        Some(&stored),
                                        Some(&r_cols),
                                        Some(&r_cols),
                                        None,
                                        None,
                                        false,
                                        ddl_seen_in_stream,
                                        true,
                                        force_digest,
                                    ) {
                                        let j = next.to_json();
                                        assert!(j.chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT, "{j}");
                                        stored = MyColState::parse_json(&j).expect("round-trip valid");
                                    }
                                    break;
                                } else {
                                    stop_line = p_new;
                                    continue;
                                }
                            }
                            break;
                        }
                    }
                    if refused_this_cycle {
                        break;
                    }
                }
                if refused_this_cycle {
                    // Recovery via Resync: reset to live_cols at binlog.len().
                    wm = binlog.len();
                    stored = MyColState::from_cols_with_mode(&live_cols, false, false, force_digest);
                }
            }
        }
    }

    #[test]
    fn mysql_col_proof_randomized_oracle_never_silently_shifts_and_never_breaks_end_add() {
        run_mysql_col_proof_randomized_oracle(false);
    }

    #[test]
    fn mysql_col_proof_randomized_oracle_forced_digest_matches_inline_guarantees() {
        run_mysql_col_proof_randomized_oracle(true);
    }

    #[test]
    fn mysql_schema_mismatch_error_messages_keep_prefix_and_advice_within_600_chars() {
        for ncols in [3usize, 13, 60, 150] {
            let cols: Vec<String> = (0..ncols)
                .map(|i| format!("very_long_business_column_name_{i:03}"))
                .collect();
            let mut with_extra_first = vec!["inserted_first_col".to_string()];
            with_extra_first.extend(cols.iter().cloned());
            let mut reordered = cols.clone();
            reordered.swap(0, 1);

            let latched = MyColState::from_cols(&cols, false, true);
            let pending = MyColState::from_cols(&cols, true, false);
            let tracked = MyColState::from_cols(&cols, false, false);
            assert!(tracked.to_json().chars().count() <= MYSQL_COLS_JSON_INLINE_LIMIT);

            let cases: Vec<(&str, String)> = vec![
                ("refused", mysql_refused_error("app.orders", ncols, false)),
                (
                    "map_gt_catalog",
                    check_mysql_table_map_cols("app.orders", ncols + 1, &cols, Some(&tracked), None, false)
                        .unwrap_err(),
                ),
                (
                    "ddl_pending",
                    check_mysql_table_map_cols(
                        "app.orders",
                        ncols,
                        &with_extra_first,
                        Some(&pending),
                        None,
                        false,
                    )
                    .unwrap_err(),
                ),
                (
                    "prefix_mismatch",
                    check_mysql_table_map_cols(
                        "app.orders",
                        ncols,
                        &with_extra_first,
                        Some(&tracked),
                        None,
                        false,
                    )
                    .unwrap_err(),
                ),
                (
                    "no_dest_cols",
                    check_mysql_table_map_cols(
                        "app.orders",
                        ncols,
                        &with_extra_first,
                        None,
                        None,
                        false,
                    )
                    .unwrap_err(),
                ),
                (
                    "upgrade_dest_mismatch",
                    check_mysql_table_map_cols(
                        "app.orders",
                        ncols,
                        &with_extra_first,
                        None,
                        Some(&cols),
                        false,
                    )
                    .unwrap_err(),
                ),
                (
                    "reordered",
                    check_mysql_table_map_cols(
                        "app.orders",
                        ncols,
                        &reordered,
                        Some(&tracked),
                        None,
                        false,
                    )
                    .unwrap_err(),
                ),
                (
                    "latched_via_check",
                    check_mysql_table_map_cols(
                        "app.orders",
                        ncols,
                        &cols,
                        Some(&latched),
                        None,
                        true,
                    )
                    .unwrap_err(),
                ),
            ];

            for (label, msg) in cases {
                // Truncate to agent's 600-char non-ClickHouse limit and verify EVERY check passes!
                let head600: String = msg.chars().take(600).collect();
                assert!(
                    head600.starts_with("log_based: app.orders has ")
                        && head600.contains(" columns in the source catalog but the binlog events in this window"),
                    "ncols={ncols} {label} failed ALTERED opening: {head600}"
                );
                assert!(
                    head600.contains("changing columns again will not recover it"),
                    "ncols={ncols} {label} lost 'will not recover' within 600 chars: {head600}"
                );
                assert!(
                    head600.contains("Resync"),
                    "ncols={ncols} {label} lost Resync advice within 600 chars: {head600}"
                );
                if label == "refused" || label == "latched_via_check" {
                    assert!(head600.contains("previously refused"), "{label}: {head600}");
                }
                if label == "prefix_mismatch" {
                    assert!(head600.contains("previously tracked columns"), "{label}: {head600}");
                    if tracked.n.is_some() {
                        assert!(
                            msg.contains(&format!("{ncols} columns")),
                            "digest state should report column count: {msg}"
                        );
                    }
                }
                if label == "reordered" {
                    assert!(head600.contains("previously tracked layout"), "{label}: {head600}");
                    if tracked.n.is_some() {
                        assert!(
                            msg.contains(&format!("{ncols} columns")),
                            "digest state should report column count: {msg}"
                        );
                    }
                }
            }
        }
        // Inline > 10 short columns still shows `[..., and N more]`.
        let short12: Vec<String> = (0..12).map(|i| format!("c{i}")).collect();
        let tracked12 = MyColState::from_cols(&short12, false, false);
        assert!(tracked12.n.is_none());
        let mut short12_first = vec!["s0".to_string()];
        short12_first.extend(short12.iter().cloned());
        let msg12 = check_mysql_table_map_cols(
            "app.orders",
            12,
            &short12_first,
            Some(&tracked12),
            None,
            false,
        )
        .unwrap_err();
        assert!(msg12.contains(" and 2 more]"), "{msg12}");
    }

    #[test]
    fn mysql_col_state_digest_boundary_and_corrupt_vs_pending_validation() {
        // Exact 255 vs 256 char boundary:
        // `{"cols":["<k chars>"],"ddl_pending":false,"refused":false}` has overhead 49 chars.
        let c206 = vec!["a".repeat(206)];
        let st255 = MyColState::from_cols(&c206, false, false);
        let j255 = st255.to_json();
        assert_eq!(j255.chars().count(), 255, "{j255}");
        assert!(!j255.contains("\"n\":"), "255 chars must stay inline: {j255}");
        assert!(!j255.contains("\"h\":"), "255 chars must stay inline: {j255}");

        let c207 = vec!["a".repeat(207)];
        let st256 = MyColState::from_cols(&c207, false, false);
        let j256 = st256.to_json();
        assert!(j256.chars().count() <= 127, "{j256}");
        assert!(j256.starts_with(r#"{"cols":[],"n":1,"h":""#), "{j256}");
        assert!(j256.ends_with(r#"","ddl_pending":false,"refused":false}"#), "{j256}");
        assert!(st256.matches_exact(&c207));
        assert!(st256.is_prefix_of(&[c207[0].clone(), "extra".into()]));
        assert!(!st256.is_prefix_of(&["other".into(), c207[0].clone()]));

        // Non-ASCII character counting (255 chars with multi-byte UTF-8 still fits VARCHAR(255)):
        let utf_col = vec!["é".repeat(206)];
        let st_utf_255 = MyColState::from_cols(&utf_col, false, false);
        assert_eq!(st_utf_255.to_json().chars().count(), 255);
        assert!(st_utf_255.n.is_none());
        let utf_col_256 = vec!["é".repeat(207)];
        let st_utf_256 = MyColState::from_cols(&utf_col_256, false, false);
        assert!(st_utf_256.n == Some(1));
        assert!(st_utf_256.matches_exact(&utf_col_256));

        // Comma/quote names hashed as JSON array never collide:
        let comma_a = vec!["a,b".to_string(), "c\"d".to_string()];
        let comma_b = vec!["a".to_string(), "b,c\"d".to_string()];
        let da = MyColState::from_cols_with_mode(&comma_a, false, false, true);
        let db = MyColState::from_cols_with_mode(&comma_b, false, false, true);
        assert_ne!(da.h, db.h);
        assert!(da.matches_exact(&comma_a));
        assert!(!da.matches_exact(&comma_b));

        // Corrupt state (empty cols, no n/h, refused=false, ddl_pending=false) MUST error!
        let corrupt = r#"{"cols":[],"ddl_pending":false,"refused":false}"#;
        assert!(MyColState::parse_json(corrupt).is_err());
        assert!(MyColState::parse_json(r#"{"cols":[],"n":2,"ddl_pending":false,"refused":false}"#).is_err());
        assert!(MyColState::parse_json(r#"{"cols":["id"],"n":1,"h":"0000000000000000000000000000000000000000000000000000000000000000","ddl_pending":false,"refused":false}"#).is_err());
        assert!(MyColState::parse_json(r#"{"cols":[],"n":0,"h":"0000000000000000000000000000000000000000000000000000000000000000","ddl_pending":false,"refused":false}"#).is_err());
        assert!(MyColState::parse_json(r#"{"cols":[],"n":1,"h":"not-hex","ddl_pending":false,"refused":false}"#).is_err());

        // Legitimate pending empty state: valid, is_prefix=false, matches_exact=false,
        // refuses map_ncols < catalog len, and recovers cleanly once a cycle proves R!
        let pending_empty =
            MyColState::parse_json(r#"{"cols":[],"ddl_pending":true,"refused":false}"#)
                .expect("empty cols with ddl_pending=true is valid");
        let cat = vec!["id".to_string(), "v".to_string()];
        assert!(!pending_empty.is_prefix_of(&cat));
        assert!(!pending_empty.matches_exact(&cat));
        assert!(check_mysql_table_map_cols("app.t", 1, &cat, Some(&pending_empty), None, false).is_err());
        assert!(check_mysql_table_map_cols("app.t", 2, &cat, Some(&pending_empty), None, false).is_ok());
        let recovered = next_mysql_col_state(
            Some(&pending_empty),
            Some(&cat),
            Some(&cat),
            None,
            None,
            false,
            false,
            true,
        )
        .expect("proof must recover empty pending state to full list");
        assert!(!recovered.ddl_pending);
        assert!(recovered.matches_exact(&cat));
        assert_eq!(recovered.to_json(), mysql_cols_state_json(&cat));
    }

    #[test]
    fn mysql_col_proof_capped_continuation_and_drop_readd_same_name() {
        let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        // Capped pass sequence:
        // Stored=[a, b]. ADD x at end -> (a, b, x), row (a, b, x).
        // Pass 0 (capped at pos after DDL and BEFORE row): no proof, so stored stays [a, b].
        let init = MyColState::from_cols(&s(&["a", "b"]), false, false);
        let after_cap = next_mysql_col_state(
            Some(&init),
            None,
            Some(&s(&["a", "b", "x"])),
            None,
            None,
            true,
            true,
            true,
        );
        assert!(after_cap.is_none()); // stays [a, b] after cap pass
        // Uncapped Pass 1 immediately runs in the SAME cycle:
        // reads fresh R=[a, b, x] before P, applies row (a, b, x) and reaches P with proof!
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["a", "b", "x"]),
            Some(&init),
            None,
            false,
        )
        .is_ok());
        let after_pass1 = next_mysql_col_state(
            Some(&init),
            Some(&s(&["a", "b", "x"])),
            Some(&s(&["a", "b", "x"])),
            None,
            Some(3),
            false,
            false,
            true,
        )
        .expect("uncapped pass advances stored cols to [a, b, x]");
        assert!(after_pass1.matches_exact(&s(&["a", "b", "x"])));
        // Now customer runs ADD y AFTER b -> (a, b, y, x).
        // Next cycle sees stored [a, b, x] vs catalog [a, b, y, x]:
        // any pre-DDL row N=3 is REFUSED (never puts x into y!).
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["a", "b", "y", "x"]),
            Some(&after_pass1),
            None,
            false,
        )
        .is_err());

        // DROP b then ADD b back at end (different position): [id, b, c] -> [id, c, b].
        // Same column count (N=3), same column name `b`, different order!
        let before_drop_readd = MyColState::from_cols(&s(&["id", "b", "c"]), false, false);
        // Pre-DDL row (N=3) arriving before DDL passes -> REFUSED!
        assert!(check_mysql_table_map_cols(
            "app.t",
            3,
            &s(&["id", "c", "b"]),
            Some(&before_drop_readd),
            None,
            false,
        )
        .is_err());
        // Idle table: both DDLs pass before any row -> verification round proves [id, c, b] -> OK!
        let after_drop_readd = next_mysql_col_state(
            Some(&before_drop_readd),
            Some(&s(&["id", "c", "b"])),
            Some(&s(&["id", "c", "b"])),
            None,
            None,
            false,
            true,
            true,
        )
        .unwrap();
        assert!(after_drop_readd.matches_exact(&s(&["id", "c", "b"])));
    }

    #[test]
    fn b214_mariadb_zero_log_pos_uses_gtid_tx_start_and_never_drops_unknown_pos() {
        let floor_old = pack_pos("mariadb-bin.000002", 1089);
        let floor_resynced = pack_pos("mariadb-bin.000002", 2500);
        let floors = HashMap::from([
            ("app.t1".to_string(), floor_old),
            ("app.t2".to_string(), floor_resynced),
        ]);

        // 1) MariaDB 11.4+ default (`binlog_legacy_event_pos=OFF`):
        //    GTID at 1131 opens tx; TABLE_MAP carries `log_pos = 0`.
        //    `app.t1` (floor 1089) MUST NOT be skipped; `app.t2` (floor 2500, resynced) IS skipped.
        let gtid_1131 = Some(pack_pos("mariadb-bin.000002", 1131));
        let ev_pos_tx1 = effective_event_pos("mariadb-bin.000002", 0, gtid_1131);
        assert_eq!(ev_pos_tx1, gtid_1131);
        assert!(!should_skip_by_member_floor(&floors, "app.t1", ev_pos_tx1));
        assert!(should_skip_by_member_floor(&floors, "app.t2", ev_pos_tx1));

        // 2) Transaction AFTER `app.t2`'s single-table Resync (GTID at 2542):
        //    TABLE_MAP with `log_pos = 0` MUST NOT be skipped for either table.
        let gtid_2542 = Some(pack_pos("mariadb-bin.000002", 2542));
        let ev_pos_tx2 = effective_event_pos("mariadb-bin.000002", 0, gtid_2542);
        assert!(!should_skip_by_member_floor(&floors, "app.t1", ev_pos_tx2));
        assert!(!should_skip_by_member_floor(&floors, "app.t2", ev_pos_tx2));

        // 3) No trustworthy coordinate (`log_pos == 0` AND `tx_start_pos == None`):
        //    MUST return `None` and NEVER skip by member floor (neither TABLE_MAP nor DDL).
        let unknown_pos = effective_event_pos("mariadb-bin.000002", 0, None);
        assert_eq!(unknown_pos, None);
        assert!(!should_skip_by_member_floor(&floors, "app.t1", unknown_pos));
        assert!(!should_skip_by_member_floor(&floors, "app.t2", unknown_pos));

        let mut proofs = HashMap::from([
            ("app.t1".to_string(), vec!["id".to_string(), "v".to_string()]),
            ("app.t2".to_string(), vec!["id".to_string(), "v".to_string()]),
        ]);
        let tracked = vec!["app.t1".to_string(), "app.t2".to_string()];
        // DDL with `None` pos MUST NOT be skipped for resynced table `app.t2`.
        let hit_unknown = apply_ddl_to_col_proofs(
            &mut proofs,
            "ALTER TABLE `t2` ADD COLUMN c INT",
            "app",
            &tracked,
            &floors,
            None,
        );
        assert_eq!(hit_unknown.as_deref(), Some("app.t2"));
        assert!(!proofs.contains_key("app.t2"));

        // DDL with real pos <= floor IS skipped for resynced table `app.t2`.
        proofs.insert("app.t2".to_string(), vec!["id".to_string(), "v".to_string()]);
        let hit_old = apply_ddl_to_col_proofs(
            &mut proofs,
            "ALTER TABLE `t2` ADD COLUMN c INT",
            "app",
            &tracked,
            &floors,
            Some(pack_pos("mariadb-bin.000002", 2389)),
        );
        assert_eq!(hit_old, None);
        assert!(proofs.contains_key("app.t2"));

        // 4) Non-zero `log_pos` (MySQL, MariaDB <=10.11, or 11.4+ `binlog_legacy_event_pos=ON`):
        //    always prefers the event's own `log_pos`.
        let own = effective_event_pos("mariadb-bin.000002", 2800, gtid_1131);
        assert_eq!(own, Some(pack_pos("mariadb-bin.000002", 2800)));
        assert!(!should_skip_by_member_floor(&floors, "app.t2", own));
    }

    #[tokio::test]
    #[ignore]
    async fn real_db_b214_mariadb_cdc_and_changelog_matrix() {
        use crate::{Mode, TransferOptions};
        use sqlx::Row;

        let my_dsn = std::env::var("TEST_MY_DSN")
            .expect("TEST_MY_DSN required");
        let ch_dsn_base = std::env::var("TEST_CH_DSN")
            .expect("TEST_CH_DSN required");
        let tag = std::env::var("TEST_TAG").unwrap_or_else(|_| format!("{}", std::process::id()));
        let my_db = my_dsn
            .rsplit('/')
            .next()
            .unwrap_or("app")
            .split('?')
            .next()
            .unwrap_or("app")
            .to_string();
        let ch_db = format!("b214_ch_{tag}");
        let ch_dsn = {
            let (prefix, _) = ch_dsn_base.rsplit_once('/').unwrap();
            format!("{prefix}/{ch_db}")
        };
        let ch_http_base = ch_dsn_base
            .replace("clickhouse://", "http://")
            .rsplit_once('/')
            .unwrap()
            .0
            .to_string();
        let (ch_user, ch_pass, ch_hp) = {
            let s = ch_http_base.strip_prefix("http://").unwrap();
            if let Some((creds, hp)) = s.split_once('@') {
                let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
                (u.to_string(), p.to_string(), hp.to_string())
            } else {
                ("default".to_string(), String::new(), s.to_string())
            }
        };
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .unwrap();
        let ch_q = |db: &str, sql: &str| {
            let http = http.clone();
            let url = format!("http://{ch_hp}/?database={db}");
            let u = ch_user.clone();
            let p = ch_pass.clone();
            let sql = sql.to_string();
            async move {
                let mut req = http.post(&url).body(sql);
                if !u.is_empty() {
                    req = req.basic_auth(u, Some(p));
                }
                let resp = req.send().await.expect("CH HTTP request");
                let status = resp.status();
                let body = resp.text().await.unwrap_or_default();
                assert!(status.is_success(), "CH HTTP {status}: {body}");
                body
            }
        };

        ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
        ch_q("default", &format!("CREATE DATABASE `{ch_db}`")).await;

        let pool = sqlx::MySqlPool::connect(&my_dsn).await.expect("connect MariaDB");
        let ver: String = sqlx::query_scalar("SELECT VERSION()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let legacy_pos: String = sqlx::query_scalar(
            "SELECT CAST(@@global.binlog_legacy_event_pos AS CHAR)",
        )
        .fetch_one(&pool)
        .await
        .unwrap_or_else(|_| "N/A".into());
        eprintln!("[b214] testing {ver} (binlog_legacy_event_pos={legacy_pos}) -> CH {ch_db}");

        let make_opts = |dest_t: &str, changelog: bool| {
            let mut o = TransferOptions::default();
            o.mode = Mode::LogBased;
            o.changelog = changelog;
            o.dest_table = Some(dest_t.to_string());
            o
        };
        let make_group_opts = |changelog: bool| {
            let mut o = TransferOptions::default();
            o.mode = Mode::LogBased;
            o.changelog = changelog;
            o
        };

        async fn read_src(pool: &sqlx::MySqlPool, db: &str, tbl: &str, cols: &[&str]) -> Vec<String> {
            let sel: Vec<String> = cols
                .iter()
                .map(|c| format!("COALESCE(CAST(`{c}` AS CHAR), '__NULL__')"))
                .collect();
            let sql = format!("SELECT {} FROM `{db}`.`{tbl}` ORDER BY `id` ASC", sel.join(", "));
            let rows = sqlx::query(&sql).fetch_all(pool).await.unwrap();
            rows.into_iter()
                .map(|r| {
                    (0..cols.len())
                        .map(|i| r.try_get::<String, _>(i).unwrap_or_else(|_| "__NULL__".into()))
                        .collect::<Vec<_>>()
                        .join("\t")
                })
                .collect()
        }

        async fn read_ch_cdc(
            ch_q: &impl Fn(&str, &str) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send>>,
            ch_db: &str,
            tbl: &str,
            cols: &[&str],
        ) -> Vec<String> {
            let eng = ch_q(
                "default",
                &format!("SELECT engine FROM system.tables WHERE database = '{ch_db}' AND name = '{tbl}' FORMAT TabSeparatedRaw"),
            )
            .await;
            let sel: Vec<String> = cols
                .iter()
                .map(|c| format!("ifNull(toString(`{c}`), '__NULL__')"))
                .collect();
            let q = if eng.trim().contains("Replacing") {
                format!("SELECT {} FROM `{ch_db}`.`{tbl}` FINAL WHERE `_apitap_deleted` = 0 ORDER BY `id` ASC FORMAT TabSeparatedRaw", sel.join(", "))
            } else {
                format!("SELECT {} FROM `{ch_db}`.`{tbl}` ORDER BY `id` ASC FORMAT TabSeparatedRaw", sel.join(", "))
            };
            ch_q(ch_db, &q)
                .await
                .lines()
                .filter(|l| !l.is_empty())
                .map(String::from)
                .collect()
        }
        let ch_q_boxed = |db: &str, sql: &str| -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + Send>> {
            Box::pin(ch_q(db, sql))
        };

        // Run FULL matrix for BOTH CDC (changelog=false) AND Changelog (changelog=true)
        for &changelog in &[false, true] {
            let mode_lbl = if changelog { "cl" } else { "cdc" };
            let t_inno = format!("b214_{mode_lbl}_inno_{tag}");
            let t_sib = format!("b214_{mode_lbl}_sib_{tag}");
            let t_aria = format!("b214_{mode_lbl}_aria_{tag}");
            let t_myisam = format!("b214_{mode_lbl}_myisam_{tag}");
            let t_trunc = format!("b214_{mode_lbl}_trunc_{tag}");
            let t_ren = format!("b214_{mode_lbl}_ren_{tag}");
            let t_ren2 = format!("b214_{mode_lbl}_ren2_{tag}");

            for t in [&t_inno, &t_sib, &t_aria, &t_myisam, &t_trunc, &t_ren, &t_ren2] {
                sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`"))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_inno}` (id BIGINT PRIMARY KEY, v VARCHAR(64)) ENGINE=InnoDB CHARACTER SET utf8mb4")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_sib}` (id BIGINT PRIMARY KEY, v VARCHAR(64)) ENGINE=InnoDB CHARACTER SET utf8mb4")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_aria}` (id BIGINT PRIMARY KEY, v VARCHAR(64)) ENGINE=Aria CHARACTER SET utf8mb4")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_myisam}` (id BIGINT PRIMARY KEY, v VARCHAR(64)) ENGINE=MyISAM CHARACTER SET utf8mb4")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_trunc}` (id BIGINT PRIMARY KEY, v VARCHAR(64)) ENGINE=InnoDB CHARACTER SET utf8mb4")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_ren}` (id BIGINT PRIMARY KEY, v VARCHAR(64)) ENGINE=InnoDB CHARACTER SET utf8mb4")).execute(&pool).await.unwrap();

            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` VALUES (1, 'init1'), (2, 'init2'), (3, 'init3')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_sib}` VALUES (1, 'sib1')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_aria}` VALUES (1, 'aria1')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_myisam}` VALUES (1, 'myisam1')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_trunc}` VALUES (1, 'tr1'), (2, 'tr2')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_ren}` VALUES (1, 'r1')")).execute(&pool).await.unwrap();

            // Bootstrap all tables via group transfer_many (inno+sib+aria+myisam+trunc) and standalone ren
            let grp_tables = vec![
                format!("{my_db}.{t_inno}"),
                format!("{my_db}.{t_sib}"),
                format!("{my_db}.{t_aria}"),
                format!("{my_db}.{t_myisam}"),
                format!("{my_db}.{t_trunc}"),
            ];
            let rep0 = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp_tables, &make_group_opts(changelog)))
                .await
                .unwrap();
            for t in &rep0.tables {
                assert!(t.error.is_none(), "bootstrap error on {}: {:?}", t.table, t.error);
            }
            Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_ren}"), &make_opts(&t_ren, changelog)))
                .await
                .unwrap();

            // 1) INSERT, UPDATE, DELETE, multi-row tx (25 rows), multi-table tx (inno + sib), Aria, MyISAM
            sqlx::query(&format!("UPDATE `{my_db}`.`{t_inno}` SET v = 'upd2' WHERE id = 2")).execute(&pool).await.unwrap();
            sqlx::query(&format!("DELETE FROM `{my_db}`.`{t_inno}` WHERE id = 3")).execute(&pool).await.unwrap();
            let mut tx = pool.begin().await.unwrap();
            for i in 10..35i64 {
                sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` VALUES ({i}, 'batch_{i}')"))
                    .execute(&mut *tx)
                    .await
                    .unwrap();
            }
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_sib}` VALUES (2, 'sib_in_multitx')"))
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();

            // Non-transactional Aria + MyISAM DML (commits with QUERY COMMIT, not XID)
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_aria}` VALUES (2, 'aria2'), (3, 'aria3')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("UPDATE `{my_db}`.`{t_aria}` SET v = 'aria2_upd' WHERE id = 2")).execute(&pool).await.unwrap();
            sqlx::query(&format!("DELETE FROM `{my_db}`.`{t_aria}` WHERE id = 3")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_myisam}` VALUES (2, 'myisam2')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("UPDATE `{my_db}`.`{t_myisam}` SET v = 'myisam1_upd' WHERE id = 1")).execute(&pool).await.unwrap();

            // Binlog rotation (FLUSH LOGS) + post-rotation DML
            sqlx::query("FLUSH LOGS").execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` VALUES (100, 'after_rotate')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_sib}` VALUES (3, 'sib_after_rotate')")).execute(&pool).await.unwrap();

            // TRUNCATE + post-truncate insert
            sqlx::query(&format!("TRUNCATE TABLE `{my_db}`.`{t_trunc}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_trunc}` VALUES (99, 'post_trunc')")).execute(&pool).await.unwrap();

            // ADD COLUMN mid-stream on t_inno (rows before AND after ADD COLUMN)
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_inno}` ADD COLUMN extra VARCHAR(32)")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` VALUES (101, 'post_add', 'ext101')")).execute(&pool).await.unwrap();
            ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`{t_inno}` ADD COLUMN IF NOT EXISTS `extra` Nullable(String)")).await;

            // Sync all 5 tables!
            let rep1 = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp_tables, &make_group_opts(changelog)))
                .await
                .unwrap();
            for t in &rep1.tables {
                assert!(t.error.is_none(), "[{mode_lbl}] sync1 error on {}: {:?}", t.table, t.error);
            }

            if !changelog {
                assert_eq!(read_ch_cdc(&ch_q_boxed, &ch_db, &t_inno, &["id", "v", "extra"]).await, read_src(&pool, &my_db, &t_inno, &["id", "v", "extra"]).await, "inno CDC mismatch");
                assert_eq!(read_ch_cdc(&ch_q_boxed, &ch_db, &t_sib, &["id", "v"]).await, read_src(&pool, &my_db, &t_sib, &["id", "v"]).await, "sib CDC mismatch");
                assert_eq!(read_ch_cdc(&ch_q_boxed, &ch_db, &t_aria, &["id", "v"]).await, read_src(&pool, &my_db, &t_aria, &["id", "v"]).await, "aria CDC mismatch");
                assert_eq!(read_ch_cdc(&ch_q_boxed, &ch_db, &t_myisam, &["id", "v"]).await, read_src(&pool, &my_db, &t_myisam, &["id", "v"]).await, "myisam CDC mismatch");
                assert_eq!(read_ch_cdc(&ch_q_boxed, &ch_db, &t_trunc, &["id", "v"]).await, read_src(&pool, &my_db, &t_trunc, &["id", "v"]).await, "trunc CDC mismatch");
            } else {
                // Changelog: verify __current view (or latest per id) matches source AND history contains ops!
                for (tbl, cols) in [
                    (&t_inno, &["id", "v", "extra"][..]),
                    (&t_sib, &["id", "v"][..]),
                    (&t_aria, &["id", "v"][..]),
                    (&t_myisam, &["id", "v"][..]),
                    (&t_trunc, &["id", "v"][..]),
                ] {
                    let sel: Vec<String> = cols
                        .iter()
                        .map(|c| format!("argMax(ifNull(toString(`{c}`), '__NULL__'), (`_apitap_lsn`, `_apitap_seq`))"))
                        .collect();
                    let has_trunc: u64 = ch_q(
                        &ch_db,
                        &format!("SELECT countIf(`_apitap_op` = 'T') FROM `{ch_db}`.`{tbl}` FORMAT TabSeparatedRaw"),
                    )
                    .await
                    .trim()
                    .parse()
                    .unwrap_or(0);
                    let latest = if has_trunc > 0 {
                        ch_q(
                            &ch_db,
                            &format!(
                                "WITH (SELECT maxIf((`_apitap_lsn`, `_apitap_seq`), `_apitap_op` = 'T') FROM `{ch_db}`.`{tbl}`) AS tkey \
                                 SELECT {} FROM `{ch_db}`.`{tbl}` WHERE (`_apitap_lsn`, `_apitap_seq`) > tkey \
                                 GROUP BY `id` HAVING argMax(`_apitap_op`, (`_apitap_lsn`, `_apitap_seq`)) != 'D' \
                                 ORDER BY `id` ASC FORMAT TabSeparatedRaw",
                                sel.join(", ")
                            ),
                        )
                        .await
                    } else {
                        ch_q(
                            &ch_db,
                            &format!(
                                "SELECT {} FROM `{ch_db}`.`{tbl}` \
                                 GROUP BY `id` HAVING argMax(`_apitap_op`, (`_apitap_lsn`, `_apitap_seq`)) != 'D' \
                                 ORDER BY `id` ASC FORMAT TabSeparatedRaw",
                                sel.join(", ")
                            ),
                        )
                        .await
                    };
                    let ch_rows: Vec<String> = latest.lines().filter(|l| !l.is_empty()).map(String::from).collect();
                    assert_eq!(ch_rows, read_src(&pool, &my_db, tbl, cols).await, "changelog state mismatch on {tbl}");
                }
                let hist_cnt: u64 = ch_q(
                    &ch_db,
                    &format!("SELECT count() FROM `{ch_db}`.`{t_inno}` FORMAT TabSeparatedRaw"),
                )
                .await
                .trim()
                .parse()
                .unwrap();
                assert!(hist_cnt >= 31, "changelog history missing events on {t_inno}: {hist_cnt}");
            }

            // 2) RENAME TABLE swap (gh-ost/pt-osc cut-over so `t_ren` still exists in catalog)
            //    must be refused in binlog `data_ddl` (never silent!).
            let t_ren_old = format!("b214_{mode_lbl}_renold_{tag}");
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_ren_old}`")).execute(&pool).await;
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_ren2}` LIKE `{my_db}`.`{t_ren}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!(
                "RENAME TABLE `{my_db}`.`{t_ren}` TO `{my_db}`.`{t_ren_old}`, `{my_db}`.`{t_ren2}` TO `{my_db}`.`{t_ren}`"
            ))
            .execute(&pool)
            .await
            .unwrap();
            let ren_err = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_ren}"), &make_opts(&t_ren, changelog)))
                .await
                .expect_err("RENAME TABLE must be refused");
            assert!(ren_err.to_string().contains("RENAME TABLE"), "unexpected RENAME err: {ren_err}");
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_ren_old}`")).execute(&pool).await;

            // 3) Single-table Resync in a 2-table group with old changes AND old reordering ALTER before Resync!
            //    Write old rows on BOTH t_sib and t_inno, plus reordering ALTER FIRST on t_inno (without syncing yet!).
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_sib}` VALUES (50, 'sib_before_resync')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` VALUES (200, 'pre_first_alter', 'e200')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_inno}` ADD COLUMN lead_c VARCHAR(16) FIRST")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` (lead_c, id, v, extra) VALUES ('L201', 201, 'after_first', 'e201')")).execute(&pool).await.unwrap();

            // Single-table Resync of `t_inno` ONLY (drop t_inno + clear its state rows, re-bootstrap t_inno alone!).
            // `t_sib` remains at the OLD watermark BEFORE `id=50` and BEFORE `ADD COLUMN lead_c FIRST`!
            ch_q(&ch_db, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{t_inno}`")).await;
            ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`_apitap_state` DELETE WHERE dest_table = '{t_inno}' SETTINGS mutations_sync = 1")).await;
            Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_inno}"), &make_opts(&t_inno, changelog)))
                .await
                .expect("single-table resync bootstrap must succeed");

            // Now write NEW rows AFTER Resync on BOTH tables!
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_sib}` VALUES (51, 'sib_after_resync')")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_inno}` (lead_c, id, v, extra) VALUES ('L202', 202, 'post_resync', 'e202')")).execute(&pool).await.unwrap();

            // Run 2-table group sync: starts from t_sib's old watermark, skips t_inno's pre-resync
            // rows & old ALTER FIRST using GTID tx_start_pos (even when TABLE_MAP log_pos==0!),
            // applies t_sib's old+new rows AND t_inno's post-resync row!
            let two_grp = vec![format!("{my_db}.{t_inno}"), format!("{my_db}.{t_sib}")];
            let rep2 = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &two_grp, &make_group_opts(changelog)))
                .await
                .unwrap();
            for t in &rep2.tables {
                assert!(t.error.is_none(), "[{mode_lbl}] post-resync group error on {}: {:?}", t.table, t.error);
            }
            if !changelog {
                assert_eq!(
                    read_ch_cdc(&ch_q_boxed, &ch_db, &t_inno, &["lead_c", "id", "v", "extra"]).await,
                    read_src(&pool, &my_db, &t_inno, &["lead_c", "id", "v", "extra"]).await,
                    "post-resync t_inno CDC mismatch"
                );
                assert_eq!(
                    read_ch_cdc(&ch_q_boxed, &ch_db, &t_sib, &["id", "v"]).await,
                    read_src(&pool, &my_db, &t_sib, &["id", "v"]).await,
                    "post-resync t_sib CDC mismatch"
                );
            } else {
                for (tbl, cols) in [
                    (&t_inno, &["lead_c", "id", "v", "extra"][..]),
                    (&t_sib, &["id", "v"][..]),
                ] {
                    let sel: Vec<String> = cols
                        .iter()
                        .map(|c| format!("argMax(ifNull(toString(`{c}`), '__NULL__'), (`_apitap_lsn`, `_apitap_seq`))"))
                        .collect();
                    let latest = ch_q(
                        &ch_db,
                        &format!(
                            "SELECT {} FROM `{ch_db}`.`{tbl}` \
                             GROUP BY `id` HAVING argMax(`_apitap_op`, (`_apitap_lsn`, `_apitap_seq`)) != 'D' \
                             ORDER BY `id` ASC FORMAT TabSeparatedRaw",
                            sel.join(", ")
                        ),
                    )
                    .await;
                    let ch_rows: Vec<String> = latest.lines().filter(|l| !l.is_empty()).map(String::from).collect();
                    assert_eq!(ch_rows, read_src(&pool, &my_db, tbl, cols).await, "post-resync changelog mismatch on {tbl}");
                }
            }

            for t in [&t_inno, &t_sib, &t_aria, &t_myisam, &t_trunc, &t_ren, &t_ren2] {
                let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`")).execute(&pool).await;
            }
        }

        let _ = ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
        eprintln!("[b214] PASS: {ver} (binlog_legacy_event_pos={legacy_pos}) — CDC & Changelog 100% match!");
    }

    #[tokio::test]
    #[ignore]
    async fn real_db_b193_b202_mysql_regression() {
        use crate::{Mode, TransferOptions};
        use sqlx::Row;

        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn_base = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let tag = std::env::var("TEST_TAG").unwrap_or_else(|_| format!("{}", std::process::id()));
        let my_db = my_dsn.rsplit('/').next().unwrap_or("app").split('?').next().unwrap_or("app").to_string();
        let ch_db = format!("b193_b202_{tag}");
        let ch_dsn = format!("{}/{ch_db}", ch_dsn_base.rsplit_once('/').unwrap().0);
        let ch_http_base = ch_dsn_base
            .replace("clickhouse://", "http://")
            .rsplit_once('/')
            .unwrap()
            .0
            .to_string();
        let (ch_user, ch_pass, ch_hp) = {
            let s = ch_http_base.strip_prefix("http://").unwrap();
            if let Some((creds, hp)) = s.split_once('@') {
                let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
                (u.to_string(), p.to_string(), hp.to_string())
            } else {
                ("default".to_string(), String::new(), s.to_string())
            }
        };
        let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(20)).build().unwrap();
        let ch_q = |db: &str, sql: &str| {
            let http = http.clone();
            let url = format!("http://{ch_hp}/?database={db}");
            let u = ch_user.clone();
            let p = ch_pass.clone();
            let sql = sql.to_string();
            async move {
                let mut req = http.post(&url).body(sql);
                if !u.is_empty() {
                    req = req.basic_auth(u, Some(p));
                }
                let resp = req.send().await.expect("CH HTTP");
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                assert!(st.is_success(), "CH HTTP {st}: {body}");
                body
            }
        };
        ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
        ch_q("default", &format!("CREATE DATABASE `{ch_db}`")).await;

        let pool = sqlx::MySqlPool::connect(&my_dsn).await.expect("connect MySQL");
        let ver: String = sqlx::query_scalar("SELECT VERSION()").fetch_one(&pool).await.unwrap();

        // 1) B193: empty table in changelog mode bootstraps cleanly (0 rows), then receives INSERT/UPDATE/DELETE
        let t_empty = format!("b193_empty_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_empty}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_empty}` (id BIGINT PRIMARY KEY, v VARCHAR(32))")).execute(&pool).await.unwrap();
        let mut cl_opts = TransferOptions::default();
        cl_opts.mode = Mode::LogBased;
        cl_opts.changelog = true;
        cl_opts.dest_table = Some(t_empty.clone());
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_empty}"), &cl_opts))
            .await
            .expect("B193 empty table changelog bootstrap must succeed");
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_empty}` VALUES (1, 'a'), (2, 'b')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("UPDATE `{my_db}`.`{t_empty}` SET v = 'a2' WHERE id = 1")).execute(&pool).await.unwrap();
        sqlx::query(&format!("DELETE FROM `{my_db}`.`{t_empty}` WHERE id = 2")).execute(&pool).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_empty}"), &cl_opts))
            .await
            .expect("B193 post-empty changelog CDC must succeed");
        let b193_live = ch_q(
            &ch_db,
            &format!(
                "SELECT id, argMax(v, (`_apitap_lsn`, `_apitap_seq`)) FROM `{ch_db}`.`{t_empty}` \
                 GROUP BY id HAVING argMax(`_apitap_op`, (`_apitap_lsn`, `_apitap_seq`)) != 'D' \
                 ORDER BY id FORMAT TabSeparatedRaw"
            ),
        )
        .await;
        assert_eq!(b193_live.trim(), "1\ta2", "B193 live mismatch: {b193_live}");

        // 2) B202: ADD at end succeeds; ADD FIRST while writing is refused + latched across self-fix MODIFY AFTER;
        //    single-table Resync in 2-table group recovers while sibling keeps syncing!
        let t_a = format!("b202_a_{tag}");
        let t_b = format!("b202_b_{tag}");
        for t in [&t_a, &t_b] {
            sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t}` (id BIGINT PRIMARY KEY, v VARCHAR(32))")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t}` VALUES (1, 'init')")).execute(&pool).await.unwrap();
        }
        let mut grp_opts = TransferOptions::default();
        grp_opts.mode = Mode::LogBased;
        let grp = vec![format!("{my_db}.{t_a}"), format!("{my_db}.{t_b}")];
        Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp, &grp_opts)).await.unwrap();

        // Healthy ADD COLUMN at end on t_a
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_a}` VALUES (2, 'pre_end')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_a}` ADD COLUMN tail_c VARCHAR(32)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_a}` VALUES (3, 'post_end', 't3')")).execute(&pool).await.unwrap();
        ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`{t_a}` ADD COLUMN IF NOT EXISTS `tail_c` Nullable(String)")).await;
        let r_end = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp, &grp_opts)).await.unwrap();
        assert!(r_end.tables.iter().all(|t| t.error.is_none()), "ADD at end failed: {:?}", r_end.tables);

        // Unsafe ADD FIRST while writing on t_a -> REFUSED + latched!
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_b}` VALUES (2, 'sib_during_err')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_a}` VALUES (4, 'pre_first', 't4')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_a}` ADD COLUMN lead_c VARCHAR(32) FIRST")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_a}` (lead_c, id, v, tail_c) VALUES ('L5', 5, 'post_first', 't5')")).execute(&pool).await.unwrap();
        let r_bad = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp, &grp_opts)).await;
        assert!(
            r_bad.is_err() || r_bad.as_ref().unwrap().tables.iter().any(|t| t.error.is_some()),
            "ADD FIRST while writing MUST be refused"
        );
        // Self-fix MODIFY AFTER -> MUST stay refused via persisted latch!
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_a}` MODIFY COLUMN lead_c VARCHAR(32) AFTER tail_c")).execute(&pool).await.unwrap();
        let r_latch = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp, &grp_opts)).await;
        let latch_msg = match r_latch {
            Err(e) => e.to_string(),
            Ok(rep) => rep.tables.iter().find_map(|t| t.error.clone()).unwrap_or_default(),
        };
        assert!(latch_msg.contains("previously refused"), "latch did not hold: {latch_msg}");

        // Single-table Resync of t_a -> clears latch & recovers group while t_b gets id=2 and id=3!
        ch_q(&ch_db, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{t_a}`")).await;
        ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`_apitap_state` DELETE WHERE dest_table = '{t_a}' SETTINGS mutations_sync = 1")).await;
        let mut single_opts = TransferOptions::default();
        single_opts.mode = Mode::LogBased;
        single_opts.dest_table = Some(t_a.clone());
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_a}"), &single_opts)).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_a}` (id, v, tail_c, lead_c) VALUES (6, 'post_resync', 't6', 'L6')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_b}` VALUES (3, 'sib_post_resync')")).execute(&pool).await.unwrap();
        let r_rec = Box::pin(crate::transfer_many(&my_dsn, &ch_dsn, &grp, &grp_opts)).await.unwrap();
        assert!(r_rec.tables.iter().all(|t| t.error.is_none()), "post-resync group failed: {:?}", r_rec.tables);

        // Verify exact row counts on MySQL vs ClickHouse for both t_a and t_b!
        let my_a_cnt: i64 = sqlx::query(&format!("SELECT COUNT(*) FROM `{my_db}`.`{t_a}`")).fetch_one(&pool).await.unwrap().get(0);
        let my_b_cnt: i64 = sqlx::query(&format!("SELECT COUNT(*) FROM `{my_db}`.`{t_b}`")).fetch_one(&pool).await.unwrap().get(0);
        let ch_a_cnt: i64 = ch_q(&ch_db, &format!("SELECT count() FROM `{ch_db}`.`{t_a}` FORMAT TabSeparatedRaw")).await.trim().parse().unwrap();
        let ch_b_cnt: i64 = ch_q(&ch_db, &format!("SELECT count() FROM `{ch_db}`.`{t_b}` FORMAT TabSeparatedRaw")).await.trim().parse().unwrap();
        assert_eq!(ch_a_cnt, my_a_cnt);
        assert_eq!(ch_b_cnt, my_b_cnt);

        for t in [&t_empty, &t_a, &t_b] {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`")).execute(&pool).await;
        }
        let _ = ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
        eprintln!("[b193+b202] PASS on MySQL {ver} (empty changelog + ADD end + ADD FIRST latch + single-table Resync)!");
    }

    #[test]
    fn b214_commit_and_gtid_both_zero_pos_returns_error() {
        let floor = pack_pos("mariadb-bin.000002", 1089);
        // BOTH XID/COMMIT log_pos == 0 AND GTID/BEGIN tx_start_pos == None MUST error!
        let err = resolve_commit_pos("mariadb-bin.000002", 0, None, floor)
            .expect_err("commit at pos 0 with no GTID/BEGIN pos must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("log_pos=0") && msg.contains("GTID/BEGIN"),
            "unexpected commit-pos-0 error message: {msg}"
        );

        // XID/COMMIT log_pos == 0 with non-zero GTID tx_start_pos succeeds and clamps to >= end_mark.
        let gtid = Some(pack_pos("mariadb-bin.000002", 1131));
        assert_eq!(
            resolve_commit_pos("mariadb-bin.000002", 0, gtid, floor).unwrap(),
            pack_pos("mariadb-bin.000002", 1131)
        );
        assert_eq!(
            resolve_commit_pos("mariadb-bin.000002", 0, Some(pack_pos("mariadb-bin.000002", 900)), floor).unwrap(),
            floor
        );

        // Non-zero XID/COMMIT log_pos succeeds even when tx_start_pos is None.
        assert_eq!(
            resolve_commit_pos("mariadb-bin.000002", 1250, None, floor).unwrap(),
            pack_pos("mariadb-bin.000002", 1250)
        );
    }

    #[test]
    fn b204_refused_rename_persists_old_and_new_names_across_retries() {
        let base = MyColState::from_cols(&["id".into(), "email".into()], false, false);
        let latched = base.with_refused_rename(Some(("email".into(), "email2".into())));
        let json = latched.to_json();
        let parsed = MyColState::parse_json(&json).expect("valid MyColState JSON");
        assert!(parsed.refused);
        assert_eq!(parsed.renamed, Some(("email".into(), "email2".into())));
        let err = check_mysql_table_map_cols(
            "app.users",
            2,
            &["id".into(), "email2".into()],
            Some(&parsed),
            None,
            false,
        )
        .expect_err("latched rename must keep refusing");
        assert!(
            err.contains("log_based: app.users renamed column `email` to `email2` in the binlog")
                && err.contains("changing columns again will not recover it"),
            "unexpected latched rename error: {err}"
        );
        // Non-rename refusal keeps legacy `"previously refused"` text and omits `renamed` in JSON.
        let plain = base.with_refused();
        assert!(!plain.to_json().contains("renamed"));
        let plain_err = mysql_refused_error_for_state("app.users", 2, &plain, false);
        assert!(plain_err.contains("previously refused"));
        assert!(plain_err.contains("Resync for this table"));

        // B242: changelog rename and latched retry must direct users to `Resync all`
        // (never `Resync for this table`), while keeping `errorDoctor.js` substrings intact.
        let cl_ren = mysql_renamed_error("app.users", "email", "surel", true);
        assert!(
            cl_ren.contains("log_based: app.users renamed column `email` to `surel` in the binlog")
                && cl_ren.contains("changing columns again will not recover it")
                && cl_ren.contains("Resync all (which permanently deletes the change history already stored in ClickHouse)")
                && !cl_ren.contains("Resync for this table"),
            "unexpected changelog rename error: {cl_ren}"
        );
        let cl_latched = mysql_refused_error_for_state("app.users", 2, &parsed, true);
        assert!(
            cl_latched.contains("log_based: app.users renamed column `email` to `email2` in the binlog")
                && cl_latched.contains("changing columns again will not recover it")
                && cl_latched.contains("Resync all (which permanently deletes the change history already stored in ClickHouse)")
                && !cl_latched.contains("Resync for this table"),
            "unexpected changelog latched rename error: {cl_latched}"
        );
        let cl_plain = mysql_refused_error_for_state("app.users", 2, &plain, true);
        assert!(
            cl_plain.contains("previously refused")
                && cl_plain.contains("changing columns again will not recover it")
                && cl_plain.contains("Resync all (which permanently deletes the change history already stored in ClickHouse)")
                && !cl_plain.contains("Resync for this table"),
            "unexpected changelog latched plain error: {cl_plain}"
        );
    }

    /// B204 exhaustive real-DB oracle against live MySQL (5.7, 8.0, 8.4) -> ClickHouse:
    /// - Part A: ALL 2-ALTER combinations (7x7 = 49 column ops + 15 non-column pairs = 64 sequences)
    /// - Part B: ALL 3-ALTER combinations across 5 core column ops (5x5x5 = 125 sequences)
    /// - Part C: QA B204 repro + PII `__safe` view check (MINIMAL refuses with 0 rows / 0 leak;
    ///           FULL passes with 100% parity & 0 PII leak), non-column ALTERs, multi-ADD at end,
    ///           ENUM('FIRST','AFTER','DROP'), multi-clause ALTER, generated VIRTUAL col, DROP+readd,
    ///           and RENAME COLUMN (8.0/8.4).
    ///
    /// For EVERY SINGLE sequence:
    /// - `Ok(_)` => EVERY surviving column of EVERY row in ClickHouse matches MySQL ground truth 100%.
    /// - `Err(e)` => error names table + recovery step within 600 chars, `"refused":true` latched,
    ///               and 0 corrupted rows written.
    #[tokio::test]
    #[ignore]
    async fn real_db_b204_exhaustive_mysql_multi_alter_matrix() {
        use crate::{Mode, TransferOptions};
        use sqlx::Row;

        let my_dsn = std::env::var("TEST_MY_DSN")
            .unwrap_or_else(|_| "mysql://root:rootpass@127.0.0.1:13306/app?ssl-mode=disabled".into());
        let ch_dsn_base = std::env::var("TEST_CH_DSN")
            .unwrap_or_else(|_| "clickhouse://default:@127.0.0.1:18123/default".into());
        let supports_full = std::env::var("TEST_MY_SUPPORTS_FULL").is_ok_and(|v| v == "1");
        let supports_rename_col =
            std::env::var("TEST_MY_SUPPORTS_RENAME_COL").is_ok_and(|v| v == "1");

        let tag = format!(
            "{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                % 10000
        );
        let my_db = my_dsn
            .rsplit('/')
            .next()
            .unwrap_or("app")
            .split('?')
            .next()
            .unwrap_or("app")
            .to_string();
        let ch_db = format!("b204_ch_{tag}");
        let ch_dsn = {
            let (prefix, _) = ch_dsn_base.rsplit_once('/').unwrap();
            format!("{prefix}/{ch_db}")
        };

        let ch_http_url_base = ch_dsn_base
            .replace("clickhouse://", "http://")
            .rsplit_once('/')
            .unwrap()
            .0
            .to_string();
        let (ch_user, ch_pass, ch_host_port) = {
            let stripped = ch_http_url_base.strip_prefix("http://").unwrap();
            if let Some((creds, hp)) = stripped.split_once('@') {
                let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
                (u.to_string(), p.to_string(), hp.to_string())
            } else {
                ("default".to_string(), String::new(), stripped.to_string())
            }
        };
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(20))
            .build()
            .unwrap();
        let ch_q = |db: &str, sql: &str| {
            let http = http.clone();
            let url = format!("http://{ch_host_port}/?database={db}");
            let user = ch_user.clone();
            let pass = ch_pass.clone();
            let sql = sql.to_string();
            async move {
                let mut req = http.post(&url).body(sql);
                if !user.is_empty() {
                    req = req.basic_auth(user, Some(pass));
                }
                let resp = req.send().await.expect("ch http");
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                if !status.is_success() {
                    panic!("CH HTTP {status}: {text}");
                }
                text
            }
        };

        ch_q("default", &format!("CREATE DATABASE IF NOT EXISTS `{ch_db}`")).await;
        let pool = crate::logbased::myrun::control_pool(&my_dsn).await.unwrap();
        let my_ver: String = sqlx::query_scalar("SELECT CAST(VERSION() AS CHAR)")
            .fetch_one(&pool)
            .await
            .unwrap();
        eprintln!("[b204] running exhaustive matrix against MySQL {my_ver} -> ClickHouse {ch_db}");

        let cdc_opts = |dest_t: &str| TransferOptions {
            mode: Mode::LogBased,
            dest_table: Some(dest_t.to_string()),
            ..TransferOptions::default()
        };

        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        enum Op {
            AddEnd,
            AddFirst,
            AddAfterId,
            ModifyLastFirst,
            ModifyLastAfterId,
            DropLast,
            ChangeLast,
            NonCol,
        }

        // Apply one Op to real MySQL and update `cols` to match MySQL's actual post-ALTER column list.
        async fn apply_op(
            pool: &sqlx::MySqlPool,
            db: &str,
            tbl: &str,
            op: Op,
            step: usize,
            cols: &mut Vec<String>,
        ) -> bool {
            let fresh = format!("c{step}");
            let ren = format!("r{step}");
            let last_non_pk = cols
                .iter()
                .rev()
                .find(|c| c.as_str() != "id" && c.as_str() != "ver")
                .cloned();
            let sql = match op {
                Op::AddEnd => format!("ALTER TABLE `{db}`.`{tbl}` ADD COLUMN `{fresh}` VARCHAR(32)"),
                Op::AddFirst => {
                    format!("ALTER TABLE `{db}`.`{tbl}` ADD COLUMN `{fresh}` VARCHAR(32) FIRST")
                }
                Op::AddAfterId => {
                    format!("ALTER TABLE `{db}`.`{tbl}` ADD COLUMN `{fresh}` VARCHAR(32) AFTER `id`")
                }
                Op::ModifyLastFirst => {
                    let Some(c) = last_non_pk else { return false };
                    format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{c}` VARCHAR(32) FIRST")
                }
                Op::ModifyLastAfterId => {
                    let Some(c) = last_non_pk else { return false };
                    format!("ALTER TABLE `{db}`.`{tbl}` MODIFY COLUMN `{c}` VARCHAR(32) AFTER `id`")
                }
                Op::DropLast => {
                    let Some(c) = last_non_pk else { return false };
                    format!("ALTER TABLE `{db}`.`{tbl}` DROP COLUMN `{c}`")
                }
                Op::ChangeLast => {
                    let Some(c) = last_non_pk else { return false };
                    format!(
                        "ALTER TABLE `{db}`.`{tbl}` CHANGE COLUMN `{c}` `{ren}` VARCHAR(32)"
                    )
                }
                Op::NonCol => {
                    let idx_col = if cols.iter().any(|c| c == "v") { "v" } else { "ver" };
                    format!(
                        "ALTER TABLE `{db}`.`{tbl}` ADD INDEX `idx_{step}` (`{idx_col}`), COMMENT='AFTER id FIRST DROP', AUTO_INCREMENT={}",
                        100 + step
                    )
                }
            };
            sqlx::query(&sql).execute(pool).await.unwrap_or_else(|e| {
                panic!("ALTER failed `{sql}`: {e}");
            });
            *cols = fetch_schema(pool, db, tbl).await.unwrap().names;
            true
        }

        async fn insert_sentinel_row(
            pool: &sqlx::MySqlPool,
            db: &str,
            tbl: &str,
            id: i64,
            cols: &[String],
        ) {
            let col_list: Vec<String> = cols.iter().map(|c| format!("`{c}`")).collect();
            let vals: Vec<String> = cols
                .iter()
                .map(|c| match c.as_str() {
                    "id" => id.to_string(),
                    "ver" => (id * 10).to_string(),
                    other => format!("'v_{other}_{id}'"),
                })
                .collect();
            let sql = format!(
                "INSERT INTO `{db}`.`{tbl}` ({}) VALUES ({})",
                col_list.join(","),
                vals.join(",")
            );
            sqlx::query(&sql).execute(pool).await.unwrap_or_else(|e| {
                panic!("INSERT failed `{sql}`: {e}");
            });
        }

        async fn read_mysql_ground_truth(
            pool: &sqlx::MySqlPool,
            db: &str,
            tbl: &str,
            cols: &[String],
        ) -> Vec<Vec<String>> {
            let sel: Vec<String> = cols
                .iter()
                .map(|c| format!("COALESCE(CAST(`{c}` AS CHAR), '__NULL__')"))
                .collect();
            let sql = format!(
                "SELECT {} FROM `{db}`.`{tbl}` ORDER BY `id` ASC",
                sel.join(", ")
            );
            let rows = sqlx::query(&sql).fetch_all(pool).await.unwrap();
            rows.into_iter()
                .map(|r| {
                    (0..cols.len())
                        .map(|i| r.try_get::<String, _>(i).unwrap_or_else(|_| "__NULL__".into()))
                        .collect()
                })
                .collect()
        }

        let mut total_checked = 0usize;
        let mut total_ok = 0usize;
        let mut total_refused = 0usize;

        // Build full 2-ALTER (64) + 3-ALTER (125) sequence list
        let all_ops = [
            Op::AddEnd,
            Op::AddFirst,
            Op::AddAfterId,
            Op::ModifyLastFirst,
            Op::ModifyLastAfterId,
            Op::DropLast,
            Op::ChangeLast,
        ];
        let mut sequences: Vec<(String, Vec<Op>)> = Vec::new();
        // 49 column 2-ALTER sequences
        for &a in &all_ops {
            for &b in &all_ops {
                sequences.push((format!("2a_{a:?}_{b:?}"), vec![a, b]));
            }
        }
        // 15 non-column 2-ALTER pairs
        sequences.push(("2a_NonCol_NonCol".into(), vec![Op::NonCol, Op::NonCol]));
        for &a in &all_ops {
            sequences.push((format!("2a_NonCol_{a:?}"), vec![Op::NonCol, a]));
            sequences.push((format!("2a_{a:?}_NonCol"), vec![a, Op::NonCol]));
        }
        // 125 3-ALTER sequences across the 5 core column mutators
        let core5 = [
            Op::AddEnd,
            Op::AddFirst,
            Op::AddAfterId,
            Op::ModifyLastAfterId,
            Op::DropLast,
        ];
        for &a in &core5 {
            for &b in &core5 {
                for &c in &core5 {
                    sequences.push((format!("3a_{a:?}_{b:?}_{c:?}"), vec![a, b, c]));
                }
            }
        }

        let tbl = format!("b204_m_{tag}");
        for (seq_idx, (label, ops)) in sequences.iter().enumerate() {
            let dest_t = format!("b204_d_{seq_idx}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{tbl}`"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{my_db}`.`{tbl}` (id BIGINT PRIMARY KEY, ver INT NOT NULL, v VARCHAR(32))"
            ))
            .execute(&pool)
            .await
            .unwrap();
            let mut cols = vec!["id".to_string(), "ver".to_string(), "v".to_string()];
            insert_sentinel_row(&pool, &my_db, &tbl, 1, &cols).await;

            // Bootstrap
            Box::pin(crate::transfer(
                &my_dsn,
                &ch_dsn,
                &format!("{my_db}.{tbl}"),
                &cdc_opts(&dest_t),
            ))
            .await
            .unwrap_or_else(|e| panic!("bootstrap failed on {label}: {e}"));

            // Execute sequence with sentinel rows written BETWEEN every ALTER and AFTER the last!
            let mut next_id = 2i64;
            let mut valid_seq = true;
            for (step, &op) in ops.iter().enumerate() {
                if !apply_op(&pool, &my_db, &tbl, op, step + 1, &mut cols).await {
                    valid_seq = false;
                    break;
                }
                insert_sentinel_row(&pool, &my_db, &tbl, next_id, &cols).await;
                next_id += 1;
            }
            if !valid_seq {
                let _ = ch_q(&ch_db, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{dest_t}`")).await;
                let _ = ch_q(
                    &ch_db,
                    &format!("ALTER TABLE `{ch_db}`.`_apitap_state` DELETE WHERE dest_table = '{dest_t}' SETTINGS mutations_sync = 1"),
                )
                .await;
                continue;
            }
            // Mirror agent-rs ClickHouse auto-schema-evolution: add any new columns on ClickHouse
            for c in &cols {
                if c != "id" && c != "ver" && c != "v" {
                    ch_q(
                        &ch_db,
                        &format!(
                            "ALTER TABLE `{ch_db}`.`{dest_t}` ADD COLUMN IF NOT EXISTS `{c}` Nullable(String)"
                        ),
                    )
                    .await;
                }
            }

            let gt = read_mysql_ground_truth(&pool, &my_db, &tbl, &cols).await;
            let res = Box::pin(crate::transfer(
                &my_dsn,
                &ch_dsn,
                &format!("{my_db}.{tbl}"),
                &cdc_opts(&dest_t),
            ))
            .await;
            total_checked += 1;

            let compare_mode = std::env::var("TEST_COMPARE_MODE").is_ok_and(|v| v == "1");
            let is_pure_healthy = ops.iter().all(|o| matches!(o, Op::AddEnd | Op::NonCol));
            match res {
                Ok(_) => {
                    total_ok += 1;
                    // Query EVERY row and EVERY live column in ClickHouse and compare cell-by-cell against MySQL ground truth!
                    let ch_sel: Vec<String> = cols
                        .iter()
                        .map(|c| format!("ifNull(toString(`{c}`), '__NULL__')"))
                        .collect();
                    let eng = ch_q(
                        "default",
                        &format!("SELECT engine FROM system.tables WHERE database = '{ch_db}' AND name = '{dest_t}' FORMAT TabSeparatedRaw"),
                    )
                    .await;
                    let final_clause = if eng.trim().contains("Replacing") {
                        "FINAL WHERE `_apitap_deleted` = 0 "
                    } else {
                        ""
                    };
                    let ch_out = ch_q(
                        &ch_db,
                        &format!(
                            "SELECT {} FROM `{ch_db}`.`{dest_t}` {final_clause}ORDER BY `id` ASC FORMAT TabSeparatedRaw",
                            ch_sel.join(", ")
                        ),
                    )
                    .await;
                    let ch_rows: Vec<Vec<String>> = ch_out
                        .lines()
                        .filter(|l| !l.is_empty())
                        .map(|l| l.split('\t').map(String::from).collect())
                        .collect();
                    if ch_rows == gt {
                        eprintln!("MATRIX_RES {label} OK_EXACT");
                    } else if compare_mode {
                        eprintln!("MATRIX_RES {label} OK_WRONG");
                    } else {
                        assert_eq!(
                            ch_rows, gt,
                            "SILENT CORRUPTION on MySQL {my_ver} sequence {label} (cols={cols:?})!\nMySQL: {gt:?}\nCH:    {ch_rows:?}"
                        );
                    }
                }
                Err(e) => {
                    total_refused += 1;
                    eprintln!("MATRIX_RES {label} REFUSED");
                    if compare_mode {
                        let _ = ch_q(&ch_db, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{dest_t}`")).await;
                        let _ = ch_q(
                            &ch_db,
                            &format!("ALTER TABLE `{ch_db}`.`_apitap_state` DELETE WHERE dest_table = '{dest_t}' SETTINGS mutations_sync = 1"),
                        )
                        .await;
                        continue;
                    }
                    let msg = e.to_string();
                    assert!(
                        !is_pure_healthy,
                        "FALSE REFUSAL on healthy sequence {label} (MySQL {my_ver}): {msg}"
                    );
                    assert!(
                        msg.contains(&tbl),
                        "error missing table name on {label}: {msg}"
                    );
                    assert!(
                        msg.contains("changing columns again will not recover it")
                            && msg.contains("Resync"),
                        "error missing recovery guidance on {label}: {msg}"
                    );
                    let prefix600: String = msg.chars().take(600).collect();
                    assert!(
                        prefix600.contains("Resync"),
                        "recovery guidance truncated past 600 chars on {label}: {prefix600}"
                    );
                    // Verify ZERO rows written past bootstrap row 1 (or if an earlier safe prefix window landed, zero corrupted rows)
                    let ch_sel: Vec<String> = cols
                        .iter()
                        .map(|c| format!("ifNull(toString(`{c}`), '__NULL__')"))
                        .collect();
                    let eng = ch_q(
                        "default",
                        &format!("SELECT engine FROM system.tables WHERE database = '{ch_db}' AND name = '{dest_t}' FORMAT TabSeparatedRaw"),
                    )
                    .await;
                    let final_clause = if eng.trim().contains("Replacing") {
                        "FINAL WHERE `_apitap_deleted` = 0 "
                    } else {
                        ""
                    };
                    let ch_out = ch_q(
                        &ch_db,
                        &format!(
                            "SELECT {} FROM `{ch_db}`.`{dest_t}` {final_clause}ORDER BY `id` ASC FORMAT TabSeparatedRaw",
                            ch_sel.join(", ")
                        ),
                    )
                    .await;
                    let ch_rows: Vec<Vec<String>> = ch_out
                        .lines()
                        .filter(|l| !l.is_empty())
                        .map(|l| l.split('\t').map(String::from).collect())
                        .collect();
                    // Every row present in CH must match MySQL ground truth (for row 1, id=1, ver=10, v='v_v_1' if v survived)
                    assert!(
                        ch_rows.len() < gt.len(),
                        "refused sequence {label} should not have applied all rows: ch={} gt={}",
                        ch_rows.len(),
                        gt.len()
                    );
                    for r in &ch_rows {
                        let rid = &r[cols.iter().position(|c| c == "id").unwrap()];
                        let gt_match = gt
                            .iter()
                            .find(|g| &g[cols.iter().position(|c| c == "id").unwrap()] == rid)
                            .expect("row id in CH not in MySQL");
                        // Surviving columns of any pre-refusal row must not contain shifted values from other columns
                        for (ci, cname) in cols.iter().enumerate() {
                            if r[ci] != "__NULL__" && r[ci] != gt_match[ci] {
                                panic!(
                                    "CORRUPTED VALUE on refused sequence {label} col `{cname}` row {rid}: ch={} mysql={}",
                                    r[ci], gt_match[ci]
                                );
                            }
                        }
                    }
                    // Verify `"refused":true` was persisted in `_apitap_state`
                    let st_json = ch_q(
                        &ch_db,
                        &format!(
                            "SELECT watermark FROM `{ch_db}`.`_apitap_state` FINAL WHERE dest_table = '{dest_t}' AND startsWith(source_id, 'server-identity:mysql-cols:') FORMAT TabSeparatedRaw"
                        ),
                    )
                    .await;
                    assert!(
                        st_json.contains("\"refused\":true"),
                        "refused latch not persisted on {label}: {st_json}"
                    );
                }
            }
            let _ = ch_q(&ch_db, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{dest_t}`")).await;
            let _ = ch_q(
                &ch_db,
                &format!("ALTER TABLE `{ch_db}`.`_apitap_state` DELETE WHERE dest_table = '{dest_t}' SETTINGS mutations_sync = 1"),
            )
            .await;
        }
        eprintln!(
            "[b204] MySQL {my_ver} exhaustive 2+3 ALTER matrix PASSED: checked={total_checked} ok={total_ok} refused={total_refused} silent_corruptions=0"
        );
        assert!(total_checked >= 150, "too few sequences checked: {total_checked}");

        // Part C1: QA B204 exact repro with PII `__safe` view under MINIMAL -> REFUSED with 0 rows & 0 PII leak!
        let pii_tbl = format!("b204_pii_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{pii_tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{pii_tbl}` (id BIGINT PRIMARY KEY, ver INT NOT NULL, v VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{pii_tbl}` VALUES (1, 1, 'init')"))
            .execute(&pool)
            .await
            .unwrap();
        Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{pii_tbl}"),
            &cdc_opts(&pii_tbl),
        ))
        .await
        .unwrap();
        // Run QA repro: ADD a; ADD b; INSERT (PUBLIC_A, TOP_SECRET_PII_B); MODIFY b AFTER v; INSERT (TOP_SECRET_PII_B2, PUBLIC_A2)
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{pii_tbl}` ADD COLUMN a VARCHAR(32)"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{pii_tbl}` ADD COLUMN b VARCHAR(32)"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{pii_tbl}` (id, ver, v, a, b) VALUES (2, 1, 'v2', 'PUBLIC_A', 'TOP_SECRET_PII_B')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{pii_tbl}` MODIFY COLUMN b VARCHAR(32) AFTER v"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{pii_tbl}` (id, ver, v, b, a) VALUES (3, 1, 'v3', 'TOP_SECRET_PII_B2', 'PUBLIC_A2')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        ch_q(
            &ch_db,
            &format!("ALTER TABLE `{ch_db}`.`{pii_tbl}` ADD COLUMN a Nullable(String), ADD COLUMN b Nullable(String)"),
        )
        .await;
        // Create ClickHouse __safe view masking ONLY column `b` (the PII column)
        let pii_eng = ch_q(
            "default",
            &format!("SELECT engine FROM system.tables WHERE database = '{ch_db}' AND name = '{pii_tbl}' FORMAT TabSeparatedRaw"),
        )
        .await;
        let pii_final = if pii_eng.trim().contains("Replacing") {
            " FINAL WHERE `_apitap_deleted` = 0"
        } else {
            ""
        };
        ch_q(
            &ch_db,
            &format!(
                "CREATE OR REPLACE VIEW `{ch_db}`.`{pii_tbl}__safe` AS SELECT id, ver, v, a, '***REDACTED***' AS b FROM `{ch_db}`.`{pii_tbl}`{pii_final}"
            ),
        )
        .await;
        let err_pii = Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{pii_tbl}"),
            &cdc_opts(&pii_tbl),
        ))
        .await
        .expect_err("QA B204 repro under MINIMAL MUST be refused");
        assert!(err_pii.to_string().contains(&pii_tbl));
        assert!(err_pii.to_string().contains("changing columns again will not recover it"));
        let safe_dump = ch_q(
            &ch_db,
            &format!("SELECT id, a, b FROM `{ch_db}`.`{pii_tbl}__safe` ORDER BY id FORMAT TabSeparatedRaw"),
        )
        .await;
        assert!(
            !safe_dump.contains("TOP_SECRET_PII"),
            "PII leaked into __safe view: {safe_dump}"
        );
        assert_eq!(
            safe_dump.lines().count(),
            1,
            "ZERO post-ALTER rows may be written on refusal: {safe_dump}"
        );
        // Second attempt MUST stay latched as previously refused
        let err_pii2 = Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{pii_tbl}"),
            &cdc_opts(&pii_tbl),
        ))
        .await
        .expect_err("refused latch must block retry");
        assert!(err_pii2.to_string().contains("previously refused"));

        // Part C2: Tricky SQL edge cases on real MySQL (ENUM('FIRST','AFTER','DROP'), multi-clause, VIRTUAL generated, DROP+readd)
        let tricky_tbl = format!("b204_tricky_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{tricky_tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{tricky_tbl}` (id BIGINT PRIMARY KEY, ver INT NOT NULL, v VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{tricky_tbl}` VALUES (1, 1, 'ok')"))
            .execute(&pool)
            .await
            .unwrap();
        Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{tricky_tbl}"),
            &cdc_opts(&tricky_tbl),
        ))
        .await
        .unwrap();
        // Healthy ENUM('FIRST','AFTER','DROP') + COMMENT 'FIRST DROP id' + non-column ENGINE/AUTO_INCREMENT/INDEX
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{tricky_tbl}` ADD COLUMN status ENUM('FIRST','AFTER','DROP') DEFAULT 'AFTER' COMMENT 'FIRST DROP id'"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{tricky_tbl}` ADD INDEX idx_tr (v), ENGINE=InnoDB, AUTO_INCREMENT=200, COMMENT='AFTER id'"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tricky_tbl}` (id, ver, v, status) VALUES (2, 2, 'ok2', 'FIRST')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        ch_q(
            &ch_db,
            &format!("ALTER TABLE `{ch_db}`.`{tricky_tbl}` ADD COLUMN status Nullable(String)"),
        )
        .await;
        Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{tricky_tbl}"),
            &cdc_opts(&tricky_tbl),
        ))
        .await
        .expect("ENUM('FIRST','AFTER','DROP') + non-column ALTER must succeed");

        // Generated VIRTUAL column at the end must succeed on MySQL 8.4 (writes VIRTUAL values
        // in binlog_row_image=FULL just like ordinary columns) and land the computed value!
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{tricky_tbl}` ADD COLUMN g INT GENERATED ALWAYS AS (ver + 1) VIRTUAL"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tricky_tbl}` (id, ver, v, status) VALUES (3, 3, 'ok3', 'DROP')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        ch_q(
            &ch_db,
            &format!("ALTER TABLE `{ch_db}`.`{tricky_tbl}` ADD COLUMN g Nullable(Int32)"),
        )
        .await;
        Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{tricky_tbl}"),
            &cdc_opts(&tricky_tbl),
        ))
        .await
        .expect("VIRTUAL generated column at end must succeed");
        let g_val = ch_q(
            &ch_db,
            &format!(
                "SELECT g FROM `{ch_db}`.`{tricky_tbl}` FINAL WHERE id = 3 FORMAT TabSeparatedRaw"
            ),
        )
        .await;
        assert_eq!(g_val.trim(), "4", "VIRTUAL generated column value must land: {g_val}");

        // Part C3: DROP COLUMN v then ADD COLUMN v back (same name) MUST fail closed!
        let dr_tbl = format!("b204_drop_readd_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{dr_tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{dr_tbl}` (id BIGINT PRIMARY KEY, ver INT NOT NULL, v VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{dr_tbl}` VALUES (1, 1, 'old_secret')"))
            .execute(&pool)
            .await
            .unwrap();
        Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{dr_tbl}"),
            &cdc_opts(&dr_tbl),
        ))
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{dr_tbl}` VALUES (2, 2, 'wiped_val')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{dr_tbl}` DROP COLUMN v"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{dr_tbl}` ADD COLUMN v VARCHAR(32)"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{dr_tbl}` VALUES (3, 3, 'new_val')"))
            .execute(&pool)
            .await
            .unwrap();
        let dr_err = Box::pin(crate::transfer(
            &my_dsn,
            &ch_dsn,
            &format!("{my_db}.{dr_tbl}"),
            &cdc_opts(&dr_tbl),
        ))
        .await
        .expect_err("DROP v + ADD v must fail closed");
        assert!(dr_err.to_string().contains("DROP COLUMN"));

        // Part C4: RENAME COLUMN (MySQL 8.0 / 8.4)
        if supports_rename_col {
            let rn_tbl = format!("b204_rncol_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{rn_tbl}`"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{my_db}`.`{rn_tbl}` (id BIGINT PRIMARY KEY, ver INT NOT NULL, v VARCHAR(32))"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{rn_tbl}` VALUES (1, 1, 'before')"))
                .execute(&pool)
                .await
                .unwrap();
            Box::pin(crate::transfer(
                &my_dsn,
                &ch_dsn,
                &format!("{my_db}.{rn_tbl}"),
                &cdc_opts(&rn_tbl),
            ))
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{rn_tbl}` VALUES (2, 2, 'pre_ren')"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{rn_tbl}` RENAME COLUMN v TO v2"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{rn_tbl}` VALUES (3, 3, 'post_ren')"))
                .execute(&pool)
                .await
                .unwrap();
            let rn_err = Box::pin(crate::transfer(
                &my_dsn,
                &ch_dsn,
                &format!("{my_db}.{rn_tbl}"),
                &cdc_opts(&rn_tbl),
            ))
            .await
            .expect_err("RENAME COLUMN with pre-rename rows must fail closed");
            assert!(rn_err.to_string().contains(&rn_tbl));
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{rn_tbl}`"))
                .execute(&pool)
                .await;
        }

        // Part C5: `binlog_row_metadata=FULL` (MySQL 8.0 & 8.4) passes QA B204 repro WITHOUT refusal & 0 PII leak!
        if supports_full {
            let orig_meta: String = sqlx::query_scalar("SELECT CAST(@@global.binlog_row_metadata AS CHAR)")
                .fetch_one(&pool)
                .await
                .unwrap();
            sqlx::query("SET GLOBAL binlog_row_metadata = 'FULL'")
                .execute(&pool)
                .await
                .unwrap();
            let full_tbl = format!("b204_full_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{full_tbl}`"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{my_db}`.`{full_tbl}` (id BIGINT PRIMARY KEY, ver INT NOT NULL, v VARCHAR(32))"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{full_tbl}` VALUES (1, 1, 'init')"))
                .execute(&pool)
                .await
                .unwrap();
            Box::pin(crate::transfer(
                &my_dsn,
                &ch_dsn,
                &format!("{my_db}.{full_tbl}"),
                &cdc_opts(&full_tbl),
            ))
            .await
            .unwrap();

            // Exact QA B204 repro under binlog_row_metadata=FULL!
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{full_tbl}` ADD COLUMN a VARCHAR(32)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{full_tbl}` ADD COLUMN b VARCHAR(32)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "INSERT INTO `{my_db}`.`{full_tbl}` (id, ver, v, a, b) VALUES (2, 1, 'v2', 'PUBLIC_A', 'TOP_SECRET_PII_B')"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!(
                "ALTER TABLE `{my_db}`.`{full_tbl}` MODIFY COLUMN b VARCHAR(32) AFTER v"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!(
                "INSERT INTO `{my_db}`.`{full_tbl}` (id, ver, v, b, a) VALUES (3, 1, 'v3', 'TOP_SECRET_PII_B2', 'PUBLIC_A2')"
            ))
            .execute(&pool)
            .await
            .unwrap();
            ch_q(
                &ch_db,
                &format!("ALTER TABLE `{ch_db}`.`{full_tbl}` ADD COLUMN a Nullable(String), ADD COLUMN b Nullable(String)"),
            )
            .await;
            let full_eng = ch_q(
                "default",
                &format!("SELECT engine FROM system.tables WHERE database = '{ch_db}' AND name = '{full_tbl}' FORMAT TabSeparatedRaw"),
            )
            .await;
            let full_final = if full_eng.trim().contains("Replacing") {
                " FINAL WHERE `_apitap_deleted` = 0"
            } else {
                ""
            };
            ch_q(
                &ch_db,
                &format!(
                    "CREATE OR REPLACE VIEW `{ch_db}`.`{full_tbl}__safe` AS SELECT id, ver, v, a, '***REDACTED***' AS b FROM `{ch_db}`.`{full_tbl}`{full_final}"
                ),
            )
            .await;

            let full_res = Box::pin(crate::transfer(
                &my_dsn,
                &ch_dsn,
                &format!("{my_db}.{full_tbl}"),
                &cdc_opts(&full_tbl),
            ))
            .await;
            let _ = sqlx::query(&format!("SET GLOBAL binlog_row_metadata = '{orig_meta}'"))
                .execute(&pool)
                .await;
            full_res.expect("binlog_row_metadata=FULL MUST succeed on QA B204 repro without refusal!");

            let full_rows = ch_q(
                &ch_db,
                &format!("SELECT id, v, a, b FROM `{ch_db}`.`{full_tbl}`{full_final} ORDER BY id FORMAT TabSeparatedRaw"),
            )
            .await;
            assert!(
                full_rows.contains("2\tv2\tPUBLIC_A\tTOP_SECRET_PII_B")
                    && full_rows.contains("3\tv3\tPUBLIC_A2\tTOP_SECRET_PII_B2"),
                "binlog_row_metadata=FULL column mapping mismatch:\n{full_rows}"
            );
            let full_safe = ch_q(
                &ch_db,
                &format!("SELECT id, a, b FROM `{ch_db}`.`{full_tbl}__safe` ORDER BY id FORMAT TabSeparatedRaw"),
            )
            .await;
            assert!(
                !full_safe.contains("TOP_SECRET_PII"),
                "PII leaked into __safe under binlog_row_metadata=FULL: {full_safe}"
            );
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{full_tbl}`"))
                .execute(&pool)
                .await;
        }

        // Cleanup all temp tables & ClickHouse DB
        for t in [&tbl, &pii_tbl, &tricky_tbl, &dr_tbl] {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`"))
                .execute(&pool)
                .await;
        }
        let _ = ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
    }

    /// Lead review points 1–7 real-DB verification:
    /// - Point 1: MariaDB `IF NOT EXISTS` / `IF EXISTS` (ADD/DROP/MODIFY/CHANGE/RENAME) + `ADD VECTOR INDEX`
    /// - Point 2: ALTER on untracked sibling table (including VIRTUAL / unparseable syntax) never stops tracked table
    /// - Point 3: `changelog=true` allows RENAME COLUMN and DROP+ADD when layout matches (no forced Resync all)
    /// - Point 4: STORED generated column at end of table with continuous writes succeeds with exact values
    /// - Point 5: Everyday continuous-write operations (ADD end, multi-ADD, MODIFY type no-pos, ADD INDEX, COMMENT)
    /// - Point 6: `binlog_row_metadata=FULL` wide-table (50 cols, 300 small txs) catch-up benchmark
    #[tokio::test]
    #[ignore]
    async fn real_db_b204_lead_review_points_1_to_7() {
        use crate::{Mode, TransferOptions};

        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn_base = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let is_mariadb = std::env::var("TEST_IS_MARIADB").is_ok_and(|v| v == "1");
        let run_full_bench = std::env::var("TEST_RUN_FULL_BENCH").is_ok_and(|v| v == "1");
        let tag = std::process::id();
        let my_db = my_dsn.rsplit('/').next().unwrap_or("app").split('?').next().unwrap_or("app").to_string();
        let ch_db = format!("b204_rev_{tag}");
        let ch_dsn = format!("{}/{ch_db}", ch_dsn_base.rsplit_once('/').unwrap().0);

        let ch_http_base = ch_dsn_base.replace("clickhouse://", "http://").rsplit_once('/').unwrap().0.to_string();
        let (ch_user, ch_pass, ch_hp) = {
            let s = ch_http_base.strip_prefix("http://").unwrap();
            if let Some((creds, hp)) = s.split_once('@') {
                let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
                (u.to_string(), p.to_string(), hp.to_string())
            } else {
                ("default".to_string(), String::new(), s.to_string())
            }
        };
        let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(30)).build().unwrap();
        let ch_q = |db: &str, sql: &str| {
            let http = http.clone();
            let url = format!("http://{ch_hp}/?database={db}");
            let u = ch_user.clone();
            let p = ch_pass.clone();
            let sql = sql.to_string();
            async move {
                let mut req = http.post(&url).body(sql);
                if !u.is_empty() {
                    req = req.basic_auth(u, Some(p));
                }
                let resp = req.send().await.expect("CH HTTP");
                let st = resp.status();
                let body = resp.text().await.unwrap_or_default();
                assert!(st.is_success(), "CH HTTP {st}: {body}");
                body
            }
        };

        ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
        ch_q("default", &format!("CREATE DATABASE `{ch_db}`")).await;
        let pool = crate::logbased::myrun::control_pool(&my_dsn).await.unwrap();
        let ver: String = sqlx::query_scalar("SELECT CAST(VERSION() AS CHAR)").fetch_one(&pool).await.unwrap();
        eprintln!("[b204-rev] running on {ver} (is_mariadb={is_mariadb})");

        let make_opts = |dest_t: &str, changelog: bool| TransferOptions {
            mode: Mode::LogBased,
            changelog,
            dest_table: Some(dest_t.to_string()),
            ..TransferOptions::default()
        };

        // 1) Everyday continuous-write operations + Point 2 (untracked ALTER) + Point 4 (STORED generated col at end)
        let t_daily = format!("b204_daily_{tag}");
        let t_untracked = format!("b204_untracked_{tag}");
        for t in [&t_daily, &t_untracked] {
            sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t}` (id BIGINT PRIMARY KEY, v VARCHAR(32))")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t}` VALUES (1, 'init')")).execute(&pool).await.unwrap();
        }
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_daily}"), &make_opts(&t_daily, false))).await.unwrap();

        // Untracked table gets VIRTUAL generated column (would be Uncertain if tracked) -> MUST NOT affect t_daily!
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_untracked}` ADD COLUMN vgen BIGINT GENERATED ALWAYS AS (id * 2) VIRTUAL"))
            .execute(&pool)
            .await
            .unwrap();
        // Continuous writes + everyday ALTERs on t_daily:
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` VALUES (2, 'r2')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` ADD INDEX idx_v (v), COMMENT='everyday comment'")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` VALUES (3, 'r3')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` MODIFY COLUMN v VARCHAR(64)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` VALUES (4, 'longer_value_4')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` ADD COLUMN c1 VARCHAR(32)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` VALUES (5, 'r5', 'a5')")).execute(&pool).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` ADD COLUMN c2 VARCHAR(32), ADD COLUMN c3 VARCHAR(32)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` VALUES (6, 'r6', 'a6', 'b6', 'd6')")).execute(&pool).await.unwrap();
        // Point 4: STORED generated column at end of table!
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` ADD COLUMN doubled BIGINT GENERATED ALWAYS AS (id * 2) STORED")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` (id, v, c1, c2, c3) VALUES (7, 'r7', 'a7', 'b7', 'd7')")).execute(&pool).await.unwrap();
        ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`{t_daily}` ADD COLUMN IF NOT EXISTS c1 Nullable(String), ADD COLUMN IF NOT EXISTS c2 Nullable(String), ADD COLUMN IF NOT EXISTS c3 Nullable(String), ADD COLUMN IF NOT EXISTS doubled Nullable(Int64)")).await;
        if is_mariadb {
            // Point 1 on real MariaDB 11.4 / 11.8: IF NOT EXISTS (new + existing no-op) & IF EXISTS (missing no-op)
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` ADD COLUMN IF NOT EXISTS m_opt VARCHAR(16)")).execute(&pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` ADD COLUMN IF NOT EXISTS m_opt VARCHAR(16)")).execute(&pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` DROP COLUMN IF EXISTS no_such_col")).execute(&pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` MODIFY COLUMN IF EXISTS no_such_col VARCHAR(32)")).execute(&pool).await.unwrap();
            sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_daily}` CHANGE COLUMN IF EXISTS no_such_col ghost2 VARCHAR(32)")).execute(&pool).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_daily}` (id, v, c1, c2, c3, m_opt) VALUES (8, 'r8', 'a8', 'b8', 'd8', 'ok8')")).execute(&pool).await.unwrap();
            ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`{t_daily}` ADD COLUMN IF NOT EXISTS m_opt Nullable(String)")).await;
        }
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_daily}"), &make_opts(&t_daily, false)))
            .await
            .expect("everyday continuous-write ALTERs + STORED generated + untracked VIRTUAL + MariaDB IF NOT EXISTS must succeed");
        let row7 = ch_q(&ch_db, &format!("SELECT id, v, c1, c2, c3, doubled FROM `{ch_db}`.`{t_daily}` WHERE id = 7 FORMAT TabSeparatedRaw")).await;
        assert_eq!(row7.trim(), "7\tr7\ta7\tb7\td7\t14", "row 7 with STORED generated col mismatch: {row7:?}");
        if is_mariadb {
            let row8 = ch_q(&ch_db, &format!("SELECT id, m_opt, doubled FROM `{ch_db}`.`{t_daily}` WHERE id = 8 FORMAT TabSeparatedRaw")).await;
            assert_eq!(row8.trim(), "8\tok8\t16", "MariaDB IF NOT EXISTS row 8 mismatch: {row8:?}");
        }
        eprintln!("[b204-rev] PASS Points 1, 2, 4, 5 everyday ops on {ver}");

        // 2) Point 3: Changelog pipeline allows RENAME/CHANGE COLUMN and DROP+ADD when layout matches!
        let t_cl = format!("b204_cl_ren_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_cl}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_cl}` (id BIGINT PRIMARY KEY, v VARCHAR(32))")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_cl}` VALUES (1, 'old1')")).execute(&pool).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_cl}"), &make_opts(&t_cl, true))).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_cl}` CHANGE COLUMN v v_renamed VARCHAR(32)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_cl}` VALUES (2, 'new2')")).execute(&pool).await.unwrap();
        ch_q(&ch_db, &format!("ALTER TABLE `{ch_db}`.`{t_cl}` ADD COLUMN IF NOT EXISTS v_renamed Nullable(String)")).await;
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_cl}"), &make_opts(&t_cl, true)))
            .await
            .expect("changelog RENAME/CHANGE COLUMN must succeed without forcing Resync all");
        let cl_r2 = ch_q(&ch_db, &format!("SELECT id, v_renamed FROM `{ch_db}`.`{t_cl}` WHERE id = 2 FORMAT TabSeparatedRaw")).await;
        assert_eq!(cl_r2.trim(), "2\tnew2", "changelog renamed col row 2 mismatch: {cl_r2:?}");
        eprintln!("[b204-rev] PASS Point 3 changelog RENAME on {ver}");

        // 2b) Non-changelog CDC rename: BOTH first refusal AND second latched retry via `run.rs`
        //     must repeat `renamed column \`v\` to \`v_renamed\` in the binlog` + recovery guidance.
        let t_ren_latch = format!("b204_cdc_ren_latch_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_ren_latch}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_ren_latch}` (id BIGINT PRIMARY KEY, v VARCHAR(32))")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_ren_latch}` VALUES (1, 'old1')")).execute(&pool).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_ren_latch}"), &make_opts(&t_ren_latch, false))).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{my_db}`.`{t_ren_latch}` CHANGE COLUMN v v_renamed VARCHAR(32)")).execute(&pool).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_ren_latch}` VALUES (2, 'new2')")).execute(&pool).await.unwrap();
        let err1 = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_ren_latch}"), &make_opts(&t_ren_latch, false)))
            .await
            .expect_err("first transfer after CDC rename must refuse")
            .to_string();
        let expected_rename = format!("log_based: {my_db}.{t_ren_latch} renamed column `v` to `v_renamed` in the binlog");
        assert!(err1.contains(&expected_rename), "first refusal missing rename detail: {err1}");
        assert!(err1.contains("changing columns again will not recover it"), "first refusal missing recovery detail: {err1}");
        let err2 = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_ren_latch}"), &make_opts(&t_ren_latch, false)))
            .await
            .expect_err("second transfer after CDC rename must stay latched")
            .to_string();
        assert!(err2.contains(&expected_rename), "second latched refusal (run.rs) missing rename detail: {err2}");
        assert!(err2.contains("changing columns again will not recover it"), "second latched refusal missing recovery detail: {err2}");
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_ren_latch}`")).execute(&pool).await;
        eprintln!("[b204-rev] PASS latched CDC rename retry message on {ver}");

        // 3) Point 6: `binlog_row_metadata=FULL` wide-table (50 cols, 300 small txs) benchmark
        if run_full_bench {
            let orig_meta: String = sqlx::query_scalar("SELECT CAST(@@global.binlog_row_metadata AS CHAR)").fetch_one(&pool).await.unwrap();
            sqlx::query("SET GLOBAL binlog_row_metadata = 'FULL'").execute(&pool).await.unwrap();
            let t_wide = format!("b204_wide50_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_wide}`")).execute(&pool).await.unwrap();
            let col_defs: String = (1..=49).map(|i| format!("c{i} VARCHAR(24)")).collect::<Vec<_>>().join(", ");
            sqlx::query(&format!("CREATE TABLE `{my_db}`.`{t_wide}` (id BIGINT PRIMARY KEY, {col_defs})")).execute(&pool).await.unwrap();
            let init_vals: String = (1..=49).map(|i| format!("'v0_{i}'")).collect::<Vec<_>>().join(", ");
            sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_wide}` VALUES (0, {init_vals})")).execute(&pool).await.unwrap();
            Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_wide}"), &make_opts(&t_wide, false))).await.unwrap();

            // Write 300 separate single-row autocommit transactions (300 TABLE_MAP + ROWS + XID events)
            for k in 1..=300i64 {
                let vals: String = (1..=49).map(|i| format!("'r{k}_{i}'")).collect::<Vec<_>>().join(", ");
                sqlx::query(&format!("INSERT INTO `{my_db}`.`{t_wide}` VALUES ({k}, {vals})")).execute(&pool).await.unwrap();
            }
            let t0 = std::time::Instant::now();
            let res_wide = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &format!("{my_db}.{t_wide}"), &make_opts(&t_wide, false))).await;
            let elapsed_ms = t0.elapsed().as_millis();
            let _ = sqlx::query(&format!("SET GLOBAL binlog_row_metadata = '{orig_meta}'")).execute(&pool).await;
            res_wide.expect("wide 50-col FULL benchmark must succeed");
            let cnt: usize = ch_q(&ch_db, &format!("SELECT count() FROM `{ch_db}`.`{t_wide}` FORMAT TabSeparatedRaw")).await.trim().parse().unwrap();
            assert_eq!(cnt, 301);
            eprintln!("[b204-rev] BENCH_FULL_WIDE50_300TX elapsed_ms={elapsed_ms} rows={cnt}");
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_wide}`")).execute(&pool).await;
        }

        for t in [&t_daily, &t_untracked, &t_cl] {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t}`")).execute(&pool).await;
        }
        let _ = ch_q("default", &format!("DROP DATABASE IF EXISTS `{ch_db}`")).await;
    }

    /// QA regression test: a plain `DROP COLUMN` executed after `resolve()` read
    /// `c.schema` and before `master_position` captured the window end must NOT
    /// be falsely refused as drop-and-readd, whereas a real `DROP COLUMN`
    /// followed by `ADD COLUMN` in the same window must still be refused.
    #[tokio::test]
    #[ignore = "requires live MySQL via TEST_MY_DSN"]
    async fn real_db_b204_drop_column_between_resolve_and_master_position() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let my_db = my_dsn
            .rsplit('/')
            .next()
            .unwrap()
            .split('?')
            .next()
            .unwrap()
            .to_string();
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .unwrap();
        let tag = format!(
            "{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                % 100_000
        );
        let wire_url = crate::dialect::mysql::secure_url(&my_dsn);
        let global_checksum: String =
            sqlx::query_scalar("SELECT CAST(@@global.binlog_checksum AS CHAR)")
                .fetch_one(&pool)
                .await
                .unwrap();
        let no_checksum = global_checksum.eq_ignore_ascii_case("NONE");

        // Case A: plain DROP COLUMN happens AFTER `resolve()` cached pre-DROP schema
        // and BEFORE `master_position` captures `stop_line`.
        let t_plain = format!("b204_drop_gap_{tag}");
        let q_plain = format!("{my_db}.{t_plain}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_plain}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{t_plain}` (id BIGINT PRIMARY KEY, v VARCHAR(32), extra VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_plain}` VALUES (1, 'before', 'e1')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (start_file, start_pos) = master_position(&pool).await.unwrap();
        let pre_drop_schema = fetch_schema(&pool, &my_db, &t_plain).await.unwrap();
        assert!(
            pre_drop_schema.names.iter().any(|c| c == "extra"),
            "pre-DROP schema must still contain extra"
        );

        // Execute plain DROP COLUMN + post-DROP insert in the gap before master_position.
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_plain}` DROP COLUMN extra"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_plain}` VALUES (2, 'after_drop')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (end_file, end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(start_file, end_file, "binlog rotated mid-test");
        let start_u = pack_pos(&start_file, start_pos);
        let stop_u = pack_pos(&end_file, end_pos);

        let mut w = MyWire::connect(&wire_url).await.unwrap();
        w.binlog_dump(910_001, &start_file, start_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let refused1: std::sync::Arc<std::sync::Mutex<Vec<(String, Option<(String, String)>)>>> =
            Default::default();
        let mut sess = MySession {
            no_checksum,
            file: start_file.clone(),
            tracked: [(q_plain.clone(), vec!["id".to_string()])].into_iter().collect(),
            refused_tables: Some(std::sync::Arc::clone(&refused1)),
            ..Default::default()
        };
        // Seed stale pre-DROP schema just like `myrun.rs::drain_windows` does from `c.schema`.
        sess.st.schemas.insert(q_plain.clone(), pre_drop_schema);
        sess.live_cols.insert(
            q_plain.clone(),
            LiveColState::Exact(vec!["id".into(), "v".into(), "extra".into()]),
        );

        let out = drain_binlog(&mut w, &pool, &mut sess, start_u, stop_u, 15, 4 << 20, false, None)
            .await
            .expect("plain DROP COLUMN between resolve() and master_position must NOT be refused");
        assert!(
            refused1.lock().unwrap().is_empty(),
            "plain DROP COLUMN must not latch refusal: {:?}",
            *refused1.lock().unwrap()
        );
        assert!(
            out.events() >= 1,
            "post-DROP row must be captured in drain outcome"
        );
        eprintln!("[b204-drop-gap] PASS Case A: plain DROP between resolve() and master_position succeeded");

        // Case B: real DROP COLUMN followed by ADD COLUMN of same name in the same window -> MUST refuse.
        let t_readd = format!("b204_drop_readd_{tag}");
        let q_readd = format!("{my_db}.{t_readd}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_readd}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{t_readd}` (id BIGINT PRIMARY KEY, v VARCHAR(32), extra VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_readd}` VALUES (1, 'before', 'e1')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (start_file2, start_pos2) = master_position(&pool).await.unwrap();
        let pre_schema2 = fetch_schema(&pool, &my_db, &t_readd).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_readd}` DROP COLUMN extra"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_readd}` ADD COLUMN extra VARCHAR(32)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_readd}` VALUES (2, 'readded', 'e2')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (end_file2, end_pos2) = master_position(&pool).await.unwrap();
        assert_eq!(start_file2, end_file2, "binlog rotated mid-test");
        let start_u2 = pack_pos(&start_file2, start_pos2);
        let stop_u2 = pack_pos(&end_file2, end_pos2);

        let mut w2 = MyWire::connect(&wire_url).await.unwrap();
        w2.binlog_dump(910_002, &start_file2, start_pos2, HEARTBEAT_SECS)
            .await
            .unwrap();
        let refused2: std::sync::Arc<std::sync::Mutex<Vec<(String, Option<(String, String)>)>>> =
            Default::default();
        let mut sess2 = MySession {
            no_checksum,
            file: start_file2.clone(),
            tracked: [(q_readd.clone(), vec!["id".to_string()])].into_iter().collect(),
            refused_tables: Some(std::sync::Arc::clone(&refused2)),
            ..Default::default()
        };
        sess2.st.schemas.insert(q_readd.clone(), pre_schema2);
        sess2.live_cols.insert(
            q_readd.clone(),
            LiveColState::Exact(vec!["id".into(), "v".into(), "extra".into()]),
        );

        let err_readd = match drain_binlog(&mut w2, &pool, &mut sess2, start_u2, stop_u2, 15, 4 << 20, false, None).await {
            Err(e) => e.to_string(),
            Ok(_) => panic!("DROP COLUMN followed by ADD COLUMN must still be refused"),
        };
        assert!(
            err_readd.contains("followed by re-adding"),
            "unexpected error for DROP+ADD: {err_readd}"
        );
        assert!(
            refused2.lock().unwrap().iter().any(|(t, _)| t == &q_readd),
            "DROP+ADD must latch refusal"
        );
        eprintln!("[b204-drop-gap] PASS Case B: DROP+ADD in same window still refused");

        // Case C: Changelog RENAME a TO b followed by ADD COLUMN a -> MUST refuse
        // because `a` still exists in live source catalog (B233 cannot detect it).
        let t_cl_readd = format!("b204_cl_ren_readd_{tag}");
        let q_cl_readd = format!("{my_db}.{t_cl_readd}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_cl_readd}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{t_cl_readd}` (id BIGINT PRIMARY KEY, email VARCHAR(64))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_cl_readd}` VALUES (1, 'a@example.com')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (sf3, sp3) = master_position(&pool).await.unwrap();
        let pre_sc3 = fetch_schema(&pool, &my_db, &t_cl_readd).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_cl_readd}` CHANGE COLUMN email email_bak VARCHAR(64)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_cl_readd}` ADD COLUMN email VARCHAR(64)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_cl_readd}` VALUES (2, 'leak@example.com', 'new@example.com')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (ef3, ep3) = master_position(&pool).await.unwrap();
        assert_eq!(sf3, ef3);
        let su3 = pack_pos(&sf3, sp3);
        let eu3 = pack_pos(&ef3, ep3);
        let mut w3 = MyWire::connect(&wire_url).await.unwrap();
        w3.binlog_dump(910_003, &sf3, sp3, HEARTBEAT_SECS)
            .await
            .unwrap();
        let refused3: std::sync::Arc<std::sync::Mutex<Vec<(String, Option<(String, String)>)>>> =
            Default::default();
        let mut sess3 = MySession {
            no_checksum,
            file: sf3.clone(),
            tracked: [(q_cl_readd.clone(), vec!["id".to_string()])].into_iter().collect(),
            refused_tables: Some(std::sync::Arc::clone(&refused3)),
            ..Default::default()
        };
        sess3.st.schemas.insert(q_cl_readd.clone(), pre_sc3);
        sess3.live_cols.insert(
            q_cl_readd.clone(),
            LiveColState::Exact(vec!["id".into(), "email".into()]),
        );
        let err_cl_readd = match drain_binlog(&mut w3, &pool, &mut sess3, su3, eu3, 15, 4 << 20, true, None).await {
            Err(e) => e.to_string(),
            Ok(_) => panic!("changelog RENAME email->email_bak + ADD email must be refused"),
        };
        assert!(
            err_cl_readd.contains("renamed column `email` to `email_bak` in the binlog"),
            "unexpected changelog rename+add error: {err_cl_readd}"
        );
        assert!(
            refused3.lock().unwrap().iter().any(|(t, r)| t == &q_cl_readd && r.as_ref() == Some(&("email".into(), "email_bak".into()))),
            "changelog rename+add must latch rename pair: {:?}",
            *refused3.lock().unwrap()
        );
        eprintln!("[b204-drop-gap] PASS Case C: changelog RENAME a->b + ADD a refused");

        // Case D: Changelog column swap (a <-> b) -> MUST refuse because `a` still exists.
        let t_cl_swap = format!("b204_cl_swap_{tag}");
        let q_cl_swap = format!("{my_db}.{t_cl_swap}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_cl_swap}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{t_cl_swap}` (id BIGINT PRIMARY KEY, a VARCHAR(32), b VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_cl_swap}` VALUES (1, 'secret', 'public')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (sf4, sp4) = master_position(&pool).await.unwrap();
        let pre_sc4 = fetch_schema(&pool, &my_db, &t_cl_swap).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_cl_swap}` CHANGE COLUMN a tmp_col VARCHAR(32)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_cl_swap}` CHANGE COLUMN b a VARCHAR(32)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{t_cl_swap}` CHANGE COLUMN tmp_col b VARCHAR(32)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{t_cl_swap}` VALUES (2, 'pub2', 'sec2')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (ef4, ep4) = master_position(&pool).await.unwrap();
        assert_eq!(sf4, ef4);
        let su4 = pack_pos(&sf4, sp4);
        let eu4 = pack_pos(&ef4, ep4);
        let mut w4 = MyWire::connect(&wire_url).await.unwrap();
        w4.binlog_dump(910_004, &sf4, sp4, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess4 = MySession {
            no_checksum,
            file: sf4.clone(),
            tracked: [(q_cl_swap.clone(), vec!["id".to_string()])].into_iter().collect(),
            ..Default::default()
        };
        sess4.st.schemas.insert(q_cl_swap.clone(), pre_sc4);
        sess4.live_cols.insert(
            q_cl_swap.clone(),
            LiveColState::Exact(vec!["id".into(), "a".into(), "b".into()]),
        );
        let err_cl_swap = match drain_binlog(&mut w4, &pool, &mut sess4, su4, eu4, 15, 4 << 20, true, None).await {
            Err(e) => e.to_string(),
            Ok(_) => panic!("changelog column swap a<->b must be refused"),
        };
        assert!(
            err_cl_swap.contains("renamed column `a` to `tmp_col` in the binlog")
                || err_cl_swap.contains("renamed column `b` to `a` in the binlog"),
            "unexpected changelog swap error: {err_cl_swap}"
        );
        eprintln!("[b204-drop-gap] PASS Case D: changelog column swap a<->b refused");

        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_plain}`")).execute(&pool).await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_readd}`")).execute(&pool).await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_cl_readd}`")).execute(&pool).await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{t_cl_swap}`")).execute(&pool).await;
    }

    #[tokio::test]
    #[ignore = "requires live MySQL 8.4 + ClickHouse + Postgres (TEST_MY_DSN, TEST_CH_DSN, TEST_PG_DSN)"]
    async fn b204_real_db_case_only_rename_clickhouse_postgres_mysql() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let my_dest_dsn = std::env::var("TEST_MY_DEST_DSN").unwrap_or_else(|_| {
            // Use a separate schema `app_dest` on the same MySQL server.
            let base = my_dsn.rsplit_once('/').map(|(b, _)| b).unwrap_or(&my_dsn);
            format!("{base}/app_dest")
        });

        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .expect("connect mysql");
        sqlx::query("CREATE DATABASE IF NOT EXISTS `app_dest`")
            .execute(&pool)
            .await
            .expect("create app_dest");

        let tag = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 100_000;

        let make_src = |pool: &sqlx::MySqlPool, tbl: &str, col_name: &str| {
            let pool = pool.clone();
            let tbl = tbl.to_string();
            let col_name = col_name.to_string();
            async move {
                sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`"))
                    .execute(&pool)
                    .await
                    .unwrap();
                sqlx::query(&format!(
                    "CREATE TABLE `{tbl}` (id BIGINT PRIMARY KEY, `{col_name}` VARCHAR(64))"
                ))
                .execute(&pool)
                .await
                .unwrap();
                sqlx::query(&format!("INSERT INTO `{tbl}` VALUES (1, 'a@x.com')"))
                    .execute(&pool)
                    .await
                    .unwrap();
            }
        };

        let run_cdc = |src: &str, dst: &str, tbl: &str, changelog: bool| {
            let src = src.to_string();
            let dst = dst.to_string();
            let tbl = tbl.to_string();
            async move {
                let opts = crate::TransferOptions {
                    mode: crate::Mode::LogBased,
                    changelog,
                    dest_table: Some(tbl.clone()),
                    ..crate::TransferOptions::default()
                };
                Box::pin(crate::transfer(&src, &dst, &tbl, &opts)).await
            }
        };

        // 1. ClickHouse CDC: idle RENAME Email->email refused & latched on retry.
        let t_ch_idle = format!("case_ch_idle_{tag}");
        make_src(&pool, &t_ch_idle, "Email").await;
        run_cdc(&my_dsn, &ch_dsn, &t_ch_idle, false).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_ch_idle}` RENAME COLUMN `Email` TO `email`"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let e1 = run_cdc(&my_dsn, &ch_dsn, &t_ch_idle, false)
            .await
            .expect_err("CH CDC idle case-only rename must be refused")
            .to_string();
        assert!(
            e1.contains("renamed column `Email` to `email` in the binlog")
                && e1.contains("changing columns again will not recover"),
            "unexpected CH idle error: {e1}"
        );
        let e1_retry = run_cdc(&my_dsn, &ch_dsn, &t_ch_idle, false)
            .await
            .expect_err("CH CDC latched retry must stay refused")
            .to_string();
        assert!(
            e1_retry.contains("renamed column `Email` to `email` in the binlog"),
            "unexpected CH retry error: {e1_retry}"
        );
        eprintln!("[b204-case] PASS 1a: ClickHouse CDC idle RENAME Email->email refused & latched");

        // 1b. ClickHouse CDC: busy CHANGE Email email refused & latched.
        let t_ch_busy = format!("case_ch_busy_{tag}");
        make_src(&pool, &t_ch_busy, "Email").await;
        run_cdc(&my_dsn, &ch_dsn, &t_ch_busy, false).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{t_ch_busy}` VALUES (2, 'pre@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_ch_busy}` CHANGE COLUMN `Email` `email` VARCHAR(100)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_ch_busy}` VALUES (3, 'post@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        let e1b = run_cdc(&my_dsn, &ch_dsn, &t_ch_busy, false)
            .await
            .expect_err("CH CDC busy CHANGE Email->email must be refused")
            .to_string();
        assert!(
            e1b.contains("renamed column `Email` to `email` in the binlog"),
            "unexpected CH busy error: {e1b}"
        );
        eprintln!("[b204-case] PASS 1b: ClickHouse CDC busy CHANGE Email->email refused");

        // 1c. ClickHouse CDC: exact same-case CHANGE email email succeeds.
        let t_ch_same = format!("case_ch_same_{tag}");
        make_src(&pool, &t_ch_same, "email").await;
        run_cdc(&my_dsn, &ch_dsn, &t_ch_same, false).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_ch_same}` CHANGE COLUMN `email` `email` VARCHAR(120)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_ch_same}` VALUES (2, 'ok@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cdc(&my_dsn, &ch_dsn, &t_ch_same, false)
            .await
            .expect("CH CDC exact same-case CHANGE email email must succeed");
        eprintln!("[b204-case] PASS 1c: ClickHouse CDC CHANGE email email succeeded");

        // 1d. ClickHouse CDC: DROP Email + ADD email refused.
        let t_ch_da = format!("case_ch_da_{tag}");
        make_src(&pool, &t_ch_da, "Email").await;
        run_cdc(&my_dsn, &ch_dsn, &t_ch_da, false).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_ch_da}` DROP COLUMN `Email`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_ch_da}` ADD COLUMN `email` VARCHAR(64)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let e1d = run_cdc(&my_dsn, &ch_dsn, &t_ch_da, false)
            .await
            .expect_err("CH CDC DROP Email + ADD email must be refused")
            .to_string();
        assert!(
            e1d.contains("DROP COLUMN Email") && e1d.contains("followed by re-adding"),
            "unexpected CH DROP+ADD error: {e1d}"
        );
        eprintln!("[b204-case] PASS 1d: ClickHouse CDC DROP Email + ADD email refused");

        // 2. ClickHouse Changelog: busy RENAME Email->email keeps running (not refused by drain_binlog;
        // once destination adds the new column `email` as agent auto_schema_evolution does, rows land).
        let t_ch_cl = format!("case_ch_cl_{tag}");
        make_src(&pool, &t_ch_cl, "Email").await;
        run_cdc(&my_dsn, &ch_dsn, &t_ch_cl, true).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{t_ch_cl}` VALUES (2, 'pre@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_ch_cl}` RENAME COLUMN `Email` TO `email`"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_ch_cl}` VALUES (3, 'post@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        let ch_cl_first = run_cdc(&my_dsn, &ch_dsn, &t_ch_cl, true).await;
        match ch_cl_first {
            Ok(_) => {}
            Err(e) => {
                let msg = e.to_string();
                assert!(
                    msg.contains("column email is not in the destination table")
                        && !msg.contains("renamed column"),
                    "CH changelog must NOT refuse case-only rename, got: {msg}"
                );
                // Simulate agent auto_schema_evolution adding the new column in ClickHouse.
                let ch_conn = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
                ch_conn
                    .exec(&format!("ALTER TABLE `{t_ch_cl}` ADD COLUMN IF NOT EXISTS `email` Nullable(String)"))
                    .await
                    .unwrap();
                run_cdc(&my_dsn, &ch_dsn, &t_ch_cl, true)
                    .await
                    .expect("CH changelog busy case-only rename must keep running after dest ADD COLUMN");
            }
        }
        eprintln!("[b204-case] PASS 2: ClickHouse Changelog busy RENAME Email->email succeeded");

        // 3. Postgres CDC: busy RENAME Email->email refused & latched; exact same-case CHANGE succeeds.
        let t_pg_cdc = format!("case_pg_cdc_{tag}");
        make_src(&pool, &t_pg_cdc, "Email").await;
        run_cdc(&my_dsn, &pg_dsn, &t_pg_cdc, false).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{t_pg_cdc}` VALUES (2, 'pre@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_pg_cdc}` RENAME COLUMN `Email` TO `email`"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_pg_cdc}` VALUES (3, 'post@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        let e3 = run_cdc(&my_dsn, &pg_dsn, &t_pg_cdc, false)
            .await
            .expect_err("PG CDC busy case-only rename must be refused")
            .to_string();
        assert!(
            e3.contains("renamed column `Email` to `email` in the binlog"),
            "unexpected PG CDC error: {e3}"
        );
        let e3_retry = run_cdc(&my_dsn, &pg_dsn, &t_pg_cdc, false)
            .await
            .expect_err("PG CDC retry must stay latched")
            .to_string();
        assert!(
            e3_retry.contains("renamed column `Email` to `email` in the binlog"),
            "unexpected PG CDC retry error: {e3_retry}"
        );
        // Postgres CDC: exact same-case CHANGE email email succeeds.
        let t_pg_same = format!("case_pg_same_{tag}");
        make_src(&pool, &t_pg_same, "email").await;
        run_cdc(&my_dsn, &pg_dsn, &t_pg_same, false).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_pg_same}` CHANGE COLUMN `email` `email` VARCHAR(120)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_pg_same}` VALUES (2, 'ok@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cdc(&my_dsn, &pg_dsn, &t_pg_same, false)
            .await
            .expect("PG CDC exact same-case CHANGE email email must succeed");
        eprintln!("[b204-case] PASS 3: Postgres CDC busy RENAME refused & latched; CHANGE email email succeeded");

        // 4. MySQL destination CDC: busy RENAME Email->email AND CHANGE email->Email BOTH succeed!
        let t_my_cdc = format!("case_my_cdc_{tag}");
        make_src(&pool, &t_my_cdc, "Email").await;
        run_cdc(&my_dsn, &my_dest_dsn, &t_my_cdc, false).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{t_my_cdc}` VALUES (2, 'pre@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_my_cdc}` RENAME COLUMN `Email` TO `email`"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_my_cdc}` VALUES (3, 'post@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cdc(&my_dsn, &my_dest_dsn, &t_my_cdc, false)
            .await
            .expect("MySQL dest CDC busy RENAME Email->email must succeed");
        let dest_rows: Vec<(i64, String)> = sqlx::query_as(&format!(
            "SELECT id, email FROM `app_dest`.`{t_my_cdc}` ORDER BY id"
        ))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            dest_rows,
            vec![
                (1, "a@x.com".to_string()),
                (2, "pre@x.com".to_string()),
                (3, "post@x.com".to_string()),
            ]
        );
        // Also verify MySQL dest CDC CHANGE COLUMN `email` `Email` VARCHAR(100) succeeds.
        sqlx::query(&format!(
            "ALTER TABLE `{t_my_cdc}` CHANGE COLUMN `email` `Email` VARCHAR(100)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_my_cdc}` VALUES (4, 'post2@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cdc(&my_dsn, &my_dest_dsn, &t_my_cdc, false)
            .await
            .expect("MySQL dest CDC CHANGE email->Email must succeed");
        let dest_cnt: (i64,) = sqlx::query_as(&format!(
            "SELECT COUNT(*) FROM `app_dest`.`{t_my_cdc}`"
        ))
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(dest_cnt.0, 4);
        eprintln!("[b204-case] PASS 4: MySQL dest CDC busy RENAME & CHANGE succeeded with all 4 rows");

        // 5. Busy VIRTUAL generated column ADD (both CDC and Changelog) to ClickHouse:
        // must keep running and land the computed VIRTUAL value without failing closed!
        let ch_conn = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
        for (lbl, cl) in [("cdc", false), ("cl", true)] {
            let tv = format!("virt_{lbl}_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{tv}`"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{tv}` (id BIGINT PRIMARY KEY, ver INT)"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{tv}` VALUES (1, 10)"))
                .execute(&pool)
                .await
                .unwrap();
            run_cdc(&my_dsn, &ch_dsn, &tv, cl).await.unwrap();
            // Busy write -> VIRTUAL generated ADD -> post-ALTER write!
            sqlx::query(&format!("INSERT INTO `{tv}` VALUES (2, 20)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "ALTER TABLE `{tv}` ADD COLUMN g VARCHAR(80) GENERATED ALWAYS AS (CONCAT('g:', id, ':', ver)) VIRTUAL"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{tv}` (id, ver) VALUES (3, 30)"))
                .execute(&pool)
                .await
                .unwrap();
            // Simulate agent auto_schema_evolution adding `g` in ClickHouse if missing.
            match run_cdc(&my_dsn, &ch_dsn, &tv, cl).await {
                Ok(_) => {}
                Err(e) => {
                    let msg = e.to_string();
                    assert!(
                        msg.contains("column g is not in the destination table"),
                        "VIRTUAL generated ADD ({lbl}) must NOT be refused by myalter/drain_binlog, got: {msg}"
                    );
                    ch_conn
                        .exec(&format!(
                            "ALTER TABLE `{tv}` ADD COLUMN IF NOT EXISTS `g` Nullable(String)"
                        ))
                        .await
                        .unwrap();
                    run_cdc(&my_dsn, &ch_dsn, &tv, cl)
                        .await
                        .expect("VIRTUAL generated ADD must succeed after dest ADD COLUMN");
                }
            }
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{tv}`"))
                .execute(&pool)
                .await;
            let _ = ch_conn.exec(&format!("DROP TABLE IF EXISTS `{tv}`")).await;
        }
        eprintln!("[b204-case] PASS 5: ClickHouse CDC & Changelog busy VIRTUAL generated column ADD succeeded");

        // Cleanup MySQL source + dest tables.
        for t in [
            &t_ch_idle, &t_ch_busy, &t_ch_same, &t_ch_da, &t_ch_cl, &t_pg_cdc, &t_pg_same, &t_my_cdc,
        ] {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{t}`")).execute(&pool).await;
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `app_dest`.`{t}`"))
                .execute(&pool)
                .await;
        }
        if let Ok(pg_pool) = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&pg_dsn)
            .await
        {
            for t in [&t_pg_cdc, &t_pg_same] {
                let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t}\""))
                    .execute(&pg_pool)
                    .await;
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires live MySQL/MariaDB + ClickHouse (TEST_MY_DSN, TEST_CH_DSN)"]
    async fn b204_real_db_virtual_generated_end_and_middle_mysql_mariadb() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .expect("connect mysql/mariadb");
        let (ver,): (String,) = sqlx::query_as("SELECT VERSION()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let ch_conn = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
        let tag = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 100_000;

        let run_cdc = |src: &str, dst: &str, tbl: &str, changelog: bool| {
            let src = src.to_string();
            let dst = dst.to_string();
            let tbl = tbl.to_string();
            async move {
                let opts = crate::TransferOptions {
                    mode: crate::Mode::LogBased,
                    changelog,
                    dest_table: Some(tbl.clone()),
                    ..crate::TransferOptions::default()
                };
                Box::pin(crate::transfer(&src, &dst, &tbl, &opts)).await
            }
        };

        for (lbl, cl) in [("cdc", false), ("cl", true)] {
            // Case A: VIRTUAL at END, busy table (pre-ALTER write + ALTER + post-ALTER write).
            let t_end = format!("virt_end_{lbl}_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{t_end}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{t_end}` (id BIGINT PRIMARY KEY, ver INT)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!("INSERT INTO `{t_end}` VALUES (1, 10)"))
                .execute(&pool)
                .await
                .unwrap();
            run_cdc(&my_dsn, &ch_dsn, &t_end, cl).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{t_end}` VALUES (2, 20)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "ALTER TABLE `{t_end}` ADD COLUMN g VARCHAR(80) GENERATED ALWAYS AS (CONCAT('g:', id, ':', ver)) VIRTUAL"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{t_end}` (id, ver) VALUES (3, 30)"))
                .execute(&pool)
                .await
                .unwrap();
            ch_conn
                .exec(&format!("ALTER TABLE `{t_end}` ADD COLUMN IF NOT EXISTS `g` Nullable(String)"))
                .await
                .unwrap();
            let res_end = run_cdc(&my_dsn, &ch_dsn, &t_end, cl).await;
            eprintln!("[b204-virt] server={ver} mode={lbl} pos=END result={res_end:?}");
            res_end.expect("busy VIRTUAL at END must succeed");
            let q_rows = format!("SELECT id, ver, coalesce(g, 'NULL') FROM `{t_end}` ORDER BY id FORMAT TabSeparatedRaw");
            let rows_txt = ch_conn.query_stream(&q_rows).await.unwrap().text().await.unwrap();
            eprintln!("[b204-virt] server={ver} mode={lbl} pos=END rows:\n{}", rows_txt.trim());
            assert!(
                rows_txt.contains("3\t30\tg:3:30"),
                "server={ver} mode={lbl} pos=END missing expected VIRTUAL value g:3:30 in:\n{rows_txt}"
            );

            // Case B: VIRTUAL in MIDDLE (`AFTER id`), busy table (pre-ALTER write + ALTER + post-ALTER write).
            let t_mid = format!("virt_mid_{lbl}_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{t_mid}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{t_mid}` (id BIGINT PRIMARY KEY, ver INT)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!("INSERT INTO `{t_mid}` VALUES (1, 10)"))
                .execute(&pool)
                .await
                .unwrap();
            run_cdc(&my_dsn, &ch_dsn, &t_mid, cl).await.unwrap();
            sqlx::query(&format!("INSERT INTO `{t_mid}` VALUES (2, 20)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "ALTER TABLE `{t_mid}` ADD COLUMN g VARCHAR(80) GENERATED ALWAYS AS (CONCAT('g:', id, ':', ver)) VIRTUAL AFTER id"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{t_mid}` (id, ver) VALUES (3, 30)"))
                .execute(&pool)
                .await
                .unwrap();
            ch_conn
                .exec(&format!("ALTER TABLE `{t_mid}` ADD COLUMN IF NOT EXISTS `g` Nullable(String)"))
                .await
                .unwrap();
            let res_mid = run_cdc(&my_dsn, &ch_dsn, &t_mid, cl).await;
            eprintln!("[b204-virt] server={ver} mode={lbl} pos=MIDDLE_BUSY result={res_mid:?}");
            // With binlog_row_metadata=MINIMAL, inserting a column in the middle while pre-ALTER
            // rows exist in the same window MUST fail closed (just like any ordinary ADD AFTER).
            assert!(
                res_mid.is_err(),
                "server={ver} mode={lbl} pos=MIDDLE_BUSY must refuse positional shift under MINIMAL metadata"
            );

            // Case C: VIRTUAL in MIDDLE (`AFTER id`), idle table (no pre-ALTER write, only post-ALTER write).
            let t_mid_idle = format!("virt_mid_idle_{lbl}_{tag}");
            sqlx::query(&format!("DROP TABLE IF EXISTS `{t_mid_idle}`")).execute(&pool).await.unwrap();
            sqlx::query(&format!("CREATE TABLE `{t_mid_idle}` (id BIGINT PRIMARY KEY, ver INT)"))
                .execute(&pool)
                .await
                .unwrap();
            sqlx::query(&format!("INSERT INTO `{t_mid_idle}` VALUES (1, 10)"))
                .execute(&pool)
                .await
                .unwrap();
            run_cdc(&my_dsn, &ch_dsn, &t_mid_idle, cl).await.unwrap();
            sqlx::query(&format!(
                "ALTER TABLE `{t_mid_idle}` ADD COLUMN g VARCHAR(80) GENERATED ALWAYS AS (CONCAT('g:', id, ':', ver)) VIRTUAL AFTER id"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{t_mid_idle}` (id, ver) VALUES (2, 20)"))
                .execute(&pool)
                .await
                .unwrap();
            ch_conn
                .exec(&format!("ALTER TABLE `{t_mid_idle}` ADD COLUMN IF NOT EXISTS `g` Nullable(String)"))
                .await
                .unwrap();
            let res_mid_idle = run_cdc(&my_dsn, &ch_dsn, &t_mid_idle, cl).await;
            eprintln!("[b204-virt] server={ver} mode={lbl} pos=MIDDLE_IDLE result={res_mid_idle:?}");
            res_mid_idle.expect("idle VIRTUAL AFTER id must succeed");
            let q_idle = format!("SELECT id, ver, coalesce(g, 'NULL') FROM `{t_mid_idle}` ORDER BY id FORMAT TabSeparatedRaw");
            let idle_txt = ch_conn.query_stream(&q_idle).await.unwrap().text().await.unwrap();
            eprintln!("[b204-virt] server={ver} mode={lbl} pos=MIDDLE_IDLE rows:\n{}", idle_txt.trim());
            assert!(
                idle_txt.contains("2\t20\tg:2:20"),
                "server={ver} mode={lbl} pos=MIDDLE_IDLE missing g:2:20 in:\n{idle_txt}"
            );

            for t in [&t_end, &t_mid, &t_mid_idle] {
                let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{t}`")).execute(&pool).await;
                let _ = ch_conn.exec(&format!("DROP TABLE IF EXISTS `{t}`")).await;
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires live MySQL/MariaDB + ClickHouse (TEST_MY_DSN, TEST_CH_DSN)"]
    async fn b245_real_db_changelog_drop_readd_mysql_and_mariadb() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .expect("connect mysql/mariadb");
        let (ver,): (String,) = sqlx::query_as("SELECT VERSION()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let ch_conn = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
        let tag = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 100_000;

        let run_cl = |src: &str, dst: &str, tbl: &str| {
            let src = src.to_string();
            let dst = dst.to_string();
            let tbl = tbl.to_string();
            async move {
                let opts = crate::TransferOptions {
                    mode: crate::Mode::LogBased,
                    changelog: true,
                    dest_table: Some(tbl.clone()),
                    ..crate::TransferOptions::default()
                };
                Box::pin(crate::transfer(&src, &dst, &tbl, &opts)).await
            }
        };

        let ch_count = |ch: &crate::sink::clickhouse::ChConn, tbl: &str| {
            let ch_q = format!("SELECT count() FROM `{tbl}` FORMAT TabSeparatedRaw");
            let ch = ch.clone();
            async move {
                ch.query_stream(&ch_q)
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap()
                    .trim()
                    .parse::<u64>()
                    .unwrap()
            }
        };

        // 1. DROP x then ADD x while BUSY -> refused & latched, 0 new rows written.
        let t_busy = format!("b245_busy_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_busy}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_busy}` (id BIGINT PRIMARY KEY, akhir VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_busy}` VALUES (1, 'old1')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_busy).await.unwrap();
        assert_eq!(ch_count(&ch_conn, &t_busy).await, 1);
        sqlx::query(&format!("INSERT INTO `{t_busy}` VALUES (2, 'pre2')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_busy}` DROP COLUMN akhir"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_busy}` ADD COLUMN akhir VARCHAR(80)"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_busy}` VALUES (3, 'new3')"))
            .execute(&pool)
            .await
            .unwrap();
        let e1 = run_cl(&my_dsn, &ch_dsn, &t_busy)
            .await
            .expect_err("changelog DROP+ADD busy must be refused")
            .to_string();
        assert!(
            e1.contains("include DROP COLUMN akhir followed by re-adding that column")
                && e1.contains("Resync all")
                && e1.contains("permanently deletes")
                && !e1.contains("Resync for this table"),
            "unexpected B245 busy error: {e1}"
        );
        assert_eq!(ch_count(&ch_conn, &t_busy).await, 1, "0 new rows may be written on refusal");
        let e1_retry = run_cl(&my_dsn, &ch_dsn, &t_busy)
            .await
            .expect_err("changelog DROP+ADD retry must stay latched")
            .to_string();
        assert!(e1_retry.contains("previously refused"), "unexpected retry error: {e1_retry}");
        eprintln!("[b245] server={ver} PASS 1: changelog DROP+ADD busy refused & latched, 0 new rows");

        // 2. DROP x then ADD x while IDLE -> refused & latched, 0 new rows written.
        let t_idle = format!("b245_idle_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_idle}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_idle}` (id BIGINT PRIMARY KEY, akhir VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_idle}` VALUES (1, 'old1')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_idle).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_idle}` DROP COLUMN akhir"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_idle}` ADD COLUMN akhir VARCHAR(80)"))
            .execute(&pool)
            .await
            .unwrap();
        let e2 = run_cl(&my_dsn, &ch_dsn, &t_idle)
            .await
            .expect_err("changelog DROP+ADD idle must be refused")
            .to_string();
        assert!(
            e2.contains("include DROP COLUMN akhir followed by re-adding that column")
                && e2.contains("Resync all")
                && !e2.contains("Resync for this table"),
            "unexpected B245 idle error: {e2}"
        );
        assert_eq!(ch_count(&ch_conn, &t_idle).await, 1);
        run_cl(&my_dsn, &ch_dsn, &t_idle)
            .await
            .expect_err("changelog DROP+ADD idle retry must stay latched");
        eprintln!("[b245] server={ver} PASS 2: changelog DROP+ADD idle refused & latched");

        // 3. Single ALTER: DROP x, ADD x -> refused & latched!
        let t_one = format!("b245_one_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_one}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_one}` (id BIGINT PRIMARY KEY, akhir VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_one}` VALUES (1, 'old1')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_one).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{t_one}` DROP COLUMN akhir, ADD COLUMN akhir VARCHAR(80)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_one}` VALUES (2, 'new2')"))
            .execute(&pool)
            .await
            .unwrap();
        let e3 = run_cl(&my_dsn, &ch_dsn, &t_one)
            .await
            .expect_err("changelog single-ALTER DROP+ADD must be refused")
            .to_string();
        assert!(
            e3.contains("include DROP COLUMN akhir followed by re-adding that column")
                && e3.contains("Resync all"),
            "unexpected single-ALTER error: {e3}"
        );
        assert_eq!(ch_count(&ch_conn, &t_one).await, 1);
        eprintln!("[b245] server={ver} PASS 3: changelog single-ALTER DROP+ADD refused");

        // 4. Plain DROP x while IDLE -> succeeds; while BUSY -> refused (same as a770a5d).
        let t_drop_idle = format!("b245_drop_idle_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_drop_idle}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_drop_idle}` (id BIGINT PRIMARY KEY, akhir VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_drop_idle}` VALUES (1, 'old1')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_drop_idle).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_drop_idle}` DROP COLUMN akhir"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_drop_idle}` VALUES (2)"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_drop_idle)
            .await
            .expect("plain DROP while idle in changelog must succeed");
        assert_eq!(ch_count(&ch_conn, &t_drop_idle).await, 2);

        let t_drop_busy = format!("b245_drop_busy_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_drop_busy}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_drop_busy}` (id BIGINT PRIMARY KEY, akhir VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_drop_busy}` VALUES (1, 'old1')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_drop_busy).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{t_drop_busy}` VALUES (2, 'pre2')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_drop_busy}` DROP COLUMN akhir"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_drop_busy}` VALUES (3)"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_drop_busy)
            .await
            .expect_err("plain DROP while busy in changelog stays refused like a770a5d");
        eprintln!("[b245] server={ver} PASS 4: plain DROP idle ok, plain DROP busy refused");

        // 5. DROP EMAIL then ADD email -> refused in changelog!
        let t_ci = format!("b245_ci_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_ci}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_ci}` (id BIGINT PRIMARY KEY, `EMAIL` VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_ci}` VALUES (1, 'a@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_ci).await.unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_ci}` DROP COLUMN `EMAIL`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_ci}` ADD COLUMN `email` VARCHAR(80)"))
            .execute(&pool)
            .await
            .unwrap();
        let e5 = run_cl(&my_dsn, &ch_dsn, &t_ci)
            .await
            .expect_err("changelog DROP EMAIL + ADD email must be refused")
            .to_string();
        assert!(
            e5.contains("include DROP COLUMN EMAIL followed by re-adding that column")
                && e5.contains("Resync all"),
            "unexpected B245 case-insensitive DROP+ADD error: {e5}"
        );
        eprintln!("[b245] server={ver} PASS 5: changelog DROP EMAIL + ADD email refused");

        // 6. Case-only rename (`Email` -> `email`) in changelog -> keeps running!
        let t_case = format!("b245_case_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_case}`")).execute(&pool).await.unwrap();
        sqlx::query(&format!("CREATE TABLE `{t_case}` (id BIGINT PRIMARY KEY, `Email` VARCHAR(80))"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_case}` VALUES (1, 'a@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_case).await.unwrap();
        sqlx::query(&format!("INSERT INTO `{t_case}` VALUES (2, 'b@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("ALTER TABLE `{t_case}` RENAME COLUMN `Email` TO `email`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("INSERT INTO `{t_case}` VALUES (3, 'c@x.com')"))
            .execute(&pool)
            .await
            .unwrap();
        ch_conn
            .exec(&format!(
                "ALTER TABLE `{t_case}` ADD COLUMN IF NOT EXISTS `email` Nullable(String)"
            ))
            .await
            .unwrap();
        run_cl(&my_dsn, &ch_dsn, &t_case)
            .await
            .expect("case-only rename in changelog must keep running");
        assert_eq!(ch_count(&ch_conn, &t_case).await, 3);
        eprintln!("[b245] server={ver} PASS 6: changelog case-only rename Email->email succeeded");

        for t in [&t_busy, &t_idle, &t_one, &t_drop_idle, &t_drop_busy, &t_ci, &t_case] {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{t}`")).execute(&pool).await;
            let _ = ch_conn.exec(&format!("DROP TABLE IF EXISTS `{t}`")).await;
        }
    }

    #[test]
    fn b245_unit_drop_only_drop_readd_and_drop_if_exists_both_modes() {
        use crate::logbased::myalter::ColOp;
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let before = s(&["id", "akhir"]);

        for changelog in [false, true] {
            // 1. Plain DROP (column no longer in live catalog) -> OK in both CDC and changelog.
            let drop_op = [ColOp::Drop {
                name: "akhir".into(),
                if_exists: false,
            }];
            assert!(
                check_mysql_dropped_readd("app.t", &drop_op, Some(&before), &s(&["id"]), changelog)
                    .is_ok()
            );

            // 2. DROP followed by ADD (column back in live catalog, exact or different case) -> REFUSED!
            for cat in [s(&["id", "akhir"]), s(&["id", "AKHIR"])] {
                let err = check_mysql_dropped_readd(
                    "app.t",
                    &drop_op,
                    Some(&before),
                    &cat,
                    changelog,
                )
                .expect_err("DROP+ADD must be refused in both modes");
                assert!(
                    err.starts_with(
                        "log_based: app.t has 2 columns in the source catalog but the binlog events in this window include DROP COLUMN akhir followed by re-adding that column"
                    ),
                    "unexpected prefix (changelog={changelog}): {err}"
                );
                assert!(err.contains(" Recovery:"), "missing Recovery: in {err}");
                if changelog {
                    assert!(err.contains("Resync all") && !err.contains("Resync for this table"));
                } else {
                    assert!(err.contains("Resync for this table"));
                }
            }

            // 3. MariaDB `DROP COLUMN IF EXISTS ghost` where `ghost` was NOT in `exact_before`
            // (even if `ghost` was added later in the same window!) -> skipped as no-op!
            let drop_if_absent = [ColOp::Drop {
                name: "ghost".into(),
                if_exists: true,
            }];
            assert!(
                check_mysql_dropped_readd(
                    "app.t",
                    &drop_if_absent,
                    Some(&before),
                    &s(&["id", "akhir", "ghost"]),
                    changelog,
                )
                .is_ok()
            );

            // 4. MariaDB `DROP COLUMN IF EXISTS akhir` where `akhir` WAS in `exact_before` and
            // is back in live catalog -> REFUSED!
            let drop_if_present = [ColOp::Drop {
                name: "akhir".into(),
                if_exists: true,
            }];
            assert!(
                check_mysql_dropped_readd(
                    "app.t",
                    &drop_if_present,
                    Some(&before),
                    &s(&["id", "akhir"]),
                    changelog,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn b243_unit_mysql_live_ram_budget_and_rss_valve() {
        const MB: u64 = 1 << 20;
        const MBU: usize = 1 << 20;

        // Uncaged host: preserves 256 MiB window ceiling and never trips RSS valve.
        assert_eq!(mysql_live_ram_cap(None, 35 * MB), None);
        assert_eq!(mysql_window_ram_limit(None, 0, None), 256 * MBU);
        assert!(!mysql_anon_rss_over_limit(None, Some(500 * MB)));

        // 256 MiB container:
        // total cap = 128 - 35 = 93 MiB; per-window limit = min(93 * 3/4, 68) = 68 MiB
        // (lets ~50 MiB wide backlogs and 200k × 200B small-tx backlogs finish in 1 window
        // like 0.75.14 while keeping 234 MiB catch-up safely under 256 MiB because
        // inflight_reserve = cap/2 serializes large windows and 60% RSS valve guards spikes).
        let c256 = Some(256 * MB);
        let cap256 = mysql_live_ram_cap(c256, 35 * MB).unwrap();
        assert_eq!(cap256, 93 * MBU);
        let lim_w1 = mysql_window_ram_limit(Some(cap256), 0, c256);
        assert_eq!(lim_w1, 68 * MBU, "256 MB window 1 must cap at 68 MiB");
        let lim_w2 = mysql_window_ram_limit(Some(cap256), 68 * MBU, c256);
        assert!(lim_w2 <= 68 * MBU && lim_w2 >= 4 * MBU);
        assert_eq!(mysql_inflight_reserve(cap256, c256), cap256 / 2);
        assert!(!mysql_anon_rss_over_limit(c256, Some(150 * MB)));
        assert!(mysql_anon_rss_over_limit(c256, Some(154 * MB)));

        // 512 MiB container: total cap = 256 - 40 = 216 MiB, window capped at 96 MiB.
        let c512 = Some(512 * MB);
        let cap512 = mysql_live_ram_cap(c512, 40 * MB).unwrap();
        assert_eq!(cap512, 216 * MBU);
        let lim512 = mysql_window_ram_limit(Some(cap512), 0, c512);
        assert_eq!(lim512, 96 * MBU);

        // 1 GiB container: total cap = 512 - 35 = 477 MiB; window 1 = 477 * 3/4 ≈ 357 MiB
        // (drains a 234 MiB backlog in 1 window at full speed, matching 0.75.14 throughput).
        let c1g = Some(1024 * MB);
        let cap1g = mysql_live_ram_cap(c1g, 35 * MB).unwrap();
        assert_eq!(cap1g, 477 * MBU);
        let lim1g = mysql_window_ram_limit(Some(cap1g), 0, c1g);
        assert!(lim1g > 350 * MBU, "1 GB window 1 must stay large: {lim1g}");
        assert_eq!(mysql_inflight_reserve(cap1g, c1g), 48 * MBU);
        assert!(!mysql_anon_rss_over_limit(c1g, Some(300 * MB)));
        assert!(mysql_anon_rss_over_limit(c1g, Some(620 * MB)));

        // 4 GiB container: stays large and uncapped by small-cage logic.
        let c4g = Some(4096 * MB);
        let cap4g = mysql_live_ram_cap(c4g, 40 * MB).unwrap();
        assert_eq!(cap4g, (2048 - 40) * MBU);
        assert_eq!(mysql_inflight_reserve(cap4g, c4g), 48 * MBU);

        // RSS check throttle: NOT every commit even past 50% full; only every 256 commits
        // or after +1 MiB of growth since last check.
        assert!(!mysql_should_check_rss(1, 40 * MBU, 40 * MBU));
        assert!(!mysql_should_check_rss(255, 40 * MBU + 500_000, 40 * MBU));
        assert!(mysql_should_check_rss(256, 40 * MBU + 500_000, 40 * MBU));
        assert!(mysql_should_check_rss(1, 41 * MBU, 40 * MBU));
    }

    #[tokio::test]
    #[ignore = "requires live MySQL 8.4 + ClickHouse 24.8 (TEST_MY_DSN, TEST_CH_DSN)"]
    async fn b243_real_db_backlog_catchup() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let tbl = std::env::var("B243_TABLE").unwrap_or_else(|_| "b243_besar".to_string());
        let dest_tbl = std::env::var("B243_DEST_TABLE").unwrap_or_else(|_| tbl.clone());
        let changelog = std::env::var("B243_MODE").ok().as_deref() == Some("changelog");
        let phase = std::env::var("B243_PHASE").unwrap_or_else(|_| "all".to_string());
        let shape = std::env::var("B243_SHAPE").unwrap_or_else(|_| "batch100".to_string());
        let batches: usize = std::env::var("B243_BATCHES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1200);

        let opts = crate::TransferOptions {
            mode: crate::Mode::LogBased,
            changelog,
            dest_table: Some(dest_tbl.clone()),
            ..crate::TransferOptions::default()
        };

        if shape == "two_pipes" {
            let tbl2 = format!("{tbl}_b");
            let dest2 = format!("{dest_tbl}_b");
            let tbl3 = format!("{tbl}_after");
            let dest3 = format!("{dest_tbl}_after");
            let opts2 = crate::TransferOptions {
                mode: crate::Mode::LogBased,
                changelog,
                dest_table: Some(dest2.clone()),
                ..crate::TransferOptions::default()
            };
            let opts3 = crate::TransferOptions {
                mode: crate::Mode::LogBased,
                changelog,
                dest_table: Some(dest3.clone()),
                ..crate::TransferOptions::default()
            };
            let b1: usize = 450; // ~90 MiB
            let b2: usize = 900; // ~180 MiB
            let b3: usize = 225; // ~45 MiB (after pressure drops: must return to window=1)
            if phase == "prep" || phase == "all" {
                let pool = sqlx::mysql::MySqlPoolOptions::new()
                    .max_connections(4)
                    .connect(&my_dsn)
                    .await
                    .unwrap();
                let ch = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
                for (t, d, o) in [
                    (&tbl, &dest_tbl, &opts),
                    (&tbl2, &dest2, &opts2),
                    (&tbl3, &dest3, &opts3),
                ] {
                    let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{d}`")).await;
                    let _ = ch
                        .exec(&format!(
                            "ALTER TABLE `_apitap_state` DELETE WHERE dest_table = '{d}' SETTINGS mutations_sync = 1"
                        ))
                        .await;
                    sqlx::query(&format!("DROP TABLE IF EXISTS `{t}`"))
                        .execute(&pool)
                        .await
                        .unwrap();
                    sqlx::query(&format!(
                        "CREATE TABLE `{t}` (id INT PRIMARY KEY AUTO_INCREMENT, isi VARCHAR(2100))"
                    ))
                    .execute(&pool)
                    .await
                    .unwrap();
                    sqlx::query(&format!("INSERT INTO `{t}` (isi) VALUES ('awal')"))
                        .execute(&pool)
                        .await
                        .unwrap();
                    Box::pin(crate::transfer(&my_dsn, &ch_dsn, t, o))
                        .await
                        .expect("two_pipes bootstrap failed");
                }
                let row_vals = vec!["(REPEAT('x', 2000))"; 100].join(",");
                for (t, b) in [(&tbl, b1), (&tbl2, b2), (&tbl3, b3)] {
                    let sql = format!("INSERT INTO `{t}` (isi) VALUES {row_vals}");
                    for _ in 0..b {
                        sqlx::query(&sql).execute(&pool).await.unwrap();
                    }
                }
                eprintln!(
                    "[b243] PREP two_pipes done: {tbl}={} rows, {tbl2}={} rows, {tbl3}={} rows",
                    b1 * 100 + 1,
                    b2 * 100 + 1,
                    b3 * 100 + 1
                );
                if phase == "prep" {
                    return;
                }
            }
            let t0 = std::time::Instant::now();
            let (r1, r2) = tokio::join!(
                Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts)),
                Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl2, &opts2)),
            );
            let r1 = r1.expect("two_pipes pipeline 1 failed");
            let r2 = r2.expect("two_pipes pipeline 2 failed");
            let elapsed_concurrent = t0.elapsed().as_secs_f64();
            // After concurrent pressure drops, run p3 (~45 MiB) in the same process
            // to verify window sizing returns to normal (window=1).
            let t1 = std::time::Instant::now();
            let r3 = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl3, &opts3))
                .await
                .expect("two_pipes post-pressure pipeline 3 failed");
            let elapsed_after = t1.elapsed().as_secs_f64();
            let ch = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
            for (d, b) in [(&dest_tbl, b1), (&dest2, b2), (&dest3, b3)] {
                let raw = ch
                    .query_stream(&format!(
                        "SELECT count(), sum(length(isi)) FROM `{d}` FORMAT TabSeparatedRaw"
                    ))
                    .await
                    .unwrap()
                    .text()
                    .await
                    .unwrap();
                let mut parts = raw.trim().split('\t');
                let got: u64 = parts.next().unwrap().parse().unwrap();
                let sum_len: u64 = parts.next().unwrap().parse().unwrap();
                assert_eq!(got, (b as u64) * 100 + 1, "two_pipes count mismatch on {d}");
                assert_eq!(sum_len, (b as u64) * 100 * 2000 + 4, "two_pipes len mismatch on {d}");
            }
            eprintln!(
                "[b243] TWO_PIPES PASS p1_moved={} p2_moved={} concurrent_s={elapsed_concurrent:.2} p3_moved={} after_s={elapsed_after:.2} mem_limit={:?}",
                r1.rows,
                r2.rows,
                r3.rows,
                crate::pipeline::mem_limit_bytes()
            );
            return;
        }

        if phase == "prep" || phase == "all" {
            let pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(16)
                .connect(&my_dsn)
                .await
                .unwrap();
            let ch = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
            let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{dest_tbl}`")).await;
            let _ = ch
                .exec(&format!("DROP VIEW IF EXISTS `{dest_tbl}__current`"))
                .await;
            let _ = ch
                .exec(&format!(
                    "ALTER TABLE `_apitap_state` DELETE WHERE dest_table = '{dest_tbl}' SETTINGS mutations_sync = 1"
                ))
                .await;
            sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`"))
                .execute(&pool)
                .await
                .unwrap();
            let col_ty = if shape == "small_1row" {
                "VARCHAR(256)"
            } else {
                "VARCHAR(2100)"
            };
            sqlx::query(&format!(
                "CREATE TABLE `{tbl}` (id INT PRIMARY KEY AUTO_INCREMENT, isi {col_ty})"
            ))
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(&format!("INSERT INTO `{tbl}` (isi) VALUES ('awal')"))
                .execute(&pool)
                .await
                .unwrap();

            // Bootstrap initial 1-row state
            Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts))
                .await
                .expect("b243 bootstrap failed");

            if shape == "small_1row" {
                // `batches` single-row autocommit transactions (~200B each, e.g. 200,000 txs)
                let workers = 16usize;
                let per = batches / workers;
                let rem = batches % workers;
                let ins_sql = format!("INSERT INTO `{tbl}` (isi) VALUES (REPEAT('a', 180))");
                let mut futs = Vec::with_capacity(workers);
                for w in 0..workers {
                    let n = per + usize::from(w < rem);
                    let pool = pool.clone();
                    let sql = ins_sql.clone();
                    futs.push(tokio::spawn(async move {
                        let mut conn = pool.acquire().await.unwrap();
                        for _ in 0..n {
                            sqlx::query(&sql).execute(&mut *conn).await.unwrap();
                        }
                    }));
                }
                for f in futs {
                    f.await.unwrap();
                }
            } else if shape == "giant_tx" {
                // ONE single giant transaction (~234 MiB at 1200 batches * 100 rows * 2000B)
                let _ = sqlx::query("SET GLOBAL max_binlog_cache_size = 1073741824")
                    .execute(&pool)
                    .await;
                let row_vals = vec!["(REPEAT('x', 2000))"; 100].join(",");
                let ins_sql = format!("INSERT INTO `{tbl}` (isi) VALUES {row_vals}");
                let mut tx = pool.begin().await.unwrap();
                for _ in 0..batches {
                    sqlx::query(&ins_sql).execute(&mut *tx).await.unwrap();
                }
                tx.commit().await.unwrap();
            } else {
                let row_vals = vec!["(REPEAT('x', 2000))"; 100].join(",");
                let ins_sql = format!("INSERT INTO `{tbl}` (isi) VALUES {row_vals}");
                for _ in 0..batches {
                    sqlx::query(&ins_sql).execute(&pool).await.unwrap();
                }
            }
            let (cnt,): (i64,) = sqlx::query_as(&format!("SELECT COUNT(*) FROM `{tbl}`"))
                .fetch_one(&pool)
                .await
                .unwrap();
            eprintln!("[b243] PREP done shape={shape} table={tbl} dest={dest_tbl} changelog={changelog} rows={cnt}");
            if phase == "prep" {
                return;
            }
        }

        let t0 = std::time::Instant::now();
        let rep = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts))
            .await
            .expect("b243 catchup failed");
        let elapsed = t0.elapsed().as_secs_f64();

        let ch = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
        let q = format!("SELECT count(), sum(length(isi)) FROM `{dest_tbl}` FORMAT TabSeparatedRaw");
        let raw_line = ch
            .query_stream(&q)
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let mut parts = raw_line.trim().split('\t');
        let got: u64 = parts.next().unwrap().parse().unwrap();
        let sum_len: u64 = parts.next().unwrap().parse().unwrap();
        let (expected, expected_len) = if shape == "small_1row" {
            ((batches as u64) + 1, (batches as u64) * 180 + 4)
        } else {
            ((batches as u64) * 100 + 1, (batches as u64) * 100 * 2000 + 4)
        };
        assert_eq!(got, expected, "row count mismatch after catchup");
        assert_eq!(sum_len, expected_len, "content length mismatch after catchup");
        eprintln!(
            "[b243] CATCHUP PASS shape={shape} table={tbl} dest={dest_tbl} changelog={changelog} rows={got} bytes_len={sum_len} moved={} elapsed_s={elapsed:.2} mem_limit={:?}",
            rep.rows,
            crate::pipeline::mem_limit_bytes()
        );
    }

    #[test]
    fn b237_unit_modify_column_case_change_detection() {
        use crate::logbased::myalter::ColOp;
        let prior = vec!["id".to_string(), "email".to_string()];

        // MODIFY COLUMN EMAIL on `email`: refused on case-sensitive CDC (CH/PG), allowed on
        // case-insensitive CDC (MySQL/BQ) and changelog.
        let mod_upper = [ColOp::Modify {
            name: "EMAIL".into(),
            pos: None,
            if_exists: false,
            charset_change: false,
        }];
        assert_eq!(
            collect_mysql_renamed_pairs(&mod_upper, Some(&prior), None, true),
            vec![("email", "EMAIL")]
        );
        assert!(collect_mysql_renamed_pairs(&mod_upper, Some(&prior), None, false).is_empty());

        // Same-case MODIFY COLUMN email varchar(200): allowed everywhere.
        let mod_same = [ColOp::Modify {
            name: "email".into(),
            pos: None,
            if_exists: false,
            charset_change: false,
        }];
        assert!(collect_mysql_renamed_pairs(&mod_same, Some(&prior), None, true).is_empty());
        assert!(collect_mysql_renamed_pairs(&mod_same, Some(&prior), None, false).is_empty());

        // MariaDB MODIFY COLUMN IF EXISTS on absent column: no-op when `exact_before` proves absence.
        let mod_absent = [ColOp::Modify {
            name: "GHOST".into(),
            pos: None,
            if_exists: true,
            charset_change: false,
        }];
        assert!(collect_mysql_renamed_pairs(&mod_absent, Some(&prior), None, true).is_empty());

        // B237 follow-up 1: when `dest_fallback` holds BOTH `email` and `EMAIL` (left over
        // from an older version), exact match `EMAIL` wins so `MODIFY COLUMN EMAIL VARCHAR(300)`
        // and `CHANGE COLUMN EMAIL EMAIL VARCHAR(300)` are NOT falsely refused as renames.
        let dest_both = vec!["id".to_string(), "email".to_string(), "EMAIL".to_string()];
        assert!(
            collect_mysql_renamed_pairs(&mod_upper, None, Some(&dest_both), true).is_empty(),
            "exact match EMAIL in dest_fallback must not be falsely flagged as rename from email"
        );
        let chg_same_upper = [ColOp::Change {
            old_name: "EMAIL".into(),
            new_name: "EMAIL".into(),
            pos: None,
            if_exists: false,
            charset_change: false,
        }];
        assert!(
            collect_mysql_renamed_pairs(&chg_same_upper, None, Some(&dest_both), true).is_empty(),
            "exact match EMAIL on CHANGE EMAIL EMAIL must not be falsely flagged"
        );
        // Meanwhile a genuinely new casing (`Email`) still catches against `dest_fallback`.
        let mod_mixed = [ColOp::Modify {
            name: "Email".into(),
            pos: None,
            if_exists: false,
            charset_change: false,
        }];
        assert_eq!(
            collect_mysql_renamed_pairs(&mod_mixed, None, Some(&dest_both), true),
            vec![("email", "Email")]
        );

        // B237 follow-up 2: `IF EXISTS` no-op suppression ONLY uses `exact_before`, NEVER
        // `dest_fallback` (a column absent from destination may still exist at the source,
        // e.g. newly added before this ALTER).
        let ren_if_exists = [ColOp::Rename {
            old_name: "a".into(),
            new_name: "b".into(),
            if_exists: true,
        }];
        // With `exact_before` lacking `a`: proven no-op.
        assert!(collect_mysql_renamed_pairs(&ren_if_exists, Some(&prior), None, true).is_empty());
        // With `exact_before = None` and only `dest_fallback` lacking `a`: MUST NOT skip!
        assert_eq!(
            collect_mysql_renamed_pairs(&ren_if_exists, None, Some(&prior), true),
            vec![("a", "b")]
        );
        assert_eq!(
            collect_mysql_renamed_pairs(&ren_if_exists, None, Some(&prior), false),
            vec![("a", "b")]
        );
        // Same for `CHANGE COLUMN IF EXISTS a b`.
        let chg_if_exists = [ColOp::Change {
            old_name: "a".into(),
            new_name: "b".into(),
            pos: None,
            if_exists: true,
            charset_change: false,
        }];
        assert!(collect_mysql_renamed_pairs(&chg_if_exists, Some(&prior), None, true).is_empty());
        assert_eq!(
            collect_mysql_renamed_pairs(&chg_if_exists, None, Some(&prior), true),
            vec![("a", "b")]
        );
    }

    #[tokio::test]
    #[ignore = "requires live MySQL 8.4 + ClickHouse 24.8 + Postgres 16 (TEST_MY_DSN, TEST_CH_DSN, TEST_PG_DSN)"]
    async fn b237_real_db_modify_column_case_change() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let pg_dsn = std::env::var("TEST_PG_DSN").expect("TEST_PG_DSN required");
        let my_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .unwrap();
        let pg_pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&pg_dsn)
            .await
            .unwrap();
        let ch = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
        let tag = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 100_000;

        let t_ch = format!("b237_ch_{tag}");
        let t_pg = format!("b237_pg_{tag}");
        let t_my = format!("b237_my_{tag}");
        let t_my_dst = format!("b237_my_dst_{tag}");
        let t_cl = format!("b237_cl_{tag}");

        for t in [&t_ch, &t_pg, &t_my, &t_cl] {
            sqlx::query(&format!("DROP TABLE IF EXISTS `{t}`"))
                .execute(&my_pool)
                .await
                .unwrap();
            sqlx::query(&format!(
                "CREATE TABLE `{t}` (id INT PRIMARY KEY, email VARCHAR(40))"
            ))
            .execute(&my_pool)
            .await
            .unwrap();
            sqlx::query(&format!(
                "INSERT INTO `{t}` VALUES (1, 'a@example.com'), (2, 'b@example.com')"
            ))
            .execute(&my_pool)
            .await
            .unwrap();
        }
        sqlx::query(&format!("DROP TABLE IF EXISTS `{t_my_dst}`"))
            .execute(&my_pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_pg}\""))
            .execute(&pg_pool)
            .await
            .unwrap();
        let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{t_ch}`")).await;
        let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{t_cl}`")).await;

        let mk = |dst_tbl: &str, cl: bool| crate::TransferOptions {
            mode: crate::Mode::LogBased,
            changelog: cl,
            dest_table: Some(dst_tbl.to_string()),
            ..crate::TransferOptions::default()
        };

        // Initial bootstrap + 1 steady sync (so MyColState is saved, matching "dengan satu sync di antaranya")
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_ch, &mk(&t_ch, false))).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &pg_dsn, &t_pg, &mk(&t_pg, false))).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &my_dsn, &t_my, &mk(&t_my_dst, false))).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_cl, &mk(&t_cl, true))).await.unwrap();

        for t in [&t_ch, &t_pg, &t_my, &t_cl] {
            sqlx::query(&format!("INSERT INTO `{t}` VALUES (3, 'c@example.com')"))
                .execute(&my_pool)
                .await
                .unwrap();
        }
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_ch, &mk(&t_ch, false))).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &pg_dsn, &t_pg, &mk(&t_pg, false))).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &my_dsn, &t_my, &mk(&t_my_dst, false))).await.unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_cl, &mk(&t_cl, true))).await.unwrap();

        // Run MODIFY COLUMN EMAIL VARCHAR(80) on all four, then write row 4!
        for t in [&t_ch, &t_pg, &t_my, &t_cl] {
            sqlx::query(&format!("ALTER TABLE `{t}` MODIFY COLUMN EMAIL VARCHAR(80)"))
                .execute(&my_pool)
                .await
                .unwrap();
            sqlx::query(&format!("INSERT INTO `{t}` VALUES (4, 'd@example.com')"))
                .execute(&my_pool)
                .await
                .unwrap();
        }

        // 1. ClickHouse CDC: MUST BE REFUSED with rename message (`email` -> `EMAIL`), and stays latched!
        let err_ch = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_ch, &mk(&t_ch, false)))
            .await
            .expect_err("CH CDC must refuse MODIFY COLUMN EMAIL on email")
            .to_string();
        assert!(
            err_ch.contains("renamed column `email` to `EMAIL` in the binlog"),
            "unexpected CH error: {err_ch}"
        );
        let err_ch2 = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_ch, &mk(&t_ch, false)))
            .await
            .expect_err("CH CDC retry must stay latched")
            .to_string();
        assert!(
            err_ch2.contains("renamed column `email` to `EMAIL` in the binlog"),
            "unexpected CH retry error: {err_ch2}"
        );
        eprintln!("[b237] PASS 1: ClickHouse CDC refused MODIFY COLUMN EMAIL & stayed latched");

        // 2. Postgres CDC: MUST BE REFUSED with rename message (`email` -> `EMAIL`)!
        let err_pg = Box::pin(crate::transfer(&my_dsn, &pg_dsn, &t_pg, &mk(&t_pg, false)))
            .await
            .expect_err("PG CDC must refuse MODIFY COLUMN EMAIL on email")
            .to_string();
        assert!(
            err_pg.contains("renamed column `email` to `EMAIL` in the binlog"),
            "unexpected PG error: {err_pg}"
        );
        eprintln!("[b237] PASS 2: Postgres CDC refused MODIFY COLUMN EMAIL");

        // 3. MySQL CDC (case-insensitive destination): MUST SUCCEED with all 4 rows!
        Box::pin(crate::transfer(&my_dsn, &my_dsn, &t_my, &mk(&t_my_dst, false)))
            .await
            .expect("MySQL CDC must allow MODIFY COLUMN EMAIL");
        let (my_cnt,): (i64,) = sqlx::query_as(&format!("SELECT COUNT(*) FROM `{t_my_dst}`"))
            .fetch_one(&my_pool)
            .await
            .unwrap();
        assert_eq!(my_cnt, 4);
        eprintln!("[b237] PASS 3: MySQL CDC allowed MODIFY COLUMN EMAIL (4 rows)");

        // 4. ClickHouse changelog: MUST SUCCEED with all 4 rows (after agent-side ADD COLUMN)!
        ch.exec(&format!(
            "ALTER TABLE `{t_cl}` ADD COLUMN IF NOT EXISTS `EMAIL` Nullable(String)"
        ))
        .await
        .unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &t_cl, &mk(&t_cl, true)))
            .await
            .expect("CH changelog must allow MODIFY COLUMN EMAIL");
        eprintln!("[b237] PASS 4: ClickHouse changelog allowed MODIFY COLUMN EMAIL");

        // Cleanup
        for t in [&t_ch, &t_pg, &t_my, &t_my_dst, &t_cl] {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{t}`")).execute(&my_pool).await;
        }
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{t_pg}\"")).execute(&pg_pool).await;
        let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{t_ch}`")).await;
        let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{t_cl}`")).await;
    }

    #[tokio::test]
    #[ignore = "requires live MySQL 8.4 + ClickHouse 24.8 (TEST_MY_DSN, TEST_CH_DSN)"]
    async fn b242_real_db_changelog_rename_error_text_and_latched_retry() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let ch_dsn = std::env::var("TEST_CH_DSN").expect("TEST_CH_DSN required");
        let my_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(4)
            .connect(&my_dsn)
            .await
            .unwrap();
        let ch = crate::sink::clickhouse::ChConn::parse(&ch_dsn).unwrap();
        let tag = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
            % 100_000;
        let tbl = format!("b242_cl_{tag}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`"))
            .execute(&my_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{tbl}` (id INT PRIMARY KEY, email VARCHAR(80))"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{tbl}` VALUES (1, 'a@example.com')"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{tbl}`")).await;
        let _ = ch.exec(&format!("DROP VIEW IF EXISTS `{tbl}__current`")).await;
        let _ = ch
            .exec(&format!(
                "ALTER TABLE `_apitap_state` DELETE WHERE dest_table = '{tbl}' SETTINGS mutations_sync = 1"
            ))
            .await;

        let opts = crate::TransferOptions {
            mode: crate::Mode::LogBased,
            changelog: true,
            dest_table: Some(tbl.clone()),
            ..crate::TransferOptions::default()
        };
        // Bootstrap + 1 steady sync
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts))
            .await
            .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{tbl}` VALUES (2, 'b@example.com')"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts))
            .await
            .unwrap();

        // B242 repro: email -> surel, write 3 rows, surel -> email before sync
        sqlx::query(&format!(
            "ALTER TABLE `{tbl}` RENAME COLUMN email TO surel"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{tbl}` VALUES (3, 'c@example.com'), (4, 'd@example.com'), (5, 'e@example.com')"
        ))
        .execute(&my_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{tbl}` RENAME COLUMN surel TO email"
        ))
        .execute(&my_pool)
        .await
        .unwrap();

        let err1 = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts))
            .await
            .expect_err("first sync must refuse rename-back in changelog")
            .to_string();
        assert!(
            err1.contains("renamed column `email` to `surel` in the binlog")
                && err1.contains("changing columns again will not recover it")
                && err1.contains("Resync all (which permanently deletes the change history already stored in ClickHouse)")
                && !err1.contains("Resync for this table"),
            "unexpected first changelog rename error: {err1}"
        );
        let err2 = Box::pin(crate::transfer(&my_dsn, &ch_dsn, &tbl, &opts))
            .await
            .expect_err("latched retry must refuse with Resync all text")
            .to_string();
        assert!(
            err2.contains("renamed column `email` to `surel` in the binlog")
                && err2.contains("changing columns again will not recover it")
                && err2.contains("Resync all (which permanently deletes the change history already stored in ClickHouse)")
                && !err2.contains("Resync for this table"),
            "unexpected latched changelog rename error: {err2}"
        );
        eprintln!("[b242] PASS: changelog rename & latched retry both say Resync all (never Resync for this table)");

        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{tbl}`"))
            .execute(&my_pool)
            .await;
        let _ = ch.exec(&format!("DROP TABLE IF EXISTS `{tbl}`")).await;
        let _ = ch.exec(&format!("DROP VIEW IF EXISTS `{tbl}__current`")).await;
    }

    /// Live MySQL 8.0/8.4 oracle: inserts every JSON scalar, container, opaque
    /// temporal/decimal/binary, and `ALTER TABLE ADD COLUMN j JSON` value,
    /// drains through `drain_binlog` with `raw_binlog: true`, asserts decoded
    /// text matches `CAST(doc AS CHAR)` byte-for-byte, and verifies both
    /// `fetch_schema` and event type `39` refuse `PARTIAL_JSON`.
    #[tokio::test]
    #[ignore = "requires live MySQL 8.0/8.4 via TEST_MY_DSN"]
    async fn real_mysql_json_binlog_matches_server_cast_char() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let my_db = my_dsn
            .rsplit('/')
            .next()
            .unwrap()
            .split('?')
            .next()
            .unwrap()
            .to_string();
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&my_dsn)
            .await
            .unwrap();
        let ver: String = sqlx::query_scalar("SELECT CAST(VERSION() AS CHAR)")
            .fetch_one(&pool)
            .await
            .unwrap();
        if ver.to_ascii_lowercase().contains("mariadb") {
            eprintln!("[mysql-json] skipping on MariaDB ({ver})");
            return;
        }
        sqlx::query("SET SESSION time_zone = '+00:00'")
            .execute(&pool)
            .await
            .unwrap();

        let tag = format!(
            "{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                % 100_000
        );
        let tbl = format!("json_oracle_{tag}");
        let ts_tbl = format!("json_oracle_ts_{tag}");
        let q = format!("{my_db}.{tbl}");
        let wire_url = crate::dialect::mysql::secure_url(&my_dsn);
        let global_checksum: String =
            sqlx::query_scalar("SELECT CAST(@@global.binlog_checksum AS CHAR)")
                .fetch_one(&pool)
                .await
                .unwrap();
        let no_checksum = global_checksum.eq_ignore_ascii_case("NONE");

        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{ts_tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{ts_tbl}` (ts TIMESTAMP(6) NOT NULL)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{ts_tbl}` VALUES ('2024-01-15 10:20:30.654321')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{tbl}` (id INT PRIMARY KEY, doc JSON, note VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();

        let (start_file, start_pos) = master_position(&pool).await.unwrap();

        let inserts = [
            format!("INSERT INTO `{my_db}`.`{tbl}` VALUES (1, NULL, 'sql_null')"),
            format!("INSERT INTO `{my_db}`.`{tbl}` VALUES (2, CAST('null' AS JSON), 'lit_null')"),
            format!("INSERT INTO `{my_db}`.`{tbl}` VALUES (3, CAST('true' AS JSON), 'lit_true')"),
            format!("INSERT INTO `{my_db}`.`{tbl}` VALUES (4, CAST('false' AS JSON), 'lit_false')"),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (5, JSON_OBJECT(\
                    'i16_min', -32768, 'i16_max', 32767, 'u16_max', 65535, \
                    'i32_min', -2147483648, 'u32_max', 4294967295, \
                    'i64_min', -9223372036854775808, 'i64_max', 9223372036854775807, \
                    'u64_max', CAST(18446744073709551615 AS UNSIGNED)\
                ), 'ints')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (6, JSON_OBJECT(\
                    'd0', 0.0e0, 'dn0', -0.0e0, 'd1', 1.0e0, 'dm42', -42.0e0, \
                    'c1', CAST('1.0' AS JSON), 'ce2', CAST('1e2' AS JSON), \
                    'cn0', CAST('-0.0' AS JSON), \
                    'd15', 1.5e0, 'pi', 3.141592653589793e0, \
                    'e_m4', 1e-4, 'e_m5', 1e-5, 'e_m6', 1e-6, \
                    'e_m15', 1e-15, 'e_m16', 1e-16, \
                    'e_14', 1e14, 'e_15', 1e15, 'e_20', 1e20, \
                    'd16', 1234567890123456.8e0, 'dn16', -1234567890123456.8e0, \
                    'd17', 123456789012345680e0, \
                    'c16', CAST('1234567890123456.8' AS JSON), \
                    'cn16', CAST('-1234567890123456.8' AS JSON), \
                    'c17', CAST('123456789012345680.0' AS JSON)\
                ), 'doubles')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (7, JSON_OBJECT(\
                    '', 1, 'slash', 'a/b', 'utf8', '日本語🎉é', \
                    'esc', CONCAT('\"', CHAR(92, 8, 12, 10, 13, 9 USING utf8mb4)), \
                    'ctrl', CONVERT(UNHEX('00011F') USING utf8mb4), \
                    'aa', 'sorted_by_len_then_memcmp'\
                ), 'strings')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (8, JSON_OBJECT(\
                    'z', CAST(0.00 AS DECIMAL(3,2)), \
                    'p', CAST(1.20 AS DECIMAL(5,2)), \
                    'n', CAST(-123456.789 AS DECIMAL(10,3)), \
                    'big', CAST(123456789012345678901234567890.1234567890 AS DECIMAL(40,10))\
                ), 'decimals')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (9, JSON_OBJECT(\
                    'd', CAST('2024-02-29' AS DATE), \
                    't0', CAST('12:34:56' AS TIME(0)), \
                    't6', CAST('12:34:56.120000' AS TIME(6)), \
                    'tn', CAST('-123:45:56.000005' AS TIME(6)), \
                    'dt0', CAST('2024-01-15 10:20:30' AS DATETIME(0)), \
                    'dt6', CAST('2024-01-15 10:20:30.654321' AS DATETIME(6)), \
                    'ts', (SELECT ts FROM `{my_db}`.`{ts_tbl}` LIMIT 1)\
                ), 'temporals')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (10, JSON_OBJECT(\
                    'bin6', CAST(UNHEX('DEADBEEF') AS BINARY(6)), \
                    'varbin', UNHEX('DEADBEEF'), \
                    'bits', b'101101', \
                    'b57', UNHEX(REPEAT('AB', 57)), \
                    'b58', UNHEX(REPEAT('CD', 58)), \
                    'b200', UNHEX(REPEAT('EF', 200))\
                ), 'binary')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (11, JSON_OBJECT(\
                    'empty_obj', JSON_OBJECT(), 'empty_arr', JSON_ARRAY(), \
                    'nested', JSON_ARRAY(JSON_OBJECT('k', true), JSON_ARRAY(1, 'two', NULL))\
                ), 'nested')"
            ),
            format!(
                "UPDATE `{my_db}`.`{tbl}` SET note = 'nested_upd', \
                 doc = JSON_SET(doc, '$.updated', true) WHERE id = 11"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (12, JSON_OBJECT(\
                    'pad', REPEAT('x', 70000), 'i16', -123, 'i32', -123456, \
                    'u32', 3000000000, 'flag', true\
                ), 'large_obj')"
            ),
            format!(
                "INSERT INTO `{my_db}`.`{tbl}` VALUES (13, JSON_ARRAY(\
                    REPEAT('y', 70000), -123, -123456, 3000000000, NULL, false\
                ), 'large_arr')"
            ),
        ];
        for sql in &inserts {
            sqlx::query(sql).execute(&pool).await.unwrap();
        }

        let expected: Vec<(i32, Option<String>, Option<String>)> = sqlx::query_as(&format!(
            "SELECT id, CAST(doc AS CHAR), note FROM `{my_db}`.`{tbl}` ORDER BY id"
        ))
        .fetch_all(&pool)
        .await
        .unwrap();

        let (end_file, end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(start_file, end_file, "binlog rotated mid-test");
        let start_u = pack_pos(&start_file, start_pos);
        let stop_u = pack_pos(&end_file, end_pos);

        let mut w = MyWire::connect(&wire_url).await.unwrap();
        w.binlog_dump(920_001, &start_file, start_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess = MySession {
            no_checksum,
            file: start_file.clone(),
            tracked: [(q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            is_mariadb: false,
            ..Default::default()
        };
        let out = drain_binlog(&mut w, &pool, &mut sess, start_u, stop_u, 30, 16 << 20, false, None)
            .await
            .expect("drain JSON oracle rows");
        let bodies = match out.bodies {
            crate::logbased::window::Bodies::Replica(m) => m,
            _ => panic!("expected replica bodies"),
        };
        let tw = bodies.get(&q).expect("table window present");
        let mut got: Vec<(i32, Option<String>, Option<String>)> = tw
            .body()
            .upserts
            .iter()
            .map(|row| {
                assert!(
                    row.binlog_raw().is_none(),
                    "JSON table must never use BinlogRaw pass-through"
                );
                let id = match row.view(0) {
                    crate::wire::pgoutput::Cellv::Text(b) => {
                        std::str::from_utf8(b).unwrap().parse::<i32>().unwrap()
                    }
                    other => panic!("unexpected id cell: {other:?}"),
                };
                let doc = match row.view(1) {
                    crate::wire::pgoutput::Cellv::Null => None,
                    crate::wire::pgoutput::Cellv::Text(b) => {
                        Some(std::str::from_utf8(b).unwrap().to_string())
                    }
                    other => panic!("unexpected doc cell: {other:?}"),
                };
                let note = match row.view(2) {
                    crate::wire::pgoutput::Cellv::Null => None,
                    crate::wire::pgoutput::Cellv::Text(b) => {
                        Some(std::str::from_utf8(b).unwrap().to_string())
                    }
                    other => panic!("unexpected note cell: {other:?}"),
                };
                (id, doc, note)
            })
            .collect();
        got.sort_by_key(|r| r.0);
        assert_eq!(got, expected, "decoded binary JSON must match CAST(doc AS CHAR) byte-for-byte");

        // ALTER TABLE ADD COLUMN j2 JSON DEFAULT (JSON_OBJECT())
        let (alt_file, alt_pos) = master_position(&pool).await.unwrap();
        let pre_alt_schema = fetch_schema(&pool, &my_db, &tbl).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{tbl}` ADD COLUMN j2 JSON DEFAULT (JSON_OBJECT())"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, doc, note, j2) VALUES \
             (999, JSON_OBJECT('k', 1), 'after_alter', JSON_OBJECT('added', 1))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (alt_end_file, alt_end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(alt_file, alt_end_file, "binlog rotated mid-ALTER");
        let alt_stop_u = pack_pos(&alt_end_file, alt_end_pos);
        let mut alt_cur = pack_pos(&alt_file, alt_pos);

        let mut w2 = MyWire::connect(&wire_url).await.unwrap();
        w2.binlog_dump(920_002, &alt_file, alt_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess2 = MySession {
            no_checksum,
            file: alt_file.clone(),
            tracked: [(q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            is_mariadb: false,
            ..Default::default()
        };
        sess2.live_cols.insert(
            q.clone(),
            LiveColState::Exact(pre_alt_schema.names.clone()),
        );
        let mut found_j2: Option<String> = None;
        for _ in 0..5 {
            if alt_cur >= alt_stop_u {
                break;
            }
            let out2 = drain_binlog(
                &mut w2,
                &pool,
                &mut sess2,
                alt_cur,
                alt_stop_u,
                15,
                16 << 20,
                false,
                None,
            )
            .await
            .expect("drain post-ALTER JSON row");
            alt_cur = out2.id.end();
            if let crate::logbased::window::Bodies::Replica(m) = out2.bodies {
                if let Some(tw2) = m.get(&q) {
                    for row in &tw2.body().upserts {
                        if let crate::wire::pgoutput::Cellv::Text(b) = row.view(0) {
                            if b == b"999" {
                                if let crate::wire::pgoutput::Cellv::Text(j2b) = row.view(3) {
                                    found_j2 = Some(std::str::from_utf8(j2b).unwrap().to_string());
                                }
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(found_j2.as_deref(), Some("{\"added\": 1}"));

        // Empty 0-byte top-level JSON documents (`json_binary.cc::parse_binary`):
        // verify all three real MySQL reproduction paths emit `"null"` matching
        // `CAST(doc AS CHAR)`:
        //   1. `INSERT IGNORE` of NULL into `JSON NOT NULL`
        //   2. Non-strict mode omitting a `JSON NOT NULL` column
        //   3. `ALTER TABLE ... ADD COLUMN j_nn JSON NOT NULL` on a non-empty table + UPDATE
        let nn_tbl = format!("json_oracle_nn_{tag}");
        let nn_q = format!("{my_db}.{nn_tbl}");
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{nn_tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{nn_tbl}` (id INT PRIMARY KEY, doc JSON NOT NULL, note VARCHAR(32))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (nn_file, nn_pos) = master_position(&pool).await.unwrap();
        sqlx::query(&format!(
            "INSERT IGNORE INTO `{my_db}`.`{nn_tbl}` (id, doc, note) VALUES (1, NULL, 'insert_ignore_null')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let nonstrict_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&my_dsn)
            .await
            .unwrap();
        sqlx::query("SET SESSION sql_mode = ''")
            .execute(&nonstrict_pool)
            .await
            .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{nn_tbl}` (id, note) VALUES (2, 'nonstrict_omit')"
        ))
        .execute(&nonstrict_pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{nn_tbl}` (id, doc, note) VALUES (3, JSON_OBJECT('ok', 1), 'normal')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let nn_expected: Vec<(i32, Option<String>, Option<String>)> = sqlx::query_as(&format!(
            "SELECT id, CAST(doc AS CHAR), note FROM `{my_db}`.`{nn_tbl}` ORDER BY id"
        ))
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(nn_expected[0].1.as_deref(), Some("null"));
        assert_eq!(nn_expected[1].1.as_deref(), Some("null"));
        let (nn_end_file, nn_end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(nn_file, nn_end_file, "binlog rotated mid-JSON-NOT-NULL");
        let mut w_nn = MyWire::connect(&wire_url).await.unwrap();
        w_nn.binlog_dump(920_004, &nn_file, nn_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess_nn = MySession {
            no_checksum,
            file: nn_file.clone(),
            tracked: [(nn_q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            ..Default::default()
        };
        let out_nn = drain_binlog(
            &mut w_nn,
            &pool,
            &mut sess_nn,
            pack_pos(&nn_file, nn_pos),
            pack_pos(&nn_end_file, nn_end_pos),
            15,
            16 << 20,
            false,
            None,
        )
        .await
        .expect("drain 0-byte JSON NOT NULL rows");
        let mut nn_got: Vec<(i32, Option<String>, Option<String>)> = match out_nn.bodies {
            crate::logbased::window::Bodies::Replica(m) => m
                .get(&nn_q)
                .expect("nn table window present")
                .body()
                .upserts
                .iter()
                .map(|row| {
                    let id = match row.view(0) {
                        crate::wire::pgoutput::Cellv::Text(b) => {
                            std::str::from_utf8(b).unwrap().parse::<i32>().unwrap()
                        }
                        other => panic!("unexpected nn id cell: {other:?}"),
                    };
                    let doc = match row.view(1) {
                        crate::wire::pgoutput::Cellv::Null => None,
                        crate::wire::pgoutput::Cellv::Text(b) => {
                            Some(std::str::from_utf8(b).unwrap().to_string())
                        }
                        other => panic!("unexpected nn doc cell: {other:?}"),
                    };
                    let note = match row.view(2) {
                        crate::wire::pgoutput::Cellv::Null => None,
                        crate::wire::pgoutput::Cellv::Text(b) => {
                            Some(std::str::from_utf8(b).unwrap().to_string())
                        }
                        other => panic!("unexpected nn note cell: {other:?}"),
                    };
                    (id, doc, note)
                })
                .collect(),
            _ => panic!("expected replica bodies"),
        };
        nn_got.sort_by_key(|r| r.0);
        assert_eq!(nn_got, nn_expected, "0-byte JSON NOT NULL rows must decode as null");

        let (alt2_file, alt2_pos) = master_position(&pool).await.unwrap();
        let pre_alt2_schema = fetch_schema(&pool, &my_db, &tbl).await.unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{tbl}` ADD COLUMN j_nn JSON NOT NULL"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "UPDATE `{my_db}`.`{tbl}` SET note = 'touched_after_add_nn' WHERE id = 1"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, doc, note, j2, j_nn) VALUES \
             (1000, JSON_OBJECT('k', 2), 'after_add_nn', JSON_OBJECT('a', 1), JSON_ARRAY(1, 2))"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (alt2_end_file, alt2_end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(alt2_file, alt2_end_file, "binlog rotated mid-ALTER-NOT-NULL");
        let alt2_stop_u = pack_pos(&alt2_end_file, alt2_end_pos);
        let mut alt2_cur = pack_pos(&alt2_file, alt2_pos);
        let alt2_expected: Vec<(i32, Option<String>)> = sqlx::query_as(&format!(
            "SELECT id, CAST(j_nn AS CHAR) FROM `{my_db}`.`{tbl}` WHERE id IN (1, 1000) ORDER BY id"
        ))
        .fetch_all(&pool)
        .await
        .unwrap();
        let mut w_alt2 = MyWire::connect(&wire_url).await.unwrap();
        w_alt2
            .binlog_dump(920_005, &alt2_file, alt2_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess_alt2 = MySession {
            no_checksum,
            file: alt2_file.clone(),
            tracked: [(q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            ..Default::default()
        };
        sess_alt2.live_cols.insert(
            q.clone(),
            LiveColState::Exact(pre_alt2_schema.names.clone()),
        );
        let mut alt2_got: Vec<(i32, Option<String>)> = Vec::new();
        for _ in 0..5 {
            if alt2_cur >= alt2_stop_u {
                break;
            }
            let out_alt2 = drain_binlog(
                &mut w_alt2,
                &pool,
                &mut sess_alt2,
                alt2_cur,
                alt2_stop_u,
                15,
                16 << 20,
                false,
                None,
            )
            .await
            .expect("drain post-ALTER ADD COLUMN JSON NOT NULL rows");
            alt2_cur = out_alt2.id.end();
            if let crate::logbased::window::Bodies::Replica(m) = out_alt2.bodies {
                if let Some(tw_alt2) = m.get(&q) {
                    for row in &tw_alt2.body().upserts {
                        if let crate::wire::pgoutput::Cellv::Text(b) = row.view(0) {
                            let id = std::str::from_utf8(b).unwrap().parse::<i32>().unwrap();
                            if id == 1 || id == 1000 {
                                let j_nn = match row.view(4) {
                                    crate::wire::pgoutput::Cellv::Null => None,
                                    crate::wire::pgoutput::Cellv::Text(jb) => {
                                        Some(std::str::from_utf8(jb).unwrap().to_string())
                                    }
                                    other => panic!("unexpected j_nn cell: {other:?}"),
                                };
                                alt2_got.push((id, j_nn));
                            }
                        }
                    }
                }
            }
        }
        alt2_got.sort_by_key(|r| r.0);
        assert_eq!(
            alt2_got, alt2_expected,
            "ADD COLUMN j_nn JSON NOT NULL on non-empty table must match CAST(j_nn AS CHAR)"
        );

        // PARTIAL_JSON rejection without mutating global server state.
        let partial_pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(1)
            .connect(&my_dsn)
            .await
            .unwrap();
        sqlx::query("SET SESSION binlog_row_value_options = 'PARTIAL_JSON'")
            .execute(&partial_pool)
            .await
            .unwrap();
        let schema_err = fetch_schema(&partial_pool, &my_db, &tbl)
            .await
            .expect_err("fetch_schema must refuse session PARTIAL_JSON")
            .to_string();
        assert!(
            schema_err.contains("binlog_row_value_options")
                && schema_err.contains("PARTIAL_JSON"),
            "unexpected fetch_schema PARTIAL_JSON error: {schema_err}"
        );

        let (p_file, p_pos) = master_position(&pool).await.unwrap();
        sqlx::query(&format!(
            "UPDATE `{my_db}`.`{tbl}` SET doc = JSON_SET(doc, '$.patched', 99) WHERE id = 12"
        ))
        .execute(&partial_pool)
        .await
        .unwrap();
        let (p_end_file, p_end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(p_file, p_end_file, "binlog rotated mid-PARTIAL_JSON");
        let p_start_u = pack_pos(&p_file, p_pos);
        let p_stop_u = pack_pos(&p_end_file, p_end_pos);
        let mut w3 = MyWire::connect(&wire_url).await.unwrap();
        w3.binlog_dump(920_003, &p_file, p_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess3 = MySession {
            no_checksum,
            file: p_file.clone(),
            tracked: [(q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            ..Default::default()
        };
        let ev39_err = match drain_binlog(
            &mut w3,
            &pool,
            &mut sess3,
            p_start_u,
            p_stop_u,
            15,
            16 << 20,
            false,
            None,
        )
        .await
        {
            Err(e) => e.to_string(),
            Ok(_) => panic!("drain_binlog must refuse PARTIAL_UPDATE_ROWS_EVENT (39)"),
        };
        assert!(
            ev39_err.contains("event type 39") && ev39_err.contains("partial JSON"),
            "unexpected event 39 error: {ev39_err}"
        );

        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{tbl}`"))
            .execute(&pool)
            .await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{nn_tbl}`"))
            .execute(&pool)
            .await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{ts_tbl}`"))
            .execute(&pool)
            .await;
    }

    #[tokio::test]
    #[ignore = "requires live MySQL 8.0/8.4 or MariaDB (TEST_MY_DSN)"]
    async fn real_mysql_latin1_256_byte_oracle_and_alter_charset() {
        let my_dsn = std::env::var("TEST_MY_DSN").expect("TEST_MY_DSN required");
        let pool = sqlx::mysql::MySqlPoolOptions::new()
            .max_connections(2)
            .connect(&my_dsn)
            .await
            .unwrap();
        let my_db: String = sqlx::query_scalar("SELECT DATABASE()")
            .fetch_one(&pool)
            .await
            .unwrap();
        let ver: String = sqlx::query_scalar("SELECT CAST(VERSION() AS CHAR)")
            .fetch_one(&pool)
            .await
            .unwrap();
        let is_mariadb = ver.to_ascii_lowercase().contains("mariadb");
        let major: u32 = ver
            .split('.')
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let has_tlv_charset = !is_mariadb && major >= 8;

        let tag = format!(
            "{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs()
                % 100_000
        );
        let tbl = format!("latin1_oracle_{tag}");
        let bad_tbl = format!("latin2_bad_{tag}");
        let q = format!("{my_db}.{tbl}");
        let wire_url = crate::dialect::mysql::secure_url(&my_dsn);
        let global_checksum: String =
            sqlx::query_scalar("SELECT CAST(@@global.binlog_checksum AS CHAR)")
                .fetch_one(&pool)
                .await
                .unwrap();
        let no_checksum = global_checksum.eq_ignore_ascii_case("NONE");

        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{tbl}`"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{bad_tbl}`"))
            .execute(&pool)
            .await
            .unwrap();

        // Unsupported charset (`latin2`) must be rejected naming both column and charset.
        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{bad_tbl}` (id INT PRIMARY KEY, bad_col VARCHAR(16) CHARACTER SET latin2)"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let bad_err = fetch_schema(&pool, &my_db, &bad_tbl)
            .await
            .expect_err("fetch_schema must reject latin2")
            .to_string();
        assert!(
            bad_err.contains("bad_col") && bad_err.contains("latin2"),
            "unexpected unsupported-charset error: {bad_err}"
        );

        sqlx::query(&format!(
            "CREATE TABLE `{my_db}`.`{tbl}` (\
                id VARCHAR(16) CHARACTER SET latin1 NOT NULL PRIMARY KEY, \
                c CHAR(16) CHARACTER SET latin1, \
                v VARCHAR(64) CHARACTER SET latin1, \
                t TEXT CHARACTER SET latin1, \
                b BLOB, \
                vb VARBINARY(32), \
                e ENUM('café', '€uro', 'Ÿ', 'plain') CHARACTER SET latin1, \
                s SET('é', '€', 'plain') CHARACTER SET latin1\
            )"
        ))
        .execute(&pool)
        .await
        .unwrap();

        let (start_file, start_pos) = master_position(&pool).await.unwrap();

        // All 256 latin1 bytes (0x00..=0xFF) split across 16 rows of 16 bytes each.
        for row_idx in 0u8..16 {
            let mut hex_buf = String::with_capacity(32);
            for off in 0u8..16 {
                let byte = row_idx * 16 + off;
                hex_buf.push_str(&format!("{byte:02X}"));
            }
            sqlx::query(&format!(
                "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES (\
                    'r{row_idx:02x}', UNHEX('{hex_buf}'), UNHEX('{hex_buf}'), \
                    UNHEX('{hex_buf}'), UNHEX('{hex_buf}'), UNHEX('{hex_buf}'), \
                    'plain', 'plain')"
            ))
            .execute(&pool)
            .await
            .unwrap();
        }
        // Explicit cp1252 + 5 C1 controls + latin1 PK/ENUM/SET + raw BLOB/VARBINARY bytes.
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES \
             (UNHEX('636166E9'), 'cafe', UNHEX('80818D8F909D9FE9'), UNHEX('80818D8F909D9FE9'), \
              UNHEX('8081FF00'), UNHEX('8081FF00'), 'café', 'é,€')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES \
             (UNHEX('8075726F'), 'euro', UNHEX('809F'), UNHEX('E9FF'), \
              UNHEX('DEADBEEF'), UNHEX('8D8F909D'), '€uro', '€')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES \
             (UNHEX('818D8F'), 'k1', 'before_rekey', 'before', UNHEX('01'), UNHEX('02'), 'Ÿ', 'é')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "UPDATE `{my_db}`.`{tbl}` SET v = 'after_upd' WHERE id = UNHEX('636166E9')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "UPDATE `{my_db}`.`{tbl}` SET id = UNHEX('909D9F'), v = 'after_rekey' WHERE id = UNHEX('818D8F')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES \
             ('del_me', 'x', 'x', 'x', UNHEX('AA'), UNHEX('BB'), 'plain', 'plain')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "DELETE FROM `{my_db}`.`{tbl}` WHERE id = 'del_me'"
        ))
        .execute(&pool)
        .await
        .unwrap();

        type OracleRow = (
            Vec<u8>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
            Option<Vec<u8>>,
        );
        let select_all = |p: &sqlx::MySqlPool, db: &str, t: &str| {
            let sql = format!(
                "SELECT id, c, v, t, b, vb, e, s FROM `{db}`.`{t}` ORDER BY id"
            );
            let pool = p.clone();
            async move {
                sqlx::query_as::<_, OracleRow>(&sql)
                    .fetch_all(&pool)
                    .await
                    .unwrap()
            }
        };
        let mut expected = select_all(&pool, &my_db, &tbl).await;
        // Sort both sides in raw UTF-8 byte order (MySQL `ORDER BY id` uses
        // `latin1_swedish_ci`, which differs from UTF-8 byte ordering).
        expected.sort_by(|a, b| a.0.cmp(&b.0));

        let (end_file, end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(start_file, end_file, "binlog rotated mid-latin1-oracle");
        let mut w = MyWire::connect(&wire_url).await.unwrap();
        w.binlog_dump(920_101, &start_file, start_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess = MySession {
            no_checksum,
            file: start_file.clone(),
            tracked: [(q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            is_mariadb,
            ..Default::default()
        };
        let out = drain_binlog(
            &mut w,
            &pool,
            &mut sess,
            pack_pos(&start_file, start_pos),
            pack_pos(&end_file, end_pos),
            30,
            16 << 20,
            false,
            None,
        )
        .await
        .expect("drain latin1 256-byte oracle");
        let cell_opt = |row: &crate::wire::pgoutput::Tuple, i: usize| -> Option<Vec<u8>> {
            match row.view(i) {
                crate::wire::pgoutput::Cellv::Null => None,
                crate::wire::pgoutput::Cellv::Text(b) => Some(b.to_vec()),
                other => panic!("unexpected cell[{i}]: {other:?}"),
            }
        };
        let mut got: Vec<OracleRow> = match out.bodies {
            crate::logbased::window::Bodies::Replica(m) => {
                let tw = m.get(&q).expect("latin1 table window present");
                assert!(
                    tw.body().deletes.is_empty(),
                    "insert+delete of del_me inside one window collapses away"
                );
                tw.body()
                    .upserts
                    .iter()
                    .map(|row| {
                        assert!(
                            row.binlog_raw().is_none(),
                            "latin1 table must never use BinlogRaw pass-through"
                        );
                        (
                            cell_opt(row, 0).expect("PK non-null"),
                            cell_opt(row, 1),
                            cell_opt(row, 2),
                            cell_opt(row, 3),
                            cell_opt(row, 4),
                            cell_opt(row, 5),
                            cell_opt(row, 6),
                            cell_opt(row, 7),
                        )
                    })
                    .collect()
            }
            _ => panic!("expected replica bodies"),
        };
        got.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            got, expected,
            "decoded latin1 binlog rows (256 bytes + PK + ENUM/SET + BLOB) must match SELECT byte-for-byte"
        );

        // Online ALTER TABLE changing column `v` from latin1 to utf8mb4 mid-stream.
        let (alt_file, alt_pos) = master_position(&pool).await.unwrap();
        let pre_alt_schema = fetch_schema(&pool, &my_db, &tbl).await.unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES \
             ('pre_alt', 'p', UNHEX('8081E9'), 'pre', UNHEX('01'), UNHEX('02'), 'plain', 'plain')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "ALTER TABLE `{my_db}`.`{tbl}` MODIFY v VARCHAR(64) CHARACTER SET utf8mb4"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(&format!(
            "INSERT INTO `{my_db}`.`{tbl}` (id, c, v, t, b, vb, e, s) VALUES \
             ('post_alt', 'q', '🎉日本語', 'post', UNHEX('03'), UNHEX('04'), 'plain', 'plain')"
        ))
        .execute(&pool)
        .await
        .unwrap();
        let (alt_end_file, alt_end_pos) = master_position(&pool).await.unwrap();
        assert_eq!(alt_file, alt_end_file, "binlog rotated mid-latin1-ALTER");

        let mut w2 = MyWire::connect(&wire_url).await.unwrap();
        w2.binlog_dump(920_102, &alt_file, alt_pos, HEARTBEAT_SECS)
            .await
            .unwrap();
        let mut sess2 = MySession {
            no_checksum,
            file: alt_file.clone(),
            tracked: [(q.clone(), vec!["id".to_string()])].into_iter().collect(),
            raw_binlog: true,
            is_mariadb,
            ..Default::default()
        };
        sess2.col_states.insert(
            q.clone(),
            MyColState::from_cols_and_charsets(
                &pre_alt_schema.names,
                &pre_alt_schema.charsets,
                false,
                false,
            ),
        );
        sess2.live_cols.insert(
            q.clone(),
            LiveColState::Exact(pre_alt_schema.names.clone()),
        );
        let alt_stop = pack_pos(&alt_end_file, alt_end_pos);
        let mut alt_cur = pack_pos(&alt_file, alt_pos);
        if has_tlv_charset {
            let mut got_alt: std::collections::HashMap<Vec<u8>, Option<Vec<u8>>> =
                std::collections::HashMap::new();
            for _ in 0..5 {
                if alt_cur >= alt_stop {
                    break;
                }
                let out2 = drain_binlog(
                    &mut w2,
                    &pool,
                    &mut sess2,
                    alt_cur,
                    alt_stop,
                    15,
                    16 << 20,
                    false,
                    None,
                )
                .await
                .expect("MySQL 8.0+ TLV 2/3 must decode pre- and post-ALTER charsets seamlessly");
                alt_cur = out2.id.end();
                if let crate::logbased::window::Bodies::Replica(m) = out2.bodies {
                    if let Some(tw2) = m.get(&q) {
                        for row in &tw2.body().upserts {
                            if let Some(pk) = cell_opt(row, 0) {
                                got_alt.insert(pk, cell_opt(row, 2));
                            }
                        }
                    }
                }
            }
            assert_eq!(
                got_alt.get(&b"pre_alt"[..]).and_then(|o| o.as_deref()),
                Some("€\u{0081}é".as_bytes())
            );
            assert_eq!(
                got_alt.get(&b"post_alt"[..]).and_then(|o| o.as_deref()),
                Some("🎉日本語".as_bytes())
            );
        } else {
            let mut failed_closed = false;
            for _ in 0..5 {
                if alt_cur >= alt_stop {
                    break;
                }
                match drain_binlog(
                    &mut w2,
                    &pool,
                    &mut sess2,
                    alt_cur,
                    alt_stop,
                    15,
                    16 << 20,
                    false,
                    None,
                )
                .await
                {
                    Ok(out2) => {
                        alt_cur = out2.id.end();
                    }
                    Err(Error::InvalidInput(msg)) => {
                        assert!(
                            msg.contains("charset") && msg.contains("TLV 2/3"),
                            "unexpected non-TLV charset refusal: {msg}"
                        );
                        failed_closed = true;
                        break;
                    }
                    Err(other) => panic!("expected InvalidInput fail-closed, got {other:?}"),
                }
            }
            assert!(
                failed_closed,
                "server without TLV 2/3 ({ver}) must fail closed on mid-stream charset ALTER"
            );
        }

        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{tbl}`"))
            .execute(&pool)
            .await;
        let _ = sqlx::query(&format!("DROP TABLE IF EXISTS `{my_db}`.`{bad_tbl}`"))
            .execute(&pool)
            .await;
    }

    #[test]
    fn b335_unknown_sysvar_classification() {
        assert!(is_unknown_sysvar_errno_or_msg(Some(1193), "any text"));
        assert!(is_unknown_sysvar_errno_or_msg(
            None,
            "error returned from database: Unknown system variable 'binlog_row_value_options'"
        ));
        assert!(!is_unknown_sysvar_errno_or_msg(Some(1142), "Access denied"));
        assert!(!is_unknown_sysvar_errno_or_msg(None, "connection reset by peer"));
    }

    #[test]
    fn b335_partial_update_rows_untracked_mixed_cache_hit_fail_closed_and_floors() {
        let mk_ev39 = |tid: u64| -> Vec<u8> {
            let mut b = vec![0u8; 10];
            let tb = tid.to_le_bytes();
            b[..6].copy_from_slice(&tb[..6]);
            b[8..10].copy_from_slice(&2u16.to_le_bytes());
            b
        };
        let mut fde = vec![0u8; 57 + 41];
        fde[0..2].copy_from_slice(&4u16.to_le_bytes());
        fde[56] = 19;
        fde[57 + 38] = 10;
        let fde_len = bl::fde_post_header_len(&fde, bl::TYPE_PARTIAL_UPDATE_ROWS);
        assert_eq!(fde_len, Some(10));

        let mut sess = MySession {
            file: "mysql-bin.000001".into(),
            fde_ev39_post_header_len: fde_len,
            ..Default::default()
        };
        let mut tx_maps = Ev39TxState::default();

        // 1. Untracked TABLE_MAP + EV39 in same tx -> skipped.
        let tid_untracked = 101u64;
        let raw_untracked = vec![101, 0, 0, 0, 0, 0, 0, 0];
        sess.map_cache.insert(
            tid_untracked,
            CachedTableMap {
                raw: raw_untracked.clone(),
                tracked: None,
            },
        );
        tx_maps.on_table_map_id(tid_untracked);
        tx_maps.record(tid_untracked, TxTableMapKind::Untracked);
        assert!(tx_maps
            .check_ev39(
                false,
                sess.fde_ev39_post_header_len,
                &mk_ev39(tid_untracked),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 500)),
            )
            .is_ok());

        // 2. Mixed tx: untracked EV39 + tracked WRITE_ROWS_V2 (tracked table map recorded too).
        let tid_tracked = 202u64;
        tx_maps.on_table_map_id(tid_tracked);
        tx_maps.record(tid_tracked, TxTableMapKind::Tracked("app.tracked_tbl".into()));
        assert!(tx_maps
            .check_ev39(
                false,
                sess.fde_ev39_post_header_len,
                &mk_ev39(tid_untracked),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 600)),
            )
            .is_ok());
        // Tracked EV39 in same mixed tx MUST fail closed with table name + recovery hint.
        let tracked_err = tx_maps
            .check_ev39(
                false,
                sess.fde_ev39_post_header_len,
                &mk_ev39(tid_tracked),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 610)),
            )
            .expect_err("tracked EV39 must fail closed");
        assert!(matches!(tracked_err, Error::Transfer(_)), "got {tracked_err:?}");
        let tracked_msg = tracked_err.to_string();
        assert!(
            tracked_msg.contains("log_based: binlog event type 39 not handled"),
            "{tracked_msg}"
        );
        assert!(tracked_msg.contains("partial JSON"), "{tracked_msg}");
        assert!(tracked_msg.contains("binlog_row_value_options"), "{tracked_msg}");
        assert!(tracked_msg.contains("app.tracked_tbl"), "{tracked_msg}");
        assert!(
            tracked_msg.contains("was written while binlog_row_value_options was enabled"),
            "{tracked_msg}"
        );
        assert!(
            tracked_msg.contains("reconnect existing application connections"),
            "{tracked_msg}"
        );
        assert!(
            tracked_msg.contains(
                "then Resync all, or Resync each table where Resync all is not available"
            ),
            "{tracked_msg}"
        );
        assert!(
            tracked_msg.contains("On a changelog pipeline, a Resync replaces the change history."),
            "{tracked_msg}"
        );

        // 3. After XID clears tx_maps, second tx hits map_cache byte-equality for untracked
        //    and re-records Untracked -> EV39 still skipped!
        tx_maps.clear();
        assert!(tx_maps
            .check_ev39(
                false,
                sess.fde_ev39_post_header_len,
                &mk_ev39(tid_untracked),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 700)),
            )
            .is_err());
        let cached = sess.map_cache.get(&tid_untracked).expect("cached map");
        assert_eq!(cached.raw, raw_untracked);
        tx_maps.on_table_map_id(tid_untracked);
        tx_maps.record(
            tid_untracked,
            match &cached.tracked {
                Some(t) => TxTableMapKind::Tracked(t.qname.to_string()),
                None => TxTableMapKind::Untracked,
            },
        );
        assert!(tx_maps
            .check_ev39(
                false,
                sess.fde_ev39_post_header_len,
                &mk_ev39(tid_untracked),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 720)),
            )
            .is_ok());

        // 4. Fail-closed checks: unknown tid, sentinel reset, truncated body, bad FDE len, MariaDB.
        let unknown_err = tx_maps
            .check_ev39(false, Some(10), &mk_ev39(999), &sess.member_floors, Some(800))
            .expect_err("unknown tid must fail closed");
        let unknown_msg = unknown_err.to_string();
        assert!(
            unknown_msg.contains("log_based: binlog event type 39 not handled"),
            "{unknown_msg}"
        );
        assert!(!unknown_msg.contains("tracked table"), "{unknown_msg}");
        tx_maps.on_table_map_id(0x00ff_ffff);
        assert!(tx_maps
            .check_ev39(false, Some(10), &mk_ev39(tid_untracked), &sess.member_floors, Some(810))
            .is_err());
        tx_maps.record(tid_untracked, TxTableMapKind::Untracked);
        assert!(tx_maps
            .check_ev39(false, Some(10), &mk_ev39(0x00ff_ffff), &sess.member_floors, Some(820))
            .is_err());
        assert!(tx_maps
            .check_ev39(false, Some(10), &[101, 0, 0, 0], &sess.member_floors, Some(830))
            .is_err());
        assert!(tx_maps
            .check_ev39(false, None, &mk_ev39(tid_untracked), &sess.member_floors, Some(840))
            .is_err());
        assert!(tx_maps
            .check_ev39(false, Some(8), &mk_ev39(tid_untracked), &sess.member_floors, Some(840))
            .is_err());
        assert!(tx_maps
            .check_ev39(true, Some(10), &mk_ev39(tid_untracked), &sess.member_floors, Some(840))
            .is_err());

        // 5. member_floors: FloorSkipped EV39 <= floor skipped; > floor refused.
        let tid_floor = 303u64;
        let floor_pos = pack_pos(&sess.file, 1000);
        sess.member_floors.insert("app.orders".into(), floor_pos);
        tx_maps.record(tid_floor, TxTableMapKind::FloorSkipped("app.orders".into()));
        assert!(tx_maps
            .check_ev39(
                false,
                Some(10),
                &mk_ev39(tid_floor),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 900)),
            )
            .is_ok());
        assert!(tx_maps
            .check_ev39(
                false,
                Some(10),
                &mk_ev39(tid_floor),
                &sess.member_floors,
                Some(floor_pos),
            )
            .is_ok());
        let floor_err = tx_maps
            .check_ev39(
                false,
                Some(10),
                &mk_ev39(tid_floor),
                &sess.member_floors,
                Some(pack_pos(&sess.file, 1001)),
            )
            .expect_err("floor-skipped EV39 past floor must fail closed");
        assert!(floor_err.to_string().contains("app.orders"), "{floor_err}");
        assert!(tx_maps
            .check_ev39(false, Some(10), &mk_ev39(tid_floor), &sess.member_floors, None)
            .is_err());
    }
}
