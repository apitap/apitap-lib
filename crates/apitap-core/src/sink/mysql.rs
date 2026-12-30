//! MySQL destination: bulk-load via `LOAD DATA LOCAL INFILE`, staged + swapped.
//!
//! MySQL has no COPY, and `LOAD DATA LOCAL INFILE` is its only true bulk path —
//! an order of magnitude past row `INSERT`. sqlx can't drive it (it errors on the
//! server's infile request), so the sink uses `mysql_async`, whose LOCAL INFILE
//! handler takes a `Stream<io::Result<Bytes>>`: each worker feeds one streaming
//! `LOAD DATA` off a channel, exactly like the Postgres COPY loader.
//!
//! The lane is the MySQL text lane (see [`crate::source::mysql`] `MyEnc::Tsv`): the source
//! renders every value server-side (`CAST … AS CHAR`, `HEX` for binary), so the
//! bytes round-trip exactly on reload (same engine) and the sink only has to
//! `UNHEX` the binary columns back. Fields are tab-separated, `\N` is NULL,
//! escaping is MySQL's `FIELDS ESCAPED BY '\\'` dialect.
//!
//! Staging mirrors the source column types (`native_ddl`) + primary key; finalize
//! swaps it in atomically (`RENAME TABLE`) for replace, or `INSERT … SELECT` for
//! append. Incremental state lives in `_apitap_state`, upserted in the same
//! statement family as the other sinks.
//!
//! Both scratch tables — staging and the `__apitap_old` slot the swap parks the
//! outgoing table in — carry THIS run's token in their names (see
//! [`crate::naming::RunId`]). A run can therefore only publish an object it
//! minted itself, which is what makes two concurrent runs of one destination
//! safe. MySQL does have advisory locks, and they were deliberately not used:
//! ClickHouse, BigQuery and the object stores have none, and one mechanism that
//! works on every destination beats a different one per engine. `prepare` no
//! longer drops anything on sight either — it lists what is there, reaps
//! orphans by age and refuses live peers that cannot coexist.

use crate::dialect::mysql::{is_binary_udt, my_ident};
use crate::error::{Error, Result};
use crate::pipe;
use crate::plan::{Delivered, DestState, Lane, TablePlan, WireFormat};
use crate::sink::{FinishMarked, Loader, Msg};
use crate::Mode;
use bytes::Bytes;
use futures::channel::mpsc;
use futures::SinkExt;
use mysql_async::prelude::Queryable;
use mysql_async::InfileData;
use mysql_async::{Opts, OptsBuilder, Pool, SslOpts};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

type Registry = Arc<Mutex<HashMap<u64, InfileData>>>;

/// Escape a string as a MySQL SQL single-quoted literal body (no surrounding
/// quotes). Only used for the tiny state-row writes, never the bulk path.
pub(crate) fn sql_lit(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "''")
}

pub(crate) struct MySqlSink {
    pool: Pool,
    registry: Registry,
    /// Shared with every sink on this pool: LOAD DATA stream ids must be unique
    /// POOL-wide — two sinks with their own counters would both hand out id 0 and
    /// collide in the registry.
    next_id: Arc<AtomicU64>,
    db: String,
    /// See [`MySqlShared::tls_hint`].
    tls_hint: Option<Arc<str>>,
    bare: String,
    staging: String,
    /// Where `finalize`'s first RENAME parks the outgoing table. Per-run like
    /// staging is: a fixed name here was the other half of the same defect —
    /// two replaces of one table raced for one `__apitap_old` slot, and the
    /// pre-drop that papered over it could delete a live peer's outgoing table.
    old: String,
    /// This run's announcement on this table, from `prepare` until the staging
    /// it protects exists (or the run ends first). See `crate::guard`.
    announced: Mutex<Option<crate::guard::Announced>>,
    /// This run's identity — it is IN both artifact names above, and it is what
    /// `prepare` compares a live peer's leftovers against.
    run: crate::naming::RunId,
    /// (column name, is_binary) for the LOAD DATA column list.
    cols: Vec<(String, bool)>,
    /// Incremental context, set in dest_state.
    source_id: Option<String>,
    cursor_col: Option<String>,
    mode_str: &'static str,
}

/// The per-destination resources a multi-table run builds ONCE: the pool (whose
/// global INFILE handler owns the registry), the registry itself, the pool-wide
/// stream-id counter, and the URL's database.
#[derive(Clone)]

pub(crate) struct MySqlShared {
    pool: Pool,
    registry: Registry,
    next_id: Arc<AtomicU64>,
    db: String,
    /// Set only when apitap chose TLS because the URL said nothing and the host
    /// is not loopback. A connect failure then gets this appended, because the
    /// raw driver error for "server speaks no TLS" is unhelpful and the fix
    /// (`?ssl-mode=disabled`) has to be in the message.
    tls_hint: Option<Arc<str>>,
}

/// The `_apitap_state` DDL both MySQL lanes create. `dest_table` and
/// `source_id` are BINARY-collated: under the server's default `_ci`
/// collation `Orders` and `orders` — two tables where lower_case_table_names
/// is 0 — shared one state row, and one resumed from the other's watermark
/// (P2, MySQL state collation).
pub(crate) fn state_table_ddl(fq: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {fq} (\
            dest_table VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, \
            source_id VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, \
            cursor_col VARCHAR(255), \
            watermark VARCHAR(255), \
            mode VARCHAR(16), \
            last_rows BIGINT, \
            synced_at DATETIME(6), \
            PRIMARY KEY (dest_table, source_id)\
         ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
    )
}

/// How many of a state table's key columns are not binary-collated yet (a
/// table an older release created).
pub(crate) fn state_collation_probe(db: &str) -> String {
    format!(
        "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = '{}' \
         AND table_name = '_apitap_state' AND column_name IN ('dest_table', 'source_id') \
         AND collation_name <> 'utf8mb4_bin'",
        sql_lit(db)
    )
}

/// The one-time conversion of such a table. Safe on existing rows: the old
/// `_ci` primary key already forbade two rows equal under it, so none can
/// collide under the binary collation.
pub(crate) fn state_collation_fix(fq: &str) -> String {
    format!(
        "ALTER TABLE {fq} \
         MODIFY dest_table VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, \
         MODIFY source_id VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL"
    )
}

/// B289: strip display widths `(N)` from MySQL/MariaDB integer `COLUMN_TYPE`
/// spellings (and canonical `year(4)` only) while preserving `unsigned`,
/// `zerofill`, `year(2)`, and all length/precision parameters on other types
/// (`varchar(N)`, `decimal(P,S)`, `char(N)`, `bit(N)`, etc.).
///
/// Behavior for types where MySQL 8 still keeps display width:
/// - `tinyint(1)`: stripped to `tinyint` (identical 1-byte `-128..127` storage;
///   `unsigned` remains distinct, so signed vs unsigned is never conflated).
/// - `zerofill`: display width is stripped while `unsigned` and `zerofill`
///   modifiers are preserved (`int(5) unsigned zerofill` -> `int unsigned zerofill`),
///   keeping `zerofill` distinct from plain `int unsigned` and `int`.
/// B311: Lowercase SQL type keywords and modifiers outside single-quoted literals
/// while preserving exact character casing inside single quotes (for `enum(...)`
/// and `set(...)` member lists, respecting both `''` doubled quotes and `\` escapes).
fn lowercase_outside_single_quotes(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.trim().chars().peekable();
    let mut in_quote = false;
    while let Some(c) = chars.next() {
        if !in_quote {
            if c == '\'' {
                in_quote = true;
                out.push('\'');
            } else {
                out.push(c.to_ascii_lowercase());
            }
        } else if c == '\\' {
            out.push('\\');
            if let Some(esc) = chars.next() {
                out.push(esc);
            }
        } else if c == '\'' {
            out.push('\'');
            if chars.peek() == Some(&'\'') {
                out.push(chars.next().unwrap());
            } else {
                in_quote = false;
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// - `year`: only `year(4)` is stripped to `year`; `year(2)` is preserved
///   verbatim because MariaDB still allows creating `year(2)` with 2-digit
///   truncation (e.g. 1950 -> 50).
/// - `enum(...)` / `set(...)` (B311): type keywords outside quotes are
///   lowercased, while member literals inside single quotes keep exact case.
pub(crate) fn normalize_mysql_column_type(ty: &str) -> String {
    let lower = lowercase_outside_single_quotes(ty);
    let split_at = lower
        .find(|c: char| c == '(' || c.is_ascii_whitespace())
        .unwrap_or(lower.len());
    let base = &lower[..split_at];
    if !matches!(
        base,
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" | "year"
    ) {
        return lower;
    }
    let rest = &lower[split_at..];
    let after_width = if let Some(inner_and_tail) = rest.strip_prefix('(') {
        let Some(close) = inner_and_tail.find(')') else {
            return lower;
        };
        let digits = &inner_and_tail[..close];
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return lower;
        }
        if base == "year" && digits != "4" {
            return lower;
        }
        let tail = &inner_and_tail[close + 1..];
        if !tail.is_empty() && !tail.starts_with(|c: char| c.is_ascii_whitespace()) {
            return lower;
        }
        tail
    } else {
        rest
    };
    let mut out = String::with_capacity(lower.len());
    out.push_str(base);
    for tok in after_width.split_ascii_whitespace() {
        out.push(' ');
        out.push_str(tok);
    }
    out
}

/// B289: whether an existing destination MySQL/MariaDB `COLUMN_TYPE` is
/// schema-compatible with the source/staged `COLUMN_TYPE`.
///
/// Strips display widths on `tinyint`, `smallint`, `mediumint`, `int`, `bigint`,
/// and canonical `year(4)` on both sides, and accepts destination `longtext`
/// for source `json` ONLY when the destination server is MariaDB AND the
/// destination column charset is `utf8mb4`. Plain `longtext` at the source vs
/// `json` at a MySQL destination is still rejected.
pub(crate) fn mysql_column_types_compatible(
    dest_ty: &str,
    dest_charset: Option<&str>,
    src_ty: &str,
    dest_is_mariadb: bool,
) -> bool {
    let d = normalize_mysql_column_type(dest_ty);
    let s = normalize_mysql_column_type(src_ty);
    if d == s {
        return true;
    }
    dest_is_mariadb
        && d == "longtext"
        && s == "json"
        && dest_charset.is_some_and(|cs| cs.trim().eq_ignore_ascii_case("utf8mb4"))
}

fn needs_mariadb_json_check(
    dest_ty: &str,
    dest_charset: Option<&str>,
    src_ty: &str,
) -> bool {
    dest_ty.trim().eq_ignore_ascii_case("longtext")
        && src_ty.trim().eq_ignore_ascii_case("json")
        && dest_charset.is_some_and(|cs| cs.trim().eq_ignore_ascii_case("utf8mb4"))
}

fn is_legacy_mediumtext_widening(dest_ty: &str, staged_ty: &str) -> bool {
    dest_ty.trim().eq_ignore_ascii_case("mediumtext")
        && staged_ty.trim().eq_ignore_ascii_case("longtext")
}

/// A COUNT(*) answer as a number. Each was `.parse().ok().unwrap_or(0)`, so
/// a damaged answer read as 0: "no state table", "no sibling" — the fan-in
/// refusal bypassed (P2, T8). An answer that is not a number fails the run.
fn count_of(v: Option<String>) -> Result<u64> {
    let v = v.ok_or_else(|| Error::Transfer("mysql: COUNT(*) returned no row".into()))?;
    v.trim()
        .parse::<u64>()
        .map_err(|e| Error::Transfer(format!("mysql: COUNT(*) answered {v:?}: {e}")))
}

/// Whether a key column's DDL type is one MySQL cannot index whole: a TEXT
/// or BLOB (any size) or JSON part, or a VARCHAR past InnoDB's 3072-byte
/// key cap in its character set: 768 characters in utf8mb4 (the default),
/// 1024 in utf8mb3, 3072 in latin1. Case-insensitive: a mysql -> mysql type
/// is the source's own lowercase `varchar(1000)` (P2). Charset-aware: read as
/// utf8mb4, a source's indexed latin1 `varchar(1000)` key was refused on
/// every replace and bootstrap (deep review 2, N25).
fn pk_unindexable(ty: &str) -> bool {
    let up = ty.trim().to_ascii_uppercase();
    let head = up
        .split(|c: char| c == '(' || c == ' ')
        .next()
        .unwrap_or("");
    let varchar_w: Option<u32> = up
        .strip_prefix("VARCHAR(")
        .and_then(|r| r.split(')').next())
        .and_then(|n| n.trim().parse().ok());
    matches!(
        head,
        "TINYTEXT"
            | "TEXT"
            | "MEDIUMTEXT"
            | "LONGTEXT"
            | "TINYBLOB"
            | "BLOB"
            | "MEDIUMBLOB"
            | "LONGBLOB"
            | "JSON"
    ) || varchar_w.is_some_and(|n| n > 3072 / charset_width(&up))
}

/// Bytes per character of the `CHARACTER SET` a DDL type names (upper case),
/// for the key-length cap; none named reads as utf8mb4.
fn charset_width(up: &str) -> u32 {
    let cs = up
        .split_once("CHARACTER SET ")
        .and_then(|(_, r)| r.split_whitespace().next())
        .unwrap_or("UTF8MB4");
    match cs {
        "LATIN1" | "LATIN2" | "ASCII" | "BINARY" | "CP1250" | "CP1251" | "CP1252" => 1,
        "UCS2" => 2,
        "UTF8" | "UTF8MB3" => 3,
        _ => 4,
    }
}

/// The lease store, shared by both lanes — see `crate::lease`.
///
/// InnoDB, not `ENGINE=MEMORY` like the lock: a MEMORY table is emptied by a
/// server restart, and losing every live lease at once would make every running
/// drain look dead to the next scan — the one failure this mechanism must not
/// have. Timestamps are stamped and compared with `UTC_TIMESTAMP(6)`, so no
/// client clock enters the decision.
pub(crate) fn lease_t(db: &str) -> String {
    format!("{}.{}", my_ident(db), my_ident(crate::lease::LEASE_TABLE))
}

async fn ensure_lease_table(pool: &Pool, db: &str) -> Result<()> {
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|e| Error::Transfer(format!("mysql: {e}")))?;
    conn.query_drop(format!(
        "CREATE TABLE IF NOT EXISTS {} (\
           dest_key VARCHAR(320) NOT NULL, \
           token VARCHAR(64) NOT NULL, \
           expires_at DATETIME(6) NOT NULL, \
           collected TINYINT NOT NULL DEFAULT 0, \
           PRIMARY KEY (dest_key, token)) ENGINE=InnoDB",
        lease_t(db)
    ))
    .await
    .map_err(|e| Error::Transfer(format!("lease table: {e}")))
}

pub(crate) async fn lease_open(pool: &Pool, db: &str, keys: &[String], token: &str) -> Result<()> {
    ensure_lease_table(pool, db).await?;
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|e| Error::Transfer(format!("mysql: {e}")))?;
    for k in keys {
        conn.exec_drop(
            format!(
                "INSERT INTO {} (dest_key, token, expires_at) \
                 VALUES (?, ?, UTC_TIMESTAMP(6) + INTERVAL ? SECOND) \
                 ON DUPLICATE KEY UPDATE expires_at = VALUES(expires_at)",
                lease_t(db)
            ),
            (k, token, crate::lease::ttl_secs()),
        )
        .await
        .map_err(|e| Error::Transfer(format!("lease open: {e}")))?;
    }
    Ok(())
}

/// Never blocking. MySQL has no `SKIP LOCKED` on a plain UPDATE, so the lock
/// wait is set to one second and a 1205 timeout is treated as "skip" — a row
/// locked right now is held by this run's OWN apply transaction, which renews it
/// in-transaction. Without that, one member of a group whose window runs long
/// would block the renewal and every OTHER member's lease would expire under a
/// live, healthy group.
/// `innodb_lock_wait_timeout = 1` for this connection, CHECKED: a renewal or
/// claim that silently kept the server default (50 s) would queue behind a
/// live apply's row lock instead of stepping around it.
async fn short_lock_wait(conn: &mut mysql_async::Conn) -> Result<()> {
    conn.query_drop("SET SESSION innodb_lock_wait_timeout = 1")
        .await
        .map_err(|e| Error::Transfer(format!("mysql: SET SESSION innodb_lock_wait_timeout: {e}")))
}

/// Never over a collected row: a renewal that could clear nothing but could
/// extend a collected row's `expires_at` is harmless today, and would not be
/// the day something reads expiry beside the flag.
pub(crate) async fn lease_renew(
    pool: &Pool,
    db: &str,
    keys: &[String],
    token: &str,
) -> Result<u64> {
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|e| Error::Transfer(format!("mysql: {e}")))?;
    short_lock_wait(&mut conn).await?;
    let mut done = 0u64;
    for k in keys {
        match conn
            .exec_drop(
                format!(
                    "UPDATE {} SET expires_at = UTC_TIMESTAMP(6) + INTERVAL ? SECOND \
                     WHERE dest_key = ? AND token = ? AND collected = 0",
                    lease_t(db)
                ),
                (crate::lease::ttl_secs(), k, token),
            )
            .await
        {
            Ok(()) => done += conn.affected_rows(),
            Err(e) if e.to_string().contains("1205") => {}
            Err(e) => return Err(Error::Transfer(format!("lease renew: {e}"))),
        }
    }
    Ok(done)
}

/// This run's keys whose row exists and is not collected. Expiry ignored.
pub(crate) async fn lease_unclaimed(pool: &Pool, db: &str, token: &str) -> Result<Vec<String>> {
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|e| Error::Transfer(format!("mysql: {e}")))?;
    conn.exec(
        format!(
            "SELECT dest_key FROM {} WHERE token = ? AND collected = 0",
            lease_t(db)
        ),
        (token,),
    )
    .await
    .map_err(|e| Error::Transfer(format!("lease read: {e}")))
}

pub(crate) async fn lease_get(
    pool: &Pool,
    db: &str,
    key: &str,
    token: &str,
) -> Result<Option<crate::lease::Lease>> {
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|e| Error::Transfer(format!("mysql: {e}")))?;
    let row: Option<(i64, i8)> = match conn
        .exec_first(
            format!(
                "SELECT TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(6), expires_at), collected \
                 FROM {} WHERE dest_key = ? AND token = ?",
                lease_t(db)
            ),
            (key, token),
        )
        .await
    {
        Ok(r) => r,
        // 1146: no lease store = nothing is leased, never an error.
        Err(mysql_async::Error::Server(e)) if e.code == 1146 => None,
        Err(e) => return Err(Error::Transfer(format!("lease read: {e}"))),
    };
    Ok(row.map(|(expires_in, collected)| crate::lease::Lease {
        expires_in,
        collected: collected != 0,
    }))
}

/// Decided by a READ of the locked row, never by `affected_rows`.
///
/// 0.56.0 claimed with `UPDATE … SET collected = 1 WHERE … (lapsed OR
/// collected = 1)` and read success from `affected_rows` — which counts
/// CHANGED rows, so re-claiming a row that already said 1 reported 0, and a
/// collection that died half way was refused for ever. Now: lock the row
/// (`FOR UPDATE`, 1 s wait), look at it, and decide.
pub(crate) async fn lease_claim(
    pool: &Pool,
    db: &str,
    key: &str,
    token: &str,
) -> Result<crate::guard::Claim> {
    use crate::guard::Claim;
    let mut conn = pool
        .get_conn()
        .await
        .map_err(|e| Error::Transfer(format!("mysql: {e}")))?;
    short_lock_wait(&mut conn).await?;
    let t = lease_t(db);
    conn.query_drop("START TRANSACTION")
        .await
        .map_err(|e| Error::Transfer(format!("lease claim: {e}")))?;
    let row: std::result::Result<Option<(i8, i8)>, mysql_async::Error> = conn
        .exec_first(
            format!(
                "SELECT collected, expires_at <= UTC_TIMESTAMP(6) FROM {t} \
                 WHERE dest_key = ? AND token = ? FOR UPDATE"
            ),
            (key, token),
        )
        .await;
    let (verdict, write) = match row {
        // 1205: the owner holds the row inside an apply — alive, so refuse.
        Err(e) if e.to_string().contains("1205") => (Claim::Refused, false),
        // 1146: no lease store = nothing is leased.
        Err(mysql_async::Error::Server(e)) if e.code == 1146 => (Claim::Absent, false),
        Err(e) => {
            let _ = conn.query_drop("ROLLBACK").await;
            return Err(Error::Transfer(format!("lease claim: {e}")));
        }
        Ok(None) => (Claim::Absent, false),
        Ok(Some((collected, _))) if collected != 0 => (Claim::Taken, false),
        Ok(Some((_, lapsed))) if lapsed != 0 => (Claim::Taken, true),
        Ok(Some(_)) => (Claim::Refused, false),
    };
    if write {
        if let Err(e) = conn
            .exec_drop(
                format!("UPDATE {t} SET collected = 1 WHERE dest_key = ? AND token = ?"),
                (key, token),
            )
            .await
        {
            let _ = conn.query_drop("ROLLBACK").await;
            return Err(Error::Transfer(format!("lease claim: {e}")));
        }
    }
    let end = if verdict == Claim::Taken {
        "COMMIT"
    } else {
        "ROLLBACK"
    };
    conn.query_drop(end)
        .await
        .map_err(|e| Error::Transfer(format!("lease claim: {e}")))?;
    Ok(verdict)
}

pub(crate) async fn lease_close(pool: &Pool, db: &str, key: &str, token: &str) {
    if let Ok(mut conn) = pool.get_conn().await {
        let _ = conn
            .exec_drop(
                format!(
                    "DELETE FROM {} WHERE dest_key = ? AND token = ?",
                    lease_t(db)
                ),
                (key, token),
            )
            .await;
    }
}

/// The guard's view of a MySQL destination: the URL's database, spelled.
///
/// It scans `[Lock, Staging, Old]` in BOTH lanes: `__apitap_old` is where a
/// replace parks the outgoing table between its two RENAMEs, and a run that
/// died there has left a live-looking peer that the CDC lane could not see in
/// 0.56.0 (it scanned the two guarded kinds only).
pub(crate) struct MyGuard {
    shared: MySqlShared,
}

impl MyGuard {
    pub(crate) fn new(shared: MySqlShared) -> Self {
        MyGuard { shared }
    }

    fn fq(&self, table: &str) -> String {
        format!("{}.{}", my_ident(&self.shared.db), my_ident(table))
    }

    async fn exec(&self, sql: &str) -> Result<()> {
        let mut conn = self.shared.conn().await?;
        conn.query_drop(sql)
            .await
            .map_err(|e| Error::Transfer(format!("mysql exec [{sql}]: {e}")))
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for MyGuard {
    fn limit(&self) -> usize {
        crate::naming::MY_IDENT_MAX
    }

    fn dest_label(&self, bare: &str) -> String {
        format!("{}.{bare}", self.shared.db)
    }

    fn scan_kinds(&self) -> &'static [crate::naming::Artifact] {
        use crate::naming::Artifact::*;
        &[Lock, Staging, Old]
    }

    async fn list(
        &self,
        bare: &str,
        kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        // `_` and `%` are LIKE wildcards and every suffix is full of the first.
        // MySQL does not enable backslash escaping under NO_BACKSLASH_ESCAPES,
        // so the escape character is declared explicitly — the same convention
        // `naming::sql_exclusion` uses for this dialect.
        let esc = |v: &str| v.replace('|', "||").replace('_', "|_").replace('%', "|%");
        let mut out = Vec::new();
        let mut conn = self.shared.conn().await?;
        for &a in kinds {
            // The token sits BETWEEN the head and the suffix, so the pattern is
            // head + wildcard + suffix — not a prefix.
            let (head, suffix) =
                crate::naming::artifact_match(bare, a, crate::naming::MY_IDENT_MAX);
            let found: Vec<String> = conn
                .exec(
                    // BASE TABLE only, the way the Postgres scan is
                    // `relkind = 'r'`: every artifact here is a real table, and
                    // a VIEW that happens to match is somebody else's object.
                    "SELECT table_name FROM information_schema.tables \
                     WHERE table_schema = ? AND table_type = 'BASE TABLE' \
                       AND table_name LIKE ? ESCAPE '|'",
                    (
                        self.shared.db.as_str(),
                        format!("{}%{}", esc(&head), esc(suffix)),
                    ),
                )
                .await
                .map_err(|e| Error::Transfer(format!("staging scan: {e}")))?;
            out.extend(found.into_iter().map(crate::guard::Listed::same));
        }
        Ok(out)
    }

    /// MySQL has no zero-column table, so a marker carries one it never reads.
    /// MEMORY, because nothing in it needs to survive a restart. A PRIMARY KEY,
    /// because sql_require_primary_key=ON (the DigitalOcean default) refuses
    /// any table without one — and this marker is the first thing every run
    /// creates, so every MySQL-destination run failed there (MASTER M-52).
    async fn create_marker(&self, raw: &str) -> Result<()> {
        self.exec(&format!(
            "CREATE TABLE IF NOT EXISTS {} (t TINYINT NOT NULL PRIMARY KEY) ENGINE=MEMORY",
            self.fq(raw)
        ))
        .await
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        self.exec(&format!("DROP TABLE IF EXISTS {}", self.fq(raw)))
            .await
    }

    async fn lease_get(&self, key: &str, token: &str) -> Result<Option<crate::lease::Lease>> {
        lease_get(&self.shared.pool, &self.shared.db, key, token).await
    }

    async fn lease_claim(&self, key: &str, token: &str) -> Result<crate::guard::Claim> {
        lease_claim(&self.shared.pool, &self.shared.db, key, token).await
    }

    async fn lease_close(&self, proof: crate::guard::Released) {
        lease_close(&self.shared.pool, &self.shared.db, &proof.key, &proof.token).await
    }
}

/// B341: Maximum bytes per `LOCAL INFILE` wire frame (1 MiB), strictly
/// below default MySQL/MariaDB `max_allowed_packet` so `mysql_async`'s
/// `PlainPacketCodec::encode` never trips `PacketTooLarge` on hex-encoded
/// rows up to or past 4 MiB.
pub(crate) const INFILE_WIRE_SLICE: usize = 1 << 20;

/// Zero-copy, lazy stream that slices a complete `Bytes` buffer into at
/// most `slice_len`-byte `LOCAL INFILE` frames on demand (no bounded
/// channel, no `try_send` panic, no extra copy).
struct SlicedInfileStream {
    rem: Bytes,
    slice_len: usize,
}

impl futures::Stream for SlicedInfileStream {
    type Item = std::io::Result<Bytes>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if self.rem.is_empty() {
            return std::task::Poll::Ready(None);
        }
        let n = self.rem.len().min(self.slice_len);
        std::task::Poll::Ready(Some(Ok(self.rem.split_to(n))))
    }
}

impl MySqlShared {
    pub(crate) fn db(&self) -> &str {
        &self.db
    }

    pub(crate) fn pool(&self) -> &Pool {
        &self.pool
    }

    /// A pooled connection under the same 30 s deadline the sink uses.
    pub(crate) async fn conn(&self) -> Result<mysql_async::Conn> {
        match tokio::time::timeout(std::time::Duration::from_secs(30), self.pool.get_conn()).await {
            Ok(r) => r.map_err(|e| {
                // A server with no TLS now fails HERE, because TLS became the
                // default off-loopback in 0.55.1. The raw mysql_async error
                // for that is unhelpful ("connection closed"), and an
                // unhelpful TLS error is how an operator ends up disabling
                // security wholesale instead of narrowly — so the opt-out is
                // named in the message.
                let hint = self
                    .tls_hint
                    .as_deref()
                    .map(|h| format!(" — {h}"))
                    .unwrap_or_default();
                Error::Transfer(format!("mysql conn: {e}{hint}"))
            }),
            Err(_) => Err(Error::Transfer(
                "mysql connection timed out after 30 s: the server accepted TCP but never \
                 completed the protocol (seen with MySQL 8.4 + older clients; MySQL 8.0 is \
                 known-good). Check the server version and connectivity"
                    .into(),
            )),
        }
    }

    /// Register one fully-rendered LOAD DATA body and return the stream id to
    /// name in `LOAD DATA LOCAL INFILE 'apitap:{id}'`.
    ///
    /// B341: streams `Bytes::from(body)` lazily in at most `INFILE_WIRE_SLICE`
    /// (1 MiB) frames via `SlicedInfileStream` — never pushing multiple slices
    /// into a capacity-2 channel with `try_send`, which would panic above
    /// 2 MiB, and never handing a >1 MiB buffer to `PlainPacketCodec`.
    pub(crate) fn register_infile(&self, body: Vec<u8>) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // The body is COMPLETE at registration, so a clean end of this plain
        // stream is a genuine end-of-file: LOAD DATA commits what it read.
        let data: InfileData = Box::pin(SlicedInfileStream {
            rem: Bytes::from(body),
            slice_len: INFILE_WIRE_SLICE,
        });
        self.registry
            .lock()
            .expect("infile registry")
            .insert(id, data);
        id
    }

    /// Drop a registered stream that was never consumed (LOAD DATA failed
    /// before the server asked for the file).
    pub(crate) fn forget_infile(&self, id: u64) {
        self.registry.lock().expect("infile registry").remove(&id);
    }
}

/// Pull apitap's `ssl-mode=` out of a MySQL URL and translate it.
///
/// mysql_async carries TLS settings in `SslOpts`, not in the URL, and rejects
/// any query parameter it does not recognise — so the mode has to come out of
/// the string before it is parsed, and go back in as options.
///
/// The vocabulary is MySQL's own, matching the source side exactly:
/// `disabled` no TLS; `preferred` is the default and mysql_async has no
/// "encrypt if offered" setting, so it means the same as disabled here and
/// says so; `required` encrypts without verifying; `verify_ca` checks the
/// chain; `verify_identity` checks the chain and the hostname.
fn split_ssl_mode(url: &str) -> Result<(String, Option<SslOpts>, bool)> {
    let parsed =
        reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("mysql url", url, e))?;
    let mut mode: Option<String> = None;
    let kept: Vec<(String, String)> = parsed
        .query_pairs()
        .filter_map(|(k, v)| {
            if k == "ssl-mode" || k == "sslmode" {
                mode = Some(v.to_lowercase().replace('-', "_"));
                None
            } else {
                Some((k.to_string(), v.to_string()))
            }
        })
        .collect();
    let Some(mode) = mode else {
        // No mode in the URL. Until 0.55.1 that meant NO TLS, silently:
        // mysql_async defaults `ssl_opts` to None, so a plain
        // `mysql://user:pw@prod-host/db` put the password and every row on the
        // wire in clear, and nothing said so. A tool that calls itself
        // production-ready cannot have that default.
        //
        // Loopback keeps it — connecting to a database on this machine in clear
        // is a local, deliberate choice, and the bench rig would otherwise need
        // a certificate to run. Everything else gets TLS with full verification,
        // and a server that cannot do TLS fails with a message naming the
        // opt-out (`tls_required_hint`).
        if crate::dialect::mysql::host_is_loopback(url) {
            return Ok((url.to_string(), None, false));
        }
        return Ok((url.to_string(), Some(SslOpts::default()), true));
    };
    let mut clean = parsed.clone();
    clean.set_query(None);
    if !kept.is_empty() {
        clean.query_pairs_mut().extend_pairs(kept);
    }
    let ssl = match mode.as_str() {
        "disabled" => None,
        // mysql_async connects with TLS or without; there is no "try it".
        // Saying so beats silently choosing one of the two.
        "preferred" => {
            return Err(Error::InvalidInput(
                "ssl-mode=preferred is not available for a MySQL DESTINATION — the \
                 client here connects with TLS or without it, with no attempt-and-\
                 fall-back. Choose disabled, required, verify_ca or verify_identity."
                    .into(),
            ))
        }
        "required" => Some(SslOpts::default().with_danger_accept_invalid_certs(true)),
        // Chain only: skip the hostname check, keep the chain check.
        "verify_ca" => Some(SslOpts::default().with_danger_skip_domain_validation(true)),
        "verify_identity" => Some(SslOpts::default()),
        other => {
            return Err(Error::InvalidInput(format!(
                "ssl-mode={other} is not a MySQL ssl mode — use disabled, required, \
                 verify_ca or verify_identity"
            )))
        }
    };
    Ok((clean.to_string(), ssl, false))
}

impl MySqlSink {
    pub(crate) async fn connect(
        url: &str,
        dest_table: &str,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        Ok(Self::bind(Self::shared_pool(url)?, dest_table, run))
    }

    /// Pool + INFILE registry + id counter, built once per destination.
    pub(crate) fn shared_pool(url: &str) -> Result<MySqlShared> {
        // mysql_async does not know the token `ssl-mode` — it wants its own
        // `require_ssl`/`verify_ca`/`verify_identity` — so a URL written the
        // way apitap documents it for SOURCES failed here with "unknown
        // parameter ssl-mode", which reads like a typo rather than a missing
        // feature. The mode is translated instead, so one vocabulary works on
        // both sides of a transfer.
        let (stripped, ssl, tls_defaulted) = split_ssl_mode(url)?;
        let mut opts_builder = OptsBuilder::from_opts(
            Opts::from_url(&stripped)
                .map_err(|e| Error::InvalidInput(format!("mysql url: {e}")))?,
        );
        if let Some(s) = ssl {
            opts_builder = opts_builder.ssl_opts(Some(s));
        }
        let opts: Opts = opts_builder.into();
        let db = opts
            .db_name()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::InvalidInput("mysql url needs a database".into()))?
            .to_string();

        // One global LOCAL INFILE handler for the pool: each loader registers its
        // receiver under a unique id and names it in the LOAD DATA filename, so the
        // handler can hand the right stream back. (A per-connection handler would
        // need the future itself to be Sync, which an mpsc receiver isn't.)
        let registry: Registry = Arc::new(Mutex::new(HashMap::new()));
        let reg = registry.clone();
        let builder = OptsBuilder::from_opts(opts)
            // Every pooled conn runs UTC: the DATETIME text the source emits is
            // wall-as-UTC, and the incremental watermark MAX(ts) must be read in
            // the same frame or a TIMESTAMP cursor skips/duplicates rows.
            .setup(vec!["SET time_zone = '+00:00'".to_string()])
            .local_infile_handler(Some(
                move |file_name: &[u8]| -> futures::future::BoxFuture<
                    'static,
                    std::result::Result<InfileData, mysql_async::LocalInfileError>,
                > {
                    let id: u64 = std::str::from_utf8(file_name)
                        .ok()
                        .and_then(|s| s.strip_prefix("apitap:"))
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(u64::MAX);
                    let rx = reg.lock().expect("infile registry").remove(&id);
                    Box::pin(async move {
                        match rx {
                            Some(rx) => Ok(rx),
                            None => Err(mysql_async::LocalInfileError::OtherError(
                                format!("apitap: no infile stream for id {id}").into(),
                            )),
                        }
                    })
                },
            ));
        Ok(MySqlShared {
            pool: Pool::new(builder),
            registry,
            next_id: Arc::new(AtomicU64::new(0)),
            db,
            tls_hint: tls_defaulted.then(|| crate::dialect::mysql::tls_required_hint(url).into()),
        })
    }

    /// Bind one destination table onto the shared resources.
    pub(crate) fn bind(shared: MySqlShared, dest_table: &str, run: &crate::naming::RunId) -> Self {
        let bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t);
        // The run's token is IN both names, which is what makes it impossible
        // for one run to publish another's work: the swap renames objects only
        // this run could have minted. Before this, every run of a table shared
        // one staging table — A streamed its rows in, B's prepare DROPped it
        // and created a fresh one, and A's RENAME published B's empty table
        // over the destination while returning A's row count.
        Self {
            pool: shared.pool,
            registry: shared.registry,
            next_id: shared.next_id,
            db: shared.db,
            tls_hint: shared.tls_hint,
            staging: crate::naming::artifact_ident_run(
                bare,
                crate::naming::Artifact::Staging,
                crate::naming::MY_IDENT_MAX,
                run,
            ),
            old: crate::naming::artifact_ident_run(
                bare,
                crate::naming::Artifact::Old,
                crate::naming::MY_IDENT_MAX,
                run,
            ),
            announced: Mutex::new(None),
            run: run.clone(),
            bare: bare.to_string(),
            cols: Vec::new(),
            source_id: None,
            cursor_col: None,
            mode_str: "replace",
        }
    }

    /// `mysql_async` puts no overall deadline on its handshake: against an
    /// incompatible server the connection can park in Sleep forever (observed
    /// with MySQL 8.4 before the 0.37 upgrade — the engine hung silently for
    /// 36+ minutes). 30 s is generous for any healthy network; past it, fail
    /// loudly and name the likely cause.
    async fn deadline_conn(&self) -> Result<mysql_async::Conn> {
        match tokio::time::timeout(std::time::Duration::from_secs(30), self.pool.get_conn()).await {
            Ok(r) => r.map_err(|e| {
                // A server with no TLS now fails HERE, because TLS became the
                // default off-loopback in 0.55.1. The raw mysql_async error
                // for that is unhelpful ("connection closed"), and an
                // unhelpful TLS error is how an operator ends up disabling
                // security wholesale instead of narrowly — so the opt-out is
                // named in the message.
                let hint = self
                    .tls_hint
                    .as_deref()
                    .map(|h| format!(" — {h}"))
                    .unwrap_or_default();
                Error::Transfer(format!("mysql conn: {e}{hint}"))
            }),
            Err(_) => Err(Error::Transfer(
                "mysql connection timed out after 30 s: the server accepted TCP but never \
                 completed the protocol (seen with MySQL 8.4 + older clients; MySQL 8.0 is \
                 known-good). Check the server version and connectivity"
                    .into(),
            )),
        }
    }

    fn fq(&self, table: &str) -> String {
        format!("{}.{}", my_ident(&self.db), my_ident(table))
    }

    async fn exec(&self, sql: &str) -> Result<()> {
        let mut conn = self.deadline_conn().await?;
        conn.query_drop(sql)
            .await
            .map_err(|e| Error::Transfer(format!("mysql exec [{sql}]: {e}")))
    }

    /// Delete one dead artifact. `IF EXISTS` because two runs can decide to
    /// reap the same orphan at the same moment, and losing that race is not an
    /// error — the table is gone either way. (`exec` already names the failing
    /// statement, so there is nothing to add to the error here.)
    async fn drop_artifact(&self, name: &str) -> Result<()> {
        self.exec(&format!("DROP TABLE IF EXISTS {}", self.fq(name)))
            .await
    }

    /// This destination as the guard sees it — the same `MySqlShared` the CDC
    /// lane holds, so both read and write the same markers and lease rows.
    fn guard(&self) -> MyGuard {
        MyGuard::new(MySqlShared {
            pool: self.pool.clone(),
            registry: self.registry.clone(),
            next_id: self.next_id.clone(),
            db: self.db.clone(),
            tls_hint: self.tls_hint.clone(),
        })
    }

    /// Take the announcement back, if this run still holds one. Best-effort by
    /// contract: a failure to drop a marker must not fail a finished run, and
    /// what it leaves is a name the next run refuses, saying how to clear it.
    async fn release(&self) {
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if let Err(a) = crate::guard::release_or_exit(&self.guard(), a).await {
                a.abandon();
            }
        }
    }

    /// A replace parks the old table under a run name and drops it — and a
    /// child table's FOREIGN KEY follows the RENAME. The DROP then fails after
    /// the new table is live, the parked table can never go, every later run
    /// is refused over it, and the child silently references the STALE rows
    /// (reproduced, MASTER review M-62). Refused before anything is copied,
    /// like the Postgres sink's dependent-view check.
    async fn refuse_referencing_fks(&self) -> Result<()> {
        let sql = format!(
            "SELECT GROUP_CONCAT(CONCAT(TABLE_NAME, '.', CONSTRAINT_NAME) ORDER BY TABLE_NAME SEPARATOR ', ') \
             FROM information_schema.REFERENTIAL_CONSTRAINTS \
             WHERE UNIQUE_CONSTRAINT_SCHEMA = '{db}' AND REFERENCED_TABLE_NAME = '{t}' \
               AND NOT (CONSTRAINT_SCHEMA = '{db}' AND TABLE_NAME = '{t}')",
            db = sql_lit(&self.db),
            t = sql_lit(&self.bare),
        );
        // NOT unwrap_or_default: "could not check" must not read as "nothing
        // references it" — the failure this moves earlier would come back.
        let Some(fks) = self.scalar(&sql).await? else {
            return Ok(());
        };
        Err(Error::InvalidInput(format!(
            "mode='replace' into {} cannot swap the table: foreign key(s) {fks} reference it, \
             and a swap would leave them pointing at the OLD table (which could then never \
             be dropped). Nothing has been copied yet. Drop the foreign key(s) around the \
             transfer, or use mode='append', which never swaps the table.",
            self.bare
        )))
    }

    /// A replace rebuilds the table from the source's columns and key, and
    /// drops the old one with everything only the old one had: secondary
    /// indexes, triggers, its own foreign keys, AUTO_INCREMENT, column
    /// defaults, partitioning. That happened silently on every run (deep
    /// review 2, N24); the ClickHouse sink refuses the same loss (M-29), and
    /// so does this one now, naming each. The tables apitap creates have none.
    async fn refuse_lossy_replace(&self) -> Result<()> {
        let (db, t) = (sql_lit(&self.db), sql_lit(&self.bare));
        // A server with explicit_defaults_for_timestamp OFF (MariaDB <= 10.9,
        // MySQL 5.7) gives TIMESTAMP columns implicit defaults, on apitap's own
        // staging too: such a default is the server's, not the user's (R11).
        let implicit_ts = self
            .scalar("SELECT IF(@@explicit_defaults_for_timestamp, NULL, 'off')")
            .await?
            .is_some();
        let ts_skip = if implicit_ts {
            " AND DATA_TYPE <> 'timestamp'"
        } else {
            ""
        };
        let probes = [
            (
                "secondary index(es)",
                format!(
                    "SELECT GROUP_CONCAT(DISTINCT INDEX_NAME) FROM information_schema.STATISTICS \
                     WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME = '{t}' AND INDEX_NAME <> 'PRIMARY'"
                ),
            ),
            (
                "trigger(s)",
                format!(
                    "SELECT GROUP_CONCAT(TRIGGER_NAME) FROM information_schema.TRIGGERS \
                     WHERE EVENT_OBJECT_SCHEMA = '{db}' AND EVENT_OBJECT_TABLE = '{t}'"
                ),
            ),
            (
                "foreign key(s)",
                format!(
                    "SELECT GROUP_CONCAT(CONSTRAINT_NAME) FROM information_schema.REFERENTIAL_CONSTRAINTS \
                     WHERE CONSTRAINT_SCHEMA = '{db}' AND TABLE_NAME = '{t}'"
                ),
            ),
            (
                // Not the invisible key apitap adds under sql_require_primary_key,
                // nor the server's own GIPK: both come back on the rebuilt table
                // (R10).
                "AUTO_INCREMENT on",
                format!(
                    "SELECT GROUP_CONCAT(COLUMN_NAME) FROM information_schema.COLUMNS \
                     WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME = '{t}' AND EXTRA LIKE '%auto_increment%' \
                       AND NOT (COLUMN_NAME IN ('{INVISIBLE_KEY}', 'my_row_id') AND EXTRA LIKE '%INVISIBLE%')"
                ),
            ),
            (
                // MariaDB spells "no default" as the string 'NULL'.
                "the DEFAULT of",
                format!(
                    "SELECT GROUP_CONCAT(COLUMN_NAME) FROM information_schema.COLUMNS \
                     WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME = '{t}' \
                       AND COLUMN_DEFAULT IS NOT NULL AND COLUMN_DEFAULT <> 'NULL'{ts_skip}"
                ),
            ),
            (
                "partitioning",
                format!(
                    "SELECT GROUP_CONCAT(DISTINCT PARTITION_METHOD) FROM information_schema.PARTITIONS \
                     WHERE TABLE_SCHEMA = '{db}' AND TABLE_NAME = '{t}' AND PARTITION_NAME IS NOT NULL"
                ),
            ),
        ];
        let mut lost = Vec::new();
        for (what, sql) in probes {
            if let Some(names) = self.scalar(&sql).await? {
                lost.push(format!("{what} {names}"));
            }
        }
        if lost.is_empty() {
            return Ok(());
        }
        Err(Error::InvalidInput(format!(
            "mode='replace' would rebuild {} from the source's columns and key and drop {} \
             with the old table. Nothing has been copied yet. Drop those from the table first, \
             drop the table, or use mode='append' or 'merge', which keep the table",
            self.bare,
            lost.join("; ")
        )))
    }

    /// `sql_require_primary_key` is ON (MySQL 8.0.13+; MariaDB has no such
    /// variable and answers nothing).
    async fn requires_primary_key(&self) -> Result<bool> {
        let mut conn = self.deadline_conn().await?;
        let v: Option<(String, String)> = conn
            .query_first("SHOW VARIABLES LIKE 'sql_require_primary_key'")
            .await
            .map_err(|e| Error::Transfer(format!("mysql sql_require_primary_key: {e}")))?;
        Ok(v.is_some_and(|(_, v)| v.eq_ignore_ascii_case("ON") || v == "1"))
    }

    async fn scalar(&self, sql: &str) -> Result<Option<String>> {
        let mut conn = self.deadline_conn().await?;
        let v: Option<Option<String>> = conn
            .query_first(sql)
            .await
            .map_err(|e| Error::Transfer(format!("mysql query [{sql}]: {e}")))?;
        Ok(v.flatten())
    }

    /// This table's state row for `source_id`, whichever lane wrote it, for
    /// `naming::state_verdict` to judge — no predicate on `mode` or
    /// `cursor_col`. This lane keys the table bare; the CDC lane keys it as it
    /// was handed, which may be `db.table`, so both spellings are read and
    /// this lane's ranks first.
    async fn state_row(&self, source_id: &str) -> Result<Option<crate::naming::StateRow>> {
        let sql = format!(
            "SELECT watermark, cursor_col, mode FROM {} \
             WHERE dest_table IN ('{b}', '{d}.{b}') AND source_id = '{}' \
             ORDER BY (dest_table = '{b}') DESC LIMIT 1",
            self.fq("_apitap_state"),
            sql_lit(source_id),
            b = sql_lit(&self.bare),
            d = sql_lit(&self.db),
        );
        let mut conn = self.deadline_conn().await?;
        let v: Option<(Option<String>, Option<String>, Option<String>)> = conn
            .query_first(sql.as_str())
            .await
            .map_err(|e| Error::Transfer(format!("mysql query [{sql}]: {e}")))?;
        Ok(v.map(|(w, c, m)| crate::naming::StateRow::new(w, c, m)))
    }

    async fn ensure_state_table(&self) -> Result<()> {
        let fq = self.fq("_apitap_state");
        self.exec(&state_table_ddl(&fq)).await?;
        let stale = self
            .scalar(&state_collation_probe(&self.db))
            .await
            .and_then(count_of)?;
        if stale > 0 {
            self.exec(&state_collation_fix(&fq)).await?;
        }
        Ok(())
    }

    async fn write_state(&self, watermark: &str, rows: u64) -> Result<()> {
        let Some(sql) = self.state_upsert_sql(watermark, rows) else {
            return Ok(());
        };
        self.ensure_state_table().await?;
        self.exec(&sql).await
    }

    /// The state-row upsert, or `None` when this run keeps no state.
    fn state_upsert_sql(&self, watermark: &str, rows: u64) -> Option<String> {
        let (Some(source_id), Some(cursor)) = (&self.source_id, &self.cursor_col) else {
            return None;
        };
        Some(format!(
            "INSERT INTO {state} \
               (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
             VALUES ('{dt}','{sid}','{cur}','{wm}','{md}',{rows},UTC_TIMESTAMP(6)) \
             ON DUPLICATE KEY UPDATE cursor_col=VALUES(cursor_col), \
               watermark=VALUES(watermark), mode=VALUES(mode), \
               last_rows=VALUES(last_rows), synced_at=VALUES(synced_at)",
            state = self.fq("_apitap_state"),
            dt = sql_lit(&self.bare),
            sid = sql_lit(source_id),
            cur = sql_lit(cursor),
            wm = sql_lit(watermark),
            md = self.mode_str,
        ))
    }

    /// A drop AFTER the publish: the data is live and its state written, so
    /// a failure (an FK naming the parked table, a lock) is a warning that
    /// names the leftover, never a failed run (MASTER review M-62).
    async fn drop_after_publish(&self, table: &str) {
        if let Err(e) = self
            .exec(&format!("DROP TABLE IF EXISTS {}", self.fq(table)))
            .await
        {
            crate::progress::warn(&format!(
                "mysql: published, but dropping {table} failed ({e}); the next run of this \
                 table will name it — drop it by hand"
            ));
        }
    }
}

/// Declared length of a BOUNDED character type from the source's own DDL
/// spelling (Postgres `format_type`): `character varying(20)` / `character(20)`.
/// Unbounded spellings (`text`, `character varying` with no modifier) → None.
fn bounded_char_len(native: Option<&str>) -> Option<u32> {
    let native = native?;
    let rest = native
        .strip_prefix("character varying(")
        .or_else(|| native.strip_prefix("character("))?;
    rest.strip_suffix(')')?.parse().ok()
}

/// The MySQL type of a bounded source string: Postgres `character(n)` is
/// fixed-width (blank-padded, its trailing spaces never count), so it lands
/// as `CHAR(n)`, which MySQL also stores without the padding and compares
/// the same way; as `VARCHAR(n)` the padding was data, and under a NO PAD
/// collation (MySQL 8's default) `'AIR       ' = 'AIR'` was false.
fn bounded_my_type(native: Option<&str>, n: u32) -> String {
    if n <= 255 && native.is_some_and(|x| x.starts_with("character(")) {
        format!("CHAR({n})")
    } else {
        format!("VARCHAR({n})")
    }
}

/// MySQL column type for a lane delivery when the source has no MySQL DDL to
/// mirror (a non-MySQL source feeding this sink). Only the deliveries a wired
/// route actually produces are mapped; anything new fails loudly here rather
/// than guessing a lossy type.
fn my_type_of(d: &Delivered, col: &str) -> Result<String> {
    Ok(match d {
        Delivered::Int { bytes, unsigned } => {
            let base = match bytes {
                1 => "TINYINT",
                2 => "SMALLINT",
                4 => "INT",
                _ => "BIGINT",
            };
            if *unsigned {
                format!("{base} UNSIGNED")
            } else {
                base.to_string()
            }
        }
        Delivered::Bool => "TINYINT(1)".into(),
        Delivered::Float32 => "FLOAT".into(),
        Delivered::Float64 => "DOUBLE".into(),
        Delivered::Decimal { p, s } if *p > 0 => {
            // MySQL DECIMAL bounds; source-side gates should refuse earlier —
            // this is the belt for any future lane that forgets.
            if *p > 65 || *s > 30 || s > p {
                return Err(Error::Transfer(format!(
                    "mysql sink: DECIMAL({p},{s}) for column {col} exceeds MySQL's \
                     limits (precision ≤ 65, scale ≤ 30, scale ≤ precision) — cast \
                     the column in a source view"
                )));
            }
            format!("DECIMAL({p},{s})")
        }
        Delivered::Date => "DATE".into(),
        // Sessions run UTC (pool setup) — wall-as-UTC round-trips exactly.
        Delivered::DateTime { .. } => "DATETIME(6)".into(),
        Delivered::Json => "JSON".into(),
        Delivered::Uuid => "CHAR(36)".into(),
        // Arrives HEX-encoded; the LOAD DATA column list UNHEXes it back.
        Delivered::Bytes => "LONGBLOB".into(),
        // LONGTEXT (4 GB): the loader session runs sql_mode='' where an
        // over-long value TRUNCATES with only a warning, so the column must be
        // wide enough for anything a source can legally hold — Postgres text
        // reaches 1 GB, past MEDIUMTEXT's 16 MB cliff. Storage cost is a
        // 4-byte vs 3-byte length prefix per value.
        Delivered::Text => "LONGTEXT".into(),
        other => {
            return Err(Error::Transfer(format!(
                "mysql sink: no type mapping for column {col} delivered as {other:?} \
                 from a non-mysql source — open an issue"
            )))
        }
    })
}

fn validate_and_resolve_mysql_types(plan: &TablePlan, lane: &Lane) -> Result<Vec<String>> {
    let mut rejected: Vec<crate::plan::RejectedCol> = Vec::new();
    let mut base_types: Vec<Option<String>> = Vec::with_capacity(plan.cols.len());
    for (c, lc) in plan.cols.iter().zip(lane.cols.iter()) {
        if plan.engine == "mysql" {
            if let Some(native) = &c.native_ddl {
                base_types.push(Some(native.clone()));
                continue;
            }
        }
        match my_type_of(&lc.delivered, &c.name) {
            Ok(t) => base_types.push(Some(t)),
            Err(e) => {
                let limit = match &lc.delivered {
                    Delivered::Decimal { p, .. } if *p > 0 => {
                        "MySQL DECIMAL limit is precision <= 65, scale <= 30, scale <= precision"
                            .to_string()
                    }
                    _ => e.to_string(),
                };
                rejected.push(crate::plan::RejectedCol::cast(
                    c.name.clone(),
                    c.source_type_display(),
                    limit,
                ));
                base_types.push(None);
            }
        }
    }
    // A BOUNDED source string keeps its declared length as VARCHAR(n):
    // it holds exactly what the source enforced and, unlike LONGTEXT, can
    // be a key part. But a VARCHAR counts 4n + 2 bytes against MySQL's
    // 65,535-byte row (utf8mb4), and two varchar(10000) columns, or five
    // varchar(4000), failed the staging CREATE with ERROR 1118 on every
    // run (deep review 2, N23). Keys always keep VARCHAR; the others keep
    // it, in column order, while the row fits, and are LONGTEXT past that
    // (a pointer in the row). Every other column is counted at 16 bytes.
    let mut as_varchar: HashSet<&str> = HashSet::new();
    let mut row_bytes: u64 = 0;
    let mut rest = Vec::new();
    for (c, base_ty) in plan.cols.iter().zip(base_types.iter()) {
        let bounded_len = if plan.engine == "mysql" {
            None
        } else if base_ty.as_deref() == Some("LONGTEXT") {
            bounded_char_len(c.native_ddl.as_deref()).filter(|n| *n <= 16383)
        } else {
            None
        };
        match bounded_len {
            Some(n) if plan.pk_cols.contains(&c.name) => {
                row_bytes += 4 * u64::from(n) + 2;
                as_varchar.insert(c.name.as_str());
            }
            Some(n) => rest.push((c.name.as_str(), n)),
            None => row_bytes += 16,
        }
    }
    for (name, n) in rest {
        if row_bytes + 4 * u64::from(n) + 2 <= 65_535 {
            row_bytes += 4 * u64::from(n) + 2;
            as_varchar.insert(name);
        } else {
            row_bytes += 16;
        }
    }
    let mut types = Vec::with_capacity(plan.cols.len());
    for (c, base_ty) in plan.cols.iter().zip(base_types.into_iter()) {
        let Some(mut ty) = base_ty else {
            continue;
        };
        if plan.engine != "mysql" && as_varchar.contains(c.name.as_str()) {
            if let Some(n) = bounded_char_len(c.native_ddl.as_deref()) {
                ty = bounded_my_type(c.native_ddl.as_deref(), n);
            }
        }
        // A LONGTEXT/JSON/LONGBLOB key part is unindexable (MySQL error
        // 1170/3152), and a VARCHAR key part past 768 chars overflows the
        // utf8mb4 3072-byte index cap — refuse all rejected columns at once
        // with the remedy instead of surfacing the raw DDL error.
        if plan.pk_cols.contains(&c.name) && pk_unindexable(&ty) {
            rejected.push(crate::plan::RejectedCol::cast(
                c.name.clone(),
                c.source_type_display(),
                "MySQL cannot index LONGTEXT/JSON/LONGBLOB primary keys (VARCHAR PK max 768 chars under utf8mb4)".to_string(),
            ));
            continue;
        }
        types.push(ty);
    }
    if !rejected.is_empty() {
        let prefix = "MySQL: ";
        return Err(Error::InvalidInput(format!(
            "{prefix}{}",
            crate::plan::format_wire_rejection(&rejected, prefix.chars().count(), "")
        )));
    }
    Ok(types)
}

impl crate::sink::Sink for MySqlSink {
    type Loader = MySqlLoader;

    fn accepts(&self) -> &[WireFormat] {
        &[WireFormat::MyTsv]
    }

    /// profiling.md session 3: 303 MB @ 8 pipes / 1 GB.
    fn pipe_residency(_mode: Mode) -> crate::sink::PipeResidency {
        crate::sink::PipeResidency::STREAMING
    }

    async fn prepare(
        &mut self,
        plan: &TablePlan,
        lane: &Lane,
        _durable: bool,
        mode: Mode,
    ) -> Result<()> {
        if mode == Mode::Replace {
            self.refuse_referencing_fks().await?;
            self.refuse_lossy_replace().await?;
        }
        // Same-engine transfers mirror the source column types verbatim
        // (`native_ddl`) so a swap yields a table identical to the source's;
        // anything else maps the lane's deliveries — same rule as the Postgres
        // sink.
        let mut ddl = Vec::new();
        // A key from another engine keeps that engine's equality: Postgres
        // text compares bytes, and under the server's default `_ci` collation
        // 'abc'/'ABC' (or 'e'/'é') are ONE key — LOAD DATA LOCAL dropped the
        // second row as a duplicate-key warning and the table published short
        // (MASTER M-20). Binary AND no-pad: utf8mb4_bin pads, so 'a' and 'a '
        // would collide instead. MySQL 8 names it utf8mb4_0900_bin, MariaDB
        // utf8mb4_nopad_bin; a server with neither keeps utf8mb4_bin, and the
        // loader's warnings check refuses whatever still collides.
        let key_coll = if plan.engine != "mysql" && !plan.pk_cols.is_empty() {
            self.scalar(
                "SELECT COALESCE(MAX(collation_name), 'utf8mb4_bin') FROM information_schema.collations \
                 WHERE collation_name IN ('utf8mb4_0900_bin', 'utf8mb4_nopad_bin')",
            )
            .await?
            .unwrap_or_else(|| "utf8mb4_bin".to_string())
        } else {
            String::new()
        };
        let types = validate_and_resolve_mysql_types(plan, lane)?;
        for (c, ty) in plan.cols.iter().zip(types.iter()) {
            // A PK column must be NOT NULL — MySQL refuses a nullable key
            // part outright (Postgres implies NOT NULL; here it's explicit).
            let null = if c.nullable && !plan.pk_cols.contains(&c.name) {
                "NULL"
            } else {
                "NOT NULL"
            };
            let coll = if !key_coll.is_empty()
                && plan.pk_cols.contains(&c.name)
                && ty.starts_with("VARCHAR(")
            {
                format!(" COLLATE {key_coll}")
            } else {
                String::new()
            };
            ddl.push(format!("{} {ty}{coll} {null}", my_ident(&c.name)));
        }
        // Cross-vocabulary drift check for append: dest_state can only compare
        // COLUMN_TYPE same-engine, so for a non-mysql plan compare the dest
        // against the exact types THIS run would stage. (mediumtext ≡ longtext:
        // pre-0.13 tables were created MEDIUMTEXT — widening is safe.)
        if mode == Mode::Append && plan.engine != "mysql" {
            let dest: Vec<(String, String, Option<String>)> = {
                let mut conn = self.deadline_conn().await?;
                conn.query_map(
                    format!(
                        "SELECT column_name, column_type, character_set_name FROM information_schema.columns \
                         WHERE table_schema='{}' AND table_name='{}' AND column_name != '{INVISIBLE_KEY}' \
                         ORDER BY ordinal_position",
                        sql_lit(&self.db),
                        sql_lit(&self.bare)
                    ),
                    |(n, t, cs): (String, String, Option<String>)| (n, t, cs),
                )
                .await
                .map_err(|e| Error::Transfer(format!("mysql columns: {e}")))?
            };
            if !dest.is_empty() && dest.len() == types.len() {
                let mut dest_is_mariadb: Option<bool> = None;
                for ((dn, dt, dcs), st) in dest.iter().zip(types.iter()) {
                    if mysql_column_types_compatible(dt, dcs.as_deref(), st, false)
                        || is_legacy_mediumtext_widening(dt, st)
                    {
                        continue;
                    }
                    let is_mariadb = if let Some(v) = dest_is_mariadb {
                        v
                    } else if needs_mariadb_json_check(dt, dcs.as_deref(), st) {
                        let ver = self.scalar("SELECT VERSION()").await?.unwrap_or_default();
                        let m = ver.to_ascii_lowercase().contains("mariadb");
                        dest_is_mariadb = Some(m);
                        m
                    } else {
                        false
                    };
                    if !mysql_column_types_compatible(dt, dcs.as_deref(), st, is_mariadb) {
                        return Err(Error::InvalidInput(format!(
                            "destination column {dn} is {dt} but this run would \
                             stage {st} — the source type changed since bootstrap; \
                             run once with mode='replace' to realign the schema"
                        )));
                    }
                }
            }
        }
        if !plan.pk_cols.is_empty() {
            let pk: Vec<String> = plan.pk_cols.iter().map(|c| my_ident(c)).collect();
            ddl.push(format!("PRIMARY KEY ({})", pk.join(", ")));
        } else if self.requires_primary_key().await? {
            // A key-less source under sql_require_primary_key=ON: an
            // INVISIBLE generated key (MySQL 8.0.23+, what the server's own
            // sql_generate_invisible_primary_key does). LOAD DATA names its
            // columns and `SELECT *` does not see it, so no row changes.
            ddl.push(format!(
                "{} BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY INVISIBLE",
                my_ident(INVISIBLE_KEY)
            ));
        }
        // No blind DROP any more, of staging or of the `__apitap_old` slot.
        // Those two statements WERE the defect: they destroyed whatever objects
        // they found, including a concurrent run's, and this run's RENAME then
        // published the empty replacement over the destination while reporting
        // its own row count.
        //
        // Instead: look at what is there, reap what is dead, refuse what is
        // alive and cannot coexist. Then create a name only this run could have
        // minted — so nothing has to be dropped first, and the CREATE failing
        // would mean a token collision, which is loud rather than destructive.
        // ANNOUNCE, then check — never the other way round. A run proceeds
        // only on a scan taken AFTER its own announcement, so a concurrent
        // pair cannot both miss each other. `pipeline::run` releases the
        // announcement again if anything here fails; see `announce`.
        let a = crate::guard::announce(&self.guard(), &self.bare, &self.run).await?;
        *self.announced.lock().expect("announcement") = Some(a);
        crate::guard::check_peers(
            &self.guard(),
            &self.bare,
            &self.run,
            crate::guard::Mine::DeleteLeftovers,
        )
        .await?;
        self.exec(&format!(
            "CREATE TABLE {} ({}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            self.fq(&self.staging),
            ddl.join(", ")
        ))
        .await?;
        self.cols = plan
            .cols
            .iter()
            .map(|c| (c.name.clone(), is_binary_udt(&c.udt)))
            .collect();
        // The announcement has done its job: staging EXISTS now, and staging is
        // what the scan reads. Dropping the lock here keeps a killed run's
        // leftovers at ONE object rather than two, so the operator's cleanup
        // story is unchanged from 0.55.x — and the run stays continuously
        // visible to a peer, because staging was created before this line.
        self.release().await;
        Ok(())
    }

    async fn loader(&self) -> Result<MySqlLoader> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        // 2-slot channel: a full channel backpressures the source worker while the
        // server digests the load — memory stays bounded.
        let (tx, rx) = mpsc::channel::<Msg<Bytes>>(2);
        // A stream that ends without `Msg::Finish` — the loader was dropped —
        // yields the DROPPED error, so LOAD DATA aborts instead of committing.
        let data: InfileData = Box::pin(FinishMarked::new(rx));
        self.registry
            .lock()
            .expect("infile registry")
            .insert(id, data);

        // Column list: binary columns arrive HEX-encoded and are UNHEXed back.
        // User variables are SYNTHETIC (positional): a column name with a char
        // outside [0-9a-zA-Z$_.] would break an @{name} spelling mid-statement.
        let mut names = Vec::new();
        let mut sets = Vec::new();
        for (i, (name, is_bin)) in self.cols.iter().enumerate() {
            if *is_bin {
                let var = format!("@apitap_{i}");
                names.push(var.clone());
                sets.push(format!("{} = UNHEX({var})", my_ident(name)));
            } else {
                names.push(my_ident(name));
            }
        }
        let set_clause = if sets.is_empty() {
            String::new()
        } else {
            format!(" SET {}", sets.join(", "))
        };
        let load_sql = format!(
            "LOAD DATA LOCAL INFILE 'apitap:{id}' INTO TABLE {staging} \
             CHARACTER SET utf8mb4 \
             FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' \
             LINES TERMINATED BY '\\n' ({cols}){set_clause}",
            staging = self.fq(&self.staging),
            cols = names.join(", "),
        );

        let mut conn = self.deadline_conn().await?;
        // UTC + relaxed integrity for the bulk load (staging carries no FKs anyway).
        // net_read_timeout: the LOAD DATA opens before the source produces,
        // and bytes move only at 4 MiB boundaries, so a slow or selective
        // source (a delta scan over a big table, a rate-limited API) left the
        // server waiting past its 30 s default: "Got timeout reading
        // communication packets" on every run (deep review 2, N22). A client
        // that dies still closes its socket; only a silent one waits this long.
        conn.query_drop(
            "SET time_zone='+00:00', unique_checks=0, foreign_key_checks=0, sql_mode='', \
             net_read_timeout=3600",
        )
        .await
        .map_err(|e| Error::Transfer(format!("mysql loader session: {e}")))?;
        // The server-side abort handle, taken on the connection that will run
        // the LOAD DATA. Needed because closing the stream does NOT abort it
        // (see `MySqlLoader::abort`): without this id an aborted load COMMITS
        // its partial rows into staging.
        //
        // `@@GLOBAL.local_infile` in the same round-trip: MySQL 8.0+ ships it
        // OFF, and the refused LOAD DATA used to leave the producer blocked on
        // a full channel nobody would ever read — a transfer that hung with no
        // error (2026-11-08, lab_my on stock mysql:8.4). Refused here, by name.
        let conn_id: u64 = conn
            .query_first::<u64, _>("SELECT CONNECTION_ID()")
            .await
            .map_err(|e| Error::Transfer(format!("mysql loader connection id: {e}")))?
            .ok_or_else(|| Error::Transfer("mysql loader got no CONNECTION_ID()".into()))?;
        // Asked apart, read as any value: a proxy or a compatible server
        // without the variable (an error) or with it as text is "unknown",
        // and the load goes ahead; only a plain OFF is refused up front.
        let infile: Option<i64> = match conn.query_first::<mysql_async::Row, _>("SELECT @@GLOBAL.local_infile").await {
            Ok(Some(row)) => match row.as_ref(0) {
                Some(mysql_async::Value::Int(i)) => Some(*i),
                Some(mysql_async::Value::UInt(u)) => i64::try_from(*u).ok(),
                Some(mysql_async::Value::Bytes(b)) => match std::str::from_utf8(b).map(|t| t.trim().to_ascii_uppercase()) {
                    Ok(t) if t == "0" || t == "OFF" => Some(0),
                    Ok(t) if t == "1" || t == "ON" => Some(1),
                    _ => None,
                },
                _ => None,
            },
            _ => None,
        };
        if infile == Some(0) {
            self.registry.lock().expect("infile registry").remove(&id);
            return Err(Error::Transfer(LOCAL_INFILE_OFF.into()));
        }

        // The task keeps its connection until finish/abort RELEASES it. It
        // went back to the pool the moment the LOAD DATA ended, so an abort
        // that raced the end could KILL QUERY an id a sibling loader of the
        // same pool was already running its own load on (P2). `true` returns
        // the connection to the pool; `false` (an abort) closes it, so a KILL
        // that landed on it idle cannot reach whoever would take it next.
        let (release, released) = tokio::sync::oneshot::channel::<bool>();
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
        let reg = self.registry.clone();
        let join = pipe::JoinOnce::new(tokio::spawn(async move {
            let r: Result<u64> = async {
                if let Err(e) = conn.query_drop(&load_sql).await {
                    // Refused before the server asked for the file: the
                    // stream is still registered, and the producer would
                    // block on its full channel forever. Dropping it makes
                    // the next `send` fail, and `send` reports THIS error.
                    reg.lock().expect("infile registry").remove(&id);
                    return Err(Error::Transfer(format!("LOAD DATA: {}", infile_remedy(&e.to_string()))));
                }
                let loaded = conn.affected_rows();
                // LOCAL implies IGNORE: a duplicate key (1062), a truncated or
                // clipped value (1265/1264), a bad date (1292) — under the
                // session's sql_mode='' an infinity timestamp becomes 0000-00-00 —
                // are all WARNINGS, the row skipped or changed and the load
                // "successful". Nothing read them, so the table published short or
                // altered, silently (MASTER M-20, M-51). Every one fails the run.
                let warnings = conn.get_warnings();
                if warnings > 0 {
                    let info = conn.info().into_owned();
                    let shown: Vec<(String, u32, String)> = conn
                        .query("SHOW WARNINGS LIMIT 5")
                        .await
                        .unwrap_or_default();
                    let shown = shown
                        .iter()
                        .map(|(l, c, m)| format!("{l} {c}: {m}"))
                        .collect::<Vec<_>>()
                        .join("; ");
                    return Err(Error::Transfer(format!(
                        "LOAD DATA: MySQL raised {warnings} warning(s) ({info}) — rows were dropped \
                         or changed on the way in, so the run is refused: {shown}"
                    )));
                }
                Ok(loaded)
            }
            .await;
            let _ = done_tx.send(());
            if !released.await.unwrap_or(false) {
                let _ = conn.disconnect().await;
            }
            r
        }));
        Ok(MySqlLoader {
            tx,
            join,
            id,
            registry: self.registry.clone(),
            conn_id,
            pool: self.pool.clone(),
            release: Some(release),
            done_rx: Some(done_rx),
        })
    }

    async fn rows_staged(&self, loaded: u64) -> Result<u64> {
        // LOAD DATA's affected_rows is the loaded count, summed across workers.
        Ok(loaded)
    }

    async fn dest_state(
        &mut self,
        plan: &mut TablePlan,
        mode: Mode,
        cursor: &str,
        source_id: &str,
    ) -> Result<DestState> {
        if mode == Mode::Merge {
            return Err(Error::InvalidInput(
                "merge is not supported for MySQL destinations yet — use append".into(),
            ));
        }
        self.source_id = Some(source_id.to_string());
        self.cursor_col = Some(cursor.to_string());
        self.mode_str = "append";
        let exists = self
            .scalar(&format!(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema='{}' AND table_name='{}'",
                sql_lit(&self.db),
                sql_lit(&self.bare)
            ))
            .await
            .and_then(count_of)?
            > 0;
        if !exists {
            return Ok(DestState {
                exists: false,
                watermark: None,
            });
        }
        // Column drift: names AND types must match. A narrowed dest column
        // (e.g. VARCHAR(500)→VARCHAR(20)) would silently truncate under sql_mode=''.
        let dest_cols: Vec<(String, String, Option<String>)> = {
            let mut conn = self.deadline_conn().await?;
            conn.query_map(
                format!(
                    "SELECT column_name, column_type, character_set_name FROM information_schema.columns \
                     WHERE table_schema='{}' AND table_name='{}' AND column_name != '{INVISIBLE_KEY}' \
                     ORDER BY ordinal_position",
                    sql_lit(&self.db),
                    sql_lit(&self.bare)
                ),
                |(n, t, cs): (String, String, Option<String>)| (n, t, cs),
            )
            .await
            .map_err(|e| Error::Transfer(format!("mysql columns: {e}")))?
        };
        // Compare against the source's own COLUMN_TYPE (native_ddl minus any folded
        // CHARACTER SET/COLLATE suffix — the dest reports its effective type).
        let src_cols: Vec<(String, String)> = plan
            .cols
            .iter()
            .map(|c| {
                let ty = c
                    .native_ddl
                    .as_deref()
                    .unwrap_or(&c.udt)
                    .split(" CHARACTER SET ")
                    .next()
                    .unwrap_or(&c.udt)
                    .to_string();
                (c.name.clone(), ty)
            })
            .collect();
        let dest_names: Vec<&String> = dest_cols.iter().map(|(n, _, _)| n).collect();
        let src_names: Vec<&String> = src_cols.iter().map(|(n, _)| n).collect();
        if dest_names != src_names {
            return Err(Error::InvalidInput(format!(
                "destination columns {dest_names:?} don't match the source \
                 {src_names:?} — run once with mode='replace' to realign"
            )));
        }
        // The TYPE comparison only makes sense same-engine: a non-MySQL plan
        // carries its own udt vocabulary ("int8", "timestamptz") while the
        // destination reports COLUMN_TYPE from my_type_of — comparing them
        // failed EVERY github+api incremental run after the first. The name/
        // order check above still catches drift; the types were created from
        // this very plan.
        if plan.engine == "mysql" {
            let mut dest_is_mariadb: Option<bool> = None;
            for ((dn, dt, dcs), (_, st)) in dest_cols.iter().zip(src_cols.iter()) {
                if mysql_column_types_compatible(dt, dcs.as_deref(), st, false) {
                    continue;
                }
                let is_mariadb = if let Some(v) = dest_is_mariadb {
                    v
                } else if needs_mariadb_json_check(dt, dcs.as_deref(), st) {
                    let ver = self.scalar("SELECT VERSION()").await?.unwrap_or_default();
                    let m = ver.to_ascii_lowercase().contains("mariadb");
                    dest_is_mariadb = Some(m);
                    m
                } else {
                    false
                };
                if !mysql_column_types_compatible(dt, dcs.as_deref(), st, is_mariadb) {
                    return Err(Error::InvalidInput(format!(
                        "destination column {dn} is {dt} but the source delivers {st} — \
                         run once with mode='replace' to realign the schema"
                    )));
                }
            }
        }
        // The state table legitimately doesn't exist on the first incremental run —
        // and then no sibling can hold a row either. Every OTHER error must surface:
        // swallowing a query failure here silently degrades to the data max, which
        // is exactly the fan-in skip the guard below refuses.
        let has_state_table = self
            .scalar(&format!(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = '{}' AND table_name = '_apitap_state'",
                sql_lit(&self.db)
            ))
            .await
            .and_then(count_of)?
            > 0;
        // The state row BEFORE the emptiness check, and its whole vocabulary:
        // `naming::cursor_watermark` refuses a drain's row (an LSN is not a
        // cursor value) and another cursor's, whether or not the table has
        // rows. Until 0.57.0 this read took `watermark` alone, after the
        // emptiness return — an append onto a drained table resumed from the
        // LSN as if it were an id, and an emptied one overwrote the drain's
        // state.
        let state_wm = if has_state_table {
            let row = self.state_row(source_id).await?;
            crate::naming::cursor_watermark(&self.bare, cursor, row)?
        } else {
            None
        };
        // Empty table carries no watermark (TRUNCATE-to-resync must work).
        let n = self
            .scalar(&format!("SELECT COUNT(*) FROM {}", self.fq(&self.bare)))
            .await
            .and_then(count_of)?;
        if n == 0 {
            return Ok(DestState {
                exists: true,
                watermark: None,
            });
        }
        let data_wm = self
            .scalar(&format!(
                "SELECT CAST(MAX({}) AS CHAR) FROM {}",
                my_ident(cursor),
                self.fq(&self.bare)
            ))
            .await?;
        let siblings = if state_wm.is_none() && has_state_table {
            self.scalar(&format!(
                "SELECT COUNT(*) FROM {} WHERE dest_table='{}'",
                self.fq("_apitap_state"),
                sql_lit(&self.bare)
            ))
            .await
            .and_then(count_of)?
                > 0
        } else {
            false
        };
        // The state write lands after the RENAME swap — arbitration is Greatest
        // (see plan::WmArbitration): a crash between them costs a bounded
        // re-read, never a skip.
        // Vocabulary-neutral (the plan may carry Postgres udts): numeric unless
        // the cursor is a temporal spelling — same rule as the ClickHouse sink.
        let numeric = plan
            .cols
            .iter()
            .find(|c| c.name == cursor)
            .map(|c| crate::plan::is_numeric_udt(&c.udt))
            .unwrap_or(false);
        // Append only: a merge's full read upserts by key and lands nothing twice.
        if mode == Mode::Append && state_wm.is_none() && !siblings && data_wm.is_none() {
            return Err(crate::sink::postgres::null_cursor_refusal(
                &self.bare, cursor,
            ));
        }
        let watermark = crate::plan::resolve_watermark(
            state_wm,
            data_wm,
            siblings,
            crate::plan::WmArbitration::Greatest { numeric },
            &self.bare,
            source_id,
        )?;
        Ok(DestState {
            exists: true,
            watermark,
        })
    }

    /// Drop this run's staging table. See [`crate::sink::Sink::discard`].
    async fn release_lock(&self) {
        self.release().await;
    }

    async fn discard(&self) -> Result<()> {
        let r = crate::shutdown::timeout_reserved(std::time::Duration::from_millis(2500), self.drop_artifact(&self.staging)).await.unwrap_or_else(|()| Err(Error::Transfer("discard staging: timed out during shutdown".into())));
        self.release().await;
        r
    }

    async fn finalize(&self, rows: u64, mode: Mode) -> Result<()> {
        let r = self.finalize_inner(rows, mode).await;
        self.release().await;
        r
    }
}

impl MySqlSink {
    async fn finalize_inner(&self, rows: u64, mode: Mode) -> Result<()> {
        if rows == 0 {
            return self
                .exec(&format!("DROP TABLE IF EXISTS {}", self.fq(&self.staging)))
                .await;
        }
        let staged_wm = match &self.cursor_col {
            Some(c) => {
                self.scalar(&format!(
                    "SELECT CAST(MAX({}) AS CHAR) FROM {}",
                    my_ident(c),
                    self.fq(&self.staging)
                ))
                .await?
            }
            None => None,
        };
        match mode {
            Mode::Replace => {
                let exists = self
                    .scalar(&format!(
                        "SELECT COUNT(*) FROM information_schema.tables \
                         WHERE table_schema='{}' AND table_name='{}'",
                        sql_lit(&self.db),
                        sql_lit(&self.bare)
                    ))
                    .await
                    .and_then(count_of)?
                    > 0;
                if exists && crate::naming::flipped_bootstrap(self.run.kind(), mode) {
                    // (R2-2) The destination appeared while this bootstrap
                    // loaded — a concurrent append from another source is
                    // legal fan-in, and the branch below would rename the
                    // table this run never created out of the way and drop
                    // it. Refuse; the re-run reads the new state row.
                    return Err(Error::InvalidInput(crate::naming::lost_first_run(
                        &self.bare, "",
                    )));
                }
                if exists {
                    // Atomic across both tables: readers never see it missing.
                    // Both names carry THIS run's token, so the outgoing table
                    // is parked somewhere no peer can be using and no peer can
                    // drop — which is why `prepare` no longer has to clear the
                    // slot before the swap.
                    self.exec(&format!(
                        "RENAME TABLE {final} TO {old}, {staging} TO {final}",
                        final = self.fq(&self.bare),
                        old = self.fq(&self.old),
                        staging = self.fq(&self.staging),
                    ))
                    .await?;
                } else {
                    self.exec(&format!(
                        "RENAME TABLE {} TO {}",
                        self.fq(&self.staging),
                        self.fq(&self.bare)
                    ))
                    .await?;
                }
                // Replace destroyed every source's rows — clear stale state,
                // under EVERY spelling: the CDC lane keys a table as the run
                // named it (`public.orders`, `bench.orders`), this lane as
                // `orders`, and only the bare one was cleared — the next
                // drain resumed its old position on the replaced table
                // (MASTER M-65). This state table belongs to one database, so
                // any `<x>.orders` in it is this same table.
                self.ensure_state_table().await?;
                self.exec(&format!(
                    "DELETE FROM {} WHERE dest_table = '{b}' OR SUBSTRING_INDEX(dest_table, '.', -1) = '{b}'",
                    self.fq("_apitap_state"),
                    b = sql_lit(&self.bare)
                ))
                .await?;
                if let Some(wm) = &staged_wm {
                    self.write_state(wm, rows).await?;
                }
                // The parked old table goes after the state row: an FK on it
                // (child FKs follow the RENAME) failed the DROP between the
                // publish and the state write (M-62).
                if exists {
                    self.drop_after_publish(&self.old).await;
                }
                Ok(())
            }
            Mode::Append => {
                // The rows and their watermark in ONE transaction: a DROP or a
                // state write failing between them left the rows published
                // with the watermark behind them (M-62). The state table is
                // ensured first — its DDL would commit implicitly.
                let state = staged_wm
                    .as_ref()
                    .and_then(|wm| self.state_upsert_sql(wm, rows));
                if state.is_some() {
                    self.ensure_state_table().await?;
                }
                let mut conn = self.deadline_conn().await?;
                // B312: Mirror CDC (`logbased/dest_my.rs`) — enable
                // STRICT_ALL_TABLES on the publish session so a non-STRICT
                // server cannot silently replace out-of-charset characters
                // (e.g. UTF-8 into a latin1 column -> "???") or truncate values.
                // STRICT_ALL_TABLES alone does not add NO_ZERO_DATE, so
                // '0000-00-00' dates keep working identically to CDC.
                // NO_AUTO_VALUE_ON_ZERO preserves explicit 0 values on
                // AUTO_INCREMENT columns instead of generating new IDs.
                conn.query_drop(APPEND_PUBLISH_SESSION_SQL)
                    .await
                    .map_err(|e| Error::Transfer(format!("mysql append session: {e}")))?;
                let insert = format!(
                    "INSERT INTO {} SELECT * FROM {}",
                    self.fq(&self.bare),
                    self.fq(&self.staging)
                );
                let r = async {
                    conn.query_drop("START TRANSACTION").await?;
                    conn.query_drop(&insert).await?;
                    if let Some(sql) = &state {
                        conn.query_drop(sql).await?;
                    }
                    conn.query_drop("COMMIT").await
                }
                .await;
                if let Err(e) = r {
                    let _ = conn.query_drop("ROLLBACK").await;
                    return Err(Error::Transfer(format!("mysql append publish: {e}")));
                }
                drop(conn);
                self.drop_after_publish(&self.staging).await;
                Ok(())
            }
            Mode::Merge => Err(Error::InvalidInput(
                "merge is not supported for MySQL destinations yet".into(),
            )),
            Mode::LogBased => Err(Error::InvalidInput(
                "log_based is not supported for MySQL destinations yet — CDC \
                 deltas need the merge apply path, which MySQL destinations \
                 don't have; use a postgres destination"
                    .into(),
            )),
        }
    }
}

pub(crate) struct MySqlLoader {
    tx: mpsc::Sender<Msg<Bytes>>,
    /// The LOAD DATA task, joined ONCE (`pipe::JoinOnce`): `finish` and `abort`
    /// are mutually exclusive, and a second poll of a finished handle panics.
    join: pipe::JoinOnce<Result<u64>>,
    id: u64,
    registry: Registry,
    /// This load's `CONNECTION_ID()`, taken before the LOAD DATA starts. The
    /// only handle that can stop the load SERVER-side — see `abort`.
    conn_id: u64,
    /// Where the KILL is issued from: this loader's connection is busy
    /// streaming the file, so it cannot be the one to kill it.
    pool: Pool,
    /// Lets the load task drop its connection: `true` back to the pool,
    /// `false` closed (see `loader`). Until then `conn_id` is ours.
    release: Option<tokio::sync::oneshot::Sender<bool>>,
    /// Signaled right before the load task parks on `released.await`.
    done_rx: Option<tokio::sync::oneshot::Receiver<()>>,
}

/// How long `abort` waits to have a pooled connection issue the KILL. An abort
/// must never become a hang — the channel close is what stops the client's side,
/// the KILL is what stops the server's, and one without the other is survivable.
const KILL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Why a LOAD DATA LOCAL is refused on a stock MySQL 8.0+, and the fix.
pub(crate) const LOCAL_INFILE_OFF: &str = "the MySQL destination has local_infile=OFF (the MySQL 8.0+ \
     default), and apitap loads with LOAD DATA LOCAL INFILE. Turn it on with \
     `SET PERSIST local_infile = 1` (or `local_infile=1` under [mysqld]) as an admin";

/// A server error, with the remedy when it is the local_infile refusal
/// (3948 "Loading local data is disabled", 1148 on older servers).
pub(crate) fn infile_remedy(e: &str) -> String {
    let l = e.to_ascii_lowercase();
    if l.contains("local data is disabled") || l.contains("error 3948") || l.contains("error 1148") {
        format!("{e} — {LOCAL_INFILE_OFF}")
    } else {
        e.to_string()
    }
}

/// B312: Session settings for the Append publish transaction (`INSERT INTO final SELECT * FROM
/// staging`), mirroring CDC (`logbased/dest_my.rs`): enforces `STRICT_ALL_TABLES` without adding
/// `NO_ZERO_DATE` / `NO_ZERO_IN_DATE` so zero dates (`0000-00-00`) behave identically, and adds
/// `NO_AUTO_VALUE_ON_ZERO` so explicit `0` values on `AUTO_INCREMENT` columns are preserved rather
/// than replaced with generated IDs.
const APPEND_PUBLISH_SESSION_SQL: &str =
    "SET time_zone='+00:00', sql_mode='STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO'";

/// The invisible key a key-less staging table gets under
/// sql_require_primary_key=ON (MASTER M-52). Never part of a plan's columns.
const INVISIBLE_KEY: &str = "_apitap_rowid";

impl MySqlLoader {
    /// `KILL QUERY <this load's CONNECTION_ID()>` from another connection.
    ///
    /// `KILL QUERY`, not `KILL`: the statement is interrupted and its InnoDB
    /// transaction rolled back, while the connection itself stays healthy for
    /// the pool. `KILL` would take the whole connection down and hand the pool a
    /// corpse it might hand to the next statement.
    ///
    /// Failure is tolerated and reported, never fatal: without it the client-side
    /// close still runs (the 0.57.0 behaviour, which commits a partial file), so
    /// the best effort is strictly better than none and a bounded wait is
    /// strictly better than an abort that hangs.
    async fn kill_statement(&self) -> std::result::Result<(), String> {
        let limit = if crate::shutdown::process_exit_requested() { crate::shutdown::exit_remaining_reserved(std::time::Duration::from_millis(1500), crate::shutdown::EXIT_MARKER_RESERVE) } else { KILL_TIMEOUT };
        if limit.is_zero() { return Err("exit budget exhausted".into()); }
        let sql = format!("KILL QUERY {}", self.conn_id);
        let fut = async {
            let mut conn = self.pool.get_conn().await.map_err(|e| e.to_string())?;
            conn.query_drop(sql).await.map_err(|e| e.to_string())
        };
        match tokio::time::timeout(limit, fut).await {
            Ok(r) => r,
            Err(_) => Err(format!("no answer in {}ms", limit.as_millis())),
        }
    }
}

impl MySqlLoader {
    /// The error of a load that ended under us (refused, killed, a lost
    /// connection), not "stream closed". The task waits to be released
    /// before it ends: released here first (closed, not pooled), or the join
    /// waits on it forever.
    async fn ended(&mut self) -> Error {
        if let Some(r) = self.release.take() {
            let _ = r.send(false);
        }
        match self.join.join().await {
            Some(Ok(Err(e))) => e,
            Some(Err(e)) => Error::Transfer(format!("mysql loader join: {e}")),
            _ => Error::Transfer("mysql LOAD DATA stream closed early".into()),
        }
    }
}

impl Loader for MySqlLoader {
    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        let mut rem = Bytes::from(buf);
        while !rem.is_empty() {
            let n = rem.len().min(INFILE_WIRE_SLICE);
            let chunk = rem.split_to(n);
            let sent = crate::shutdown::race_exit(self.tx.send(Msg::Buf(chunk))).await.map_err(|()| crate::pipeline::bootstrap_exit_error())?;
            if sent.is_err() {
                return Err(self.ended().await);
            }
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<u64> {
        // `Finish` then close: the server sees a clean EOF and LOAD DATA commits.
        // A load that ended first (refused before it read the file) is
        // reported by its own error, as in `send`.
        match crate::shutdown::race_exit(self.tx.send(Msg::Finish)).await {
            Err(()) => return Err(self.abort(crate::pipeline::bootstrap_exit_error()).await),
            Ok(Err(_)) => return Err(self.ended().await),
            Ok(Ok(())) => {}
        }
        self.tx.close_channel();
        if let Some(done_rx) = self.done_rx.take() {
            if crate::shutdown::race_exit(done_rx).await.is_err() {
                return Err(self.abort(crate::pipeline::bootstrap_exit_error()).await);
            }
        }
        if let Some(r) = self.release.take() {
            let _ = r.send(true);
        }
        match self.join.join().await {
            Some(r) => r.map_err(|e| Error::Transfer(format!("mysql loader join: {e}")))?,
            None => Err(Error::Transfer(
                "mysql LOAD DATA task had already ended".into(),
            )),
        }
    }

    async fn abort(mut self, cause: Error) -> Error {
        // 0.57.0 said here that closing the channel without `Finish` makes
        // "LOAD DATA abort instead of committing a partial file". That is
        // FALSE for mysql_async 0.37: its local-infile handler breaks on the
        // stream error and then UNCONDITIONALLY writes the terminating empty
        // packet (registry `conn/routines/helpers.rs`, `write_bytes(&[])` after
        // the `break`), so the server holds a syntactically complete file and
        // COMMITS the partial rows into `<table>_<token>__apitap_staging`. The
        // table then survives until `pipeline::run`'s `sink.discard()`, and a
        // failed discard or a process death in that window leaves a committed,
        // live-looking staging artifact.
        //
        // So the server is told to stop while the statement is still in flight:
        // the KILL goes out BEFORE the channel closes, because the close is
        // what makes the handler write the terminating packet. Killing the
        // statement rolls back the load's transaction, so nothing partial is
        // committed, and no connection dies. A commit can only have happened
        // already if the file was closed with bytes still buffered — and those
        // bytes only reach the server after it asked for them, i.e. while the
        // statement is running and the KILL lands.
        //
        // The task holds its connection until released below, so the id is
        // ours whether the load is still running or just ended; an ended
        // task (it errored on its own) needs no KILL.
        let killed = if self.join.is_finished() {
            "the load had already ended".to_string()
        } else {
            match self.kill_statement().await {
                Ok(()) => format!("KILL QUERY {} accepted", self.conn_id),
                Err(e) => format!("KILL QUERY {} NOT accepted: {e}", self.conn_id),
            }
        };
        self.tx.close_channel();
        if let Some(r) = self.release.take() {
            let _ = r.send(false); // closed, not pooled: a KILL may have landed on it
        }
        self.registry
            .lock()
            .expect("infile registry")
            .remove(&self.id);
        let joined = if crate::shutdown::process_exit_requested() {
            self.join.join_or_abort(crate::shutdown::exit_remaining_reserved(std::time::Duration::from_millis(1500), crate::shutdown::EXIT_MARKER_RESERVE)).await
        } else {
            self.join.join().await
        };
        if std::env::var_os("APITAP_DEBUG").is_some() {
            eprintln!("[mysql loader {}] {killed}; join: {joined:?}", self.id);
        }
        cause
    }
}
#[cfg(test)]
mod finish_tests {
    use super::*;

    /// C6: a load that ended before `finish` (refused before it read the
    /// file) reports its own error from `finish`, not "stream closed early".
    #[tokio::test]
    async fn finish_reports_the_load_error_when_the_load_ended_first() {
        let (tx, rx) = mpsc::channel::<Msg<Bytes>>(2);
        drop(rx);
        let (release, released) = tokio::sync::oneshot::channel::<bool>();
        let join = pipe::JoinOnce::new(tokio::spawn(async move {
            let _ = released.await;
            Err::<u64, Error>(Error::Transfer("LOAD DATA: refused for its own reason".into()))
        }));
        let l = MySqlLoader {
            tx,
            join,
            id: 0,
            registry: Arc::new(Mutex::new(HashMap::new())),
            conn_id: 0,
            pool: Pool::new("mysql://u:p@127.0.0.1:1/x"),
            release: Some(release),
            done_rx: None,
        };
        let e = tokio::time::timeout(std::time::Duration::from_secs(5), l.finish()).await.expect("no hang").unwrap_err();
        assert!(e.to_string().contains("refused for its own reason"), "{e}");
    }

    #[tokio::test]
    async fn b341_register_infile_streams_large_body_in_1mib_slices_without_panic() {
        use futures::StreamExt;

        let shared = MySqlSink::shared_pool("mysql://u:p@127.0.0.1:1/x").unwrap();

        // 5.5 MiB body -> 6 frames, each <= 1 MiB, zero panic, byte-exact.
        let total = 5 * INFILE_WIRE_SLICE + (INFILE_WIRE_SLICE / 2);
        let orig: Vec<u8> = (0..total).map(|i| (i.wrapping_mul(31) & 0xFF) as u8).collect();
        let id = shared.register_infile(orig.clone());
        let mut stream = shared
            .registry
            .lock()
            .expect("infile registry")
            .remove(&id)
            .expect("registered stream");
        let mut frames = Vec::new();
        let mut rebuilt = Vec::with_capacity(total);
        while let Some(item) = stream.next().await {
            let chunk = item.expect("slice ok");
            assert!(!chunk.is_empty() && chunk.len() <= INFILE_WIRE_SLICE);
            rebuilt.extend_from_slice(&chunk);
            frames.push(chunk.len());
        }
        assert_eq!(frames.len(), 6, "expected 6 slices for 5.5 MiB, got {frames:?}");
        assert_eq!(rebuilt, orig);

        // Empty body -> 0 frames.
        let id_empty = shared.register_infile(Vec::new());
        let mut empty_stream = shared
            .registry
            .lock()
            .expect("infile registry")
            .remove(&id_empty)
            .expect("empty stream");
        assert!(empty_stream.next().await.is_none());

        // Exact 1 MiB body -> 1 frame.
        let exact = vec![0x42u8; INFILE_WIRE_SLICE];
        let id_exact = shared.register_infile(exact.clone());
        let mut exact_stream = shared
            .registry
            .lock()
            .expect("infile registry")
            .remove(&id_exact)
            .expect("exact stream");
        let first = exact_stream.next().await.expect("one frame").expect("ok");
        assert_eq!(first.as_ref(), exact.as_slice());
        assert!(exact_stream.next().await.is_none());
    }

    #[tokio::test]
    async fn b341_mysql_loader_send_splits_oversized_chunk_into_1mib_frames() {
        use futures::StreamExt;

        let (tx, mut rx) = mpsc::channel::<Msg<Bytes>>(2);
        let (release, _released) = tokio::sync::oneshot::channel::<bool>();
        let join = pipe::JoinOnce::new(tokio::spawn(async move { Ok(0u64) }));
        let mut loader = MySqlLoader {
            tx,
            join,
            id: 0,
            registry: Arc::new(Mutex::new(HashMap::new())),
            conn_id: 0,
            pool: Pool::new("mysql://u:p@127.0.0.1:1/x"),
            release: Some(release),
            done_rx: None,
        };
        let reader = tokio::spawn(async move {
            let mut frames = Vec::new();
            while let Some(msg) = rx.next().await {
                if let Msg::Buf(b) = msg {
                    frames.push(b);
                }
            }
            frames
        });

        let payload = vec![0xABu8; 3 * INFILE_WIRE_SLICE + 123];
        loader.send(payload.clone()).await.unwrap();
        drop(loader);

        let frames = reader.await.unwrap();
        assert_eq!(frames.len(), 4);
        let mut rebuilt = Vec::with_capacity(payload.len());
        for f in &frames {
            assert!(!f.is_empty() && f.len() <= INFILE_WIRE_SLICE);
            rebuilt.extend_from_slice(f);
        }
        assert_eq!(rebuilt, payload);
    }
}

#[cfg(test)]
mod abort_tests {

    /// The local_infile refusal carries its remedy; other errors pass as-is.
    #[test]
    fn local_infile_refusal_names_the_fix() {
        let e = "ERROR 3948 (42000): Loading local data is disabled; this must be enabled on both the client and server sides";
        assert!(super::infile_remedy(e).contains("SET PERSIST local_infile = 1"));
        assert!(super::infile_remedy("ERROR 1148 (42000): The used command is not allowed with this MySQL version").contains("local_infile"));
        assert_eq!(super::infile_remedy("ERROR 1062 (23000): Duplicate entry '1' for key 'PRIMARY'"), "ERROR 1062 (23000): Duplicate entry '1' for key 'PRIMARY'");
    }

    /// P2: TEXT/BLOB keys and wide VARCHARs are caught whatever their case.
    #[test]
    fn unindexable_key_types_are_caught_in_any_case() {
        for t in [
            "varchar(1000)",
            "VARCHAR(769)",
            "longtext",
            "text",
            "TINYTEXT",
            "blob",
            "json",
        ] {
            assert!(super::pk_unindexable(t), "{t}");
        }
        for t in [
            "varchar(255)",
            "VARCHAR(768)",
            "int",
            "bigint unsigned",
            "char(36)",
            // N25: the cap is in bytes, per character set.
            "varchar(1000) CHARACTER SET latin1 COLLATE latin1_swedish_ci",
            "varchar(1024) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci",
        ] {
            assert!(!super::pk_unindexable(t), "{t}");
        }
        assert!(super::pk_unindexable(
            "varchar(1025) CHARACTER SET utf8mb3 COLLATE utf8mb3_general_ci"
        ));
        assert!(super::pk_unindexable(
            "varchar(769) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
        ));
    }

    /// P2/T8: a COUNT answer that is not a number fails, it is not 0.
    #[test]
    fn a_count_answer_must_be_a_number() {
        assert_eq!(super::count_of(Some("3".into())).unwrap(), 3);
        assert!(super::count_of(Some("x".into())).is_err());
        assert!(super::count_of(None).is_err());
    }

    /// The body of `fn <header>`, brace matched with strings stepped over.
    fn fn_body<'a>(src: &'a str, header: &str) -> &'a str {
        let i = src
            .find(header)
            .unwrap_or_else(|| panic!("not found: {header}"));
        let start = i + header.len();
        let b = src.as_bytes();
        let (mut j, mut depth) = (start, 1i32);
        while j < b.len() && depth > 0 {
            match b[j] {
                b'"' => {
                    j += 1;
                    while j < b.len() && b[j] != b'"' {
                        j += if b[j] == b'\\' { 2 } else { 1 };
                    }
                }
                b'{' => depth += 1,
                b'}' => depth -= 1,
                _ => {}
            }
            j += 1;
        }
        &src[start..j.saturating_sub(1)]
    }

    /// The ORDER is the fix. Closing the stream is what makes mysql_async write
    /// the terminating empty packet, so the KILL has to leave with the load still
    /// in flight — after the close it can arrive once the server already holds a
    /// complete file, and the load COMMITS. `KILL QUERY` (not `KILL`) keeps the
    /// connection alive for the pool, and the wait is bounded so an abort cannot
    /// become a hang.
    ///
    /// Hermetic proof of the ORDER is a shape check. The server-side effect is
    /// proven by `e2e_worker_cancel.py my`, which asks the destination server
    /// itself what a load whose client stops early does (the rows are committed),
    /// what `KILL QUERY` mid-load does (nothing is), and then reads the aborted
    /// run's own record of the KILLs it sent.
    #[test]
    fn the_kill_goes_out_before_the_stream_closes() {
        let src = include_str!("mysql.rs");
        let abort = fn_body(src, "async fn abort(mut self, cause: Error) -> Error {");
        let kill = abort
            .find("self.kill_statement().await")
            .expect("abort must stop the statement server-side");
        let close = abort
            .find("self.tx.close_channel()")
            .expect("abort must still close the stream");
        assert!(
            kill < close,
            "the KILL must leave while the load is in flight: {abort}"
        );
        assert!(
            abort.find("self.join.join().await").is_some(),
            "and the loader is still awaited: {abort}"
        );

        let killer = fn_body(
            src,
            "async fn kill_statement(&self) -> std::result::Result<(), String> {",
        );
        assert!(
            killer.contains("KILL QUERY"),
            "statement-level, so the pool keeps a live conn: {killer}"
        );
        assert!(
            killer.contains("self.conn_id"),
            "the load's own CONNECTION_ID(): {killer}"
        );
        assert!(
            killer.contains("self.pool.get_conn()"),
            "issued from another connection: {killer}"
        );
        assert!(killer.contains("timeout("), "bounded: {killer}");

        let open = fn_body(src, "async fn loader(&self) -> Result<MySqlLoader> {");
        assert!(
            open.contains("SELECT CONNECTION_ID()"),
            "the id is taken at open: {open}"
        );
        // P2: the id stays ours until the loader says so — the task holds its
        // connection until released, and an abort closes it instead of pooling it.
        assert!(
            open.contains("released.await"),
            "the task waits to be released: {open}"
        );
        assert!(
            open.contains("conn.disconnect()"),
            "an unpooled close after an abort: {open}"
        );
        let fin = fn_body(src, "async fn finish(mut self) -> Result<u64> {");
        assert!(
            fin.contains("send(true)"),
            "finish pools the connection: {fin}"
        );
        assert!(abort.contains("send(false)"), "abort closes it: {abort}");
    }
}

#[cfg(test)]
mod ssl_default_tests {
    use super::*;

    /// The URL → SslOpts mapping, all four cases.
    ///
    /// This is where E1 actually lives, and it needs a unit test because no rig
    /// can prove it: the bench MySQL binds to 127.0.0.1 only (loopback, so the
    /// new path never runs) and the TLS rig sets `require_secure_transport=ON`
    /// (so a plaintext attempt is refused by the SERVER whichever default
    /// apitap picks — an e2e assertion there cannot tell the two apart, which
    /// a control run against the 0.55.0 wheel demonstrated).
    #[test]
    fn no_ssl_mode_means_tls_off_loopback_and_plaintext_on_it() {
        let ssl_of = |u: &str| split_ssl_mode(u).expect("parses").1.is_some();
        let defaulted = |u: &str| split_ssl_mode(u).expect("parses").2;

        // loopback, nothing said: plaintext, as before. The bench rig and every
        // "database on my laptop" case keep working with no certificate.
        assert!(!ssl_of("mysql://u:p@127.0.0.1:3307/db"));
        assert!(!defaulted("mysql://u:p@127.0.0.1:3307/db"));
        assert!(!ssl_of("mysql://u:p@localhost/db"));

        // remote, nothing said: TLS — this is the behaviour change. Until
        // 0.55.1 this returned None and sent the password in clear.
        assert!(ssl_of("mysql://u:p@prod-host/db"));
        assert!(
            defaulted("mysql://u:p@prod-host/db"),
            "the hint must be attached"
        );
        assert!(ssl_of("mysql://u:p@10.0.0.9/db"), "private is not loopback");

        // remote, explicitly disabled: the operator's choice stands, and
        // `defaulted` is false so no TLS hint is bolted onto an unrelated error.
        assert!(!ssl_of("mysql://u:p@prod-host/db?ssl-mode=disabled"));
        assert!(!defaulted("mysql://u:p@prod-host/db?ssl-mode=disabled"));

        // remote, explicitly required: TLS, and again not a defaulted one.
        assert!(ssl_of("mysql://u:p@prod-host/db?ssl-mode=required"));
        assert!(!defaulted("mysql://u:p@prod-host/db?ssl-mode=required"));
    }
}

#[cfg(test)]
mod char_type_tests {
    #[test]
    fn a_postgres_character_lands_as_char_and_varchar_as_varchar() {
        assert_eq!(super::bounded_my_type(Some("character(10)"), 10), "CHAR(10)");
        assert_eq!(super::bounded_my_type(Some("character varying(10)"), 10), "VARCHAR(10)");
        assert_eq!(super::bounded_my_type(Some("character(300)"), 300), "VARCHAR(300)", "past CHAR's 255");
    }
}

#[cfg(test)]
mod b289_tests {
    use super::*;

    #[test]
    fn b289_unit_mysql_column_type_compatibility() {
        // Display widths stripped for tinyint, smallint, mediumint, int, bigint, year
        assert_eq!(normalize_mysql_column_type("int(11)"), "int");
        assert_eq!(normalize_mysql_column_type("INT"), "int");
        assert_eq!(normalize_mysql_column_type("tinyint(4)"), "tinyint");
        assert_eq!(normalize_mysql_column_type("tinyint(1)"), "tinyint");
        assert_eq!(normalize_mysql_column_type("smallint(6)"), "smallint");
        assert_eq!(normalize_mysql_column_type("mediumint(9)"), "mediumint");
        assert_eq!(normalize_mysql_column_type("bigint(20)"), "bigint");
        assert_eq!(
            normalize_mysql_column_type("bigint(20) unsigned"),
            "bigint unsigned"
        );
        assert_eq!(
            normalize_mysql_column_type("BIGINT  UNSIGNED"),
            "bigint unsigned"
        );
        assert_eq!(normalize_mysql_column_type("year(4)"), "year");
        assert_eq!(normalize_mysql_column_type("year(2)"), "year(2)");
        assert_eq!(
            normalize_mysql_column_type("int(5) unsigned zerofill"),
            "int unsigned zerofill"
        );
        assert_eq!(
            normalize_mysql_column_type("int(10) unsigned zerofill"),
            "int unsigned zerofill"
        );
        // Untouched non-integer / non-digit cases
        assert_eq!(normalize_mysql_column_type("varchar(500)"), "varchar(500)");
        assert_eq!(normalize_mysql_column_type("decimal(10,2)"), "decimal(10,2)");
        assert_eq!(normalize_mysql_column_type("bit(1)"), "bit(1)");
        assert_eq!(normalize_mysql_column_type("int(abc)"), "int(abc)");

        // Cross-version compatible pairs (MySQL 8 <-> MariaDB)
        for (d, s) in [
            ("int(11)", "int"),
            ("int", "int(11)"),
            ("tinyint(4)", "tinyint"),
            ("tinyint(1)", "tinyint"),
            ("tinyint(1)", "tinyint(1)"),
            ("smallint(6)", "smallint"),
            ("mediumint(9)", "mediumint"),
            ("bigint(20)", "bigint"),
            ("bigint(20) unsigned", "bigint unsigned"),
            ("bigint unsigned", "bigint(20) unsigned"),
            ("year(4)", "year"),
            ("year(2)", "year(2)"),
            ("int(5) unsigned zerofill", "int(5) unsigned zerofill"),
            ("int(10) unsigned zerofill", "int(5) unsigned zerofill"),
            ("json", "json"),
            ("longtext", "longtext"),
        ] {
            assert!(
                mysql_column_types_compatible(d, None, s, false),
                "expected compatible (MySQL): dest={d} src={s}"
            );
            assert!(
                mysql_column_types_compatible(d, None, s, true),
                "expected compatible (MariaDB): dest={d} src={s}"
            );
        }

        // JSON -> LONGTEXT allowed ONLY when destination is MariaDB AND charset is utf8mb4
        assert!(mysql_column_types_compatible(
            "longtext",
            Some("utf8mb4"),
            "json",
            true
        ));
        assert!(mysql_column_types_compatible(
            "LONGTEXT",
            Some("UTF8MB4"),
            "JSON",
            true
        ));
        assert!(!mysql_column_types_compatible(
            "longtext",
            Some("latin1"),
            "json",
            true
        ));
        assert!(!mysql_column_types_compatible(
            "longtext",
            Some("utf8mb3"),
            "json",
            true
        ));
        assert!(!mysql_column_types_compatible("longtext", None, "json", true));
        assert!(!mysql_column_types_compatible(
            "longtext",
            Some("utf8mb4"),
            "json",
            false
        ));
        // Plain LONGTEXT at source vs JSON at destination MUST be rejected everywhere
        assert!(!mysql_column_types_compatible("json", None, "longtext", false));
        assert!(!mysql_column_types_compatible("json", None, "longtext", true));

        // Real schema drift MUST be rejected (including year(2) vs year/year(4))
        for (d, s) in [
            ("year(2)", "year"),
            ("year(2)", "year(4)"),
            ("year", "year(2)"),
            ("year(4)", "year(2)"),
            ("varchar(20)", "varchar(500)"),
            ("varchar(500)", "varchar(20)"),
            ("decimal(10,2)", "decimal(12,2)"),
            ("decimal(10,2)", "decimal(10,4)"),
            ("decimal(10,2) unsigned", "decimal(10,2)"),
            ("int(11)", "bigint"),
            ("bigint(20)", "int"),
            ("int(11) unsigned", "int"),
            ("int", "int(11) unsigned"),
            ("bigint(20) unsigned", "bigint"),
            ("tinyint(1) unsigned", "tinyint(1)"),
            ("int(5) unsigned zerofill", "int(5) unsigned"),
            ("int(5) unsigned", "int(5) unsigned zerofill"),
            ("bit(1)", "bit(8)"),
        ] {
            assert!(
                !mysql_column_types_compatible(d, None, s, false),
                "expected rejected (MySQL): dest={d} src={s}"
            );
            assert!(
                !mysql_column_types_compatible(d, None, s, true),
                "expected rejected (MariaDB): dest={d} src={s}"
            );
        }
    }

    /// B289 real-DB proof: Append between MySQL 8 and MariaDB 11.4 (both directions)
    /// across tinyint, tinyint(1), smallint, mediumint, int, bigint, bigint unsigned,
    /// year, zerofill, json, varchar, decimal — initial load + append + resync + append
    /// verifying all column values — plus real schema-drift rejections (including
    /// latin1 longtext destination for json).
    /// Run explicitly with `-- --ignored` and B289_MY8_ADMIN_DSN + B289_MARIA114_ADMIN_DSN.
    #[test]
    #[ignore]
    fn b289_real_append_mysql8_mariadb114_roundtrip_and_rejections() {
        let my8_admin = std::env::var("B289_MY8_ADMIN_DSN")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .expect("B289_MY8_ADMIN_DSN must be set when running ignored B289 real-DB proof");
        let maria_admin = std::env::var("B289_MARIA114_ADMIN_DSN")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .expect("B289_MARIA114_ADMIN_DSN must be set when running ignored B289 real-DB proof");
        std::thread::Builder::new()
            .name("b289-real".into())
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    use mysql_async::prelude::Queryable;

                    let suf = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        % 1_000_000;
                    let my8_db = format!("b289_my8_{suf}");
                    let maria_db = format!("b289_maria_{suf}");

                    let with_db = |base: &str, db: &str| {
                        format!("{}/{db}", base.trim_end_matches('/'))
                    };
                    let my8_pool = mysql_async::Pool::new(my8_admin.as_str());
                    let maria_pool = mysql_async::Pool::new(maria_admin.as_str());
                    {
                        let mut c = my8_pool.get_conn().await.unwrap();
                        c.query_drop(format!("CREATE DATABASE `{my8_db}`")).await.unwrap();
                    }
                    {
                        let mut c = maria_pool.get_conn().await.unwrap();
                        c.query_drop(format!("CREATE DATABASE `{maria_db}`")).await.unwrap();
                    }

                    let my8_dsn = with_db(&my8_admin, &my8_db);
                    let maria_dsn = with_db(&maria_admin, &maria_db);

                    let append_opts = || crate::TransferOptions {
                        mode: Mode::Append,
                        cursor: Some("id".into()),
                        parallel: Some(1),
                        ..Default::default()
                    };
                    let replace_opts = || crate::TransferOptions {
                        mode: Mode::Replace,
                        parallel: Some(1),
                        ..Default::default()
                    };

                    // 1) MySQL 8 -> MariaDB 11.4 and MariaDB 11.4 -> MySQL 8:
                    //    initial load, insert + append, resync (replace), insert + append.
                    for (label, src_pool, dst_pool, src_db, dst_db, src_dsn, dst_dsn) in [
                        ("my8->maria", &my8_pool, &maria_pool, &my8_db, &maria_db, &my8_dsn, &maria_dsn),
                        ("maria->my8", &maria_pool, &my8_pool, &maria_db, &my8_db, &maria_dsn, &my8_dsn),
                    ] {
                        let tbl = format!("items_{}", label.replace("->", "_"));
                        {
                            let mut sc = src_pool.get_conn().await.unwrap();
                            sc.query_drop(format!(
                                "CREATE TABLE `{src_db}`.`{tbl}` (\
                                 id INT PRIMARY KEY, \
                                 t1 TINYINT NOT NULL, \
                                 tb TINYINT(1) NOT NULL, \
                                 sm SMALLINT NOT NULL, \
                                 md MEDIUMINT NOT NULL, \
                                 bg BIGINT NOT NULL, \
                                 bgu BIGINT UNSIGNED NOT NULL, \
                                 yr YEAR NOT NULL, \
                                 zf INT(5) ZEROFILL NOT NULL, \
                                 doc JSON NOT NULL, \
                                 txt VARCHAR(50) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, \
                                 amt DECIMAL(10,2) NOT NULL\
                                )"
                            ))
                            .await
                            .unwrap();
                            sc.query_drop(format!(
                                "INSERT INTO `{src_db}`.`{tbl}` VALUES \
                                 (1, -5, 1, 320, 40000, 9000000000, 18000000000000000000, 2026, 42, '{{\"k\":1}}', 'a', 12.34)"
                            ))
                            .await
                            .unwrap();
                        }

                        // Initial load
                        crate::transfer(src_dsn, dst_dsn, &tbl, &append_opts())
                            .await
                            .unwrap_or_else(|e| panic!("{label}: initial load failed: {e}"));

                        // Insert row 2 -> Append
                        {
                            let mut sc = src_pool.get_conn().await.unwrap();
                            sc.query_drop(format!(
                                "INSERT INTO `{src_db}`.`{tbl}` VALUES \
                                 (2, 7, 0, -12, 50000, -9000000000, 18000000000000000001, 2027, 7, '{{\"k\":2}}', 'b', 56.78)"
                            ))
                            .await
                            .unwrap();
                        }
                        crate::transfer(src_dsn, dst_dsn, &tbl, &append_opts())
                            .await
                            .unwrap_or_else(|e| panic!("{label}: append after initial load failed: {e}"));

                        // Resync (Replace)
                        crate::transfer(src_dsn, dst_dsn, &tbl, &replace_opts())
                            .await
                            .unwrap_or_else(|e| panic!("{label}: resync failed: {e}"));

                        // Insert row 3 -> Append after Resync
                        {
                            let mut sc = src_pool.get_conn().await.unwrap();
                            sc.query_drop(format!(
                                "INSERT INTO `{src_db}`.`{tbl}` VALUES \
                                 (3, 12, 1, 99, 60000, 123456789012, 18000000000000000002, 2028, 999, '{{\"k\":3}}', 'c', 90.12)"
                            ))
                            .await
                            .unwrap();
                        }
                        crate::transfer(src_dsn, dst_dsn, &tbl, &append_opts())
                            .await
                            .unwrap_or_else(|e| panic!("{label}: append after resync failed: {e}"));

                        // Verify EVERY column value across all 3 rows, not just ids!
                        type RowT = (
                            i32,
                            i8,
                            i8,
                            i16,
                            i32,
                            i64,
                            String,
                            String,
                            String,
                            String,
                            String,
                            String,
                        );
                        let mut dc = dst_pool.get_conn().await.unwrap();
                        let rows: Vec<RowT> = dc
                            .query(format!(
                                "SELECT id, t1, tb, sm, md, bg, CAST(bgu AS CHAR), \
                                 CAST(yr AS CHAR), CAST(zf AS CHAR), CAST(doc AS CHAR), \
                                 txt, CAST(amt AS CHAR) FROM `{dst_db}`.`{tbl}` ORDER BY id"
                            ))
                            .await
                            .unwrap();
                        assert_eq!(rows.len(), 3, "{label}: expected 3 rows");
                        let norm_json = |s: &str| {
                            serde_json::from_str::<serde_json::Value>(s).unwrap()
                        };
                        let expected: Vec<RowT> = vec![
                            (
                                1,
                                -5,
                                1,
                                320,
                                40000,
                                9000000000,
                                "18000000000000000000".into(),
                                "2026".into(),
                                "00042".into(),
                                "{\"k\":1}".into(),
                                "a".into(),
                                "12.34".into(),
                            ),
                            (
                                2,
                                7,
                                0,
                                -12,
                                50000,
                                -9000000000,
                                "18000000000000000001".into(),
                                "2027".into(),
                                "00007".into(),
                                "{\"k\":2}".into(),
                                "b".into(),
                                "56.78".into(),
                            ),
                            (
                                3,
                                12,
                                1,
                                99,
                                60000,
                                123456789012,
                                "18000000000000000002".into(),
                                "2028".into(),
                                "00999".into(),
                                "{\"k\":3}".into(),
                                "c".into(),
                                "90.12".into(),
                            ),
                        ];
                        for (got, exp) in rows.iter().zip(expected.iter()) {
                            assert_eq!(got.0, exp.0, "{label}: id mismatch");
                            assert_eq!(got.1, exp.1, "{label}: t1 mismatch");
                            assert_eq!(got.2, exp.2, "{label}: tb mismatch");
                            assert_eq!(got.3, exp.3, "{label}: sm mismatch");
                            assert_eq!(got.4, exp.4, "{label}: md mismatch");
                            assert_eq!(got.5, exp.5, "{label}: bg mismatch");
                            assert_eq!(got.6, exp.6, "{label}: bgu mismatch");
                            assert_eq!(got.7, exp.7, "{label}: yr mismatch");
                            assert_eq!(got.8, exp.8, "{label}: zf mismatch");
                            assert_eq!(
                                norm_json(&got.9),
                                norm_json(&exp.9),
                                "{label}: doc mismatch"
                            );
                            assert_eq!(got.10, exp.10, "{label}: txt mismatch");
                            assert_eq!(got.11, exp.11, "{label}: amt mismatch");
                        }
                    }

                    // 2) Rejections on real servers (MySQL 8 -> MariaDB AND MySQL 8 -> MySQL 8):
                    let rej_cases: Vec<(&str, &str, &str, &mysql_async::Pool, &str, &str)> = vec![
                        (
                            "varchar_narrow",
                            "v VARCHAR(500) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
                            "v VARCHAR(20) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "decimal_prec",
                            "v DECIMAL(10,2)",
                            "v DECIMAL(12,2)",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "decimal_scale",
                            "v DECIMAL(10,2)",
                            "v DECIMAL(10,4)",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "int_vs_bigint",
                            "v INT",
                            "v BIGINT",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "int_vs_unsigned",
                            "v INT",
                            "v INT UNSIGNED",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "bigint_vs_unsigned",
                            "v BIGINT",
                            "v BIGINT UNSIGNED",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "json_to_mariadb_latin1_longtext",
                            "v JSON",
                            "v LONGTEXT CHARACTER SET latin1 COLLATE latin1_swedish_ci",
                            &maria_pool,
                            &maria_db,
                            &maria_dsn,
                        ),
                        (
                            "longtext_to_mysql_json",
                            "v LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
                            "v JSON",
                            &my8_pool,
                            &my8_db,
                            &my8_dsn,
                        ),
                        (
                            "json_to_mysql_longtext",
                            "v JSON",
                            "v LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin",
                            &my8_pool,
                            &my8_db,
                            &my8_dsn,
                        ),
                    ];
                    for (name, src_col, dst_col, dst_pool, dst_db, dst_dsn) in rej_cases {
                        let stbl = format!("rej_src_{name}");
                        let dtbl = format!("rej_dst_{name}");
                        {
                            let mut sc = my8_pool.get_conn().await.unwrap();
                            sc.query_drop(format!(
                                "CREATE TABLE `{my8_db}`.`{stbl}` (id INT PRIMARY KEY, {src_col})"
                            ))
                            .await
                            .unwrap();
                            sc.query_drop(format!(
                                "INSERT INTO `{my8_db}`.`{stbl}` (id) VALUES (1)"
                            ))
                            .await
                            .unwrap();
                        }
                        {
                            let mut dc = dst_pool.get_conn().await.unwrap();
                            dc.query_drop(format!(
                                "CREATE TABLE `{dst_db}`.`{dtbl}` (id INT PRIMARY KEY, {dst_col})"
                            ))
                            .await
                            .unwrap();
                        }
                        let opts = crate::TransferOptions {
                            mode: Mode::Append,
                            cursor: Some("id".into()),
                            dest_table: Some(dtbl.clone()),
                            parallel: Some(1),
                            ..Default::default()
                        };
                        let err = crate::transfer(&my8_dsn, dst_dsn, &stbl, &opts)
                            .await
                            .expect_err(&format!("rejection case {name} must fail"));
                        let msg = err.to_string();
                        assert!(
                            msg.contains("destination column v is"),
                            "rejection case {name} had unexpected error: {msg}"
                        );
                    }

                    // Cleanup
                    {
                        let mut c = my8_pool.get_conn().await.unwrap();
                        let _ = c.query_drop(format!("DROP DATABASE IF EXISTS `{my8_db}`")).await;
                    }
                    {
                        let mut c = maria_pool.get_conn().await.unwrap();
                        let _ = c.query_drop(format!("DROP DATABASE IF EXISTS `{maria_db}`")).await;
                    }
                    let _ = my8_pool.disconnect().await;
                    let _ = maria_pool.disconnect().await;
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn b312_append_publish_session_enables_strict_without_no_zero_date() {
        assert!(
            APPEND_PUBLISH_SESSION_SQL
                .contains("sql_mode='STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO'")
        );
        assert!(APPEND_PUBLISH_SESSION_SQL.contains("NO_AUTO_VALUE_ON_ZERO"));
        assert!(APPEND_PUBLISH_SESSION_SQL.contains("time_zone='+00:00'"));
        assert!(
            !APPEND_PUBLISH_SESSION_SQL.contains("NO_ZERO_DATE")
                && !APPEND_PUBLISH_SESSION_SQL.contains("NO_ZERO_IN_DATE"),
            "STRICT_ALL_TABLES must not add NO_ZERO_DATE so 0000-00-00 matches CDC"
        );
    }

    #[test]
    fn b311_enum_and_set_members_compare_case_sensitively_while_type_name_ignores_case() {
        // Type keyword differs in case, members match -> compatible.
        assert!(mysql_column_types_compatible(
            "enum('A','B')",
            Some("utf8mb4"),
            "ENUM('A','B')",
            false
        ));
        assert!(mysql_column_types_compatible(
            "set('Read','Write')",
            Some("utf8mb4"),
            "SET('Read','Write')",
            true
        ));
        // Members differ only in case -> MUST be rejected (prevents silent "B" -> "b").
        assert!(!mysql_column_types_compatible(
            "enum('a','b')",
            Some("utf8mb4"),
            "enum('A','B')",
            false
        ));
        assert!(!mysql_column_types_compatible(
            "enum('a','b')",
            Some("utf8mb4"),
            "ENUM('A','B')",
            true
        ));
        assert!(!mysql_column_types_compatible(
            "set('read','write')",
            Some("utf8mb4"),
            "set('Read','Write')",
            false
        ));
        // Escaped quotes (`''` and `\'`) and trailing backslash inside member literals.
        assert!(!mysql_column_types_compatible(
            "enum('don''t','OK')",
            Some("utf8mb4"),
            "ENUM('Don''t','OK')",
            false
        ));
        assert!(mysql_column_types_compatible(
            "enum('Don''t','OK')",
            Some("utf8mb4"),
            "ENUM('Don''t','OK')",
            false
        ));
        assert!(!mysql_column_types_compatible(
            "enum('a\\'b','C')",
            Some("utf8mb4"),
            "ENUM('A\\'B','C')",
            false
        ));
        assert!(mysql_column_types_compatible(
            "enum('A\\\\','B')",
            Some("utf8mb4"),
            "ENUM('A\\\\','B')",
            false
        ));
    }

    #[test]
    fn b289_unit_cross_engine_prepare_compatibility() {
        // Non-MySQL staged types (my_type_of output) against MariaDB / MySQL 5.7 COLUMN_TYPE
        for (dest_ty, staged_ty) in [
            ("int(11)", "INT"),
            ("bigint(20)", "BIGINT"),
            ("smallint(6)", "SMALLINT"),
            ("tinyint(1)", "TINYINT(1)"),
            ("tinyint(4)", "TINYINT"),
            ("decimal(10,2)", "DECIMAL(10,2)"),
            ("varchar(20)", "VARCHAR(20)"),
        ] {
            assert!(
                mysql_column_types_compatible(dest_ty, None, staged_ty, false),
                "expected compatible: dest={dest_ty} staged={staged_ty}"
            );
        }
        // Pre-0.13 MEDIUMTEXT destination still allowed for LONGTEXT, never for JSON
        assert!(is_legacy_mediumtext_widening("mediumtext", "LONGTEXT"));
        assert!(!is_legacy_mediumtext_widening("mediumtext", "JSON"));
        assert!(!mysql_column_types_compatible(
            "mediumtext",
            Some("utf8mb4"),
            "JSON",
            true
        ));
        // Postgres jsonb (staged JSON) -> MariaDB longtext allowed ONLY when utf8mb4 on MariaDB
        assert!(mysql_column_types_compatible(
            "longtext",
            Some("utf8mb4"),
            "JSON",
            true
        ));
        assert!(!mysql_column_types_compatible(
            "longtext",
            Some("latin1"),
            "JSON",
            true
        ));
        assert!(!mysql_column_types_compatible("longtext", None, "JSON", true));
        assert!(!mysql_column_types_compatible(
            "longtext",
            Some("utf8mb4"),
            "JSON",
            false
        ));
        // Real source type changes still rejected
        for (dest_ty, staged_ty) in [
            ("int(11)", "BIGINT"),
            ("varchar(20)", "VARCHAR(500)"),
            ("decimal(10,2)", "DECIMAL(10,4)"),
            ("json", "LONGTEXT"),
        ] {
            assert!(
                !mysql_column_types_compatible(dest_ty, None, staged_ty, true),
                "expected rejected: dest={dest_ty} staged={staged_ty}"
            );
            assert!(
                !mysql_column_types_compatible(dest_ty, None, staged_ty, false),
                "expected rejected: dest={dest_ty} staged={staged_ty}"
            );
        }
    }

    /// B289 part 2 real-DB proof: Append from Postgres to MariaDB 11.4 and MySQL 8
    /// covering smallint, int, bigint, jsonb, boolean, numeric, varchar (verifying
    /// every column value across all 3 rows) — plus real source type change rejections
    /// (int->bigint, varchar(20)->varchar(500), numeric(10,2)->numeric(10,4)).
    /// Run explicitly with `-- --ignored` and B289_PG_SRC_DSN + at least one target DSN.
    #[test]
    #[ignore]
    fn b289_real_append_postgres_to_mariadb_and_mysql8() {
        let pg_src = std::env::var("B289_PG_SRC_DSN")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .expect("B289_PG_SRC_DSN must be set when running ignored B289 PG real-DB proof");
        let mut targets: Vec<(&'static str, String)> = Vec::new();
        for (lbl, var) in [
            ("my84", "B289_MY8_ADMIN_DSN"),
            ("maria114", "B289_MARIA114_ADMIN_DSN"),
        ] {
            if let Ok(v) = std::env::var(var) {
                if !v.trim().is_empty() {
                    targets.push((lbl, v));
                }
            }
        }
        assert!(
            !targets.is_empty(),
            "at least one of B289_MY8_ADMIN_DSN / B289_MARIA114_ADMIN_DSN must be set"
        );
        std::thread::Builder::new()
            .name("b289-pg-real".into())
            .stack_size(16 * 1024 * 1024)
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    use mysql_async::prelude::Queryable;
                    use sqlx::Connection;

                    let suf = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap()
                        .as_secs()
                        % 1_000_000;

                    for (eng, admin_dsn) in targets {
                        let dst_db = format!("b289_pg_{eng}_{suf}");
                        let tbl = format!("b289_pg_t_{eng}_{suf}");
                        let dst_dsn = format!("{}/{dst_db}", admin_dsn.trim_end_matches('/'));
                        let dst_pool = mysql_async::Pool::new(admin_dsn.as_str());
                        {
                            let mut c = dst_pool.get_conn().await.unwrap();
                            c.query_drop(format!("CREATE DATABASE `{dst_db}`")).await.unwrap();
                        }
                        {
                            let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                            sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\""))
                                .execute(&mut pg)
                                .await
                                .unwrap();
                            sqlx::query(&format!(
                                "CREATE TABLE public.\"{tbl}\" (\
                                 id INT PRIMARY KEY, \
                                 sm SMALLINT NOT NULL, \
                                 iv INT NOT NULL, \
                                 bg BIGINT NOT NULL, \
                                 jb JSONB NOT NULL, \
                                 flag BOOLEAN NOT NULL, \
                                 amt NUMERIC(10,2) NOT NULL, \
                                 txt VARCHAR(20) NOT NULL\
                                )"
                            ))
                            .execute(&mut pg)
                            .await
                            .unwrap();
                            sqlx::query(&format!(
                                "INSERT INTO public.\"{tbl}\" VALUES \
                                 (1, 7, 100, 9000000001, '{{\"a\":1}}'::jsonb, true, 12.34, 'hello')"
                            ))
                            .execute(&mut pg)
                            .await
                            .unwrap();
                            let _ = pg.close().await;
                        }

                        let append_opts = crate::TransferOptions {
                            mode: Mode::Append,
                            cursor: Some("id".into()),
                            parallel: Some(1),
                            ..Default::default()
                        };
                        let replace_opts = crate::TransferOptions {
                            mode: Mode::Replace,
                            parallel: Some(1),
                            ..Default::default()
                        };

                        // Initial load
                        crate::transfer(&pg_src, &dst_dsn, &format!("public.{tbl}"), &append_opts)
                            .await
                            .unwrap_or_else(|e| panic!("pg->{eng}: initial load failed: {e}"));

                        // Insert row 2 -> Append
                        {
                            let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                            sqlx::query(&format!(
                                "INSERT INTO public.\"{tbl}\" VALUES \
                                 (2, -3, 200, 9000000002, '{{\"a\":2}}'::jsonb, false, 56.78, 'world')"
                            ))
                            .execute(&mut pg)
                            .await
                            .unwrap();
                            let _ = pg.close().await;
                        }
                        crate::transfer(&pg_src, &dst_dsn, &format!("public.{tbl}"), &append_opts)
                            .await
                            .unwrap_or_else(|e| panic!("pg->{eng}: append failed: {e}"));

                        // Resync (Replace) + insert row 3 + Append
                        crate::transfer(&pg_src, &dst_dsn, &format!("public.{tbl}"), &replace_opts)
                            .await
                            .unwrap_or_else(|e| panic!("pg->{eng}: resync failed: {e}"));
                        {
                            let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                            sqlx::query(&format!(
                                "INSERT INTO public.\"{tbl}\" VALUES \
                                 (3, 42, 300, 9000000003, '{{\"a\":3}}'::jsonb, true, 90.12, 'resync')"
                            ))
                            .execute(&mut pg)
                            .await
                            .unwrap();
                            let _ = pg.close().await;
                        }
                        crate::transfer(&pg_src, &dst_dsn, &format!("public.{tbl}"), &append_opts)
                            .await
                            .unwrap_or_else(|e| panic!("pg->{eng}: append after resync failed: {e}"));

                        // Verify EVERY column value across all 3 rows, not just ids!
                        {
                            type PgRowT = (i32, i16, i32, i64, String, i8, String, String);
                            let mut dc = dst_pool.get_conn().await.unwrap();
                            let rows: Vec<PgRowT> = dc
                                .query(format!(
                                    "SELECT id, sm, iv, bg, CAST(jb AS CHAR), flag, \
                                     CAST(amt AS CHAR), txt FROM `{dst_db}`.`{tbl}` ORDER BY id"
                                ))
                                .await
                                .unwrap();
                            assert_eq!(rows.len(), 3, "pg->{eng}: expected 3 rows");
                            let norm_json = |s: &str| {
                                serde_json::from_str::<serde_json::Value>(s).unwrap()
                            };
                            let expected: Vec<PgRowT> = vec![
                                (
                                    1,
                                    7,
                                    100,
                                    9000000001,
                                    "{\"a\":1}".into(),
                                    1,
                                    "12.34".into(),
                                    "hello".into(),
                                ),
                                (
                                    2,
                                    -3,
                                    200,
                                    9000000002,
                                    "{\"a\":2}".into(),
                                    0,
                                    "56.78".into(),
                                    "world".into(),
                                ),
                                (
                                    3,
                                    42,
                                    300,
                                    9000000003,
                                    "{\"a\":3}".into(),
                                    1,
                                    "90.12".into(),
                                    "resync".into(),
                                ),
                            ];
                            for (got, exp) in rows.iter().zip(expected.iter()) {
                                assert_eq!(got.0, exp.0, "pg->{eng}: id mismatch");
                                assert_eq!(got.1, exp.1, "pg->{eng}: sm mismatch");
                                assert_eq!(got.2, exp.2, "pg->{eng}: iv mismatch");
                                assert_eq!(got.3, exp.3, "pg->{eng}: bg mismatch");
                                assert_eq!(
                                    norm_json(&got.4),
                                    norm_json(&exp.4),
                                    "pg->{eng}: jb mismatch"
                                );
                                assert_eq!(got.5, exp.5, "pg->{eng}: flag mismatch");
                                assert_eq!(got.6, exp.6, "pg->{eng}: amt mismatch");
                                assert_eq!(got.7, exp.7, "pg->{eng}: txt mismatch");
                            }
                        }

                        // Real source type changes on the SAME source table MUST be rejected:
                        // (a) int -> bigint
                        // (b) varchar(20) -> varchar(500)
                        // (c) numeric(10,2) -> numeric(10,4)
                        let drift_cases = [
                            (
                                "int_to_bigint",
                                "ALTER COLUMN iv TYPE BIGINT",
                                "ALTER COLUMN iv TYPE INT",
                                "iv",
                            ),
                            (
                                "varchar_widen",
                                "ALTER COLUMN txt TYPE VARCHAR(500)",
                                "ALTER COLUMN txt TYPE VARCHAR(20)",
                                "txt",
                            ),
                            (
                                "numeric_scale",
                                "ALTER COLUMN amt TYPE NUMERIC(10,4)",
                                "ALTER COLUMN amt TYPE NUMERIC(10,2)",
                                "amt",
                            ),
                        ];
                        for (idx, (case_name, alter_sql, revert_sql, bad_col)) in
                            drift_cases.iter().enumerate()
                        {
                            let new_id = 10 + idx as i32;
                            {
                                let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                                sqlx::query(&format!(
                                    "ALTER TABLE public.\"{tbl}\" {alter_sql}"
                                ))
                                .execute(&mut pg)
                                .await
                                .unwrap();
                                sqlx::query(&format!(
                                    "INSERT INTO public.\"{tbl}\" VALUES \
                                     ({new_id}, 1, 400, 9000000004, '{{\"a\":4}}'::jsonb, true, 1.23, 'drift')"
                                ))
                                .execute(&mut pg)
                                .await
                                .unwrap();
                                let _ = pg.close().await;
                            }
                            let err = crate::transfer(
                                &pg_src,
                                &dst_dsn,
                                &format!("public.{tbl}"),
                                &append_opts,
                            )
                            .await
                            .expect_err(&format!(
                                "pg->{eng} drift case {case_name} must be rejected"
                            ));
                            let msg = err.to_string();
                            assert!(
                                msg.contains(&format!("destination column {bad_col} is")),
                                "pg->{eng} drift case {case_name} unexpected error: {msg}"
                            );
                            {
                                let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                                sqlx::query(&format!(
                                    "DELETE FROM public.\"{tbl}\" WHERE id = {new_id}"
                                ))
                                .execute(&mut pg)
                                .await
                                .unwrap();
                                sqlx::query(&format!(
                                    "ALTER TABLE public.\"{tbl}\" {revert_sql}"
                                ))
                                .execute(&mut pg)
                                .await
                                .unwrap();
                                let _ = pg.close().await;
                            }
                        }

                        // Cleanup
                        {
                            let mut c = dst_pool.get_conn().await.unwrap();
                            let _ = c.query_drop(format!("DROP DATABASE IF EXISTS `{dst_db}`")).await;
                        }
                        let _ = dst_pool.disconnect().await;
                        {
                            let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\""))
                                .execute(&mut pg)
                                .await;
                            let _ = pg.close().await;
                        }
                    }
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn mysql_prepare_reports_all_rejected_columns_at_once() {
        let mk = |name: &str, udt: &str, p: Option<i32>, s: Option<i32>, ddl: Option<&str>| {
            crate::plan::ColumnPlan {
                name: name.into(),
                nullable: true,
                int_pk: false,
                native_ddl: ddl.map(str::to_string),
                udt: udt.into(),
                precision: p,
                scale: s,
                base: None,
            }
        };
        let lc = |d: crate::plan::Delivered| crate::plan::LaneCol {
            delivered: d,
            select: "x".into(),
        };
        let ok_plan = crate::plan::TablePlan {
            engine: "postgres",
            cols: vec![
                mk("id", "varchar", None, None, Some("character varying(255)")),
                mk("amt", "numeric", Some(65), Some(30), Some("numeric(65,30)")),
            ],
            cursor: None,
            pk_cols: vec!["id".into()],
            cursor_col: None,
            pg_rel: None,
        };
        let ok_lane = crate::plan::Lane {
            format: crate::plan::WireFormat::MyTsv,
            cols: vec![
                lc(crate::plan::Delivered::Text),
                lc(crate::plan::Delivered::Decimal { p: 65, s: 30 }),
            ],
            raw_frames: false,
            push_where: None,
        };
        assert_eq!(
            super::validate_and_resolve_mysql_types(&ok_plan, &ok_lane).unwrap(),
            vec!["VARCHAR(255)".to_string(), "DECIMAL(65,30)".to_string()]
        );

        let single_plan = crate::plan::TablePlan {
            engine: "postgres",
            cols: vec![mk("d1", "numeric", Some(70), Some(2), Some("numeric(70,2)"))],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let single_lane = crate::plan::Lane {
            format: crate::plan::WireFormat::MyTsv,
            cols: vec![lc(crate::plan::Delivered::Decimal { p: 70, s: 2 })],
            raw_frames: false,
            push_where: None,
        };
        let err_one = super::validate_and_resolve_mysql_types(&single_plan, &single_lane)
            .unwrap_err()
            .to_string();
        assert!(err_one.contains("Columns its wire format can't carry: d1 (numeric(70,2)) — cast them"), "{err_one}");
        assert!(err_one.contains("precision <= 65") && err_one.contains("scale <= 30"), "{err_one}");

        let multi_plan = crate::plan::TablePlan {
            engine: "postgres",
            cols: vec![
                mk("k1", "text", None, None, Some("text")),
                mk("k2", "varchar", None, None, Some("character varying(1000)")),
                mk("d1", "numeric", Some(70), Some(2), Some("numeric(70,2)")),
                mk("d2", "numeric", Some(40), Some(35), Some("numeric(40,35)")),
            ],
            cursor: None,
            pk_cols: vec!["k1".into(), "k2".into()],
            cursor_col: None,
            pg_rel: None,
        };
        let multi_lane = crate::plan::Lane {
            format: crate::plan::WireFormat::MyTsv,
            cols: vec![
                lc(crate::plan::Delivered::Text),
                lc(crate::plan::Delivered::Text),
                lc(crate::plan::Delivered::Decimal { p: 70, s: 2 }),
                lc(crate::plan::Delivered::Decimal { p: 40, s: 35 }),
            ],
            raw_frames: false,
            push_where: None,
        };
        let err_multi = super::validate_and_resolve_mysql_types(&multi_plan, &multi_lane)
            .unwrap_err()
            .to_string();
        assert!(err_multi.contains("Columns its wire format can't carry: d1 (numeric(70,2)), d2 (numeric(40,35)), k1 (text), k2 (character varying(1000)) — cast them"), "{err_multi}");
        assert!(err_multi.contains("LONGTEXT") && err_multi.contains("768"), "{err_multi}");

        // QA #10: MySQL sink PK indexability parity.
        let ok_plan = crate::plan::TablePlan {
            engine: "postgres",
            cols: vec![
                mk("id", "int8", None, None, Some("bigint")),
                mk("k_v768", "varchar", None, None, Some("character varying(768)")),
                mk("body", "text", None, None, Some("text")),
                mk("doc", "jsonb", None, None, Some("jsonb")),
                mk("raw", "bytea", None, None, Some("bytea")),
            ],
            cursor: None,
            pk_cols: vec!["id".into(), "k_v768".into()],
            cursor_col: None,
            pg_rel: None,
        };
        let ok_lane = crate::plan::Lane {
            format: crate::plan::WireFormat::MyTsv,
            cols: vec![
                lc(crate::plan::Delivered::Int { bytes: 8, unsigned: false }),
                lc(crate::plan::Delivered::Text),
                lc(crate::plan::Delivered::Text),
                lc(crate::plan::Delivered::Json),
                lc(crate::plan::Delivered::Bytes),
            ],
            raw_frames: false,
            push_where: None,
        };
        assert!(super::validate_and_resolve_mysql_types(&ok_plan, &ok_lane).is_ok());
        for (col, udt, ddl, del) in [
            ("k_txt", "text", "text", crate::plan::Delivered::Text),
            ("k_json", "jsonb", "jsonb", crate::plan::Delivered::Json),
            ("k_bin", "bytea", "bytea", crate::plan::Delivered::Bytes),
            ("k_v769", "varchar", "character varying(769)", crate::plan::Delivered::Text),
        ] {
            let p = crate::plan::TablePlan {
                engine: "postgres",
                cols: vec![mk(col, udt, None, None, Some(ddl))],
                cursor: None,
                pk_cols: vec![col.into()],
                cursor_col: None,
                pg_rel: None,
            };
            let l = crate::plan::Lane {
                format: crate::plan::WireFormat::MyTsv,
                cols: vec![lc(del)],
                raw_frames: false,
                push_where: None,
            };
            assert!(super::validate_and_resolve_mysql_types(&p, &l).is_err(), "mysql pk {col}");
        }
    }
}
