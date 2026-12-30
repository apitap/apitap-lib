//! Postgres sink: [`PgSink`] — `COPY … FROM STDIN (FORMAT binary)` into a
//! staging table, then the atomic swap (replace) / `INSERT … SELECT` (append) /
//! `ON CONFLICT` upsert (merge). Captures indexes, constraints and grants so a
//! replace re-applies what the swap would destroy.

use crate::dialect::postgres::{quote_ident, quote_ident_path};
use crate::error::{Error, Result};
use crate::pipe;
use crate::plan::{Delivered, DestState, Lane, TablePlan, WireFormat};
use crate::sink::{FinishMarked, Loader, Msg};
use crate::Mode;
use sqlx::postgres::{PgPoolCopyExt, PgPoolOptions};
use sqlx::PgPool;

/// A Postgres destination table, split into the schema it LIVES in and its
/// bare name — the one answer both lanes use for where the lock goes, where the
/// scan looks, which lease table holds the lease and what the lease is keyed
/// by.
///
/// 0.56.0 had two answers. The bulk lane resolved an unqualified name against
/// the live `search_path`; the CDC lane assumed `public`. Under any other
/// `search_path` a drain put its lock in one schema and scanned another, so a
/// drain and a bulk run of the same table could not see each other at all.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PgParts {
    pub(crate) schema: String,
    pub(crate) bare: String,
}

impl PgParts {
    /// `"schema"."bare"`, each half quoted on its own, so a dot inside either
    /// name stays a character. Every CDC data statement addresses the table
    /// by this, never by the name as the user wrote it.
    pub(crate) fn qualified(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.bare))
    }

    /// The lease key and the refusal's name: unquoted `schema.bare`.
    pub(crate) fn label(&self) -> String {
        format!("{}.{}", self.schema, self.bare)
    }

    /// A qualified name split as written; `None` for a bare one.
    pub(crate) fn split(dest_table: &str) -> Option<PgParts> {
        dest_table.rsplit_once('.').map(|(s, t)| PgParts {
            schema: s.to_string(),
            bare: t.to_string(),
        })
    }
}

/// Where `dest_table` lives, by the server's own rule.
///
/// A qualified name is taken as written. A bare one is the namespace
/// `to_regclass` finds it in — which honours the whole `search_path`, including
/// a table in its second entry and a `"$user"` schema that shadows nothing —
/// and, for a table that does not exist yet, `current_schema()`, which is where
/// an unqualified CREATE puts it.
pub(crate) async fn resolve_parts(pool: &PgPool, dest_table: &str) -> Result<PgParts> {
    if let Some(p) = PgParts::split(dest_table) {
        return Ok(p);
    }
    let found: Option<String> = sqlx::query_scalar(
        "SELECT n.nspname::text FROM pg_class c \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.oid = to_regclass($1::text)",
    )
    .bind(quote_ident(dest_table))
    .fetch_optional(pool)
    .await
    .map_err(|e| Error::Transfer(format!("resolve schema: {e}")))?;
    let schema = match found {
        Some(s) => s,
        None => sqlx::query_scalar::<_, Option<String>>("SELECT current_schema()::text")
            .fetch_one(pool)
            .await
            .map_err(|e| Error::Transfer(format!("resolve schema: {e}")))?
            .ok_or_else(|| {
                Error::InvalidInput(format!("no schema on search_path resolves {dest_table}"))
            })?,
    };
    Ok(PgParts {
        schema,
        bare: dest_table.to_string(),
    })
}

/// The guard's view of a Postgres destination: one schema, spelled.
///
/// Every decision is `crate::guard`'s; this lists, creates and drops, in the
/// schema `resolve_parts` gave — which is also where the lease table lives, so
/// both lanes read the same liveness rows.
pub(crate) struct PgGuard {
    pool: PgPool,
    schema: String,
}

impl PgGuard {
    pub(crate) fn new(pool: PgPool, schema: impl Into<String>) -> Self {
        PgGuard {
            pool,
            schema: schema.into(),
        }
    }

    fn fq(&self, raw: &str) -> String {
        quote_ident_path(&format!("{}.{raw}", self.schema))
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for PgGuard {
    fn limit(&self) -> usize {
        crate::naming::PG_IDENT_MAX
    }

    fn dest_label(&self, bare: &str) -> String {
        PgParts {
            schema: self.schema.clone(),
            bare: bare.to_string(),
        }
        .label()
    }

    async fn list(
        &self,
        bare: &str,
        kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        // `_` and `%` are LIKE wildcards and both appear in these names.
        let esc = |v: &str| {
            v.replace('\\', "\\\\")
                .replace('_', "\\_")
                .replace('%', "\\%")
        };
        let mut found = Vec::new();
        for &a in kinds {
            let (head, suffix) =
                crate::naming::artifact_match(bare, a, crate::naming::PG_IDENT_MAX);
            let rows: Vec<String> = sqlx::query_scalar(
                "SELECT c.relname::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE n.nspname = $1 AND c.relkind = 'r' AND c.relname LIKE $2",
            )
            .bind(&self.schema)
            .bind(format!("{}%{}", esc(&head), esc(suffix)))
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("staging scan: {e}")))?;
            found.extend(rows.into_iter().map(crate::guard::Listed::same));
        }
        Ok(found)
    }

    /// An empty table is enough: nothing reads its contents, only its name,
    /// which carries the run token the scan classifies. `UNLOGGED` because it
    /// never needs to survive a crash — a marker that outlives its process is
    /// the operational cost this protocol trades for, not a feature.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        sqlx::query(&format!(
            "CREATE UNLOGGED TABLE IF NOT EXISTS {} ()",
            self.fq(raw)
        ))
        .execute(&self.pool)
        .await
        .map(|_| ())
        .map_err(|e| Error::Transfer(format!("announce run: {e}")))
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        sqlx::query(&format!("DROP TABLE IF EXISTS {}", self.fq(raw)))
            .execute(&self.pool)
            .await
            .map(|_| ())
            .map_err(|e| Error::Transfer(format!("drop {raw}: {e}")))
    }

    async fn lease_get(&self, key: &str, token: &str) -> Result<Option<crate::lease::Lease>> {
        lease_get(&self.pool, &self.schema, key, token).await
    }

    async fn lease_claim(&self, key: &str, token: &str) -> Result<crate::guard::Claim> {
        lease_claim(&self.pool, &self.schema, key, token).await
    }

    async fn lease_close(&self, proof: crate::guard::Released) {
        lease_close(&self.pool, &self.schema, &proof.key, &proof.token).await
    }
}

/// The lease store, and the five statements that operate on it.
///
/// Free functions, shared by `PgGuard` and the CDC lane, for the reason the
/// guard is shared: the CDC lane and the bulk lane must write and read exactly
/// the same thing in exactly the same place, and a second copy agrees on the
/// day it is written.
///
/// The table is LOGGED — deliberately, unlike a run's markers, which are
/// UNLOGGED because they are meant to be cheap and short-lived. Crash recovery
/// TRUNCATES an unlogged table, and losing every live lease at once when a
/// destination restarts is the one failure this mechanism must not have: every
/// running drain would look dead to the next scan.
/// Is this "the lease table is not there"?
///
/// Checked by SQLSTATE and not by message text. The first version matched only
/// the string `"42P01"`, which sqlx does not put in its `Display` output — it
/// renders the server's `relation "…" does not exist` — so a destination that
/// had never run a drain turned every peer refusal into a bare `RuntimeError`
/// instead of a typed `LockedError`. It showed up only in the one leg that
/// reaches a lease read before any drain has created the table.
fn no_lease_table(e: &sqlx::Error) -> bool {
    e.as_database_error()
        .and_then(|d| d.code())
        .is_some_and(|c| c == "42P01")
        || e.to_string().contains("does not exist")
}

pub(crate) fn lease_table(schema: &str) -> String {
    quote_ident_path(&format!("{schema}.{}", crate::lease::LEASE_TABLE))
}

pub(crate) async fn ensure_lease_table(pool: &PgPool, schema: &str) -> Result<()> {
    let t = lease_table(schema);
    match sqlx::query(&format!(
        "CREATE TABLE IF NOT EXISTS {t} (\
           dest_key   text        NOT NULL, \
           token      text        NOT NULL, \
           expires_at timestamptz NOT NULL, \
           collected  boolean     NOT NULL DEFAULT false, \
           PRIMARY KEY (dest_key, token))"
    ))
    .execute(pool)
    .await
    {
        Ok(_) => Ok(()),
        // Two first-runs race the CREATE; whoever loses is fine. Same tolerance
        // the state table already carries.
        Err(e) => {
            let code = e
                .as_database_error()
                .and_then(|d| d.code().map(|c| c.to_string()));
            let m = e.to_string();
            if matches!(code.as_deref(), Some("42P07") | Some("23505"))
                || m.contains("already exists")
            {
                Ok(())
            } else {
                Err(Error::Transfer(format!("lease table: {e}")))
            }
        }
    }
}

/// Open one lease per destination table, for the whole group, in one statement.
///
/// `ON CONFLICT DO NOTHING` rather than an upsert: a token is minted once per
/// run, so a conflict means this run already opened it — a retry, not a peer.
pub(crate) async fn lease_open(
    pool: &PgPool,
    schema: &str,
    keys: &[String],
    token: &str,
) -> Result<()> {
    ensure_lease_table(pool, schema).await?;
    sqlx::query(&format!(
        "INSERT INTO {} (dest_key, token, expires_at) \
         SELECT unnest($1::text[]), $2, now() + make_interval(secs => $3) \
         ON CONFLICT (dest_key, token) DO NOTHING",
        lease_table(schema)
    ))
    .bind(keys)
    .bind(token)
    .bind(crate::lease::ttl_secs() as f64)
    .execute(pool)
    .await
    .map(|_| ())
    .map_err(|e| Error::Transfer(format!("lease open: {e}")))
}

/// One renewal for the whole group, and it MUST NOT BLOCK.
///
/// `SKIP LOCKED` is load-bearing, not a micro-optimisation. Members of a group
/// are applied serially, and an apply transaction holds its own lease row for
/// the duration. Without `SKIP LOCKED` a single member whose window takes
/// minutes — one source transaction larger than the byte budget is enough,
/// because the budget is only checked at a commit boundary — blocks this one
/// statement, and every OTHER member's lease expires under a live, healthy
/// group. A peer then collects nineteen locks out of twenty. The row this
/// statement cannot lock is the row that this run's own apply transaction is
/// renewing in-transaction, so skipping it is exactly right.
pub(crate) async fn lease_renew(
    pool: &PgPool,
    schema: &str,
    keys: &[String],
    token: &str,
) -> Result<u64> {
    sqlx::query(&format!(
        "UPDATE {t} SET expires_at = now() + make_interval(secs => $3) \
         WHERE ctid IN (SELECT ctid FROM {t} \
                         WHERE token = $2 AND dest_key = ANY($1) AND NOT collected \
                         FOR UPDATE SKIP LOCKED)",
        t = lease_table(schema)
    ))
    .bind(keys)
    .bind(token)
    .bind(crate::lease::ttl_secs() as f64)
    .execute(pool)
    .await
    .map(|r| r.rows_affected())
    .map_err(|e| Error::Transfer(format!("lease renew: {e}")))
}

/// What a peer's lease says. `None` = no row at all, which always means refuse.
pub(crate) async fn lease_get(
    pool: &PgPool,
    schema: &str,
    key: &str,
    token: &str,
) -> Result<Option<crate::lease::Lease>> {
    // The destination does the arithmetic. No client clock enters this.
    let row: Option<(i64, bool)> = match sqlx::query_as(&format!(
        "SELECT CAST(EXTRACT(EPOCH FROM (expires_at - now())) AS bigint), collected \
         FROM {} WHERE dest_key = $1 AND token = $2",
        lease_table(schema)
    ))
    .bind(key)
    .bind(token)
    .fetch_optional(pool)
    .await
    {
        Ok(r) => r,
        // No lease store at all is the default state of every destination that
        // has never run a drain. It means "nothing is leased", never an error —
        // otherwise every bulk transfer into a fresh database would fail here.
        Err(e) if no_lease_table(&e) => None,
        Err(e) => return Err(Error::Transfer(format!("lease read: {e}"))),
    };
    Ok(row.map(|(expires_in, collected)| crate::lease::Lease {
        expires_in,
        collected,
    }))
}

/// Take a lapsed lease, so its lock may be dropped.
///
/// `FOR UPDATE NOWAIT` rather than a plain UPDATE: a row locked right now is
/// held by its owner's apply transaction, which is affirmative evidence that
/// the owner is ALIVE. Refuse immediately instead of queueing behind an apply
/// that may run for the whole window bound — the guard's own rule is that it
/// never waits.
///
/// The predicate is `(lapsed OR collected)` and the second disjunct is
/// deliberate: two collectors racing one dead lock must BOTH succeed, and a
/// collection that died half way must be finishable. Collecting is not
/// proceeding — each collector then meets the other's lock, written before
/// either scanned, and at least one yields. `RETURNING` says whether the row
/// was taken; when it was not, one more read tells a missing row (`Absent`)
/// from a live one (`Refused`).
pub(crate) async fn lease_claim(
    pool: &PgPool,
    schema: &str,
    key: &str,
    token: &str,
) -> Result<crate::guard::Claim> {
    use crate::guard::Claim;
    let r = sqlx::query(&format!(
        "UPDATE {t} SET collected = true \
         WHERE ctid IN (SELECT ctid FROM {t} \
                         WHERE dest_key = $1 AND token = $2 \
                           AND (expires_at <= now() OR collected) \
                         FOR UPDATE NOWAIT) \
         RETURNING 1",
        t = lease_table(schema)
    ))
    .bind(key)
    .bind(token)
    .fetch_optional(pool)
    .await;
    match r {
        Ok(Some(_)) => Ok(Claim::Taken),
        Ok(None) => Ok(match lease_get(pool, schema, key, token).await? {
            None => Claim::Absent,
            Some(_) => Claim::Refused,
        }),
        // 55P03 lock_not_available: the owner holds it. Alive; refuse.
        Err(e)
            if e.as_database_error()
                .and_then(|d| d.code())
                .is_some_and(|c| c == "55P03") =>
        {
            Ok(Claim::Refused)
        }
        Err(e) if no_lease_table(&e) => Ok(Claim::Absent),
        Err(e) => Err(Error::Transfer(format!("lease claim: {e}"))),
    }
}

/// This run's keys whose row exists and is not collected. Expiry ignored.
pub(crate) async fn lease_unclaimed(
    pool: &PgPool,
    schema: &str,
    token: &str,
) -> Result<Vec<String>> {
    sqlx::query_scalar(&format!(
        "SELECT dest_key FROM {} WHERE token = $1 AND NOT collected",
        lease_table(schema)
    ))
    .bind(token)
    .fetch_all(pool)
    .await
    .map_err(|e| Error::Transfer(format!("lease read: {e}")))
}

/// Drop this run's own lease. Called ONLY after the lock DROP is observed to
/// have succeeded — deleting the lease is what makes a lock uncollectable, so a
/// clean run whose teardown blinked would otherwise reproduce the exact wedge
/// this whole mechanism removes.
pub(crate) async fn lease_close(pool: &PgPool, schema: &str, key: &str, token: &str) {
    let _ = sqlx::query(&format!(
        "DELETE FROM {} WHERE dest_key = $1 AND token = $2",
        lease_table(schema)
    ))
    .bind(key)
    .bind(token)
    .execute(pool)
    .await;
}

// ---------------------------------------------------------------------------------
// Sink
// ---------------------------------------------------------------------------------

pub(crate) struct PgSink {
    pool: PgPool,
    /// Quoted destination / staging idents; staging lives in the destination's schema.
    final_t: String,
    staging_t: String,
    /// This run's announcement on this table, from `prepare` until the staging
    /// it protects exists (or the run ends first). See `crate::guard`.
    announced: std::sync::Mutex<Option<crate::guard::Announced>>,
    bare: String,
    /// Unquoted schema name, for catalog lookups (`public` when unqualified).
    schema: String,
    /// This run's identity — in the staging name, and what `prepare` compares
    /// a live peer's staging against.
    run: crate::naming::RunId,
    /// DDL captured from the pre-swap table (indexes, constraints, grants) — the swap
    /// destroys them, so replace mode re-applies these after the commit.
    restore_ddl: Vec<String>,
    /// Destination primary-key columns (merge mode), introspected in `dest_state`.
    merge_keys: Vec<String>,
    /// Set when a merge run has to bootstrap (dest missing): the swap then also
    /// recreates the SOURCE's primary key so the next merge run can upsert.
    bootstrap_pk: bool,
    /// Cursor column (incremental modes), for deterministic merge dedup ordering.
    cursor_col: Option<String>,
    /// Credential-free source identity — half of the state row's key.
    source_id: Option<String>,
    /// Cursor column's source type — picks the dialect-neutral watermark rendering.
    wm_udt: Option<String>,
    /// Canonical unquoted `schema.table` — the state row's other key half.
    dest_key: String,
    /// Was dest_table schema-qualified by the caller? Unqualified names get their
    /// schema resolved from the live connection, once — see `resolve_schema`.
    qualified: bool,
    /// Has `resolve_schema` run?
    resolved: bool,
    /// Plan column names in order, stashed at `prepare` for the merge upsert.
    col_names: Vec<String>,
    copy_in_sql: String,
    /// Double-buffer sends through a small channel so the source keeps being read
    /// WHILE the previous buffer is in flight (−11% on the byte-relay route). Row
    /// sources set this false: their encode is already CPU-heavy and the overlap was
    /// MEASURED to hurt (+2-3 s at 10M) — see benchmarks/README.md.
    overlap_send: bool,
}

impl PgSink {
    pub(crate) async fn connect(
        url: &str,
        dest_table: &str,
        max_conns: usize,
        overlap_send: bool,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        Self::bind(
            Self::shared_pool(url, max_conns).await?,
            dest_table,
            overlap_send,
            run,
        )
    }

    /// The sink-side pool alone — a multi-table run builds it once and binds one
    /// sink per table onto it.
    pub(crate) async fn shared_pool(url: &str, max_conns: usize) -> Result<PgPool> {
        // TLS by default off-loopback (review P0-3); explicit modes honoured.
        let user_url = url;
        let url = crate::dialect::postgres::secure_url(url);
        PgPoolOptions::new()
            .max_connections(max_conns as u32)
            .connect(&url)
            .await
            .map_err(|e| {
                crate::dialect::postgres::connect_error("postgres destination", user_url, e)
            })
    }

    /// Where an unqualified destination really lives, by the rule the CDC lane
    /// uses too (`resolve_parts`). Once per sink, and before anything is
    /// announced, scanned or keyed: `dest_state` runs only for the incremental
    /// modes, so a `replace` that relied on it scanned the `bind` placeholder,
    /// `public`, under any search_path — and missed a drain holding the table
    /// in the schema it actually lives in.
    async fn resolve_schema(&mut self) -> Result<()> {
        if !self.qualified && !self.resolved {
            let parts = resolve_parts(&self.pool, &self.bare).await?;
            self.dest_key = parts.label();
            self.schema = parts.schema;
            // The tables themselves go there too. Left unqualified they
            // followed search_path while the guard, lease and state used the
            // resolved schema: with search_path "$user", public and the table
            // in public, staging was created in "$user", a replace dropped
            // public.t, and the table moved schemas (MASTER M-19).
            let staging_bare = crate::naming::artifact_ident_run(
                &self.bare,
                crate::naming::Artifact::Staging,
                crate::naming::PG_IDENT_MAX,
                &self.run,
            );
            let q = |t: &str| format!("{}.{}", quote_ident(&self.schema), quote_ident(t));
            self.final_t = q(&self.bare);
            self.staging_t = q(&staging_bare);
            self.copy_in_sql = format!("COPY {} FROM STDIN (FORMAT binary)", self.staging_t);
        }
        self.resolved = true;
        Ok(())
    }

    /// This destination as the guard sees it, in the resolved schema — so the
    /// lock goes where the scan looks, and the lease is read from the table the
    /// CDC lane writes it to.
    fn guard(&self) -> PgGuard {
        PgGuard::new(self.pool.clone(), self.schema.clone())
    }

    /// Take the announcement back, if this run still holds one. Best-effort by
    /// contract: the run is over either way, and what a failed drop leaves is a
    /// name the next run refuses, saying how to clear it.
    async fn release(&self) {
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if let Err(a) = crate::guard::release_or_exit(&self.guard(), a).await {
                a.abandon();
            }
        }
    }

    /// Bind one destination table onto an existing pool. All per-table state
    /// (staging name, swap keys) lives in the sink; the pool carries none.
    pub(crate) fn bind(
        pool: PgPool,
        dest_table: &str,
        overlap_send: bool,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        let qualified = dest_table.contains('.');
        let (schema_pfx, bare) = match dest_table.rsplit_once('.') {
            Some((s, t)) => (format!("{s}."), t.to_string()),
            None => (String::new(), dest_table.to_string()),
        };
        check_ident_len(schema_pfx.trim_end_matches('.'), &bare)?;
        // The run's token is IN the name, which is what makes it impossible for
        // one run to publish another's work: finalize renames a name only this
        // run could have minted. Before this, two runs shared one staging
        // object — A streamed its rows in, B's prepare dropped it and made a
        // fresh one, and A's finalize published B's empty table over the
        // destination while returning A's row count.
        let staging_bare = crate::naming::artifact_ident_run(
            &bare,
            crate::naming::Artifact::Staging,
            crate::naming::PG_IDENT_MAX,
            run,
        );
        let staging_t = quote_ident_path(&format!("{schema_pfx}{staging_bare}"));
        let schema = schema_pfx.trim_end_matches('.').to_string();
        let schema = if schema.is_empty() {
            "public".into()
        } else {
            schema
        };
        Ok(Self {
            pool,
            final_t: quote_ident_path(dest_table),
            copy_in_sql: format!("COPY {staging_t} FROM STDIN (FORMAT binary)"),
            staging_t,
            announced: std::sync::Mutex::new(None),
            dest_key: format!("{schema}.{bare}"),
            bare,
            schema,
            qualified,
            resolved: false,
            restore_ddl: Vec::new(),
            merge_keys: Vec::new(),
            bootstrap_pk: false,
            cursor_col: None,
            source_id: None,
            wm_udt: None,
            col_names: Vec::new(),
            overlap_send,
            run: run.clone(),
        })
    }
}

/// The loser of two concurrent `CREATE TABLE IF NOT EXISTS`: 42P07
/// duplicate_table or 23505 unique_violation (pg_type), whatever the
/// server's message language; the English text stays as a fallback.
fn is_create_race(code: Option<&str>, msg: &str) -> bool {
    matches!(code, Some("42P07") | Some("23505"))
        || msg.contains("already exists")
        || msg.contains("duplicate key")
}

/// Postgres cuts an identifier past 63 bytes silently. The staging name is
/// minted to fit; the destination's was not: two names sharing their first
/// 63 bytes were one table under two guard and state keys, and one long name
/// never matched its stored, cut spelling, so every run re-bootstrapped (P2).
fn check_ident_len(schema: &str, table: &str) -> Result<()> {
    for (what, name) in [("schema", schema), ("table", table)] {
        if name.len() > crate::naming::PG_IDENT_MAX {
            return Err(Error::InvalidInput(format!(
                "destination {what} name '{name}' is {} bytes; Postgres keeps only the first {} \
                 and would silently cut it. Use a shorter dest_table",
                name.len(),
                crate::naming::PG_IDENT_MAX
            )));
        }
    }
    Ok(())
}

impl PgSink {
    async fn final_exists(&self) -> Result<bool> {
        sqlx::query_scalar::<_, bool>("SELECT to_regclass($1::text) IS NOT NULL")
            .bind(&self.final_t)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("dest lookup: {e}")))
    }

    /// What an INSERT into the destination must respect (deep review 2,
    /// N20): an identity column GENERATED ALWAYS refuses a value without
    /// OVERRIDING SYSTEM VALUE, and a STORED generated column refuses any,
    /// so it leaves the column list. A pre-created destination (pg_dump
    /// --schema-only, a migration) has both; every append and merge staged
    /// the whole delta and then failed at the INSERT. `attgenerated` is read
    /// through to_jsonb so a PG 11 server, which has none, answers NULL.
    async fn insert_shape(&self) -> Result<(bool, Vec<String>, Vec<String>)> {
        let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT a.attname, a.attidentity::text, to_jsonb(a.*) ->> 'attgenerated' \
             FROM pg_attribute a \
             WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped",
        )
        .bind(&self.final_t)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::Transfer(format!("dest identity/generated columns: {e}")))?;
        let overriding = rows.iter().any(|(_, id, _)| id == "a");
        // ALWAYS identity columns can only be SET to DEFAULT: a merge's DO
        // UPDATE leaves them out (R25).
        let always = rows
            .iter()
            .filter(|(_, id, _)| id == "a")
            .map(|(n, _, _)| n.clone())
            .collect();
        // STORED, and PostgreSQL 18's VIRTUAL (R25).
        let generated = rows
            .into_iter()
            .filter(|(_, _, g)| matches!(g.as_deref(), Some("s") | Some("v")))
            .map(|(n, _, _)| n)
            .collect();
        Ok((overriding, generated, always))
    }

    /// Destination column names in ordinal order.
    async fn final_columns(&self) -> Result<Vec<String>> {
        sqlx::query_scalar::<_, String>(
            "SELECT a.attname FROM pg_attribute a \
             WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
        )
        .bind(&self.final_t)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::Transfer(format!("dest columns: {e}")))
    }
}

impl PgSink {
    /// Views on the destination make a replace fail at the very END: the swap
    /// `DROP`s the old table and Postgres refuses while a view depends on it.
    /// The data was already copied by then. Refusing at probe time costs the
    /// user nothing they had before — the run failed either way — and saves the
    /// entire transfer's work.
    async fn refuse_dependent_views(&self) -> Result<()> {
        let views: Vec<(String,)> = sqlx::query_as(
            "SELECT DISTINCT quote_ident(n.nspname) || '.' || quote_ident(c.relname) \
             FROM pg_depend d \
             JOIN pg_rewrite r ON r.oid = d.objid \
             JOIN pg_class c ON c.oid = r.ev_class \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE d.refobjid = to_regclass($1::text) \
               AND d.classid = 'pg_rewrite'::regclass \
               AND c.relkind IN ('v', 'm') \
               AND c.oid <> to_regclass($1::text)",
        )
        .bind(&self.final_t)
        .fetch_all(&self.pool)
        .await
        // NOT unwrap_or_default: swallowing this query's error would turn
        // "I could not check" into "there is nothing to worry about", and the
        // user would meet the problem at the end of the load instead — which
        // is exactly the failure this check exists to move earlier.
        .map_err(|e| Error::Transfer(format!("probe dependent views: {e}")))?;
        if views.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = views.into_iter().map(|(v,)| v).collect();
        Err(Error::InvalidInput(format!(
            "mode='replace' into {} cannot swap the table: {} depend{} on it, and \
             Postgres refuses to drop a table a view needs. Nothing has been \
             copied yet — this is checked before the load, not after it. Drop and \
             recreate the view(s) around the transfer, or use mode='append'/'merge', \
             which never drop the table.",
            self.final_t,
            names.join(", "),
            if names.len() == 1 { "s" } else { "" }
        )))
    }

    /// A foreign key from another table into the destination fails the swap
    /// the same way a view does — `DROP TABLE` without CASCADE refuses — and
    /// only after the whole load was staged (P2). Checked with the views.
    async fn refuse_incoming_fks(&self) -> Result<()> {
        let refs: Vec<(String, String)> = sqlx::query_as(
            "SELECT conrelid::regclass::text, conname::text FROM pg_constraint \
             WHERE contype = 'f' AND confrelid = to_regclass($1::text) \
               AND conrelid <> confrelid ORDER BY 1, 2",
        )
        .bind(&self.final_t)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| Error::Transfer(format!("probe incoming foreign keys: {e}")))?;
        if refs.is_empty() {
            return Ok(());
        }
        let names: Vec<String> = refs
            .into_iter()
            .map(|(t, c)| format!("{t} ({c})"))
            .collect();
        Err(Error::InvalidInput(format!(
            "mode='replace' into {} cannot swap the table: foreign key(s) from {} reference \
             it, and Postgres refuses to drop a referenced table. Nothing has been copied \
             yet. Drop and recreate the foreign key(s) around the transfer, or use \
             mode='append'/'merge', which never drop the table.",
            self.final_t,
            names.join(", ")
        )))
    }

    fn state_table(&self) -> String {
        format!("{}.\"_apitap_state\"", quote_ident(&self.schema))
    }

    /// Dialect-neutral watermark SELECT for a cursor of type `udt` against `table`.
    fn wm_expr(udt: &str, qcur: &str, table: &str) -> String {
        match udt {
            "timestamptz" => format!(
                "SELECT to_char(max({qcur}) AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') FROM {table}"
            ),
            "timestamp" | "datetime" => format!(
                "SELECT to_char(max({qcur}), 'YYYY-MM-DD HH24:MI:SS.US') FROM {table}"
            ),
            _ => format!("SELECT max({qcur})::text FROM {table}"),
        }
    }

    async fn ensure_state_table(&self) -> Result<()> {
        sqlx::query(&format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                dest_table  text NOT NULL, \
                source_id   text NOT NULL, \
                cursor_col  text NOT NULL, \
                watermark   text NOT NULL, \
                mode        text NOT NULL, \
                last_rows   bigint NOT NULL, \
                synced_at   timestamptz NOT NULL DEFAULT now(), \
                PRIMARY KEY (dest_table, source_id))",
            self.state_table()
        ))
        .execute(&self.pool)
        .await
        .map(|_| ())
        .or_else(|e| {
            // Two concurrent first-runs can both pass IF NOT EXISTS — the loser's
            // error is harmless, the table exists either way. By SQLSTATE: the
            // English text alone failed the loser on a server whose
            // lc_messages is not English ("existiert bereits") (P2).
            let code = e
                .as_database_error()
                .and_then(|d| d.code().map(|c| c.into_owned()));
            if is_create_race(code.as_deref(), &e.to_string()) {
                Ok(())
            } else {
                Err(Error::Transfer(format!("state table: {e}")))
            }
        })
    }

    /// Upsert the state row inside `tx` — same transaction as the data landing, so
    /// state and data can never drift apart.
    async fn write_state(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        watermark: &str,
        mode: Mode,
        rows: u64,
    ) -> Result<()> {
        let (Some(cursor), Some(source_id)) = (&self.cursor_col, &self.source_id) else {
            return Ok(()); // plain replace without incremental context: no state
        };
        sqlx::query(&format!(
            "INSERT INTO {} \
             (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
             VALUES ($1, $2, $3, $4, $5, $6, now()) \
             ON CONFLICT (dest_table, source_id) DO UPDATE SET \
               cursor_col = EXCLUDED.cursor_col, watermark = EXCLUDED.watermark, \
               mode = EXCLUDED.mode, last_rows = EXCLUDED.last_rows, synced_at = now()",
            self.state_table()
        ))
        .bind(&self.dest_key)
        .bind(source_id)
        .bind(cursor)
        .bind(watermark)
        .bind(match mode {
            Mode::Replace => "replace",
            Mode::Append => "append",
            Mode::Merge => "merge",
            Mode::LogBased => "log_based",
        })
        .bind(rows as i64)
        .execute(&mut **tx)
        .await
        .map_err(|e| Error::Transfer(format!("state write: {e}")))?;
        Ok(())
    }

    /// Watermark of what a table currently holds, rendered dialect-neutrally.
    async fn table_watermark(&self, table: &str) -> Result<Option<String>> {
        let (Some(cursor), Some(udt)) = (&self.cursor_col, &self.wm_udt) else {
            return Ok(None);
        };
        sqlx::query_scalar(&Self::wm_expr(udt, &quote_ident(cursor), table))
            .fetch_one(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("watermark: {e}")))
    }
}

/// Postgres column type for a delivered value from a non-Postgres source.
fn pg_type_of(d: &Delivered) -> String {
    match d {
        // Unsigned deliveries widen (Postgres has no unsigned ints) so the value
        // always FITS — a u16 crammed into smallint would reinterpret silently.
        Delivered::Int {
            bytes: 8,
            unsigned: true,
        } => "numeric(20,0)".into(),
        Delivered::Int {
            bytes: 4,
            unsigned: true,
        } => "bigint".into(),
        Delivered::Int {
            bytes: 2,
            unsigned: true,
        } => "integer".into(),
        Delivered::Int { bytes: 1 | 2, .. } => "smallint".into(),
        Delivered::Int { bytes: 4, .. } => "integer".into(),
        Delivered::Int { .. } => "bigint".into(),
        Delivered::Float32 => "real".into(),
        Delivered::Float64 => "double precision".into(),
        Delivered::Decimal { p: 0, .. } => "numeric".into(),
        Delivered::Decimal { p, s } => format!("numeric({p},{s})"),
        Delivered::Bool => "boolean".into(),
        Delivered::Date => "date".into(),
        Delivered::DateTime { utc: false } => "timestamp(6)".into(),
        Delivered::DateTime { utc: true } => "timestamptz(6)".into(),
        Delivered::Uuid => "uuid".into(),
        Delivered::Json => "jsonb".into(),
        Delivered::Text => "text".into(),
        Delivered::Bytes => "bytea".into(),
    }
}

impl crate::sink::Sink for PgSink {
    type Loader = PgCopyLoader;

    fn accepts(&self) -> &[WireFormat] {
        &[WireFormat::PgCopyBinary]
    }

    /// The 2-slot send and 4-slot reclaim of chunk Vecs sit inside the
    /// pipeline's 10×chunk term (profiling.md: pg→pg 285 MB @ 8 pipes).
    fn pipe_residency(_mode: Mode) -> crate::sink::PipeResidency {
        crate::sink::PipeResidency::STREAMING
    }

    async fn prepare(
        &mut self,
        plan: &TablePlan,
        lane: &Lane,
        durable: bool,
        mode: Mode,
    ) -> Result<()> {
        self.col_names = plan.cols.iter().map(|c| c.name.clone()).collect();
        self.resolve_schema().await?;

        // Replace destroys the old table's indexes, constraints and grants with it —
        // capture them now so finalize can re-apply after the swap. (Column DEFAULTs
        // and identity/serial ownership are NOT preserved; documented.)
        if mode == Mode::Replace && self.final_exists().await? {
            // Before anything is copied: a view on this table makes the final
            // swap impossible, and finding that out after the load is a whole
            // transfer wasted. dest_state would have been the natural home for
            // this check, except dest_state only runs for the incremental
            // modes — replace never reaches it.
            self.refuse_dependent_views().await?;
            self.refuse_incoming_fks().await?;
            // Resolve the table's ACTUAL namespace — an unqualified dest name follows
            // search_path everywhere else; hardcoding 'public' here would silently
            // skip the index/grant capture for such tables.
            let schema: String = sqlx::query_scalar(
                "SELECT n.nspname FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = to_regclass($1::text)",
            )
            .bind(&self.final_t)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("resolve schema: {e}")))?;
            let mut ddl: Vec<String> = Vec::new();
            // NOT NULL is attnotnull, not a pg_constraint row (contype 'n'
            // from PG18, outside the list below): the swap made every such
            // column nullable but the key's (P2). Columns the new table still
            // has get it back.
            let notnull: Vec<String> = sqlx::query_scalar(
                "SELECT attname::text FROM pg_attribute \
                 WHERE attrelid = $1::regclass AND attnum > 0 AND NOT attisdropped AND attnotnull \
                 ORDER BY attnum",
            )
            .bind(&self.final_t)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("capture NOT NULL: {e}")))?;
            for col in notnull
                .iter()
                .filter(|n| plan.cols.iter().any(|c| &c.name == *n))
            {
                ddl.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} SET NOT NULL",
                    self.final_t,
                    quote_ident(col)
                ));
            }
            let cons: Vec<(String, String)> = sqlx::query_as(
                "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint \
                 WHERE conrelid = $1::regclass AND contype IN ('p','u','f','c','x') \
                 ORDER BY contype = 'f', conname",
            )
            .bind(&self.final_t)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("capture constraints: {e}")))?;
            for (name, def) in &cons {
                ddl.push(format!(
                    "ALTER TABLE {} ADD CONSTRAINT {} {}",
                    self.final_t,
                    quote_ident(name),
                    def
                ));
            }
            // Plain indexes (constraint-backed ones come back via ADD CONSTRAINT).
            let idx: Vec<String> = sqlx::query_scalar(
                "SELECT indexdef FROM pg_indexes \
                 WHERE schemaname = $1 AND tablename = $2 AND indexname NOT IN \
                 (SELECT conname FROM pg_constraint WHERE conrelid = $3::regclass)",
            )
            .bind(&schema)
            .bind(&self.bare)
            .bind(&self.final_t)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("capture indexes: {e}")))?;
            ddl.extend(idx); // indexdef names the same table the swap re-creates
            let grants: Vec<(String, String)> = sqlx::query_as(
                "SELECT grantee, string_agg(DISTINCT privilege_type, ', ') \
                 FROM information_schema.role_table_grants \
                 WHERE table_schema = $1 AND table_name = $2 AND grantee <> current_user \
                 GROUP BY grantee",
            )
            .bind(&schema)
            .bind(&self.bare)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("capture grants: {e}")))?;
            for (grantee, privs) in &grants {
                let who = if grantee == "PUBLIC" {
                    "PUBLIC".to_string()
                } else {
                    quote_ident(grantee)
                };
                ddl.push(format!("GRANT {privs} ON {} TO {who}", self.final_t));
            }
            // FOR TABLE publication membership belongs to the dropped OID: a
            // subscriber of the destination silently stopped receiving the
            // table (P2). PG15+ carries a column list and a row filter, which
            // come back with it, or the replicated set would widen.
            let ver: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int4")
                .fetch_one(&self.pool)
                .await
                .map_err(|e| Error::Transfer(format!("capture publications: {e}")))?;
            let pubs: Vec<(String, Option<String>, Option<String>)> = sqlx::query_as(if ver >= 150_000 {
                "SELECT p.pubname::text, \
                        (SELECT string_agg(quote_ident(a.attname), ', ' ORDER BY a.attnum) \
                         FROM pg_attribute a WHERE a.attrelid = pr.prrelid AND a.attnum = ANY(pr.prattrs)), \
                        pg_get_expr(pr.prqual, pr.prrelid) \
                 FROM pg_publication_rel pr JOIN pg_publication p ON p.oid = pr.prpubid \
                 WHERE pr.prrelid = $1::regclass ORDER BY 1"
            } else {
                "SELECT p.pubname::text, NULL::text, NULL::text \
                 FROM pg_publication_rel pr JOIN pg_publication p ON p.oid = pr.prpubid \
                 WHERE pr.prrelid = $1::regclass ORDER BY 1"
            })
            .bind(&self.final_t)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("capture publications: {e}")))?;
            for (pubname, cols, qual) in &pubs {
                let cols = cols.as_ref().map(|c| format!(" ({c})")).unwrap_or_default();
                let qual = qual
                    .as_ref()
                    .map(|q| format!(" WHERE ({q})"))
                    .unwrap_or_default();
                ddl.push(format!(
                    "ALTER PUBLICATION {} ADD TABLE {}{cols}{qual}",
                    quote_ident(pubname),
                    self.final_t
                ));
            }
            self.restore_ddl = ddl;
        }
        if self.bootstrap_pk {
            let keys = plan
                .pk_cols
                .iter()
                .map(|k| quote_ident(k))
                .collect::<Vec<_>>()
                .join(", ");
            self.restore_ddl.push(format!(
                "ALTER TABLE {} ADD PRIMARY KEY ({keys})",
                self.final_t
            ));
        }

        // Binary COPY is positional + type-strict. Same-engine transfers mirror the
        // source's exact type spellings; anything else maps the lane's deliveries.
        let cols_ddl = plan
            .cols
            .iter()
            .zip(lane.cols.iter())
            .map(|(c, lc)| {
                let ty = match (&c.native_ddl, plan.engine) {
                    (Some(native), "postgres") => native.clone(),
                    _ => pg_type_of(&lc.delivered),
                };
                format!("{} {}", quote_ident(&c.name), ty)
            })
            .collect::<Vec<_>>()
            .join(", ");
        // No blind DROP any more. That statement WAS the defect: it destroyed
        // whatever staging object it found, including a concurrent run's, and
        // this run's finalize then published the empty replacement over the
        // destination while reporting its own row count.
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
        // Incremental staging never becomes the final table — always skip its WAL.
        let unlogged = if durable && mode == Mode::Replace {
            ""
        } else {
            "UNLOGGED "
        };
        let st = &self.staging_t;
        sqlx::query(&format!("CREATE {unlogged}TABLE {st} ({cols_ddl})"))
            .execute(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("create staging: {e}")))?;
        // The announcement has done its job: staging EXISTS now, and staging is
        // what the scan reads. Dropping the lock here keeps a killed run's
        // leftovers at ONE object rather than two — the operator's cleanup story
        // is unchanged from 0.55.x, and the run stays continuously visible to a
        // peer because staging was created before this line.
        self.release().await;
        Ok(())
    }

    async fn dest_state(
        &mut self,
        plan: &mut TablePlan,
        mode: Mode,
        cursor: &str,
        source_id: &str,
    ) -> Result<DestState> {
        self.cursor_col = Some(cursor.to_string());
        self.source_id = Some(source_id.to_string());
        self.wm_udt = plan
            .cols
            .iter()
            .find(|c| c.name == cursor)
            .map(|c| c.udt.clone());
        // An unqualified dest name follows search_path — resolve the REAL schema so
        // the state table and its keys land next to the actual data, and ask
        // whether the table exists THERE. The same resolution the CDC lane
        // uses, and `prepare` asks for it too.
        self.resolve_schema().await?;
        let exists = self.final_exists().await?;
        self.ensure_state_table().await?;
        if !exists {
            if mode == Mode::Merge {
                if plan.pk_cols.is_empty() {
                    return Err(Error::InvalidInput(
                        "merge bootstrap needs a primary key on the SOURCE table \
                         (the destination is created with the same key)"
                            .into(),
                    ));
                }
                self.bootstrap_pk = true; // prepare() adds ADD PRIMARY KEY post-swap
            }
            return Ok(DestState {
                exists: false,
                watermark: None,
            });
        }
        // Schema drift is an error, never a silent mis-append: binary COPY is
        // positional, so the column lists must match exactly.
        let dest_cols = self.final_columns().await?;
        let src_cols: Vec<String> = plan.cols.iter().map(|c| c.name.clone()).collect();
        if dest_cols != src_cols {
            return Err(Error::InvalidInput(format!(
                "destination columns {dest_cols:?} don't match the source {src_cols:?} — \
                 run once with mode='replace' to realign the schema"
            )));
        }
        if mode == Mode::Merge {
            self.merge_keys = sqlx::query_scalar(
                "SELECT a.attname FROM pg_index i \
                 JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) \
                 WHERE i.indrelid = $1::regclass AND i.indisprimary \
                   AND array_position(i.indkey, a.attnum) < i.indnkeyatts \
                 ORDER BY array_position(i.indkey, a.attnum)",
            )
            .bind(&self.final_t)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| Error::Transfer(format!("dest pk: {e}")))?;
            if self.merge_keys.is_empty() {
                return Err(Error::InvalidInput(
                    "merge needs a PRIMARY KEY on the destination table".into(),
                ));
            }
        }
        // The state row first, and whatever the table holds: a row the other
        // lane wrote is refused before anything is staged, including on an
        // EMPTY table — which used to return before this read, so an emptied
        // CDC-managed table ran an append that overwrote the drain's state.
        //
        // Read the row's whole vocabulary, not just its value, and let
        // `naming::cursor_watermark` decide: a `log_based` row holds an LSN,
        // and a cursor lane that adopts an LSN as a cursor value starts from a
        // position that means nothing — skipping or repeating rows while
        // reporting success; a row that tracked another cursor is the same
        // mistake in one column's terms.
        //
        // Both key spellings are consulted — the CDC lane historically keyed
        // by the bare name where this lane keys by schema.bare, and a guard
        // that cannot SEE the other lane's row guards nothing. See
        // `naming::pg_state_keys`.
        let (key_bare, key_qualified) = crate::naming::pg_state_keys(&self.dest_key);
        let row: Option<(Option<String>, String, String)> = sqlx::query_as(&format!(
            "SELECT watermark, cursor_col, mode FROM {} \
             WHERE dest_table IN ($1, $2) AND source_id = $3 \
             ORDER BY (dest_table = $1) DESC LIMIT 1",
            self.state_table()
        ))
        .bind(&key_qualified)
        .bind(&key_bare)
        .bind(source_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| Error::Transfer(format!("state read: {e}")))?;
        let from_state = crate::naming::cursor_watermark(
            &self.dest_key,
            cursor,
            row.map(|(wm, c, m)| crate::naming::StateRow::new(wm, Some(c), Some(m))),
        )?;
        // An EMPTY table cannot carry a watermark, whatever the state row says —
        // TRUNCATE-to-resync must work for a table this lane owns.
        let has_rows: bool =
            sqlx::query_scalar(&format!("SELECT EXISTS(SELECT 1 FROM {})", self.final_t))
                .fetch_one(&self.pool)
                .await
                .map_err(|e| Error::Transfer(format!("dest emptiness: {e}")))?;
        if !has_rows {
            return Ok(DestState {
                exists: true,
                watermark: None,
            });
        }
        // The state row is authoritative: it survives destination-side writes,
        // precision differences, and enables per-source watermarks (fan-in). Only a
        // missing row (pre-state-table destinations, or a fresh dest built by plain
        // replace) falls back to deriving the watermark from the data itself.
        let (siblings, data_max) = match &from_state {
            Some(_) => (false, None), // authoritative: the data max is never consulted
            None => {
                let sib: i64 = sqlx::query_scalar(&format!(
                    "SELECT count(*) FROM {} WHERE dest_table = $1",
                    self.state_table()
                ))
                .bind(&self.dest_key)
                .fetch_one(&self.pool)
                .await
                .map_err(|e| Error::Transfer(format!("state read: {e}")))?;
                let data = if sib == 0 {
                    self.table_watermark(&self.final_t).await?
                } else {
                    None
                };
                (sib > 0, data)
            }
        };
        // Append only: a merge's full read upserts by key and lands nothing twice.
        if mode == Mode::Append && from_state.is_none() && !siblings && data_max.is_none() {
            return Err(null_cursor_refusal(&self.final_t, cursor));
        }
        let watermark = crate::plan::resolve_watermark(
            from_state,
            data_max,
            siblings,
            crate::plan::WmArbitration::StateAuthoritative,
            &self.dest_key,
            source_id,
        )?;
        Ok(DestState {
            exists: true,
            watermark,
        })
    }

    async fn loader(&self) -> Result<PgCopyLoader> {
        PgCopyLoader::open(
            self.pool.clone(),
            self.copy_in_sql.clone(),
            self.overlap_send,
        )
        .await
    }

    async fn rows_staged(&self, loaded: u64) -> Result<u64> {
        // COPY … FROM STDIN reports rows itself — no count query needed.
        Ok(loaded)
    }

    async fn release_lock(&self) {
        self.release().await;
    }

    /// Drop this run's staging table. See [`crate::sink::Sink::discard`].
    /// `staging_t` is already schema-qualified and quoted.
    async fn discard(&self) -> Result<()> {
        let r = match crate::shutdown::timeout_reserved(std::time::Duration::from_millis(2500), sqlx::query(&format!("DROP TABLE IF EXISTS {}", self.staging_t)).execute(&self.pool)).await {
            Ok(res) => res.map(|_| ()).map_err(|e| Error::Transfer(format!("discard staging: {e}"))),
            Err(()) => Err(Error::Transfer("discard staging: timed out during shutdown".into())),
        };
        self.release().await;
        r
    }

    async fn finalize(&self, rows: u64, mode: Mode) -> Result<()> {
        let r = self.finalize_inner(rows, mode).await;
        // The run is over on either outcome, so the announcement goes either
        // way — a lock left behind by a successful run would refuse every later
        // one for a table that is perfectly fine.
        self.release().await;
        r
    }
}

impl PgSink {
    async fn finalize_inner(&self, rows: u64, mode: Mode) -> Result<()> {
        // 0-row guard, every mode: an empty load never touches the destination.
        if rows == 0 {
            let _ = sqlx::query(&format!("DROP TABLE IF EXISTS {}", self.staging_t))
                .execute(&self.pool)
                .await;
            return Ok(());
        }
        // Watermark of what THIS run staged — computed before staging is consumed,
        // recorded in the state row alongside the data it describes.
        let staged_wm = self.table_watermark(&self.staging_t).await?;
        match mode {
            Mode::Replace => {
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(|e| Error::Transfer(format!("swap begin: {e}")))?;
                // (R2-2) A flipped bootstrap (Incremental token, Replace
                // landing) must not DROP: the RENAME below fails if the final
                // table appeared while this run loaded — another source's
                // bootstrap — the error sweeps this run's staging, and
                // nothing is lost. A true Replace carries a Swap token and
                // keeps the destructive swap.
                if !crate::naming::flipped_bootstrap(self.run.kind(), mode) {
                    sqlx::query(&format!("DROP TABLE IF EXISTS {}", self.final_t))
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| Error::Transfer(format!("drop dest: {e}")))?;
                }
                sqlx::query(&format!(
                    "ALTER TABLE {} RENAME TO {}",
                    self.staging_t,
                    quote_ident(&self.bare)
                ))
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Transfer(format!("rename staging: {e}")))?;
                // Replace destroyed every source's rows — stale state rows would
                // make the next incremental run skip data. Clear them all; the
                // bootstrap (if any) re-inserts its own row below.
                let has_state: bool =
                    sqlx::query_scalar("SELECT to_regclass($1::text) IS NOT NULL")
                        .bind(self.state_table())
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(|e| Error::Transfer(format!("state lookup: {e}")))?;
                if has_state {
                    // Both spellings: the CDC lane historically keyed rows by
                    // the bare name, and a replace that deletes only its own
                    // spelling leaves the CDC watermark alive — the next
                    // log_based run then resumes from a position that predates
                    // this replace and re-applies changes the new table never
                    // saw. See `naming::pg_state_keys`.
                    let (bare, qualified) = crate::naming::pg_state_keys(&self.dest_key);
                    sqlx::query(&format!(
                        "DELETE FROM {} WHERE dest_table IN ($1, $2)",
                        self.state_table()
                    ))
                    .bind(bare)
                    .bind(qualified)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| Error::Transfer(format!("state clear: {e}")))?;
                }
                if let Some(wm) = &staged_wm {
                    self.write_state(&mut tx, wm, mode, rows).await?;
                }
                tx.commit()
                    .await
                    .map_err(|e| Error::Transfer(format!("swap commit: {e}")))?;
                // Re-apply what the swap destroyed. Runs AFTER the commit so index
                // builds don't extend the exclusive-lock window; the data is already
                // live. EVERY statement runs: one that fails (an FK the new rows
                // break, a NOT NULL a source NULL breaks) used to end the loop,
                // and the grants, indexes and publication membership behind it
                // were never restored — and the next replace captured the
                // degraded table, so they were gone for good (deep review D24).
                // The failures are reported together, each with its statement.
                let mut failed = Vec::new();
                for ddl in &self.restore_ddl {
                    if let Err(e) = sqlx::query(ddl).execute(&self.pool).await {
                        failed.push(format!("`{ddl}`: {e}"));
                    }
                }
                if !failed.is_empty() {
                    return Err(Error::Transfer(format!(
                        "rows landed, but {} of {} destination DDL statement(s) could not be \
                         restored; the rest were. Run these once the cause is fixed — the \
                         next replace copies the table as it is now: {}",
                        failed.len(),
                        self.restore_ddl.len(),
                        failed.join("; ")
                    )));
                }
                Ok(())
            }
            Mode::Append => {
                // Stage → one INSERT..SELECT in a transaction: readers see the whole
                // delta or none of it.
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(|e| Error::Transfer(format!("append begin: {e}")))?;
                let (overriding, generated, _) = self.insert_shape().await?;
                let sql = if !overriding && generated.is_empty() {
                    format!(
                        "INSERT INTO {} SELECT * FROM {}",
                        self.final_t, self.staging_t
                    )
                } else {
                    let cols = self
                        .col_names
                        .iter()
                        .filter(|c| !generated.contains(c))
                        .map(|c| quote_ident(c))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let ovr = if overriding {
                        " OVERRIDING SYSTEM VALUE"
                    } else {
                        ""
                    };
                    format!(
                        "INSERT INTO {} ({cols}){ovr} SELECT {cols} FROM {}",
                        self.final_t, self.staging_t
                    )
                };
                sqlx::query(&sql)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| Error::Transfer(format!("append insert: {e}")))?;
                if let Some(wm) = &staged_wm {
                    self.write_state(&mut tx, wm, mode, rows).await?;
                }
                sqlx::query(&format!("DROP TABLE {}", self.staging_t))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| Error::Transfer(format!("drop staging: {e}")))?;
                tx.commit()
                    .await
                    .map_err(|e| Error::Transfer(format!("append commit: {e}")))
            }
            // A CDC delta lands exactly like a merge for the UPSERT half; the
            // delete half and the masked-update residue are applied by the
            // log_based engine inside this same transaction (see logbased::apply).
            Mode::Merge | Mode::LogBased => {
                let keys = self
                    .merge_keys
                    .iter()
                    .map(|k| quote_ident(k))
                    .collect::<Vec<_>>()
                    .join(", ");
                let (overriding, generated, always) = self.insert_shape().await?;
                let cols = self
                    .col_names
                    .iter()
                    .filter(|c| !generated.contains(c))
                    .map(|c| quote_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let ovr = if overriding {
                    " OVERRIDING SYSTEM VALUE"
                } else {
                    ""
                };
                let updates = self
                    .col_names
                    .iter()
                    .filter(|c| {
                        !self.merge_keys.contains(c)
                            && !generated.contains(c)
                            && !always.contains(c)
                    })
                    .map(|c| format!("{} = EXCLUDED.{}", quote_ident(c), quote_ident(c)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let action = if updates.is_empty() {
                    "DO NOTHING".to_string()
                } else {
                    format!("DO UPDATE SET {updates}")
                };
                // Parallel spans share no snapshot: a row UPDATEd mid-run can land
                // in staging twice (old and new version) and ON CONFLICT refuses to
                // touch the same row twice. Dedupe deterministically — keep the
                // highest cursor value per key. NULLS LAST: Postgres sorts NULL
                // first under DESC, so a version with a NULL cursor beat the
                // newest one (P2).
                let order = match &self.cursor_col {
                    Some(c) => format!("{keys}, {} DESC NULLS LAST", quote_ident(c)),
                    None => keys.clone(),
                };
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(|e| Error::Transfer(format!("merge begin: {e}")))?;
                sqlx::query(&format!(
                    "INSERT INTO {} ({cols}){ovr} \
                     SELECT DISTINCT ON ({keys}) {cols} FROM {} ORDER BY {order} \
                     ON CONFLICT ({keys}) {action}",
                    self.final_t, self.staging_t
                ))
                .execute(&mut *tx)
                .await
                .map_err(|e| Error::Transfer(format!("merge upsert: {e}")))?;
                if let Some(wm) = &staged_wm {
                    self.write_state(&mut tx, wm, mode, rows).await?;
                }
                sqlx::query(&format!("DROP TABLE {}", self.staging_t))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| Error::Transfer(format!("drop staging: {e}")))?;
                tx.commit()
                    .await
                    .map_err(|e| Error::Transfer(format!("merge commit: {e}")))
            }
        }
    }
}

type CopyIn = sqlx::postgres::PgCopyIn<sqlx::pool::PoolConnection<sqlx::Postgres>>;

/// One `COPY … FROM STDIN` stream. Serial mode owns the copier directly; overlap mode
/// puts a 2-slot channel and a sender task in front of it.
pub(crate) enum PgCopyLoader {
    Serial(CopyIn),
    Overlap {
        /// A dropped sender without [`Msg::Finish`] makes the sender task ABORT
        /// the COPY so Postgres discards the partial stream (a clean close would
        /// commit it into staging — wasted WAL for data the swap will never use).
        tx: futures::channel::mpsc::Sender<Msg<Vec<u8>>>,
        /// Emptied chunk buffers coming back from the sender task for reuse.
        back: futures::channel::mpsc::Receiver<Vec<u8>>,
        /// Joined ONCE. `send` takes it when the sender task died — to report
        /// ITS error, not the closed channel — and the abort the engine runs
        /// next must not poll it again (`pipe::JoinOnce`).
        join: pipe::JoinOnce<Result<u64>>,
    },
}

impl PgCopyLoader {
    async fn open(pool: PgPool, copy_in_sql: String, overlap: bool) -> Result<Self> {
        if !overlap {
            let copier = pool
                .copy_in_raw(&copy_in_sql)
                .await
                .map_err(|e| Error::Transfer(format!("COPY IN: {e}")))?;
            return Ok(Self::Serial(copier));
        }
        use futures::StreamExt;
        let (tx, rx) = futures::channel::mpsc::channel::<Msg<Vec<u8>>>(2);
        // Sized to the buffers that can be in flight (2 channel slots + 1 in the
        // worker + 1 here); a full channel just drops the buffer instead of blocking.
        let (mut back_tx, back) = futures::channel::mpsc::channel::<Vec<u8>>(4);
        let join = tokio::spawn(async move {
            struct DetachOnAbort {
                conn: Option<sqlx::pool::PoolConnection<sqlx::Postgres>>,
                clean: bool,
            }
            impl Drop for DetachOnAbort {
                fn drop(&mut self) {
                    if !self.clean {
                        if let Some(c) = self.conn.take() {
                            drop(c.detach());
                        }
                    }
                }
            }
            let mut guard = DetachOnAbort {
                conn: Some(
                    pool.acquire()
                        .await
                        .map_err(|e| Error::Transfer(format!("COPY IN: {e}")))?,
                ),
                clean: false,
            };
            let mut copier = guard
                .conn
                .as_mut()
                .expect("conn")
                .copy_in_raw(&copy_in_sql)
                .await
                .map_err(|e| Error::Transfer(format!("COPY IN: {e}")))?;
            let mut rx = FinishMarked::new(rx);
            while let Some(item) = rx.next().await {
                match item {
                    Ok(mut buf) => {
                        copier
                            .send(&buf[..])
                            .await
                            .map(|_| ())
                            .map_err(|e| Error::Transfer(format!("pg send: {e}")))?;
                        buf.clear();
                        let _ = back_tx.try_send(buf);
                    }
                    Err(_) => {
                        if copier.abort("apitap: source failed").await.is_ok() {
                            guard.clean = true;
                        }
                        return Err(Error::Transfer("copy aborted".into()));
                    }
                }
            }
            let rows = copier
                .finish()
                .await
                .map_err(|e| Error::Transfer(format!("pg finish: {e}")))?;
            guard.clean = true;
            Ok(rows)
        });
        Ok(Self::Overlap {
            tx,
            back,
            join: pipe::JoinOnce::new(join),
        })
    }
}

impl Loader for PgCopyLoader {
    fn reclaim(&mut self) -> Option<Vec<u8>> {
        match self {
            Self::Serial(_) => None,
            Self::Overlap { back, .. } => back.try_recv().ok(),
        }
    }

    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        match self {
            Self::Serial(copier) => copier
                .send(buf)
                .await
                .map(|_| ())
                .map_err(|e| Error::Transfer(format!("pg send: {e}"))),
            Self::Overlap { tx, join, .. } => {
                use futures::SinkExt;
                let sent = crate::shutdown::race_exit(tx.send(Msg::Buf(buf))).await.map_err(|()| crate::pipeline::bootstrap_exit_error())?;
                if sent.is_err() {
                    // Sender died — surface ITS error, not the closed channel.
                    // Taking the handle is what keeps the abort that follows
                    // from polling a task that has already ended.
                    return Err(match join.join().await {
                        Some(Ok(Ok(_))) => Error::Transfer("pg copy closed early".into()),
                        Some(Ok(Err(e))) => e,
                        Some(Err(e)) => Error::Transfer(format!("join: {e}")),
                        None => Error::Transfer(
                            "pg copy closed early: the sender task had already ended".into(),
                        ),
                    });
                }
                Ok(())
            }
        }
    }

    async fn finish(self) -> Result<u64> {
        match self {
            Self::Serial(copier) => copier
                .finish()
                .await
                .map_err(|e| Error::Transfer(format!("pg finish: {e}"))),
            Self::Overlap {
                mut tx, mut join, ..
            } => {
                use futures::SinkExt;
                match crate::shutdown::race_exit(tx.send(Msg::Finish)).await {
                    Err(()) => {
                        drop(tx);
                        let _ = join.join_or_abort_on_exit(std::time::Duration::from_millis(1500)).await;
                        return Err(crate::pipeline::bootstrap_exit_error());
                    }
                    Ok(Err(_)) => {
                        // Sender died before it could be told this is a finish —
                        // surface ITS error, not the closed channel.
                        return Err(match join.join().await {
                            Some(Ok(Ok(_))) => Error::Transfer("pg copy closed early".into()),
                            Some(Ok(Err(e))) => e,
                            Some(Err(e)) => Error::Transfer(format!("join: {e}")),
                            None => Error::Transfer(
                                "pg copy closed early: the sender task had already ended".into(),
                            ),
                        });
                    }
                    Ok(Ok(())) => {}
                }
                drop(tx); // close the channel; the sender task then finishes the COPY
                match join.join_or_exit(std::time::Duration::from_millis(1500)).await {
                    Err(()) => Err(crate::pipeline::bootstrap_exit_error()),
                    Ok(Some(Ok(r))) => r,
                    Ok(Some(Err(e))) => Err(Error::Transfer(format!("join: {e}"))),
                    // Nothing left to wait for, so nothing proved the COPY committed.
                    Ok(None) => Err(Error::Transfer("pg copy closed early".into())),
                }
            }
        }
    }

    async fn abort(self, cause: Error) -> Error {
        match self {
            // Dropping the copier aborts the COPY server-side; rows never persist.
            Self::Serial(copier) => {
                let _ = crate::shutdown::timeout_reserved(std::time::Duration::from_millis(1500), copier.abort("apitap: source failed")).await;
            }
            Self::Overlap { tx, mut join, .. } => {
                // No `Finish`: dropping the sender makes the adapter hand the
                // task a `DROPPED` error, which aborts the COPY server-side.
                drop(tx);
                // `None` = `send` already joined this task to report the
                // server-side COPY failure; there is nothing left in flight to
                // wait for, and polling the handle again is a panic.
                let _ = join.join_or_abort_on_exit(std::time::Duration::from_millis(1500)).await;
            }
        }
        cause
    }
}

/// A destination with rows, no state row and a NULL cursor in every row has
/// no watermark — and "no watermark" is not "copy everything": that landed
/// every row a second time on each run (deep review 3, R12; Iceberg's D22
/// twin refuses the same way).
pub(crate) fn null_cursor_refusal(table: &str, cursor: &str) -> Error {
    Error::InvalidInput(format!(
        "{table}: every row of the destination has a NULL '{cursor}', so there is no \
         watermark to resume an append from — use a cursor the rows carry, or \
         mode='replace'"
    ))
}

#[cfg(test)]
mod tests {
    /// P2: the state-table create race is recognised by SQLSTATE in any language.
    #[test]
    fn a_create_race_is_recognised_by_sqlstate() {
        assert!(super::is_create_race(
            Some("42P07"),
            "Relation »_apitap_state« existiert bereits"
        ));
        assert!(super::is_create_race(
            Some("23505"),
            "doppelter Schlüsselwert"
        ));
        assert!(super::is_create_race(None, "relation \"x\" already exists"));
        assert!(!super::is_create_race(Some("42501"), "permission denied"));
    }

    /// P2: a 64-byte destination name is refused, not cut; 63 bytes fits.
    #[test]
    fn identifiers_past_63_bytes_are_refused() {
        assert!(super::check_ident_len("public", &"x".repeat(63)).is_ok());
        let e = super::check_ident_len("public", &"x".repeat(64))
            .unwrap_err()
            .to_string();
        assert!(e.contains("64 bytes"), "{e}");
        assert!(super::check_ident_len(&"s".repeat(64), "t").is_err());
    }

    use super::*;

    #[test]
    fn pg_types_for_deliveries_match_the_lossless_map() {
        assert_eq!(
            pg_type_of(&Delivered::Int {
                bytes: 2,
                unsigned: false
            }),
            "smallint"
        );
        // Unsigned widens so the value always fits (Postgres has no unsigned ints).
        assert_eq!(
            pg_type_of(&Delivered::Int {
                bytes: 2,
                unsigned: true
            }),
            "integer"
        );
        assert_eq!(
            pg_type_of(&Delivered::Int {
                bytes: 4,
                unsigned: true
            }),
            "bigint"
        );
        assert_eq!(
            pg_type_of(&Delivered::Int {
                bytes: 8,
                unsigned: true
            }),
            "numeric(20,0)"
        );
        assert_eq!(
            pg_type_of(&Delivered::Decimal { p: 20, s: 0 }),
            "numeric(20,0)"
        );
        assert_eq!(pg_type_of(&Delivered::Decimal { p: 0, s: 0 }), "numeric");
        assert_eq!(pg_type_of(&Delivered::Json), "jsonb");
        assert_eq!(
            pg_type_of(&Delivered::DateTime { utc: true }),
            "timestamptz(6)"
        );
        assert_eq!(pg_type_of(&Delivered::Bytes), "bytea");
    }
}
