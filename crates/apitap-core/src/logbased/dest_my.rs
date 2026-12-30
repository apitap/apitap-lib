//! log_based apply into MySQL — one InnoDB transaction carries the key
//! delete-join, the plain bulk insert (LOAD DATA into a TEMPORARY twin), the
//! residue, the watermark and the lease renewal, so the guarantee matches the
//! Postgres apply.
//!
//! A WAL TRUNCATE is applied O(1) under the fence: the lease row is renewed
//! while held, and the TRUNCATE's implicit commit publishes that renewal as
//! the statement begins. The temporary twins are created BEFORE the
//! transaction: with GTID consistency enforced, CREATE TEMPORARY TABLE inside
//! one is error 1787.
//!
//! Every statement that reaches a connection is in `mod store`; the apply body
//! writes through the `MyTx` it is handed.

use crate::dialect::mysql::my_ident;
use crate::error::{Error, Result};
use crate::lease::Watermark;
use crate::logbased::collapse::{Collapsed, ResidueOp};
use crate::logbased::replay::WindowId;
use crate::logbased::rowtext::{
    bytea_hex, raw_bytes_hex, render_my_key, render_my_row, row_key_refs, strip_utc_offset,
    MyColKind, BOOL_OID, BYTEA_OID, TIMESTAMPTZ_OID, TIMETZ_OID,
};
use crate::logbased::window::{Layout, TableWindow};
use crate::sink::mysql::sql_lit;
use crate::wire::pgoutput::Cell;
use std::collections::{HashMap, HashSet};

pub(crate) use store::{MyStore, MyTx};

use crate::naming::STATE_CURSOR_LSN as STATE_CURSOR;

/// `dest_table` may arrive schema-qualified; the MySQL database comes from the
/// URL, so only the bare name addresses the table (same trim as the sink).
fn bare(dest_table: &str) -> &str {
    dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t)
}

pub(crate) struct MyDest {
    store: MyStore,
}

impl MyDest {
    pub(crate) fn connect(url: &str) -> Result<Self> {
        Ok(Self {
            store: MyStore::connect(url)?,
        })
    }

    /// The store: the lease, the guard and the units a run's tenure takes.
    pub(crate) fn store(&self) -> &MyStore {
        &self.store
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
        self.store.user_columns(dest_table).await
    }

    /// The bootstrap's replace path may or may not have carried the PK into
    /// the created table — ensure it, inside the unit whose close writes the
    /// state row.
    pub(crate) async fn bootstrap_finish(
        &self,
        u: &mut MyTx,
        dest_table: &str,
        pk_cols: &[String],
    ) -> Result<()> {
        let has_pk: Option<u64> = u
            .catalog_first(
                "SELECT COUNT(*) FROM information_schema.table_constraints \
                 WHERE table_schema = ? AND table_name = ? \
                   AND constraint_type = 'PRIMARY KEY'",
                bare(dest_table),
            )
            .await?;
        if has_pk.unwrap_or(0) == 0 {
            let pklist = pk_cols
                .iter()
                .map(|c| my_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let ft = u.fq(bare(dest_table));
            u.owned_ddl(&format!("ALTER TABLE {ft} ADD PRIMARY KEY ({pklist})"))
                .await?;
        }
        Ok(())
    }

    /// Apply one collapsed window through the unit (see module docs for the
    /// TRUNCATE); its close writes the watermark named here.
    pub(crate) async fn apply(
        &self,
        u: &mut MyTx,
        dest_table: &str,
        w: Option<&TableWindow<Collapsed>>,
        id: &WindowId,
        source_id: &str,
    ) -> Result<(u64, Watermark)> {
        apply_unit(u, dest_table, w, id, source_id).await
    }
}

/// One key column of the delete twin: the destination column's type, with
/// its character set and collation when it has them.
fn twin_col_ddl(name: &str, ty: &str, cs: Option<&str>, coll: Option<&str>) -> String {
    let mut d = format!("{} {ty}", my_ident(name));
    if let (Some(cs), Some(co)) = (cs, coll) {
        d.push_str(&format!(" CHARACTER SET {cs} COLLATE {co}"));
    }
    d
}

/// B315 / B336: Effective column rendering kinds for MySQL CDC apply.
///
/// On the MySQL binlog lane, `Layout::oids()` are all 0 (Postgres-only, kept
/// zero because other destinations such as `dest_pg` use all-zero OIDs to
/// detect raw-byte MySQL streams). `wire/mybinlog.rs` renders `TIMESTAMP` /
/// `TIMESTAMP2` cells with a trailing `+00` UTC offset and binary / `BIT`
/// cells as raw bytes; `Layout::from_mysql` records those columns via
/// `Delivered::DateTime { utc: true }` and `Delivered::Bytes`. Map them to
/// `MyColKind` strictly local to `rowtext.rs`/`dest_my.rs` so `LOAD DATA`
/// rows, delete keys, and residue `WHERE`/literal clauses handle UTC offsets
/// and raw binary bytes strictly by column type — never guessing from text.
fn effective_my_kinds(layout: &Layout) -> Vec<MyColKind> {
    layout
        .oids()
        .iter()
        .enumerate()
        .map(|(i, &oid)| match oid {
            BYTEA_OID => MyColKind::PgBytea,
            BOOL_OID => MyColKind::Bool,
            TIMESTAMPTZ_OID | TIMETZ_OID => MyColKind::UtcOffset,
            0 => match layout.delivered().get(i) {
                Some(Some(crate::plan::Delivered::DateTime { utc: true })) => MyColKind::UtcOffset,
                Some(Some(crate::plan::Delivered::Bytes)) => MyColKind::RawBytes,
                _ => MyColKind::Plain,
            },
            _ => MyColKind::Plain,
        })
        .collect()
}

/// B341: Post-hex `LOAD DATA LOCAL INFILE` chunk ceiling (4 MiB, matching
/// `dest_pg.rs`). Hex-encoding binary columns doubles wire size, so flushing
/// `_ap_del` and `_ap_up` at row boundaries near 4 MiB keeps peak RAM bounded
/// inside a 256 MiB container. Every chunk loads inside the SAME `MyTx`
/// transaction, warnings are checked after EVERY chunk (catching warning 1301
/// when `UNHEX` exceeds `max_allowed_packet`, while keeping `[1062]` allowed on
/// `_ap_del` for collation-equivalent duplicates split across chunks), and
/// `DELETE JOIN` / `INSERT INTO final` run once after the final chunk. A
/// single row larger than 4 MiB is flushed whole as one chunk. Any mid-chunk
/// failure rolls back the entire `MyTx`, leaving the final table and watermark
/// untouched.
const MY_LOAD_CHUNK_BYTES: usize = 4 << 20;

/// Accumulates already-rendered `LOAD DATA` rows/keys and flushes strictly at
/// row boundaries once adding the next line would exceed `max_bytes` (or once
/// the buffer reaches `max_bytes`). A single line larger than `max_bytes` is
/// flushed intact in its own chunk.
struct LoadChunker {
    buf: Vec<u8>,
    max_bytes: usize,
}

impl LoadChunker {
    fn new(max_bytes: usize, init_cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(init_cap.min(max_bytes)),
            max_bytes,
        }
    }

    fn push_line(&mut self, line: &[u8]) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let first = if !self.buf.is_empty() && self.buf.len() + line.len() > self.max_bytes {
            Some(std::mem::take(&mut self.buf))
        } else {
            None
        };
        self.buf.extend_from_slice(line);
        let second = if self.buf.len() >= self.max_bytes {
            Some(std::mem::take(&mut self.buf))
        } else {
            None
        };
        (first, second)
    }

    fn finish(self) -> Option<Vec<u8>> {
        (!self.buf.is_empty()).then_some(self.buf)
    }
}

/// Apply one collapsed window for one table through the unit, and name the
/// watermark its close writes. A window with no traffic for this table writes
/// nothing but that mark. Columns, types and keys are the window's own layout.
async fn apply_unit(
    u: &mut MyTx,
    dest_table: &str,
    w: Option<&TableWindow<Collapsed>>,
    id: &WindowId,
    source_id: &str,
) -> Result<(u64, Watermark)> {
    let set = |rows: u64| Watermark::Set {
        table: dest_table.to_string(),
        source_id: source_id.to_string(),
        lsn: id.end(),
        rows,
    };
    let Some(w) = w else {
        // Foreign-table traffic only: nothing for our table, still advance.
        return Ok((0, set(0)));
    };
    let (c, l) = (w.body(), w.layout());
    let (wal_cols, pk_cols, pk_idx) = (l.cols(), l.key_cols(), l.key_idx());
    let eff_kinds = effective_my_kinds(l);
    let kinds: &[MyColKind] = &eff_kinds;
    let table = bare(dest_table);
    let ft = u.fq(table);
    let pk_kinds: Vec<MyColKind> = pk_idx.iter().map(|&i| kinds[i]).collect();

    // O(1) under the fence — see the module doc and `MyTx::owned_ddl`.
    if c.truncate {
        u.owned_ddl(&format!("TRUNCATE TABLE {ft}")).await?;
    }

    let clear = !c.deletes.is_empty() || !c.upserts.is_empty();
    if clear {
        // Key twin with the destination's own column types AND collations.
        // column_type carries no COLLATE, so a text key took the database
        // default (_ci) while apitap creates it binary: 'abc' and 'ABC' in one
        // window collided in the twin's primary key, the key load warned
        // 1062, and the window was refused on every rerun (P2-3).
        let col_types: Vec<(String, String, Option<String>, Option<String>)> = u
            .catalog(
                "SELECT column_name, column_type, character_set_name, collation_name \
                 FROM information_schema.columns WHERE table_schema = ? AND table_name = ?",
                table,
            )
            .await?;
        let type_of: HashMap<&str, (&str, Option<&str>, Option<&str>)> = col_types
            .iter()
            .map(|(n, t, cs, co)| (n.as_str(), (t.as_str(), cs.as_deref(), co.as_deref())))
            .collect();
        let ddl = pk_cols
            .iter()
            .map(|k| {
                let (ty, cs, co) = type_of.get(k.as_str()).ok_or_else(|| {
                    Error::Transfer(format!(
                        "log_based: PK column '{k}' missing at the MySQL destination"
                    ))
                })?;
                Ok(twin_col_ddl(k, ty, *cs, *co))
            })
            .collect::<Result<Vec<_>>>()?
            .join(", ");
        u.temp_ddl("DROP TEMPORARY TABLE IF EXISTS _ap_del").await?;
        // Keyed: sql_require_primary_key=ON refuses a temporary table without
        // a primary key too (MASTER M-52). The rows are a key set, so the key
        // costs nothing — LOAD DATA LOCAL skips a repeated key — and the join
        // below probes it.
        let pk = pk_cols
            .iter()
            .map(|k| my_ident(k))
            .collect::<Vec<_>>()
            .join(", ");
        u.temp_ddl(&format!(
            "CREATE TEMPORARY TABLE _ap_del ({ddl}, PRIMARY KEY ({pk})) ENGINE=InnoDB"
        ))
        .await?;
    }
    if !c.upserts.is_empty() {
        u.temp_ddl("DROP TEMPORARY TABLE IF EXISTS _ap_up").await?;
        u.temp_ddl(&format!("CREATE TEMPORARY TABLE _ap_up LIKE {ft}"))
            .await?;
    }

    if clear {
        // Each key once. A key deleted and re-inserted in one window is in
        // both sets, and the twin's primary key made LOAD DATA LOCAL skip the
        // second copy with Warning 1062, which `no_warnings` refuses: the
        // window was cut the same way on every rerun (deep review D2).
        //
        // B341: raise `max_error_count` once for the session, then flush
        // `_ap_del` in 4 MiB post-hex row-boundary chunks inside this same
        // `MyTx`, checking `no_warnings_but("key load", &[1062])` after EVERY
        // chunk so collation-equivalent keys split across chunks still treat
        // 1062 as allowed while warning 1301 (or any other warning) refuses
        // and rolls back the transaction.
        u.list_every_warning().await?;
        let mut chunker = LoadChunker::new(MY_LOAD_CHUNK_BYTES, 1 << 20);
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        let mut line = Vec::new();
        for key in c.deletes.iter() {
            let refs: Vec<&[u8]> = key.iter().map(|k| k.as_slice()).collect();
            line.clear();
            render_my_key(&refs, &pk_kinds, &mut line)?;
            if seen.insert(line.clone()) {
                let (c1, c2) = chunker.push_line(&line);
                for chunk in [c1, c2].into_iter().flatten() {
                    u.load(
                        chunk,
                        |id| load_sql(id, "_ap_del", pk_cols, &pk_kinds),
                        "load keys",
                    )
                    .await?;
                    u.no_warnings_but("key load", &[1062]).await?;
                }
            }
        }
        for row in &c.upserts {
            line.clear();
            render_my_key(&row_key_refs(row, pk_idx), &pk_kinds, &mut line)?;
            if seen.insert(line.clone()) {
                let (c1, c2) = chunker.push_line(&line);
                for chunk in [c1, c2].into_iter().flatten() {
                    u.load(
                        chunk,
                        |id| load_sql(id, "_ap_del", pk_cols, &pk_kinds),
                        "load keys",
                    )
                    .await?;
                    u.no_warnings_but("key load", &[1062]).await?;
                }
            }
        }
        if let Some(chunk) = chunker.finish() {
            u.load(
                chunk,
                |id| load_sql(id, "_ap_del", pk_cols, &pk_kinds),
                "load keys",
            )
            .await?;
            // The twin is a key SET for the DELETE join. Two keys that are one
            // under the destination's collation ('Alice@X.com' -> 'alice@x.com'
            // in a _ci column, a trailing space under PAD SPACE) are one row
            // there too, and the second is skipped with 1062. The byte dedupe
            // above cannot see that; refusing 1062 stopped the lane on every
            // rerun (deep review 2, N4). Any other warning still refuses.
            u.no_warnings_but("key load", &[1062]).await?;
        }
        let join = pk_cols
            .iter()
            .map(|k| format!("t.{k} = d.{k}", k = my_ident(k)))
            .collect::<Vec<_>>()
            .join(" AND ");
        u.exec(
            &format!("DELETE t FROM {ft} t JOIN _ap_del d ON {join}"),
            "delete join",
        )
        .await?;
    }

    if !c.upserts.is_empty() {
        // B341: render row-by-row into a 4 MiB post-hex chunker and flush
        // `_ap_up` inside this same `MyTx`, verifying `no_warnings("row load")`
        // after EVERY chunk to catch MySQL warning 1301 (`UNHEX` exceeding
        // `max_allowed_packet`) instead of silently inserting NULL.
        let mut chunker = LoadChunker::new(MY_LOAD_CHUNK_BYTES, 4 << 20);
        let mut line = Vec::new();
        for row in &c.upserts {
            line.clear();
            render_my_row(row, kinds, &mut line)?;
            let (c1, c2) = chunker.push_line(&line);
            for chunk in [c1, c2].into_iter().flatten() {
                u.load(
                    chunk,
                    |id| load_sql(id, "_ap_up", wal_cols, kinds),
                    "load rows",
                )
                .await?;
                u.no_warnings("row load").await?;
            }
        }
        if let Some(chunk) = chunker.finish() {
            u.load(
                chunk,
                |id| load_sql(id, "_ap_up", wal_cols, kinds),
                "load rows",
            )
            .await?;
            u.no_warnings("row load").await?;
        }
        let collist = wal_cols
            .iter()
            .map(|c| my_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        // No ON DUPLICATE KEY: the delete phase already cleared every key.
        u.exec(
            &format!("INSERT INTO {ft} ({collist}) SELECT {collist} FROM _ap_up"),
            "bulk insert",
        )
        .await?;
    }

    // Residue tail: serial, ordered.
    let moot = crate::logbased::collapse::deleted_later(&c.residue);
    for (op, &moot) in c.residue.iter().zip(&moot) {
        // The row a zero-match must not hide (P2): affected rows on MySQL
        // count CHANGED rows, so the check is a probe, not the count.
        let mut must_find: Option<(&'static str, &crate::logbased::collapse::Key)> = None;
        let sql = match op {
            ResidueOp::MaskedUpdate { key, row } => {
                let sets = wal_cols
                    .iter()
                    .zip(row.iter().zip(kinds.iter()))
                    .filter(|(cname, (cell, _))| {
                        !matches!(cell, Cell::UnchangedToast) && !pk_cols.contains(cname)
                    })
                    .map(|(cname, (cell, &kind))| {
                        Ok(format!("{} = {}", my_ident(cname), my_literal(cell, kind)?))
                    })
                    .collect::<Result<Vec<_>>>()?
                    .join(", ");
                if sets.is_empty() {
                    continue;
                }
                must_find = Some(("masked", key));
                format!(
                    "UPDATE {ft} SET {sets} WHERE {}",
                    key_pred(pk_cols, key, &pk_kinds)?
                )
            }
            ResidueOp::Upsert { row } => {
                let collist = wal_cols
                    .iter()
                    .map(|c| my_ident(c))
                    .collect::<Vec<_>>()
                    .join(", ");
                let vals = row
                    .iter()
                    .zip(kinds.iter())
                    .map(|(cell, &kind)| my_literal(cell, kind))
                    .collect::<Result<Vec<_>>>()?
                    .join(", ");
                let updates = wal_cols
                    .iter()
                    .filter(|cname| !pk_cols.contains(cname))
                    .map(|cname| format!("{q} = VALUES({q})", q = my_ident(cname)))
                    .collect::<Vec<_>>()
                    .join(", ");
                if updates.is_empty() {
                    format!("INSERT IGNORE INTO {ft} ({collist}) VALUES ({vals})")
                } else {
                    format!(
                        "INSERT INTO {ft} ({collist}) VALUES ({vals}) \
                         ON DUPLICATE KEY UPDATE {updates}"
                    )
                }
            }
            ResidueOp::Delete { key } => {
                format!(
                    "DELETE FROM {ft} WHERE {}",
                    key_pred(pk_cols, key, &pk_kinds)?
                )
            }
            ResidueOp::Rekey {
                old_key,
                new_key,
                row,
            } => {
                must_find = Some(("move", new_key));
                // Move the row rather than delete-and-reinsert: the columns
                // this UPDATE does not name keep their values, and the
                // TOASTed cell the source did not resend is one of them.
                // The PK columns ARE included, unlike MaskedUpdate — moving
                // the key is the point.
                let sets = wal_cols
                    .iter()
                    .zip(row.iter().zip(kinds.iter()))
                    .filter(|(_, (cell, _))| !matches!(cell, Cell::UnchangedToast))
                    .map(|(cname, (cell, &kind))| {
                        Ok(format!("{} = {}", my_ident(cname), my_literal(cell, kind)?))
                    })
                    .collect::<Result<Vec<_>>>()?
                    .join(", ");
                if sets.is_empty() {
                    // Unreachable: the key changed, so a PK column carries
                    // a real value.
                    continue;
                }
                // Idempotent on replay: after the move the old key is gone,
                // so a re-applied window matches nothing.
                format!(
                    "UPDATE {ft} SET {sets} WHERE {}",
                    key_pred(pk_cols, old_key, &pk_kinds)?
                )
            }
        };
        u.exec(&sql, "residue").await?;
        if let (Some((kind, key)), false) = (must_find, moot) {
            let probe = format!(
                "SELECT 1 FROM {ft} WHERE {} LIMIT 1",
                key_pred(pk_cols, key, &pk_kinds)?
            );
            if !u.exists(&probe, "residue probe").await? {
                return Err(crate::logbased::dest_pg::missing_row(dest_table, kind, key));
            }
        }
    }

    Ok((c.events, set(c.events)))
}

/// Everything that holds a connection. See the module doc.
mod store {
    use super::{bare, state_upsert_sql};
    use crate::dialect::mysql::my_ident;
    use crate::error::{Error, Result};
    use crate::guard::GuardStore;
    use crate::lease::{
        no_longer_holds, owned_margin_secs, owner_verdict, ttl_secs, Fence, Lease, LeaseStore,
        Watermark,
    };
    use crate::sink::mysql::{lease_t, sql_lit, MyGuard, MySqlShared, MySqlSink};
    use mysql_async::prelude::Queryable;

    pub(crate) struct MyStore {
        shared: MySqlShared,
        state_ready: std::sync::atomic::AtomicBool,
    }

    /// One fenced unit on one connection. No transaction until the first
    /// write (`begin`); what runs before it is catalog reads, the temporary
    /// twins and the owned DDL. Dropped without `close_unit`, it rolls back.
    pub(crate) struct MyTx {
        conn: Option<mysql_async::Conn>,
        shared: MySqlShared,
        keys: Vec<String>,
        token: String,
        in_tx: bool,
        twins: bool,
        /// B288: original server error when `SET SESSION max_error_count = 65535`
        /// was refused with MySQL error 1227 so the connection fell back to the
        /// server default cap.
        max_error_count_denied: Option<String>,
    }

    pub(super) fn is_mysql_server_code_1227(err: &mysql_async::Error) -> bool {
        matches!(err, mysql_async::Error::Server(se) if se.code == 1227)
    }

    pub(super) fn format_warning_refusal(
        what: &str,
        total: u32,
        visible: usize,
        said: &str,
        max_error_count_denied: Option<&str>,
        allow: &[u32],
        all_visible_allowed: bool,
    ) -> String {
        if let Some(denied) = max_error_count_denied {
            if !allow.is_empty() && (visible as u32) < total && all_visible_allowed {
                return format!(
                    "log_based: mysql max_error_count: {denied}. The {what} raised {total} \
                     warning(s) and only {visible} were visible, so the window was refused: \
                     a hidden warning can mean that a value was changed."
                );
            }
        }
        format!(
            "log_based: the {what} raised {total} warning(s), and a warning here means a \
             value was CHANGED to fit — LOAD DATA LOCAL cannot refuse a row, it can \
             only report afterwards. Refusing the window rather than leaving a \
             value the source never had. MySQL said: {said}"
        )
    }

    fn my_err(what: &'static str) -> impl Fn(mysql_async::Error) -> Error {
        move |e| Error::Transfer(format!("log_based: mysql {what}: {e}"))
    }

    /// One step of `MyTx::owned_ddl`. The plan is pure so its order — which
    /// IS the argument for why the DDL is safe — is testable.
    #[derive(Debug)]
    pub(super) enum Step {
        /// Run it.
        Run(String),
        /// Run it; the key's row must come back (it is the owner's).
        Lock(String),
        /// Run it; the row must come back with `collected = 0`.
        Check(String),
        /// The DDL itself. Its implicit commit ends the transaction.
        Ddl(String),
    }

    // What the order test reads; the executor matches on the variant itself,
    // so outside the tests this accessor would be dead code.
    #[cfg(test)]
    impl Step {
        pub(super) fn sql(&self) -> &str {
            match self {
                Step::Run(s) | Step::Lock(s) | Step::Check(s) | Step::Ddl(s) => s,
            }
        }
    }

    pub(super) fn my_owned_ddl_plan(
        lease: &str,
        keys: &[String],
        token: &str,
        ttl: u64,
        margin: u64,
        sql: &str,
    ) -> Vec<Step> {
        let who = |k: &str| {
            format!(
                "dest_key = '{}' AND token = '{}'",
                sql_lit(k),
                sql_lit(token)
            )
        };
        let mut sorted: Vec<&String> = keys.iter().collect();
        sorted.sort();
        let mut v = vec![Step::Run("START TRANSACTION".into())];
        for k in &sorted {
            v.push(Step::Lock(format!(
                "SELECT 1 FROM {lease} WHERE {} AND collected = 0 FOR UPDATE",
                who(k)
            )));
        }
        for k in &sorted {
            v.push(Step::Run(format!(
                "UPDATE {lease} SET expires_at = UTC_TIMESTAMP(6) + INTERVAL {ttl} SECOND \
                 WHERE {} AND collected = 0",
                who(k)
            )));
            v.push(Step::Check(format!(
                "SELECT collected FROM {lease} WHERE {}",
                who(k)
            )));
        }
        v.push(Step::Run(format!(
            "SET SESSION lock_wait_timeout = {margin}"
        )));
        v.push(Step::Ddl(sql.to_string()));
        v.push(Step::Run("SET SESSION lock_wait_timeout = DEFAULT".into()));
        v
    }

    impl MyTx {
        fn conn(&mut self) -> &mut mysql_async::Conn {
            self.conn.as_mut().expect("unit connection")
        }

        pub(crate) fn fq(&self, table: &str) -> String {
            format!("{}.{}", my_ident(self.shared.db()), my_ident(table))
        }

        /// A catalog read about `table` in this database, outside any
        /// transaction.
        pub(crate) async fn catalog<T>(&mut self, sql: &str, table: &str) -> Result<Vec<T>>
        where
            T: mysql_async::prelude::FromRow + Send + 'static,
        {
            let db = self.shared.db().to_string();
            self.conn()
                .exec(sql, (db, table))
                .await
                .map_err(my_err("catalog"))
        }

        pub(crate) async fn catalog_first<T>(&mut self, sql: &str, table: &str) -> Result<Option<T>>
        where
            T: mysql_async::prelude::FromRow + Send + 'static,
        {
            let db = self.shared.db().to_string();
            self.conn()
                .exec_first(sql, (db, table))
                .await
                .map_err(my_err("catalog"))
        }

        /// `CREATE/DROP TEMPORARY TABLE` only, and only before the
        /// transaction: inside one, GTID consistency refuses it (1787).
        pub(crate) async fn temp_ddl(&mut self, sql: &str) -> Result<()> {
            let s = sql.trim_start().to_ascii_uppercase();
            if !(s.starts_with("CREATE TEMPORARY TABLE") || s.starts_with("DROP TEMPORARY TABLE")) {
                return Err(Error::Transfer(format!("internal: temp_ddl given {sql}")));
            }
            if self.in_tx {
                return Err(Error::Transfer(
                    "internal: temporary DDL inside the unit's transaction".into(),
                ));
            }
            self.twins = true;
            self.conn()
                .query_drop(sql)
                .await
                .map_err(my_err("temp ddl"))
        }

        /// Open the transaction and take every lease row `FOR UPDATE` as its
        /// first statements. Idempotent. No row, or a collected one, is not
        /// an owner: 0.56.0 read "no lease" as "nothing to fence" and wrote.
        async fn begin(&mut self) -> Result<()> {
            if self.in_tx {
                return Ok(());
            }
            let lease = lease_t(self.shared.db());
            let (keys, token) = (self.keys.clone(), self.token.clone());
            self.conn()
                .query_drop("START TRANSACTION")
                .await
                .map_err(my_err("begin"))?;
            self.in_tx = true;
            let mut sorted = keys.clone();
            sorted.sort();
            for k in &sorted {
                let held: Option<(i32,)> = match self
                    .conn()
                    .exec_first(
                        format!("SELECT 1 FROM {lease} WHERE dest_key = ? AND token = ? AND collected = 0 FOR UPDATE"),
                        (k, &token),
                    )
                    .await
                {
                    Ok(r) => r,
                    Err(mysql_async::Error::Server(e)) if e.code == 1146 => None,
                    Err(e) => return Err(Error::Transfer(format!("log_based: fence: {e}"))),
                };
                if held.is_none() {
                    return Err(no_longer_holds(&keys));
                }
            }
            Ok(())
        }

        /// A write inside the fenced transaction.
        pub(crate) async fn exec(&mut self, sql: &str, what: &'static str) -> Result<()> {
            self.begin().await?;
            self.conn().query_drop(sql).await.map_err(my_err(what))
        }

        /// Whether `sql` (a `SELECT 1 .. LIMIT 1`) finds a row, in the
        /// fenced transaction.
        pub(crate) async fn exists(&mut self, sql: &str, what: &'static str) -> Result<bool> {
            self.begin().await?;
            self.conn()
                .query_first::<u8, _>(sql)
                .await
                .map(|r| r.is_some())
                .map_err(my_err(what))
        }

        /// LOAD DATA LOCAL of `body` inside the fenced transaction; `sql_of`
        /// spells the statement for the registered infile id.
        pub(crate) async fn load(
            &mut self,
            body: Vec<u8>,
            sql_of: impl FnOnce(u64) -> String,
            what: &'static str,
        ) -> Result<()> {
            self.begin().await?;
            let id = self.shared.register_infile(body);
            let sql = sql_of(id);
            if let Err(e) = self.conn().query_drop(&sql).await {
                self.shared.forget_infile(id);
                return Err(Error::Transfer(format!(
                    "log_based: mysql {what}: {}",
                    crate::sink::mysql::infile_remedy(&e.to_string())
                )));
            }
            Ok(())
        }

        /// Fail if the statement just run raised warnings.
        ///
        /// `LOAD DATA LOCAL INFILE` is the exception to strict mode, by design
        /// and by documentation: with LOCAL the server cannot stop the client
        /// mid-file, so it behaves "as if IGNORE were specified" and downgrades
        /// every data error to a warning — including "Data too long for
        /// column". So a CDC apply into a destination column narrower than the
        /// value can TRUNCATE and still report success. Reading the warning
        /// count costs one round-trip per load and turns that back into an
        /// error, quoting what the server said.
        pub(crate) async fn no_warnings(&mut self, what: &str) -> Result<()> {
            self.no_warnings_but(what, &[]).await
        }

        /// Make SHOW WARNINGS list as many warnings as the server allows
        /// (max_error_count is 1024 on MySQL 8, 64 on MariaDB): the key load's
        /// 1062 allowance needs every warning listed, and a bulk case-only
        /// key normalisation collides more than the default (R7/R17).
        ///
        /// B288: on MySQL 8.0/8.4, setting `max_error_count` requires the global
        /// `SESSION_VARIABLES_ADMIN` or `SYSTEM_VARIABLES_ADMIN` privilege. If
        /// the server refuses with error code 1227, fall back to the server's
        /// default cap — `no_warnings_but` still compares `SHOW WARNINGS` row
        /// count against `SHOW COUNT(*) WARNINGS`, so hidden warnings can never
        /// slip through silently. Any other error still stops the pipeline.
        pub(crate) async fn list_every_warning(&mut self) -> Result<()> {
            match self
                .conn()
                .query_drop("SET SESSION max_error_count = 65535")
                .await
            {
                Ok(()) => {
                    self.max_error_count_denied = None;
                    Ok(())
                }
                Err(ref e) if is_mysql_server_code_1227(e) => {
                    self.max_error_count_denied = Some(e.to_string());
                    Ok(())
                }
                Err(e) => Err(Error::Transfer(format!(
                    "log_based: mysql max_error_count: {e}"
                ))),
            }
        }

        /// `no_warnings`, letting the codes in `allow` through. Only when every
        /// warning was listed: SHOW WARNINGS stops at max_error_count, and a
        /// warning nobody saw is not one that was allowed.
        pub(crate) async fn no_warnings_but(&mut self, what: &str, allow: &[u32]) -> Result<()> {
            // Diagnostic statements first, both of them: a SELECT clears the
            // diagnostics area, and with `SELECT @@warning_count` asked first
            // SHOW WARNINGS listed nothing (every refusal said "MySQL said:"
            // and no more), so no code could be checked (N4).
            let rows: Vec<(String, u32, String)> = self
                .conn()
                .query("SHOW WARNINGS")
                .await
                .map_err(|e| Error::Transfer(format!("log_based: mysql SHOW WARNINGS: {e}")))?;
            let n: Option<u32> = self
                .conn()
                .query_first("SHOW COUNT(*) WARNINGS")
                .await
                .map_err(|e| Error::Transfer(format!("log_based: mysql warning probe: {e}")))?;
            let total = n.unwrap_or(0);
            if total == 0 {
                return Ok(());
            }
            let all_visible_allowed =
                !allow.is_empty() && rows.iter().all(|(_, code, _)| allow.contains(code));
            if all_visible_allowed && rows.len() as u32 == total {
                return Ok(());
            }
            let said = rows
                .iter()
                .take(3)
                .map(|(lvl, code, msg)| format!("{lvl} {code}: {msg}"))
                .collect::<Vec<_>>()
                .join("; ");
            Err(Error::Transfer(format_warning_refusal(
                what,
                total,
                rows.len(),
                &said,
                self.max_error_count_denied.as_deref(),
                allow,
                all_visible_allowed,
            )))
        }

        /// DDL that writes the user's table — `TRUNCATE`, `ADD PRIMARY KEY` —
        /// under the fence, and still O(1).
        ///
        /// DDL implicitly commits, so it cannot ride the transaction. Instead:
        /// take every lease row, RENEW it, read it back uncollected, then run
        /// the DDL, whose implicit commit publishes the renewal the instant
        /// the statement begins. A collector needs the row lapsed, and it was
        /// just given a full TTL; the DDL's own wait for its metadata lock is
        /// bounded to half of that. 0.56.0 ran the TRUNCATE before the fence,
        /// so an evicted drain could empty a table its collector had already
        /// refilled; a `DELETE FROM` instead would be one huge transaction
        /// (1206 on a small buffer pool, a wedge on Group Replication and
        /// Galera).
        pub(crate) async fn owned_ddl(&mut self, sql: &str) -> Result<()> {
            if self.in_tx {
                return Err(Error::Transfer(
                    "internal: owned DDL inside the unit's transaction".into(),
                ));
            }
            let plan = my_owned_ddl_plan(
                &lease_t(self.shared.db()),
                &self.keys,
                &self.token,
                ttl_secs(),
                owned_margin_secs(),
                sql,
            );
            for step in &plan {
                match step {
                    Step::Run(s) => {
                        self.conn()
                            .query_drop(s.as_str())
                            .await
                            .map_err(my_err("owned ddl"))?;
                        if s == "START TRANSACTION" {
                            self.in_tx = true;
                        }
                    }
                    Step::Lock(s) | Step::Check(s) => {
                        let v: Option<(i32,)> = match self.conn().query_first(s.as_str()).await {
                            Ok(r) => r,
                            Err(mysql_async::Error::Server(e)) if e.code == 1146 => None,
                            Err(e) => {
                                return Err(Error::Transfer(format!("log_based: fence: {e}")))
                            }
                        };
                        let owner = match (step, v) {
                            (Step::Lock(_), Some(_)) => true,
                            (Step::Check(_), Some((c,))) => c == 0,
                            _ => false,
                        };
                        if !owner {
                            return Err(no_longer_holds(&self.keys));
                        }
                    }
                    Step::Ddl(s) => {
                        // The implicit commit happens here, whatever the outcome.
                        self.in_tx = false;
                        self.conn()
                            .query_drop(s.as_str())
                            .await
                            .map_err(my_err("owned ddl"))?;
                    }
                }
            }
            Ok(())
        }
    }

    impl Drop for MyTx {
        fn drop(&mut self) {
            let Some(mut conn) = self.conn.take() else {
                return;
            };
            let (in_tx, twins) = (self.in_tx, self.twins);
            if !(in_tx || twins) {
                return;
            }
            if let Ok(h) = tokio::runtime::Handle::try_current() {
                h.spawn(async move {
                    if in_tx {
                        let _ = conn.query_drop("ROLLBACK").await;
                    }
                    if twins {
                        let _ = conn
                            .query_drop("DROP TEMPORARY TABLE IF EXISTS _ap_del, _ap_up")
                            .await;
                    }
                });
            }
        }
    }

    impl MyStore {
        pub(crate) fn connect(url: &str) -> Result<Self> {
            Ok(Self {
                shared: MySqlSink::shared_pool(url)?,
                state_ready: Default::default(),
            })
        }

        pub(crate) fn my_guard(&self) -> MyGuard {
            MyGuard::new(self.shared.clone())
        }

        fn fq(&self, table: &str) -> String {
            format!("{}.{}", my_ident(self.shared.db()), my_ident(table))
        }

        /// Created outside any unit: CREATE TABLE implicitly commits.
        async fn ensure_state_table(&self, conn: &mut mysql_async::Conn) -> Result<()> {
            if self.state_ready.load(std::sync::atomic::Ordering::Relaxed) {
                return Ok(());
            }
            let fq = self.fq("_apitap_state");
            let ddl_err =
                |e: mysql_async::Error| Error::Transfer(format!("log_based: mysql state ddl: {e}"));
            conn.query_drop(crate::sink::mysql::state_table_ddl(&fq))
                .await
                .map_err(ddl_err)?;
            let stale: Option<u64> = conn
                .query_first(crate::sink::mysql::state_collation_probe(self.shared.db()))
                .await
                .map_err(ddl_err)?;
            if stale.unwrap_or(0) > 0 {
                conn.query_drop(crate::sink::mysql::state_collation_fix(&fq))
                    .await
                    .map_err(ddl_err)?;
            }
            self.state_ready
                .store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }

        /// This table's state row, whichever lane wrote it.
        ///
        /// Both spellings: the bulk lane keys the table bare (the database is
        /// the URL's), this lane keys it as it was handed, which may be
        /// `db.table`; the drain's own spelling ranks first. And NO predicate
        /// on mode: until 0.57.0 this read said `AND mode = 'log_based'`, so a
        /// table an `append` had built showed no row, looked fresh, and was
        /// re-bootstrapped over — its rows and its cursor state with it.
        pub(crate) async fn read_state(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<crate::naming::StateRow>> {
            let mut conn = self.shared.conn().await?;
            let row: Option<(Option<String>, Option<String>, Option<String>)> = match conn
                .exec_first(
                    format!(
                        "SELECT watermark, cursor_col, mode FROM {} \
                         WHERE dest_table IN (?, ?) AND source_id = ? \
                         ORDER BY (dest_table = ?) DESC LIMIT 1",
                        self.fq("_apitap_state")
                    ),
                    (bare(dest_table), dest_table, source_id, dest_table),
                )
                .await
            {
                Ok(r) => r,
                // No state table at all = fresh destination.
                Err(mysql_async::Error::Server(e)) if e.code == 1146 => return Ok(None),
                Err(e) => return Err(Error::Transfer(format!("log_based: mysql state: {e}"))),
            };
            Ok(row.map(|(wm, cursor, mode)| crate::naming::StateRow::new(wm, cursor, mode)))
        }

        pub(crate) async fn read_state_texts(
            &self,
            pairs: &[(&str, &str)],
        ) -> Result<std::collections::HashMap<(String, String), String>> {
            let mut out = std::collections::HashMap::new();
            if pairs.is_empty() {
                return Ok(out);
            }
            let mut conn = self.shared.conn().await?;
            for chunk in pairs.chunks(400) {
                let placeholders = vec!["?"; chunk.len()].join(",");
                let sql = format!(
                    "SELECT dest_table, source_id, watermark FROM {} \
                     WHERE source_id IN ({placeholders})",
                    self.fq("_apitap_state")
                );
                let params: Vec<mysql_async::Value> = chunk
                    .iter()
                    .map(|(_, sid)| mysql_async::Value::from(*sid))
                    .collect();
                let rows: Vec<(String, String, Option<String>)> = match conn
                    .exec(sql, mysql_async::Params::Positional(params))
                    .await
                {
                    Ok(r) => r,
                    Err(mysql_async::Error::Server(e)) if e.code == 1146 => return Ok(out),
                    Err(e) => return Err(Error::Transfer(format!("log_based: mysql state: {e}"))),
                };
                let mut raw_map: std::collections::HashMap<(String, String), String> =
                    std::collections::HashMap::new();
                for (dt, sid, wm) in rows {
                    if let Some(w) = wm {
                        raw_map.insert((dt, sid), w);
                    }
                }
                for &(dt, sid) in chunk {
                    if let Some(w) = raw_map
                        .get(&(dt.to_string(), sid.to_string()))
                        .or_else(|| raw_map.get(&(bare(dt).to_string(), sid.to_string())))
                    {
                        out.insert((dt.to_string(), sid.to_string()), w.clone());
                    }
                }
            }
            Ok(out)
        }

        pub(crate) async fn user_columns(&self, dest_table: &str) -> Result<Option<Vec<String>>> {
            let mut conn = self.shared.conn().await?;
            let rows: Vec<String> = conn
                .exec(
                    "SELECT CAST(column_name AS CHAR) FROM information_schema.columns \
                     WHERE table_schema = ? AND table_name = ? \
                     ORDER BY ordinal_position",
                    (self.shared.db(), bare(dest_table)),
                )
                .await
                .map_err(|e| Error::Transfer(format!("log_based: mysql user columns: {e}")))?;
            let cols: Vec<String> = rows
                .into_iter()
                .filter(|c| !c.starts_with("_apitap_"))
                .collect();
            Ok((!cols.is_empty()).then_some(cols))
        }

        /// The source relation oid this table was bootstrapped from (N7), if
        /// one was recorded — see `run::check_source_rels`.
        pub(crate) async fn source_rel(
            &self,
            dest_table: &str,
            source_id: &str,
        ) -> Result<Option<u32>> {
            let mut conn = self.shared.conn().await?;
            match conn
                .exec_first(
                    format!(
                        "SELECT relid FROM {} WHERE dest_table = ? AND source_id = ?",
                        self.fq("_apitap_source_rel")
                    ),
                    (bare(dest_table), source_id),
                )
                .await
            {
                Ok(r) => Ok(r),
                Err(mysql_async::Error::Server(e)) if e.code == 1146 => Ok(None),
                Err(e) => Err(Error::Transfer(format!("log_based: mysql source rel: {e}"))),
            }
        }

        /// Record (or move) the source relation oid of one table, beside
        /// `_apitap_state`. Outside any unit: CREATE TABLE implicitly commits.
        pub(crate) async fn set_source_rel(
            &self,
            dest_table: &str,
            source_id: &str,
            relid: u32,
        ) -> Result<()> {
            let fq = self.fq("_apitap_source_rel");
            let err = |e: mysql_async::Error| {
                Error::Transfer(format!("log_based: mysql source rel: {e}"))
            };
            let mut conn = self.shared.conn().await?;
            conn.query_drop(format!(
                "CREATE TABLE IF NOT EXISTS {fq} (\
                   dest_table VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, \
                   source_id VARCHAR(512) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, \
                   relid BIGINT UNSIGNED NOT NULL, \
                   PRIMARY KEY (dest_table, source_id)\
                 ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
            ))
            .await
            .map_err(err)?;
            conn.exec_drop(
                format!(
                    "INSERT INTO {fq} (dest_table, source_id, relid) VALUES (?, ?, ?) \
                     ON DUPLICATE KEY UPDATE relid = VALUES(relid)"
                ),
                (bare(dest_table), source_id, relid),
            )
            .await
            .map_err(err)
        }
    }

    impl LeaseStore for MyStore {
        fn lease_key(&self, dest_table: &str) -> String {
            format!("{}.{}", self.shared.db(), bare(dest_table))
        }

        async fn lease_open(&self, keys: &[String], token: &str) -> Result<()> {
            crate::sink::mysql::lease_open(self.shared.pool(), self.shared.db(), keys, token).await
        }

        async fn lease_renew(&self, keys: &[String], token: &str) -> Result<u64> {
            crate::sink::mysql::lease_renew(self.shared.pool(), self.shared.db(), keys, token).await
        }

        async fn lease_unclaimed(&self, token: &str) -> Result<Vec<String>> {
            crate::sink::mysql::lease_unclaimed(self.shared.pool(), self.shared.db(), token).await
        }

        async fn close_run(&self, _token: &str) -> Result<()> {
            Ok(())
        }
    }

    impl Fence for MyStore {
        type Unit<'a> = MyTx;

        fn guard(&self, dest_table: &str) -> (Box<dyn GuardStore + '_>, String) {
            (Box::new(self.my_guard()), bare(dest_table).to_string())
        }

        /// A connection with the apply session, and the state table. No
        /// transaction yet — see `MyTx`.
        async fn open_unit<'a>(&'a self, keys: &[String], token: &str) -> Result<MyTx> {
            let mut conn = self.shared.conn().await?;
            self.ensure_state_table(&mut conn).await?;
            // The bulk loader writes into a staging table it created itself,
            // so it can afford a relaxed session. This one writes into the
            // USER's table (and `_ap_up`, created via `LIKE {ft}` which copies
            // `AUTO_INCREMENT`): `sql_mode=''` would TRUNCATE an over-long value
            // with a warning nobody reads, and `unique_checks=0` would let a
            // duplicate land on a table with unique keys. STRICT alone does
            // not add NO_ZERO_DATE, so a MySQL source's '0000-00-00' still
            // applies. NO_AUTO_VALUE_ON_ZERO preserves explicit 0 values on
            // AUTO_INCREMENT columns instead of generating new IDs.
            // `foreign_key_checks=0` stays: a window applies each table
            // independently, and enforcing FKs would refuse an order that is
            // valid once the whole window has landed. The lock wait is stated,
            // not inherited: the lease calls on this pool set it to 1.
            conn.query_drop(super::CDC_APPLY_SESSION_SQL)
                .await
                .map_err(my_err("session"))?;
            Ok(MyTx {
                conn: Some(conn),
                shared: self.shared.clone(),
                keys: keys.to_vec(),
                token: token.to_string(),
                in_tx: false,
                twins: false,
                max_error_count_denied: None,
            })
        }

        /// Every mark, then per key the renewal and a READ of the row, judged
        /// by `owner_verdict` — never by an affected-row count — then COMMIT,
        /// then the twins go.
        async fn close_unit<'a>(
            &'a self,
            mut u: MyTx,
            _token: &str,
            marks: Vec<Watermark>,
        ) -> Result<()> {
            u.begin().await?;
            let state = self.fq("_apitap_state");
            for m in &marks {
                let sql = match m {
                    Watermark::Set {
                        table,
                        source_id,
                        lsn,
                        rows,
                    } => state_upsert_sql(&state, table, source_id, &lsn.to_string(), *rows),
                    Watermark::SetText {
                        table,
                        source_id,
                        value,
                    } => state_upsert_sql(&state, table, source_id, value, 0),
                    Watermark::Clear { table, source_id } => format!(
                        "DELETE FROM {state} WHERE dest_table = '{}' AND source_id = '{}'",
                        sql_lit(table),
                        sql_lit(source_id)
                    ),
                };
                u.conn()
                    .query_drop(sql)
                    .await
                    .map_err(my_err("state write"))?;
            }
            let lease = lease_t(self.shared.db());
            let (keys, token) = (u.keys.clone(), u.token.clone());
            for k in &keys {
                u.conn()
                    .exec_drop(
                        format!(
                            "UPDATE {lease} SET expires_at = UTC_TIMESTAMP(6) + INTERVAL ? SECOND \
                             WHERE dest_key = ? AND token = ? AND collected = 0"
                        ),
                        (ttl_secs(), k, &token),
                    )
                    .await
                    .map_err(my_err("lease renew"))?;
                let row: Option<(i32, i64)> = u
                    .conn()
                    .exec_first(
                        format!(
                            "SELECT collected, TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(6), expires_at) \
                             FROM {lease} WHERE dest_key = ? AND token = ?"
                        ),
                        (k, &token),
                    )
                    .await
                    .map_err(my_err("lease read"))?;
                owner_verdict(
                    row.map(|(c, e)| Lease {
                        expires_in: e,
                        collected: c != 0,
                    })
                    .as_ref(),
                    &keys,
                )?;
            }
            u.conn()
                .query_drop("COMMIT")
                .await
                .map_err(my_err("commit"))?;
            u.in_tx = false;
            if u.twins {
                // The pooled connection outlives this unit — don't leak the twins.
                u.conn()
                    .query_drop("DROP TEMPORARY TABLE IF EXISTS _ap_del, _ap_up")
                    .await
                    .map_err(my_err("temp cleanup"))?;
                u.twins = false;
            }
            Ok(())
        }
    }
}

/// Session settings for every CDC apply unit (`LOAD DATA` into `_ap_up`
/// created via `LIKE {ft}`, `INSERT INTO {ft} SELECT ... FROM _ap_up`, and
/// residue `INSERT`/`UPDATE`). `STRICT_ALL_TABLES` prevents silent truncation
/// or charset coercion without adding `NO_ZERO_DATE`; `NO_AUTO_VALUE_ON_ZERO`
/// preserves explicit `0` values on destination `AUTO_INCREMENT` columns
/// instead of rewriting them to generated IDs.
const CDC_APPLY_SESSION_SQL: &str = "SET time_zone='+00:00', foreign_key_checks=0, \
     sql_mode='STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO', innodb_lock_wait_timeout = 50";

/// The LOAD DATA statement for one staging twin: binary columns (Postgres
/// `bytea` and raw MySQL binary/`BIT`) ride as hex through a synthetic
/// positional user var and UNHEX back (same move as the bulk loader).
fn load_sql(id: u64, table: &str, cols: &[String], kinds: &[MyColKind]) -> String {
    let mut names = Vec::new();
    let mut sets = Vec::new();
    for (i, (name, &kind)) in cols.iter().zip(kinds.iter()).enumerate() {
        if matches!(kind, MyColKind::PgBytea | MyColKind::RawBytes) {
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
    format!(
        "LOAD DATA LOCAL INFILE 'apitap:{id}' INTO TABLE {table} \
         CHARACTER SET utf8mb4 \
         FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' \
         LINES TERMINATED BY '\\n' ({cols}){set_clause}",
        cols = names.join(", "),
    )
}

fn state_upsert_sql(
    state: &str,
    dest_table: &str,
    source_id: &str,
    watermark: &str,
    rows: u64,
) -> String {
    format!(
        "INSERT INTO {state} \
           (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
         VALUES ('{dt}','{sid}','{STATE_CURSOR}','{wm}','log_based',{rows},UTC_TIMESTAMP(6)) \
         ON DUPLICATE KEY UPDATE cursor_col=VALUES(cursor_col), \
           watermark=VALUES(watermark), mode=VALUES(mode), \
           last_rows=VALUES(last_rows), synced_at=VALUES(synced_at)",
        dt = sql_lit(dest_table),
        sid = sql_lit(source_id),
        wm = sql_lit(watermark),
    )
}

/// MySQL SQL literal for a residue value, typed by `MyColKind`.
fn my_literal(cell: &Cell, kind: MyColKind) -> Result<String> {
    let Cell::Text(t) = cell else {
        return Ok("NULL".into());
    };
    Ok(match kind {
        MyColKind::PgBytea => format!(
            "UNHEX('{}')",
            std::str::from_utf8(bytea_hex(t)?)
                .map_err(|_| Error::Transfer("log_based: non-UTF8 bytea hex".into()))?
        ),
        MyColKind::RawBytes => {
            // Hex literal `X'...'` works in both binary string context and
            // BIT(n) numeric WHERE context without lossy UTF-8 decoding.
            let mut buf = Vec::with_capacity(t.len() * 2 + 3);
            buf.extend_from_slice(b"X'");
            raw_bytes_hex(t, &mut buf);
            buf.push(b'\'');
            String::from_utf8(buf).expect("uppercase hex literal is ASCII")
        }
        MyColKind::Bool => (if &t[..] == b"t" { "1" } else { "0" }).into(),
        MyColKind::UtcOffset => {
            let s = strip_utc_offset(t)?;
            format!("'{}'", sql_lit(&String::from_utf8_lossy(s)))
        }
        MyColKind::Plain => format!("'{}'", sql_lit(&String::from_utf8_lossy(t))),
    })
}

fn key_pred(pk_cols: &[String], key: &[Vec<u8>], pk_kinds: &[MyColKind]) -> Result<String> {
    Ok(pk_cols
        .iter()
        .zip(key.iter().zip(pk_kinds.iter()))
        .map(|(c, (v, &kind))| {
            Ok(format!(
                "{} = {}",
                my_ident(c),
                my_literal(&Cell::Text(bytes::Bytes::from(v.clone())), kind)?
            ))
        })
        .collect::<Result<Vec<_>>>()?
        .join(" AND "))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P2-3: the twin's key column keeps the destination's collation.
    #[test]
    fn the_twin_key_keeps_the_destination_collation() {
        assert_eq!(
            twin_col_ddl(
                "k",
                "varchar(10)",
                Some("utf8mb4"),
                Some("utf8mb4_0900_bin")
            ),
            "`k` varchar(10) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin"
        );
        assert_eq!(twin_col_ddl("id", "int", None, None), "`id` int");
    }
    use crate::guard::GuardStore;

    /// The drain's lease key and the guard's refusal name are ONE string, or a
    /// collector reads a lease row the drain never writes.
    #[test]
    fn lease_key_is_dest_label() {
        use crate::lease::LeaseStore;
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let d = MyStore::connect("mysql://root:x@127.0.0.1:1/bench").unwrap();
                let g = d.my_guard();
                for t in ["orders", "bench.orders", "Mixed Case"] {
                    assert_eq!(d.lease_key(t), g.dest_label(bare(t)), "{t}");
                }
            });
    }

    /// The order IS the argument: the row is locked, renewed and read back
    /// before the DDL's implicit commit publishes the renewal, and the DDL's
    /// metadata-lock wait is bounded before it runs.
    #[test]
    fn owned_ddl_renews_before_ddl() {
        use store::Step;
        let keys = vec!["bench.t".to_string()];
        let plan = store::my_owned_ddl_plan(
            "`bench`.`_apitap_lease`",
            &keys,
            "_tok",
            30,
            15,
            "TRUNCATE TABLE `bench`.`t`",
        );
        let at = |p: &str| {
            plan.iter()
                .position(|s| s.sql().starts_with(p))
                .unwrap_or_else(|| panic!("{p}: {plan:?}"))
        };
        assert_eq!(at("START TRANSACTION"), 0);
        assert!(
            matches!(&plan[1], Step::Lock(s) if s.contains("FOR UPDATE")),
            "{plan:?}"
        );
        assert!(at("SELECT 1") < at("UPDATE"), "{plan:?}");
        assert!(at("UPDATE") < at("SELECT collected"), "{plan:?}");
        assert!(
            plan[at("UPDATE")].sql().contains("expires_at")
                && plan[at("UPDATE")].sql().contains("collected = 0")
        );
        assert!(matches!(&plan[at("SELECT collected")], Step::Check(_)));
        assert!(
            at("SELECT collected") < at("SET SESSION lock_wait_timeout = 15"),
            "{plan:?}"
        );
        assert!(
            at("SET SESSION lock_wait_timeout = 15") < at("TRUNCATE"),
            "{plan:?}"
        );
        assert!(matches!(&plan[at("TRUNCATE")], Step::Ddl(_)));
        assert_eq!(
            plan.last().unwrap().sql(),
            "SET SESSION lock_wait_timeout = DEFAULT"
        );
    }

    #[test]
    fn b288_unit_error_1227_classification_and_cap_hint() {
        let e1227 = mysql_async::Error::Server(mysql_async::ServerError {
            code: 1227,
            message: "Access denied; you need (at least one of) the SYSTEM_VARIABLES_ADMIN or SESSION_VARIABLES_ADMIN privilege(s) for this operation".into(),
            state: "42000".into(),
        });
        let e1142 = mysql_async::Error::Server(mysql_async::ServerError {
            code: 1142,
            message: "1227 in text must not fool code check".into(),
            state: "42000".into(),
        });
        let e_other = mysql_async::Error::Other("ERROR 1227 (42000)".into());

        assert!(store::is_mysql_server_code_1227(&e1227));
        assert!(!store::is_mysql_server_code_1227(&e1142));
        assert!(!store::is_mysql_server_code_1227(&e_other));

        let denied_str = e1227.to_string();
        let uuid_said = "Warning 1062: Duplicate entry '550e8400-e29b-41d4-a716-446655440000' for key '_ap_del.PRIMARY'; \
                         Warning 1062: Duplicate entry '550e8400-e29b-41d4-a716-446655440001' for key '_ap_del.PRIMARY'; \
                         Warning 1062: Duplicate entry '550e8400-e29b-41d4-a716-446655440002' for key '_ap_del.PRIMARY'";
        let capped_msg = store::format_warning_refusal(
            "key load",
            1050,
            1024,
            uuid_said,
            Some(&denied_str),
            &[1062],
            true,
        );
        assert_eq!(
            capped_msg,
            format!(
                "log_based: mysql max_error_count: {denied_str}. The key load raised 1050 \
                 warning(s) and only 1024 were visible, so the window was refused: \
                 a hidden warning can mean that a value was changed."
            )
        );
        assert!(
            !capped_msg.contains("1062"),
            "capped refusal should not quote 1062 warnings: {capped_msg}"
        );
        // Must match live console sessionRight.js:9 pattern
        // (/\bmysql max_error_count: [\s\S]*\b1227 \(42000\)[\s\S]*SESSION_VARIABLES_ADMIN/)
        // even after slot group prefix and 600-char agent summary truncation.
        let agent_prefixed = format!(
            "slot group 1/2 (public.orders_550e8400_e29b_41d4) failed: transfer: {capped_msg}"
        );
        let truncated_600: String = agent_prefixed.chars().take(600).collect();
        let p_hdr = truncated_600
            .find("mysql max_error_count: ")
            .expect("missing mysql max_error_count: prefix within 600 chars");
        let p_code = truncated_600[p_hdr..]
            .find("1227 (42000)")
            .expect("missing 1227 (42000) within 600 chars");
        assert!(
            truncated_600[p_hdr + p_code..].contains("SESSION_VARIABLES_ADMIN"),
            "SESSION_VARIABLES_ADMIN must appear after 1227 (42000) within 600 chars: {truncated_600}"
        );

        let expected_legacy = format!(
            "log_based: the key load raised 1050 warning(s), and a warning here means a \
             value was CHANGED to fit — LOAD DATA LOCAL cannot refuse a row, it can \
             only report afterwards. Refusing the window rather than leaving a \
             value the source never had. MySQL said: {uuid_said}"
        );
        // Not denied -> exact legacy text
        assert_eq!(
            store::format_warning_refusal("key load", 1050, 1024, uuid_said, None, &[1062], true),
            expected_legacy
        );
        // Empty allow (row load) -> exact legacy text
        assert_eq!(
            store::format_warning_refusal(
                "key load",
                1050,
                1024,
                uuid_said,
                Some(&denied_str),
                &[],
                false,
            ),
            expected_legacy
        );
        // Visible warning was already disallowed (e.g. 1265 truncation) -> exact legacy text
        assert_eq!(
            store::format_warning_refusal(
                "key load",
                1050,
                1024,
                uuid_said,
                Some(&denied_str),
                &[1062],
                false,
            ),
            expected_legacy
        );
        // All warnings visible -> exact legacy text
        assert_eq!(
            store::format_warning_refusal(
                "key load",
                1050,
                1050,
                uuid_said,
                Some(&denied_str),
                &[1062],
                true,
            ),
            expected_legacy
        );
    }

    /// B288 real-DB proof on MySQL 8.0, MySQL 8.4, and MariaDB 11.4:
    /// 1) CDC (insert, update, delete) succeeds with a DB-scoped user having ZERO global privs.
    /// 2) >1,024 colliding keys in one window on MySQL 8:
    ///    - Without SESSION_VARIABLES_ADMIN: refused with short message matching console
    ///      sessionRight.js:9 (both pure 1062 collisions AND 1062 + hidden 1265 truncation ->
    ///      0 silent bad values).
    ///    - With SESSION_VARIABLES_ADMIN: 1062 + 1265 truncation past slot 1,024 is STILL refused
    ///      (0 silent bad values), while pure 1,050 x 1062 collisions succeed cleanly!
    /// Run explicitly with `-- --ignored` and B288_PG_SRC_DSN + at least one target DSN.
    #[test]
    #[ignore]
    fn b288_real_cdc_without_global_privs_and_over_1024_key_collisions() {
        let pg_src = std::env::var("B288_PG_SRC_DSN")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .expect("B288_PG_SRC_DSN must be set when running ignored B288 real-DB proof");
        let mut targets: Vec<(&'static str, String)> = Vec::new();
        for (lbl, var) in [
            ("my80", "B288_MY80_ADMIN_DSN"),
            ("my84", "B288_MY84_ADMIN_DSN"),
            ("maria114", "B288_MARIA114_ADMIN_DSN"),
        ] {
            if let Ok(v) = std::env::var(var) {
                if !v.trim().is_empty() {
                    targets.push((lbl, v));
                }
            }
        }
        assert!(
            !targets.is_empty(),
            "at least one of B288_MY80_ADMIN_DSN / B288_MY84_ADMIN_DSN / B288_MARIA114_ADMIN_DSN must be set"
        );
        std::thread::Builder::new()
            .name("b288-real".into())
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
            let pass = "B288Pass123!";

            for (eng, admin_dsn) in targets {
                let db = format!("b288_{eng}_{suf}");
                let user = format!("b288_u_{suf}");
                let tbl = format!("b288_t_{eng}_{suf}");
                let slot_tbl = format!("public.{tbl}");

                // Setup PG source table
                {
                    let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                    let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\""))
                        .execute(&mut pg)
                        .await;
                    sqlx::query(&format!(
                        "CREATE TABLE public.\"{tbl}\" (id INT PRIMARY KEY, val TEXT NOT NULL)"
                    ))
                    .execute(&mut pg)
                    .await
                    .unwrap();
                    sqlx::query(&format!(
                        "INSERT INTO public.\"{tbl}\" VALUES (1, 'a'), (2, 'b'), (3, 'c')"
                    ))
                    .execute(&mut pg)
                    .await
                    .unwrap();
                    let _ = pg.close().await;
                }

                // Setup MySQL/MariaDB database and DB-scoped user (ZERO global privileges!)
                let admin_pool = mysql_async::Pool::new(admin_dsn.as_str());
                {
                    let mut c = admin_pool.get_conn().await.unwrap();
                    c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`")).await.unwrap();
                    c.query_drop(format!("CREATE DATABASE `{db}`")).await.unwrap();
                    let _ = c.query_drop(format!("DROP USER IF EXISTS '{user}'@'%'")).await;
                    c.query_drop(format!("CREATE USER '{user}'@'%' IDENTIFIED BY '{pass}'"))
                        .await
                        .unwrap();
                    c.query_drop(format!(
                        "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, INDEX, CREATE TEMPORARY TABLES ON `{db}`.* TO '{user}'@'%'"
                    ))
                    .await
                    .unwrap();
                }

                let host_port = admin_dsn
                    .split_once('@')
                    .expect("admin_dsn must contain @")
                    .1
                    .trim_end_matches('/');
                let user_dsn = format!("mysql://{user}:{pass}@{host_port}/{db}");

                let mut opts = crate::TransferOptions::default();
                opts.mode = crate::Mode::LogBased;
                opts.dest_table = Some(tbl.clone());
                let slots_before: std::collections::HashSet<String> = {
                    let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                    let rows: Vec<(String,)> =
                        sqlx::query_as("SELECT slot_name FROM pg_replication_slots")
                            .fetch_all(&mut pg)
                            .await
                            .unwrap();
                    let _ = pg.close().await;
                    rows.into_iter().map(|(s,)| s).collect()
                };

                // 1) Initial snapshot + CDC INSERT / UPDATE / DELETE without global privs!
                crate::transfer(&pg_src, &user_dsn, &slot_tbl, &opts)
                    .await
                    .unwrap_or_else(|e| panic!("{eng}: initial log_based snapshot failed: {e}"));
                {
                    let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                    sqlx::query(&format!(
                        "INSERT INTO public.\"{tbl}\" VALUES (4, 'inserted')"
                    ))
                    .execute(&mut pg)
                    .await
                    .unwrap();
                    sqlx::query(&format!(
                        "UPDATE public.\"{tbl}\" SET val = 'updated' WHERE id = 2"
                    ))
                    .execute(&mut pg)
                    .await
                    .unwrap();
                    sqlx::query(&format!("DELETE FROM public.\"{tbl}\" WHERE id = 1"))
                        .execute(&mut pg)
                        .await
                        .unwrap();
                    let _ = pg.close().await;
                }
                crate::transfer(&pg_src, &user_dsn, &slot_tbl, &opts)
                    .await
                    .unwrap_or_else(|e| panic!("{eng}: CDC apply (I/U/D) without global privs failed: {e}"));

                {
                    let mut c = admin_pool.get_conn().await.unwrap();
                    let rows: Vec<(i32, String)> = c
                        .query(format!("SELECT id, val FROM `{db}`.`{tbl}` ORDER BY id"))
                        .await
                        .unwrap();
                    assert_eq!(
                        rows,
                        vec![
                            (2, "updated".into()),
                            (3, "c".into()),
                            (4, "inserted".into()),
                        ],
                        "{eng}: CDC I/U/D rows mismatch"
                    );
                }

                // 2) >1,024 colliding keys in one window on MySQL 8.0 and 8.4:
                if eng == "my80" || eng == "my84" {
                    let col_tbl = format!("b288_col_{eng}_{suf}");
                    {
                        let mut c = admin_pool.get_conn().await.unwrap();
                        c.query_drop(format!(
                            "CREATE TABLE `{db}`.`{col_tbl}` (k VARCHAR(16) COLLATE utf8mb4_0900_ai_ci PRIMARY KEY, v VARCHAR(16))"
                        ))
                        .await
                        .unwrap();
                    }
                    // Helper: run `list_every_warning` + `LOAD DATA LOCAL IGNORE` into `_ap_del`
                    // + `no_warnings_but("key load", &[1062])` via real `MyTx` (exact production path!)
                    async fn run_key_batch(
                        dsn: &str,
                        db: &str,
                        col_tbl: &str,
                        suf: u64,
                        body: Vec<u8>,
                    ) -> crate::Result<()> {
                        use crate::lease::{Fence, LeaseStore};
                        let st = MyStore::connect(dsn).unwrap();
                        let key = st.lease_key(col_tbl);
                        let tok = format!("tok_{suf}");
                        let lease_tbl = format!("`{db}`.`_apitap_lease`");
                        let p = mysql_async::Pool::new(dsn);
                        {
                            let mut c = p.get_conn().await.unwrap();
                            c.query_drop(format!(
                                "CREATE TABLE IF NOT EXISTS {lease_tbl} (\
                                 dest_key VARCHAR(512) NOT NULL, token VARCHAR(128) NOT NULL, \
                                 expires_at DATETIME(6) NOT NULL, collected TINYINT(1) NOT NULL DEFAULT 0, \
                                 PRIMARY KEY (dest_key, token))"
                            ))
                            .await
                            .unwrap();
                            c.query_drop(format!(
                                "REPLACE INTO {lease_tbl} (dest_key, token, expires_at, collected) \
                                 VALUES ('{key}', '{tok}', UTC_TIMESTAMP(6) + INTERVAL 60 SECOND, 0)"
                            ))
                            .await
                            .unwrap();
                        }
                        let mut tx = st.open_unit(&[key], &tok).await.unwrap();
                        tx.temp_ddl("CREATE TEMPORARY TABLE _ap_del (`k` VARCHAR(16) COLLATE utf8mb4_0900_ai_ci, PRIMARY KEY (`k`)) ENGINE=InnoDB")
                            .await
                            .unwrap();
                        tx.list_every_warning().await?;
                        tx.load(
                            body,
                            |id| format!(
                                "LOAD DATA LOCAL INFILE 'apitap:{id}' IGNORE INTO TABLE `_ap_del` \
                                 CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' \
                                 LINES TERMINATED BY '\\n' (`k`)"
                            ),
                            "load keys",
                        )
                        .await?;
                        let res = tx.no_warnings_but("key load", &[1062]).await;
                        let _ = p.disconnect().await;
                        res
                    }

                    // Build 1,050 case-colliding key pairs -> 1,050 x 1062 warnings (>1,024 default cap!)
                    let mut body_pure = Vec::new();
                    for i in 0..1050 {
                        body_pure.extend_from_slice(format!("k{i:04}\nK{i:04}\n").as_bytes());
                    }
                    // Same 1,050 collisions PLUS 1 over-long key (1265 truncation) at the END (slot 1,051!)
                    let mut body_with_trunc = body_pure.clone();
                    body_with_trunc.extend_from_slice(b"this_key_is_way_too_long_for_varchar_16\n");

                    // (a) Without SESSION_VARIABLES_ADMIN: pure 1,050 collisions refused with live sessionRight.js pattern
                    let err_cap = run_key_batch(&user_dsn, &db, &col_tbl, suf, body_pure.clone())
                        .await
                        .expect_err("{eng}: >1024 collisions without SESSION_VARIABLES_ADMIN must fail");
                    let err_cap_s = err_cap.to_string();
                    assert!(
                        err_cap_s.contains("mysql max_error_count: ")
                            && err_cap_s.contains("1227 (42000)")
                            && err_cap_s.contains("SESSION_VARIABLES_ADMIN"),
                        "{eng}: capped refusal must match sessionRight.js pattern, got: {err_cap_s}"
                    );

                    // (b) Without SESSION_VARIABLES_ADMIN: 1,050 collisions + hidden 1265 truncation -> REFUSED (0 silent bad values!)
                    let err_hid = run_key_batch(&user_dsn, &db, &col_tbl, suf, body_with_trunc.clone())
                        .await
                        .expect_err("{eng}: hidden 1265 truncation past 1024 cap must be refused");
                    let err_hid_s = err_hid.to_string();
                    assert!(
                        err_hid_s.contains("mysql max_error_count: ")
                            && err_hid_s.contains("1227 (42000)")
                            && err_hid_s.contains("SESSION_VARIABLES_ADMIN"),
                        "{eng}: hidden 1265 refusal under cap must match sessionRight.js pattern, got: {err_hid_s}"
                    );

                    // Grant SESSION_VARIABLES_ADMIN now:
                    {
                        let mut c = admin_pool.get_conn().await.unwrap();
                        c.query_drop(format!(
                            "GRANT SESSION_VARIABLES_ADMIN ON *.* TO '{user}'@'%'"
                        ))
                        .await
                        .unwrap();
                    }

                    // (c) WITH SESSION_VARIABLES_ADMIN: 1,050 collisions + 1265 truncation past slot 1,024 -> STILL REFUSED (0 silent bad values!)
                    let err_trunc = run_key_batch(&user_dsn, &db, &col_tbl, suf, body_with_trunc)
                        .await
                        .expect_err("{eng}: 1265 truncation past slot 1024 must be refused even with SESSION_VARIABLES_ADMIN");
                    assert!(
                        !err_trunc.to_string().contains("SESSION_VARIABLES_ADMIN"),
                        "{eng}: real 1265 truncation with SESSION_VARIABLES_ADMIN must not claim cap denied, got: {err_trunc}"
                    );

                    // (d) WITH SESSION_VARIABLES_ADMIN: pure 1,050 colliding keys -> SUCCEEDS!
                    run_key_batch(&user_dsn, &db, &col_tbl, suf, body_pure)
                        .await
                        .unwrap_or_else(|e| panic!("{eng}: pure 1050 collisions with SESSION_VARIABLES_ADMIN must succeed: {e}"));

                    // (e) Non-1227 error on SET SESSION max_error_count (killed connection) must STILL stop the pipeline!
                    {
                        use crate::lease::{Fence, LeaseStore};
                        let st = MyStore::connect(&user_dsn).unwrap();
                        let key = st.lease_key(&col_tbl);
                        let tok = format!("tok_{suf}");
                        let mut tx = st.open_unit(&[key], &tok).await.unwrap();
                        {
                            let mut ac = admin_pool.get_conn().await.unwrap();
                            let ids: Vec<u64> = ac
                                .query(format!(
                                    "SELECT ID FROM information_schema.processlist WHERE USER = '{user}'"
                                ))
                                .await
                                .unwrap();
                            assert!(!ids.is_empty(), "{eng}: expected active session for {user}");
                            for cid in ids {
                                let _ = ac.query_drop(format!("KILL {cid}")).await;
                            }
                        }
                        let err_other = tx
                            .list_every_warning()
                            .await
                            .expect_err("{eng}: non-1227 error on list_every_warning must fail");
                        assert!(
                            err_other.to_string().contains("log_based: mysql max_error_count"),
                            "{eng}: unexpected non-1227 error: {err_other}"
                        );
                    }
                }

                // Cleanup
                {
                    let mut c = admin_pool.get_conn().await.unwrap();
                    let _ = c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`")).await;
                    let _ = c.query_drop(format!("DROP USER IF EXISTS '{user}'@'%'")).await;
                }
                let _ = admin_pool.disconnect().await;
                {
                    let mut pg = sqlx::PgConnection::connect(&pg_src).await.unwrap();
                    let _ = sqlx::query(&format!("DROP TABLE IF EXISTS public.\"{tbl}\""))
                        .execute(&mut pg)
                        .await;
                    let slots_after: Vec<(String,)> =
                        sqlx::query_as("SELECT slot_name FROM pg_replication_slots")
                            .fetch_all(&mut pg)
                            .await
                            .unwrap_or_default();
                    for (sl,) in slots_after {
                        if !slots_before.contains(&sl) && sl.starts_with("apitap_") {
                            let _ = sqlx::query("SELECT pg_drop_replication_slot($1)")
                                .bind(&sl)
                                .execute(&mut pg)
                                .await;
                        }
                    }
                    let _ = pg.close().await;
                }
            }
                });
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// B315: MySQL binlog TIMESTAMP / TIMESTAMP(6) cells carry a trailing `+00`
    /// UTC offset. `effective_my_kinds` + `render_my_row` / `render_my_key` /
    /// `my_literal` / `key_pred` must strip `+00` strictly by column type
    /// (covering normal values, fractional fsp=6, NULL, zero `0000-00-00 00:00:00`,
    /// primary keys, and non-UTC source instants encoded as UTC epoch in binlog),
    /// while NEVER stripping `+00` from DATETIME or VARCHAR/TEXT columns.
    #[test]
    fn b315_mysql_binlog_timestamp_strips_utc_offset_by_type_only() {
        use crate::plan::ColumnPlan;
        use crate::wire::mybinlog::{
            parse_rows, ColCharset, ColDef, TableMap, TableSchema, MT_DATETIME2, MT_LONGLONG,
            MT_TIMESTAMP2, MT_VARCHAR,
        };
        use crate::wire::pgoutput::Cell;
        use bytes::Bytes;

        let mk_col = |name: &str, udt: &str| ColumnPlan {
            name: name.into(),
            nullable: true,
            int_pk: false,
            native_ddl: None,
            udt: udt.into(),
            precision: None,
            scale: None,
            base: None,
        };
        let sc = TableSchema {
            names: vec![
                "id".into(),
                "ts".into(),
                "ts6".into(),
                "dt6".into(),
                "note".into(),
            ],
            kinds: vec![
                Some((MT_LONGLONG, None)),
                Some((MT_TIMESTAMP2, None)),
                Some((MT_TIMESTAMP2, None)),
                Some((MT_DATETIME2, None)),
                Some((MT_VARCHAR, None)),
            ],
            binaries: vec![false; 5],
            key: vec![true, true, false, false, false],
            unsigned: vec![false; 5],
            labels: vec![None; 5],
            charsets: vec![ColCharset::RawBytes; 5],
            cols: vec![
                mk_col("id", "bigint"),
                mk_col("ts", "timestamp"),
                mk_col("ts6", "timestamp"),
                mk_col("dt6", "datetime"),
                mk_col("note", "varchar"),
            ],
        };
        let layout = Layout::from_mysql("app.events", &sc, &["id".into(), "ts".into()]).unwrap();
        // Raw OIDs remain all-zero (so dest_pg keeps recognizing raw-byte MySQL streams).
        assert_eq!(layout.oids(), &[0, 0, 0, 0, 0]);
        let eff = effective_my_kinds(&layout);
        assert_eq!(
            eff,
            vec![
                MyColKind::Plain,
                MyColKind::UtcOffset,
                MyColKind::UtcOffset,
                MyColKind::Plain,
                MyColKind::Plain
            ]
        );
        let pk_kinds: Vec<MyColKind> = layout.key_idx().iter().map(|&i| eff[i]).collect();
        assert_eq!(pk_kinds, vec![MyColKind::Plain, MyColKind::UtcOffset]);

        // Also verify kinds-only fallback when `sc.cols` is empty.
        let mut sc_kinds_only = sc.clone();
        sc_kinds_only.cols.clear();
        let layout_k =
            Layout::from_mysql("app.events", &sc_kinds_only, &["id".into(), "ts".into()]).unwrap();
        assert_eq!(
            effective_my_kinds(&layout_k),
            vec![
                MyColKind::Plain,
                MyColKind::UtcOffset,
                MyColKind::UtcOffset,
                MyColKind::Plain,
                MyColKind::Plain
            ]
        );

        // Decode real binlog WRITE_ROWS_V2 (event kind 30) with:
        // - row 1: non-UTC source instant (2026-12-28 19:30:45+07:00 == 12:30:45 UTC = 1798461045),
        //          ts6 = 1798461045.123456, note = "keep+00"
        // - row 2: zero timestamp (secs=0, frac=0 -> 0000-00-00 00:00:00+00), ts6 = NULL,
        //          note = "2026-12-28 12:30:45+00"
        let map = TableMap {
            table_id: 1,
            db: "app".into(),
            table: "events".into(),
            col_names: None,
            raw_charset_tlv: None,
            cols: vec![
                ColDef {
                    kind: MT_LONGLONG,
                    meta: 0,
                    nullable: false,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_TIMESTAMP2,
                    meta: 0,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_TIMESTAMP2,
                    meta: 6,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_VARCHAR,
                    meta: 255,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_VARCHAR,
                    meta: 255,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
            ],
        };
        let mut body = Vec::new();
        body.extend_from_slice(&[1, 0, 0, 0, 0, 0]); // table_id = 1 (6 bytes)
        body.extend_from_slice(&[0, 0]); // flags
        body.extend_from_slice(&[2, 0]); // extra_data_len = 2 (no extra data)
        body.push(5); // ncols = 5
        body.push(0x1f); // columns-present bitmap (5 bits)
        // Row 1: no NULLs
        body.push(0x00);
        body.extend_from_slice(&1i64.to_le_bytes());
        body.extend_from_slice(&1_798_461_045u32.to_be_bytes()); // 2026-12-28 12:30:45 UTC
        body.extend_from_slice(&1_798_461_045u32.to_be_bytes());
        body.extend_from_slice(&[0x01, 0xe2, 0x40]); // 123456 micros (3 bytes BE)
        let dt_s = b"2026-12-28 19:30:45.654321";
        body.push(dt_s.len() as u8);
        body.extend_from_slice(dt_s);
        let note1 = b"keep+00";
        body.push(note1.len() as u8);
        body.extend_from_slice(note1);
        // Row 2: col 2 (ts6) is NULL (bit 2 = 0x04)
        body.push(0x04);
        body.extend_from_slice(&2i64.to_le_bytes());
        body.extend_from_slice(&0u32.to_be_bytes()); // zero timestamp
        let dt_s2 = b"2026-12-28 00:00:00.000000";
        body.push(dt_s2.len() as u8);
        body.extend_from_slice(dt_s2);
        let note2 = b"2026-12-28 12:30:45+00";
        body.push(note2.len() as u8);
        body.extend_from_slice(note2);

        let ev = parse_rows(&body, 30, &map).expect("decode MT_TIMESTAMP2 rows");
        assert_eq!(ev.rows.len(), 2);

        // Render LOAD DATA rows: `+00` stripped ONLY from ts and ts6, NEVER from note.
        let mut tsv = Vec::new();
        for (_, after) in &ev.rows {
            render_my_row(after.as_ref().unwrap(), &eff, &mut tsv).unwrap();
        }
        let tsv_str = String::from_utf8(tsv).unwrap();
        assert_eq!(
            tsv_str,
            "1\t2026-12-28 12:30:45\t2026-12-28 12:30:45.123456\t2026-12-28 19:30:45.654321\tkeep+00\n\
             2\t0000-00-00 00:00:00\t\\N\t2026-12-28 00:00:00.000000\t2026-12-28 12:30:45+00\n"
        );

        // Render DELETE / UPDATE key load (`render_my_key`) for composite PK (id, ts).
        let mut key_tsv = Vec::new();
        render_my_key(&[b"1", b"2026-12-28 12:30:45+00"], &pk_kinds, &mut key_tsv).unwrap();
        render_my_key(&[b"2", b"0000-00-00 00:00:00+00"], &pk_kinds, &mut key_tsv).unwrap();
        assert_eq!(
            String::from_utf8(key_tsv).unwrap(),
            "1\t2026-12-28 12:30:45\n2\t0000-00-00 00:00:00\n"
        );

        // Residue SQL literals & WHERE predicates (`my_literal` / `key_pred`):
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(b"2026-12-28 12:30:45.123456+00")), MyColKind::UtcOffset).unwrap(),
            "'2026-12-28 12:30:45.123456'"
        );
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(b"0000-00-00 00:00:00+00")), MyColKind::UtcOffset).unwrap(),
            "'0000-00-00 00:00:00'"
        );
        assert_eq!(
            my_literal(&Cell::Null, MyColKind::UtcOffset).unwrap(),
            "NULL"
        );
        // Text column ending in `+00` must keep `+00` verbatim in literals AND keys!
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(b"2026-12-28 12:30:45+00")), MyColKind::Plain).unwrap(),
            "'2026-12-28 12:30:45+00'"
        );
        let pred = key_pred(
            &["id".into(), "ts".into()],
            &[b"1".to_vec(), b"2026-12-28 12:30:45+00".to_vec()],
            &pk_kinds,
        )
        .unwrap();
        assert_eq!(pred, "`id` = '1' AND `ts` = '2026-12-28 12:30:45'");

        // Also test composite PK with (id, ts6, note) where note ends in "+00".
        let pk_mixed_kinds = vec![MyColKind::Plain, MyColKind::UtcOffset, MyColKind::Plain];
        let pred_mixed = key_pred(
            &["id".into(), "ts6".into(), "note".into()],
            &[
                b"1".to_vec(),
                b"2026-12-28 12:30:45.123456+00".to_vec(),
                b"tag+00".to_vec(),
            ],
            &pk_mixed_kinds,
        )
        .unwrap();
        assert_eq!(
            pred_mixed,
            "`id` = '1' AND `ts6` = '2026-12-28 12:30:45.123456' AND `note` = 'tag+00'"
        );
    }

    #[test]
    fn b336_mysql_binlog_binary_columns_render_as_hex_and_unhex_load_sql() {
        use crate::plan::ColumnPlan;
        use crate::wire::mybinlog::{
            parse_rows, ColCharset, ColDef, TableMap, TableSchema, MT_BIT, MT_BLOB, MT_LONG_BLOB,
            MT_MEDIUM_BLOB, MT_STRING, MT_TINY_BLOB, MT_VARCHAR,
        };

        let mk_col = |name: &str, udt: &str, native_ddl: &str| ColumnPlan {
            name: name.into(),
            nullable: name != "pk",
            int_pk: name == "pk",
            native_ddl: Some(native_ddl.into()),
            udt: udt.into(),
            precision: None,
            scale: None,
            base: None,
        };
        let sc = TableSchema {
            names: vec![
                "pk".into(),
                "vb".into(),
                "bl".into(),
                "tb".into(),
                "mb".into(),
                "lb".into(),
                "b8".into(),
                "b12".into(),
                "txt".into(),
            ],
            kinds: vec![
                Some((MT_STRING, Some(MT_STRING))),
                Some((MT_VARCHAR, None)),
                Some((MT_BLOB, None)),
                Some((MT_TINY_BLOB, None)),
                Some((MT_MEDIUM_BLOB, None)),
                Some((MT_LONG_BLOB, None)),
                Some((MT_BIT, None)),
                Some((MT_BIT, None)),
                Some((MT_VARCHAR, None)),
            ],
            binaries: vec![true, false, false, false, false, false, false, false, false],
            key: vec![true, false, false, false, false, false, false, false, false],
            unsigned: vec![false; 9],
            labels: vec![None; 9],
            charsets: vec![
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::RawBytes,
                ColCharset::Utf8,
            ],
            cols: vec![
                mk_col("pk", "binary", "binary(16)"),
                mk_col("vb", "varbinary", "varbinary(64)"),
                mk_col("bl", "blob", "blob"),
                mk_col("tb", "tinyblob", "tinyblob"),
                mk_col("mb", "mediumblob", "mediumblob"),
                mk_col("lb", "longblob", "longblob"),
                mk_col("b8", "bit", "bit(8)"),
                mk_col("b12", "bit", "bit(12)"),
                mk_col("txt", "varchar", "varchar(64)"),
            ],
        };
        let layout = Layout::from_mysql("app.bins", &sc, &["pk".into()]).unwrap();
        assert_eq!(layout.oids(), &[0; 9]);

        let eff = effective_my_kinds(&layout);
        assert_eq!(
            eff,
            vec![
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::RawBytes,
                MyColKind::Plain,
            ]
        );
        let pk_kinds: Vec<MyColKind> = layout.key_idx().iter().map(|&i| eff[i]).collect();
        assert_eq!(pk_kinds, vec![MyColKind::RawBytes]);

        let map = TableMap {
            table_id: 7,
            db: "app".into(),
            table: "bins".into(),
            col_names: None,
            raw_charset_tlv: None,
            cols: vec![
                ColDef {
                    kind: MT_STRING,
                    meta: (0xFEu16 << 8) | 16,
                    nullable: false,
                    unsigned: false,
                    binary: true,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_VARCHAR,
                    meta: 64,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_BLOB,
                    meta: 2,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_TINY_BLOB,
                    meta: 1,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_MEDIUM_BLOB,
                    meta: 3,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_LONG_BLOB,
                    meta: 4,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_BIT,
                    meta: 0x0001,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_BIT,
                    meta: 0x0401,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::RawBytes,
                },
                ColDef {
                    kind: MT_VARCHAR,
                    meta: 64,
                    nullable: true,
                    unsigned: false,
                    binary: false,
                    labels: None,
                    charset: ColCharset::Utf8,
                },
            ],
        };

        let mut body = Vec::new();
        body.extend_from_slice(&[7, 0, 0, 0, 0, 0]); // table_id = 7
        body.extend_from_slice(&[0, 0]); // flags
        body.extend_from_slice(&[2, 0]); // extra_data_len = 2
        body.push(9); // ncols
        body.extend_from_slice(&[0xFF, 0x01]); // columns-present bitmap (9 bits)
        body.extend_from_slice(&[0x20, 0x00]); // NULL bitmap: col 5 (lb) is NULL
        // pk: 13 wire bytes (trailing 3 x 0x00 stripped by MySQL, re-padded to 16)
        let pk_wire: [u8; 13] = [
            0x00, 0xE9, 0xFF, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A,
        ];
        body.push(pk_wire.len() as u8);
        body.extend_from_slice(&pk_wire);
        // vb: varbinary x'00E9FF01'
        let vb = [0x00u8, 0xE9, 0xFF, 0x01];
        body.push(vb.len() as u8);
        body.extend_from_slice(&vb);
        // bl: blob b"\x4142"
        let bl = b"\\x4142";
        body.extend_from_slice(&(bl.len() as u16).to_le_bytes());
        body.extend_from_slice(bl);
        // tb: tinyblob b"\N"
        let tb = b"\\N";
        body.push(tb.len() as u8);
        body.extend_from_slice(tb);
        // mb: mediumblob b""
        body.extend_from_slice(&[0, 0, 0]);
        // lb: NULL (no payload)
        // b8: BIT(8) = 0x05
        body.push(0x05);
        // b12: BIT(12) = 0x0AAA
        body.extend_from_slice(&[0x0A, 0xAA]);
        // txt: VARCHAR "\x4142+00"
        let txt = b"\\x4142+00";
        body.push(txt.len() as u8);
        body.extend_from_slice(txt);

        let ev = parse_rows(&body, 30, &map).expect("decode binary WRITE_ROWS_V2");
        assert_eq!(ev.rows.len(), 1);
        let row = ev.rows[0].1.as_ref().unwrap();

        let mut row_tsv = Vec::new();
        render_my_row(row, &eff, &mut row_tsv).unwrap();
        let row_str = std::str::from_utf8(&row_tsv).expect("row TSV must be valid ASCII UTF-8");
        assert_eq!(
            row_str,
            "00E9FF0102030405060708090A000000\t00E9FF01\t5C7834313432\t5C4E\t\t\\N\t05\t0AAA\t\\\\x4142+00\n"
        );

        let mut key_tsv = Vec::new();
        render_my_key(&row_key_refs(row, layout.key_idx()), &pk_kinds, &mut key_tsv).unwrap();
        assert_eq!(
            std::str::from_utf8(&key_tsv).unwrap(),
            "00E9FF0102030405060708090A000000\n"
        );

        let sql = load_sql(42, "_ap_up", layout.cols(), &eff);
        assert_eq!(
            sql,
            "LOAD DATA LOCAL INFILE 'apitap:42' INTO TABLE _ap_up \
             CHARACTER SET utf8mb4 \
             FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' \
             LINES TERMINATED BY '\\n' \
             (@apitap_0, @apitap_1, @apitap_2, @apitap_3, @apitap_4, @apitap_5, @apitap_6, @apitap_7, `txt`) \
             SET `pk` = UNHEX(@apitap_0), `vb` = UNHEX(@apitap_1), `bl` = UNHEX(@apitap_2), \
             `tb` = UNHEX(@apitap_3), `mb` = UNHEX(@apitap_4), `lb` = UNHEX(@apitap_5), \
             `b8` = UNHEX(@apitap_6), `b12` = UNHEX(@apitap_7)"
        );
    }

    #[test]
    fn b336_mysql_binary_residue_literals_and_key_pred_preserve_bytes_without_lossy_utf8() {
        use bytes::Bytes;
        let pk16 = vec![
            0x00u8, 0xE9, 0xFF, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x00,
            0x00, 0x00,
        ];
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(&[0x00, 0xE9, 0xFF, 0x01])), MyColKind::RawBytes).unwrap(),
            "X'00E9FF01'"
        );
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(b"\\x4142")), MyColKind::RawBytes).unwrap(),
            "X'5C7834313432'"
        );
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(b"")), MyColKind::RawBytes).unwrap(),
            "X''"
        );
        assert_eq!(my_literal(&Cell::Null, MyColKind::RawBytes).unwrap(), "NULL");
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(&[0x05])), MyColKind::RawBytes).unwrap(),
            "X'05'"
        );
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(&[0x0A, 0xAA])), MyColKind::RawBytes).unwrap(),
            "X'0AAA'"
        );

        let pred = key_pred(
            &["pk".into(), "b12".into()],
            &[pk16, vec![0x0A, 0xAA]],
            &[MyColKind::RawBytes, MyColKind::RawBytes],
        )
        .unwrap();
        assert_eq!(
            pred,
            "`pk` = X'00E9FF0102030405060708090A000000' AND `b12` = X'0AAA'"
        );
    }

    #[test]
    fn b336_postgres_bytea_cdc_to_mysql_regression_guard() {
        use crate::wire::pgoutput::{CellR, Relation, RelationCol, Tuple};
        use bytes::Bytes;

        let rel = Relation {
            rel_id: 1,
            namespace: "public".into(),
            name: "pg_bin".into(),
            replica_identity: b'd',
            cols: vec![
                RelationCol { key: true, name: "id".into(), type_oid: 23, type_mod: -1 },
                RelationCol { key: false, name: "raw".into(), type_oid: BYTEA_OID, type_mod: -1 },
                RelationCol { key: false, name: "flag".into(), type_oid: BOOL_OID, type_mod: -1 },
                RelationCol { key: false, name: "ts".into(), type_oid: TIMESTAMPTZ_OID, type_mod: -1 },
                RelationCol { key: false, name: "note".into(), type_oid: 25, type_mod: -1 },
            ],
        };
        let keys = HashMap::from([("public.pg_bin".into(), vec!["id".into()])]);
        let layout = Layout::from_relation(&rel, &keys).unwrap().unwrap();
        let eff = effective_my_kinds(&layout);
        assert_eq!(
            eff,
            vec![
                MyColKind::Plain,
                MyColKind::PgBytea,
                MyColKind::Bool,
                MyColKind::UtcOffset,
                MyColKind::Plain,
            ]
        );

        let parts: [&[u8]; 5] = [b"7", b"\\x00ff", b"t", b"2026-12-28 12:00:00+00", b"hi"];
        let mut buf = Vec::new();
        let mut cells = Vec::new();
        for p in parts {
            let off = buf.len() as u32;
            buf.extend_from_slice(p);
            cells.push(CellR::Text(off, p.len() as u32));
        }
        let row = Tuple::from_shared(Bytes::from(buf), cells);
        let mut out = Vec::new();
        render_my_row(&row, &eff, &mut out).unwrap();
        assert_eq!(
            std::str::from_utf8(&out).unwrap(),
            "7\t00ff\t1\t2026-12-28 12:00:00\thi\n"
        );
        assert_eq!(
            load_sql(9, "_ap_up", layout.cols(), &eff),
            "LOAD DATA LOCAL INFILE 'apitap:9' INTO TABLE _ap_up \
             CHARACTER SET utf8mb4 \
             FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' \
             LINES TERMINATED BY '\\n' \
             (`id`, @apitap_1, `flag`, `ts`, `note`) SET `raw` = UNHEX(@apitap_1)"
        );
        assert_eq!(
            my_literal(&Cell::Text(Bytes::from_static(b"\\x00ff")), MyColKind::PgBytea).unwrap(),
            "UNHEX('00ff')"
        );
        assert!(my_literal(&Cell::Text(Bytes::from_static(b"00ff")), MyColKind::PgBytea).is_err());
    }

    #[test]
    fn b336_char_varchar_binary_collation_stays_text() {
        use crate::plan::ColumnPlan;
        use crate::wire::mybinlog::{ColCharset, TableSchema, MT_BLOB, MT_STRING, MT_VARCHAR};

        let mk_col = |name: &str, udt: &str, ddl: &str| ColumnPlan {
            name: name.into(),
            nullable: name != "pk",
            int_pk: name == "pk",
            native_ddl: Some(ddl.into()),
            udt: udt.into(),
            precision: None,
            scale: None,
            base: None,
        };
        let sc = TableSchema {
            names: vec!["pk".into(), "c_bin".into(), "vc_bin".into(), "t_bin".into()],
            kinds: vec![
                Some((MT_STRING, Some(MT_STRING))),
                Some((MT_STRING, Some(MT_STRING))),
                Some((MT_VARCHAR, None)),
                Some((MT_BLOB, None)),
            ],
            binaries: vec![true, false, false, false],
            key: vec![true, false, false, false],
            unsigned: vec![false; 4],
            labels: vec![None; 4],
            charsets: vec![
                ColCharset::RawBytes,
                ColCharset::Utf8,
                ColCharset::Latin1,
                ColCharset::Utf8,
            ],
            cols: vec![
                mk_col("pk", "binary", "binary(16)"),
                mk_col("c_bin", "char", "char(10) collate utf8mb4_bin"),
                mk_col("vc_bin", "varchar", "varchar(64) collate latin1_bin"),
                mk_col("t_bin", "text", "text collate utf8mb4_bin"),
            ],
        };
        let layout = Layout::from_mysql("app.coll", &sc, &["pk".into()]).unwrap();
        let eff = effective_my_kinds(&layout);
        assert_eq!(
            eff,
            vec![
                MyColKind::RawBytes,
                MyColKind::Plain,
                MyColKind::Plain,
                MyColKind::Plain,
            ]
        );
        let sql = load_sql(1, "_ap_up", layout.cols(), &eff);
        assert!(sql.contains("`pk` = UNHEX(@apitap_0)"), "{sql}");
        assert!(!sql.contains("c_bin` = UNHEX"), "{sql}");
        assert!(!sql.contains("vc_bin` = UNHEX"), "{sql}");
        assert!(!sql.contains("t_bin` = UNHEX"), "{sql}");
    }

    #[test]
    fn b341_load_chunker_splits_many_small_rows_across_4mib_chunks_for_insert_update_delete() {
        use crate::wire::pgoutput::{CellR, Tuple};
        use bytes::Bytes;

        // Build ~18 MiB post-hex payload across small binary rows (> 4x MY_LOAD_CHUNK_BYTES,
        // > typical 16 MiB max_allowed_packet).
        let row_kinds = [MyColKind::Plain, MyColKind::RawBytes];
        let pk_kinds = [MyColKind::RawBytes];
        let raw_val = vec![0xA5u8; 4096]; // 8192 ASCII hex bytes per row
        let n_rows = 2200usize; // ~18.0 MiB for _ap_up rows
        let raw_key = vec![0x5Au8; 4096]; // 8192 ASCII hex bytes per key (oversized key test)

        // Insert path (_ap_up rows)
        let mut up_chunker = LoadChunker::new(MY_LOAD_CHUNK_BYTES, 4 << 20);
        let mut up_chunks = Vec::new();
        let mut up_expected = Vec::new();
        let mut line = Vec::new();
        for i in 0..n_rows {
            let id_s = format!("{i:08}");
            let mut buf = Vec::with_capacity(id_s.len() + raw_val.len());
            buf.extend_from_slice(id_s.as_bytes());
            buf.extend_from_slice(&raw_val);
            let row = Tuple::from_shared(
                Bytes::from(buf),
                vec![
                    CellR::Text(0, id_s.len() as u32),
                    CellR::Text(id_s.len() as u32, raw_val.len() as u32),
                ],
            );
            line.clear();
            render_my_row(&row, &row_kinds, &mut line).unwrap();
            up_expected.extend_from_slice(&line);
            let (c1, c2) = up_chunker.push_line(&line);
            for ch in [c1, c2].into_iter().flatten() {
                up_chunks.push(ch);
            }
        }
        if let Some(ch) = up_chunker.finish() {
            up_chunks.push(ch);
        }
        assert!(up_expected.len() > 16 << 20, "expected >16 MiB, got {}", up_expected.len());
        assert!(up_chunks.len() >= 5, "expected >=5 chunks, got {}", up_chunks.len());
        let mut up_joined = Vec::new();
        for ch in &up_chunks {
            assert!(!ch.is_empty() && ch.len() <= MY_LOAD_CHUNK_BYTES);
            assert_eq!(ch.last(), Some(&b'\n'), "chunk must end on a row boundary");
            up_joined.extend_from_slice(ch);
        }
        assert_eq!(up_joined, up_expected);

        // Delete & Update key path (_ap_del keys with dedupe)
        let mut del_chunker = LoadChunker::new(MY_LOAD_CHUNK_BYTES, 1 << 20);
        let mut del_chunks = Vec::new();
        let mut del_expected = Vec::new();
        let mut seen: HashSet<Vec<u8>> = HashSet::new();
        let mut push_key = |k: &[u8]| {
            line.clear();
            render_my_key(&[k], &pk_kinds, &mut line).unwrap();
            if seen.insert(line.clone()) {
                del_expected.extend_from_slice(&line);
                let (c1, c2) = del_chunker.push_line(&line);
                for ch in [c1, c2].into_iter().flatten() {
                    del_chunks.push(ch);
                }
            }
        };
        for i in 0..n_rows {
            let mut k = raw_key.clone();
            let b = (i as u32).to_be_bytes();
            k[..4].copy_from_slice(&b);
            push_key(&k);
            // Update duplicate (same key appearing in both delete & upsert sets)
            if i % 3 == 0 {
                push_key(&k);
            }
        }
        if let Some(ch) = del_chunker.finish() {
            del_chunks.push(ch);
        }
        assert!(del_expected.len() > 16 << 20);
        assert!(del_chunks.len() >= 5);
        let mut del_joined = Vec::new();
        for ch in &del_chunks {
            assert!(!ch.is_empty() && ch.len() <= MY_LOAD_CHUNK_BYTES);
            assert_eq!(ch.last(), Some(&b'\n'));
            del_joined.extend_from_slice(ch);
        }
        assert_eq!(del_joined, del_expected);
    }

    #[test]
    fn b341_load_chunker_flushes_single_oversized_row_whole_at_row_boundary() {
        use crate::wire::pgoutput::{CellR, Tuple};
        use bytes::Bytes;

        let kinds = [MyColKind::Plain, MyColKind::RawBytes];
        let mk_line = |id: &str, blob: &[u8]| -> Vec<u8> {
            let mut buf = Vec::with_capacity(id.len() + blob.len());
            buf.extend_from_slice(id.as_bytes());
            buf.extend_from_slice(blob);
            let row = Tuple::from_shared(
                Bytes::from(buf),
                vec![
                    CellR::Text(0, id.len() as u32),
                    CellR::Text(id.len() as u32, blob.len() as u32),
                ],
            );
            let mut out = Vec::new();
            render_my_row(&row, &kinds, &mut out).unwrap();
            out
        };

        let small_1 = mk_line("1", &[0x01, 0x02]);
        // 2.5 MiB raw bytes -> 5 MiB hex (> MY_LOAD_CHUNK_BYTES)
        let big = mk_line("2", &vec![0xFE; (5 << 19)]);
        assert!(big.len() > MY_LOAD_CHUNK_BYTES);
        let small_2 = mk_line("3", &[0x03, 0x04]);

        let mut chunker = LoadChunker::new(MY_LOAD_CHUNK_BYTES, 4 << 20);
        let mut chunks = Vec::new();
        for l in [&small_1, &big, &small_2] {
            let (c1, c2) = chunker.push_line(l);
            for ch in [c1, c2].into_iter().flatten() {
                chunks.push(ch);
            }
        }
        if let Some(ch) = chunker.finish() {
            chunks.push(ch);
        }
        assert_eq!(chunks.len(), 3);
        assert_eq!(chunks[0], small_1);
        assert_eq!(chunks[1], big);
        assert_eq!(chunks[2], small_2);
    }

    #[test]
    fn cdc_apply_session_enables_strict_and_no_auto_value_on_zero() {
        assert!(
            CDC_APPLY_SESSION_SQL.contains("sql_mode='STRICT_ALL_TABLES,NO_AUTO_VALUE_ON_ZERO'")
        );
        assert!(CDC_APPLY_SESSION_SQL.contains("NO_AUTO_VALUE_ON_ZERO"));
        assert!(CDC_APPLY_SESSION_SQL.contains("time_zone='+00:00'"));
        assert!(CDC_APPLY_SESSION_SQL.contains("foreign_key_checks=0"));
        assert!(CDC_APPLY_SESSION_SQL.contains("innodb_lock_wait_timeout = 50"));
        assert!(
            !CDC_APPLY_SESSION_SQL.contains("NO_ZERO_DATE")
                && !CDC_APPLY_SESSION_SQL.contains("NO_ZERO_IN_DATE"),
            "STRICT_ALL_TABLES must not add NO_ZERO_DATE so 0000-00-00 still applies"
        );
    }
}
