//! ClickHouse connector: [`ChSink`] — streaming HTTP `INSERT … FORMAT RowBinary`
//! (or TabSeparated for the text fallback lane) into a staging MergeTree, swapped in
//! atomically with `EXCHANGE TABLES`.

use crate::error::{Error, Result};
use crate::pipe;
use crate::plan::{Delivered, DestState, Lane, TablePlan, WireFormat};
use crate::sink::{FinishMarked, Loader, Msg};
use crate::Mode;

/// A ClickHouse HTTP endpoint parsed from a `clickhouse://user:pass@host:port/db` URL
/// (`clickhouse+https://` or port 8443 → TLS; port defaults to 8123).
#[derive(Clone)]
pub(crate) struct ChConn {
    base: String,
    user: String,
    password: String,
    database: String,
    client: reqwest::Client,
}

/// `Url` hands back userinfo still percent-encoded (the crate never decodes
/// it) — forgetting this ships `p%2Fw` as the literal password, so auth fails
/// on exactly the passwords that needed encoding to fit in a URL at all. Same
/// helper as the pg/my wire planes (walsender.rs / mywire.rs).
fn pct(s: &str) -> Result<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let h = std::str::from_utf8(&b[i + 1..i + 3])
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| {
                    Error::InvalidInput("bad percent-escape in clickhouse url userinfo".into())
                })?;
            out.push(h);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| Error::InvalidInput("clickhouse url userinfo is not valid utf-8".into()))
}

/// Every claim or close version outranks every renewal version.
///
/// `ReplacingMergeTree(seq)` keeps the max `seq` on merge and `argMax(…, seq)`
/// reads it, so without the bias a renewal stamped a microsecond after a claim
/// would win — and an evicted drain's keeper did exactly that in 0.56.0, on its
/// next tick. Epoch micros stay below 2^62 until about year 148 000, and the
/// sum stays below 2^63.
pub(crate) const CLAIM_SEQ_BIAS: u64 = 1 << 62;

pub(crate) fn lease_seq(collected: u8, micros: u64) -> u64 {
    micros + if collected == 1 { CLAIM_SEQ_BIAS } else { 0 }
}

/// The lease store, shared by both lanes — see `crate::lease`.
///
/// Append-only, like everything else this file writes: `ReplacingMergeTree(seq)`
/// with `argMax` on read, and never `ALTER TABLE … DELETE`. That is a blocking,
/// part-rewriting mutation, and a one-minute CDC schedule would issue well over
/// a thousand a day on the engine whose own comment prices a single statement as
/// "a full HTTP round trip against a window that only has ~7 of them".
///
/// No TTL, on purpose, and 0.56.0's is removed on first contact. A TTL deletes
/// an UNCOLLECTED row that ages out — a drain killed on Friday and looked at on
/// Monday had no lease left, so its lock read as "nothing collects it" and the
/// table was wedged until a human came. And TTL is per part: it could delete a
/// collected version while an older unclaimed version survived in another
/// part, resurrecting a claim that had been taken. Lease rows are a few dozen
/// bytes per run and table; they are not garbage-collected on any engine.
///
/// Node-local, and legitimately: the CDC lane refuses a Replicated destination
/// outright, so everything it touches is node-local already.
pub(crate) async fn ensure_lease_table(ch: &ChConn) -> Result<()> {
    ch.exec(&format!(
        "CREATE TABLE IF NOT EXISTS `{t}` (\
           dest_key String, token String, \
           expires_at DateTime64(6, 'UTC'), collected UInt8, seq UInt64) \
         ENGINE = ReplacingMergeTree(seq) ORDER BY (dest_key, token)",
        t = crate::lease::LEASE_TABLE
    ))
    .await?;
    remove_lease_ttl(ch).await
}

/// Once per process and destination: a table 0.56.0 created carries
/// `TTL … DELETE`, and it goes.
async fn remove_lease_ttl(ch: &ChConn) -> Result<()> {
    static DONE: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    let key = format!("{}{}", ch.base, ch.database);
    let done = DONE.get_or_init(Default::default);
    if done.lock().expect("lease ttl memo").contains(&key) {
        return Ok(());
    }
    let engine = ch
        .read(&format!(
            "SELECT engine_full FROM system.tables \
             WHERE database = currentDatabase() AND name = '{}' FORMAT TabSeparatedRaw",
            crate::lease::LEASE_TABLE
        ))
        .await?;
    if engine.contains(" TTL ") {
        ch.exec(&format!(
            "ALTER TABLE `{}` REMOVE TTL",
            crate::lease::LEASE_TABLE
        ))
        .await?;
    }
    done.lock().expect("lease ttl memo").insert(key);
    Ok(())
}

/// One row-version. `ttl` seconds of life from now; a NEGATIVE value releases,
/// and is spelled as an explicit epoch rather than `INTERVAL -n SECOND` —
/// ClickHouse rejects the negative literal there, and because the release is
/// best-effort the rejection was silent and the row stayed live (measured: a
/// finished drain's lease read as alive for its full TTL).
pub(crate) async fn lease_write(
    ch: &ChConn,
    key: &str,
    token: &str,
    ttl: i64,
    collected: u8,
) -> Result<()> {
    ensure_lease_table(ch).await?;
    let expires = if ttl >= 0 {
        format!("now64(6) + INTERVAL {ttl} SECOND")
    } else {
        "toDateTime64(0, 6, 'UTC')".to_string()
    };
    ch.exec(&format!(
        "INSERT INTO `{t}` (dest_key, token, expires_at, collected, seq) \
         SELECT '{k}', '{tok}', {expires}, {collected}, \
                toUnixTimestamp64Micro(now64(6)) + {bias}",
        t = crate::lease::LEASE_TABLE,
        k = ch_str(key),
        tok = ch_str(token),
        bias = lease_seq(collected, 0),
    ))
    .await
    .map(|_| ())
}

/// A renewal writes a new version only while the row EXISTS and is NOT
/// collected, in one statement, so it can never resurrect a claim — the
/// unconditional write it replaces overwrote a collector's claim on the
/// evicted drain's next tick. Expiry is deliberately not in the predicate: a
/// lapsed lease nobody claimed is still this run's, and renewing it is right.
/// Returns how many versions it wrote.
pub(crate) async fn lease_renew(ch: &ChConn, keys: &[String], token: &str) -> Result<u64> {
    let mut n = 0;
    for k in keys {
        let written = ch
            .exec_written(
                &format!(
                    "INSERT INTO `{t}` (dest_key, token, expires_at, collected, seq) \
                     SELECT '{k}', '{tok}', now64(6) + INTERVAL {ttl} SECOND, 0, \
                            toUnixTimestamp64Micro(now64(6)) \
                     WHERE 1 IN (SELECT toUInt8(count() > 0 AND argMax(collected, seq) = 0) \
                                 FROM `{t}` WHERE dest_key = '{k}' AND token = '{tok}')",
                    t = crate::lease::LEASE_TABLE,
                    k = ch_str(k),
                    tok = ch_str(token),
                    ttl = crate::lease::ttl_secs(),
                ),
                &[],
            )
            .await?;
        n += written.unwrap_or(0);
    }
    Ok(n)
}

/// This run's keys whose row exists and is not collected. Expiry ignored:
/// only a CLAIM evicts.
pub(crate) async fn lease_unclaimed(ch: &ChConn, token: &str) -> Result<Vec<String>> {
    let body = ch
        .read(&format!(
            "SELECT dest_key FROM `{t}` WHERE token = '{tok}' GROUP BY dest_key \
             HAVING count() > 0 AND argMax(collected, seq) = 0 FORMAT TabSeparatedRaw",
            t = crate::lease::LEASE_TABLE,
            tok = ch_str(token),
        ))
        .await?;
    Ok(body
        .lines()
        .map(|l| l.trim_end_matches('\r'))
        .filter(|l| !l.is_empty())
        .map(String::from)
        .collect())
}

pub(crate) async fn lease_get(
    ch: &ChConn,
    key: &str,
    token: &str,
) -> Result<Option<crate::lease::Lease>> {
    let body = match ch
        .read(&format!(
            "SELECT toInt64(dateDiff('second', now64(6), argMax(expires_at, seq))), \
                    toUInt8(argMax(collected, seq)), count() \
             FROM `{t}` WHERE dest_key = '{k}' AND token = '{tok}' FORMAT TabSeparated",
            t = crate::lease::LEASE_TABLE,
            k = ch_str(key),
            tok = ch_str(token),
        ))
        .await
    {
        Ok(b) => b,
        // No lease store = nothing is leased. Never an error: it is the default
        // state of every destination that has never run a drain, and failing
        // here would fail every bulk transfer into a fresh database.
        Err(Error::Transfer(m)) if m.contains("UNKNOWN_TABLE") || m.contains("doesn't exist") => {
            return Ok(None)
        }
        Err(e) => return Err(e),
    };
    // An aggregate: always exactly one row. A field that does not parse is
    // a damaged answer, not "no lease" — read as 0 it made the drain's lock
    // look Absent and a peer's guard blind (MASTER M-31).
    let mut f = body.trim().split('\t');
    let n: u64 = parse_num(f.clone().nth(2).unwrap_or(""), "lease row count")?;
    if n == 0 {
        return Ok(None);
    }
    let expires_in: i64 = parse_num(f.next().unwrap_or(""), "lease expiry")?;
    let collected: u8 = parse_num(f.next().unwrap_or(""), "lease collected flag")?;
    Ok(Some(crate::lease::Lease {
        expires_in,
        collected: collected != 0,
    }))
}

/// Check-then-act, and the comment says so rather than pretending otherwise:
/// ClickHouse has no transaction and no row lock. Two collectors both succeed,
/// which is correct — collecting is not proceeding, and each still meets the
/// other's lock. The claim version is biased above every renewal, so the
/// victim's keeper cannot write over it, and its statements carry the
/// ownership predicate that reads it.
pub(crate) async fn lease_claim(
    ch: &ChConn,
    key: &str,
    token: &str,
) -> Result<crate::guard::Claim> {
    use crate::guard::Claim;
    Ok(match lease_get(ch, key, token).await? {
        None => Claim::Absent,
        Some(l) if l.collected => Claim::Taken,
        Some(l) if l.expires_in > 0 => Claim::Refused,
        Some(_) => {
            lease_write(ch, key, token, crate::lease::ttl_secs() as i64, 1).await?;
            Claim::Taken
        }
    })
}

pub(crate) async fn lease_close(ch: &ChConn, key: &str, token: &str) {
    let _ = lease_write(ch, key, token, -1, 1).await;
}

/// The guard's view of a ClickHouse destination: the URL's database, spelled.
///
/// It scans `[Lock, Staging, New]` in BOTH lanes: the shadow (`New`) is what an
/// engine-carrying replace EXCHANGEs onto the destination, and after the
/// exchange it holds the old table's data — a publishing object exactly as much
/// as staging is, which the CDC lane could not see in 0.56.0.
///
/// `on_cluster` is the bulk lane's `ON CLUSTER` clause (and `SYNC` on drops, so
/// a Replicated table's ZooKeeper path is really free afterwards). The CDC lane
/// passes `None`: it refuses a clustered destination outright.
pub(crate) struct ChGuard {
    ch: ChConn,
    on_cluster: Option<String>,
}

impl ChGuard {
    pub(crate) fn new(ch: ChConn, on_cluster: Option<String>) -> Self {
        ChGuard { ch, on_cluster }
    }

    fn oc(&self) -> String {
        self.on_cluster
            .as_deref()
            .map(|c| format!(" ON CLUSTER `{c}`"))
            .unwrap_or_default()
    }

    fn drop_sql(&self, raw: &str) -> String {
        if self.on_cluster.is_some() { format!("DROP TABLE IF EXISTS {}{} SYNC", ch_ident(raw), self.oc()) } else { format!("DROP TABLE IF EXISTS {}", ch_ident(raw)) }
    }

    /// Kill every unfinished mutation of `table` that reads `scratch`.
    ///
    /// A replica window's DELETE joins against its run's key table, and a
    /// DELETE whose client is gone (a killed drain, a client-side deadline)
    /// goes on server-side as a mutation that reads the key table part by
    /// part. Dropped under it, every part left fails UNKNOWN_TABLE for good,
    /// and every later mutation of the table queues behind it: the table's
    /// next DELETE fails UNFINISHED, on every run, until someone kills it
    /// (measured on 24.8, which has no patch-part deletes). Killing it is
    /// safe: it belongs to a window whose watermark was never written, and
    /// that window's replay deletes the same keys again.
    ///
    /// Asked first, so a sweep with nothing pending — every ordinary one —
    /// needs no KILL grant.
    async fn kill_readers(&self, table: &str, scratch: &str) -> Result<()> {
        let pred = format!(
            "database = currentDatabase() AND table = '{}' AND NOT is_done AND position(command, '{}') > 0",
            ch_str(table),
            ch_str(scratch)
        );
        let n = self
            .ch
            .read(&format!(
                "SELECT count() FROM system.mutations WHERE {pred}"
            ))
            .await?;
        if n.trim() == "0" {
            return Ok(());
        }
        self.ch
            .exec(&format!("KILL MUTATION WHERE {pred}"))
            .await
            .map(|_| ())
            .map_err(|e| {
                Error::Transfer(format!(
                "{table}: a mutation still reads {scratch}, the key table of a run that stopped \
                 mid-window, and it could not be killed ({e}). It is kept until the mutation is \
                 gone: kill it with KILL MUTATION WHERE table = '{table}' AND position(command, \
                 '{scratch}') > 0, or let it finish; the next run then drops the key table"
            ))
            })
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for ChGuard {
    fn limit(&self) -> usize {
        crate::naming::ROOMY
    }

    fn dest_label(&self, bare: &str) -> String {
        format!("{}.{bare}", self.ch.database())
    }

    fn scan_kinds(&self) -> &'static [crate::naming::Artifact] {
        use crate::naming::Artifact::*;
        &[Lock, Staging, New]
    }

    async fn list(
        &self,
        bare: &str,
        kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        // The token sits BETWEEN head and suffix, so the pattern is
        // head + wildcard + suffix, never a prefix. `_` and `%` are LIKE
        // wildcards and every suffix is full of the first, so both are escaped;
        // the one `%` in the middle is the only live wildcard. The finished
        // pattern goes through `ch_str`, which doubles the backslashes for the
        // string literal — ClickHouse unescapes the literal first, and LIKE then
        // sees `\_` exactly as intended.
        if kinds.is_empty() {
            return Ok(Vec::new());
        }
        let esc = |v: &str| {
            v.replace('\\', "\\\\")
                .replace('_', "\\_")
                .replace('%', "\\%")
        };
        let preds: Vec<String> = kinds
            .iter()
            .map(|&a| {
                let (head, suffix) = crate::naming::artifact_match(bare, a, crate::naming::ROOMY);
                let pattern = format!("{}%{}", esc(&head), esc(suffix));
                format!("name LIKE '{}'", ch_str(&pattern))
            })
            .collect();
        // On a cluster this reads whichever node the balancer answered from,
        // which is enough: every marker is created ON CLUSTER. TabSeparatedRaw,
        // like the other catalog reads in this file: a name that came back
        // escaped would neither match nor drop cleanly.
        let found = self
            .ch
            .exec(&format!(
                "SELECT name FROM system.tables \
                 WHERE database = currentDatabase() AND ({}) \
                 FORMAT TabSeparatedRaw",
                preds.join(" OR ")
            ))
            .await?;
        let out = found
            .lines()
            .map(|l| l.trim_end_matches('\r'))
            .filter(|l| !l.is_empty())
            .map(crate::guard::Listed::same)
            .collect();
        Ok(out)
    }

    /// One column it never reads: the name is the whole message.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        self.ch
            .exec(&format!(
                "CREATE TABLE IF NOT EXISTS {}{} (t UInt8) ENGINE = Memory",
                ch_ident(raw),
                self.oc()
            ))
            .await
            .map(|_| ())
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        drop_own_maybe_exit(&self.ch, &self.drop_sql(raw), crate::shutdown::PROCESS_EXIT_BUDGET, std::time::Duration::ZERO).await.map(|_| ()).map_err(|e| Error::Transfer(format!("drop {raw}: {e}")))
    }

    async fn lease_get(&self, key: &str, token: &str) -> Result<Option<crate::lease::Lease>> {
        lease_get(&self.ch, key, token).await
    }

    async fn lease_claim(&self, key: &str, token: &str) -> Result<crate::guard::Claim> {
        lease_claim(&self.ch, key, token).await
    }

    async fn lease_close(&self, proof: crate::guard::Released) {
        lease_close(&self.ch, &proof.key, &proof.token).await
    }

    /// A run's run-scoped CDC scratch: its key table, and a changelog rebuild
    /// it left half way. Exact token, never lineage; a bulk token has none,
    /// and the drops are IF EXISTS.
    ///
    /// The key table goes only once no mutation reads it (`kill_readers`),
    /// and is checked again after the drop: a DELETE analysed just before it
    /// can register its mutation after the first look. A kill that fails
    /// keeps the key table and fails the sweep, so the markers stay and a
    /// later run tries again — the mutation may finish against it meanwhile.
    ///
    /// Every drop is attempted and the first failure reported: stopping at
    /// the first would leave the rest for a sweep that may never come again.
    async fn sweep_run(&self, bare: &str, token: &str) -> Result<()> {
        use crate::naming::{artifact_ident_tok, Artifact, ROOMY};
        let kt = artifact_ident_tok(bare, Artifact::CdcDelete, ROOMY, token);
        let mut first = self.kill_readers(bare, &kt).await;
        if first.is_ok() {
            first = self.drop_object(&kt).await;
        }
        if first.is_ok() {
            first = self.kill_readers(bare, &kt).await;
        }
        let r = self
            .drop_object(&artifact_ident_tok(
                bare,
                Artifact::ChangelogTmp,
                ROOMY,
                token,
            ))
            .await;
        if first.is_ok() {
            first = r;
        }
        first
    }
}

/// `written_rows` out of an `X-ClickHouse-Summary` header — a flat JSON object
/// of quoted numbers, e.g. `{"read_rows":"1","written_rows":"1",…}`.
fn summary_written_rows(h: &str) -> Option<u64> {
    let at = h.find("\"written_rows\"")? + "\"written_rows\"".len();
    let rest = h[at..].trim_start().strip_prefix(':')?.trim_start();
    let rest = rest.strip_prefix('"').unwrap_or(rest);
    let end = rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len());
    rest[..end].parse().ok()
}

/// Plain HTTP to a host that is not loopback: every statement carries the
/// password in cleartext (basic auth), and nothing said so — Postgres and
/// MySQL default to TLS off loopback (P2). A warning, not a refusal: plain
/// HTTP behind a cluster's load balancer is a working deployment today.
fn plaintext_remote(url: &str, https: bool) -> bool {
    !https && !crate::dialect::mysql::host_is_loopback(url)
}

fn warn_plaintext_once(host: &str) {
    static WARNED: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<String>>> =
        std::sync::OnceLock::new();
    let fresh = WARNED
        .get_or_init(Default::default)
        .lock()
        .map(|mut s| s.insert(host.to_string()))
        .unwrap_or(false);
    if fresh {
        crate::progress::warn(&format!(
            "clickhouse: {host} is reached over plain HTTP, so the password and every row \
             travel unencrypted — use clickhouse+https:// (port 8443) unless this network \
             is trusted"
        ));
    }
}

impl ChConn {
    pub(crate) fn parse(url: &str) -> Result<Self> {
        let u = reqwest::Url::parse(url)
            .map_err(|e| crate::urlerr::bad_url("clickhouse url", url, e))?;
        let https = matches!(u.scheme(), "clickhouse+https" | "https") || u.port() == Some(8443);
        let host = u
            .host_str()
            .ok_or_else(|| Error::InvalidInput("clickhouse url: missing host".into()))?;
        let port = u.port().unwrap_or(if https { 8443 } else { 8123 });
        let database = u.path().trim_start_matches('/').to_string();
        if plaintext_remote(url, https) {
            warn_plaintext_once(host);
        }
        Ok(Self {
            base: format!("{}://{host}:{port}/", if https { "https" } else { "http" }),
            user: if u.username().is_empty() {
                "default".into()
            } else {
                pct(u.username())?
            },
            password: pct(u.password().unwrap_or(""))?,
            database: if database.is_empty() {
                "default".into()
            } else {
                database
            },
            // Below the server's 10 s `keep_alive_timeout`; see `client_idle`.
            client: crate::http::client_idle(std::time::Duration::from_millis(
                crate::http::pool_idle_ms(),
            )),
        })
    }

    /// Common query params. `wait_end_of_query=1` buffers the response until the
    /// statement fully completed, so the HTTP status is trustworthy (otherwise an
    /// insert can fail after a 200 was already sent).
    /// Settings pinned on EVERY request. A server profile may set any of
    /// these, and each one shortens or alters an answer while ClickHouse
    /// still says 200: `limit`/`offset` cut every SELECT (a count, a
    /// watermark, the source stream), a `*_overflow_mode=break` stops a read
    /// at a quota and returns what it had, `skip_unavailable_shards` drops a
    /// shard, `additional_table_filters` hides rows, the query cache answers
    /// from an old result, parallel replicas split a read across replicas.
    /// The source's `count()` cross-check is gone, so nothing caught it
    /// (MASTER M-30). Every overflow becomes an exception instead.
    const PINNED: [(&'static str, &'static str); 19] = [
        ("limit", "0"),
        ("offset", "0"),
        ("result_overflow_mode", "throw"),
        ("read_overflow_mode", "throw"),
        ("read_overflow_mode_leaf", "throw"),
        ("timeout_overflow_mode", "throw"),
        ("timeout_overflow_mode_leaf", "throw"),
        ("transfer_overflow_mode", "throw"),
        ("sort_overflow_mode", "throw"),
        ("group_by_overflow_mode", "throw"),
        ("set_overflow_mode", "throw"),
        ("join_overflow_mode", "throw"),
        ("distinct_overflow_mode", "throw"),
        ("skip_unavailable_shards", "0"),
        ("final", "0"),
        ("use_query_cache", "0"),
        ("max_parallel_replicas", "1"),
        ("additional_table_filters", "{}"),
        ("additional_result_filter", ""),
    ];

    /// Pinned on every INSERT: a profile's error allowance skips bad rows
    /// with a 200, an async insert acknowledges before the data is written,
    /// and deduplication drops a block identical to an earlier one — on a
    /// Replicated staging table, a legitimately repeated block of rows.
    const INSERT_PINNED: [(&'static str, &'static str); 4] = [
        ("input_format_allow_errors_num", "0"),
        ("input_format_allow_errors_ratio", "0"),
        ("async_insert", "0"),
        ("insert_deduplicate", "0"),
    ];

    fn params<'a>(&'a self, extra: &'a str) -> [(&'a str, &'a str); 5] {
        [
            ("database", self.database.as_str()),
            ("wait_end_of_query", "1"),
            ("date_time_input_format", "best_effort"),
            // Naive datetimes travel as-if-UTC on the binary lanes; pinning the
            // session makes the text lane parse AND `toString(max(cursor))` render in
            // the same frame — otherwise a non-UTC ClickHouse server shifts the
            // incremental watermark by its offset (silent loss or duplicates).
            // Requires ClickHouse ≥ 23.6.
            ("session_timezone", "UTC"),
            ("query", extra),
        ]
    }

    pub(crate) fn database(&self) -> &str {
        &self.database
    }

    /// Streaming `SELECT` for the ClickHouse SOURCE. `wait_end_of_query=0` is the
    /// whole point: the sink's `=1` materializes the entire result server-side
    /// before sending a byte (measured: 452 MB for a 1M-row table), which no
    /// capped container survives. The cost is that a mid-stream failure still
    /// answers 200 with its exception glued to the body — the source's row-count
    /// check is what catches that.
    pub(crate) async fn query_stream(&self, sql: &str) -> Result<reqwest::Response> {
        let resp = self
            .client
            .post(&self.base)
            .basic_auth(&self.user, Some(&self.password))
            .query(&[
                ("database", self.database.as_str()),
                ("wait_end_of_query", "0"),
                ("session_timezone", "UTC"),
            ])
            .query(&Self::PINNED)
            .body(sql.to_string())
            .send()
            .await
            .map_err(|e| Error::Connect(format!("clickhouse: {}", crate::http::why(e))))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Error::Transfer(format!(
                "clickhouse {status}: {}{}",
                body.trim(),
                readonly_hint(&body)
            )));
        }
        Ok(resp)
    }

    /// Run a statement with no input data (DDL, small SELECTs); returns the body.
    /// The SQL travels as the POST body — a body-less POST has no Content-Length and
    /// ClickHouse rejects it with 411.
    ///
    /// Retries exactly the failures where the statement provably did not run:
    /// a connection that was never established, and a 5xx that came from
    /// something in FRONT of ClickHouse (a load balancer draining a node, a
    /// proxy restarting). Both are common in the cluster deployments this
    /// lane is aimed at, and both used to fail an entire scheduled run.
    ///
    /// It deliberately does NOT retry a ClickHouse exception, including
    /// TOO_MANY_PARTS. An INSERT that throws mid-way has already committed
    /// the blocks it wrote — ClickHouse has no statement-level rollback — so
    /// repeating it would append those rows a second time. On a
    /// ReplacingMergeTree the duplicates eventually collapse; in `changelog`
    /// mode they never do, and a silently doubled change history is worse
    /// than a failed run that the next schedule repeats safely.
    pub(crate) async fn exec(&self, query: &str) -> Result<String> {
        self.exec_inner(query, &[], None).await.map(|(b, _)| b)
    }

    /// `exec` with extra settings on the URL.
    pub(crate) async fn exec_with(&self, query: &str, settings: &[(&str, &str)]) -> Result<String> {
        self.exec_inner(query, settings, None).await.map(|(b, _)| b)
    }

    /// `exec_with`, answering how many rows the statement WROTE, from the
    /// `X-ClickHouse-Summary` header (final, under `wait_end_of_query=1`).
    /// `None` = the header was absent, which is not the same as zero.
    pub(crate) async fn exec_written(
        &self,
        query: &str,
        settings: &[(&str, &str)],
    ) -> Result<Option<u64>> {
        self.exec_inner(query, settings, None).await.map(|(_, w)| w)
    }

    /// A read the server itself refuses to let write (`readonly=2` still
    /// allows per-query settings).
    pub(crate) async fn read(&self, sql: &str) -> Result<String> {
        self.exec_with(sql, &[("readonly", "2")]).await
    }

    /// Binary read (`FORMAT RowBinary`, `readonly=2`), returning raw bytes
    /// without UTF-8 validation.
    pub(crate) async fn read_bytes(&self, sql: &str) -> Result<Vec<u8>> {
        const BACKOFF_MS: [u64; 3] = [500, 2000, 4500];
        let mut attempt = 0usize;
        loop {
            let sent = self
                .client
                .post(&self.base)
                .basic_auth(&self.user, Some(&self.password))
                .query(&self.params("")[..4])
                .query(&Self::PINNED)
                .query(&[("readonly", "2")])
                .body(sql.to_string())
                .send()
                .await;
            if matches!(&sent, Err(e) if e.is_connect()) && attempt < BACKOFF_MS.len() {
                tokio::time::sleep(std::time::Duration::from_millis(BACKOFF_MS[attempt])).await;
                attempt += 1;
                continue;
            }
            let resp =
                sent.map_err(|e| Error::Connect(format!("clickhouse: {}", crate::http::why(e))))?;
            let status = resp.status();
            let raw = resp.bytes().await;
            let is_proxy_5xx = matches!(status.as_u16(), 502 | 503 | 504)
                && raw
                    .as_ref()
                    .is_ok_and(|b| !String::from_utf8_lossy(b).contains("DB::Exception"));
            if is_proxy_5xx && attempt < BACKOFF_MS.len() {
                tokio::time::sleep(std::time::Duration::from_millis(BACKOFF_MS[attempt])).await;
                attempt += 1;
                continue;
            }
            let bytes = raw.map_err(|e| {
                Error::Transfer(format!(
                    "clickhouse {status}: the response body could not be read: {}",
                    crate::http::why(e)
                ))
            })?;
            if !status.is_success() {
                let txt = String::from_utf8_lossy(&bytes);
                return Err(Error::Transfer(format!(
                    "clickhouse {status}: {}{}",
                    txt.trim(),
                    readonly_hint(&txt)
                )));
            }
            return Ok(bytes.to_vec());
        }
    }

    /// Execute a read-only SQL query and return the raw streaming HTTP response
    /// so large RowBinary streams (e.g. sorted PK anti-diff) consume O(1) RAM.
    pub(crate) async fn read_stream(&self, sql: &str) -> Result<reqwest::Response> {
        const BACKOFF_MS: [u64; 3] = [500, 2000, 4500];
        let mut attempt = 0usize;
        loop {
            let sent = self
                .client
                .post(&self.base)
                .basic_auth(&self.user, Some(&self.password))
                .query(&self.params("")[..4])
                .query(&Self::PINNED)
                .query(&[("readonly", "2")])
                .body(sql.to_string())
                .send()
                .await;
            if matches!(&sent, Err(e) if e.is_connect()) && attempt < BACKOFF_MS.len() {
                tokio::time::sleep(std::time::Duration::from_millis(BACKOFF_MS[attempt])).await;
                attempt += 1;
                continue;
            }
            let resp =
                sent.map_err(|e| Error::Connect(format!("clickhouse: {}", crate::http::why(e))))?;
            let status = resp.status();
            if status.is_success() {
                return Ok(resp);
            }
            let body = resp.text().await.unwrap_or_default();
            let is_proxy_5xx =
                matches!(status.as_u16(), 502 | 503 | 504) && !body.contains("DB::Exception");
            if is_proxy_5xx && attempt < BACKOFF_MS.len() {
                tokio::time::sleep(std::time::Duration::from_millis(BACKOFF_MS[attempt])).await;
                attempt += 1;
                continue;
            }
            return Err(Error::Transfer(format!(
                "clickhouse {status}: {}{}",
                body.trim(),
                readonly_hint(&body)
            )));
        }
    }

    pub(crate) async fn exec_timeout(&self, query: &str, timeout: std::time::Duration) -> Result<String> {
        self.exec_inner(query, &[], Some(timeout)).await.map(|(b, _)| b)
    }

    async fn exec_inner(&self, query: &str, settings: &[(&str, &str)], timeout: Option<std::time::Duration>) -> Result<(String, Option<u64>)> {
        // Four attempts over ~7s of backoff: long enough for a rolling
        // restart or a failover to finish, short enough that a genuinely
        // down cluster still fails the run rather than hanging the schedule.
        const BACKOFF_MS: [u64; 3] = [500, 2000, 4500];
        let mut attempt = 0usize;
        loop {
            let mut req = self.client.post(&self.base).basic_auth(&self.user, Some(&self.password)).query(&self.params("")[..4]).query(&Self::PINNED).query(settings).body(query.to_string());
            if let Some(t) = timeout { req = req.timeout(t); }
            let sent = req.send().await;
            // A connect error is the only transport failure that PROVES the
            // statement did not run. A timeout does not: `exec` carries
            // mutations — EXCHANGE TABLES, ATTACH PARTITION, DELETE, the
            // state INSERT — and ClickHouse is asked for
            // `wait_end_of_query=1`, so a slow statement and a lost one look
            // identical from here. Repeating an EXCHANGE that actually
            // succeeded swaps the tables BACK; repeating an ATTACH duplicates
            // every row. Neither would raise anything.
            if matches!(&sent, Err(e) if e.is_connect()) && attempt < BACKOFF_MS.len() && !crate::shutdown::process_exit_requested() && crate::shutdown::race_exit(tokio::time::sleep(std::time::Duration::from_millis(BACKOFF_MS[attempt]))).await.is_ok() {
                attempt += 1;
                continue;
            }
            let resp =
                sent.map_err(|e| Error::Connect(format!("clickhouse: {}", crate::http::why(e))))?;
            let status = resp.status();
            // A body that could not be READ is not a body without an
            // exception in it. Defaulting to "" made an unreadable 5xx score
            // as "this came from a proxy, so ClickHouse never saw it" — and
            // retried a mutation on that basis. The distinction is kept.
            // Before the body: `text()` consumes the response, headers and all.
            let written = resp
                .headers()
                .get("X-ClickHouse-Summary")
                .and_then(|v| v.to_str().ok())
                .and_then(summary_written_rows);
            let body_read = resp.text().await;
            let body = body_read.as_deref().unwrap_or("");
            // A 5xx is retryable only when it demonstrably did NOT come from
            // ClickHouse's executor. ClickHouse answers some of its own
            // exceptions with 5xx (SOCKET_TIMEOUT and CANNOT_OPEN_FILE map to
            // 503, NOT_IMPLEMENTED to 501), and those DID reach it — so the
            // status alone is not evidence. The body is: a ClickHouse error
            // always carries `DB::Exception`, a proxy's error page never does.
            let from_proxy_5xx = matches!(status.as_u16(), 502 | 503 | 504)
                && body_read.is_ok()
                && !body.contains("DB::Exception");
            // ...and a proxy 5xx proves "did not run" only for a 503 (no
            // upstream to forward to). A 502/504 means the proxy FORWARDED
            // the statement and lost the answer: a mutation may have run. A
            // repeated EXCHANGE swaps the tables back (old data published,
            // then the staging DROP deletes the new), a repeated ATTACH
            // duplicates every row (MASTER review M-17). Reads (`readonly`)
            // change nothing and still retry on all three.
            let is_read = settings.iter().any(|(k, _)| *k == "readonly");
            let outcome_unknown = from_proxy_5xx && !is_read && status.as_u16() != 503;
            if from_proxy_5xx && !outcome_unknown && attempt < BACKOFF_MS.len() && !crate::shutdown::process_exit_requested() && crate::shutdown::race_exit(tokio::time::sleep(std::time::Duration::from_millis(BACKOFF_MS[attempt]))).await.is_ok() {
                attempt += 1;
                continue;
            }
            if !status.is_success() {
                // A 5xx with no ClickHouse exception in it did not come from
                // ClickHouse; say so, because "clickhouse 503" sends people
                // reading the wrong logs.
                let from_proxy = status.is_server_error() && !body.contains("DB::Exception");
                return Err(Error::Transfer(format!(
                    "clickhouse {status}: {}{}{}",
                    body.trim(),
                    readonly_hint(body),
                    if outcome_unknown {
                        " — a proxy or load balancer in front of ClickHouse forwarded \
                         this statement and lost the answer, so whether it ran is \
                         unknown; apitap does not repeat a statement that changes data \
                         on that basis (a repeated EXCHANGE or ATTACH would corrupt the \
                         table). Re-run once the proxy is healthy."
                    } else if from_proxy {
                        " — this is not a ClickHouse exception, so it came from a \
                         proxy or load balancer in front of it (apitap already \
                         retried this statement)"
                    } else {
                        ""
                    }
                )));
            }
            // A 2xx whose body could not be read is not an empty answer. As
            // "" it became 0 rows staged (and the staging dropped as
            // "success"), an empty guard scan, an absent lease, an empty
            // watermark (MASTER M-31).
            let body = body_read.map_err(|e| {
                Error::Transfer(format!(
                    "clickhouse {status}: the response body could not be read: {}",
                    crate::http::why(e)
                ))
            })?;
            return Ok((body, written));
        }
    }

    /// Stream `body` into `query` (an `INSERT … FORMAT …`): query in the URL, data as
    /// a chunked body. Squash settings force ~1M-row blocks so each worker writes a few
    /// big MergeTree parts instead of hundreds of small ones (the probe showed
    /// OpenFileForWrite climbing into the hundreds — parts churn).
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(crate) async fn insert_stream(&self, query: &str, body: reqwest::Body) -> Result<()> {
        self.insert_stream_with(query, body, &[]).await
    }

    /// `insert_stream` with extra settings on the URL.
    pub(crate) async fn insert_stream_with(
        &self,
        query: &str,
        body: reqwest::Body,
        settings: &[(&str, &str)],
    ) -> Result<()> {
        self.insert_stream_summary(query, body, settings)
            .await
            .map(|_| ())
    }

    /// `insert_stream_with`, answering how many rows the server reported
    /// writing (`X-ClickHouse-Summary`; `None` = the header is absent, which is
    /// not zero). The summary is final under `wait_end_of_query=1`.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub(crate) async fn insert_stream_written(
        &self,
        query: &str,
        body: reqwest::Body,
        settings: &[(&str, &str)],
    ) -> Result<Option<u64>> {
        self.insert_stream_summary(query, body, settings).await
    }

    /// Fast path for an already-assembled in-memory payload (CDC windows): on
    /// plain HTTP without proxies, writes `[headers, body]` directly via
    /// `writev` instead of chopping through hyper's 8 KiB WriteBuf.
    pub(crate) async fn insert_bytes_with(
        &self,
        query: &str,
        body: Vec<u8>,
        settings: &[(&str, &str)],
    ) -> Result<()> {
        self.insert_bytes_written(query, body, settings)
            .await
            .map(|_| ())
    }

    pub(crate) async fn insert_bytes_written(
        &self,
        query: &str,
        body: Vec<u8>,
        settings: &[(&str, &str)],
    ) -> Result<Option<u64>> {
        if let Some(target) = self.raw_http_target() {
            let head =
                self.build_raw_insert_head(&target.host_header, query, settings, Some(body.len()))?;
            let mut stream = ChRawConn::connect(&target, false).await?;
            if let Err(e) = write_vectored_all(&mut stream.tcp, [&head, &body, &[], &[]]).await {
                return Err(stream.finish_after_write_err(e, false).await);
            }
            return stream.read_insert_response().await;
        }
        self.insert_stream_summary(query, reqwest::Body::from(body), settings)
            .await
    }

    /// Open a streaming HTTP/1.1 chunked insert for CDC windows so large
    /// `RowBinary` payloads upload in recycled `2 MiB` chunks directly via
    /// `ChRawConn::writev` without materializing a single multi-tens-of-MiB
    /// render buffer in RAM.
    pub(crate) async fn open_owned_rb_streamer(
        &self,
        query: &str,
        settings: &[(&str, &str)],
    ) -> Result<ChOwnedRbStream> {
        if max_body_bytes() == 0 {
            if let Some(target) = self.raw_http_target() {
                return Ok(ChOwnedRbStream::Raw(
                    ChRawLoader::open_with_settings(self, &target, query, settings, false).await?,
                ));
            }
        }
        let st_owned: Vec<(String, String)> = settings
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        Ok(ChOwnedRbStream::Http {
            ch: self.clone(),
            query: query.to_string(),
            settings: st_owned,
            active: None,
        })
    }

    /// Plain-HTTP direct-socket target (`connect_host`, `port`, `Host` header),
    /// active when `base` is `http://`, no HTTP proxy or read-timeout knob is
    /// set, and `APITAP_CH_RAW_HTTP` is not `"0"`.
    fn raw_http_target(&self) -> Option<RawHttpTarget> {
        if !self.base.starts_with("http://") {
            return None;
        }
        if std::env::var("APITAP_CH_RAW_HTTP")
            .ok()
            .is_some_and(|v| v.trim() == "0")
        {
            return None;
        }
        if std::env::var("APITAP_HTTP_READ_TIMEOUT")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .is_some_and(|v| v > 0)
        {
            return None;
        }
        for k in ["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"] {
            if std::env::var_os(k).is_some_and(|v| !v.is_empty()) {
                return None;
            }
        }
        let u = reqwest::Url::parse(&self.base).ok()?;
        let host_raw = u.host_str()?;
        let port = u.port().unwrap_or(8123);
        let connect_host = host_raw
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host_raw)
            .to_string();
        let host_header = format!("{host_raw}:{port}");
        Some(RawHttpTarget {
            connect_host,
            port,
            host_header,
        })
    }

    fn build_raw_insert_head(
        &self,
        host_header: &str,
        query: &str,
        settings: &[(&str, &str)],
        content_length: Option<usize>,
    ) -> Result<Vec<u8>> {
        use base64::Engine as _;
        let mut u = reqwest::Url::parse(&self.base)
            .map_err(|e| crate::urlerr::bad_url("clickhouse url", &self.base, e))?;
        {
            let mut qp = u.query_pairs_mut();
            for (k, v) in self.params(query) {
                qp.append_pair(k, v);
            }
            for (k, v) in Self::PINNED {
                qp.append_pair(k, v);
            }
            for (k, v) in Self::INSERT_PINNED {
                qp.append_pair(k, v);
            }
            for &(k, v) in settings {
                qp.append_pair(k, v);
            }
            qp.append_pair("min_insert_block_size_rows", "1048576");
            qp.append_pair("min_insert_block_size_bytes", "536870912");
            qp.append_pair("input_format_null_as_default", "0");
        }
        let path = u.path();
        let pq = match u.query() {
            Some(q) => format!("{path}?{q}"),
            None => path.to_string(),
        };
        let auth = base64::engine::general_purpose::STANDARD
            .encode(format!("{}:{}", self.user, self.password));
        let framing = match content_length {
            Some(n) => format!("Content-Length: {n}\r\n"),
            None => "Transfer-Encoding: chunked\r\n".to_string(),
        };
        let mut head = Vec::with_capacity(pq.len() + auth.len() + 192);
        head.extend_from_slice(b"POST ");
        head.extend_from_slice(pq.as_bytes());
        head.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        head.extend_from_slice(host_header.as_bytes());
        head.extend_from_slice(b"\r\nAuthorization: Basic ");
        head.extend_from_slice(auth.as_bytes());
        head.extend_from_slice(b"\r\n");
        head.extend_from_slice(framing.as_bytes());
        head.extend_from_slice(b"Connection: close\r\n\r\n");
        Ok(head)
    }

    async fn insert_stream_summary(
        &self,
        query: &str,
        body: reqwest::Body,
        settings: &[(&str, &str)],
    ) -> Result<Option<u64>> {
        let resp = self
            .client
            .post(&self.base)
            .basic_auth(&self.user, Some(&self.password))
            .query(&self.params(query))
            .query(&Self::PINNED)
            .query(&Self::INSERT_PINNED)
            .query(settings)
            .query(&[
                ("min_insert_block_size_rows", "1048576"),
                ("min_insert_block_size_bytes", "536870912"),
                // The text lane must fail on \\N into a non-Nullable column exactly
                // like the RowBinary lane does — never coerce NULL to 0/''.
                ("input_format_null_as_default", "0"),
            ])
            .body(body)
            .send()
            .await
            .map_err(|e| Error::Transfer(format!("clickhouse insert: {}", crate::http::why(e))))?;
        let status = resp.status();
        // Before the body: `text()` consumes the response, headers and all.
        let written = resp
            .headers()
            .get("X-ClickHouse-Summary")
            .and_then(|v| v.to_str().ok())
            .and_then(summary_written_rows);
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            // 413 is never ClickHouse itself — it is a reverse proxy in front of
            // it (nginx `client_max_body_size`, an ALB/ingress body limit).
            // apitap streams one chunked request per worker, so the whole table
            // part counts as one body; the fix is to cap the body, not the chunk.
            if status.as_u16() == 413 {
                return Err(Error::Transfer(format!(
                    "clickhouse {status}: a proxy in front of ClickHouse refused the \
                     request body. apitap streams each worker's data as ONE chunked \
                     request, so a body limit (nginx client_max_body_size, ingress/ALB \
                     caps) rejects it regardless of chunk size. Either raise that limit, \
                     or set APITAP_CH_MAX_BODY=<size below the limit, e.g. 512K> plus a \
                     matching chunk_bytes= to split the load across requests. Proxy said: {}",
                    body.trim()
                )));
            }
            return Err(Error::Transfer(format!(
                "clickhouse {status}: {}",
                body.trim()
            )));
        }
        // Drain any trailing bytes (e.g. chunked 0-byte terminator) so hyper
        // always returns the HTTP/1.1 connection to the keep-alive pool.
        let _ = resp.bytes().await;
        Ok(written)
    }
}

/// Per-request body cap in bytes, from `APITAP_CH_MAX_BODY` (0 = unlimited, the
/// default). Accepts plain bytes or a `K`/`M`/`G` suffix — `512K`, `8M`. Set it
/// when ClickHouse sits behind a proxy that limits request bodies; the loader
/// then finishes the current INSERT and opens another once the cap is reached.
/// Splitting is safe because every format the CH sink accepts (RowBinary,
/// TabSeparated) is record-aligned per the `Loader` contract, so a request only
/// ever ends between whole rows — never inside one.
fn max_body_bytes() -> u64 {
    let Ok(raw) = std::env::var("APITAP_CH_MAX_BODY") else {
        return 0;
    };
    let raw = raw.trim();
    let (digits, mult) = match raw.chars().last() {
        Some('K') | Some('k') => (&raw[..raw.len() - 1], 1u64 << 10),
        Some('M') | Some('m') => (&raw[..raw.len() - 1], 1u64 << 20),
        Some('G') | Some('g') => (&raw[..raw.len() - 1], 1u64 << 30),
        _ => (raw, 1),
    };
    digits
        .trim()
        .parse::<u64>()
        .ok()
        .map(|n| n.saturating_mul(mult))
        .unwrap_or(0)
}

/// A `readonly=1` user cannot take ANY per-query setting, and every request
/// apitap sends carries some (session_timezone, the pinned limits): every
/// transfer failed at its first statement with "Cannot modify 'x' setting in
/// readonly mode" and nothing said what to change (MASTER M-53).
fn readonly_hint(body: &str) -> &'static str {
    if body.contains("in readonly mode") {
        " — this ClickHouse user has readonly=1, which forbids the per-query settings \
         apitap sends with every request. Give it readonly=2 (reads only, settings \
         allowed: ALTER USER u SETTINGS readonly = 2), or readonly=0 for a destination"
    } else {
        ""
    }
}

/// How long `SYSTEM SYNC REPLICA ON CLUSTER` may wait, in seconds. An ON
/// CLUSTER statement gives up at `distributed_ddl_task_timeout` (180 s by
/// default) and SYNC REPLICA at `receive_timeout`: a staging table whose
/// replicas needed longer to fetch failed the finalize on every run (P2).
/// `APITAP_CH_SYNC_TIMEOUT_S`, default 3600.
fn sync_timeout_s() -> String {
    std::env::var("APITAP_CH_SYNC_TIMEOUT_S")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(3600)
        .to_string()
}

fn sync_replica_settings(secs: &str) -> [(&'static str, &str); 2] {
    [
        ("distributed_ddl_task_timeout", secs),
        ("receive_timeout", secs),
    ]
}

/// One scalar from a `FORMAT TabSeparatedRaw` answer: the value as stored,
/// minus the row's newline. The watermark reads ran with the default
/// (escaped) TabSeparated and `.trim()`: a String cursor holding `\` or a
/// tab came back escaped, was stored escaped, and became the next delta's
/// literal; leading/trailing spaces were cut (P2).
fn raw_scalar(body: &str) -> String {
    body.strip_suffix('\n').unwrap_or(body).to_string()
}

/// B357: Query `max(col)` in `TabSeparatedRaw` while unambiguously distinguishing
/// SQL `NULL` (`"0"`) from a literal String `"\N"` (`"1\t\\N"`).
fn max_cursor_sql(col: &str, table: &str, suffix: &str) -> String {
    let c = ch_ident(col);
    format!(
        "SELECT if(isNull(max({c})), '0', concat('1\\t', toString(max({c})))) \
         FROM {table}{suffix} FORMAT TabSeparatedRaw"
    )
}

/// Parse the response of [`max_cursor_sql`]: `"0"` -> `None` (SQL NULL),
/// `"1\t<val>"` -> `Some(<val>)` (preserving literal `"\N"` and spaces).
fn parse_max_cursor_raw(body: &str) -> Result<Option<String>> {
    let raw = raw_scalar(body);
    if raw == "0" || raw.is_empty() {
        return Ok(None);
    }
    if let Some(val) = raw.strip_prefix("1\t") {
        return Ok(Some(val.to_string()));
    }
    Err(Error::Transfer(format!(
        "clickhouse: max(cursor): unexpected response {:?}",
        super::char_excerpt(&raw, 80)
    )))
}

/// B357: Legacy ClickHouse `_apitap_state` cursor-lane rows written before
/// `isNull(max(...))` stored literal `"\N"` when a `Nullable` cursor was NULL
/// in every row. Treat such a row as absent (`None`) BEFORE `naming::cursor_watermark`
/// checks `cursor_col`, so old `"\N"` rows neither win as text nor block switching
/// to another cursor column.
fn strip_legacy_null_ch_state_row(
    row: Option<crate::naming::StateRow>,
) -> Option<crate::naming::StateRow> {
    match row {
        Some(r) if !r.is_cdc() && r.watermark.as_deref() == Some("\\N") => None,
        other => other,
    }
}

/// One number from a ClickHouse answer. A body that is not a number is a
/// damaged answer and fails the run; every count used to default to 0, and a
/// 0 means "nothing staged", "no such table" or "no lease" (MASTER M-31).
fn parse_num<T: std::str::FromStr>(body: &str, what: &str) -> Result<T> {
    let t = body.trim();
    t.parse().map_err(|_| {
        Error::Transfer(format!(
            "clickhouse: {what}: expected a number, got {:?}",
            super::char_excerpt(t, 80)
        ))
    })
}

/// `` ` ``-quote a ClickHouse identifier.
///
/// ClickHouse treats `\` as the escape INSIDE backtick-quoting, so the
/// backslash must be escaped first: escaping only the backtick let an
/// identifier ending in `\` close the quote early and the rest of the name
/// render as statement text — the 2026-10-14 review's REPRO (`` x\`, 42 AS
/// injected_col -- ``). Backslash first, then backtick, and the whole name
/// stays one literal identifier.
pub(crate) fn ch_ident(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "\\`"))
}

/// Strip wrappers/metadata that don't change the wire encoding so an existing
/// destination column can be compared against what this source delivers:
/// Nullable/LowCardinality are transparent in RowBinary, and timezone on
/// DateTime/DateTime64 is display metadata (values are epoch-based; text
/// parsing is pinned by session_timezone=UTC).
fn ch_strip_wrappers(t: &str) -> &str {
    let mut t = t.trim();
    loop {
        let mut stripped = false;
        for w in ["Nullable(", "LowCardinality("] {
            if let Some(rest) = t.strip_prefix(w).and_then(|r| r.strip_suffix(')')) {
                t = rest;
                stripped = true;
            }
        }
        if !stripped {
            break;
        }
    }
    t
}

/// Column-level nullability regardless of wrapper order — ClickHouse spells the
/// idiomatic form `LowCardinality(Nullable(T))` with Nullable INSIDE, and the
/// RowBinary null-flag byte follows the Nullable, not the outermost wrapper.
pub(crate) fn ch_wrapped_nullable(t: &str) -> bool {
    let mut t = t.trim();
    while let Some(rest) = t
        .strip_prefix("LowCardinality(")
        .and_then(|r| r.strip_suffix(')'))
    {
        t = rest;
    }
    t.starts_with("Nullable(")
}

/// The explicit timezone argument of a DateTime/DateTime64 column, if any.
fn ch_explicit_tz(t: &str) -> Option<String> {
    let t = ch_strip_wrappers(t);
    let args = t
        .strip_prefix("DateTime64(")
        .or_else(|| t.strip_prefix("DateTime("))
        .and_then(|r| r.strip_suffix(')'))?;
    args.split(',')
        .map(str::trim)
        .find_map(|a| a.strip_prefix('\'')?.strip_suffix('\'').map(str::to_string))
}

fn ch_base_type(t: &str) -> String {
    let t = ch_strip_wrappers(t);
    if let Some(args) = t
        .strip_prefix("DateTime64(")
        .and_then(|r| r.strip_suffix(')'))
    {
        let precision = args.split(',').next().unwrap_or(args).trim();
        return format!("DateTime64({precision})");
    }
    if t.starts_with("DateTime") && !t.starts_with("DateTime64") {
        return "DateTime".to_string();
    }
    // Bool and UInt8 share the RowBinary wire format — don't reject one for the other.
    if t == "Bool" {
        return "UInt8".to_string();
    }
    t.to_string()
}

/// Escape a string for a single-quoted ClickHouse literal.
pub(crate) fn ch_str(s: &str) -> String {
    s.replace('\\', "\\\\").replace('\'', "\\'")
}

/// The one `_apitap_state` read both lanes send ClickHouse: the row's whole
/// vocabulary, keyed by the lane's spelling of the table, and no predicate on
/// `mode` or `cursor_col` — `naming::state_verdict` decides whose it is.
/// `FINAL`: the table is a ReplacingMergeTree keyed on exactly these two
/// columns, so this is at most one row.
pub(crate) fn state_read_sql(dest_table: &str, source_id: &str) -> String {
    format!(
        "SELECT watermark, cursor_col, mode FROM `_apitap_state` FINAL \
         WHERE dest_table = '{}' AND source_id = '{}' FORMAT TabSeparated",
        ch_str(dest_table),
        ch_str(source_id)
    )
}

/// The row `state_read_sql` returned, if any. An empty watermark reads as
/// none (the column is a plain String, so "" is what an absent value became).
pub(crate) fn state_row_of(body: &str) -> Result<Option<crate::naming::StateRow>> {
    let Some(line) = body.lines().next() else {
        return Ok(None);
    };
    let f: Vec<&str> = line.split('\t').collect();
    if f.len() != 3 {
        return Err(Error::Transfer(format!(
            "malformed state row from ClickHouse: {line:?}"
        )));
    }
    let text = |s: &str| {
        crate::logbased::rowtext::tsv_unescape(s).map(|b| String::from_utf8_lossy(&b).into_owned())
    };
    Ok(Some(crate::naming::StateRow::new(
        text(f[0]).filter(|w| !w.is_empty()),
        text(f[1]),
        text(f[2]),
    )))
}

impl ChSink {
    /// Reading a Replicated table through a load balancer means an arbitrary
    /// replica answers, and it may not have fetched the parts another node
    /// just committed. `select_sequential_consistency` makes the SELECT wait
    /// for them. It matters twice: an under-counted staging table reports a
    /// row count lower than what landed, and — the dangerous one — a stale
    /// `max(cursor)` writes a watermark BEHIND the data, which makes the next
    /// incremental run skip rows silently.
    fn consistent_read(&self) -> &'static str {
        if self.ddl.on_cluster.is_some() {
            " SETTINGS select_sequential_consistency = 1"
        } else {
            ""
        }
    }

    /// Wait until EVERY replica has fetched every part of the staging table.
    /// The balancer spread the INSERTs across nodes, so until this returns no
    /// single node holds the whole load — and both reading it and swapping it
    /// depend on that being true. No-op off a cluster.
    async fn sync_cluster_replicas(&self) -> Result<()> {
        if let Some(cl) = &self.ddl.on_cluster {
            let secs = sync_timeout_s();
            let settings = sync_replica_settings(&secs);
            self.ch
                .exec_with(
                    &format!(
                        "SYSTEM SYNC REPLICA ON CLUSTER {} {}",
                        ch_ident(cl),
                        self.staging_t
                    ),
                    &settings,
                )
                .await
                .map_err(|e| {
                    Error::Transfer(format!(
                        "{e} (replicas get {secs} s to fetch the staging parts; \
                         APITAP_CH_SYNC_TIMEOUT_S raises it)"
                    ))
                })?;
        }
        Ok(())
    }

    /// This destination as the guard sees it: the same connection and the same
    /// ON CLUSTER clause every other object this sink makes is created with, so
    /// a peer talking to another node behind the balancer sees the markers too.
    fn guard(&self) -> ChGuard {
        ChGuard::new(self.ch.clone(), self.ddl.on_cluster.clone())
    }

    /// Take the announcement back, if this run still holds one. Best-effort by
    /// contract: a failure to drop a marker must not fail a finished run.
    async fn release_with_deadline(&self, dl: Option<tokio::time::Instant>) {
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            let res = match dl {
                Some(d) => crate::guard::release_with_timeout(&self.guard(), a, d.saturating_duration_since(tokio::time::Instant::now())).await,
                None => crate::guard::release_or_exit(&self.guard(), a).await,
            };
            if let Err(a) = res {
                a.abandon();
            }
        }
    }

    async fn release(&self) {
        self.release_with_deadline(None).await;
    }

    /// A replace without `engine=` rebuilds the table as plain MergeTree and
    /// EXCHANGEs it in. Over an existing table that is anything else — another
    /// engine, Replicated, Distributed, PARTITION BY, a TTL, column codecs —
    /// that swap silently threw away its engine, replication, retention and
    /// compression (MASTER M-29). Refused before anything is copied, naming
    /// what would be lost; `engine=` (and the table rebuilt deliberately) or a
    /// drop is the operator's call.
    async fn refuse_lossy_replace(&self) -> Result<()> {
        // See `replace_losses` for what a plain rebuild would drop.
        let lit = ch_str(&self.final_bare);
        let row = self
            .ch
            .exec(&format!(
                "SELECT engine, engine_full, partition_key, \
                        (SELECT count() FROM system.columns WHERE database = currentDatabase() \
                         AND table = '{lit}' AND compression_codec != ''), \
                        (SELECT engine FROM system.databases WHERE name = currentDatabase()) \
                 FROM system.tables WHERE database = currentDatabase() AND name = '{lit}' \
                 FORMAT TabSeparatedRaw"
            ))
            .await?;
        let row = row.trim_end_matches('\n');
        if row.is_empty() {
            return Ok(());
        }
        let mut f = row.split('\t');
        let (engine, full, part, codecs, db_engine) = (
            f.next().unwrap_or(""),
            f.next().unwrap_or(""),
            f.next().unwrap_or(""),
            f.next().unwrap_or("0"),
            f.next().unwrap_or(""),
        );
        let lost = replace_losses(engine, full, part, codecs, db_engine);
        if lost.is_empty() {
            return Ok(());
        }
        Err(Error::InvalidInput(format!(
            "mode='replace' would rebuild {} as a plain MergeTree and drop {} \
             (it is: {full}) — pass engine= to say what the new table should be, \
             drop the table first, or use mode='append'",
            self.final_t,
            lost.join(", ")
        )))
    }

    async fn ensure_state_table(&self) -> Result<()> {
        // Cluster mode: the watermark must be one truth across every node a
        // balancer can answer from. A node-local state table would let run N
        // write its watermark on node A and run N+1 read node B's stale copy —
        // a silent incremental skip, the one failure this table exists to
        // prevent. So on a cluster it is Replicated and created ON CLUSTER.
        let (oc, eng) = if self.ddl.on_cluster.is_some() {
            (
                self.ddl.on_cluster_clause(),
                "ReplicatedReplacingMergeTree(synced_at)",
            )
        } else {
            (String::new(), "ReplacingMergeTree(synced_at)")
        };
        self.ch
            .exec(&format!(
                "CREATE TABLE IF NOT EXISTS `_apitap_state`{oc} (\
                   dest_table String, source_id String, cursor_col String, \
                   watermark String, mode String, last_rows UInt64, \
                   synced_at DateTime64(6, 'UTC') DEFAULT now64(6)) \
                 ENGINE = {eng} ORDER BY (dest_table, source_id)"
            ))
            .await?;
        Ok(())
    }

    /// The staging table after the publish: best-effort, because the data is
    /// already live and its watermark written. A failure leaves the table
    /// for the next run's scan to name rather than failing a run that
    /// landed (or, for an append, re-landing it).
    async fn drop_staging_after_publish(&self, dl: &mut Option<tokio::time::Instant>) {
        let sql = format!("DROP TABLE IF EXISTS {}", self.staging_t);
        if let Err(e) = drop_own_deadline(&self.ch, &sql, dl).await {
            crate::progress::warn(&format!(
                "clickhouse: published, but dropping {} failed ({e}); the next run of \
                 this table will name it — drop it by hand (a table over \
                 max_table_size_to_drop needs that setting raised)",
                self.staging_t
            ));
        }
    }

    /// A flipped bootstrap created the table this run publishes, so only THIS
    /// source's state row can be stale; a sibling source's row is not this
    /// run's to delete (M-11: the blanket DELETE wiped a peer's watermark).
    async fn publish_state_flipped(&self, staged_wm: Option<&str>, rows: u64) -> Result<()> {
        self.ensure_state_table().await?;
        if let Some(sid) = &self.source_id {
            self.ch
                .exec(&format!(
                    "DELETE FROM `_apitap_state` WHERE dest_table = '{}' AND source_id = '{}'",
                    ch_str(&self.final_bare),
                    ch_str(sid)
                ))
                .await?;
        }
        if let Some(wm) = staged_wm {
            self.write_state(wm, rows).await?;
        }
        Ok(())
    }

    async fn write_state(&self, watermark: &str, rows: u64) -> Result<()> {
        let (Some(cursor), Some(source_id)) = (&self.cursor_col, &self.source_id) else {
            return Ok(());
        };
        self.ch
            .exec(&format!(
                "INSERT INTO `_apitap_state` \
                 (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
                 SELECT '{}', '{}', '{}', '{}', '{}', {rows}, {}",
                ch_str(&self.final_bare),
                ch_str(source_id),
                ch_str(cursor),
                ch_str(watermark),
                self.mode_str,
                state_version_expr(&[(self.final_bare.as_str(), source_id.as_str())]),
            ))
            .await?;
        Ok(())
    }
}

/// The `mode` a cursor run's state row records. Merge is refused above, so a
/// non-append run here is an append bootstrapping as a full replace. It was
/// labelled "merge" — a mode this destination cannot run, which then showed
/// up in the cross-lane refusal ("managed by mode='merge'"). Every other
/// destination writes "replace" for the bootstrap.
fn state_mode_label(mode: Mode) -> &'static str {
    match mode {
        Mode::Append => "append",
        _ => "replace",
    }
}

/// The `synced_at` a state row is written with: the server's now, but never
/// at or before the newest row already there for these keys. The state table
/// is `ReplacingMergeTree(synced_at)` and every read takes the newest
/// version, and the column defaulted to now64(6): after a backward clock step
/// (NTP, a VM restore) or across the nodes of a balanced fleet, a NEWER
/// watermark got an OLDER stamp, FINAL / argMax kept returning the old one,
/// and the next run resumed behind — re-landing rows (P2). One uncorrelated
/// scalar subquery (24.8 refuses correlated ones); an empty table's max is
/// the epoch, so a first write is simply now.
pub(crate) fn state_version_expr(keys: &[(&str, &str)]) -> String {
    let pred = keys
        .iter()
        .map(|(t, s)| {
            format!(
                "(dest_table = '{}' AND source_id = '{}')",
                ch_str(t),
                ch_str(s)
            )
        })
        .collect::<Vec<_>>()
        .join(" OR ");
    let pred = if pred.is_empty() {
        "0".to_string()
    } else {
        pred
    };
    format!(
        "greatest(now64(6), (SELECT max(synced_at) FROM `_apitap_state` WHERE {pred}) + toIntervalMicrosecond(1))"
    )
}

/// The error a flipped bootstrap returns when its atomic claim on the final
/// name lost to a peer that published first.
fn flipped_lost(table: &str, e: Error) -> Error {
    Error::InvalidInput(crate::naming::lost_first_run(table, &format!(" ({e})")))
}

/// ClickHouse column type for a delivered value.
fn ch_type_of(d: &Delivered) -> String {
    match d {
        Delivered::Int { bytes, unsigned } => {
            let width = match bytes {
                1 => "8",
                2 => "16",
                4 => "32",
                _ => "64",
            };
            format!("{}Int{width}", if *unsigned { "U" } else { "" })
        }
        Delivered::Float32 => "Float32".into(),
        Delivered::Float64 => "Float64".into(),
        Delivered::Decimal { p: 0, .. } => "Float64".into(), // defensive; planners avoid it
        Delivered::Decimal { p, s } => format!("Decimal({p}, {s})"),
        Delivered::Bool => "UInt8".into(),
        Delivered::Date => "Date32".into(),
        Delivered::DateTime { utc: false } => "DateTime64(6)".into(),
        Delivered::DateTime { utc: true } => "DateTime64(6, 'UTC')".into(),
        Delivered::Uuid => "UUID".into(),
        Delivered::Json | Delivered::Text => "String".into(),
        Delivered::Bytes => "String".into(),
    }
}

/// User-chosen DDL for the table apitap CREATES (engine standard: any
/// MergeTree-family engine, Replicated included). All optional; `None` = today's
/// defaults. Ignored when the destination already exists — the existing table is
/// the structural authority.
#[derive(Clone, Debug, Default)]
pub struct ChDdl {
    pub engine: Option<String>,
    pub order_by: Option<String>,
    pub on_cluster: Option<String>,
    /// A multi-table run's per-table `order_by` (`order_by={"t": "k"}`),
    /// resolved for each table by `for_table`. Only the changelog rebuild
    /// read it, so every bulk table fell back to the cursor or tuple() (N12).
    pub order_by_per_table: std::collections::HashMap<String, String>,
}

/// An engine that merges rows sharing a sorting key on its own (Replacing,
/// Summing, Aggregating, Collapsing, VersionedCollapsing, Graphite), plain or
/// Replicated/Shared.
pub(crate) fn collapses_by_key(engine: &str) -> bool {
    let family = engine.split('(').next().unwrap_or("").trim();
    let family = family
        .strip_prefix("Replicated")
        .or_else(|| family.strip_prefix("Shared"))
        .unwrap_or(family);
    family != "MergeTree" && family.ends_with("MergeTree")
}

/// The MergeTree family — the only engines whose parts survive our staging→final
/// ATTACH/EXCHANGE choreography.
const MERGETREE_FAMILY: [&str; 14] = [
    "MergeTree",
    "ReplacingMergeTree",
    "SummingMergeTree",
    "AggregatingMergeTree",
    "CollapsingMergeTree",
    "VersionedCollapsingMergeTree",
    "GraphiteMergeTree",
    "ReplicatedMergeTree",
    "ReplicatedReplacingMergeTree",
    "ReplicatedSummingMergeTree",
    "ReplicatedAggregatingMergeTree",
    "ReplicatedCollapsingMergeTree",
    "ReplicatedVersionedCollapsingMergeTree",
    "ReplicatedGraphiteMergeTree",
];

impl ChDdl {
    /// Extract + gate the ClickHouse-only options in ONE place for every
    /// dispatch entry point: a non-ClickHouse destination with any of them set
    /// is refused loudly here.
    pub(crate) fn from_opts(
        opts: &crate::TransferOptions,
        dest_is_clickhouse: bool,
    ) -> Result<Self> {
        if !dest_is_clickhouse
            && (opts.engine.is_some()
                || opts.order_by.is_some()
                || !opts.order_by_per_table.is_empty()
                || opts.on_cluster.is_some())
        {
            return Err(Error::InvalidInput(
                "engine/order_by/on_cluster only apply to ClickHouse destinations".into(),
            ));
        }
        // Refused HERE, on the user's own mode argument, before the pipeline
        // can rewrite it: an append into a table that does not exist yet runs
        // as a replace internally, which would slip past a check made further
        // in. The append finalize is a node-local part attach; behind a load
        // balancer it can attach from a replica that has not fetched every
        // part and land a silent subset.
        if opts.mode == crate::Mode::Append && opts.on_cluster.is_some() {
            return Err(Error::InvalidInput(
                "mode='append' with on_cluster is not supported yet — its \
                 finalize attaches parts on whichever node answers, which \
                 behind a load balancer may be a replica missing some of them. \
                 Use mode='replace', or point apitap at one node instead of \
                 the balancer."
                    .into(),
            ));
        }
        Ok(Self {
            engine: opts.engine.clone(),
            order_by: opts.order_by.clone(),
            on_cluster: opts.on_cluster.clone(),
            order_by_per_table: opts.order_by_per_table.clone(),
        })
    }

    /// The DDL for one table of a run: its own `order_by` entry, by the name
    /// it was given or its bare name, over the run-wide one.
    pub(crate) fn for_table(mut self, table: &str) -> Self {
        let bare = table.rsplit_once('.').map_or(table, |(_, t)| t);
        if let Some(ob) = self
            .order_by_per_table
            .get(table)
            .or_else(|| self.order_by_per_table.get(bare))
        {
            self.order_by = Some(ob.clone());
        }
        self
    }

    fn validate(&self) -> Result<()> {
        if let Some(engine) = &self.engine {
            let family = engine.split('(').next().unwrap_or("").trim();
            if !MERGETREE_FAMILY.contains(&family) {
                return Err(Error::InvalidInput(format!(
                    "engine '{family}' is not a MergeTree-family engine — apitap \
                     loads through a staging table and attaches its parts, which \
                     only the MergeTree family supports (e.g. MergeTree, \
                     ReplacingMergeTree(v), ReplicatedReplacingMergeTree(v))"
                )));
            }
            if let Some(bad) = engine
                .chars()
                .find(|c| !c.is_ascii_alphanumeric() && !"_(),'{}/. +-".contains(*c))
            {
                return Err(Error::InvalidInput(format!(
                    "engine contains unexpected character '{bad}'"
                )));
            }
            // Exactly `Family` or `Family(args)` — a trailing PARTITION BY / TTL /
            // SETTINGS smuggled after the args would silently change storage.
            let shape_ok = match engine.split_once('(') {
                None => engine.trim() == family,
                Some((head, rest)) => {
                    let mut depth = 1u32;
                    let mut in_quote = false;
                    let mut end = None;
                    for (i, c) in rest.char_indices() {
                        match c {
                            '\'' => in_quote = !in_quote,
                            '(' if !in_quote => depth += 1,
                            ')' if !in_quote => {
                                depth -= 1;
                                if depth == 0 {
                                    end = Some(i);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    head.trim() == family && end.is_some_and(|i| rest[i + 1..].trim().is_empty())
                }
            };
            if !shape_ok {
                return Err(Error::InvalidInput(format!(
                    "engine must be exactly Family or Family(args) — put PARTITION \
                     BY/TTL/SETTINGS on a pre-created table instead (got '{engine}')"
                )));
            }
        }
        if let Some(ob) = &self.order_by {
            if ob.trim().is_empty() {
                return Err(Error::InvalidInput("order_by is empty".into()));
            }
            // Outside backticks: the whitelist. Inside: anything, as
            // `ch_ident` quotes it (a CDC bootstrap orders by its key that
            // way, so a key named `user$id` or `número` is legal; R1).
            let mut bare = String::with_capacity(ob.len());
            let mut it = ob.chars();
            while let Some(c) = it.next() {
                if c != '`' {
                    bare.push(c);
                    continue;
                }
                let mut closed = false;
                while let Some(q) = it.next() {
                    match q {
                        '\\' => {
                            it.next();
                        }
                        '`' => {
                            closed = true;
                            break;
                        }
                        _ => {}
                    }
                }
                if !closed {
                    return Err(Error::InvalidInput(format!(
                        "order_by has an unclosed backtick (got '{ob}')"
                    )));
                }
                bare.push('x');
            }
            if let Some(bad) = bare
                .chars()
                .find(|c| !c.is_ascii_alphanumeric() && !"_,() ".contains(*c))
            {
                return Err(Error::InvalidInput(format!(
                    "order_by contains unexpected character '{bad}' — pass a \
                     column list like \"client_id, id\""
                )));
            }
            // Balanced parens, or "id)" escapes the (order_by) wrapper and smuggles
            // arbitrary clauses into the CREATE.
            let mut depth: i64 = 0;
            for c in bare.chars() {
                if c == '(' {
                    depth += 1;
                }
                if c == ')' {
                    depth -= 1;
                }
                if depth < 0 {
                    break;
                }
            }
            if depth != 0 {
                return Err(Error::InvalidInput(format!(
                    "order_by has unbalanced parentheses (got '{ob}')"
                )));
            }
        }
        if let Some(cl) = &self.on_cluster {
            if cl.is_empty()
                || cl
                    .chars()
                    .any(|c| !c.is_ascii_alphanumeric() && c != '_' && c != '-')
            {
                return Err(Error::InvalidInput(format!(
                    "on_cluster '{cl}' is not a plain cluster name"
                )));
            }
            if !self
                .engine
                .as_deref()
                .is_some_and(|e| e.trim_start().starts_with("Replicated"))
            {
                return Err(Error::InvalidInput(
                    "on_cluster requires a Replicated* engine — with a local engine \
                     the other replicas would get the table but never the data"
                        .into(),
                ));
            }
        }
        if self.is_replicated() && !self.has_explicit_zk_path() && self.on_cluster.is_none() {
            return Err(Error::InvalidInput(
                "a Replicated* engine without explicit ZooKeeper path arguments \
                 needs on_cluster=... (ClickHouse derives the unique {uuid} path \
                 only for ON CLUSTER DDL on Atomic databases) — pass on_cluster, \
                 or spell the path: ReplicatedReplacingMergeTree('/clickhouse/\
                 tables/{shard}/db/table', '{replica}', version)"
                    .into(),
            ));
        }
        Ok(())
    }

    /// Identifier-shaped tokens of `txt` (quoted spans — zookeeper paths, macros —
    /// and pure numbers dropped).
    fn ident_tokens(txt: &str) -> std::collections::HashSet<String> {
        let mut out = std::collections::HashSet::new();
        let mut in_quote = false;
        let mut cur = String::new();
        let push = |cur: &mut String, out: &mut std::collections::HashSet<String>| {
            if !cur.is_empty() && !cur.chars().all(|c| c.is_ascii_digit()) {
                out.insert(std::mem::take(cur));
            }
            cur.clear();
        };
        let mut it = txt.chars();
        while let Some(c) = it.next() {
            if c == '\'' {
                in_quote = !in_quote;
                cur.clear();
                continue;
            }
            if in_quote {
                continue;
            }
            if c == '`' {
                // A backtick-quoted name (`ch_ident`'s spelling) is one
                // identifier, whatever it holds.
                push(&mut cur, &mut out);
                let mut name = String::new();
                while let Some(q) = it.next() {
                    match q {
                        '\\' => name.extend(it.next()),
                        '`' => break,
                        _ => name.push(q),
                    }
                }
                if !name.is_empty() {
                    out.insert(name);
                }
                continue;
            }
            if c.is_ascii_alphanumeric() || c == '_' {
                cur.push(c);
            } else {
                push(&mut cur, &mut out);
            }
        }
        push(&mut cur, &mut out);
        out
    }

    /// Column names in the engine ARGUMENTS (the Replacing version column, the
    /// Collapsing sign column, …) — these must exist and be non-nullable.
    fn engine_arg_idents(&self) -> std::collections::HashSet<String> {
        self.engine
            .as_deref()
            .and_then(|e| e.split_once('('))
            .map(|(_, args)| Self::ident_tokens(args))
            .unwrap_or_default()
    }

    /// Columns named in the engine args or ORDER BY: the columns these name must
    /// be non-nullable (version/sorting columns), whatever the source claims.
    fn referenced_idents(&self) -> std::collections::HashSet<String> {
        let mut out = self.engine_arg_idents();
        if let Some(ob) = &self.order_by {
            out.extend(Self::ident_tokens(ob));
        }
        out
    }

    fn is_replicated(&self) -> bool {
        self.engine
            .as_deref()
            .is_some_and(|e| e.trim_start().starts_with("Replicated"))
    }

    /// Whether the engine spelling carries explicit ZooKeeper path arguments
    /// (first argument is a quoted string).
    fn has_explicit_zk_path(&self) -> bool {
        self.engine
            .as_deref()
            .and_then(|e| e.split_once('('))
            .is_some_and(|(_, args)| args.trim_start().starts_with('\''))
    }

    fn on_cluster_clause(&self) -> String {
        self.on_cluster
            .as_deref()
            .map(|c| format!(" ON CLUSTER `{c}`"))
            .unwrap_or_default()
    }
}

pub(crate) struct ChSink {
    ch: ChConn,
    final_t: String,
    staging_t: String,
    /// Unquoted final table name, for system.tables/system.columns lookups.
    final_bare: String,
    /// Incremental context for the state row (set in dest_state).
    source_id: Option<String>,
    cursor_col: Option<String>,
    mode_str: &'static str,
    /// (name, type) of the EXISTING destination — staging mirrors it verbatim so
    /// the append ATTACH can never hit INCOMPATIBLE_COLUMNS.
    dest_structure: Vec<(String, String)>,
    /// Sorting/primary keys of the existing destination (ATTACH requires them equal).
    dest_sorting_key: Option<String>,
    dest_primary_key: Option<String>,
    /// `INSERT INTO staging FORMAT …`, fixed at prepare time.
    insert_sql: String,
    /// User-chosen DDL for tables apitap creates.
    ddl: ChDdl,
    /// Column DDL + ORDER BY of the staging table, kept for finalize so the final
    /// table it creates (with the user's engine) is ATTACH-identical to staging.
    plan_ddl: String,
    staging_order_by: String,
    /// This run's identity. It is IN the staging and shadow names, and it is what
    /// `prepare` compares a live peer's artifacts against.
    run: crate::naming::RunId,
    /// This run's announcement on this table, from `prepare` until the staging
    /// it protects exists (or the run ends first). See `crate::guard`.
    announced: std::sync::Mutex<Option<crate::guard::Announced>>,
    /// Publish an empty staging table on `Mode::Replace` when the destination
    /// does not yet exist (`TransferOptions::publish_empty`, set only by
    /// `log_based` bootstrap).
    pub(crate) publish_empty: bool,
}

impl ChSink {
    pub(crate) fn connect(
        url: &str,
        dest_table: &str,
        ddl: ChDdl,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        Self::bind(ChConn::parse(url)?, dest_table, ddl, run)
    }

    /// Bind one destination table onto an existing connection (a multi-table run
    /// parses the URL — and builds the one HTTP client — once, then binds per
    /// table; `ChConn` is `Clone` and the client inside is reference-counted).
    pub(crate) fn bind(
        ch: ChConn,
        dest_table: &str,
        ddl: ChDdl,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        ddl.validate()?;
        // ClickHouse table names aren't schema-qualified the Postgres way — take the
        // bare name (the URL's /database picks the namespace).
        let dest_bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t);
        Ok(Self {
            ch,
            final_t: ch_ident(dest_bare),
            // The run's token is IN the name, and that is what makes it
            // impossible for one run to publish another's work: the EXCHANGE in
            // finalize swaps a table only this run could have minted. Before
            // this, every run of a destination shared ONE staging table — A
            // streamed its rows in, B's prepare dropped that table and created a
            // fresh empty one, and A's finalize exchanged B's empty table onto
            // the destination while returning A's row count.
            staging_t: ch_ident(&crate::naming::artifact_ident_run(
                dest_bare,
                crate::naming::Artifact::Staging,
                crate::naming::ROOMY,
                run,
            )),
            final_bare: dest_bare.to_string(),
            source_id: None,
            cursor_col: None,
            mode_str: "replace",
            dest_structure: Vec::new(),
            dest_sorting_key: None,
            dest_primary_key: None,
            insert_sql: String::new(),
            ddl,
            plan_ddl: String::new(),
            staging_order_by: String::new(),
            run: run.clone(),
            announced: std::sync::Mutex::new(None),
            publish_empty: false,
        })
    }
}

/// What rebuilding an existing table as a plain `MergeTree` (a replace
/// without engine=) would drop. The server's own default rebuild counts as
/// plain: ClickHouse Cloud makes every MergeTree a SharedMergeTree, and a
/// `Replicated` database makes it a ReplicatedMergeTree, so on either a
/// replace without engine= was refused although nothing would be lost (deep
/// review D21). Any other engine (SharedReplacingMergeTree included), a
/// PARTITION BY, a TTL or column codecs is a loss.
fn replace_losses(
    engine: &str,
    full: &str,
    part: &str,
    codecs: &str,
    db_engine: &str,
) -> Vec<String> {
    let plain = match engine {
        "MergeTree" | "SharedMergeTree" => true,
        "ReplicatedMergeTree" => db_engine == "Replicated",
        _ => false,
    };
    let mut lost = Vec::new();
    if !plain {
        lost.push(format!("its engine {engine}"));
    }
    if !part.is_empty() {
        lost.push(format!("PARTITION BY {part}"));
    }
    if full.contains(" TTL ") {
        lost.push("its TTL".to_string());
    }
    if codecs.trim() != "0" {
        lost.push(format!("the codecs on {} column(s)", codecs.trim()));
    }
    lost
}

/// DROP one of apitap's OWN tables (staging, a shadow copy, the generation
/// a swap retired, a run's artifacts) past `max_table_size_to_drop`. The
/// server's 50 GB guard is for a user's accidental DROP; it made a replace
/// of a big table unable to clean up after itself, and with the staging drop
/// before the EXCHANGE, unable to publish at all (deep review D20). The
/// setting is a query-level override on current servers (verified on 24.8:
/// 1 refuses, 0 drops); a server or profile that refuses the SETTING gets the
/// plain DROP, exactly as before.
async fn drop_own_bounded(ch: &ChConn, sql: &str, dl: tokio::time::Instant) -> Result<String> {
    let rem = dl.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Err(Error::Transfer("exit budget exhausted".into()));
    }
    match ch
        .exec_timeout(&format!("{sql} SETTINGS max_table_size_to_drop = 0"), rem)
        .await
    {
        Err(e) if setting_refused(&e.to_string()) => {
            let rem2 = dl.saturating_duration_since(tokio::time::Instant::now());
            if rem2.is_zero() {
                return Err(Error::Transfer("exit budget exhausted".into()));
            }
            ch.exec_timeout(sql, rem2).await
        }
        r => r,
    }
}

pub(crate) async fn drop_own_maybe_exit(
    ch: &ChConn,
    sql: &str,
    cap: std::time::Duration,
    reserve: std::time::Duration,
) -> Result<String> {
    if crate::shutdown::process_exit_requested() {
        let rem = crate::shutdown::exit_remaining_reserved(cap, reserve)
            .max(cap.min(crate::shutdown::EXIT_FALLBACK_CLEANUP));
        return drop_own_bounded(ch, sql, tokio::time::Instant::now() + rem).await;
    }
    let fut = drop_own(ch, sql);
    tokio::pin!(fut);
    tokio::select! {
        biased;
        r = &mut fut => r,
        _ = crate::shutdown::wait_process_exit() => {
            let rem = crate::shutdown::exit_remaining_reserved(cap, reserve)
                .max(cap.min(crate::shutdown::EXIT_FALLBACK_CLEANUP));
            if rem.is_zero() {
                return Err(Error::Transfer("exit budget exhausted".into()));
            }
            tokio::time::timeout(rem, &mut fut)
                .await
                .unwrap_or_else(|_| Err(Error::Transfer("exit budget exhausted".into())))
        }
    }
}

async fn drop_own_deadline(ch: &ChConn, sql: &str, dl: &mut Option<tokio::time::Instant>) -> Result<String> {
    if !crate::shutdown::process_exit_requested() {
        return drop_own(ch, sql).await;
    }
    let d = *dl.get_or_insert_with(|| {
        tokio::time::Instant::now()
            + crate::shutdown::exit_cleanup_budget(crate::shutdown::PROCESS_EXIT_BUDGET)
    });
    let rem = d
        .saturating_duration_since(tokio::time::Instant::now())
        .saturating_sub(crate::shutdown::EXIT_MARKER_RESERVE)
        .min(std::time::Duration::from_millis(2000));
    if rem.is_zero() {
        return Err(Error::Transfer("exit budget exhausted".into()));
    }
    drop_own_bounded(ch, sql, tokio::time::Instant::now() + rem).await
}

pub(crate) async fn drop_own(ch: &ChConn, sql: &str) -> Result<String> {
    match ch
        .exec(&format!("{sql} SETTINGS max_table_size_to_drop = 0"))
        .await
    {
        Err(e) if setting_refused(&e.to_string()) => ch.exec(sql).await,
        r => r,
    }
}

/// The server refused a query-level setting itself, not the statement.
fn setting_refused(msg: &str) -> bool {
    [
        "UNKNOWN_SETTING",
        "Unknown setting",
        "SETTING_CONSTRAINT_VIOLATION",
        "READONLY",
    ]
    .iter()
    .any(|k| msg.contains(k))
}

impl crate::sink::Sink for ChSink {
    type Loader = ChLoader;

    fn accepts(&self) -> &[WireFormat] {
        // Best first: binary when the source can transcode every column, else text.
        &[WireFormat::RowBinary, WireFormat::TabSeparated]
    }

    /// Zero-copy body and `reclaim` None; the pg→ch ladder was fitted on it.
    fn pipe_residency(_mode: Mode) -> crate::sink::PipeResidency {
        crate::sink::PipeResidency::STREAMING
    }

    fn adjust_plan(&self, plan: &mut TablePlan) {
        // ORDER BY and Replacing-version columns must be non-nullable in ClickHouse;
        // the encoders read the same flag, so DDL and wire stay in agreement (an
        // actual NULL then fails loudly instead of corrupting the stream). This
        // covers the cursor plus anything the user named in engine/order_by —
        // view-sourced plans claim everything nullable.
        let named = self.ddl.referenced_idents();
        for c in &mut plan.cols {
            if plan.cursor.as_deref() == Some(&c.name) || named.contains(&c.name) {
                c.nullable = false;
            }
        }
    }

    async fn prepare(
        &mut self,
        plan: &TablePlan,
        lane: &Lane,
        _durable: bool,
        mode: Mode,
    ) -> Result<()> {
        if mode == Mode::Replace && self.ddl.engine.is_none() {
            self.refuse_lossy_replace().await?;
        }
        let mut ddl_list = if self.dest_structure.is_empty() {
            plan.cols
                .iter()
                .zip(lane.cols.iter())
                .map(|(c, lc)| {
                    let ty = ch_type_of(&lc.delivered);
                    let ty = if c.nullable {
                        format!("Nullable({ty})")
                    } else {
                        ty
                    };
                    format!("{} {}", ch_ident(&c.name), ty)
                })
                .collect::<Vec<_>>()
                .join(", ")
        } else {
            // Appending into an existing table: staging mirrors the destination
            // verbatim so ATTACH PARTITION sees an identical structure. The bytes
            // we send must still parse as those types — check base types up front
            // instead of corrupting data or hitting INCOMPATIBLE_COLUMNS later.
            for (lc, (name, dest_ty)) in lane.cols.iter().zip(self.dest_structure.iter()) {
                let want = ch_type_of(&lc.delivered);
                if ch_base_type(dest_ty) != ch_base_type(&want) {
                    return Err(Error::InvalidInput(format!(
                        "destination column {name} is {dest_ty} but this source delivers \
                         {want} — align the destination type or run once with mode='replace'"
                    )));
                }
                // The text lane parses offset-less timestamps in the COLUMN's
                // timezone (the session pin only covers tz-less columns) — every
                // stored instant would silently shift.
                if lane.format == WireFormat::TabSeparated
                    && lc.delivered == (Delivered::DateTime { utc: false })
                    && ch_explicit_tz(dest_ty).is_some_and(|tz| tz != "UTC")
                {
                    return Err(Error::InvalidInput(format!(
                        "destination column {name} is {dest_ty}: this transfer uses \
                         the text lane, which would parse naive timestamps in that \
                         timezone and shift every value — declare the column \
                         DateTime64(6) or DateTime64(6, 'UTC')"
                    )));
                }
            }
            self.dest_structure
                .iter()
                .map(|(n, t)| format!("{} {}", ch_ident(n), t))
                .collect::<Vec<_>>()
                .join(", ")
        };
        // A Replacing-family engine that names the tombstone bookkeeping pair
        // (design §14) gets the columns created with the table: the engine
        // string references them at CREATE time and the drain's insert-only
        // path needs them. The bulk load delivers source columns only — the
        // DEFAULTs fill the rest.
        let engine_idents = self.ddl.engine_arg_idents();
        for (name, ty) in [("_apitap_ver", "UInt64"), ("_apitap_deleted", "UInt8")] {
            if engine_idents.iter().any(|i| i == name) {
                ddl_list.push_str(&format!(", {} {} DEFAULT 0", ch_ident(name), ty));
            }
        }
        // ATTACH PARTITION FROM requires equal sorting/primary keys, so a mirrored
        // staging table must copy the destination's keys, not guess from the cursor;
        // for tables apitap creates, the user's order_by wins over the cursor.
        let order_by = match self.dest_sorting_key.as_deref() {
            Some("") => "tuple()".to_string(),
            Some(keys) => format!("({keys})"),
            None => match self.ddl.order_by.as_deref() {
                Some(ob) => format!("({ob})"),
                // A ClickHouse source's own sorting key (N26): its cursor is
                // only the leading key column, a split hint — ordered by that
                // alone, ORDER BY (tenant_id, id) became (tenant_id).
                None if plan.engine == "clickhouse" && !plan.pk_cols.is_empty() => format!(
                    "({})",
                    plan.pk_cols
                        .iter()
                        .map(|c| ch_ident(c))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                None => {
                    let ob = plan
                        .cursor
                        .as_deref()
                        .map_or("tuple()".to_string(), ch_ident);
                    // An engine that merges rows sharing a sorting key, over
                    // an EMPTY key, merges every row into one, silently (N26).
                    if ob == "tuple()" {
                        if let Some(e) = self.ddl.engine.as_deref().filter(|e| collapses_by_key(e))
                        {
                            return Err(Error::InvalidInput(format!(
                                "engine='{e}' merges rows that share the sorting key, and \
                                 {} has none to default to (no order_by=, no single \
                                 integer key): every row would merge into one. Pass \
                                 order_by= with the table's key",
                                self.final_t
                            )));
                        }
                    }
                    ob
                }
            },
        };
        let primary_key = self
            .dest_primary_key
            .as_deref()
            .filter(|pk| Some(*pk) != self.dest_sorting_key.as_deref())
            .map(|pk| format!(" PRIMARY KEY ({pk})"))
            .unwrap_or_default();
        if self.dest_structure.is_empty() {
            // apitap is about to CREATE the table — catch config typos now, not
            // after the whole source has streamed.
            if let Some(cl) = self.ddl.on_cluster.as_deref() {
                let shards: u64 = self
                    .ch
                    .exec(&format!(
                        "SELECT uniqExact(shard_num) FROM system.clusters \
                         WHERE cluster = '{}'",
                        ch_str(cl)
                    ))
                    .await
                    .and_then(|b| parse_num(&b, "cluster shard count"))?;
                if shards == 0 {
                    return Err(Error::InvalidInput(format!(
                        "cluster '{cl}' is not defined on this server — check \
                         on_cluster against system.clusters"
                    )));
                }
                if shards > 1 {
                    return Err(Error::InvalidInput(format!(
                        "cluster '{cl}' has {shards} shards — apitap loads one \
                         replication group (its state lives on the connected host); \
                         use a single-shard cluster or manage sharding yourself"
                    )));
                }
            }
            if mode == Mode::Replace && self.ddl.is_replicated() && self.ddl.has_explicit_zk_path()
            {
                let exists: u64 = self
                    .ch
                    .exec(&format!(
                        "SELECT count() FROM system.tables WHERE \
                         database = currentDatabase() AND name = '{}'",
                        ch_str(&self.final_bare)
                    ))
                    .await
                    .and_then(|b| parse_num(&b, "destination lookup"))?;
                if exists > 0 {
                    return Err(Error::InvalidInput(format!(
                        "mode='replace' into the existing Replicated table {} \
                         would need a second ZooKeeper path for the shadow copy — \
                         use mode='append', drop the table first, or use \
                         on_cluster with a path-less engine spelling",
                        self.final_t
                    )));
                }
            }
            let cols: std::collections::HashSet<&str> =
                plan.cols.iter().map(|c| c.name.as_str()).collect();
            for ident in self.ddl.engine_arg_idents() {
                if ident == "_apitap_ver" || ident == "_apitap_deleted" {
                    continue;
                }
                if !cols.contains(ident.as_str()) {
                    return Err(Error::InvalidInput(format!(
                        "engine references column '{ident}', which the source \
                         doesn't deliver — available: {:?}",
                        plan.cols.iter().map(|c| &c.name).collect::<Vec<_>>()
                    )));
                }
            }
        }
        self.plan_ddl = ddl_list.clone();
        self.staging_order_by = order_by.clone();
        // No blind DROP any more. That statement WAS the defect: it destroyed
        // whatever staging table it found, including a concurrent run's, and this
        // run's finalize then exchanged the empty replacement onto the
        // destination while reporting its own row count.
        //
        // Instead: look at what is there, reap what is dead, refuse what is alive
        // and cannot coexist. The CREATEs below then need nothing cleared out of
        // the way — the name carries this run's token, so a collision would be a
        // token collision, which is loud rather than destructive.
        // ANNOUNCE, then check — never the other way round. A run proceeds
        // only on a scan taken AFTER its own announcement, so a concurrent
        // pair cannot both miss each other. `pipeline::run` releases the
        // announcement again if anything here fails; see `announce`.
        let a = crate::guard::announce(&self.guard(), &self.final_bare, &self.run).await?;
        *self.announced.lock().expect("announcement") = Some(a);
        crate::guard::check_peers(
            &self.guard(),
            &self.final_bare,
            &self.run,
            crate::guard::Mine::DeleteLeftovers,
        )
        .await?;
        if self.ddl.on_cluster.is_some() {
            // Behind a load balancer every HTTP request may reach a DIFFERENT
            // node (seen live: a DROP landed on node A, the CREATE on node B →
            // "already exists"; then CREATE on A, INSERT on B → "does not
            // exist"). So in cluster mode nothing about staging may be
            // node-local: the DDL goes ON CLUSTER and the staging table is
            // created with the USER's Replicated engine from the start —
            // any node then accepts any INSERT and replicates it. Finalize
            // becomes a pure ON CLUSTER exchange, no cross-node part moves.
            if self.ddl.has_explicit_zk_path() {
                return Err(Error::InvalidInput(
                    "on_cluster with an explicit ZooKeeper path cannot stage: \
                     staging and final would collide on the same path — use the \
                     path-less engine spelling (ClickHouse derives a unique \
                     {uuid} path per table for ON CLUSTER DDL)"
                        .into(),
                ));
            }
            let oc = self.ddl.on_cluster_clause();
            let eng = self.ddl.engine.as_deref().unwrap_or("ReplicatedMergeTree");
            self.ch
                .exec(&format!(
                    "CREATE TABLE {} {oc} ({ddl_list}) ENGINE = {eng}{primary_key} \
                     ORDER BY {order_by}",
                    self.staging_t
                ))
                .await?;
        } else if !self.dest_structure.is_empty() {
            // Staging mirrors an existing destination for ATTACH PARTITION,
            // which also refuses different skip indexes and projections:
            // built from columns and keys alone, every append into a table
            // with a bloom_filter index or a projection loaded the whole
            // delta and then failed the attach (deep review 2, N21). `AS`
            // copies the columns, indexes and projections; the engine stays
            // a local MergeTree with the destination's keys.
            self.ch
                .exec(&format!(
                    "CREATE TABLE {} AS {} ENGINE = MergeTree{primary_key} ORDER BY {order_by}",
                    self.staging_t, self.final_t
                ))
                .await?;
        } else {
            self.ch
                .exec(&format!(
                    "CREATE TABLE {} ({ddl_list}) ENGINE = MergeTree{primary_key} \
                     ORDER BY {order_by}",
                    self.staging_t
                ))
                .await?;
        }
        let fmt = match lane.format {
            WireFormat::TabSeparated => "TabSeparated",
            WireFormat::MyTsv => unreachable!("accepts() never offers MyTsv to ClickHouse"),
            WireFormat::RowBinary => "RowBinary",
            // accepts() never offers it — negotiation can't get here.
            WireFormat::PgCopyBinary => unreachable!("guarded by accepts()"),
        };
        // The explicit delivered-column list: a Replacing-family table carries
        // the tombstone bookkeeping columns (design §14) that the bulk load
        // does not send — without the list ClickHouse expects them in the
        // stream and fails reading row 1. DEFAULTs fill the rest.
        let delivered = plan
            .cols
            .iter()
            .map(|c| ch_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ");
        self.insert_sql = format!("INSERT INTO {} ({delivered}) FORMAT {fmt}", self.staging_t);
        // The announcement has done its job: staging EXISTS now, and staging is
        // what the scan reads. Dropping the lock here keeps a killed run's
        // leftovers at ONE object rather than two, so the operator's cleanup
        // story is unchanged from 0.55.x — and the run stays continuously
        // visible to a peer, because staging was created before this line.
        self.release().await;
        Ok(())
    }

    async fn loader(&self) -> Result<ChLoader> {
        ChLoader::open(self.ch.clone(), self.insert_sql.clone()).await
    }

    async fn rows_staged(&self, _loaded: u64) -> Result<u64> {
        // The reported row count is a claim about the data; on a cluster it is
        // only true once every replica is current (a run without this barrier
        // reported 913,341 of 1,000,000).
        self.sync_cluster_replicas().await?;
        self.ch
            .exec(&format!(
                "SELECT count() FROM {}{}",
                self.staging_t,
                self.consistent_read()
            ))
            .await
            .and_then(|b| parse_num(&b, "staged row count"))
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
                "merge is not supported for ClickHouse destinations yet — use append, \
                 or replace with a ReplacingMergeTree downstream"
                    .into(),
            ));
        }
        self.source_id = Some(source_id.to_string());
        self.cursor_col = Some(cursor.to_string());
        self.mode_str = state_mode_label(mode);
        // Numeric vs temporal comparison for greatest(state, data) below.
        let numeric_cursor = plan
            .cols
            .iter()
            .find(|c| c.name == cursor)
            .map(|c| crate::plan::is_numeric_udt(&c.udt))
            .unwrap_or(false);
        self.ensure_state_table().await?;
        let lit = self.final_bare.replace('\\', "\\\\").replace('\'', "\\'");
        let exists = self
            .ch
            .exec(&format!(
                "SELECT count() FROM system.tables \
                 WHERE database = currentDatabase() AND name = '{lit}'"
            ))
            .await?
            .trim()
            .parse::<u64>()
            .map_err(|e| Error::Transfer(format!("dest lookup parse: {e}")))?
            > 0;
        if !exists {
            return Ok(DestState {
                exists: false,
                watermark: None,
            });
        }
        let dest_cols: Vec<(String, String)> = self
            .ch
            .exec(&format!(
                // TabSeparatedRaw: type strings contain quotes ('UTC') that
                // plain TSV output would backslash-escape.
                "SELECT name, type FROM system.columns \
                 WHERE database = currentDatabase() AND table = '{lit}' \
                 ORDER BY position FORMAT TabSeparatedRaw"
            ))
            .await?
            .lines()
            .filter_map(|l| {
                l.split_once('\t')
                    .map(|(n, t)| (n.to_string(), t.to_string()))
            })
            .collect();
        let dest_names: Vec<&str> = dest_cols.iter().map(|(n, _)| n.as_str()).collect();
        let src_cols: Vec<String> = plan.cols.iter().map(|c| c.name.clone()).collect();
        if dest_names != src_cols.iter().map(|s| s.as_str()).collect::<Vec<_>>() {
            return Err(Error::InvalidInput(format!(
                "destination columns {dest_names:?} don't match the source {src_cols:?} — \
                 run once with mode='replace' to realign the schema"
            )));
        }
        // The EXISTING destination is the structural authority: mirror its
        // nullability into the plan (so the encoders agree — a view-sourced plan
        // reports every column nullable, the pre-created destination knows better)
        // and remember its full structure; prepare() builds staging from it verbatim
        // so ATTACH PARTITION always sees an identical structure.
        for (pc, (_, dest_ty)) in plan.cols.iter_mut().zip(dest_cols.iter()) {
            pc.nullable = ch_wrapped_nullable(dest_ty);
        }
        // The watermark round-trips through toString(max(cursor)), which renders in
        // the COLUMN's timezone — session_timezone only pins tz-less columns. A
        // non-UTC cursor would poison every delta with local-time text.
        if let Some((name, ty)) = dest_cols.iter().find(|(n, _)| n == cursor) {
            if let Some(tz) = ch_explicit_tz(ty) {
                if tz != "UTC" {
                    return Err(Error::InvalidInput(format!(
                        "destination cursor column {name} is {ty} — a non-UTC column \
                         timezone renders the watermark as local time and silently \
                         skips or duplicates rows; declare it DateTime64(6) or \
                         DateTime64(6, 'UTC')"
                    )));
                }
            }
        }
        self.dest_structure = dest_cols;
        // ATTACH PARTITION FROM also requires matching keys, so mirror them too —
        // and fail fast on a partitioned destination (we attach one unpartitioned
        // part) instead of streaming everything and dying at the ATTACH.
        let keys = self
            .ch
            .exec(&format!(
                "SELECT partition_key, sorting_key, primary_key, engine, engine_full \
                 FROM system.tables \
                 WHERE database = currentDatabase() AND name = '{lit}' \
                 FORMAT TabSeparatedRaw"
            ))
            .await?;
        let mut keys = keys.trim_end_matches('\n').split('\t');
        let (part_key, sort_key, prim_key, dest_engine, dest_engine_full) = (
            keys.next().unwrap_or("").to_string(),
            keys.next().unwrap_or("").to_string(),
            keys.next().unwrap_or("").to_string(),
            keys.next().unwrap_or("").to_string(),
            keys.next().unwrap_or("").to_string(),
        );
        let normalize_keys = |k: &str| -> Vec<String> {
            k.split(',')
                .map(|t| t.replace(['`', ' '], ""))
                .filter(|t| !t.is_empty())
                .collect()
        };
        if let Some(engine) = &self.ddl.engine {
            let family = engine.split('(').next().unwrap_or("").trim();
            if family != dest_engine {
                return Err(Error::InvalidInput(format!(
                    "destination {} already exists with engine {dest_engine}, but \
                     engine='{family}' was requested — drop the table, or omit \
                     engine to append into it as-is",
                    self.final_t
                )));
            }
            // Family agreement isn't enough: a changed version/sign column would
            // silently change dedup semantics. engine_full's args (first balanced
            // paren group) hold the existing table's columns; quoted zk paths and
            // macros drop out of the token scan on both sides.
            let dest_args = dest_engine_full
                .split_once('(')
                .map(|(_, rest)| {
                    let mut depth = 1u32;
                    let mut in_quote = false;
                    let mut end = rest.len();
                    for (i, c) in rest.char_indices() {
                        match c {
                            '\'' => in_quote = !in_quote,
                            '(' if !in_quote => depth += 1,
                            ')' if !in_quote => {
                                depth -= 1;
                                if depth == 0 {
                                    end = i;
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    ChDdl::ident_tokens(&rest[..end])
                })
                .unwrap_or_default();
            let want_args = self.ddl.engine_arg_idents();
            if !want_args.is_empty() && want_args != dest_args {
                return Err(Error::InvalidInput(format!(
                    "destination {} exists with engine {dest_engine_full}, whose \
                     column arguments {dest_args:?} differ from the requested \
                     {want_args:?} — drop the table, or omit engine to append \
                     into it as-is",
                    self.final_t
                )));
            }
        }
        if let Some(ob) = self.ddl.order_by.as_deref() {
            if normalize_keys(ob) != normalize_keys(&sort_key) {
                return Err(Error::InvalidInput(format!(
                    "destination {} exists with ORDER BY ({sort_key}), but \
                     order_by='{ob}' was requested — the sorting key of an \
                     existing table can't be changed; drop the table, or omit \
                     order_by to append into it as-is",
                    self.final_t
                )));
            }
        }
        // Engines whose merges rewrite or drop rows (Summing/Aggregating/
        // Collapsing/…) can move max(cursor) between runs; unless the cursor is
        // part of the sorting key its watermark is meaningless — silent skips.
        let merge_rewrites = [
            "Summing",
            "Aggregating",
            "Collapsing",
            "VersionedCollapsing",
            "Graphite",
        ]
        .iter()
        .any(|f| dest_engine.trim_start_matches("Replicated").starts_with(f));
        if merge_rewrites && !normalize_keys(&sort_key).contains(&cursor.replace('`', "")) {
            return Err(Error::InvalidInput(format!(
                "append into {} (engine {dest_engine}): the cursor column {cursor} \
                 is not part of ORDER BY ({sort_key}), so background merges can \
                 rewrite it and poison the incremental watermark — add it to the \
                 sorting key or use mode='replace'",
                self.final_t
            )));
        }
        if !part_key.is_empty() {
            return Err(Error::InvalidInput(format!(
                "destination {} has PARTITION BY ({part_key}) — append attaches a \
                 single unpartitioned part; drop the partition key or run with \
                 mode='replace'",
                self.final_t
            )));
        }
        self.dest_sorting_key = Some(sort_key);
        self.dest_primary_key = if prim_key.is_empty() {
            None
        } else {
            Some(prim_key)
        };
        // The state row BEFORE the emptiness check, and its whole vocabulary:
        // `naming::cursor_watermark` refuses a drain's row (an LSN is not a
        // cursor value) and another cursor's, whether or not the table has
        // rows. Until 0.57.0 this read took `watermark` alone, after the
        // emptiness return — an append onto a drained table resumed from the
        // LSN as if it were an id, and an emptied one overwrote the drain's
        // state. The CDC lane sends the same statement (`state_read_sql`).
        let state_wm = crate::naming::cursor_watermark(
            &self.final_bare,
            cursor,
            strip_legacy_null_ch_state_row(state_row_of(
                &self
                    .ch
                    .exec(&state_read_sql(&self.final_bare, source_id))
                    .await?,
            )?),
        )?;
        let n: u64 = self
            .ch
            .exec(&format!("SELECT count() FROM {}", self.final_t))
            .await?
            .trim()
            .parse()
            .map_err(|e| Error::Transfer(format!("dest count parse: {e}")))?;
        // An EMPTY table cannot carry a watermark, whatever the state row says —
        // TRUNCATE-to-resync must work.
        if n == 0 {
            return Ok(DestState {
                exists: true,
                watermark: None,
            });
        }
        let data_wm = parse_max_cursor_raw(
            &self
                .ch
                .exec(&max_cursor_sql(cursor, &self.final_t, ""))
                .await?,
        )?;
        // ClickHouse can't update the state row atomically with the ATTACH, so a
        // crash can leave the state one run behind. The effective watermark is the
        // GREATEST of state and data: a stale-low state row then merely re-reads a
        // delta the data already shows (loud, bounded), never skips ahead.
        let siblings = if state_wm.is_none() {
            let n: u64 = self
                .ch
                .exec(&format!(
                    "SELECT count() FROM `_apitap_state` FINAL \
                     WHERE dest_table = '{}' AND source_id != '{}'",
                    ch_str(&self.final_bare),
                    ch_str(source_id)
                ))
                .await?
                .trim()
                .parse()
                .map_err(|e| Error::Transfer(format!("state count parse: {e}")))?;
            n > 0
        } else {
            false
        };
        // B357: Non-empty table, no own_state, no siblings, and NULL cursor in every row:
        // refuse Append uniformly (matching Postgres, MySQL, Iceberg, BigQuery).
        if mode == Mode::Append && state_wm.is_none() && !siblings && data_wm.is_none() {
            return Err(crate::sink::postgres::null_cursor_refusal(
                &self.final_bare,
                cursor,
            ));
        }
        let watermark = crate::plan::resolve_watermark(
            state_wm,
            data_wm,
            siblings,
            crate::plan::WmArbitration::Greatest {
                numeric: numeric_cursor,
            },
            &self.final_bare,
            source_id,
        )?;
        Ok(DestState {
            exists: true,
            watermark,
        })
    }

    /// Drop both artifacts this run can have created — staging AND the shadow.
    /// See [`crate::sink::Sink::discard`].
    ///
    /// The shadow (`Artifact::New`) only exists for the three DDL statements at
    /// the end of an engine-carrying replace, so an error usually finds none.
    /// It is dropped anyway: after the EXCHANGE it holds the OLD destination's
    /// data, so a run that dies there leaves a full copy of the table on disk,
    /// and since 0.55.0 nothing else ever collects it.
    ///
    /// Both names carry this run's token, so neither can belong to a peer.
    async fn release_lock(&self) {
        self.release().await;
    }

    async fn discard(&self) -> Result<()> {
        use crate::guard::GuardStore;
        let mut first_err = None;
        let has_announcement = self.announced.lock().expect("announcement").is_some();
        let reserve = if has_announcement {
            crate::shutdown::EXIT_MARKER_RESERVE
        } else {
            std::time::Duration::ZERO
        };
        let exit_dl = crate::shutdown::process_exit_requested().then(|| {
            let cap = std::time::Duration::from_millis(2500);
            let rem = crate::shutdown::exit_remaining_reserved(cap, reserve)
                .max(cap.min(crate::shutdown::EXIT_FALLBACK_CLEANUP));
            tokio::time::Instant::now() + rem
        });
        for a in [
            crate::naming::Artifact::Staging,
            crate::naming::Artifact::New,
        ] {
            if a == crate::naming::Artifact::New
                && self.ddl.engine.is_none()
                && crate::shutdown::process_exit_requested()
            {
                continue;
            }
            let name = crate::naming::artifact_ident_run(
                &self.final_bare,
                a,
                crate::naming::ROOMY,
                &self.run,
            );
            let g = self.guard();
            let res = if let Some(dl) = exit_dl {
                let rem = dl.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    first_err.get_or_insert_with(|| {
                        Error::Transfer("discard staging: timed out during shutdown".into())
                    });
                    break;
                }
                drop_own_bounded(&self.ch, &g.drop_sql(&name), dl)
                    .await
                    .map(|_| ())
            } else {
                g.drop_object(&name).await
            };
            if let Err(e) = res {
                first_err.get_or_insert(e);
            }
        }
        self.release().await;
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    async fn finalize(&self, rows: u64, mode: Mode) -> Result<()> {
        let mut cleanup_dl = None;
        let r = self.finalize_inner_dl(rows, mode, &mut cleanup_dl).await;
        // Either outcome ends the run, so the announcement goes either way.
        self.release_with_deadline(cleanup_dl).await;
        r
    }
}

impl ChSink {
    #[cfg(test)]
    async fn finalize_inner(&self, rows: u64, mode: Mode) -> Result<()> {
        let mut cleanup_dl = None;
        self.finalize_inner_dl(rows, mode, &mut cleanup_dl).await
    }

    async fn finalize_inner_dl(&self, rows: u64, mode: Mode, cleanup_dl: &mut Option<tokio::time::Instant>) -> Result<()> {
        // 0-row guard, every mode — except `log_based` bootstrap (`publish_empty`)
        // on `Mode::Replace` when the destination table is PROVEN absent. An
        // existing destination or an uncertain lookup keeps the 0-row guard so a
        // sudden empty source never wipes existing ClickHouse data.
        let publish_empty_missing = if rows == 0 {
            if self.publish_empty && mode == Mode::Replace {
                let exists = self
                    .ch
                    .exec(&format!(
                        "SELECT count() FROM system.tables WHERE \
                         database = currentDatabase() AND name = '{}'",
                        ch_str(&self.final_bare)
                    ))
                    .await
                    .and_then(|b| parse_num::<u64>(&b, "destination lookup"));
                matches!(exists, Ok(0))
            } else {
                false
            }
        } else {
            false
        };
        if rows == 0 && !publish_empty_missing {
            let oc = self.ddl.on_cluster_clause();
            let _ = drop_own_deadline(
                &self.ch,
                &format!("DROP TABLE IF EXISTS {}{oc}", self.staging_t),
                cleanup_dl,
            )
            .await;
            return Ok(());
        }
        // CLUSTER BARRIER, and it is load-bearing. The INSERTs were spread
        // across replicas by the balancer, so at this moment each node has
        // only the parts it accepted plus whatever it has fetched so far.
        // EXCHANGE renames on every node and the follow-up DROP then deletes
        // the staging name — cancelling any fetch still in flight. A run that
        // skipped this wait left one replica holding 978,452 of 1,000,000
        // rows, silently. Waiting for every replica to be current first is
        // what makes the swap safe; ON CLUSTER makes it every replica, not
        // just whichever one this request reached.
        crate::shutdown::race_exit(self.sync_cluster_replicas())
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())??;
        // Watermark of what THIS run staged (session is UTC-pinned). On a
        // cluster this read MUST be sequentially consistent — a max() from a
        // lagging replica writes a watermark behind the data, and the next
        // incremental run then skips everything in between without a word.
        let staged_wm = if rows == 0 {
            None
        } else {
            match &self.cursor_col {
                Some(c) => parse_max_cursor_raw(
                    &crate::shutdown::race_exit(self.ch.exec(&max_cursor_sql(
                        c,
                        &self.staging_t,
                        self.consistent_read(),
                    )))
                    .await
                    .map_err(|()| crate::pipeline::bootstrap_exit_error())??,
                )?,
                None => None,
            }
        };
        match mode {
            Mode::Replace => {
                // (R2-2) A flipped bootstrap (Incremental token, Replace
                // landing) refuses when the destination appeared while it
                // loaded: every branch below EXCHANGEs or drops a table this
                // run never created — a concurrent append from another source
                // is legal fan-in, replacing it is not. A true Replace carries
                // a Swap token. A probe that fails counts as EXISTS (refuse
                // rather than destroy on an unproven absence).
                let flipped = crate::naming::flipped_bootstrap(self.run.kind(), mode);
                // A staging drop owed AFTER the publish: it runs once the state
                // row is written, never between the two (M-62).
                let mut drop_after = false;
                if flipped {
                    let probed = self
                        .ch
                        .exec(&format!(
                            "SELECT count() FROM system.tables WHERE \
                             database = currentDatabase() AND name = '{}'",
                            ch_str(&self.final_bare)
                        ))
                        .await;
                    let exists = match probed {
                        Ok(b) => b.trim().parse::<u64>().unwrap_or(u64::MAX),
                        Err(_) => u64::MAX,
                    };
                    if exists > 0 {
                        return Err(Error::InvalidInput(format!(
                            "another run published {} while this first run was \
                             loading it — the table now exists and this run would \
                             have replaced it. Re-run: the new state row makes \
                             this an incremental load.",
                            self.final_bare
                        )));
                    }
                }
                if self.ddl.on_cluster.is_some() {
                    // Cluster mode: staging was already created ON CLUSTER with
                    // the user's Replicated engine (see prepare), so the data is
                    // on every replica and no parts ever need to move between
                    // nodes. The swap is three coordinated DDL statements, each
                    // valid from ANY node the load balancer picks: an empty
                    // final shell if none exists, one EXCHANGE, and a
                    // best-effort drop of the old data riding in the staging
                    // name afterwards (that name is this run's alone, so the
                    // next run of this table classifies it as Found::Mine only
                    // if it IS the same run; a crashed run's leftover is refused
                    // and named, not silently collected).
                    let oc = self.ddl.on_cluster_clause();
                    let eng = self.ddl.engine.as_deref().unwrap_or("ReplicatedMergeTree");
                    let create_cols = &self.plan_ddl;
                    let order_by = &self.staging_order_by;
                    if flipped || publish_empty_missing {
                        // The probe above is check-then-act: a peer publishing
                        // between it and an EXCHANGE would be swapped into
                        // staging and dropped (MASTER review M-11). A RENAME
                        // fails atomically where the target exists, on every
                        // host (`throw` surfaces any host's failure).
                        if let Err(e) = self
                            .ch
                            .exec_with(
                                &format!("RENAME TABLE {} TO {}{oc}", self.staging_t, self.final_t),
                                &[("distributed_ddl_output_mode", "throw")],
                            )
                            .await
                        {
                            if publish_empty_missing && !flipped {
                                let _ = drop_own(
                                    &self.ch,
                                    &format!("DROP TABLE IF EXISTS {}{oc}", self.staging_t),
                                )
                                .await;
                                return Err(e);
                            }
                            return Err(flipped_lost(&self.final_bare, e));
                        }
                        if flipped {
                            return self.publish_state_flipped(staged_wm.as_deref(), rows).await;
                        }
                    } else {
                        self.ch
                            .exec(&format!(
                                "CREATE TABLE IF NOT EXISTS {}{oc} ({create_cols}) \
                                 ENGINE = {eng} ORDER BY {order_by}",
                                self.final_t
                            ))
                            .await?;
                        self.ch
                            .exec(&format!(
                                "EXCHANGE TABLES {} AND {}{oc}",
                                self.staging_t, self.final_t
                            ))
                            .await?;
                        let sql = format!("DROP TABLE IF EXISTS {}{oc}", self.staging_t);
                        let _ = drop_own_deadline(&self.ch, &sql, cleanup_dl).await;
                    }
                } else if self.ddl.engine.is_some() {
                    // The final table needs the USER's engine, so a name swap with
                    // the MergeTree staging won't do: create the final with that
                    // engine and move the parts in with a metadata-only ATTACH (a
                    // Replicated engine fans them out to the other replicas).
                    let engine = self.ddl.engine.as_deref().unwrap_or("MergeTree");
                    let oc = self.ddl.on_cluster_clause();
                    let create_cols = &self.plan_ddl;
                    let order_by = &self.staging_order_by;
                    let exists = if publish_empty_missing {
                        false
                    } else {
                        self.ch
                            .exec(&format!(
                                "SELECT count() FROM system.tables WHERE \
                                 database = currentDatabase() AND name = '{}'",
                                ch_str(&self.final_bare)
                            ))
                            .await
                            .and_then(|b| parse_num::<u64>(&b, "destination lookup"))?
                            > 0
                    };
                    if !exists || flipped {
                        // Bootstrap: the destination gets the (possibly explicit)
                        // ZooKeeper path directly — no shadow table needed.
                        // IF NOT EXISTS: a partially-applied earlier ON CLUSTER
                        // create may have left the table on some hosts. Not on a
                        // flipped or empty-target bootstrap: there the CREATE is
                        // the atomic claim — if a peer created the table since the
                        // probe, it must fail rather than ATTACH or overwrite (M-11).
                        let ine = if flipped || publish_empty_missing {
                            ""
                        } else {
                            "IF NOT EXISTS "
                        };
                        if let Err(e) = self
                            .ch
                            .exec(&format!(
                                "CREATE TABLE {ine}{}{oc} ({create_cols}) \
                                 ENGINE = {engine} ORDER BY {order_by}",
                                self.final_t
                            ))
                            .await
                        {
                            if publish_empty_missing && !flipped {
                                let _ = drop_own(
                                    &self.ch,
                                    &format!("DROP TABLE IF EXISTS {}{oc}", self.staging_t),
                                )
                                .await;
                                return Err(e);
                            }
                            return Err(if flipped {
                                flipped_lost(&self.final_bare, e)
                            } else {
                                e
                            });
                        }
                        if rows > 0 {
                            self.ch
                                .exec(&format!(
                                    "ALTER TABLE {} ATTACH PARTITION ID 'all' FROM {}",
                                    self.final_t, self.staging_t
                                ))
                                .await?;
                        }
                        // Published: the staging drop waits for the state row.
                        drop_after = true;
                    } else {
                        // Replacing an EXISTING table goes through a shadow copy,
                        // which needs its own ZooKeeper path — only the ON CLUSTER
                        // {uuid} default can mint one per generation.
                        if self.ddl.is_replicated() && self.ddl.has_explicit_zk_path() {
                            // Backstop for a table created between prepare's check
                            // and now — don't leave the streamed staging behind.
                            let _ =
                                drop_own(&self.ch, &format!("DROP TABLE {}", self.staging_t)).await;
                            return Err(Error::InvalidInput(format!(
                                "mode='replace' into the existing Replicated table \
                                 {} would need a second ZooKeeper path for the \
                                 shadow copy — use mode='append', drop the table \
                                 first, or use on_cluster with a path-less engine \
                                 spelling",
                                self.final_t
                            )));
                        }
                        // Tokenized like staging, and for the same reason: the
                        // EXCHANGE below publishes this table onto the
                        // destination, so it must be one only THIS run could
                        // have minted. That also means nothing has to be
                        // dropped first — a leftover from a crashed run is
                        // collected by the next run's scan (reap_and_check_peers
                        // covers Artifact::New too), rather than by blind-
                        // dropping a name a live run may be holding.
                        let tmp = ch_ident(&crate::naming::artifact_ident_run(
                            &self.final_bare,
                            crate::naming::Artifact::New,
                            crate::naming::ROOMY,
                            &self.run,
                        ));
                        self.ch
                            .exec(&format!(
                                "CREATE TABLE {tmp}{oc} ({create_cols}) \
                                 ENGINE = {engine} ORDER BY {order_by}"
                            ))
                            .await?;
                        self.ch
                            .exec(&format!(
                                "ALTER TABLE {tmp} ATTACH PARTITION ID 'all' FROM {}",
                                self.staging_t
                            ))
                            .await?;
                        // The staging drop waits for the publish (`drop_after`):
                        // here, before the EXCHANGE, a failure (staging still
                        // holds every part: ATTACH FROM hard-links them) left the
                        // destination unpublished and two artifacts behind (D20).
                        drop_after = true;
                        // The exists check above ran on the CONNECTED host only;
                        // an ON CLUSTER EXCHANGE needs both names on EVERY host.
                        // The shell is a no-op where final already exists and gets
                        // swapped out and dropped where it didn't.
                        self.ch
                            .exec(&format!(
                                "CREATE TABLE IF NOT EXISTS {}{oc} ({create_cols}) \
                                 ENGINE = {engine} ORDER BY {order_by}",
                                self.final_t
                            ))
                            .await?;
                        self.ch
                            .exec(&format!("EXCHANGE TABLES {tmp} AND {}{oc}", self.final_t))
                            .await?;
                        // Best-effort: failing HERE would abort before the state
                        // rows below are cleared — a stale-high watermark and
                        // silent skips, which is worse than a leftover. If the
                        // drop does fail, the next run refuses and names the
                        // object rather than collecting it on a guess.
                        let sql = format!("DROP TABLE {tmp}{oc}");
                        let _ = drop_own_deadline(&self.ch, &sql, cleanup_dl).await;
                    }
                } else if flipped || publish_empty_missing {
                    // Atomic claim (M-11): fails with TABLE_ALREADY_EXISTS when
                    // a peer published since the probe, instead of swapping
                    // the peer's table into staging and dropping it.
                    if let Err(e) = self
                        .ch
                        .exec(&format!(
                            "RENAME TABLE {} TO {}",
                            self.staging_t, self.final_t
                        ))
                        .await
                    {
                        if publish_empty_missing && !flipped {
                            let _ = drop_own(
                                &self.ch,
                                &format!("DROP TABLE IF EXISTS {}", self.staging_t),
                            )
                            .await;
                            return Err(e);
                        }
                        return Err(flipped_lost(&self.final_bare, e));
                    }
                    if flipped {
                        return self.publish_state_flipped(staged_wm.as_deref(), rows).await;
                    }
                } else {
                    self.ch
                        .exec(&format!(
                            "CREATE TABLE IF NOT EXISTS {} AS {}",
                            self.final_t, self.staging_t
                        ))
                        .await?;
                    self.ch
                        .exec(&format!(
                            "EXCHANGE TABLES {} AND {}",
                            self.staging_t, self.final_t
                        ))
                        .await?;
                    // Published: the old data riding in the staging name is
                    // dropped after the state row, best-effort (M-62).
                    drop_after = true;
                }
                // Replace destroyed every source's rows — clear ALL stale state rows
                // for this destination before the bootstrap (if any) re-inserts its own.
                if flipped {
                    self.publish_state_flipped(staged_wm.as_deref(), rows)
                        .await?;
                } else {
                    self.ensure_state_table().await?;
                    self.ch
                        .exec(&format!(
                            "DELETE FROM `_apitap_state` WHERE dest_table = '{}'",
                            ch_str(&self.final_bare)
                        ))
                        .await?;
                    if let Some(wm) = &staged_wm {
                        self.write_state(wm, rows).await?;
                    }
                }
                if drop_after {
                    self.drop_staging_after_publish(cleanup_dl).await;
                }
                Ok(())
            }
            Mode::Append => {
                // on_cluster + append is refused in prepare, before any data
                // moves — see the note there.
                // Metadata-only part attach — the append-mode sibling of EXCHANGE:
                // near-instant and atomic per partition (our tables are unpartitioned,
                // so 'all' is the single partition). Requires identical structure and
                // ORDER BY — guaranteed because staging mirrors the destination's
                // structure and keys (dest_state/prepare).
                self.ch
                    .exec(&format!(
                        "ALTER TABLE {} ATTACH PARTITION ID 'all' FROM {}",
                        self.final_t, self.staging_t
                    ))
                    .await?;
                // The rows are published: the watermark must follow at once.
                // A staging DROP failing first (max_table_size_to_drop, a
                // lost answer) left no state row, so the next run appended
                // the same delta again (MASTER review M-62).
                if let Some(wm) = &staged_wm {
                    self.write_state(wm, rows).await?;
                }
                self.drop_staging_after_publish(cleanup_dl).await;
                Ok(())
            }
            Mode::LogBased => Err(Error::InvalidInput(
                "log_based is not supported for ClickHouse destinations yet — CDC \
                 deltas need row-level deletes (a ReplacingMergeTree/sign design is \
                 planned); use a postgres, mysql or iceberg destination"
                    .into(),
            )),
            Mode::Merge => Err(Error::InvalidInput(
                "merge is not supported for ClickHouse destinations yet".into(),
            )),
        }
    }
}

#[derive(Clone)]
struct RawHttpTarget {
    connect_host: String,
    port: u16,
    host_header: String,
}

struct ChRawConn {
    tcp: tokio::net::TcpStream,
}

impl ChRawConn {
    async fn connect(target: &RawHttpTarget, abort_on_exit: bool) -> Result<Self> {
        let dur = std::time::Duration::from_secs(
            std::env::var("APITAP_HTTP_CONNECT_TIMEOUT")
                .ok()
                .and_then(|v| v.trim().parse::<u64>().ok())
                .filter(|&v| v > 0)
                .unwrap_or(15),
        );
        let already_exited = crate::shutdown::process_exit_requested();
        let connect_fut = tokio::time::timeout(
            dur,
            tokio::net::TcpStream::connect((target.connect_host.as_str(), target.port)),
        );
        let tcp = tokio::select! {
            res = connect_fut => res,
            _ = crate::shutdown::wait_process_exit(), if abort_on_exit && !already_exited => {
                return Err(crate::pipeline::bootstrap_exit_error());
            }
        }
        .map_err(|_| {
            Error::Transfer(format!(
                "clickhouse insert: connect timed out (no connection within APITAP_HTTP_CONNECT_TIMEOUT={}s)",
                dur.as_secs()
            ))
        })?
        .map_err(|e| Error::Transfer(format!("clickhouse insert: {e}")))?;
        let _ = tcp.set_nodelay(true);
        let sock = socket2::SockRef::from(&tcp);
        // Do NOT call `set_send_buffer_size` when Linux's `net.core.wmem_max`
        // (default 208 KiB) is smaller than `tcp_wmem[2]` (4 MiB): `setsockopt`
        // clamps to `wmem_max` and locks `SOCK_SNDBUF_LOCK`, disabling TCP
        // send-buffer autotuning!
        let ka = socket2::TcpKeepalive::new().with_time(std::time::Duration::from_secs(60));
        let _ = sock.set_tcp_keepalive(&ka);
        Ok(Self { tcp })
    }

    async fn finish_after_write_err(&mut self, write_err: std::io::Error, abort_on_exit: bool) -> Error {
        if abort_on_exit && crate::shutdown::process_exit_requested() {
            return Error::Transfer(format!("clickhouse insert: {write_err}"));
        }
        if let Ok(Ok(raw)) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            read_http_response(&mut self.tcp),
        )
        .await
        {
            if raw.starts_with(b"HTTP/") {
                if let Err(e) = parse_raw_ch_response(&raw) {
                    return e;
                }
            }
        }
        Error::Transfer(format!("clickhouse insert: {write_err}"))
    }

    async fn read_insert_response(&mut self) -> Result<Option<u64>> {
        let raw = read_http_response(&mut self.tcp)
            .await
            .map_err(|e| Error::Transfer(format!("clickhouse insert: {e}")))?;
        parse_raw_ch_response(&raw)
    }
}

fn chunked_response_complete(src: &[u8]) -> bool {
    let mut pos = 0usize;
    loop {
        let rest = &src[pos..];
        let Some(crlf) = rest.windows(2).position(|w| w == b"\r\n") else {
            return false;
        };
        let Ok(line) = std::str::from_utf8(&rest[..crlf]) else {
            return true;
        };
        let hex_part = line.trim().split(';').next().unwrap_or("").trim();
        let Ok(sz) = usize::from_str_radix(hex_part, 16) else {
            return true;
        };
        pos += crlf + 2;
        if sz == 0 {
            let tail = &src[pos..];
            return tail.starts_with(b"\r\n") || tail.windows(4).any(|w| w == b"\r\n\r\n");
        }
        if src.len() < pos + sz + 2 {
            return false;
        }
        pos += sz + 2;
    }
}

/// Read one complete HTTP/1.1 response without waiting for TCP FIN when the
/// server frames the body via `Content-Length` or `Transfer-Encoding: chunked`
/// (servers and proxies that keep the connection open would hang `read_to_end`).
async fn read_http_response(tcp: &mut tokio::net::TcpStream) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt as _;
    let mut raw = Vec::with_capacity(1024);
    let mut tmp = [0u8; 4096];
    let hend = loop {
        if let Some(p) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
            break p;
        }
        let n = tcp.read(&mut tmp).await?;
        if n == 0 {
            return Ok(raw);
        }
        raw.extend_from_slice(&tmp[..n]);
    };
    let head_str = std::str::from_utf8(&raw[..hend]).unwrap_or("");
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    for line in head_str.split("\r\n").skip(1) {
        if let Some((k, v)) = line.split_once(':') {
            let k = k.trim();
            let v = v.trim();
            if k.eq_ignore_ascii_case("content-length") {
                content_length = v.parse::<usize>().ok();
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            }
        }
    }
    let body_start = hend + 4;
    if chunked {
        while !chunked_response_complete(&raw[body_start..]) {
            let n = tcp.read(&mut tmp).await?;
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&tmp[..n]);
        }
    } else if let Some(cl) = content_length {
        let want = body_start + cl;
        while raw.len() < want {
            let n = tcp.read(&mut tmp).await?;
            if n == 0 {
                break;
            }
            raw.extend_from_slice(&tmp[..n]);
        }
        if raw.len() > want {
            raw.truncate(want);
        }
    } else {
        tcp.read_to_end(&mut raw).await?;
    }
    Ok(raw)
}

async fn write_vectored_all(
    tcp: &mut tokio::net::TcpStream,
    mut slices: [&[u8]; 4],
) -> std::io::Result<()> {
    use tokio::io::AsyncWriteExt as _;
    let mut idx = 0usize;
    while idx < slices.len() {
        if slices[idx].is_empty() {
            idx += 1;
            continue;
        }
        let mut ios = [std::io::IoSlice::new(&[]); 4];
        let mut n_ios = 0usize;
        for s in &slices[idx..] {
            if !s.is_empty() {
                ios[n_ios] = std::io::IoSlice::new(s);
                n_ios += 1;
            }
        }
        let n = tcp.write_vectored(&ios[..n_ios]).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "clickhouse socket closed during write",
            ));
        }
        let mut rem = n;
        while idx < slices.len() && rem > 0 {
            let slen = slices[idx].len();
            if rem >= slen {
                rem -= slen;
                slices[idx] = &[];
                idx += 1;
            } else {
                slices[idx] = &slices[idx][rem..];
                rem = 0;
            }
        }
    }
    Ok(())
}

fn decode_http_chunked_body(mut src: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(src.len());
    loop {
        let Some(crlf) = src.windows(2).position(|w| w == b"\r\n") else {
            out.extend_from_slice(src);
            break;
        };
        let line = std::str::from_utf8(&src[..crlf]).unwrap_or("").trim();
        let hex_part = line.split(';').next().unwrap_or("").trim();
        let Ok(sz) = usize::from_str_radix(hex_part, 16) else {
            out.extend_from_slice(src);
            break;
        };
        src = &src[crlf + 2..];
        if sz == 0 {
            break;
        }
        if src.len() < sz {
            out.extend_from_slice(src);
            break;
        }
        out.extend_from_slice(&src[..sz]);
        src = &src[sz..];
        if src.starts_with(b"\r\n") {
            src = &src[2..];
        }
    }
    out
}

fn parse_raw_ch_response(raw: &[u8]) -> Result<Option<u64>> {
    let Some(hend) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(Error::Transfer(
            "clickhouse insert: incomplete HTTP response from server".into(),
        ));
    };
    let head_str = std::str::from_utf8(&raw[..hend])
        .map_err(|_| Error::Transfer("clickhouse insert: invalid HTTP response header".into()))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| {
            Error::Transfer(format!(
                "clickhouse insert: malformed HTTP status '{status_line}'"
            ))
        })?;
    let status = reqwest::StatusCode::from_u16(code).unwrap_or(reqwest::StatusCode::BAD_GATEWAY);
    let mut written = None;
    let mut chunked = false;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let k = k.trim();
            let v = v.trim();
            if k.eq_ignore_ascii_case("x-clickhouse-summary") {
                written = summary_written_rows(v);
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            }
        }
    }
    if !status.is_success() {
        let body_bytes = if chunked {
            decode_http_chunked_body(&raw[hend + 4..])
        } else {
            raw[hend + 4..].to_vec()
        };
        let body = String::from_utf8_lossy(&body_bytes);
        if code == 413 {
            return Err(Error::Transfer(format!(
                "clickhouse {status}: a proxy in front of ClickHouse refused the \
                 request body. apitap streams each worker's data as ONE chunked \
                 request, so a body limit (nginx client_max_body_size, ingress/ALB \
                 caps) rejects it regardless of chunk size. Either raise that limit, \
                 or set APITAP_CH_MAX_BODY=<size below the limit, e.g. 512K> plus a \
                 matching chunk_bytes= to split the load across requests. Proxy said: {}",
                body.trim()
            )));
        }
        return Err(Error::Transfer(format!(
            "clickhouse {status}: {}",
            body.trim()
        )));
    }
    Ok(written)
}

fn format_chunk_hex(mut len: usize, buf: &mut [u8; 20]) -> &[u8] {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    buf[18] = b'\r';
    buf[19] = b'\n';
    let mut i = 18usize;
    if len == 0 {
        i -= 1;
        buf[i] = b'0';
    } else {
        while len > 0 {
            i -= 1;
            buf[i] = HEX[len & 0xf];
            len >>= 4;
        }
    }
    &buf[i..20]
}

/// Owned chunk buffer handed zero-copy to hyper via [`bytes::Bytes::from_owner`].
/// When hyper finishes writing the chunk and drops the `Bytes`, the cleared
/// `Vec<u8>` (retaining its allocation) returns to [`ChHttpLoader::reclaim`],
/// eliminating repeated 2–4 MiB `mmap`/`munmap` + kernel page faults (`clear_page_erms`).
struct ReclaimBuf {
    buf: Vec<u8>,
    back: std::sync::mpsc::SyncSender<Vec<u8>>,
}

impl AsRef<[u8]> for ReclaimBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for ReclaimBuf {
    fn drop(&mut self) {
        let mut v = std::mem::take(&mut self.buf);
        v.clear();
        let _ = self.back.try_send(v);
    }
}

/// B355: ClickHouse 24.8/25.8 enforces a server-context 30s `http_receive_timeout`
/// before reading HTTP headers (query/profile settings cannot raise it). Bulk
/// INSERT loaders defer opening their HTTP connection until the first non-empty
/// row chunk arrives and proactively finish & close an idle open INSERT into
/// `staging_t` after 20s of silence, opening a fresh INSERT only when the next
/// non-empty chunk arrives.
const CH_INSERT_IDLE_SPLIT_SECS: u64 = 20;

enum ChLoaderMsg {
    Buf(Vec<u8>),
    Finish,
}

async fn finish_raw_conn(
    mut conn: ChRawConn,
    mut pending_head: Vec<u8>,
    abort_on_exit: bool,
) -> Result<()> {
    use tokio::io::AsyncWriteExt as _;
    let head = std::mem::take(&mut pending_head);
    let written = if abort_on_exit {
        crate::shutdown::race_exit(write_vectored_all(
            &mut conn.tcp,
            [&head, b"0\r\n\r\n", &[], &[]],
        ))
        .await
        .map_err(|()| crate::pipeline::bootstrap_exit_error())?
    } else {
        write_vectored_all(&mut conn.tcp, [&head, b"0\r\n\r\n", &[], &[]]).await
    };
    if let Err(e) = written {
        return Err(conn.finish_after_write_err(e, abort_on_exit).await);
    }
    let flushed = if abort_on_exit {
        crate::shutdown::race_exit(conn.tcp.flush())
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())?
    } else {
        conn.tcp.flush().await
    };
    if let Err(e) = flushed {
        return Err(conn.finish_after_write_err(e, abort_on_exit).await);
    }
    if abort_on_exit {
        crate::shutdown::race_exit(conn.read_insert_response())
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())?
            .map(|_| ())
    } else {
        conn.read_insert_response().await.map(|_| ())
    }
}

async fn write_raw_chunk(
    conn: &mut ChRawConn,
    pending_head: &mut Vec<u8>,
    buf: &[u8],
    abort_on_exit: bool,
) -> Result<()> {
    let mut hex_buf = [0u8; 20];
    let hex = format_chunk_hex(buf.len(), &mut hex_buf);
    let head = std::mem::take(pending_head);
    let written = if abort_on_exit {
        crate::shutdown::race_exit(write_vectored_all(
            &mut conn.tcp,
            [&head, hex, buf, b"\r\n"],
        ))
        .await
        .map_err(|()| crate::pipeline::bootstrap_exit_error())?
    } else {
        write_vectored_all(&mut conn.tcp, [&head, hex, buf, b"\r\n"]).await
    };
    if let Err(e) = written {
        return Err(conn.finish_after_write_err(e, abort_on_exit).await);
    }
    Ok(())
}

enum ChRawMode {
    /// Live CDC / snapshot streaming (`open_with_settings(..., abort_on_exit = false)`):
    /// deferred TCP connect on first non-empty chunk, inline `writev`, no mid-stream
    /// split so mid-batch fallback aborts uncommitted rows atomically.
    Inline {
        target: RawHttpTarget,
        head_template: Vec<u8>,
        conn: Option<ChRawConn>,
        pending_head: Vec<u8>,
        reclaimed: Option<Vec<u8>>,
    },
    /// Bulk staging loader (`ChRawLoader::open` / `open_with_idle_split`):
    /// deferred TCP connect on first non-empty chunk + proactive `idle_split` (20s)
    /// mid-stream split into `staging_t` via a dedicated writer task.
    Buffered {
        tx: tokio::sync::mpsc::Sender<ChLoaderMsg>,
        join: pipe::JoinOnce<Result<()>>,
        back_rx: std::sync::mpsc::Receiver<Vec<u8>>,
    },
}

/// Direct-socket HTTP/1.1 chunked bulk writer: writes `[hex_len\r\n, &buf, \r\n]`
/// straight to the socket via `writev`, bypassing hyper's 8 KiB WriteBuf copy
/// (~620K syscalls on 4.86 GB -> ~1,200 syscalls), deferring TCP connect until
/// the first non-empty chunk arrives, and proactively splitting idle bulk INSERTs
/// into `staging_t` before ClickHouse's 30s `http_receive_timeout`.
pub(crate) struct ChRawLoader {
    mode: ChRawMode,
    abort_on_exit: bool,
}

impl ChRawLoader {
    async fn open(ch: &ChConn, target: &RawHttpTarget, insert_sql: &str) -> Result<Self> {
        Self::open_with_idle_split(
            ch,
            target,
            insert_sql,
            std::time::Duration::from_secs(CH_INSERT_IDLE_SPLIT_SECS),
        )
    }

    fn open_with_idle_split(
        ch: &ChConn,
        target: &RawHttpTarget,
        insert_sql: &str,
        idle_split: std::time::Duration,
    ) -> Result<Self> {
        let head_template =
            ch.build_raw_insert_head(&target.host_header, insert_sql, &[], None)?;
        let target_owned = target.clone();
        let (tx, mut rx) = tokio::sync::mpsc::channel::<ChLoaderMsg>(1);
        let (back_tx, back_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(4);
        let abort_on_exit = true;
        let join = tokio::spawn(async move {
            let mut active: Option<(ChRawConn, Vec<u8>)> = None;
            loop {
                let msg = match active.as_ref() {
                    Some(_) => match tokio::time::timeout(idle_split, rx.recv()).await {
                        Ok(m) => m,
                        Err(_) => {
                            if let Some((conn, pending_head)) = active.take() {
                                finish_raw_conn(conn, pending_head, abort_on_exit).await?;
                            }
                            continue;
                        }
                    },
                    None => rx.recv().await,
                };
                match msg {
                    Some(ChLoaderMsg::Buf(mut buf)) => {
                        if buf.is_empty() {
                            let _ = back_tx.try_send(buf);
                            continue;
                        }
                        if active.is_none() {
                            let conn = ChRawConn::connect(&target_owned, abort_on_exit).await?;
                            active = Some((conn, head_template.clone()));
                        }
                        let (conn, pending_head) = active.as_mut().unwrap();
                        if let Err(e) =
                            write_raw_chunk(conn, pending_head, &buf, abort_on_exit).await
                        {
                            active.take();
                            return Err(e);
                        }
                        buf.clear();
                        let _ = back_tx.try_send(buf);
                    }
                    Some(ChLoaderMsg::Finish) => {
                        if let Some((conn, pending_head)) = active.take() {
                            finish_raw_conn(conn, pending_head, abort_on_exit).await?;
                        }
                        return Ok(());
                    }
                    None => {
                        // Sender dropped without Finish -> abort by dropping the socket
                        // without `0\r\n\r\n` so ClickHouse discards uncommitted data.
                        drop(active);
                        return Ok(());
                    }
                }
            }
        });
        Ok(Self {
            mode: ChRawMode::Buffered {
                tx,
                join: pipe::JoinOnce::new(join),
                back_rx,
            },
            abort_on_exit,
        })
    }

    async fn open_with_settings(
        ch: &ChConn,
        target: &RawHttpTarget,
        insert_sql: &str,
        settings: &[(&str, &str)],
        abort_on_exit: bool,
    ) -> Result<Self> {
        let head_template =
            ch.build_raw_insert_head(&target.host_header, insert_sql, settings, None)?;
        Ok(Self {
            mode: ChRawMode::Inline {
                target: target.clone(),
                head_template,
                conn: None,
                pending_head: Vec::new(),
                reclaimed: None,
            },
            abort_on_exit,
        })
    }

    async fn send_slice(&mut self, buf: &[u8]) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let abort_on_exit = self.abort_on_exit;
        match &mut self.mode {
            ChRawMode::Inline {
                target,
                head_template,
                conn,
                pending_head,
                ..
            } => {
                if conn.is_none() {
                    *conn = Some(ChRawConn::connect(target, abort_on_exit).await?);
                    *pending_head = head_template.clone();
                }
                let c = conn.as_mut().unwrap();
                write_raw_chunk(c, pending_head, buf, abort_on_exit).await
            }
            ChRawMode::Buffered {
                tx,
                join,
                back_rx,
            } => {
                let mut v = back_rx.try_recv().unwrap_or_default();
                v.clear();
                v.extend_from_slice(buf);
                let sent = if abort_on_exit {
                    crate::shutdown::race_exit(tx.send(ChLoaderMsg::Buf(v)))
                        .await
                        .map_err(|()| crate::pipeline::bootstrap_exit_error())?
                } else {
                    tx.send(ChLoaderMsg::Buf(v)).await
                };
                if sent.is_err() {
                    return Err(ChHttpLoader::real_error(join).await);
                }
                Ok(())
            }
        }
    }

    async fn send(&mut self, mut buf: Vec<u8>) -> Result<()> {
        let abort_on_exit = self.abort_on_exit;
        match &mut self.mode {
            ChRawMode::Inline {
                target,
                head_template,
                conn,
                pending_head,
                reclaimed,
            } => {
                if buf.is_empty() {
                    *reclaimed = Some(buf);
                    return Ok(());
                }
                if conn.is_none() {
                    *conn = Some(ChRawConn::connect(target, abort_on_exit).await?);
                    *pending_head = head_template.clone();
                }
                let c = conn.as_mut().unwrap();
                write_raw_chunk(c, pending_head, &buf, abort_on_exit).await?;
                buf.clear();
                *reclaimed = Some(buf);
                Ok(())
            }
            ChRawMode::Buffered { tx, join, .. } => {
                if buf.is_empty() {
                    return Ok(());
                }
                let sent = if abort_on_exit {
                    crate::shutdown::race_exit(tx.send(ChLoaderMsg::Buf(buf)))
                        .await
                        .map_err(|()| crate::pipeline::bootstrap_exit_error())?
                } else {
                    tx.send(ChLoaderMsg::Buf(buf)).await
                };
                if sent.is_err() {
                    return Err(ChHttpLoader::real_error(join).await);
                }
                Ok(())
            }
        }
    }

    fn reclaim(&mut self) -> Option<Vec<u8>> {
        match &mut self.mode {
            ChRawMode::Inline { reclaimed, .. } => reclaimed.take(),
            ChRawMode::Buffered { back_rx, .. } => back_rx.try_recv().ok(),
        }
    }

    async fn finish(self) -> Result<u64> {
        let Self {
            mode,
            abort_on_exit,
        } = self;
        match mode {
            ChRawMode::Inline {
                conn,
                pending_head,
                ..
            } => {
                let Some(conn) = conn else {
                    return Ok(0);
                };
                finish_raw_conn(conn, pending_head, abort_on_exit)
                    .await
                    .map(|()| 0)
            }
            ChRawMode::Buffered { tx, mut join, .. } => {
                if abort_on_exit
                    && crate::shutdown::race_exit(tx.send(ChLoaderMsg::Finish))
                        .await
                        .is_err()
                {
                    drop(tx);
                    let _ = join
                        .join_or_abort_on_exit(std::time::Duration::from_millis(1000))
                        .await;
                    return Err(crate::pipeline::bootstrap_exit_error());
                } else if !abort_on_exit {
                    let _ = tx.send(ChLoaderMsg::Finish).await;
                }
                drop(tx);
                if abort_on_exit {
                    match join
                        .join_or_exit(std::time::Duration::from_millis(1000))
                        .await
                    {
                        Err(()) => Err(crate::pipeline::bootstrap_exit_error()),
                        Ok(Some(Ok(r))) => r.map(|()| 0),
                        Ok(Some(Err(e))) => Err(Error::Transfer(format!("join: {e}"))),
                        Ok(None) => Err(Error::Transfer("clickhouse insert closed early".into())),
                    }
                } else {
                    match join.join().await {
                        Some(Ok(r)) => r.map(|()| 0),
                        Some(Err(e)) => Err(Error::Transfer(format!("join: {e}"))),
                        None => Err(Error::Transfer("clickhouse insert closed early".into())),
                    }
                }
            }
        }
    }

    async fn abort(self, cause: Error) -> Error {
        // Dropping `conn` / closing `tx` without `Finish` terminates any open
        // chunked HTTP stream mid-body so ClickHouse discards uncommitted data.
        match self.mode {
            ChRawMode::Inline { conn, .. } => drop(conn),
            ChRawMode::Buffered { tx, mut join, .. } => {
                drop(tx);
                let _ = join
                    .join_or_abort(std::time::Duration::from_millis(1000))
                    .await;
            }
        }
        cause
    }
}

/// Streaming `RowBinary` insert handle for CDC windows (`ChConn::open_owned_rb_streamer`).
/// Plain HTTP uses `ChRawLoader` (`writev` directly from a caller-recycled slice);
/// HTTPS/proxy/capped-body falls back to a chunked `reqwest` stream. Both defer
/// opening the ClickHouse INSERT connection until the first non-empty chunk
/// arrives. Dropping or calling `abort()` without `finish()` terminates the
/// stream mid-body so ClickHouse discards uncommitted data.
pub(crate) enum ChOwnedRbStream {
    Raw(ChRawLoader),
    Http {
        ch: ChConn,
        query: String,
        settings: Vec<(String, String)>,
        active: Option<(
            futures::channel::mpsc::Sender<Msg<bytes::Bytes>>,
            pipe::JoinOnce<Result<()>>,
        )>,
    },
}

impl ChOwnedRbStream {
    pub(crate) async fn send_slice(&mut self, buf: &[u8]) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        match self {
            ChOwnedRbStream::Raw(r) => r.send_slice(buf).await,
            ChOwnedRbStream::Http {
                ch,
                query,
                settings,
                active,
            } => {
                use futures::SinkExt as _;
                if active.is_none() {
                    let (tx, rx) = futures::channel::mpsc::channel::<Msg<bytes::Bytes>>(2);
                    let ch_c = ch.clone();
                    let q = query.clone();
                    let st_owned = settings.clone();
                    let join = tokio::spawn(async move {
                        let st_ref: Vec<(&str, &str)> = st_owned
                            .iter()
                            .map(|(k, v)| (k.as_str(), v.as_str()))
                            .collect();
                        let body = reqwest::Body::wrap_stream(FinishMarked::new(rx));
                        ch_c.insert_stream_with(&q, body, &st_ref).await
                    });
                    *active = Some((tx, pipe::JoinOnce::new(join)));
                }
                let (tx, join) = active.as_mut().unwrap();
                if tx
                    .send(Msg::Buf(bytes::Bytes::copy_from_slice(buf)))
                    .await
                    .is_err()
                {
                    return match join.join().await {
                        Some(Ok(Err(e))) => Err(e),
                        Some(Ok(Ok(()))) | None => Err(Error::Transfer(
                            "clickhouse stream closed early before body finished".into(),
                        )),
                        Some(Err(e)) => {
                            Err(Error::Transfer(format!("clickhouse stream task: {e}")))
                        }
                    };
                }
                Ok(())
            }
        }
    }

    pub(crate) async fn finish(self) -> Result<()> {
        match self {
            ChOwnedRbStream::Raw(r) => r.finish().await.map(|_| ()),
            ChOwnedRbStream::Http { active, .. } => {
                let Some((mut tx, mut join)) = active else {
                    return Ok(());
                };
                use futures::SinkExt as _;
                let _ = tx.send(Msg::Finish).await;
                drop(tx);
                match join.join().await {
                    Some(Ok(r)) => r,
                    Some(Err(e)) => Err(Error::Transfer(format!("clickhouse stream task: {e}"))),
                    None => Err(Error::Transfer(
                        "clickhouse stream task already joined".into(),
                    )),
                }
            }
        }
    }

    pub(crate) fn abort(self) {
        match self {
            ChOwnedRbStream::Raw(r) => {
                if let ChRawMode::Inline { conn, .. } = r.mode {
                    drop(conn);
                }
            }
            ChOwnedRbStream::Http { active, .. } => {
                // Dropping `tx` without `Msg::Finish` causes `FinishMarked` to
                // error the body stream so ClickHouse discards uncommitted data.
                drop(active);
            }
        }
    }
}

/// Reqwest-backed streaming HTTP insert (used for HTTPS, proxies, read_timeout,
/// or `APITAP_CH_MAX_BODY` body splitting). Defers opening the first HTTP
/// INSERT until a non-empty chunk arrives and proactively finishes & closes an
/// idle open INSERT into `staging_t` after `CH_INSERT_IDLE_SPLIT_SECS` (20s).
pub(crate) struct ChHttpLoader {
    tx: tokio::sync::mpsc::Sender<ChLoaderMsg>,
    /// Joined ONCE, by whichever reaches it first: `send`'s error path takes it
    /// to report the real failure, and the abort that follows must not poll it
    /// again (see `pipe::JoinOnce`).
    join: pipe::JoinOnce<Result<()>>,
    cap: u64,
    back_rx: std::sync::mpsc::Receiver<Vec<u8>>,
}

pub(crate) enum ChLoader {
    Raw(ChRawLoader),
    Http(ChHttpLoader),
}

impl ChLoader {
    async fn open(ch: ChConn, insert_sql: String) -> Result<Self> {
        let cap = max_body_bytes();
        if cap == 0 {
            if let Some(target) = ch.raw_http_target() {
                return Ok(ChLoader::Raw(
                    ChRawLoader::open(&ch, &target, &insert_sql).await?,
                ));
            }
        }
        Ok(ChLoader::Http(ChHttpLoader::open_with_cap(
            ch, insert_sql, cap,
        )))
    }
}

impl ChHttpLoader {
    fn open_with_cap(ch: ChConn, insert_sql: String, cap: u64) -> Self {
        Self::open_with_cap_and_idle(
            ch,
            insert_sql,
            cap,
            std::time::Duration::from_secs(CH_INSERT_IDLE_SPLIT_SECS),
        )
    }

    fn open_with_cap_and_idle(
        ch: ChConn,
        insert_sql: String,
        cap: u64,
        idle_split: std::time::Duration,
    ) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<ChLoaderMsg>(2);
        let (back_tx, back_rx) = std::sync::mpsc::sync_channel::<Vec<u8>>(4);
        let join = tokio::spawn(async move {
            let mut active: Option<(
                futures::channel::mpsc::Sender<Msg<bytes::Bytes>>,
                pipe::JoinOnce<Result<()>>,
                u64,
            )> = None;
            loop {
                let msg = match active.as_ref() {
                    Some(_) => match tokio::time::timeout(idle_split, rx.recv()).await {
                        Ok(m) => m,
                        Err(_) => {
                            if let Some((req_tx, req_join, _)) = active.take() {
                                Self::finish_req(req_tx, req_join).await?;
                            }
                            continue;
                        }
                    },
                    None => rx.recv().await,
                };
                match msg {
                    Some(ChLoaderMsg::Buf(buf)) => {
                        if buf.is_empty() {
                            let _ = back_tx.try_send(buf);
                            continue;
                        }
                        let len = buf.len() as u64;
                        if cap > 0 {
                            if let Some((_, _, sent)) = active.as_ref() {
                                if *sent > 0 && *sent + len > cap {
                                    let (req_tx, req_join, _) = active.take().unwrap();
                                    Self::finish_req(req_tx, req_join).await?;
                                }
                            }
                        }
                        if active.is_none() {
                            let (req_tx, req_join) =
                                Self::spawn_request(ch.clone(), insert_sql.clone());
                            active = Some((req_tx, pipe::JoinOnce::new(req_join), 0));
                        }
                        let (req_tx, _, sent) = active.as_mut().unwrap();
                        let chunk = bytes::Bytes::from_owner(ReclaimBuf {
                            buf,
                            back: back_tx.clone(),
                        });
                        use futures::SinkExt as _;
                        let send_res = crate::shutdown::race_exit(req_tx.send(Msg::Buf(chunk)))
                            .await
                            .map_err(|()| crate::pipeline::bootstrap_exit_error());
                        match send_res {
                            Err(e) => {
                                let (req_tx, mut req_join, _) = active.take().unwrap();
                                drop(req_tx);
                                let _ = req_join
                                    .join_or_abort_on_exit(std::time::Duration::from_millis(1000))
                                    .await;
                                return Err(e);
                            }
                            Ok(Err(_)) => {
                                let (_, mut req_join, _) = active.take().unwrap();
                                return Err(Self::real_error(&mut req_join).await);
                            }
                            Ok(Ok(())) => {
                                *sent += len;
                            }
                        }
                    }
                    Some(ChLoaderMsg::Finish) => {
                        if let Some((req_tx, req_join, _)) = active.take() {
                            Self::finish_req(req_tx, req_join).await?;
                        }
                        return Ok(());
                    }
                    None => {
                        if let Some((req_tx, mut req_join, _)) = active.take() {
                            drop(req_tx);
                            let _ = req_join
                                .join_or_abort(std::time::Duration::from_millis(1000))
                                .await;
                        }
                        return Ok(());
                    }
                }
            }
        });
        Self {
            tx,
            join: pipe::JoinOnce::new(join),
            cap,
            back_rx,
        }
    }

    fn spawn_request(
        ch: ChConn,
        insert_sql: String,
    ) -> (
        futures::channel::mpsc::Sender<Msg<bytes::Bytes>>,
        tokio::task::JoinHandle<Result<()>>,
    ) {
        let (tx, rx) = futures::channel::mpsc::channel::<Msg<bytes::Bytes>>(2);
        let join = tokio::spawn(async move {
            // Without `Finish` the adapter errors the body, and reqwest turns
            // that into an aborted request rather than a committed insert.
            let body = reqwest::Body::wrap_stream(FinishMarked::new(rx));
            ch.insert_stream(&insert_sql, body).await
        });
        (tx, join)
    }

    async fn finish_req(
        mut req_tx: futures::channel::mpsc::Sender<Msg<bytes::Bytes>>,
        mut req_join: pipe::JoinOnce<Result<()>>,
    ) -> Result<()> {
        use futures::SinkExt as _;
        if crate::shutdown::race_exit(req_tx.send(Msg::Finish))
            .await
            .is_err()
        {
            drop(req_tx);
            let _ = req_join
                .join_or_abort_on_exit(std::time::Duration::from_millis(1000))
                .await;
            return Err(crate::pipeline::bootstrap_exit_error());
        }
        drop(req_tx);
        match req_join
            .join_or_exit(std::time::Duration::from_millis(1000))
            .await
        {
            Err(()) => Err(crate::pipeline::bootstrap_exit_error()),
            Ok(Some(Ok(Ok(())))) => Ok(()),
            Ok(Some(Ok(Err(e)))) => Err(e),
            Ok(Some(Err(e))) => Err(Error::Transfer(format!("join: {e}"))),
            Ok(None) => Err(Error::Transfer(
                "clickhouse insert closed early: its request had already ended".into(),
            )),
        }
    }

    async fn real_error(join: &mut pipe::JoinOnce<Result<()>>) -> Error {
        match join.join().await {
            Some(Ok(Ok(()))) => Error::Transfer("clickhouse insert closed early".into()),
            Some(Ok(Err(e))) => e,
            Some(Err(e)) => Error::Transfer(format!("join: {e}")),
            None => Error::Transfer("clickhouse insert closed early: no live request".into()),
        }
    }

    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        if self.cap > 0 && buf.len() as u64 > self.cap {
            return Err(Error::InvalidInput(format!(
                "APITAP_CH_MAX_BODY is {} bytes but one pipeline buffer is {} \
                 bytes, and a request can only end between whole rows. Pass \
                 chunk_bytes={} (or smaller) to transfer() so each buffer fits \
                 the cap.",
                self.cap,
                buf.len(),
                self.cap
            )));
        }
        let sent = crate::shutdown::race_exit(self.tx.send(ChLoaderMsg::Buf(buf)))
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())?;
        if sent.is_err() {
            return Err(Self::real_error(&mut self.join).await);
        }
        Ok(())
    }

    fn reclaim(&mut self) -> Option<Vec<u8>> {
        self.back_rx.try_recv().ok()
    }

    async fn finish(self) -> Result<u64> {
        let Self {
            tx, mut join, ..
        } = self;
        if crate::shutdown::race_exit(tx.send(ChLoaderMsg::Finish))
            .await
            .is_err()
        {
            drop(tx);
            let _ = join
                .join_or_abort_on_exit(std::time::Duration::from_millis(1000))
                .await;
            return Err(crate::pipeline::bootstrap_exit_error());
        }
        drop(tx);
        match join
            .join_or_exit(std::time::Duration::from_millis(1000))
            .await
        {
            Err(()) => Err(crate::pipeline::bootstrap_exit_error()),
            Ok(Some(Ok(r))) => r.map(|()| 0),
            Ok(Some(Err(e))) => Err(Error::Transfer(format!("join: {e}"))),
            Ok(None) => Err(Error::Transfer("clickhouse insert closed early".into())),
        }
    }

    async fn abort(self, cause: Error) -> Error {
        let Self { tx, mut join, .. } = self;
        drop(tx);
        let _ = join
            .join_or_abort(std::time::Duration::from_millis(1000))
            .await;
        cause
    }
}

impl Loader for ChLoader {
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        match self {
            ChLoader::Raw(r) => r.send(buf).await,
            ChLoader::Http(h) => h.send(buf).await,
        }
    }

    fn send_slice_capable(&self) -> bool {
        matches!(
            self,
            ChLoader::Raw(ChRawLoader {
                mode: ChRawMode::Inline { .. },
                ..
            })
        )
    }

    async fn send_slice(&mut self, buf: &[u8]) -> Result<()> {
        match self {
            ChLoader::Raw(r) => r.send_slice(buf).await,
            ChLoader::Http(h) => h.send(buf.to_vec()).await,
        }
    }

    fn reclaim(&mut self) -> Option<Vec<u8>> {
        match self {
            ChLoader::Raw(r) => r.reclaim(),
            ChLoader::Http(h) => h.reclaim(),
        }
    }

    async fn finish(self) -> Result<u64> {
        match self {
            ChLoader::Raw(r) => r.finish().await,
            ChLoader::Http(h) => h.finish().await,
        }
    }

    async fn abort(self, cause: Error) -> Error {
        match self {
            ChLoader::Raw(r) => r.abort(cause).await,
            ChLoader::Http(h) => h.abort(cause).await,
        }
    }
}

#[cfg(test)]
mod tests {
    /// P2: the cluster-wide replica sync waits as long as the knob says.
    #[test]
    fn replica_sync_waits_past_the_ddl_default() {
        let s = super::sync_replica_settings("3600");
        assert!(s.contains(&("distributed_ddl_task_timeout", "3600")));
        assert!(s.contains(&("receive_timeout", "3600")));
        assert_eq!(super::sync_timeout_s(), "3600");
    }

    /// P2: a state row's version outranks every row already there for its keys.
    #[test]
    fn a_state_version_is_above_the_newest_row() {
        let v = super::state_version_expr(&[("t", "s"), ("u'x", "s")]);
        assert!(
            v.starts_with("greatest(now64(6), (SELECT max(synced_at) FROM `_apitap_state` WHERE "),
            "{v}"
        );
        assert!(
            v.contains("(dest_table = 't' AND source_id = 's') OR (dest_table = 'u\\'x'"),
            "{v}"
        );
        assert!(v.ends_with("+ toIntervalMicrosecond(1))"), "{v}");
    }

    /// P2: plain HTTP off loopback is flagged; loopback and https are not.
    #[test]
    fn plaintext_to_a_remote_host_is_flagged() {
        assert!(super::plaintext_remote(
            "clickhouse://u:p@10.0.0.5:8123/d",
            false
        ));
        assert!(!super::plaintext_remote(
            "clickhouse://u:p@127.0.0.1:8123/d",
            false
        ));
        assert!(!super::plaintext_remote(
            "clickhouse://u:p@localhost:8123/d",
            false
        ));
        assert!(!super::plaintext_remote(
            "clickhouse+https://u:p@10.0.0.5:8443/d",
            true
        ));
    }

    /// P2: a raw-TSV scalar is the stored value, minus the row newline only.
    #[test]
    fn raw_scalar_keeps_backslashes_and_spaces() {
        assert_eq!(super::raw_scalar("a\\b\n"), "a\\b");
        assert_eq!(super::raw_scalar(" x \n"), " x ");
        assert_eq!(super::raw_scalar(""), "");
    }

    /// P0-1: the backslash is escaped BEFORE the backtick — the REPRO shape
    /// stays inside one quoted identifier instead of rendering `42 AS
    /// injected_col` as statement text.
    #[test]
    fn ch_ident_escapes_backslash_before_backtick() {
        assert_eq!(ch_ident("plain"), "`plain`");
        assert_eq!(ch_ident("a\\"), "`a\\\\`");
        assert_eq!(ch_ident("x`y"), "`x\\`y`");
        assert_eq!(
            ch_ident("x\\`, 42 AS injected --"),
            "`x\\\\\\`, 42 AS injected --`"
        );
    }
    use super::*;

    type Answer = std::sync::Arc<dyn Fn(&str) -> (bool, String) + Send + Sync>;

    /// A ClickHouse stand-in, one request per connection: `answer` sees each
    /// request's SQL and says whether it fails (a ClickHouse exception) and
    /// what the body is. Every SQL is logged, in order.
    async fn mock(answer: Answer) -> (ChGuard, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let s2 = seen.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let (s3, answer) = (s2.clone(), answer.clone());
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let mut got = Vec::new();
                    // Read until the body is in.
                    let h = loop {
                        let Ok(n) = c.read(&mut buf).await else {
                            return;
                        };
                        if n == 0 {
                            return;
                        }
                        got.extend_from_slice(&buf[..n]);
                        let t = String::from_utf8_lossy(&got).to_string();
                        if let Some(h) = t.find("\r\n\r\n") {
                            let len = t[..h]
                                .to_ascii_lowercase()
                                .lines()
                                .find_map(|l| {
                                    l.strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            if got.len() >= h + 4 + len {
                                break h;
                            }
                        }
                    };
                    let sql = String::from_utf8_lossy(&got[h + 4..]).to_string();
                    s3.lock().unwrap().push(sql.clone());
                    let (fail, body) = answer(&sql);
                    let resp = if fail {
                        let b = "Code: 999. DB::Exception: x";
                        format!("HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len())
                    } else {
                        format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
                    };
                    let _ = c.write_all(resp.as_bytes()).await;
                });
            }
        });
        let g = ChGuard::new(
            ChConn::parse(&format!("clickhouse://default:x@127.0.0.1:{port}/default")).unwrap(),
            None,
        );
        (g, seen)
    }

    /// A mock that answers the first `fails` requests with `status` and a
    /// proxy's error page (no `DB::Exception`), then 200 "ok"; counts requests.
    async fn proxy_status_mock(
        status: u16,
        fails: usize,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = l.local_addr().unwrap().port();
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let h2 = hits.clone();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                let n = h2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16384];
                    let mut got = Vec::new();
                    loop {
                        let Ok(k) = c.read(&mut buf).await else {
                            return;
                        };
                        if k == 0 {
                            return;
                        }
                        got.extend_from_slice(&buf[..k]);
                        let t = String::from_utf8_lossy(&got).to_string();
                        if let Some(h) = t.find("\r\n\r\n") {
                            let len = t[..h]
                                .to_ascii_lowercase()
                                .lines()
                                .find_map(|l| {
                                    l.strip_prefix("content-length:")
                                        .map(|v| v.trim().parse::<usize>().unwrap_or(0))
                                })
                                .unwrap_or(0);
                            if got.len() >= h + 4 + len {
                                break;
                            }
                        }
                    }
                    let resp = if n < fails {
                        let b = "<html><body>Gateway error</body></html>";
                        format!("HTTP/1.1 {status} Proxy\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len())
                    } else {
                        "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                            .to_string()
                    };
                    let _ = c.write_all(resp.as_bytes()).await;
                });
            }
        });
        (
            format!("clickhouse://default:x@127.0.0.1:{port}/default"),
            hits,
        )
    }

    /// M-17: a proxy 502/504 retries a read but never a mutation (the
    /// proxy forwarded it — it may have run); a 503 retries both.
    #[test]
    fn a_forwarded_proxy_error_never_repeats_a_mutation() {
        use std::sync::atomic::Ordering::SeqCst;
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            for status in [502u16, 503, 504] {
                let (url, hits) = proxy_status_mock(status, 1).await;
                let c = ChConn::parse(&url).unwrap();
                assert_eq!(c.read("SELECT 1").await.unwrap(), "ok", "{status} read");
                assert_eq!(hits.load(SeqCst), 2, "{status}: the read is retried");

                let (url, hits) = proxy_status_mock(status, 1).await;
                let c = ChConn::parse(&url).unwrap();
                let r = c.exec("EXCHANGE TABLES `a` AND `b`").await;
                if status == 503 {
                    assert_eq!(r.unwrap(), "ok");
                    assert_eq!(hits.load(SeqCst), 2, "503: never forwarded, retried");
                } else {
                    let e = r.unwrap_err().to_string();
                    assert!(e.contains("unknown"), "{status}: {e}");
                    assert_eq!(hits.load(SeqCst), 1, "{status}: the mutation is sent once");
                }
            }
        });
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// A run's scratch is swept by the owner's release and by its collector,
    /// and nothing else ever names the token: one drop failing must not leave
    /// the other table unattempted.
    #[test]
    fn sweep_attempts_every_drop() {
        use crate::guard::GuardStore;
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        rt().block_on(async {
            let failed = std::sync::Arc::new(AtomicBool::new(false));
            let (g, seen) = mock(std::sync::Arc::new(move |sql: &str| {
                if sql.contains("system.mutations") {
                    return (false, "0\n".into());
                }
                // The first DROP fails.
                (
                    sql.contains("DROP TABLE") && !failed.swap(true, SeqCst),
                    String::new(),
                )
            }))
            .await;
            let r = g.sweep_run("t", "_tok").await;
            let drops = seen
                .lock()
                .unwrap()
                .iter()
                .filter(|b| b.contains("DROP TABLE IF EXISTS"))
                .count();
            assert!(r.is_err(), "the failed drop is reported");
            assert_eq!(drops, 2, "the second drop was never attempted");
        });
    }

    /// N26: the engines that merge rows sharing a sorting key, whatever the
    /// Replicated/Shared prefix; MergeTree itself does not.
    #[test]
    fn which_engines_collapse_by_key() {
        use super::collapses_by_key;
        for e in [
            "ReplacingMergeTree",
            "ReplacingMergeTree(ver)",
            "ReplicatedReplacingMergeTree('/p', '{replica}', ver)",
            "SharedReplacingMergeTree",
            "SummingMergeTree",
            "CollapsingMergeTree(sign)",
        ] {
            assert!(collapses_by_key(e), "{e}");
        }
        for e in [
            "MergeTree",
            "ReplicatedMergeTree",
            "SharedMergeTree",
            "Memory",
            "Log",
        ] {
            assert!(!collapses_by_key(e), "{e}");
        }
    }

    /// D21: the server's own default rebuild is not a loss. Cloud makes a
    /// MergeTree a SharedMergeTree, a Replicated database a
    /// ReplicatedMergeTree; anything else, and partitioning, TTL or codecs,
    /// still is.
    #[test]
    fn a_server_default_engine_is_not_a_replace_loss() {
        use super::replace_losses;
        assert!(replace_losses("MergeTree", "", "", "0", "Atomic").is_empty());
        assert!(replace_losses("SharedMergeTree", "", "", "0", "Shared").is_empty());
        assert!(replace_losses("ReplicatedMergeTree", "", "", "0", "Replicated").is_empty());
        assert_eq!(
            replace_losses("ReplicatedMergeTree", "", "", "0", "Atomic"),
            ["its engine ReplicatedMergeTree"]
        );
        assert_eq!(
            replace_losses("SharedReplacingMergeTree", "", "", "0", "Shared"),
            ["its engine SharedReplacingMergeTree"]
        );
        assert_eq!(
            replace_losses("SharedMergeTree", "x TTL ts", "toYYYYMM(ts)", "2", "Shared"),
            [
                "PARTITION BY toYYYYMM(ts)",
                "its TTL",
                "the codecs on 2 column(s)"
            ]
        );
    }

    /// A DELETE whose client is gone goes on as a mutation that reads the key
    /// table; dropped under it, the mutation fails on its remaining parts for
    /// good and every later mutation of the table queues behind it (24.8,
    /// measured). The sweep kills such a mutation before the drop, looks
    /// again after it, and keeps the key table when the kill fails.
    #[test]
    fn sweep_kills_what_reads_the_key_table_first() {
        use crate::guard::GuardStore;
        use crate::naming::{artifact_ident_tok, Artifact, ROOMY};
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let kt = artifact_ident_tok("t", Artifact::CdcDelete, ROOMY, "_tok");
        let kinds = |log: &[String]| -> Vec<String> {
            log.iter()
                .map(|q| {
                    if q.contains("system.mutations") && q.starts_with("SELECT") {
                        "look".to_string()
                    } else if q.starts_with("KILL MUTATION") {
                        assert!(
                            q.contains(&format!("position(command, '{kt}')"))
                                && q.contains("table = 't'"),
                            "{q}"
                        );
                        "kill".to_string()
                    } else if q.contains(&kt) {
                        "drop key table".to_string()
                    } else {
                        "drop other".to_string()
                    }
                })
                .collect()
        };
        rt().block_on(async {
            // A mutation reads the key table: killed, then the drop, then a
            // second look (nothing now).
            let pending = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            let p2 = pending.clone();
            let (g, seen) = mock(std::sync::Arc::new(move |sql: &str| {
                if sql.starts_with("KILL MUTATION") {
                    p2.store(false, std::sync::atomic::Ordering::SeqCst);
                }
                let n = if p2.load(std::sync::atomic::Ordering::SeqCst) {
                    "1\n"
                } else {
                    "0\n"
                };
                (
                    false,
                    if sql.contains("system.mutations") {
                        n.into()
                    } else {
                        String::new()
                    },
                )
            }))
            .await;
            assert!(g.sweep_run("t", "_tok").await.is_ok());
            assert_eq!(
                kinds(&seen.lock().unwrap()),
                ["look", "kill", "drop key table", "look", "drop other"]
            );

            // Nothing reads it: no KILL at all — the grant is not needed.
            let (g, seen) = mock(std::sync::Arc::new(|sql: &str| {
                (
                    false,
                    if sql.contains("system.mutations") {
                        "0\n".into()
                    } else {
                        String::new()
                    },
                )
            }))
            .await;
            assert!(g.sweep_run("t", "_tok").await.is_ok());
            assert_eq!(
                kinds(&seen.lock().unwrap()),
                ["look", "drop key table", "look", "drop other"]
            );

            // A mutation registered after the first look: killed after the drop.
            let looks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let (g, seen) = mock(std::sync::Arc::new(move |sql: &str| {
                let first = sql.contains("system.mutations")
                    && looks.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0;
                (
                    false,
                    if sql.contains("system.mutations") {
                        (if first { "0\n" } else { "1\n" }).into()
                    } else {
                        String::new()
                    },
                )
            }))
            .await;
            assert!(g.sweep_run("t", "_tok").await.is_ok());
            assert_eq!(
                kinds(&seen.lock().unwrap()),
                ["look", "drop key table", "look", "kill", "drop other"]
            );

            // The kill fails (no KILL grant): the key table stays, the sweep
            // fails so the markers stay, and the other scratch still goes.
            let (g, seen) = mock(std::sync::Arc::new(|sql: &str| {
                if sql.starts_with("KILL MUTATION") {
                    return (true, String::new());
                }
                (
                    false,
                    if sql.contains("system.mutations") {
                        "1\n".into()
                    } else {
                        String::new()
                    },
                )
            }))
            .await;
            let e = g.sweep_run("t", "_tok").await.unwrap_err().to_string();
            assert!(e.contains("could not be killed") && e.contains(&kt), "{e}");
            assert_eq!(kinds(&seen.lock().unwrap()), ["look", "kill", "drop other"]);
        });
    }

    #[test]
    fn claim_seq_outranks_every_renewal() {
        assert!(
            lease_seq(1, 0) > lease_seq(0, (1 << 62) - 1),
            "a claim at epoch 0 outranks any renewal"
        );
        let m = 1_790_000_000_000_000; // micros, 2026
        assert_eq!(lease_seq(1, m) - m, 1 << 62);
        assert_eq!(lease_seq(0, m), m);
        assert!(
            lease_seq(1, (1 << 62) - 1) <= i64::MAX as u64,
            "stays below 2^63"
        );
    }

    #[test]
    fn summary_header_gives_written_rows() {
        let h = r#"{"read_rows":"3","read_bytes":"24","written_rows":"1","written_bytes":"57","total_rows_to_read":"0"}"#;
        assert_eq!(summary_written_rows(h), Some(1));
        assert_eq!(summary_written_rows(r#"{"written_rows":"0"}"#), Some(0));
        assert_eq!(summary_written_rows(r#"{"written_rows": 42}"#), Some(42));
        assert_eq!(
            summary_written_rows(r#"{"read_rows":"3"}"#),
            None,
            "absent is not zero"
        );
    }

    #[test]
    fn ch_url_userinfo_is_percent_decoded() {
        // The real-world shape that found this: a password containing '/'
        // must be sent to the server decoded, not as the %2F the URL needs.
        let c = ChConn::parse("clickhouse+https://ch_p:H%2Fabc%40x@ch.example:443/gw").unwrap();
        assert_eq!(c.user, "ch_p");
        assert_eq!(c.password, "H/abc@x");
        assert_eq!(c.base, "https://ch.example:443/");
        assert_eq!(c.database, "gw");
        // Encoded username too.
        let c = ChConn::parse("clickhouse://u%40corp:p@ch.example/d").unwrap();
        assert_eq!(c.user, "u@corp");
        // A malformed escape mid-string refuses loudly instead of shipping
        // garbage auth (trailing lone '%' passes through literally, same as
        // the pg/my planes).
        assert!(ChConn::parse("clickhouse://u:p%zzq@ch.example/d").is_err());
    }

    #[test]
    fn ch_url_parses_scheme_port_and_database() {
        let c = ChConn::parse("clickhouse://alice:secret@ch.example:8123/bench").unwrap();
        assert_eq!(c.base, "http://ch.example:8123/");
        assert_eq!(c.user, "alice");
        assert_eq!(c.database, "bench");
        // Defaults: user `default`, db `default`, port 8123 http.
        let c = ChConn::parse("clickhouse://ch.example").unwrap();
        assert_eq!(c.base, "http://ch.example:8123/");
        assert_eq!(c.user, "default");
        assert_eq!(c.database, "default");
        // TLS via scheme or port.
        assert!(ChConn::parse("clickhouse+https://ch.example/d")
            .unwrap()
            .base
            .starts_with("https://ch.example:8443"));
        assert!(ChConn::parse("clickhouse://ch.example:8443/d")
            .unwrap()
            .base
            .starts_with("https://"));
    }

    #[test]
    fn base_type_strips_wrappers_and_tz() {
        assert_eq!(ch_base_type("Nullable(Int64)"), "Int64");
        assert_eq!(ch_base_type("LowCardinality(String)"), "String");
        assert_eq!(ch_base_type("LowCardinality(Nullable(String))"), "String");
        assert_eq!(ch_base_type("Bool"), ch_base_type("UInt8"));
        assert_eq!(ch_base_type("DateTime64(6, 'UTC')"), "DateTime64(6)");
        assert_eq!(ch_base_type("Nullable(DateTime64(6))"), "DateTime64(6)");
        assert_eq!(ch_base_type("DateTime('Europe/Vilnius')"), "DateTime");
        assert_eq!(ch_base_type("Decimal(38, 9)"), "Decimal(38, 9)");
        // precision differences must NOT be smoothed over
        assert_ne!(ch_base_type("DateTime64(3)"), ch_base_type("DateTime64(6)"));
        assert_ne!(ch_base_type("Int32"), ch_base_type("Int64"));
    }

    /// N12: each table of a run takes its own order_by entry, by the name
    /// it was given or its bare name; the rest keep the run-wide one.
    #[test]
    fn a_table_takes_its_own_order_by() {
        let ddl = ChDdl {
            order_by: Some("id".into()),
            order_by_per_table: [
                ("public.b".to_string(), "k".to_string()),
                ("c".into(), "x, y".into()),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        assert_eq!(
            ddl.clone().for_table("public.b").order_by.as_deref(),
            Some("k")
        );
        assert_eq!(
            ddl.clone().for_table("sales.c").order_by.as_deref(),
            Some("x, y")
        );
        assert_eq!(ddl.for_table("a").order_by.as_deref(), Some("id"));
    }

    #[test]
    fn ddl_validates_engine_family_and_shape() {
        let ok = |e: &str| ChDdl {
            engine: Some(e.into()),
            ..Default::default()
        };
        assert!(ok("MergeTree").validate().is_ok());
        assert!(ok("ReplacingMergeTree(ins_dt)").validate().is_ok());
        assert!(ok(
            "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/db/t', '{replica}', v)"
        )
        .validate()
        .is_ok());
        assert!(ok("Log").validate().is_err());
        assert!(ok("MergeTree; DROP TABLE x").validate().is_err());
        let bad_ob = ChDdl {
            order_by: Some("id; DROP".into()),
            ..Default::default()
        };
        assert!(bad_ob.validate().is_err());
        // on_cluster without a Replicated engine = table everywhere, data nowhere
        let lonely = ChDdl {
            engine: Some("ReplacingMergeTree(v)".into()),
            on_cluster: Some("prod".into()),
            ..Default::default()
        };
        assert!(lonely.validate().is_err());
        let clustered = ChDdl {
            engine: Some("ReplicatedReplacingMergeTree(v)".into()),
            on_cluster: Some("prod".into()),
            ..Default::default()
        };
        assert!(clustered.validate().is_ok());
        // path-less Replicated without on_cluster can't get a unique zk path
        let pathless = ChDdl {
            engine: Some("ReplicatedReplacingMergeTree(v)".into()),
            ..Default::default()
        };
        assert!(pathless.validate().is_err());
        let explicit = ChDdl {
            engine: Some(
                "ReplicatedReplacingMergeTree('/clickhouse/tables/{shard}/db/t', '{replica}', v)"
                    .into(),
            ),
            ..Default::default()
        };
        assert!(explicit.validate().is_ok());
        assert!(explicit.has_explicit_zk_path());
        assert!(!pathless.has_explicit_zk_path());
        // clause smuggling: escape the (order_by) wrapper / trail the engine args
        let smuggle_ob = ChDdl {
            order_by: Some("id) ENGINE = Memory --".into()),
            ..Default::default()
        };
        assert!(smuggle_ob.validate().is_err()); // char whitelist kills '-', '='
        let unbalanced = ChDdl {
            order_by: Some("id) PARTITION BY (d".into()),
            ..Default::default()
        };
        assert!(unbalanced.validate().is_err());
        let trailing = ChDdl {
            engine: Some("ReplacingMergeTree(v) TTL d + 1".into()),
            ..Default::default()
        };
        assert!(trailing.validate().is_err());
        let bare_trailing = ChDdl {
            engine: Some("MergeTree PARTITION BY d".into()),
            ..Default::default()
        };
        assert!(bare_trailing.validate().is_err());
        let nested_ok = ChDdl {
            engine: Some("SummingMergeTree((a, b))".into()),
            ..Default::default()
        };
        assert!(nested_ok.validate().is_ok());
    }

    #[test]
    fn a_backtick_quoted_key_is_one_identifier() {
        let ddl = ChDdl {
            order_by: Some("`user$id`, `número`, `a\\`b`, plain".into()),
            ..Default::default()
        };
        ddl.validate().expect("quoted names are legal in order_by");
        let ids = ddl.referenced_idents();
        for want in ["user$id", "número", "a`b", "plain"] {
            assert!(ids.contains(want), "{want} not in {ids:?}");
        }
        for bad in ["`open", "a$b", "`x`) SETTINGS y=1 --"] {
            let ddl = ChDdl {
                order_by: Some(bad.into()),
                ..Default::default()
            };
            assert!(ddl.validate().is_err(), "{bad} was accepted");
        }
    }

    #[test]
    fn ddl_referenced_idents_skip_quoted_spans() {
        let ddl = ChDdl {
            engine: Some(
                "ReplicatedReplacingMergeTree('/clickhouse/tables/raw_account', '{replica}', ins_dt)"
                    .into(),
            ),
            order_by: Some("client_id, id".into()),
            ..Default::default()
        };
        let ids = ddl.referenced_idents();
        assert!(ids.contains("ins_dt"));
        assert!(ids.contains("client_id"));
        assert!(ids.contains("id"));
        // the zk path and macro live in quotes — never treated as columns
        assert!(!ids.contains("raw_account"));
        assert!(!ids.contains("replica"));
    }

    #[test]
    fn nullability_follows_the_inner_nullable() {
        assert!(ch_wrapped_nullable("Nullable(String)"));
        assert!(ch_wrapped_nullable("LowCardinality(Nullable(String))"));
        assert!(!ch_wrapped_nullable("LowCardinality(String)"));
        assert!(!ch_wrapped_nullable("Int64"));
    }

    #[test]
    fn explicit_tz_is_extracted() {
        assert_eq!(
            ch_explicit_tz("DateTime64(6, 'Europe/Vilnius')").as_deref(),
            Some("Europe/Vilnius")
        );
        assert_eq!(
            ch_explicit_tz("DateTime64(6, 'UTC')").as_deref(),
            Some("UTC")
        );
        assert_eq!(
            ch_explicit_tz("Nullable(DateTime('America/New_York'))").as_deref(),
            Some("America/New_York")
        );
        assert_eq!(ch_explicit_tz("DateTime64(6)"), None);
        assert_eq!(ch_explicit_tz("Int64"), None);
    }

    #[test]
    fn ch_types_for_deliveries_match_the_old_maps() {
        assert_eq!(
            ch_type_of(&Delivered::Int {
                bytes: 8,
                unsigned: true
            }),
            "UInt64"
        );
        assert_eq!(ch_type_of(&Delivered::Bool), "UInt8");
        assert_eq!(
            ch_type_of(&Delivered::Decimal { p: 18, s: 4 }),
            "Decimal(18, 4)"
        );
        assert_eq!(
            ch_type_of(&Delivered::DateTime { utc: true }),
            "DateTime64(6, 'UTC')"
        );
        assert_eq!(
            ch_type_of(&Delivered::DateTime { utc: false }),
            "DateTime64(6)"
        );
        assert_eq!(ch_type_of(&Delivered::Date), "Date32");
        assert_eq!(ch_type_of(&Delivered::Uuid), "UUID");
        assert_eq!(ch_type_of(&Delivered::Json), "String");
    }
}

#[cfg(test)]
mod state_mode_tests {
    use super::*;

    /// A bootstrapped append is recorded as the replace it ran as, never as
    /// a merge ClickHouse refuses to run.
    #[test]
    fn a_bootstrap_is_recorded_as_replace_not_merge() {
        assert_eq!(state_mode_label(Mode::Append), "append");
        assert_eq!(state_mode_label(Mode::Replace), "replace");
    }

    /// Minimal HTTP responder for ClickHouse `finalize_inner` unit tests.
    async fn spawn_mock_ch<F>(handler: F) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>)
    where
        F: Fn(&str) -> (u16, String) + Send + Sync + 'static,
    {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen_bg = seen.clone();
        let handler = std::sync::Arc::new(handler);
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let seen_c = seen_bg.clone();
                let h = handler.clone();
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
                    let (code, resp_body) = h(&body);
                    let status = if code == 200 { "200 OK" } else { "500 Internal Server Error" };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                        resp_body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (format!("clickhouse://127.0.0.1:{}/testdb", addr.port()), seen)
    }

    fn make_test_sink(url: &str, ddl: ChDdl, publish_empty: bool) -> ChSink {
        let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "pg://host/db");
        let mut s = ChSink::connect(url, "empty_tbl", ddl, &run).unwrap();
        s.publish_empty = publish_empty;
        s.plan_ddl = "`id` Int64, `note` Nullable(String)".into();
        s.staging_order_by = "(`id`)".into();
        s
    }

    fn state_mode_rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn publish_empty_publishes_missing_plain_target_atomically() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        state_mode_rt().block_on(async {
            let (url, seen) = spawn_mock_ch(|sql| {
                if sql.contains("FROM system.tables") {
                    (200, "0\n".into())
                } else {
                    (200, String::new())
                }
            })
            .await;
            let s = make_test_sink(&url, ChDdl::default(), true);
            s.finalize_inner(0, Mode::Replace).await.unwrap();
            let sqls = seen.lock().unwrap().clone();
            assert!(
                sqls.iter()
                    .any(|q| q.starts_with("RENAME TABLE ") && q.contains(" TO `empty_tbl`")),
                "expected atomic RENAME TABLE for absent empty target, got: {sqls:?}"
            );
            assert!(
                !sqls.iter().any(|q| q.contains("EXCHANGE TABLES")),
                "must use atomic RENAME instead of EXCHANGE, got: {sqls:?}"
            );
        });
    }

    #[test]
    fn publish_empty_publishes_missing_custom_engine_without_attach_and_drops_staging() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        state_mode_rt().block_on(async {
            let (url, seen) = spawn_mock_ch(|sql| {
                if sql.contains("FROM system.tables") {
                    (200, "0\n".into())
                } else {
                    (200, String::new())
                }
            })
            .await;
            let ddl = ChDdl {
                engine: Some("ReplacingMergeTree(_apitap_ver, _apitap_deleted)".into()),
                ..Default::default()
            };
            let s = make_test_sink(&url, ddl, true);
            s.finalize_inner(0, Mode::Replace).await.unwrap();
            let sqls = seen.lock().unwrap().clone();
            assert!(
                sqls.iter().any(|q| q.starts_with("CREATE TABLE `empty_tbl`")
                    && !q.contains("IF NOT EXISTS")
                    && q.contains("ReplacingMergeTree(_apitap_ver, _apitap_deleted)")),
                "expected atomic CREATE TABLE with custom engine, got: {sqls:?}"
            );
            assert!(
                !sqls.iter().any(|q| q.contains("ATTACH PARTITION")),
                "0-row publish must not run ATTACH PARTITION, got: {sqls:?}"
            );
            assert!(
                sqls.iter()
                    .any(|q| q.starts_with("DROP TABLE IF EXISTS `empty_tbl_")
                        && q.contains("__apitap_staging`")),
                "expected staging cleanup after custom-engine create, got: {sqls:?}"
            );
        });
    }

    #[test]
    fn publish_empty_on_cluster_syncs_replicas_before_rename() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        state_mode_rt().block_on(async {
            let (url, seen) = spawn_mock_ch(|sql| {
                if sql.contains("FROM system.tables") {
                    (200, "0\n".into())
                } else {
                    (200, String::new())
                }
            })
            .await;
            let ddl = ChDdl {
                on_cluster: Some("prod_cluster".into()),
                engine: Some("ReplicatedMergeTree".into()),
                ..Default::default()
            };
            let s = make_test_sink(&url, ddl, true);
            s.finalize_inner(0, Mode::Replace).await.unwrap();
            let sqls = seen.lock().unwrap().clone();
            let sync_idx = sqls
                .iter()
                .position(|q| q.starts_with("SYSTEM SYNC REPLICA ON CLUSTER `prod_cluster`"));
            let rename_idx = sqls.iter().position(|q| {
                q.starts_with("RENAME TABLE ") && q.contains("ON CLUSTER `prod_cluster`")
            });
            assert!(
                matches!((sync_idx, rename_idx), (Some(a), Some(b)) if a < b),
                "expected cluster replica sync before ON CLUSTER RENAME, got: {sqls:?}"
            );
        });
    }

    #[test]
    fn publish_empty_keeps_zero_row_guard_when_target_exists_or_probe_fails() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        state_mode_rt().block_on(async {
            for (label, resp) in [("exists", (200, "1\n")), ("probe_err", (500, "boom"))] {
                let resp_owned = (resp.0, resp.1.to_string());
                let (url, seen) = spawn_mock_ch(move |sql| {
                    if sql.contains("FROM system.tables") {
                        resp_owned.clone()
                    } else {
                        (200, String::new())
                    }
                })
                .await;
                let s = make_test_sink(&url, ChDdl::default(), true);
                s.finalize_inner(0, Mode::Replace).await.unwrap();
                let sqls = seen.lock().unwrap().clone();
                assert!(
                    sqls.iter()
                        .any(|q| q.starts_with("DROP TABLE IF EXISTS `empty_tbl_")
                            && q.contains("__apitap_staging`")),
                    "{label}: expected staging drop, got: {sqls:?}"
                );
                assert!(
                    !sqls.iter().any(|q| q.starts_with("RENAME TABLE")
                        || q.starts_with("CREATE TABLE")
                        || q.contains("EXCHANGE TABLES")
                        || q.starts_with("DELETE FROM")),
                    "{label}: must not touch existing destination, got: {sqls:?}"
                );
            }
        });
    }

    #[test]
    fn full_load_and_append_never_publish_empty() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        state_mode_rt().block_on(async {
            for (publish_empty, mode) in [(false, Mode::Replace), (true, Mode::Append)] {
                let (url, seen) = spawn_mock_ch(|_| (200, String::new())).await;
                let s = make_test_sink(&url, ChDdl::default(), publish_empty);
                s.finalize_inner(0, mode).await.unwrap();
                let sqls = seen.lock().unwrap().clone();
                assert_eq!(sqls.len(), 1, "expected only staging drop, got: {sqls:?}");
                assert!(
                    sqls[0].starts_with("DROP TABLE IF EXISTS `empty_tbl_")
                        && sqls[0].contains("__apitap_staging`"),
                    "got: {sqls:?}"
                );
            }
        });
    }

    #[test]
    fn ch_raw_loader_live_cdc_completes_on_exit_while_bulk_aborts() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            crate::shutdown::request_process_exit();

            // Mock server 1: live CDC server that reads until chunk terminator,
            // sleeps briefly, then replies 200 OK.
            let listener_ok = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port_ok = listener_ok.local_addr().unwrap().port();
            let srv_ok = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener_ok.accept().await {
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut chunk = [0u8; 4096];
                        loop {
                            let n = match sock.read(&mut chunk).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => n,
                            };
                            buf.extend_from_slice(&chunk[..n]);
                            if buf.windows(7).any(|w| w == b"\r\n0\r\n\r\n")
                                || buf.windows(9).any(|w| w == b"\r\n\r\n0\r\n\r\n")
                            {
                                break;
                            }
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                        let _ = sock
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                            )
                            .await;
                    });
                }
            });

            let ch = ChConn::parse(&format!("clickhouse://127.0.0.1:{port_ok}/testdb")).unwrap();
            let target = RawHttpTarget {
                connect_host: "127.0.0.1".into(),
                port: port_ok,
                host_header: format!("127.0.0.1:{port_ok}"),
            };
            let mut live = ChOwnedRbStream::Raw(
                ChRawLoader::open_with_settings(
                    &ch,
                    &target,
                    "INSERT INTO t FORMAT RowBinary",
                    &[],
                    false,
                )
                .await
                .unwrap(),
            );
            live.send_slice(b"abc").await.expect("live CDC send must finish during exit");
            live.finish().await.expect("live CDC finish must complete during exit");

            if max_body_bytes() == 0 && ch.raw_http_target().is_some() {
                let mut stream = ch
                    .open_owned_rb_streamer("INSERT INTO t FORMAT RowBinary", &[])
                    .await
                    .unwrap();
                assert!(
                    matches!(&stream, ChOwnedRbStream::Raw(r) if !r.abort_on_exit),
                    "open_owned_rb_streamer must disable abort_on_exit for live CDC"
                );
                stream.send_slice(b"xyz").await.unwrap();
                stream.finish().await.unwrap();
            }

            // Mock server 2: stalled server for bulk ChRawLoader (abort_on_exit = true).
            let listener_stall = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port_stall = listener_stall.local_addr().unwrap().port();
            let srv_stall = tokio::spawn(async move {
                if let Ok((_sock, _)) = listener_stall.accept().await {
                    std::future::pending::<()>().await;
                }
            });

            let ch2 = ChConn::parse(&format!("clickhouse://127.0.0.1:{port_stall}/testdb")).unwrap();
            let target2 = RawHttpTarget {
                connect_host: "127.0.0.1".into(),
                port: port_stall,
                host_header: format!("127.0.0.1:{port_stall}"),
            };
            let mut bulk = ChRawLoader::open(&ch2, &target2, "INSERT INTO t FORMAT RowBinary")
                .await
                .unwrap();
            let t0 = std::time::Instant::now();
            let res = async {
                bulk.send_slice(b"abc").await?;
                bulk.finish().await
            }
            .await;
            let err = res.expect_err("bulk ChRawLoader must abort promptly on process exit");
            assert_eq!(
                err.to_string(),
                crate::pipeline::bootstrap_exit_error().to_string(),
                "expected bootstrap exit error, got: {err}"
            );
            assert!(
                t0.elapsed() < std::time::Duration::from_millis(500),
                "bulk ChRawLoader abort took {:?}",
                t0.elapsed()
            );

            srv_ok.abort();
            srv_stall.abort();
        });
    }

    #[test]
    fn ch_discard_drops_staging_near_exit_budget_and_skips_unused_new() {
        use crate::sink::Sink as _;
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (url, seen) = spawn_mock_ch(|_| (200, String::new())).await;
            let s = make_test_sink(&url, ChDdl::default(), false);
            crate::shutdown::request_process_exit();
            // Even when 7.1s of the 7.5s budget has elapsed, discard() must still
            // attempt DROP TABLE IF EXISTS <staging> via the 2s fallback floor
            // instead of skipping with a 0ms cliff.
            crate::shutdown::set_process_exit_at_for_test(
                std::time::Instant::now() - std::time::Duration::from_millis(7100),
            );
            s.discard().await.unwrap();
            let sqls = seen.lock().unwrap().clone();
            assert_eq!(sqls.len(), 1, "plain sink should only drop staging on exit: {sqls:?}");
            assert!(
                sqls[0].starts_with("DROP TABLE IF EXISTS `empty_tbl_")
                    && sqls[0].contains("__apitap_staging`"),
                "expected staging DROP, got: {sqls:?}"
            );
        });
    }

    #[test]
    fn ch_http_loader_aborts_stalled_finish_within_budget_on_exit() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let srv = tokio::spawn(async move {
                if let Ok((_sock, _)) = listener.accept().await {
                    std::future::pending::<()>().await;
                }
            });
            let ch = ChConn::parse(&format!("clickhouse://127.0.0.1:{port}/testdb")).unwrap();
            let mut loader = ChHttpLoader::open_with_cap(
                ch,
                "INSERT INTO t FORMAT RowBinary".into(),
                0,
            );
            loader.send(vec![1, 2, 3, 4]).await.unwrap();
            tokio::spawn(async {
                tokio::time::sleep(std::time::Duration::from_millis(40)).await;
                crate::shutdown::request_process_exit();
            });
            let t0 = std::time::Instant::now();
            let err = loader
                .finish()
                .await
                .expect_err("stalled ChHttpLoader::finish must abort on process exit");
            assert_eq!(
                err.to_string(),
                crate::pipeline::bootstrap_exit_error().to_string(),
                "expected bootstrap exit error, got: {err}"
            );
            assert!(
                t0.elapsed() < std::time::Duration::from_secs(3),
                "ChHttpLoader::finish abort took {:?}",
                t0.elapsed()
            );
            srv.abort();
        });
    }

    /// Minimal HTTP/1.1 chunked-insert mock server for B355 tests: counts TCP
    /// connections and records each decoded chunked INSERT request body.
    async fn spawn_chunked_insert_mock() -> (
        u16,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
        std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let connects = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bodies: std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>> =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let c2 = connects.clone();
        let b2 = bodies.clone();
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                c2.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let bodies = b2.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 4096];
                    // Read HTTP headers
                    let hdr_end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos + 4;
                        }
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    };
                    // Decode HTTP/1.1 chunked body
                    let mut cursor = hdr_end;
                    let mut decoded = Vec::new();
                    loop {
                        let line_end = loop {
                            if let Some(rel) = buf[cursor..].windows(2).position(|w| w == b"\r\n") {
                                break cursor + rel;
                            }
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        };
                        let size_str = std::str::from_utf8(&buf[cursor..line_end])
                            .unwrap_or("")
                            .split(';')
                            .next()
                            .unwrap_or("")
                            .trim();
                        let chunk_len = usize::from_str_radix(size_str, 16).unwrap_or(0);
                        cursor = line_end + 2;
                        if chunk_len == 0 {
                            // Wait for trailing CRLF
                            while buf.len() < cursor + 2 {
                                match sock.read(&mut tmp).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                }
                            }
                            break;
                        }
                        while buf.len() < cursor + chunk_len + 2 {
                            match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                            }
                        }
                        decoded.extend_from_slice(&buf[cursor..cursor + chunk_len]);
                        cursor += chunk_len + 2;
                    }
                    bodies.lock().unwrap().push(decoded);
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                });
            }
        });
        (port, connects, bodies, srv)
    }

    #[test]
    fn b355_deferred_open_zero_rows_and_delayed_first_chunk_raw_and_http() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (port, connects, bodies, srv) = spawn_chunked_insert_mock().await;
            let ch = ChConn::parse(&format!("clickhouse://127.0.0.1:{port}/testdb")).unwrap();
            let target = RawHttpTarget {
                connect_host: "127.0.0.1".into(),
                port,
                host_header: format!("127.0.0.1:{port}"),
            };

            // 1. 0-row finish opens ZERO INSERT connections for BOTH ChRawLoader and ChHttpLoader.
            let raw_empty = ChRawLoader::open_with_idle_split(
                &ch,
                &target,
                "INSERT INTO staging_t FORMAT RowBinary",
                std::time::Duration::from_millis(60),
            )
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            assert_eq!(raw_empty.finish().await.unwrap(), 0);
            assert_eq!(
                connects.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "0-row ChRawLoader must not open any TCP connection"
            );

            let http_empty = ChHttpLoader::open_with_cap_and_idle(
                ch.clone(),
                "INSERT INTO staging_t FORMAT RowBinary".into(),
                0,
                std::time::Duration::from_millis(60),
            );
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            assert_eq!(http_empty.finish().await.unwrap(), 0);
            assert_eq!(
                connects.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "0-row ChHttpLoader must not open any HTTP connection"
            );

            // 2. Delayed first chunk: ZERO connections before first send, 1 after.
            let mut raw_delayed = ChRawLoader::open_with_idle_split(
                &ch,
                &target,
                "INSERT INTO staging_t FORMAT RowBinary",
                std::time::Duration::from_millis(200),
            )
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 0);
            raw_delayed.send(b"raw_first".to_vec()).await.unwrap();
            assert_eq!(raw_delayed.finish().await.unwrap(), 0);
            assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 1);

            let mut http_delayed = ChHttpLoader::open_with_cap_and_idle(
                ch,
                "INSERT INTO staging_t FORMAT RowBinary".into(),
                0,
                std::time::Duration::from_millis(200),
            );
            tokio::time::sleep(std::time::Duration::from_millis(40)).await;
            assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 1);
            http_delayed.send(b"http_first".to_vec()).await.unwrap();
            assert_eq!(http_delayed.finish().await.unwrap(), 0);
            assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 2);
            assert_eq!(
                *bodies.lock().unwrap(),
                vec![b"raw_first".to_vec(), b"http_first".to_vec()]
            );

            srv.abort();
        });
    }

    #[test]
    fn b355_proactive_mid_stream_idle_split_raw_and_http() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (port, connects, bodies, srv) = spawn_chunked_insert_mock().await;
            let ch = ChConn::parse(&format!("clickhouse://127.0.0.1:{port}/testdb")).unwrap();
            let target = RawHttpTarget {
                connect_host: "127.0.0.1".into(),
                port,
                host_header: format!("127.0.0.1:{port}"),
            };

            // Verify production constant is 20s.
            assert_eq!(CH_INSERT_IDLE_SPLIT_SECS, 20);

            let wait_for_bodies = |expected_len: usize,
                                   bodies: &std::sync::Arc<std::sync::Mutex<Vec<Vec<u8>>>>| {
                let bodies = bodies.clone();
                async move {
                    let deadline =
                        tokio::time::Instant::now() + std::time::Duration::from_millis(800);
                    while bodies.lock().unwrap().len() < expected_len
                        && tokio::time::Instant::now() < deadline
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                    }
                }
            };

            // A. ChRawLoader proactive mid-stream idle split (3 slow-trickle chunks).
            let mut raw = ChRawLoader::open_with_idle_split(
                &ch,
                &target,
                "INSERT INTO staging_t FORMAT RowBinary",
                std::time::Duration::from_millis(60),
            )
            .unwrap();
            raw.send(b"raw_chunk_1".to_vec()).await.unwrap();
            // Wait past the 60ms idle split WITHOUT calling send/finish: the writer
            // task must PROACTIVELY commit chunk 1 before chunk 2 ever arrives.
            wait_for_bodies(1, &bodies).await;
            assert_eq!(
                bodies.lock().unwrap().as_slice(),
                &[b"raw_chunk_1".to_vec()],
                "ChRawLoader must proactively finish chunk 1 during idle stall"
            );
            raw.send(b"raw_chunk_2".to_vec()).await.unwrap();
            wait_for_bodies(2, &bodies).await;
            assert_eq!(
                bodies.lock().unwrap().as_slice(),
                &[b"raw_chunk_1".to_vec(), b"raw_chunk_2".to_vec()],
                "ChRawLoader must proactively finish chunk 2 during second idle stall"
            );
            raw.send(b"raw_chunk_3".to_vec()).await.unwrap();
            assert_eq!(raw.finish().await.unwrap(), 0);
            assert_eq!(
                bodies.lock().unwrap().as_slice(),
                &[
                    b"raw_chunk_1".to_vec(),
                    b"raw_chunk_2".to_vec(),
                    b"raw_chunk_3".to_vec(),
                ]
            );
            assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 3);

            // B. ChHttpLoader proactive mid-stream idle split.
            bodies.lock().unwrap().clear();
            let mut http = ChHttpLoader::open_with_cap_and_idle(
                ch,
                "INSERT INTO staging_t FORMAT RowBinary".into(),
                0,
                std::time::Duration::from_millis(60),
            );
            http.send(b"http_chunk_1".to_vec()).await.unwrap();
            wait_for_bodies(1, &bodies).await;
            assert_eq!(
                bodies.lock().unwrap().as_slice(),
                &[b"http_chunk_1".to_vec()],
                "ChHttpLoader must proactively finish chunk 1 during idle stall"
            );
            http.send(b"http_chunk_2".to_vec()).await.unwrap();
            assert_eq!(http.finish().await.unwrap(), 0);
            assert_eq!(
                bodies.lock().unwrap().as_slice(),
                &[b"http_chunk_1".to_vec(), b"http_chunk_2".to_vec()]
            );
            assert_eq!(connects.load(std::sync::atomic::Ordering::SeqCst), 5);

            srv.abort();
        });
    }

    #[test]
    fn b357_clickhouse_all_null_cursor_refusal_literal_bsn_and_legacy_state_row() {
        use crate::sink::Sink as _;

        // Pure parser checks: SQL NULL ("0") vs literal "\N" ("1\t\N") vs normal values.
        assert_eq!(parse_max_cursor_raw("0\n").unwrap(), None);
        assert_eq!(parse_max_cursor_raw("1\t\\N\n").unwrap(), Some("\\N".into()));
        assert_eq!(parse_max_cursor_raw("1\t42\n").unwrap(), Some("42".into()));
        assert_eq!(parse_max_cursor_raw("1\t x \n").unwrap(), Some(" x ".into()));

        // Legacy "\N" cursor-lane row in `_apitap_state` is stripped BEFORE cursor_watermark
        // checks cursor_col, while CDC rows and normal cursor rows are preserved.
        let legacy_row = state_row_of("\\\\N\told_cur\tappend\n").unwrap();
        assert_eq!(
            legacy_row.as_ref().and_then(|r| r.watermark.as_deref()),
            Some("\\N")
        );
        assert!(strip_legacy_null_ch_state_row(legacy_row).is_none());
        let normal_row = state_row_of("123\told_cur\tappend\n").unwrap();
        assert!(strip_legacy_null_ch_state_row(normal_row).is_some());
        let cdc_row = state_row_of("\\\\N\t_lsn\tlog_based\n").unwrap();
        assert!(strip_legacy_null_ch_state_row(cdc_row).is_some());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            #[derive(Clone)]
            struct ChB357Mock {
                state_body: String,
                dest_count: u64,
                max_by_col: std::collections::HashMap<String, String>,
                sibling_count: u64,
            }
            let st = std::sync::Arc::new(std::sync::Mutex::new(ChB357Mock {
                state_body: String::new(),
                dest_count: 5,
                max_by_col: std::collections::HashMap::from([
                    ("null_cur".into(), "0\n".into()),
                    ("lit_bsn".into(), "1\t\\N\n".into()),
                    ("id".into(), "1\t99\n".into()),
                ]),
                sibling_count: 0,
            }));
            let st_srv = st.clone();
            let (url, seen) = spawn_mock_ch(move |sql| {
                let snap = st_srv.lock().unwrap().clone();
                if sql.contains("FROM system.tables") && sql.contains("SELECT count()") {
                    (200, "1\n".into())
                } else if sql.contains("FROM system.columns") {
                    (200, "id\tInt64\nnull_cur\tNullable(Int64)\nlit_bsn\tString\n".into())
                } else if sql.contains("FROM system.tables") {
                    (200, "\tid\tid\tMergeTree\tMergeTree ORDER BY id\n".into())
                } else if sql.contains("SELECT watermark, cursor_col, mode FROM `_apitap_state`") {
                    (200, snap.state_body)
                } else if sql.contains("FROM `_apitap_state` FINAL") && sql.contains("SELECT count()") {
                    (200, format!("{}\n", snap.sibling_count))
                } else if sql.contains("isNull(max(") {
                    if sql.contains("`null_cur`") {
                        (200, snap.max_by_col["null_cur"].clone())
                    } else if sql.contains("`lit_bsn`") {
                        (200, snap.max_by_col["lit_bsn"].clone())
                    } else {
                        (200, snap.max_by_col["id"].clone())
                    }
                } else if sql.contains("SELECT count() FROM ") {
                    (200, format!("{}\n", snap.dest_count))
                } else {
                    (200, String::new())
                }
            })
            .await;

            let mk_plan = |cursor: &str| crate::plan::TablePlan {
                engine: "postgres",
                cols: vec![
                    crate::plan::ColumnPlan {
                        name: "id".into(),
                        nullable: false,
                        int_pk: true,
                        native_ddl: Some("bigint".into()),
                        udt: "int8".into(),
                        precision: None,
                        scale: None,
                        base: None,
                    },
                    crate::plan::ColumnPlan {
                        name: "null_cur".into(),
                        nullable: true,
                        int_pk: false,
                        native_ddl: Some("bigint".into()),
                        udt: "int8".into(),
                        precision: None,
                        scale: None,
                        base: None,
                    },
                    crate::plan::ColumnPlan {
                        name: "lit_bsn".into(),
                        nullable: false,
                        int_pk: false,
                        native_ddl: Some("text".into()),
                        udt: "text".into(),
                        precision: None,
                        scale: None,
                        base: None,
                    },
                ],
                cursor: Some(cursor.into()),
                pk_cols: vec!["id".into()],
                cursor_col: None,
                pg_rel: None,
            };

            // 1. Nullable all-NULL non-empty table -> null_cursor_refusal.
            {
                let mut s = make_test_sink(&url, ChDdl::default(), false);
                let mut plan = mk_plan("null_cur");
                let err = s
                    .dest_state(&mut plan, crate::Mode::Append, "null_cur", "src1")
                    .await
                    .unwrap_err();
                let expected =
                    crate::sink::postgres::null_cursor_refusal("empty_tbl", "null_cur").to_string();
                assert_eq!(err.to_string(), expected);
            }

            // 2. Literal String "\N" is preserved as Some("\\N"), NOT treated as NULL.
            {
                let mut s = make_test_sink(&url, ChDdl::default(), false);
                let mut plan = mk_plan("lit_bsn");
                let ds = s
                    .dest_state(&mut plan, crate::Mode::Append, "lit_bsn", "src1")
                    .await
                    .unwrap();
                assert_eq!(ds.watermark.as_deref(), Some("\\N"));
            }

            // 3. Legacy "\N" state row for `null_cur` in `_apitap_state`:
            //    (a) on `null_cur` -> treated as absent -> null_cursor_refusal (does not win as text "\N").
            //    (b) switching cursor to `id` -> succeeds cleanly without "the state row tracks cursor 'null_cur'"!
            {
                st.lock().unwrap().state_body = "\\\\N\tnull_cur\tappend\n".into();
                let mut s_same = make_test_sink(&url, ChDdl::default(), false);
                let mut plan_same = mk_plan("null_cur");
                let err = s_same
                    .dest_state(&mut plan_same, crate::Mode::Append, "null_cur", "src1")
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("NULL 'null_cur'"), "{err}");

                let mut s_switch = make_test_sink(&url, ChDdl::default(), false);
                let mut plan_switch = mk_plan("id");
                let ds = s_switch
                    .dest_state(&mut plan_switch, crate::Mode::Append, "id", "src1")
                    .await
                    .unwrap();
                assert_eq!(ds.watermark.as_deref(), Some("99"));
            }

            // 4. Empty table still full-reads (watermark = None) even with legacy state row.
            {
                st.lock().unwrap().dest_count = 0;
                let mut s = make_test_sink(&url, ChDdl::default(), false);
                let mut plan = mk_plan("null_cur");
                let ds = s
                    .dest_state(&mut plan, crate::Mode::Append, "null_cur", "src1")
                    .await
                    .unwrap();
                assert!(ds.exists && ds.watermark.is_none());
            }

            // 5. finalize() staged_wm: when staging's max(null_cur) is SQL NULL ("0"),
            //    write_state MUST NOT insert into `_apitap_state`.
            {
                seen.lock().unwrap().clear();
                let mut s = make_test_sink(&url, ChDdl::default(), false);
                s.cursor_col = Some("null_cur".into());
                s.source_id = Some("src1".into());
                s.mode_str = "append";
                s.finalize(5, crate::Mode::Append).await.unwrap();
                let sqls = seen.lock().unwrap().clone();
                assert!(
                    sqls.iter().any(|q| q.contains("isNull(max(`null_cur`))")),
                    "finalize must use isNull(max(...)): {sqls:?}"
                );
                assert!(
                    !sqls.iter().any(|q| q.contains("INSERT INTO `_apitap_state`")),
                    "all-NULL staged_wm must skip write_state: {sqls:?}"
                );
            }
        });
    }
}
