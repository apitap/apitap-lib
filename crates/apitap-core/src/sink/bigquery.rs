//! Google BigQuery destination. REST only — no gRPC — so it rides the same
//! reqwest stack as everything else.
//!
//! Ingest path (chosen for wall-clock, measured priorities: upload bandwidth is
//! the wall from a datacenter box, load-job execution parallelizes across jobs):
//!   - the source's TabSeparated lane is transcoded in-flight to gzipped NDJSON
//!     (explicit schema — nothing is inferred; NULL fields are omitted, so sparse
//!     rows shrink; gzip flattens NDJSON's key overhead),
//!   - each worker streams into ONE resumable-upload load job (constant memory,
//!     N workers = N parallel load jobs = far under BigQuery's 1,500 loads per
//!     table per day even at hourly schedules),
//!   - jobs land in a staging table; finalize moves the whole thing with a COPY
//!     job — atomic, metadata-only, free — `WRITE_TRUNCATE` for replace,
//!     `WRITE_APPEND` for append.
//!
//! Streaming `insertAll` is avoided on purpose: it bills per byte, and rows sit
//! in the streaming buffer where DML/copies can't see them. Load and copy jobs
//! are free.
//!
//! Auth: a service-account key (JSON key file) is exchanged for a ~1h OAuth2
//! access token via the JWT-bearer grant (RS256). The private key never leaves
//! the process. Incremental state lives in `<dataset>._apitap_state`, APPENDED
//! as one row per run right after the copy job commits (load jobs only — DML is
//! rejected on sandbox projects); readers resolve the newest row per key, and a
//! state read that finds the history bloated deletes the rows a newer row of
//! their own key supersedes (see `compact_state`). The watermark is
//! `greatest(state, data)`, so a crash between the two costs a bounded
//! re-read, never a skip.

use crate::error::{Error, Result};
use crate::pipe;
use crate::plan::{wm_max, wm_pick};
use crate::plan::{Delivered, DestState, Lane, TablePlan, WireFormat};
use crate::sink::Loader;
use crate::wire::bqparquet::{RowGroup, SEND_THRESHOLD};
use crate::Mode;
use serde_json::{json, Value};
use std::sync::Arc;

const BQ_BASE: &str = "https://bigquery.googleapis.com/bigquery/v2";
const BQ_UPLOAD: &str = "https://bigquery.googleapis.com/upload/bigquery/v2";
const BQ_SCOPE: &str = "https://www.googleapis.com/auth/bigquery";
/// Resumable-upload chunks must be 256 KiB multiples (Google's contract);
/// 8 MiB per PUT amortizes round-trips without holding much gzip output.
const UPLOAD_ALIGN: usize = 256 * 1024;
const _: () = assert!(SEND_THRESHOLD % UPLOAD_ALIGN == 0);
/// Rotate to a NEW load job once a file reaches this many COMPRESSED bytes —
/// but only if ROTATE_SECS have also passed: BigQuery allows ~5 metadata
/// updates per 10s PER TABLE, and a fast worker sealing a 12 MiB file every
/// second tripped rateLimitExceeded at 10M rows. The byte floor keeps files
/// worth parsing; the time gate caps the per-staging job rate at ~2/10s; the
/// hard cap bounds the last file's single-threaded parse tail (gzip isn't
/// splittable — modest files parallelize server-side and their jobs poll in
/// the background while the next file streams).
const ROTATE_BYTES: u64 = 12 * 1024 * 1024;
const ROTATE_SECS: u64 = 6;
const ROTATE_HARD_BYTES: u64 = 96 * 1024 * 1024;
const STATE_TABLE: &str = "_apitap_state";
pub(crate) const SOURCE_REL_TABLE: &str = "_apitap_source_rel";

/// Strip any dataset/schema prefix so `_apitap_source_rel` keys match across
/// `dest_table` spellings (`ds.orders` vs `orders`).
fn bare_table(dest_table: &str) -> &str {
    dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t)
}

/// The `_apitap_source_rel` schema (B339): append-only, written via load jobs
/// (0 MiB billed, never `insertAll`), read via free `tables.get` +
/// `tabledata.list` with SQL fallback only past row/page caps or exact
/// microsecond ties.
fn source_rel_schema_fields() -> Value {
    json!([
        {"name": "dest_table", "type": "STRING", "mode": "REQUIRED"},
        {"name": "source_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "relid", "type": "INT64", "mode": "NULLABLE"},
        {"name": "synced_at", "type": "TIMESTAMP", "mode": "REQUIRED"},
    ])
}

/// Parse a BigQuery TIMESTAMP cell from `tabledata.list`
/// (`formatOptions.useInt64Timestamp=true` returns integer epoch microseconds;
/// RFC3339 and float-seconds strings are accepted as fallbacks).
fn parse_bq_timestamp_us(s: &str) -> Option<i64> {
    let t = s.trim();
    if let Ok(us) = t.parse::<i64>() {
        return Some(us);
    }
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(t) {
        return dt
            .timestamp()
            .checked_mul(1_000_000)?
            .checked_add(i64::from(dt.timestamp_subsec_micros()));
    }
    let secs = t.parse::<f64>().ok()?;
    if !secs.is_finite() {
        return None;
    }
    let us = (secs * 1_000_000.0).round();
    if us < i64::MIN as f64 || us > i64::MAX as f64 {
        return None;
    }
    Some(us as i64)
}

fn datetime_to_bq_us(dt: chrono::DateTime<chrono::Utc>) -> i64 {
    dt.timestamp()
        .saturating_mul(1_000_000)
        .saturating_add(i64::from(dt.timestamp_subsec_micros()))
}

fn format_bq_timestamp_us(us: i64) -> Result<String> {
    chrono::DateTime::<chrono::Utc>::from_timestamp_micros(us)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string())
        .ok_or_else(|| Error::Transfer(format!("bigquery timestamp out of range: {us}")))
}

fn compute_source_rel_barrier_ts_us(
    server_now: chrono::DateTime<chrono::Utc>,
    max_active_oid_ts_us: i64,
) -> i64 {
    datetime_to_bq_us(server_now)
        .saturating_sub(1_000)
        .max(max_active_oid_ts_us.saturating_add(1))
}

enum ResolveSourceRels {
    Resolved(std::collections::HashMap<(String, String), u32>),
    Ambiguous,
}

enum ResolveSourceRelsWithTs {
    Resolved(std::collections::HashMap<(String, String), (u32, i64)>),
    Ambiguous,
}

/// Resolve append-only `_apitap_source_rel` rows per `(bare(dest_table), source_id)`:
/// keep only the newest non-`*` row strictly newer than the table's latest `*`
/// replace barrier, along with its `synced_at` epoch-microsecond timestamp.
/// Returns `Ambiguous` on an exact microsecond tie between different `relid`
/// values so the caller falls back to SQL `QUALIFY`.
fn resolve_source_rels_rows_with_ts(
    rows: &[(String, String, Option<u32>, i64)],
) -> ResolveSourceRelsWithTs {
    use std::collections::HashMap;
    let mut barriers: HashMap<&str, i64> = HashMap::new();
    for (dt, sid, _, ts) in rows {
        if sid == "*" {
            let b = bare_table(dt);
            barriers
                .entry(b)
                .and_modify(|cur| *cur = (*cur).max(*ts))
                .or_insert(*ts);
        }
    }
    let mut best: HashMap<(String, String), (i64, u32)> = HashMap::new();
    for (dt, sid, relid, ts) in rows {
        if sid == "*" {
            continue;
        }
        let Some(oid) = *relid else {
            continue;
        };
        let b = bare_table(dt);
        if barriers.get(b).is_some_and(|&bts| *ts <= bts) {
            continue;
        }
        let key = (b.to_string(), sid.clone());
        match best.get_mut(&key) {
            None => {
                best.insert(key, (*ts, oid));
            }
            Some((best_ts, best_oid)) => {
                if *ts > *best_ts {
                    *best_ts = *ts;
                    *best_oid = oid;
                } else if *ts == *best_ts && *best_oid != oid {
                    return ResolveSourceRelsWithTs::Ambiguous;
                }
            }
        }
    }
    ResolveSourceRelsWithTs::Resolved(
        best.into_iter()
            .map(|(k, (ts, oid))| (k, (oid, ts)))
            .collect(),
    )
}

fn resolve_source_rels_rows(rows: &[(String, String, Option<u32>, i64)]) -> ResolveSourceRels {
    match resolve_source_rels_rows_with_ts(rows) {
        ResolveSourceRelsWithTs::Resolved(m) => {
            ResolveSourceRels::Resolved(m.into_iter().map(|(k, (oid, _))| (k, oid)).collect())
        }
        ResolveSourceRelsWithTs::Ambiguous => ResolveSourceRels::Ambiguous,
    }
}

/// The lock table's schema. BigQuery has no zero-column table, and nothing ever
/// reads this one — only the table's NAME is the message.
fn lock_schema_fields() -> Value {
    serde_json::json!([{ "name": "t", "type": "INT64" }])
}

/// The `_apitap_state` schema, defined ONCE: the bulk sink and the CDC lane
/// both create the table from it, and a second, drifted copy of these fields
/// would let one lane create a table the other cannot write.
fn state_schema_fields() -> Value {
    json!([
        {"name": "dest_table", "type": "STRING", "mode": "REQUIRED"},
        {"name": "source_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "cursor_col", "type": "STRING", "mode": "NULLABLE"},
        {"name": "watermark", "type": "STRING", "mode": "NULLABLE"},
        {"name": "mode", "type": "STRING", "mode": "NULLABLE"},
        {"name": "last_rows", "type": "INT64", "mode": "NULLABLE"},
        {"name": "synced_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ])
}

// Service-account auth lives in crate::gcp (shared with the Sheets source).
use crate::gcp::GcpAuth;

// ============================================================================
// Connection: project/dataset + bearer-authenticated REST helpers
// ============================================================================

#[derive(Clone)]
pub(crate) struct BqConn {
    client: reqwest::Client,
    /// Auto-refreshing GCP OAuth2 provider (service-account JSON or Cloud Run /
    /// GCE Metadata Server ADC).
    gcp_auth: GcpAuth,
    pub project: String,
    pub dataset: String,
    location: Option<String>,
    /// Where this connection's jobs run: `location` when the URL names one,
    /// else the dataset's own, asked once (see `job_location`).
    job_loc: Arc<tokio::sync::OnceCell<String>>,
    /// The project refused a DML statement (a sandbox / free-tier project):
    /// state rows go back to load jobs for the rest of this connection (D19).
    dml_refused: Arc<std::sync::atomic::AtomicBool>,
    #[cfg(test)]
    test_base: Option<String>,
}

/// Vet one BigQuery identifier before it is pasted between backticks.
///
/// Every DDL and DML statement in this lane is assembled as text, and the
/// only thing standing between a column name and the rest of the script is a
/// pair of backticks. BigQuery has no escape for a backtick INSIDE a quoted
/// identifier — unlike Postgres or MySQL, doubling it does not work — so a
/// name containing one cannot be rendered at all, and pretending otherwise
/// would produce a statement that means something different from the name it
/// came from. Control characters are refused for the same reason: a newline
/// inside an identifier turns one statement into two on a screen, which is a
/// review hazard even when the parser copes.
///
/// The names normally come from a source catalog, so this fires on a genuinely
/// strange table rather than on hostile input — but the cost of being wrong is
/// a statement that does something other than what it reads, so it is checked
/// rather than assumed.
pub(crate) fn bq_ident(kind: &str, name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::InvalidInput(format!("bigquery: empty {kind} name")));
    }
    // BigQuery's own ceiling is 300 characters for a table and 1024 for a
    // column; one bound covers both without inventing a limit of its own.
    if name.len() > 1024 {
        return Err(Error::InvalidInput(format!(
            "bigquery: {kind} name is {} characters, past BigQuery's limit",
            name.len()
        )));
    }
    if let Some(bad) = name
        .chars()
        .find(|c| *c == '`' || *c == '\\' || c.is_control())
    {
        return Err(Error::InvalidInput(format!(
            "bigquery: {kind} name {name:?} contains {bad:?}, which cannot be \
             written inside a BigQuery quoted identifier — BigQuery has no \
             escape for it. Rename the {kind} at the source, or exclude it."
        )));
    }
    Ok(())
}

impl BqConn {
    /// `bigquery://<project>/<dataset>?credentials=/path/key.json[&location=EU]`;
    /// without `credentials` the `GOOGLE_APPLICATION_CREDENTIALS` env var is used.
    pub(crate) async fn parse(url: &str) -> Result<Self> {
        let u =
            reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("bigquery url", url, e))?;
        let project = u
            .host_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidInput(
                    "bigquery url needs a project: bigquery://<project>/<dataset>".into(),
                )
            })?
            .to_string();
        let mut segments = u.path().trim_matches('/').split('/');
        let dataset = segments
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidInput(
                    "bigquery url needs a dataset: bigquery://<project>/<dataset>".into(),
                )
            })?
            .to_string();
        if segments.next().is_some() {
            return Err(Error::InvalidInput(
                "bigquery url has extra path segments after the dataset — use \
                 bigquery://<project>/<dataset> and pass the table via dest_table"
                    .into(),
            ));
        }
        // Both halves are pasted into every fully-qualified name this
        // connection builds; vet them where they enter, once.
        bq_ident("project", &project)?;
        bq_ident("dataset", &dataset)?;
        let mut credentials_path = None;
        let mut location = None;
        for (k, v) in u.query_pairs() {
            match k.as_ref() {
                "credentials" => credentials_path = Some(v.to_string()),
                "location" => location = Some(v.to_string()),
                other => {
                    return Err(Error::InvalidInput(format!(
                    "unknown bigquery url parameter '{other}' (supported: credentials, location)"
                )))
                }
            }
        }
        let client = crate::http::client();
        let gcp_auth =
            GcpAuth::resolve(client.clone(), credentials_path, BQ_SCOPE, "bigquery").await?;
        Ok(Self {
            client,
            gcp_auth,
            project,
            dataset,
            location,
            job_loc: Arc::new(tokio::sync::OnceCell::new()),
            dml_refused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            #[cfg(test)]
            test_base: None,
        })
    }

    fn api_base(&self) -> &str {
        #[cfg(test)]
        if let Some(base) = &self.test_base {
            return base.as_str();
        }
        BQ_BASE
    }

    fn upload_base(&self) -> &str {
        #[cfg(test)]
        if let Some(base) = &self.test_base {
            return base.as_str();
        }
        BQ_UPLOAD
    }

    #[cfg(test)]
    pub(crate) fn mock_for_test(
        base: String,
        project: &str,
        dataset: &str,
        location: Option<String>,
    ) -> Self {
        Self {
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap(),
            gcp_auth: GcpAuth::for_test("test-token"),
            project: project.to_string(),
            dataset: dataset.to_string(),
            location,
            job_loc: Arc::new(tokio::sync::OnceCell::new()),
            dml_refused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            test_base: Some(base),
        }
    }

    /// Test-only constructor identical to [`Self::mock_for_test`] except it
    /// binds the real per-scope `http::SHARED` `reqwest::Client` (via
    /// [`crate::http::client_cached_for_test`]) so B393 tests exercise real
    /// `BqDest` CDC HTTP traffic over the production scoped connection cache.
    #[cfg(test)]
    pub(crate) fn mock_for_test_with_cached_http(
        base: String,
        project: &str,
        dataset: &str,
        location: Option<String>,
    ) -> Self {
        Self {
            client: crate::http::client_cached_for_test(),
            gcp_auth: GcpAuth::for_test("test-token"),
            project: project.to_string(),
            dataset: dataset.to_string(),
            location,
            job_loc: Arc::new(tokio::sync::OnceCell::new()),
            dml_refused: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            test_base: Some(base),
        }
    }

    /// The current bearer token, auto-refreshed ahead of expiry so a long
    /// transfer never hits a mid-flight 401.
    async fn bearer(&self) -> Result<String> {
        self.gcp_auth.bearer().await
    }

    async fn api(
        &self,
        method: reqwest::Method,
        url: String,
        body: Option<&Value>,
    ) -> Result<Value> {
        let mut req = self
            .client
            .request(method.clone(), &url)
            .bearer_auth(self.bearer().await?);
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = req.send().await.map_err(|e| {
            Error::Transfer(format!("bigquery {method} {url}: {}", crate::http::why(e)))
        })?;
        let status = resp.status();
        let text = body_text(resp, &format!("{method} {url}")).await?;
        if !status.is_success() {
            return Err(Error::Transfer(format!(
                "bigquery {status} on {url}: {}",
                text.trim()
            )));
        }
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text)
            .map_err(|e| Error::Transfer(format!("bigquery response parse: {e}")))
    }

    /// Like [`api`], but a 404 becomes `Ok(None)` (probe / idempotent-delete calls).
    async fn api_opt(
        &self,
        method: reqwest::Method,
        url: String,
        body: Option<&Value>,
    ) -> Result<Option<Value>> {
        match self.api(method, url, body).await {
            Ok(v) => Ok(Some(v)),
            Err(Error::Transfer(m)) if m.contains("404 Not Found") => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn table_url(&self, table: &str) -> String {
        format!(
            "{}/projects/{}/datasets/{}/tables/{table}",
            self.api_base(),
            self.project,
            self.dataset
        )
    }

    pub(crate) async fn table_get(&self, table: &str) -> Result<Option<Value>> {
        self.api_opt(reqwest::Method::GET, self.table_url(table), None)
            .await
    }

    pub(crate) async fn table_delete(&self, table: &str) -> Result<()> {
        self.api_opt(reqwest::Method::DELETE, self.table_url(table), None)
            .await
            .map(|_| ())
    }

    pub(crate) async fn table_create(&self, table: &str, fields: &Value) -> Result<()> {
        let body = json!({
            "tableReference": {
                "projectId": self.project, "datasetId": self.dataset, "tableId": table
            },
            "schema": { "fields": fields },
        });
        self.api(
            reqwest::Method::POST,
            format!(
                "{}/projects/{}/datasets/{}/tables",
                self.api_base(),
                self.project,
                self.dataset
            ),
            Some(&body),
        )
        .await
        .map(|_| ())
    }

    /// Table ids in the dataset starting with ANY prefix in `prefixes`, fetched
    /// in a single paginated scan (BigQuery's tables.list has no prefix filter).
    pub(crate) async fn tables_matching_prefixes(&self, prefixes: &[String]) -> Result<Vec<String>> {
        if prefixes.is_empty() {
            return Ok(Vec::new());
        }
        // Follow every page: '_' sorts AFTER digits, so in a dataset full of
        // date-sharded tables a leftover staging is GUARANTEED off page one —
        // and a missed leftover would get appended into by the next run.
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        // Bounded, and a token that repeats is refused: an endpoint (or a
        // proxy) that always answered a token looped forever. The token is
        // percent-encoded; it went into the query raw (P2, T16).
        for _page in 0..100_000u32 {
            let mut url = format!(
                "{}/projects/{}/datasets/{}/tables?maxResults=1000",
                self.api_base(),
                self.project,
                self.dataset
            );
            if let Some(t) = &token {
                url.push_str(&format!("&pageToken={}", crate::sink::s3::enc_seg(t)));
            }
            let Some(v) = self.api_opt(reqwest::Method::GET, url, None).await? else {
                return Ok(out);
            };
            if let Some(ts) = v["tables"].as_array() {
                out.extend(
                    ts.iter()
                        .filter_map(|t| t["tableReference"]["tableId"].as_str())
                        .filter(|id| prefixes.iter().any(|p| id.starts_with(p.as_str())))
                        .map(str::to_string),
                );
            }
            match v["nextPageToken"].as_str() {
                Some(t) if token.as_deref() == Some(t) => {
                    return Err(Error::Transfer(format!(
                        "bigquery table listing: the next page token repeats ({t})"
                    )))
                }
                Some(t) => token = Some(t.to_string()),
                None => return Ok(out),
            }
        }
        Err(Error::Transfer(
            "bigquery table listing: still paging after 100000 pages".into(),
        ))
    }

    /// Table ids in the dataset starting with `prefix`.
    #[allow(dead_code)]
    pub(crate) async fn tables_with_prefix(&self, prefix: &str) -> Result<Vec<String>> {
        self.tables_matching_prefixes(&[prefix.to_string()]).await
    }

    pub(crate) async fn ensure_dataset(&self) -> Result<()> {
        let url = format!(
            "{}/projects/{}/datasets/{}",
            self.api_base(),
            self.project,
            self.dataset
        );
        match self.api_opt(reqwest::Method::GET, url.clone(), None).await {
            Ok(Some(v)) => {
                if let Some(loc) = v["location"].as_str() {
                    let _ = self.job_loc.set(loc.to_string());
                }
                Ok(())
            }
            Ok(None) => {
                let mut body = json!({
                    "datasetReference": {"projectId": self.project, "datasetId": self.dataset},
                });
                if let Some(loc) = &self.location {
                    body["location"] = json!(loc);
                }
                match self
                    .api(
                        reqwest::Method::POST,
                        format!("{}/projects/{}/datasets", self.api_base(), self.project),
                        Some(&body),
                    )
                    .await
                {
                    Ok(v) => {
                        if let Some(loc) = v["location"].as_str() {
                            let _ = self.job_loc.set(loc.to_string());
                        }
                        Ok(())
                    }
                    Err(Error::Transfer(m)) if is_conflict(&m) => {
                        if let Ok(Some(v)) = self.api_opt(reqwest::Method::GET, url, None).await {
                            if let Some(loc) = v["location"].as_str() {
                                let _ = self.job_loc.set(loc.to_string());
                            }
                        }
                        Ok(())
                    }
                    Err(e) => Err(e),
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Run a standard-SQL query and return rows as text cells (None = NULL).
    ///
    /// Every page (D3). jobs.query and getQueryResults answer at most ~10 MB
    /// per response; past that the answer is jobComplete=true, a pageToken and
    /// SOME of the rows. A changelog window's masked readback is routinely
    /// past it, and a first-page-only reader made every key beyond the page
    /// look absent — "the window is torn" on every run. The pages are followed
    /// to the end and the count is checked against totalRows, so an answer cut
    /// short is an error, never a smaller result.
    async fn query(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        let loc = self.job_location_opt().await?;
        let body = query_body(sql, loc.as_deref());
        let mut v = self
            .api(
                reqwest::Method::POST,
                format!("{}/projects/{}/queries", self.api_base(), self.project),
                Some(&body),
            )
            .await?;
        let job_id = v["jobReference"]["jobId"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        let resp_loc = v["jobReference"]["location"]
            .as_str()
            .map(str::to_string)
            .or(loc);
        let results = |token: Option<&str>| {
            let mut url = format!(
                "{}/projects/{}/queries/{}?timeoutMs=60000",
                self.api_base(),
                self.project,
                crate::sink::s3::enc_seg(&job_id),
            );
            if let Some(l) = resp_loc.as_deref() {
                url.push_str(&format!("&location={}", crate::sink::s3::enc_seg(l)));
            }
            if let Some(t) = token {
                url.push_str(&format!("&pageToken={}", crate::sink::s3::enc_seg(t)));
            }
            url
        };
        // Each getQueryResults long-polls up to 60 s; a query that is still
        // running after five of them is not one of this crate's reads.
        let mut waits = 0;
        while v["jobComplete"].as_bool() != Some(true) {
            waits += 1;
            if waits > 5 || job_id.is_empty() {
                return Err(Error::Transfer(format!(
                    "bigquery query did not complete in time: {sql}"
                )));
            }
            v = self
                .api(reqwest::Method::GET, results(None), None)
                .await?;
        }
        let total = v["totalRows"].as_str().and_then(|s| s.parse::<usize>().ok());
        let mut rows = rows_of(&v);
        let mut token = v["pageToken"].as_str().map(str::to_string);
        while let Some(t) = token {
            let page = self
                .api(reqwest::Method::GET, results(Some(&t)), None)
                .await?;
            let more = rows_of(&page);
            token = page["pageToken"].as_str().map(str::to_string);
            if more.is_empty() && token.is_some() {
                return Err(Error::Transfer(format!(
                    "bigquery query result: an empty page with another page after it: {sql}"
                )));
            }
            rows.extend(more);
        }
        if let Some(total) = total {
            if rows.len() != total {
                return Err(Error::Transfer(format!(
                    "bigquery query result cut short: {} of {total} rows read: {sql}",
                    rows.len()
                )));
            }
        }
        Ok(rows)
    }

    /// Append bulk state rows to `_apitap_state` (D19), as ONE DML INSERT.
    ///
    /// Each was its own load job, and every table of a dataset writes its
    /// state into this one table: BigQuery allows 1,500 table modifications
    /// per table per day and five metadata updates per ten seconds, so 70
    /// tables synced hourly (or 6 every five minutes) ran out by the
    /// evening, and many tables finishing together exhausted the retries —
    /// each time AFTER the copy job had committed the data. DML statements
    /// do not count toward the daily modifications, and are not held to the
    /// five-per-ten-seconds rate (BigQuery quotas page). The INSERT is one
    /// statement, so a barrier and its state row still commit together.
    ///
    /// A sandbox project refuses DML; there the rows go as a load job, as
    /// before, and the refusal is remembered for the rest of the connection.
    pub(crate) async fn append_state(&self, ndjson: Vec<u8>) -> Result<()> {
        use std::sync::atomic::Ordering;
        if !self.dml_refused.load(Ordering::Relaxed) {
            match self.cdc_script(&state_insert_sql(&self.state_fq(), &ndjson)?).await {
                Ok(()) => return Ok(()),
                Err(Error::Transfer(m)) if dml_unavailable(&m) => {
                    self.dml_refused.store(true, Ordering::Relaxed);
                    crate::progress::note(
                        "_apitap_state: this project refuses DML (sandbox / no billing) — \
                         state rows are written with load jobs, which count toward \
                         BigQuery's 1,500 table modifications per day",
                    );
                }
                Err(e) => return Err(e),
            }
        }
        self.load_rows(STATE_TABLE, ndjson).await
    }

    /// Load a handful of NDJSON rows into `table` with one multipart load job.
    /// Free-tier safe: the state machinery must never need DML (sandbox projects
    /// reject it), so state rows are APPENDED and readers take the newest.
    async fn load_rows(&self, table: &str, ndjson: Vec<u8>) -> Result<()> {
        // BigQuery rate-limits table update operations (5 per 10 s per table),
        // and its own guidance for that class is to retry with backoff. This
        // path keeps its payload, so a failed job is simply run again — no
        // partial state to reason about, because a load job that fails writes
        // nothing.
        let mut attempt = 0u32;
        #[cfg(test)]
        const LOAD_ROWS_BACKOFF_MS: u64 = 1;
        #[cfg(not(test))]
        const LOAD_ROWS_BACKOFF_MS: u64 = 400;
        loop {
            match self.load_rows_once(table, &ndjson).await {
                Ok(()) => return Ok(()),
                Err(Error::Transfer(m)) if attempt < 5 && retryable(&m) => {
                    attempt += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(
                        LOAD_ROWS_BACKOFF_MS << attempt,
                    ))
                    .await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn load_rows_once(&self, table: &str, ndjson: &[u8]) -> Result<()> {
        let loc = self.job_location_opt().await?;
        let load = json!({
            "destinationTable": {
                "projectId": self.project, "datasetId": self.dataset,
                "tableId": table,
            },
            "sourceFormat": "NEWLINE_DELIMITED_JSON",
            "writeDisposition": "WRITE_APPEND",
            "maxBadRecords": 0,
        });
        let config = match loc.as_deref() {
            Some(l) => json!({
                "jobReference": {
                    "projectId": self.project,
                    "jobId": fresh_job_id(),
                    "location": l,
                },
                "configuration": { "load": load },
            }),
            None => json!({
                "configuration": { "load": load },
            }),
        };
        let boundary = "apitap_state_boundary";
        let mut body = Vec::new();
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Type: application/json; charset=UTF-8\r\n\r\n");
        body.extend_from_slice(config.to_string().as_bytes());
        body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
        body.extend_from_slice(ndjson);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let url = format!(
            "{}/projects/{}/jobs?uploadType=multipart",
            self.upload_base(),
            self.project
        );
        let resp = self
            .client
            .post(&url)
            .bearer_auth(self.bearer().await?)
            .header(
                "Content-Type",
                format!("multipart/related; boundary={boundary}"),
            )
            .body(body)
            .send()
            .await
            .map_err(|e| {
                Error::Transfer(format!("bigquery state load: {}", crate::http::why(e)))
            })?;
        let status = resp.status();
        let text = body_text(resp, "state load").await?;
        if !status.is_success() {
            return Err(Error::Transfer(format!(
                "bigquery state load {status}: {}",
                text.trim()
            )));
        }
        let v: Value = serde_json::from_str(&text)
            .map_err(|e| Error::Transfer(format!("bigquery state load response: {e}")))?;
        let job_id = v["jobReference"]["jobId"]
            .as_str()
            .ok_or_else(|| Error::Transfer("bigquery state load missing jobId".into()))?
            .to_string();
        let resp_loc = v["jobReference"]["location"]
            .as_str()
            .map(str::to_string)
            .or(loc);
        self.poll_job(&job_id, resp_loc.as_deref()).await.map(|_| ())
    }

    /// Poll a load/copy job to DONE; adaptive backoff (dense early — small jobs
    /// finish in seconds; cheap 2s cadence after).
    async fn poll_job(&self, job_id: &str, location: Option<&str>) -> Result<Value> {
        self.poll(job_id, location)
            .await
            .map_err(ScriptErr::into_error)
    }

    /// `poll_job`, saying WHERE it failed — which is what decides whether the
    /// job may be asked about again under its id (see `next_try`):
    ///   * the GET itself failed (`Transport`): the job's fate is unknown, and
    ///     it may well have committed;
    ///   * the job is DONE with an error (`Failed`): it committed nothing;
    ///   * 30 minutes and not DONE (`Failed`): not retried under any id — the
    ///     job may still commit, and a second one would run beside it.
    async fn poll(
        &self,
        job_id: &str,
        location: Option<&str>,
    ) -> std::result::Result<Value, ScriptErr> {
        let loc = location
            .map(|l| format!("?location={}", crate::sink::s3::enc_seg(l)))
            .unwrap_or_default();
        let url = format!(
            "{}/projects/{}/jobs/{job_id}{loc}",
            self.api_base(),
            self.project
        );
        for i in 0..916u32 {
            let v = self
                .api(reqwest::Method::GET, url.clone(), None)
                .await
                .map_err(ScriptErr::transport)?;
            if v["status"]["state"].as_str() == Some("DONE") {
                if let Some(err) = v["status"]["errorResult"].as_object() {
                    return Err(ScriptErr::Failed(format!(
                        "bigquery job {job_id} failed: {}",
                        serde_json::to_string(err).unwrap_or_default()
                    )));
                }
                return Ok(v);
            }
            let ms = match i {
                0..=7 => 100,
                8..=23 => 250,
                24..=55 => 500,
                _ => 2_000,
            };
            tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
        }
        // 30 minutes without DONE. The caller releases the run's fence on a
        // Failed, and an un-settled job that commits AFTER that release would
        // double-apply this window next to its successor (review round 2
        // R2-6). Cancel and SETTLE before reporting: a job that turns out
        // DONE is a SUCCESS (it finished before the cancel took — the cancel
        // of a completed job is a no-op), a DONE-with-error is the failure,
        // and anything unsettled is an UNKNOWN fate, never
        // committed-nothing.
        let _ = self
            .api(
                reqwest::Method::POST,
                format!(
                    "{}/projects/{}/jobs/{job_id}/cancel{loc}",
                    self.api_base(),
                    self.project
                ),
                Some(&serde_json::json!({})),
            )
            .await;
        for _ in 0..30 {
            let v = match self.api(reqwest::Method::GET, url.clone(), None).await {
                Ok(v) => v,
                Err(_) => break,
            };
            if v["status"]["state"].as_str() == Some("DONE") {
                if let Some(err) = v["status"]["errorResult"].as_object() {
                    return Err(ScriptErr::Failed(format!(
                        "bigquery job {job_id} failed (cancelled after 30 minutes): {}",
                        serde_json::to_string(err).unwrap_or_default()
                    )));
                }
                return Ok(v);
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        Err(ScriptErr::transport(Error::Transfer(deadline_msg(&job_id))))
    }

    /// The location every job of this connection is submitted under. A job
    /// submitted under a client id must name it: `jobs.get` finds a job only in
    /// its own location, and the 409 path below has to find the job its id
    /// already names. The URL's `location` when given, else the dataset's —
    /// one GET per connection (its clones share the answer).
    async fn job_location(&self) -> Result<String> {
        if let Some(l) = &self.location {
            return Ok(l.clone());
        }
        self.job_loc
            .get_or_try_init(|| async {
                let url = format!(
                    "{}/projects/{}/datasets/{}",
                    self.api_base(),
                    self.project,
                    self.dataset
                );
                let v = self.api(reqwest::Method::GET, url, None).await?;
                v["location"].as_str().map(str::to_string).ok_or_else(|| {
                    Error::Transfer(format!(
                        "bigquery dataset {}.{} reports no location",
                        self.project, self.dataset
                    ))
                })
            })
            .await
            .cloned()
    }

    /// Like [`job_location`], but falls back to `Ok(None)` when `GET /datasets/{ds}`
    /// is denied with HTTP 403 (`bigquery.datasets.get` missing), WITHOUT caching
    /// anything in `job_loc`. HTTP 404 and other errors propagate unchanged (and
    /// `OnceCell::get_or_try_init` never caches `Err`, so 404 never poisons `job_loc`).
    async fn job_location_opt(&self) -> Result<Option<String>> {
        match self.job_location().await {
            Ok(loc) => Ok(Some(loc)),
            Err(Error::Transfer(m)) if is_status(&m, 403) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Submit `sql` as one query job under `job_id` and poll it to DONE.
    ///
    /// The id is the client's, so asking again is safe: a POST whose answer
    /// was lost, or whose poll failed, is re-POSTed under the SAME id, and
    /// BigQuery answers 409 when the first one landed. That job is then
    /// adopted — polled, never run again — but only if it is this query: an
    /// id is 128 random bits, and a job under it with other text is not ours
    /// to report on (`adopt_existing`).
    async fn run_job(&self, sql: &str, job_id: &str) -> std::result::Result<Value, ScriptErr> {
        let loc = self.job_location().await.map_err(ScriptErr::transport)?;
        let body = script_body(sql, &self.project, job_id, &loc);
        let url = format!("{}/projects/{}/jobs", self.api_base(), self.project);
        match self.api(reqwest::Method::POST, url, Some(&body)).await {
            Ok(_) => {}
            Err(Error::Transfer(m)) if m.contains("bigquery 409 ") => {
                let job = self
                    .api(reqwest::Method::GET, self.job_url(job_id, &loc), None)
                    .await
                    .map_err(ScriptErr::transport)?;
                if !adopt_existing(&job, sql) {
                    return Err(ScriptErr::Failed(format!(
                        "bigquery job id {job_id} belongs to another query"
                    )));
                }
            }
            Err(e) => return Err(ScriptErr::transport(e)),
        }
        self.poll(job_id, Some(&loc)).await
    }

    fn job_url(&self, job_id: &str, location: &str) -> String {
        format!(
            "{}/projects/{}/jobs/{job_id}?location={}",
            self.api_base(),
            self.project,
            crate::sink::s3::enc_seg(location),
        )
    }

    // ── log_based (CDC) helpers ─────────────────────────────────────────────
    // The CDC apply path (crate::logbased::dest_bq) needs DML, which the bulk
    // sink deliberately avoids — so these live here, next to the auth/REST
    // plumbing they reuse, and are the only BigQuery surface dest_bq touches.

    /// `` `project.dataset.table` `` — a backtick-quoted fully-qualified name.
    ///
    /// Callers reach here only after [`bq_ident`] has vetted the parts (the
    /// URL parse checks project and dataset, the CDC builder checks table and
    /// column names), so the quoting below cannot be walked out of.
    pub(crate) fn fq(&self, table: &str) -> String {
        format!("`{}.{}.{table}`", self.project, self.dataset)
    }

    /// The state table, fully qualified.
    pub(crate) fn state_fq(&self) -> String {
        self.fq(STATE_TABLE)
    }

    /// The `_apitap_source_rel` table, fully qualified.
    pub(crate) fn source_rel_fq(&self) -> String {
        self.fq(SOURCE_REL_TABLE)
    }

    /// BigQuery's own clock (`SELECT CURRENT_TIMESTAMP()` — 0 bytes billed).
    /// State, replace-barrier, and `_apitap_source_rel` ordering must NEVER
    /// use the client's wall clock.
    pub(crate) async fn server_now(&self) -> Result<chrono::DateTime<chrono::Utc>> {
        let rows = self
            .query("SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', CURRENT_TIMESTAMP())")
            .await?;
        let txt = rows
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .flatten()
            .ok_or_else(|| Error::Transfer("bigquery CURRENT_TIMESTAMP returned nothing".into()))?;
        chrono::DateTime::parse_from_rfc3339(&txt)
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .map_err(|e| Error::Transfer(format!("bigquery CURRENT_TIMESTAMP parse: {e}")))
    }

    /// Free REST `tabledata.list` (0 MiB billed) with int64 microsecond
    /// timestamps for exact barrier comparisons.
    pub(crate) async fn tabledata_list(
        &self,
        table: &str,
        max_results: usize,
        page_token: Option<&str>,
    ) -> Result<Value> {
        let mut url = format!(
            "{}/projects/{}/datasets/{}/tables/{table}/data?maxResults={max_results}&formatOptions.useInt64Timestamp=true",
            self.api_base(),
            self.project,
            self.dataset
        );
        if let Some(tok) = page_token {
            url.push_str(&format!("&pageToken={}", crate::sink::s3::enc_seg(tok)));
        }
        self.api(reqwest::Method::GET, url, None).await
    }

    /// Read active `(bare(dest_table), source_id) -> relid` entries from
    /// `_apitap_source_rel` strictly after each table's latest `*` barrier.
    ///
    /// Steady-state cost: 0 MiB billed (`tables.get` + paginated
    /// `tabledata.list`). Returns `Ok(None)` only when the table (or dataset)
    /// returns 404; HTTP 403/429/5xx propagate as `Err`. Falls back to SQL
    /// `QUALIFY ROW_NUMBER()` only past 50,000 rows, past 10 pages, on an
    /// unparseable timestamp cell, or on an exact microsecond tie with
    /// conflicting `relid`s.
    pub(crate) async fn read_source_rels(
        &self,
    ) -> Result<Option<std::collections::HashMap<(String, String), u32>>> {
        Ok(self
            .read_source_rels_with_ts()
            .await?
            .map(|m| m.into_iter().map(|(k, (oid, _))| (k, oid)).collect()))
    }

    async fn read_source_rels_with_ts(
        &self,
    ) -> Result<Option<std::collections::HashMap<(String, String), (u32, i64)>>> {
        use std::collections::HashMap;
        const MAX_FREE_ROWS: u64 = 50_000;
        const PAGE_SIZE: usize = 10_000;
        const MAX_PAGES: usize = 10;

        let Some(meta) = self.table_get(SOURCE_REL_TABLE).await? else {
            return Ok(None);
        };
        let num_rows: u64 = meta["numRows"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        let mut use_sql_fallback = num_rows > MAX_FREE_ROWS;
        let mut parsed: Vec<(String, String, Option<u32>, i64)> = Vec::new();
        if !use_sql_fallback {
            let mut page_token: Option<String> = None;
            let mut pages = 0usize;
            loop {
                if pages >= MAX_PAGES {
                    use_sql_fallback = true;
                    break;
                }
                pages += 1;
                let v = self
                    .tabledata_list(SOURCE_REL_TABLE, PAGE_SIZE, page_token.as_deref())
                    .await?;
                if let Some(rows) = v["rows"].as_array() {
                    for row in rows {
                        let Some(cols) = row["f"].as_array() else {
                            return Err(Error::Transfer(
                                "bigquery _apitap_source_rel: malformed row without 'f'".into(),
                            ));
                        };
                        if cols.len() < 4 {
                            return Err(Error::Transfer(format!(
                                "bigquery _apitap_source_rel: expected 4 columns, got {}",
                                cols.len()
                            )));
                        }
                        let dt = cols[0]["v"]
                            .as_str()
                            .ok_or_else(|| {
                                Error::Transfer(
                                    "bigquery _apitap_source_rel: missing dest_table".into(),
                                )
                            })?
                            .to_string();
                        let sid = cols[1]["v"]
                            .as_str()
                            .ok_or_else(|| {
                                Error::Transfer(
                                    "bigquery _apitap_source_rel: missing source_id".into(),
                                )
                            })?
                            .to_string();
                        let relid = if cols[2]["v"].is_null() {
                            None
                        } else if let Some(s) = cols[2]["v"].as_str() {
                            Some(s.parse::<u32>().map_err(|_| {
                                Error::Transfer(format!(
                                    "bigquery _apitap_source_rel: invalid relid '{s}'"
                                ))
                            })?)
                        } else if let Some(n) = cols[2]["v"].as_u64() {
                            Some(u32::try_from(n).map_err(|_| {
                                Error::Transfer(format!(
                                    "bigquery _apitap_source_rel: relid out of range: {n}"
                                ))
                            })?)
                        } else {
                            return Err(Error::Transfer(
                                "bigquery _apitap_source_rel: unexpected relid type".into(),
                            ));
                        };
                        let ts_opt = cols[3]["v"]
                            .as_str()
                            .and_then(parse_bq_timestamp_us)
                            .or_else(|| cols[3]["v"].as_i64());
                        let Some(ts) = ts_opt else {
                            use_sql_fallback = true;
                            break;
                        };
                        parsed.push((dt, sid, relid, ts));
                    }
                }
                if use_sql_fallback {
                    break;
                }
                let next = v["pageToken"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                if next.is_some() && next == page_token {
                    use_sql_fallback = true;
                    break;
                }
                page_token = next;
                if page_token.is_none() {
                    break;
                }
            }
        }

        if !use_sql_fallback {
            if let ResolveSourceRelsWithTs::Resolved(map) = resolve_source_rels_rows_with_ts(&parsed)
            {
                return Ok(Some(map));
            }
        }

        let sql = format!(
            "WITH base AS ( \
               SELECT REGEXP_EXTRACT(dest_table, r'[^.]+$') AS dt, source_id, relid, synced_at \
               FROM {fq} \
             ), \
             barriers AS ( \
               SELECT dt, MAX(synced_at) AS barrier_ts \
               FROM base WHERE source_id = '*' GROUP BY dt \
             ) \
             SELECT b.dt, b.source_id, CAST(b.relid AS STRING), CAST(UNIX_MICROS(b.synced_at) AS STRING) \
             FROM base b \
             LEFT JOIN barriers r ON b.dt = r.dt \
             WHERE b.source_id != '*' AND b.relid IS NOT NULL \
               AND (r.barrier_ts IS NULL OR b.synced_at > r.barrier_ts) \
             QUALIFY ROW_NUMBER() OVER (PARTITION BY b.dt, b.source_id ORDER BY b.synced_at DESC) = 1",
            fq = self.source_rel_fq()
        );
        let rows = self.cdc_query(&sql).await?;
        let mut out = HashMap::new();
        for row in rows {
            let cell = |i: usize| row.get(i).cloned().flatten();
            if let (Some(dt), Some(sid), Some(oid_s)) = (cell(0), cell(1), cell(2)) {
                let oid = oid_s.parse::<u32>().map_err(|_| {
                    Error::Transfer(format!(
                        "bigquery _apitap_source_rel: invalid relid '{oid_s}'"
                    ))
                })?;
                let ts = cell(3)
                    .and_then(|s| parse_bq_timestamp_us(&s))
                    .unwrap_or(0);
                out.insert((bare_table(&dt).to_string(), sid), (oid, ts));
            }
        }
        Ok(Some(out))
    }

    /// Maximum `synced_at` (epoch microseconds) among active oid rows for
    /// `bare_table(dest_table)` in `_apitap_source_rel` strictly newer than its
    /// latest `*` barrier, or `Ok(None)` if `_apitap_source_rel` does not exist
    /// or holds no active oid row for this table. Propagates 403/429/5xx loudly.
    pub(crate) async fn active_source_rel_max_ts_us(&self, dest_table: &str) -> Result<Option<i64>> {
        let Some(map) = self.read_source_rels_with_ts().await? else {
            return Ok(None);
        };
        let target = bare_table(dest_table);
        Ok(map
            .iter()
            .filter(|((dt, _), _)| dt == target)
            .map(|(_, &(_, ts))| ts)
            .max())
    }

    /// Create `_apitap_source_rel` if missing, tolerating 409 Conflict races.
    pub(crate) async fn ensure_source_rel_table(&self) -> Result<()> {
        if self.table_get(SOURCE_REL_TABLE).await?.is_some() {
            return Ok(());
        }
        match self
            .table_create(SOURCE_REL_TABLE, &source_rel_schema_fields())
            .await
        {
            Ok(()) => Ok(()),
            Err(Error::Transfer(m)) if is_conflict(&m) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Append one batch of `_apitap_source_rel` entries at an already-fetched
    /// BigQuery epoch-microsecond timestamp via a single `WRITE_APPEND` load
    /// job (0 MiB billed, never `insertAll`, zero extra `server_now()` query).
    pub(crate) async fn write_source_rels_at_us(
        &self,
        entries: &[(String, String, Option<u32>)],
        ts_us: i64,
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let ts_str = format_bq_timestamp_us(ts_us)?;
        let mut ndjson = Vec::new();
        for (dt, sid, relid) in entries {
            let mut row = json!({
                "dest_table": bare_table(dt),
                "source_id": sid,
                "synced_at": ts_str,
            });
            if let Some(oid) = relid {
                row["relid"] = json!(i64::from(*oid));
            }
            ndjson.extend_from_slice(row.to_string().as_bytes());
            ndjson.push(b'\n');
        }
        self.load_rows(SOURCE_REL_TABLE, ndjson).await
    }

    /// Append one batch of `_apitap_source_rel` entries via a single
    /// `WRITE_APPEND` load job (0 MiB billed, never `insertAll`), stamped with
    /// BigQuery's own `CURRENT_TIMESTAMP()`. When `barrier_offset_us` is true
    /// (`Mode::Replace` `*` barriers), subtract 1 ms so any immediately
    /// following CDC adoption sorts strictly newer.
    pub(crate) async fn write_source_rels(
        &self,
        entries: &[(String, String, Option<u32>)],
        barrier_offset_us: bool,
    ) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let now = self.server_now().await?;
        let ts_us = if barrier_offset_us {
            datetime_to_bq_us(now).saturating_sub(1_000)
        } else {
            datetime_to_bq_us(now)
        };
        self.write_source_rels_at_us(entries, ts_us).await
    }

    pub(crate) async fn cdc_state_table_exists(&self) -> Result<bool> {
        Ok(self.table_get(STATE_TABLE).await?.is_some())
    }

    /// A read query (small results only): the barrier-aware state SELECT.
    pub(crate) async fn cdc_query(&self, sql: &str) -> Result<Vec<Vec<Option<String>>>> {
        self.query(sql).await
    }

    pub(crate) async fn cdc_ensure_state_table(&self) -> Result<()> {
        if self.table_get(STATE_TABLE).await?.is_some() {
            return Ok(());
        }
        match self.table_create(STATE_TABLE, &state_schema_fields()).await {
            Ok(()) => Ok(()),
            Err(Error::Transfer(m)) if is_conflict(&m) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// Rows in `_apitap_state` beyond which a state READ compacts the table.
    ///
    /// The append-only design (DML is rejected on sandbox projects, so every
    /// run APPENDS its row and readers resolve the newest per key) has an
    /// unbounded tail: a scheduled pipeline gains one row per run per table
    /// forever, and every read scans the whole history. 512 is deliberately
    /// lazy — at one row per run that is over a year of daily schedules and
    /// weeks of hourly ones, a scan of 512 tiny rows still costs nothing, and
    /// the compaction is one small DML statement — so triggering rarely beats
    /// triggering precisely, and the exact number is not load-bearing.
    const STATE_COMPACT_ROWS: u64 = 512;

    /// Opportunistic `_apitap_state` compaction, called from the state READ
    /// paths (both lanes) once the table has visibly bloated. Best-effort by
    /// contract: the read already has its answer, so nothing here may fail
    /// the run — an error is surfaced as a note and dropped, and the next
    /// read past the threshold simply tries again.
    pub(crate) async fn compact_state_if_bloated(&self) {
        if let Err(e) = self.compact_state().await {
            crate::progress::note(&format!(
                "_apitap_state compaction skipped (readers are unaffected; the next \
                 read retries): {e}"
            ));
        }
    }

    /// Delete the `_apitap_state` rows that a newer row of their own
    /// (dest_table, source_id) supersedes — and nothing else.
    ///
    /// Never a rewrite. The table is shared by every run that writes into the
    /// dataset: sibling drains commit their watermark rows into it inside
    /// their fenced scripts, bulk runs append theirs, and any of them may
    /// commit while this runs. 0.56.0 compacted by SELECTing the newest row
    /// per key and loading exactly those back with WRITE_TRUNCATE, which
    /// erased every row committed between the SELECT and the load — and for
    /// a Postgres-source drain that is not "one window replays": the drain
    /// has already confirmed that window to its slot, so its next run finds
    /// the watermark BEHIND the slot and refuses until someone clears state
    /// and re-bootstraps.
    ///
    /// A DELETE decides on its own snapshot and removes only the rows it saw
    /// superseded there. A row appended meanwhile is not in that snapshot,
    /// and BigQuery never lets an INSERT conflict with a DELETE, so it
    /// survives. A key's newest row is never matched (nothing of its key is
    /// newer in any snapshot that holds it), so every reader — newest row per
    /// key, after the newest `*` barrier — answers the same before and after,
    /// and two compactions racing cannot between them remove a key's last row.
    ///
    /// What it costs: it is DML, so a sandbox project refuses it; there the
    /// table keeps its history (one row per bulk run — a sandbox cannot run
    /// CDC, whose every apply is DML) and readers are unaffected. Outside a
    /// script, it can meet a transaction that also deletes state rows (the
    /// `Watermark::Clear` arm): BigQuery queues a standalone DML behind the
    /// transaction or cancels the transaction, and `cdc_script` retries it.
    async fn compact_state(&self) -> Result<()> {
        let Some(meta) = self.table_get(STATE_TABLE).await? else {
            return Ok(());
        };
        // numRows can lag a hair behind recent jobs; for a bloat threshold,
        // exact is not interesting.
        let rows: u64 = meta["numRows"]
            .as_str()
            .and_then(|n| n.parse().ok())
            .unwrap_or(0);
        if rows <= Self::STATE_COMPACT_ROWS {
            return Ok(());
        }
        let job = self.query_job(&compact_state_sql(&self.state_fq())).await?;
        let gone = job["statistics"]["query"]["numDmlAffectedRows"]
            .as_str()
            .unwrap_or("?");
        crate::progress::note(&format!(
            "_apitap_state compacted: {rows} rows, {gone} superseded row(s) deleted"
        ));
        Ok(())
    }

    /// Run a standard-SQL script (the CDC MERGE + watermark transaction) as one
    /// job, polled to DONE. Unlike [`query`], this never reports a false failure
    /// on a slow DML statement — it polls the job's real terminal state.
    ///
    /// Retries transient failures: BigQuery serializes DML per table, so a
    /// group's concurrent transactions racing on the shared `_apitap_state`
    /// table can abort with "concurrent update"; rate/backend errors are
    /// retryable too.
    ///
    /// A script runs AT MOST ONCE per attempt that could have committed. It
    /// is submitted under a client job id (`fresh_job_id`), and `next_try`
    /// decides, from where an attempt failed, whether the next one keeps it:
    /// a lost POST or a failed poll says nothing about the job, which may
    /// have committed its window, so the same id is asked again and the job
    /// is adopted (`run_job`). 0.56.0 let the server mint the id and re-POSTed
    /// the script on a 503 from the poll: a committed changelog window was
    /// appended a second time (audit §3.12). Only a job that finished with a
    /// retryable error, which committed nothing, is run again under a new id.
    ///
    /// Never retries a script that raised `LOST_MARK`: its own fence found the
    /// lease collected, which no retry can change, and "aborted" in the same
    /// message must not make it look transient.
    pub(crate) async fn cdc_script(&self, sql: &str) -> Result<()> {
        self.cdc_script_outcome(sql).await.map_err(|(e, _)| e)
    }

    /// `cdc_script`, saying whether a failure is DEFINITE: the job finished
    /// with an error (`true`), or its fate is unknown — a transport failure
    /// or a deadline, after which the script may still run (`false`).
    pub(crate) async fn cdc_script_outcome(
        &self,
        sql: &str,
    ) -> std::result::Result<(), (Error, bool)> {
        let mut id = fresh_job_id();
        let mut attempt = 0u32;
        loop {
            let e = match self.cdc_script_once(sql, &id).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            if script_error_class(e.message()) == ErrClass::Lost {
                return Err((crate::lease::no_longer_holds(&[]), true));
            }
            match next_try(&e, attempt) {
                Some(retry) => {
                    attempt += 1;
                    if retry == Retry::NewId {
                        id = fresh_job_id();
                    }
                    let ms = 200u64 << attempt; // 400, 800, 1600, 3200, 6400
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                }
                None => {
                    let definite = matches!(e, ScriptErr::Failed(_));
                    return Err((e.into_error(), definite));
                }
            }
        }
    }

    async fn cdc_script_once(&self, sql: &str, job_id: &str) -> std::result::Result<(), ScriptErr> {
        self.run_job(sql, job_id).await.map(|_| ())
    }

    /// One query job (a statement or a script), polled to DONE; the finished
    /// job's resource, whose statistics say what a DML statement changed.
    /// One attempt, under an id of its own.
    async fn query_job(&self, sql: &str) -> Result<Value> {
        self.run_job(sql, &fresh_job_id())
            .await
            .map_err(ScriptErr::into_error)
    }

    /// Load one CDC window's NDJSON into its staging table with WRITE_TRUNCATE
    /// (idempotent on replay) and CREATE_IF_NEEDED (heals a schema drift), then
    /// poll the load job. `fields` is the all-STRING staging schema.
    pub(crate) async fn cdc_load_ndjson(
        &self,
        table: &str,
        fields: &Value,
        ndjson: Vec<u8>,
    ) -> Result<()> {
        // As `load_rows`: the payload is here, a failed load job wrote
        // nothing, and WRITE_TRUNCATE makes a repeat identical to a first try.
        // It is still submitted under a client id and asked again under it
        // after a lost answer, like a script (`cdc_script`): not because a
        // second load could do harm, but so that one rule covers every job
        // this lane runs.
        let mut id = fresh_job_id();
        let mut attempt = 0u32;
        loop {
            let e = match self.cdc_load_ndjson_once(table, fields, &ndjson, &id).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            match next_try(&e, attempt) {
                Some(retry) => {
                    attempt += 1;
                    if retry == Retry::NewId {
                        id = fresh_job_id();
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(400u64 << attempt)).await;
                }
                None => return Err(e.into_error()),
            }
        }
    }

    async fn cdc_load_ndjson_once(
        &self,
        table: &str,
        fields: &Value,
        ndjson: &[u8],
        job_id: &str,
    ) -> std::result::Result<(), ScriptErr> {
        let loc = self.job_location().await.map_err(ScriptErr::transport)?;
        let config = json!({
            "jobReference": {"projectId": self.project, "jobId": job_id, "location": loc},
            "configuration": { "load": {
                "destinationTable": {
                    "projectId": self.project, "datasetId": self.dataset, "tableId": table,
                },
                "schema": {"fields": fields},
                "sourceFormat": "NEWLINE_DELIMITED_JSON",
                "createDisposition": "CREATE_IF_NEEDED",
                "writeDisposition": "WRITE_TRUNCATE",
                "maxBadRecords": 0,
            }}
        });
        let boundary = "apitap_cdc_boundary";
        let mut body = Vec::new();
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Type: application/json; charset=UTF-8\r\n\r\n");
        body.extend_from_slice(config.to_string().as_bytes());
        body.extend_from_slice(format!("\r\n--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Type: application/octet-stream\r\n\r\n");
        body.extend_from_slice(ndjson);
        body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
        let url = format!(
            "{}/projects/{}/jobs?uploadType=multipart",
            self.upload_base(),
            self.project
        );
        let resp = self
            .client
            .post(&url)
            .bearer_auth(self.bearer().await.map_err(ScriptErr::transport)?)
            .header(
                "Content-Type",
                format!("multipart/related; boundary={boundary}"),
            )
            .body(body)
            .send()
            .await
            .map_err(|e| {
                ScriptErr::Transport(format!(
                    "bigquery cdc staging load: {}",
                    crate::http::why(e)
                ))
            })?;
        let status = resp.status();
        let text = body_text(resp, "cdc staging load")
            .await
            .map_err(|e| ScriptErr::Transport(e.to_string()))?;
        if status == reqwest::StatusCode::CONFLICT {
            // The id already names a job: this load's earlier POST landed.
            // Adopted only if it loads this very table.
            let job = self
                .api(reqwest::Method::GET, self.job_url(job_id, &loc), None)
                .await
                .map_err(ScriptErr::transport)?;
            if !adopt_existing_load(&job, &self.project, &self.dataset, table) {
                return Err(ScriptErr::Failed(format!(
                    "bigquery job id {job_id} belongs to another job"
                )));
            }
        } else if !status.is_success() {
            return Err(ScriptErr::Transport(format!(
                "bigquery cdc staging load {status}: {}",
                text.trim()
            )));
        }
        self.poll(job_id, Some(&loc)).await.map(|_| ())
    }
}

fn rows_of(v: &Value) -> Vec<Vec<Option<String>>> {
    v["rows"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|r| {
                    r["f"]
                        .as_array()
                        .map(|cells| {
                            cells
                                .iter()
                                .map(|c| c["v"].as_str().map(str::to_string))
                                .collect()
                        })
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default()
}

/// The poll deadline's refusal, shared with its test so the test pins the
/// message poll() actually produces (it pinned a shape 54a29fd retired).
fn deadline_msg(job_id: &str) -> String {
    format!(
        "bigquery job {job_id} exceeded 30 minutes and did not settle after a cancel \
         request — its fate is unknown; the window must not be treated as \
         committed-nothing"
    )
}

/// Bytes a resumable session has persisted, from a 308's `Range: bytes=0-N`
/// (N + 1). No Range header means nothing persisted yet.
fn persisted_from(range: Option<&str>) -> u64 {
    range
        .and_then(|r| r.trim().strip_prefix("bytes=0-"))
        .and_then(|n| n.trim().parse::<u64>().ok())
        .map_or(0, |n| n + 1)
}

/// A failed chunk PUT, without the session URI: its upload_id authorises the
/// upload, and reqwest's Display prints the URL (P2).
fn upload_err(e: reqwest::Error) -> Error {
    Error::Transfer(format!("bigquery upload chunk: {}", crate::http::why(e)))
}

/// A response body that must be read whole. `text().unwrap_or_default()`
/// turned a 200 whose body read failed (reset mid-body) into an empty answer
/// — `Value::Null`, which table_get reads as "exists" (P2, T7). Read errors
/// print without the URL (a session URI holds its upload_id).
async fn body_text(resp: reqwest::Response, what: &str) -> Result<String> {
    resp.text().await.map_err(|e| {
        Error::Transfer(format!(
            "bigquery {what}: body read: {}",
            crate::http::why(e)
        ))
    })
}

/// Whether an `api()` error is HTTP `code`: its message starts
/// "bigquery <code> " (the status, then "on <url>"). The checks used
/// `contains("409")`, and the URL holds the project and dataset: a 403
/// against project `acme-409123` read as "already exists", so a marker
/// that was never created counted as held (P2).
fn is_status(m: &str, code: u16) -> bool {
    m.starts_with(&format!("bigquery {code} "))
}

/// A create that lost a race, or found the object already there.
fn is_conflict(m: &str) -> bool {
    is_status(m, 409)
}

fn bq_error_status(m: &str) -> Option<u16> {
    let rest = m.strip_prefix("bigquery ")?;
    let code_str = rest.split_whitespace().next()?;
    code_str.parse::<u16>().ok()
}

/// True for a `POST /projects/{}/jobs` 4xx rejection where BigQuery never
/// created a job (all 4xx EXCEPT 408 Request Timeout, 409 Conflict, and
/// 429 Too Many Requests).
fn is_definite_post_client_error(e: &Error) -> bool {
    let Error::Transfer(m) = e else {
        return false;
    };
    matches!(
        bq_error_status(m),
        Some(code) if (400..500).contains(&code) && !matches!(code, 408 | 409 | 429)
    )
}

/// A string's body for a single-quoted BigQuery literal. Backslash and quote
/// were escaped, control characters were not: a raw newline is "Unclosed
/// string literal", so a text key holding one made the readback / MERGE
/// script fail on every replay of the window (P2, R2-26 L1).
/// Whether a failed statement says the project cannot run DML at all (the
/// BigQuery sandbox / a project without billing), as opposed to this
/// statement failing.
fn dml_unavailable(m: &str) -> bool {
    m.contains("billingNotEnabled")
        || m.contains("DML queries are not allowed in the free tier")
        || m.contains("Billing has not been enabled")
}

/// The NDJSON state rows `state_row` renders, as one INSERT into `fq`.
/// Every value is a literal of the column's own type; a missing field is
/// NULL, as the load job reads it.
fn state_insert_sql(fq: &str, ndjson: &[u8]) -> Result<String> {
    let text = std::str::from_utf8(ndjson)
        .map_err(|_| Error::Transfer("bigquery state rows: not UTF-8".into()))?;
    let mut tuples = Vec::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(line)
            .map_err(|e| Error::Transfer(format!("bigquery state row: {e}")))?;
        let s = |k: &str| match v[k].as_str() {
            Some(x) => format!("'{}'", sql_str(x)),
            None => "NULL".to_string(),
        };
        let rows = match &v["last_rows"] {
            Value::Number(n) => n.to_string(),
            _ => "NULL".to_string(),
        };
        let at = match v["synced_at"].as_str() {
            Some(x) => format!("TIMESTAMP '{}'", sql_str(x)),
            None => "NULL".to_string(),
        };
        tuples.push(format!(
            "({}, {}, {}, {}, {}, {rows}, {at})",
            s("dest_table"),
            s("source_id"),
            s("cursor_col"),
            s("watermark"),
            s("mode"),
        ));
    }
    if tuples.is_empty() {
        return Err(Error::Transfer("bigquery state rows: none to write".into()));
    }
    Ok(format!(
        "INSERT INTO {fq} (dest_table, source_id, cursor_col, watermark, mode, last_rows, synced_at) \
         VALUES {}",
        tuples.join(", ")
    ))
}

pub(crate) fn sql_str(s: &str) -> String {
    let mut o = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => o.push_str("\\\\"),
            '\'' => o.push_str("\\'"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            c if (c as u32) < 0x20 || c == '\u{7f}' => o.push_str(&format!("\\u{:04x}", c as u32)),
            c => o.push(c),
        }
    }
    o
}

/// The state compaction: every row of `state` older than the newest row of
/// its own (dest_table, source_id). Strictly older — a key's newest row, and
/// any row tied with it, is never matched — which is what makes it safe beside
/// concurrent writers (see `BqConn::compact_state`). The newest time per key is
/// aggregated first, so the delete is one equality join, linear in the table,
/// where a row-to-row "a newer row exists" test is quadratic in a key's history.
fn compact_state_sql(state: &str) -> String {
    format!(
        "DELETE FROM {state} x WHERE EXISTS ( \
           SELECT 1 FROM ( \
             SELECT dest_table, source_id, MAX(synced_at) AS newest \
             FROM {state} GROUP BY dest_table, source_id \
           ) y \
           WHERE y.dest_table = x.dest_table AND y.source_id = x.source_id \
             AND x.synced_at < y.newest)"
    )
}

/// A response worth PUTting again: a transient backend failure, or a throttle.
///
/// The two look nothing alike over HTTP. A backend failure is 5xx. A throttle
/// is **429**, or — the one that has actually bitten — **403**, because
/// BigQuery classes `rateLimitExceeded` and `quotaExceeded` as authorization
/// outcomes. Treating 403 as permanent is correct for a real permission
/// problem and wrong for this, so the status alone is not enough to decide;
/// but the body is not readable without consuming the response, which would
/// forfeit the one we may still want. Retrying every 403 a few times costs a
/// few seconds on a genuinely unauthorized run and saves the whole transfer on
/// a throttled one, so 403 is retried and the real permission error surfaces
/// with its own message once the attempts are spent.
fn throttled_or_transient(r: &reqwest::Response) -> bool {
    let c = r.status().as_u16();
    r.status().is_server_error() || c == 429 || c == 403
}

/// A client job id: `apitap_cdc_` and 32 hex digits of a v4 UUID (43
/// characters, all of BigQuery's `[a-zA-Z0-9_-]`). 128 random bits: two runs
/// minting the same one is not a case to design for, and `adopt_existing`
/// still refuses a job whose text is not this one's.
fn fresh_job_id() -> String {
    format!("apitap_cdc_{}", uuid::Uuid::new_v4().simple())
}

/// The `jobs.query` request body. Includes `location` whenever known so
/// table-free queries (such as `server_now`) run in the dataset's location
/// instead of defaulting to `US`, and omits it on HTTP 403 `datasets.get` fallback.
fn query_body(sql: &str, location: Option<&str>) -> Value {
    let mut body = json!({
        "query": sql,
        "useLegacySql": false,
        "timeoutMs": 60_000,
    });
    if let Some(loc) = location {
        body["location"] = json!(loc);
    }
    body
}

/// Ensure a `jobs.insert` / resumable-upload configuration carries
/// `jobReference.projectId`, a fresh `jobReference.jobId`, and `jobReference.location`.
fn with_job_reference(job_config: &Value, project: &str, job_id: &str, location: &str) -> Value {
    let mut cfg = job_config.clone();
    let mut jr = cfg
        .get("jobReference")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    jr.entry("projectId".to_string())
        .or_insert_with(|| json!(project));
    jr.insert("jobId".to_string(), json!(job_id));
    jr.insert("location".to_string(), json!(location));
    cfg["jobReference"] = Value::Object(jr);
    cfg
}

/// The `jobs.insert` body of one query job under a client id. It always
/// names the location: a job under a client id is found again by
/// `jobs.get`, which looks in one location only.
fn script_body(sql: &str, project: &str, job_id: &str, location: &str) -> Value {
    json!({
        "jobReference": {"projectId": project, "jobId": job_id, "location": location},
        "configuration": {"query": {"query": sql, "useLegacySql": false}},
    })
}

/// Whether the job a 409 names is the one this attempt submitted: the same
/// query text, to the byte. Anything else is refused, never polled as ours.
fn adopt_existing(job: &Value, sql: &str) -> bool {
    job["configuration"]["query"]["query"].as_str() == Some(sql)
}

/// `adopt_existing` for a staging load, which has no text: the same
/// destination table.
fn adopt_existing_load(job: &Value, project: &str, dataset: &str, table: &str) -> bool {
    let d = &job["configuration"]["load"]["destinationTable"];
    d["projectId"].as_str() == Some(project)
        && d["datasetId"].as_str() == Some(dataset)
        && d["tableId"].as_str() == Some(table)
}

/// Where one attempt at a job failed.
#[derive(Debug)]
enum ScriptErr {
    /// No verdict on the job: the POST or a poll failed on the way (a lost
    /// connection, a 5xx). The job may have run — and committed.
    Transport(String),
    /// The job finished with an error (which committed nothing), or cannot
    /// be ours, or is still running after the poll's deadline.
    Failed(String),
    /// Never tried again under any id: a resubmission whose own upload
    /// failed on the way may have started a job, and a second one beside it
    /// would load the file twice.
    Final(String),
}

impl ScriptErr {
    fn transport(e: Error) -> Self {
        match e {
            Error::Transfer(m) => ScriptErr::Transport(m),
            other => ScriptErr::Transport(other.to_string()),
        }
    }

    fn failed(e: Error) -> Self {
        match e {
            Error::Transfer(m) => ScriptErr::Failed(m),
            other => ScriptErr::Failed(other.to_string()),
        }
    }

    fn message(&self) -> &str {
        match self {
            ScriptErr::Transport(m) | ScriptErr::Failed(m) | ScriptErr::Final(m) => m,
        }
    }

    fn into_error(self) -> Error {
        match self {
            ScriptErr::Transport(m) | ScriptErr::Failed(m) | ScriptErr::Final(m) => Error::Transfer(m),
        }
    }
}

/// What the next attempt at a job is submitted under.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Retry {
    /// The same id: this asks about the job the failed attempt may have
    /// started, and runs it only if it never started.
    SameId,
    /// A new id: the job is DONE and committed nothing, so it runs again.
    NewId,
}

/// Whether, and how, a job is tried again after `attempt` retries.
///
/// A `Transport` failure keeps its id: re-POSTing it either starts the job
/// (the first POST never landed) or answers 409, and the job is adopted.
/// Besides `retryable`'s classes, a request that never got an answer at all
/// ("error sending request": a connection lost mid-request, a timeout) is
/// retried here, because under a client id it is safe to — it is exactly
/// the lost POST or lost poll a job id exists for. A `Failed` job is run
/// again only if its error is transient, under a new id. `LOST_MARK` is
/// never retried under any id.
fn next_try(e: &ScriptErr, attempt: u32) -> Option<Retry> {
    if attempt >= 5 {
        return None;
    }
    match e {
        ScriptErr::Transport(m) => match script_error_class(m) {
            ErrClass::Retry => Some(Retry::SameId),
            ErrClass::Fail if m.contains("error sending request") => Some(Retry::SameId),
            _ => None,
        },
        ScriptErr::Failed(m) => (script_error_class(m) == ErrClass::Retry).then_some(Retry::NewId),
        ScriptErr::Final(_) => None,
    }
}

/// A BigQuery error worth retrying with backoff: DML serialization conflicts
/// (concurrent transactions on the shared state table), rate limits, and the
/// transient backend classes Google's own error text tells you to retry —
/// `backendError` and `internalError` ("This is usually caused by a transient
/// issue. Retrying the job with back-off … should solve the problem"). A
/// concurrent group apply meets these far more often than a serial one did.
/// Deliberately narrow — never retry a syntax/type/permission error, and never
/// `resourcesExceeded` (the query itself is too big; retrying just burns time).
#[derive(Debug, PartialEq, Eq)]
enum ErrClass {
    /// The script's lease fence fired: this run no longer holds the table.
    Lost,
    Retry,
    Fail,
}

/// `Lost` is decided FIRST: a fence failure raised inside a transaction comes
/// back with BigQuery's "Transaction … aborted" around it, which `retryable`
/// would take for a transient conflict.
fn script_error_class(msg: &str) -> ErrClass {
    if msg.contains(crate::lease::LOST_MARK) {
        ErrClass::Lost
    } else if retryable(msg) {
        ErrClass::Retry
    } else {
        ErrClass::Fail
    }
}

fn retryable(msg: &str) -> bool {
    let m = msg.to_ascii_lowercase();
    m.contains("concurrent update")
        || m.contains("aborted")
        || m.contains("ratelimitexceeded")
        || m.contains("rate limit")
        || m.contains("backenderror")
        || m.contains("internalerror")
        || m.contains("internal error")
        || m.contains("500 ")
        || m.contains("502 ")
        || m.contains("503 ")
        || m.contains("504 ")
}

/// One bulk job (a file's load job, the copy into the final table) run to
/// DONE under the rule every job of this sink follows (`next_try`): a
/// transport failure asks about the SAME job again — its fate is unknown, it
/// may have committed — and a job that finished with a transient error
/// (`retryable`: backendError, internalError, 5xx, rate limits), which
/// committed nothing, runs again as a NEW job, with `load_rows`' backoff and
/// limit (5 retries, 800 ms doubling). Before 0.68.0 a bulk job was polled
/// once and one `backendError` failed the whole replace.
///
/// `once(how)` makes one attempt; `can_resubmit()` says whether a new job
/// can be started at all (a load job whose file was not kept cannot): when
/// it cannot, the job's own failure is the answer. A non-retryable failure
/// is never tried again.
async fn job_with_retry<'a, T>(
    backoff_ms: u64,
    can_resubmit: impl Fn() -> bool,
    mut once: impl FnMut(Retry) -> std::pin::Pin<Box<dyn std::future::Future<Output = std::result::Result<T, ScriptErr>> + Send + 'a>>,
) -> std::result::Result<T, ScriptErr> {
    let mut attempt = 0u32;
    let mut how = Retry::SameId;
    loop {
        let e = match once(how).await {
            Ok(v) => return Ok(v),
            Err(e) => e,
        };
        match next_try(&e, attempt) {
            Some(Retry::NewId) if !can_resubmit() => return Err(e),
            Some(r) => {
                attempt += 1;
                crate::progress::note(&format!(
                    "bigquery bulk job: {}, retry {attempt}/5 {}",
                    if r == Retry::NewId { "transient failure" } else { "no answer" },
                    if r == Retry::NewId { "as a new job" } else { "asking about the same job" },
                ));
                if backoff_ms > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(backoff_ms << attempt)).await;
                }
                how = r;
            }
            None => return Err(e),
        }
    }
}

/// Which bulk job `APITAP_TEST_BQ_FAIL` fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BulkJob {
    Load,
    Copy,
}

/// Test lever `APITAP_TEST_BQ_FAIL=<load|copy>:<reason>:<n>`: the next `n`
/// bulk jobs of that kind finish as if BigQuery had answered DONE with
/// `errorResult.reason = <reason>` — without starting them, so nothing is
/// committed, exactly as a real failed job. A load job is failed only when
/// its file went out in one PUT (the files a retry can send again). For the
/// fault-injected gate leg; refused by name when set to anything else.
fn test_fail_spec(v: &str) -> Option<(BulkJob, String, u32)> {
    let mut it = v.trim().splitn(3, ':');
    let kind = match it.next()? {
        "load" => BulkJob::Load,
        "copy" => BulkJob::Copy,
        _ => return None,
    };
    let reason = it.next()?;
    if reason.is_empty() || !reason.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    let n = it.next()?.parse::<u32>().ok()?;
    Some((kind, reason.to_string(), n))
}

/// `APITAP_TEST_BQ_FAIL` set but not `<load|copy>:<reason>:<n>` (`check_env`).
pub(crate) fn check_test_fail_env() -> Result<()> {
    match std::env::var("APITAP_TEST_BQ_FAIL") {
        Ok(v) if !v.is_empty() && test_fail_spec(&v).is_none() => Err(Error::InvalidInput(format!(
            "APITAP_TEST_BQ_FAIL='{v}' is not <load|copy>:<reason>:<n> (e.g. copy:backendError:1): unset it"
        ))),
        _ => Ok(()),
    }
}

/// The injected failure for the next bulk job of `kind`, if the lever has
/// one left (one budget per process).
fn injected(kind: BulkJob, job_id: &str) -> Option<ScriptErr> {
    static SPEC: std::sync::OnceLock<Option<(BulkJob, String, std::sync::atomic::AtomicU32)>> = std::sync::OnceLock::new();
    let spec = SPEC.get_or_init(|| {
        std::env::var("APITAP_TEST_BQ_FAIL")
            .ok()
            .and_then(|v| test_fail_spec(&v))
            .map(|(k, r, n)| (k, r, std::sync::atomic::AtomicU32::new(n)))
    });
    let (k, reason, left) = spec.as_ref()?;
    if *k != kind {
        return None;
    }
    left.fetch_update(std::sync::atomic::Ordering::SeqCst, std::sync::atomic::Ordering::SeqCst, |n| n.checked_sub(1))
        .ok()?;
    Some(ScriptErr::Failed(format!(
        "bigquery job {job_id} failed: {{\"reason\":\"{reason}\",\"message\":\"injected by APITAP_TEST_BQ_FAIL\"}}"
    )))
}

/// `adopt_existing` for the copy job: the same destination and sources.
fn adopt_existing_copy(job: &Value, body: &Value) -> bool {
    let (got, want) = (&job["configuration"]["copy"], &body["configuration"]["copy"]);
    let t = |v: &Value| (v["projectId"].clone(), v["datasetId"].clone(), v["tableId"].clone());
    let srcs = |v: &Value| v["sourceTables"].as_array().map(|a| a.iter().map(t).collect::<Vec<_>>());
    t(&got["destinationTable"]) == t(&want["destinationTable"]) && srcs(got).is_some() && srcs(got) == srcs(want)
}

/// Open a resumable load session for `job_config` (its Location URI).
async fn resumable_begin_once(conn: &BqConn, job_config: &Value) -> Result<String> {
    let loc = conn.job_location_opt().await?;
    let cfg = match loc.as_deref() {
        Some(l) => with_job_reference(job_config, &conn.project, &fresh_job_id(), l),
        None => job_config.clone(),
    };
    let url = format!(
        "{}/projects/{}/jobs?uploadType=resumable",
        conn.upload_base(),
        conn.project
    );
    let resp = conn
        .client
        .post(&url)
        .bearer_auth(conn.bearer().await?)
        .header("X-Upload-Content-Type", "application/octet-stream")
        .json(&cfg)
        .send()
        .await
        .map_err(|e| Error::Transfer(format!("bigquery resumable begin: {}", crate::http::why(e))))?;
    let status = resp.status();
    if !status.is_success() {
        let body = resp.text().await.unwrap_or_default();
        let loc_desc = loc.as_deref().unwrap_or("<omitted>");
        return Err(Error::Transfer(format!(
            "bigquery resumable begin {status} (dataset '{}', location '{loc_desc}'): {}",
            conn.dataset,
            body.trim()
        )));
    }
    resp.headers()
        .get("location")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .ok_or_else(|| Error::Transfer("bigquery resumable begin: no session Location header".into()))
}

/// Maximum Parquet file size eligible for single-request `uploadType=multipart`.
/// Above this ceiling (e.g. an unusually wide row group), fall back to resumable upload.
const MULTIPART_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Zero-copy recycled Parquet file buffer wrapped in [`bytes::Bytes::from_owner`].
/// When the last `Bytes` handle drops (immediately once the multipart HTTP POST
/// returns for rotated files `> SEND_THRESHOLD`), the backing `Vec<u8>` returns
/// to `SharedBqHub`'s pool so subsequent files avoid OS page-fault / `mmap` churn.
struct RecycleBqBuf {
    buf: Vec<u8>,
    pool: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    max_pool: usize,
    max_cap: usize,
}

impl AsRef<[u8]> for RecycleBqBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for RecycleBqBuf {
    fn drop(&mut self) {
        let mut v = std::mem::take(&mut self.buf);
        if v.capacity() < SEND_THRESHOLD {
            return;
        }
        v.clear();
        if v.capacity() > self.max_cap {
            v.shrink_to(self.max_cap);
        }
        if let Ok(mut g) = self.pool.lock() {
            if g.len() < self.max_pool {
                g.push(v);
            }
        }
    }
}

/// Upload one complete Parquet file in a single `POST ?uploadType=multipart`
/// request without copying the Parquet payload (streams `[head, parquet_bytes, foot]`
/// with an explicit `Content-Length`). Submits under a client `jobReference.jobId`
/// so retrying a lost HTTP response on `WRITE_APPEND` gets `409 Conflict` and adopts
/// the already-created job — strictly exactly-once without duplicate loads.
async fn upload_multipart_parquet(
    conn: &BqConn,
    job_config: &Value,
    parquet_bytes: bytes::Bytes,
    table: &str,
) -> Result<Value> {
    if parquet_bytes.len() > MULTIPART_MAX_BYTES {
        return upload_whole(conn, job_config, parquet_bytes.as_ref()).await;
    }
    let loc = conn.job_location().await?;
    let job_id = fresh_job_id();
    let mut cfg = job_config.clone();
    cfg["jobReference"] = json!({
        "projectId": conn.project,
        "jobId": job_id,
        "location": loc,
    });
    let boundary = format!("apitap_pq_{}", uuid::Uuid::new_v4().simple());
    let head = bytes::Bytes::from(format!(
        "--{boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n{}\r\n--{boundary}\r\nContent-Type: application/octet-stream\r\n\r\n",
        cfg
    ));
    let foot = bytes::Bytes::from(format!("\r\n--{boundary}--\r\n"));
    let content_len = head.len() + parquet_bytes.len() + foot.len();
    let content_type = format!("multipart/related; boundary={boundary}");
    let url = format!(
        "{}/projects/{}/jobs?uploadType=multipart",
        conn.upload_base(),
        conn.project
    );
    for attempt in 0..5u32 {
        let stream = futures::stream::iter([
            Ok::<bytes::Bytes, std::io::Error>(head.clone()),
            Ok(parquet_bytes.clone()),
            Ok(foot.clone()),
        ]);
        let r = conn
            .client
            .post(&url)
            .bearer_auth(conn.bearer().await?)
            .header("Content-Type", content_type.clone())
            .header("Content-Length", content_len.to_string())
            .body(reqwest::Body::wrap_stream(stream))
            .send()
            .await;
        match r {
            Ok(r) if attempt < 4 && throttled_or_transient(&r) => {}
            Ok(r) if r.status() == reqwest::StatusCode::CONFLICT => {
                let job = conn
                    .api(reqwest::Method::GET, conn.job_url(&job_id, &loc), None)
                    .await?;
                if !adopt_existing_load(&job, &conn.project, &conn.dataset, table) {
                    return Err(Error::Transfer(format!(
                        "bigquery job id {job_id} belongs to another job"
                    )));
                }
                return Ok(job);
            }
            Ok(r) if r.status().is_success() => {
                let body = body_text(r, "parquet multipart load").await?;
                return serde_json::from_str(&body)
                    .map_err(|e| Error::Transfer(format!("bigquery job response: {e}")));
            }
            Ok(r) => {
                let status = r.status();
                let body = r.text().await.unwrap_or_default();
                return Err(Error::Transfer(format!(
                    "bigquery parquet multipart load {status}: {}",
                    body.trim()
                )));
            }
            Err(_) if attempt < 4 => {}
            Err(e) => {
                return Err(Error::Transfer(format!(
                    "bigquery parquet multipart load: {}",
                    crate::http::why(e)
                )));
            }
        }
        tokio::time::sleep(std::time::Duration::from_millis(400u64 << attempt)).await;
    }
    Err(Error::Transfer(
        "bigquery parquet multipart load: retries exhausted".into(),
    ))
}

/// Send a kept file again as a NEW load job (its first job finished with a
/// transient error and committed nothing): a fresh session, its bytes in one
/// final PUT, re-PUT on a throttle or a lost answer (idempotent within the
/// session). The new job's resource. Any failure here is final for the file
/// (`ScriptErr::Final` at the caller): the session may already have made a
/// job, and a second session would load the rows twice.
async fn upload_whole(conn: &BqConn, job_config: &Value, bytes: &[u8]) -> Result<Value> {
    let mut attempt = 0u32;
    let uri = loop {
        match resumable_begin_once(conn, job_config).await {
            Ok(u) => break u,
            // No session yet: nothing to reason about (`begin_session`).
            Err(Error::Transfer(m)) if attempt < 5 && retryable(&m) => {
                attempt += 1;
                tokio::time::sleep(std::time::Duration::from_millis(400u64 << attempt)).await;
            }
            Err(e) => return Err(e),
        }
    };
    let total = bytes.len() as u64;
    let range = if total == 0 { "bytes */0".to_string() } else { format!("bytes 0-{}/{total}", total - 1) };
    for attempt in 0..5u32 {
        let r = conn
            .client
            .put(&uri)
            .bearer_auth(conn.bearer().await?)
            .header("Content-Range", range.clone())
            .header("Content-Length", bytes.len().to_string())
            .body(bytes.to_vec())
            .send()
            .await;
        match r {
            Ok(r) if attempt < 4 && throttled_or_transient(&r) => {}
            Ok(r) if matches!(r.status().as_u16(), 200 | 201) => {
                let body = body_text(r, "upload chunk").await?;
                return serde_json::from_str(&body).map_err(|e| Error::Transfer(format!("bigquery job response: {e}")));
            }
            Ok(r) => {
                let status = r.status().as_u16();
                let body = r.text().await.unwrap_or_default();
                return Err(Error::Transfer(format!("bigquery upload chunk unexpected status {status}: {}", body.trim())));
            }
            Err(_) if attempt < 4 => {}
            Err(e) => return Err(upload_err(e)),
        }
        tokio::time::sleep(std::time::Duration::from_millis(400u64 << attempt)).await;
    }
    Err(Error::Transfer("bigquery upload chunk: retries exhausted".into()))
}

#[cfg(test)]
mod staging_name_tests {
    use super::*;
    use crate::naming::{
        artifact_ident, artifact_ident_run, artifact_match, parse_peer, Artifact, BulkKind,
        LandKind, RunId, ROOMY, RUN_TOKEN_LEN,
    };

    /// The trap this sink has that no other does: worker tables end in `_<i>`,
    /// so the artifact suffix is NOT terminal and `parse_peer` cannot see the
    /// token. If this regresses, every peer reads as "no token" and the peer
    /// check silently degrades to letting everything through.
    #[test]
    fn a_worker_table_still_yields_its_run_token() {
        let (_, suffix) = artifact_match("orders", Artifact::Staging, ROOMY);
        let base = artifact_ident_run(
            "orders",
            Artifact::Staging,
            ROOMY,
            &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
        );
        // One binding, because `got` borrows FROM this name — inlining the
        // format! makes it a temporary that dies at the end of the statement.
        let indexed = format!("{base}_7");
        assert!(
            parse_peer(&indexed, Artifact::Staging).is_none(),
            "the raw worker name must NOT parse — that is why staging_base exists"
        );
        let got = staging_base(&indexed, suffix).expect("worker index strips");
        assert_eq!(got, base);
        let peer = parse_peer(got, Artifact::Staging).expect("and then the token reads");
        assert_eq!(peer.kind, LandKind::Swap);
        // The un-indexed base (what an older layout or a legacy sweep leaves)
        // goes through untouched.
        assert_eq!(staging_base(&base, suffix), Some(base.as_str()));
    }

    /// A run of `orders` lists by the head `orders`, which also brings back a
    /// neighbouring destination's tables. Anchoring on both ends is what stops
    /// it reaping them — the same check the guard's scan applies.
    #[test]
    fn a_neighbours_staging_is_not_mistaken_for_ours() {
        let (head, suffix) = artifact_match("orders", Artifact::Staging, ROOMY);
        let run = RunId::mint_bulk(BulkKind::Incremental, "postgres://h/db::orders");
        let ours = artifact_ident_run("orders", Artifact::Staging, ROOMY, &run);
        let theirs = artifact_ident_run("orders_archive", Artifact::Staging, ROOMY, &run);
        let anchored = |name: &str| match staging_base(name, suffix) {
            Some(b) => {
                b.starts_with(head.as_str()) && b.len() == head.len() + RUN_TOKEN_LEN + suffix.len()
            }
            None => false,
        };
        assert!(anchored(&format!("{ours}_0")));
        assert!(!anchored(&format!("{theirs}_0")), "would delete live data");
        // Plain user tables under the same prefix are not candidates at all.
        assert!(staging_base("orders", suffix).is_none());
        assert!(staging_base("orders_2024", suffix).is_none());
        // The pre-token name is recognised by equality, not by anchoring.
        let legacy = artifact_ident("orders", Artifact::Staging, ROOMY);
        assert_eq!(
            staging_base(&format!("{legacy}_3"), suffix),
            Some(legacy.as_str())
        );
        assert!(!anchored(&format!("{legacy}_3")));
    }
}

#[cfg(test)]
mod retry_tests {
    use super::{
        adopt_existing, adopt_existing_copy, adopt_existing_load, fresh_job_id, job_with_retry, next_try, retryable,
        script_body, script_error_class, test_fail_spec, BulkJob, ErrClass, Retry, ScriptErr,
    };

    /// Drive `job_with_retry` through a scripted sequence of attempt
    /// outcomes; the `Retry` each attempt was made under, and the result.
    fn drive(outcomes: Vec<std::result::Result<u32, ScriptErr>>, can_resubmit: bool) -> (Vec<Retry>, std::result::Result<u32, ScriptErr>) {
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let seen = std::sync::Mutex::new(Vec::new());
        let script = std::sync::Mutex::new(std::collections::VecDeque::from(outcomes));
        let r = rt.block_on(job_with_retry(
            0,
            || can_resubmit,
            |how| {
                seen.lock().unwrap().push(how);
                let next = script.lock().unwrap().pop_front().expect("an attempt past the script");
                Box::pin(async move { next })
            },
        ));
        (seen.into_inner().unwrap(), r)
    }

    fn backend() -> ScriptErr {
        ScriptErr::Failed(r#"bigquery job j failed: {"reason":"backendError","message":"injected"}"#.into())
    }

    /// The 0.67.2 gap (gate, e2e_guard_matrix bq): one bulk job that
    /// finished with `backendError` failed the replace. Now it runs again as
    /// a NEW job, once, and the second answer is the run's.
    #[test]
    fn a_transient_job_failure_runs_again_as_a_new_job() {
        let (seen, r) = drive(vec![Err(backend()), Ok(7)], true);
        assert_eq!(seen, vec![Retry::SameId, Retry::NewId]);
        assert_eq!(r.unwrap(), 7);
    }

    /// A lost answer asks about the SAME job (it may have committed): a copy
    /// with WRITE_APPEND run twice would land its rows twice.
    #[test]
    fn a_transport_failure_keeps_the_job() {
        let (seen, r) = drive(vec![Err(ScriptErr::Transport("bigquery 503 Service Unavailable on x".into())), Ok(1)], true);
        assert_eq!(seen, vec![Retry::SameId, Retry::SameId]);
        assert_eq!(r.unwrap(), 1);
    }

    /// Never retried: a non-transient failure, a final one, and a transient
    /// one whose job cannot be started again (a file streamed in parts).
    #[test]
    fn what_is_never_tried_again() {
        let invalid = || ScriptErr::Failed(r#"bigquery job j failed: {"reason":"invalid","message":"x"}"#.into());
        let (seen, r) = drive(vec![Err(invalid())], true);
        assert_eq!(seen.len(), 1);
        assert!(r.unwrap_err().message().contains("invalid"), "named");
        let (seen, r) = drive(vec![Err(ScriptErr::Final("bigquery upload chunk: lost".into()))], true);
        assert_eq!(seen.len(), 1);
        assert!(r.is_err());
        let (seen, r) = drive(vec![Err(backend())], false);
        assert_eq!(seen.len(), 1, "nothing to send again: the job's own failure is the answer");
        assert!(r.unwrap_err().message().contains("backendError"));
    }

    /// Bounded: five retries (`load_rows`' limit), then the sixth failure by
    /// name.
    #[test]
    fn transient_failures_are_bounded() {
        let (seen, r) = drive((0..6).map(|_| Err(backend())).collect(), true);
        assert_eq!(seen.len(), 6);
        assert!(r.unwrap_err().message().contains("backendError"));
    }

    #[test]
    fn the_fail_lever_takes_one_shape() {
        assert_eq!(test_fail_spec("copy:backendError:1"), Some((BulkJob::Copy, "backendError".into(), 1)));
        assert_eq!(test_fail_spec("load:invalid:6"), Some((BulkJob::Load, "invalid".into(), 6)));
        for bad in ["", "copy", "copy:backendError", "copy:backendError:x", "query:backendError:1", "copy::1", "copy:a b:1", "copy:a\"}:1"] {
            assert_eq!(test_fail_spec(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_copy_is_adopted_only_when_it_is_this_copy() {
        let t = |x: &str| serde_json::json!({"projectId": "p", "datasetId": "d", "tableId": x});
        let body = serde_json::json!({"configuration": {"copy": {"sourceTables": [t("s0"), t("s1")], "destinationTable": t("f")}}});
        assert!(adopt_existing_copy(&body, &body));
        let other = serde_json::json!({"configuration": {"copy": {"sourceTables": [t("s0")], "destinationTable": t("f")}}});
        assert!(!adopt_existing_copy(&other, &body));
        let other = serde_json::json!({"configuration": {"copy": {"sourceTables": [t("s0"), t("s1")], "destinationTable": t("g")}}});
        assert!(!adopt_existing_copy(&other, &body));
        let query = serde_json::json!({"configuration": {"query": {"query": "SELECT 1"}}});
        assert!(!adopt_existing_copy(&query, &body));
    }

    #[test]
    fn lost_mark_is_never_retried() {
        let m = "Error in script: apitap-lease-lost: the lease was collected. \
                 Transaction was aborted due to an error";
        assert_eq!(script_error_class(m), ErrClass::Lost);
        assert_eq!(
            script_error_class("Transaction is aborted due to concurrent update"),
            ErrClass::Retry
        );
        assert_eq!(
            script_error_class("Syntax error: Unexpected identifier"),
            ErrClass::Fail
        );
        // Under neither id, wherever it surfaced.
        assert_eq!(next_try(&ScriptErr::Failed(m.into()), 0), None);
        assert_eq!(next_try(&ScriptErr::Transport(m.into()), 0), None);
    }

    /// D10 (audit §3.12): a script is submitted under a client job id, and a
    /// retry keeps that id unless the job is known to have committed nothing.
    /// 0.56.0 sent no id — the server minted one per POST — so a poll that
    /// failed after the job committed re-POSTed the script as a NEW job and
    /// appended a committed changelog window a second time.
    #[test]
    fn job_identity() {
        let id = fresh_job_id();
        let body = script_body("SELECT 1", "proj", &id, "EU");
        let r = &body["jobReference"];
        let got = r["jobId"].as_str().expect("the body names its job id");
        assert_eq!(got, id);
        assert!(
            got.len() == 43
                && got.starts_with("apitap_cdc_")
                && got["apitap_cdc_".len()..]
                    .chars()
                    .all(|c| matches!(c, '0'..='9' | 'a'..='f')),
            "{got}: not apitap_cdc_ + 32 hex digits"
        );
        assert_eq!(r["projectId"], "proj");
        assert_eq!(
            r["location"], "EU",
            "a client id is found again only in its location"
        );
        assert_eq!(body["configuration"]["query"]["query"], "SELECT 1");
        assert_eq!(body["configuration"]["query"]["useLegacySql"], false);
        assert_ne!(fresh_job_id(), fresh_job_id(), "two scripts, two ids");

        // Where an attempt failed decides the id of the next.
        let t = |m: &str| next_try(&ScriptErr::Transport(m.into()), 0);
        let f = |m: &str| next_try(&ScriptErr::Failed(m.into()), 0);
        assert_eq!(
            t("bigquery 503 Service Unavailable on https://x/jobs/j: backendError"),
            Some(Retry::SameId)
        );
        assert_eq!(
            t("bigquery GET https://x/jobs/j: error sending request for url (https://x/jobs/j)"),
            Some(Retry::SameId),
            "a poll that got no answer asks about the same job again"
        );
        assert_eq!(
            t("bigquery 400 Bad Request on https://x/jobs: Syntax error"),
            None
        );
        assert_eq!(
            f("bigquery job j failed: Transaction is aborted due to concurrent update"),
            Some(Retry::NewId)
        );
        assert_eq!(
            f("bigquery job j failed: Syntax error: Unexpected identifier"),
            None
        );
        assert_eq!(
            t(&super::deadline_msg("j")),
            None,
            "a deadline is unknown fate: it may still commit"
        );
        assert_eq!(f("bigquery job id j belongs to another query"), None);
        assert_eq!(
            next_try(&ScriptErr::Transport("503 ".into()), 5),
            None,
            "bounded"
        );
        assert_eq!(
            next_try(&ScriptErr::Transport("503 ".into()), 4),
            Some(Retry::SameId)
        );

        // A 409 is adopted only for this very job.
        let job = serde_json::json!({"configuration": {"query": {"query": "SELECT 1"}}});
        assert!(adopt_existing(&job, "SELECT 1"));
        assert!(
            !adopt_existing(&job, "SELECT 2"),
            "another query's job is never ours"
        );
        assert!(!adopt_existing(&serde_json::json!({}), "SELECT 1"));
        let load = serde_json::json!({"configuration": {"load": {"destinationTable":
            {"projectId": "p", "datasetId": "d", "tableId": "t_stg"}}}});
        assert!(adopt_existing_load(&load, "p", "d", "t_stg"));
        assert!(!adopt_existing_load(&load, "p", "d", "other_stg"));
    }

    #[test]
    fn classifies_transient_vs_permanent() {
        // Google's own text for the class that broke a concurrent group apply.
        assert!(retryable(
            r#"bigquery job x failed: {"reason":"internalError","message":"An internal error occurred and the request could not be completed. This is usually caused by a transient issue."}"#
        ));
        assert!(retryable(r#"{"reason":"backendError"}"#));
        assert!(retryable(r#"{"reason":"rateLimitExceeded"}"#));
        assert!(retryable("Transaction is aborted due to concurrent update"));
        // Permanent: retrying only wastes the window.
        assert!(!retryable("Syntax error: Unexpected identifier at [1:8]"));
        assert!(!retryable(r#"{"reason":"resourcesExceeded"}"#));
        assert!(!retryable("Access Denied: Table apitap:ds.t"));
        assert!(!retryable("Not found: Dataset apitap:missing"));
        // The bootstrap path's own throttle text, as BigQuery writes it on a
        // resumable-session start. This is the string begin_session sees.
        assert!(retryable(
            "bigquery resumable begin 403 Forbidden: {\"error\":{\"errors\":\
             [{\"reason\":\"rateLimitExceeded\",\"message\":\"Exceeded rate limits\"}]}}"
        ));
        assert!(retryable(
            "bigquery resumable begin 503 Service Unavailable: backendError"
        ));
        // …and a real authorization failure on the same call must NOT loop.
        assert!(!retryable(
            "bigquery resumable begin 403 Forbidden: Access Denied: Project apitap"
        ));
    }
}

// ============================================================================
// Types: what the TSV lane delivers → BigQuery standard SQL types
// ============================================================================

/// A binary source column: a Postgres `bytea`, or MySQL's BINARY, VARBINARY,
/// BLOB family and BIT. All land BYTES in BigQuery from 0.65.0. By engine:
/// a Postgres `bit` is a bit string, not bytes, and MySQL's `geometry` is
/// not read as bytes at all.
fn bq_bytes_col(engine: &str, c: &crate::plan::ColumnPlan) -> bool {
    match engine {
        "postgres" => c.udt == "bytea",
        "mysql" => matches!(
            c.udt.as_str(),
            "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" | "bit"
        ),
        _ => false,
    }
}

/// The binary (parquet) lane's gate for BigQuery: the shared one, plus binary
/// columns, which it writes as BYTE_ARRAY (BigQuery BYTES). The shared gate
/// keeps them out for the other parquet sinks.
fn bq_parquet_col_ok(engine: &str, c: &crate::plan::ColumnPlan) -> bool {
    crate::wire::bqparquet::parquet_col_ok(engine, &c.udt, c.precision) || bq_bytes_col(engine, c)
}

/// A Postgres `numeric` declared without a precision.
fn unconstrained_numeric(c: &crate::plan::ColumnPlan) -> bool {
    c.udt == "numeric" && c.precision.is_none()
}

/// The columns of `plan` passing `pick` that `meta` (a tables.get answer)
/// declares as one of `types` — the legacy spellings an existing target keeps.
fn held_as(
    meta: &Value,
    plan: &TablePlan,
    types: &[&str],
    pick: impl Fn(&crate::plan::ColumnPlan) -> bool,
) -> std::collections::HashSet<String> {
    let typed: std::collections::HashSet<&str> = meta["schema"]["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["type"].as_str().is_some_and(|t| types.contains(&t)))
        .filter_map(|f| f["name"].as_str())
        .collect();
    plan.cols
        .iter()
        .filter(|c| pick(c) && typed.contains(c.name.as_str()))
        .map(|c| c.name.clone())
        .collect()
}

/// The binary columns of `plan` that `meta` declares as STRING — what the
/// text lane created for a Postgres `bytea` before 0.65.0.
fn bytes_cols_held_as_string(meta: &Value, plan: &TablePlan) -> std::collections::HashSet<String> {
    let str_cols: std::collections::HashSet<&str> = meta["schema"]["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| f["type"].as_str() == Some("STRING"))
        .filter_map(|f| f["name"].as_str())
        .collect();
    plan.cols
        .iter()
        .filter(|c| bq_bytes_col(plan.engine, c) && str_cols.contains(c.name.as_str()))
        .map(|c| c.name.clone())
        .collect()
}

/// The Postgres `bool` columns of `plan` that `meta` (a tables.get answer)
/// declares as an integer — what the TSV lane created before N19.
fn bool_cols_held_as_int(meta: &Value, plan: &TablePlan) -> std::collections::HashSet<String> {
    let int_cols: std::collections::HashSet<&str> = meta["schema"]["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|f| matches!(f["type"].as_str(), Some("INTEGER" | "INT64")))
        .filter_map(|f| f["name"].as_str())
        .collect();
    plan.cols
        .iter()
        .filter(|c| c.udt == "bool" && int_cols.contains(c.name.as_str()))
        .map(|c| c.name.clone())
        .collect()
}

fn bq_type_of(d: &Delivered) -> &'static str {
    match d {
        // u64 can exceed INT64; NUMERIC(20,0) holds it exactly.
        Delivered::Int {
            bytes: 8,
            unsigned: true,
        } => "NUMERIC",
        Delivered::Int { .. } => "INT64",
        Delivered::Float32 | Delivered::Float64 => "FLOAT64",
        // NUMERIC: ≤29 integer digits, scale ≤9; BIGNUMERIC: ≤38.38.
        Delivered::Decimal { p: 0, .. } => "BIGNUMERIC",
        Delivered::Decimal { p, s } if p.saturating_sub(*s) <= 29 && *s <= 9 => "NUMERIC",
        Delivered::Decimal { p, s } if p.saturating_sub(*s) <= 38 && *s <= 38 => "BIGNUMERIC",
        Delivered::Decimal { .. } => "STRING",
        Delivered::Bool => "BOOL",
        Delivered::Date => "DATE",
        Delivered::DateTime { utc: true } => "TIMESTAMP",
        Delivered::DateTime { utc: false } => "DATETIME",
        Delivered::Uuid => "STRING",
        // STRING on BOTH lanes: BigQuery rejects Parquet loads into JSON-typed
        // columns, and a table's type must not depend on which lane a run used.
        Delivered::Json => "STRING",
        Delivered::Text => "STRING",
        Delivered::Bytes => "BYTES",
    }
}

/// BigQuery column names are `[A-Za-z_][A-Za-z0-9_]*` up to 300 chars. Rather
/// than silently renaming (and diverging from the source), reject loudly.
fn check_col_name(name: &str) -> Result<()> {
    let mut chars = name.chars();
    let ok = matches!(chars.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && name.len() <= 300;
    if ok {
        Ok(())
    } else {
        Err(Error::InvalidInput(format!(
            "column name '{name}' is not a valid BigQuery column name \
             ([A-Za-z_][A-Za-z0-9_]*) — rename it at the source (sheet header \
             / CSV header), or alias it in a source view (database sources)"
        )))
    }
}

// TSV → CSV transcode lives in [`crate::wire::csvout`], shared with the GCS
// destination (buffers arrive record-aligned per the Loader contract).
#[cfg(test)]
use crate::wire::csvout::append_csv_value;
#[cfg(test)]
use crate::wire::csvout::base64_into;
use crate::wire::csvout::tsv_to_csv;

// ============================================================================
// Loader: one resumable-upload load job per worker
// ============================================================================

/// One sealed file's load job, kept whole so `quiesce` can name it to
/// `jobs.cancel` and then await its TERMINAL state. The handle alone would
/// leave `quiesce` unable to prove the job ended once its task was
/// disconnected.
#[derive(Debug)]
struct PendingJob {
    /// The file's job now (id, location): a job retried after a transient
    /// failure runs under a new id, and `quiesce` cancels the live one.
    job: Arc<std::sync::Mutex<(String, Option<String>)>>,
    /// Set by `quiesce`: no new job is started for the file after it.
    stop: Arc<std::sync::atomic::AtomicBool>,
    handle: pipe::JoinOnce<Result<u64>>,
}

/// Shared BigQuery Parquet upload hub owned by one `BqSink` run.
///
/// Multiple reader pipes fan into `max_writers` [`SharedBqWriter`] slots; every
/// sealed Parquet file is uploaded via a single zero-copy `POST ?uploadType=multipart`
/// into a fixed round-robin pool of `staging_pool` staging tables (`WRITE_APPEND`
/// with a client `jobReference.jobId` so transport retries adopt on 409). Keeping
/// `staging_pool <= 12` keeps `finalize`'s atomic `copy` job under `~1.7 s` even
/// on 100-file loads while staying well below BigQuery's per-table rate limit.
struct SharedBqHub {
    conn: BqConn,
    base_config: Value,
    staging_base: String,
    staging_pool: usize,
    /// Per-staging-table sliding window of recent load-job submissions (BigQuery
    /// allows 5 metadata updates per 10 s per table; capping each slot at <= 4 per
    /// 10.5 s costs 0 ms on <= 96 files and makes `table.write rateLimitExceeded`
    /// impossible even on 100M+ row tables).
    slot_times: Vec<tokio::sync::Mutex<std::collections::VecDeque<std::time::Instant>>>,
    registry: Arc<std::sync::Mutex<Vec<String>>>,
    next_file: std::sync::atomic::AtomicUsize,
    upload_sem: Arc<tokio::sync::Semaphore>,
    file_seal_bytes: usize,
    buf_pool: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    max_pool: usize,
    buf_init_cap: usize,
    buf_max_cap: usize,
    cursor: Option<(usize, bool)>,
    shared_wm: Arc<std::sync::Mutex<Option<String>>>,
}

impl SharedBqHub {
    fn new(
        conn: BqConn,
        mut base_config: Value,
        staging_base: String,
        registry: Arc<std::sync::Mutex<Vec<String>>>,
        cursor: Option<(usize, bool)>,
        shared_wm: Arc<std::sync::Mutex<Option<String>>>,
    ) -> Self {
        base_config["configuration"]["load"]["writeDisposition"] = json!("WRITE_APPEND");
        let capped_256 =
            crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= 256 * 1024 * 1024);
        // At <=256 MiB: 12 MiB seal + 5 concurrent TCP uploads + max_pool=1 (frees 16 MiB
        // of idle pool vs max_pool=2) across 24 staging tables keeps peak RSS <= 190 MB
        // while keeping every 10M-11.8M table at <= 3.2 loads/staging-table (0 ms pacing).
        let (file_seal_bytes, max_uploads, staging_pool, max_pool, buf_init_cap, buf_max_cap) =
            if capped_256 {
                (12 << 20, 5usize, 24usize, 1usize, 14 << 20, 16 << 20)
            } else {
                (16 << 20, 12usize, 24usize, 4usize, 20 << 20, 24 << 20)
            };
        let slot_times = (0..staging_pool)
            .map(|_| tokio::sync::Mutex::new(std::collections::VecDeque::with_capacity(4)))
            .collect();
        Self {
            conn,
            base_config,
            staging_base,
            staging_pool,
            slot_times,
            registry,
            next_file: std::sync::atomic::AtomicUsize::new(0),
            upload_sem: Arc::new(tokio::sync::Semaphore::new(max_uploads)),
            file_seal_bytes,
            buf_pool: Arc::new(std::sync::Mutex::new(Vec::new())),
            max_pool,
            buf_init_cap,
            buf_max_cap,
            cursor,
            shared_wm,
        }
    }

    /// Enforce at most 4 load submissions per 10.5 s on `slot_idx` so no staging
    /// table ever hits BigQuery's `5 metadata updates / 10 s` per-table rate limit.
    async fn pace_slot(&self, slot_idx: usize) {
        const WINDOW: std::time::Duration = std::time::Duration::from_millis(10_500);
        const MAX_IN_WINDOW: usize = 4;
        let mut q = self.slot_times[slot_idx].lock().await;
        loop {
            while let Some(&oldest) = q.front() {
                if oldest.elapsed() >= WINDOW {
                    q.pop_front();
                } else {
                    break;
                }
            }
            if q.len() < MAX_IN_WINDOW {
                q.push_back(std::time::Instant::now());
                return;
            }
            let wait = WINDOW.saturating_sub(q[0].elapsed());
            if !wait.is_zero() {
                tokio::time::sleep(wait).await;
            }
        }
    }

    fn take_buf(&self) -> Vec<u8> {
        self.buf_pool
            .lock()
            .expect("bq buf pool")
            .pop()
            .unwrap_or_else(|| Vec::with_capacity(self.buf_init_cap))
    }

    fn clear_pool(&self) {
        self.buf_pool.lock().expect("bq buf pool").clear();
    }
}

struct BqEncState {
    pq: crate::wire::bqparquet::ParquetEncoder,
    file_rows: u64,
    pushed_rows: u64,
    total_bytes: u64,
}

struct SharedBqWriter {
    hub: Arc<SharedBqHub>,
    enc: std::sync::Mutex<BqEncState>,
    pg_plan: Option<Arc<crate::wire::bqparquet::PgPqPlan>>,
    data_out: crate::wire::bqparquet::SharedBuf,
    seal_lock: tokio::sync::Mutex<()>,
    pending_jobs: std::sync::Mutex<std::collections::VecDeque<PendingJob>>,
    active_loaders: std::sync::atomic::AtomicUsize,
    aborted: std::sync::atomic::AtomicBool,
    t_transcode_ns: std::sync::atomic::AtomicU64,
    t_seal_wait_ns: std::sync::atomic::AtomicU64,
}

impl SharedBqWriter {
    async fn seal_file(&self, final_seal: bool) -> Result<()> {
        if !final_seal && !self.data_out.has_ready() {
            return Ok(());
        }
        let t_wait = std::time::Instant::now();
        let _seal = crate::shutdown::race_exit(self.seal_lock.lock())
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())?;
        if !final_seal && !self.data_out.has_ready() {
            return Ok(());
        }
        if self.enc.lock().expect("bq pq enc").file_rows == 0 {
            return Ok(());
        }
        let permit = crate::shutdown::race_exit(self.hub.upload_sem.clone().acquire_owned())
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())?
            .map_err(|_| Error::Transfer("bigquery upload semaphore closed".into()))?;
        let (expect_rows, raw) = {
            let mut st = self.enc.lock().expect("bq pq enc");
            if st.file_rows == 0 {
                drop(permit);
                return Ok(());
            }
            st.pq.finish_file()?;
            let rows = st.file_rows;
            st.file_rows = 0;
            let raw = if final_seal {
                st.pq.out.take_all()
            } else {
                let repl = self.hub.take_buf();
                st.pq.out.take_file_recycled(repl)
            };
            st.total_bytes += raw.len() as u64;
            (rows, raw)
        };
        self.t_seal_wait_ns.fetch_add(
            t_wait.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        let parquet_bytes = if final_seal {
            bytes::Bytes::from(raw)
        } else {
            bytes::Bytes::from_owner(RecycleBqBuf {
                buf: raw,
                pool: self.hub.buf_pool.clone(),
                max_pool: self.hub.max_pool,
                max_cap: self.hub.buf_max_cap,
            })
        };
        let seq = self
            .hub
            .next_file
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let slot_idx = seq % self.hub.staging_pool;
        let table = format!("{}_{slot_idx}", self.hub.staging_base);
        {
            let mut reg = self.hub.registry.lock().expect("registry lock");
            if !reg.iter().any(|t| t == &table) {
                reg.push(table.clone());
            }
        }
        let mut job_config = self.hub.base_config.clone();
        job_config["configuration"]["load"]["destinationTable"]["tableId"] = json!(table);
        let hub = self.hub.clone();
        let conn = self.hub.conn.clone();
        let live = Arc::new(std::sync::Mutex::new((String::new(), None)));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (task_live, task_stop) = (live.clone(), stop.clone());
        let pending = PendingJob {
            job: live,
            stop,
            handle: pipe::JoinOnce::new(tokio::spawn(async move {
                let keep_for_retry = final_seal && parquet_bytes.len() <= SEND_THRESHOLD;
                let injected_err = if keep_for_retry {
                    injected(BulkJob::Load, "apitap_injected_load")
                } else {
                    None
                };
                let keep: Option<bytes::Bytes> = keep_for_retry.then(|| parquet_bytes.clone());
                let mut first_done_job: Option<Value> = None;
                if injected_err.is_some() {
                    *task_live.lock().expect("job lock") =
                        ("apitap_injected_load".to_string(), None);
                    drop(parquet_bytes);
                    drop(permit);
                } else {
                    if task_stop.load(std::sync::atomic::Ordering::SeqCst) {
                        drop(parquet_bytes);
                        drop(permit);
                        return Err(crate::pipe::cancelled());
                    }
                    hub.pace_slot(slot_idx).await;
                    let upload_res =
                        upload_multipart_parquet(&conn, &job_config, parquet_bytes, &table).await;
                    // Drop permit immediately after HTTP POST completes (before polling),
                    // and `parquet_bytes` was moved into `upload_multipart_parquet` so
                    // rotated buffers recycle right away.
                    drop(permit);
                    let job = upload_res?;
                    let job_id = job["jobReference"]["jobId"]
                        .as_str()
                        .ok_or_else(|| Error::Transfer("bigquery job response missing jobId".into()))?
                        .to_string();
                    let loc = job["jobReference"]["location"].as_str().map(str::to_string);
                    *task_live.lock().expect("job lock") = (job_id, loc);
                    if job["status"]["state"].as_str() == Some("DONE") {
                        first_done_job = Some(job);
                    }
                }
                let mut first = injected_err;
                let first_poll = std::sync::atomic::AtomicBool::new(true);
                let (conn, live, keep, job_config, first_poll, table, hub) =
                    (&conn, &task_live, &keep, &job_config, &first_poll, &table, &hub);
                let done = job_with_retry(
                    400,
                    || keep.is_some() && !task_stop.load(std::sync::atomic::Ordering::SeqCst),
                    |how| {
                        let first = first.take();
                        let mut first_done = first_done_job.take();
                        Box::pin(async move {
                            if let Some(e) = first {
                                return Err(e);
                            }
                            if how == Retry::NewId {
                                let bytes = keep.clone().unwrap_or_default();
                                hub.pace_slot(slot_idx).await;
                                let job = upload_multipart_parquet(conn, job_config, bytes, table)
                                    .await
                                    .map_err(|e| ScriptErr::Final(e.to_string()))?;
                                let id = job["jobReference"]["jobId"]
                                    .as_str()
                                    .ok_or_else(|| {
                                        ScriptErr::Final("bigquery job response missing jobId".into())
                                    })?
                                    .to_string();
                                let loc = job["jobReference"]["location"].as_str().map(str::to_string);
                                *live.lock().expect("job lock") = (id.clone(), loc.clone());
                                if job["status"]["state"].as_str() == Some("DONE") {
                                    if let Some(err) = job["status"]["errorResult"].as_object() {
                                        return Err(ScriptErr::Failed(format!(
                                            "bigquery job {id} failed: {}",
                                            serde_json::to_string(err).unwrap_or_default()
                                        )));
                                    }
                                    return Ok(job);
                                }
                                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                                return conn.poll(&id, loc.as_deref()).await;
                            }
                            if let Some(job) = first_done.take() {
                                if let Some(err) = job["status"]["errorResult"].as_object() {
                                    let id = live.lock().expect("job lock").0.clone();
                                    return Err(ScriptErr::Failed(format!(
                                        "bigquery job {id} failed: {}",
                                        serde_json::to_string(err).unwrap_or_default()
                                    )));
                                }
                                return Ok(job);
                            }
                            if first_poll.swap(false, std::sync::atomic::Ordering::Relaxed) {
                                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                            }
                            let (id, loc) = live.lock().expect("job lock").clone();
                            conn.poll(&id, loc.as_deref()).await
                        })
                    },
                )
                .await
                .map_err(ScriptErr::into_error)?;
                let job_id = live.lock().expect("job lock").0.clone();
                let out_rows: u64 = done["statistics"]["load"]["outputRows"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                if out_rows != expect_rows {
                    return Err(Error::Transfer(format!(
                        "bigquery load job {job_id} landed {out_rows} rows, worker \
                         sent {expect_rows} — refusing to continue on a partial load"
                    )));
                }
                Ok(out_rows)
            })),
        };
        self.pending_jobs
            .lock()
            .expect("bq slot jobs")
            .push_back(pending);
        Ok(())
    }
}

struct ParquetLoaderState {
    slot: Arc<SharedBqWriter>,
    framer: crate::wire::bqparquet::PgParquetFramer,
    cursor: crate::wire::bqparquet::PgCopyCursor,
    pg_budget: usize,
    own_rows: u64,
    released_slot: bool,
    claimed_slot: bool,
}

struct CsvLoaderState {
    job_config: Value,
    /// This worker's OWN staging table: BigQuery rate-limits table update
    /// operations PER TABLE (~1.5/s) — many workers' load jobs against one
    /// shared staging tripped rateLimitExceeded at 10M rows. finalize copies
    /// every worker staging into the final table in ONE copy job.
    staging_table: String,
    registry: Arc<std::sync::Mutex<Vec<String>>>,
    registered: bool,
    stale_dropped: bool,
    csv_null_marker: bool,
    delivered: Arc<Vec<Delivered>>,
    cursor: Option<(usize, bool)>,
    local_wm: Option<String>,
    shared_wm: Arc<std::sync::Mutex<Option<String>>>,
    /// Rows in the CURRENT file (cross-checked against its job's outputRows).
    file_rows: u64,
    last_seal: std::time::Instant,
    /// APITAP_DEBUG=1: cumulative per-phase wall time, reported at finish.
    t_transcode: std::time::Duration,
    t_gzip: std::time::Duration,
    t_upload: std::time::Duration,
    gz: flate2::write::GzEncoder<Vec<u8>>,
    session_uri: Option<String>,
    offset: u64,
    /// Bytes already handed to intermediate PUTs (completed or in-flight) in the current file.
    queued_bytes: u64,
    /// Overlap at most one 8 MiB resumable PUT when above the 256 MiB cage.
    overlap_upload: bool,
    inflight_put: Option<tokio::task::JoinHandle<Result<u64>>>,
    rows: u64,
    ndjson: Vec<u8>,
    scratch: Vec<u8>,
}

enum BqLoaderMode {
    Parquet(ParquetLoaderState),
    Csv(Box<CsvLoaderState>),
}

pub(crate) struct BqLoader {
    conn: BqConn,
    /// Completed files' jobs, polling in the background while later files
    /// stream — each resolves to its committed row count. `await_jobs` empties
    /// it one handle at a time and `quiesce` drains what is left, so no handle
    /// is ever dropped while its job can still run.
    pending_jobs: std::collections::VecDeque<PendingJob>,
    mode: BqLoaderMode,
    quiesce_incomplete: Arc<std::sync::atomic::AtomicBool>,
}

/// PUT one zero-copy [`bytes::Bytes`] chunk at `offset` against an already-opened
/// resumable upload `uri`, returning the new persisted offset and (on final chunk)
/// the created load-job JSON.
async fn put_chunk_uri(
    conn: &BqConn,
    uri: &str,
    mut offset: u64,
    mut chunk: bytes::Bytes,
    total: Option<u64>,
) -> Result<(u64, Option<Value>)> {
    let mut stalls = 0u32;
    loop {
        let end = offset + chunk.len() as u64;
        let range = match total {
            Some(t) if chunk.is_empty() => format!("bytes */{t}"),
            Some(t) => format!("bytes {offset}-{}/{t}", end - 1),
            None => format!("bytes {offset}-{}/*", end - 1),
        };
        // Re-PUTting a byte range is idempotent in the resumable protocol, so
        // transient network errors, 5xx AND throttles get paced retries. The
        // throttle case matters as much as the 5xx one and does not look like
        // it: BigQuery says 403 `rateLimitExceeded` or 429, both of which
        // `is_server_error()` reads as success-to-fail-on.
        let mut resp = None;
        for attempt in 0..5u32 {
            let r = conn
                .client
                .put(uri)
                .bearer_auth(conn.bearer().await?)
                .header("Content-Range", range.clone())
                .header("Content-Length", chunk.len().to_string())
                .body(chunk.clone())
                .send()
                .await;
            match r {
                Ok(r) if attempt < 4 && throttled_or_transient(&r) => {}
                Ok(r) => {
                    resp = Some(r);
                    break;
                }
                Err(e) if attempt < 4 => {
                    let _ = e; // transient; retried below
                }
                // http::why leaves the URL out: the session URI's
                // upload_id authorises the upload (P2).
                Err(e) => return Err(upload_err(e)),
            }
            tokio::time::sleep(std::time::Duration::from_millis(400u64 << attempt)).await;
        }
        let resp = resp.ok_or_else(|| {
            Error::Transfer("bigquery upload chunk: retries exhausted".into())
        })?;
        let status = resp.status().as_u16();
        match (status, total) {
            // 308 = upload incomplete; its Range says how much the server
            // PERSISTED, which the protocol allows to be less than was sent.
            // The offset jumped to the chunk's end regardless, the next chunk
            // went to a gap, and the final PUT failed as "unexpected status
            // 308" — a whole load lost on a recoverable answer (P2, R2-26 L2).
            (308, None) => {
                let persisted =
                    persisted_from(resp.headers().get("range").and_then(|v| v.to_str().ok()));
                if persisted >= end {
                    return Ok((end, None));
                }
                if persisted < offset || stalls >= 3 {
                    return Err(Error::Transfer(format!(
                        "bigquery upload chunk: the session persisted {persisted} bytes of \
                         {end} after {} re-sends — resumable session out of sync",
                        stalls
                    )));
                }
                stalls += 1;
                chunk = chunk.slice((persisted - offset) as usize..);
                offset = persisted;
                continue;
            }
            (200 | 201, Some(_)) => {
                let body = body_text(resp, "upload chunk").await?;
                let v: Value = serde_json::from_str(&body)
                    .map_err(|e| Error::Transfer(format!("bigquery job response: {e}")))?;
                return Ok((end, Some(v)));
            }
            _ => {
                let body = resp.text().await.unwrap_or_default();
                return Err(Error::Transfer(format!(
                    "bigquery upload chunk unexpected status {status}: {}",
                    body.trim()
                )));
            }
        }
    }
}

impl BqLoader {
    fn open_parquet(
        conn: BqConn,
        slot: Arc<SharedBqWriter>,
        ncols: usize,
        pg_budget: usize,
        quiesce_incomplete: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            conn,
            pending_jobs: std::collections::VecDeque::new(),
            mode: BqLoaderMode::Parquet(ParquetLoaderState {
                slot,
                framer: crate::wire::bqparquet::PgParquetFramer::new(ncols),
                cursor: crate::wire::bqparquet::PgCopyCursor::default(),
                pg_budget,
                own_rows: 0,
                released_slot: false,
                claimed_slot: false,
            }),
            quiesce_incomplete,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn open_csv(
        conn: BqConn,
        base_config: &Value,
        staging_table: String,
        registry: Arc<std::sync::Mutex<Vec<String>>>,
        delivered: Arc<Vec<Delivered>>,
        csv_null_marker: bool,
        cursor: Option<(usize, bool)>,
        shared_wm: Arc<std::sync::Mutex<Option<String>>>,
        quiesce_incomplete: Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<Self> {
        let mut job_config = base_config.clone();
        job_config["configuration"]["load"]["destinationTable"]["tableId"] = json!(staging_table);
        let overlap_upload =
            crate::pipeline::mem_limit_bytes().is_none_or(|m| m > 256 * 1024 * 1024);
        Ok(Self {
            conn,
            pending_jobs: std::collections::VecDeque::new(),
            quiesce_incomplete,
            mode: BqLoaderMode::Csv(Box::new(CsvLoaderState {
                job_config,
                staging_table,
                registry,
                registered: false,
                stale_dropped: false,
                csv_null_marker,
                delivered,
                cursor,
                local_wm: None,
                shared_wm,
                file_rows: 0,
                last_seal: std::time::Instant::now(),
                t_transcode: Default::default(),
                t_gzip: Default::default(),
                t_upload: Default::default(),
                gz: flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast()),
                session_uri: None,
                offset: 0,
                queued_bytes: 0,
                overlap_upload,
                inflight_put: None,
                rows: 0,
                ndjson: Vec::new(),
                scratch: Vec::new(),
            })),
        })
    }

    fn drain_slot_jobs(
        slot: &SharedBqWriter,
        dst: &mut std::collections::VecDeque<PendingJob>,
    ) {
        let mut g = slot.pending_jobs.lock().expect("bq slot jobs");
        while let Some(j) = g.pop_front() {
            dst.push_back(j);
        }
    }

    /// Open a resumable session (CSV lane), retrying the throttles BigQuery answers job
    /// creation with.
    async fn csv_begin_session(conn: &BqConn, csv: &mut CsvLoaderState) -> Result<()> {
        let mut attempt = 0u32;
        loop {
            match Self::csv_begin_session_once(conn, csv).await {
                Ok(()) => return Ok(()),
                Err(Error::Transfer(m)) if attempt < 5 && retryable(&m) => {
                    attempt += 1;
                    crate::progress::note(&format!(
                        "bigquery throttled the load-job start, retry {attempt}/5 in {}ms",
                        400u64 << attempt
                    ));
                    tokio::time::sleep(std::time::Duration::from_millis(400u64 << attempt)).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    async fn csv_begin_session_once(conn: &BqConn, csv: &mut CsvLoaderState) -> Result<()> {
        if !csv.stale_dropped {
            conn.table_delete(&csv.staging_table).await?;
            csv.stale_dropped = true;
        }
        let uri = resumable_begin_once(conn, &csv.job_config).await?;
        csv.session_uri = Some(uri);
        Ok(())
    }

    async fn csv_settle_inflight_put(csv: &mut CsvLoaderState) -> Result<()> {
        if let Some(h) = csv.inflight_put.take() {
            let next_offset = h
                .await
                .map_err(|e| Error::Transfer(format!("bigquery upload task: {e}")))??;
            csv.offset = next_offset;
        }
        Ok(())
    }

    async fn csv_put_chunk(
        conn: &BqConn,
        csv: &mut CsvLoaderState,
        chunk: bytes::Bytes,
        total: Option<u64>,
    ) -> Result<Option<Value>> {
        Self::csv_settle_inflight_put(csv).await?;
        if csv.session_uri.is_none() {
            Self::csv_begin_session(conn, csv).await?;
        }
        let uri = csv.session_uri.clone().expect("session begun above");
        let (next_offset, job) = put_chunk_uri(conn, &uri, csv.offset, chunk, total).await?;
        csv.offset = next_offset;
        Ok(job)
    }

    /// Close the CURRENT CSV/gzip file: final PUT, then poll its load job in a
    /// background task so the next file streams while BigQuery parses this one.
    async fn csv_seal_file(
        conn: &BqConn,
        csv: &mut CsvLoaderState,
        pending_jobs: &mut std::collections::VecDeque<PendingJob>,
    ) -> Result<()> {
        Self::csv_settle_inflight_put(csv).await?;
        if !csv.registered {
            csv.registry
                .lock()
                .expect("registry lock")
                .push(csv.staging_table.clone());
            csv.registered = true;
        }
        let tail = bytes::Bytes::from(
            std::mem::replace(
                &mut csv.gz,
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast()),
            )
            .finish()
            .map_err(|e| Error::Transfer(format!("gzip finish: {e}")))?,
        );
        let total = csv.offset + tail.len() as u64;
        let keep = (csv.offset == 0 && tail.len() <= SEND_THRESHOLD).then(|| tail.clone());
        let injected_err = if keep.is_some() {
            injected(BulkJob::Load, "apitap_injected_load")
        } else {
            None
        };
        let (job_id, location) = if injected_err.is_some() {
            if !csv.stale_dropped {
                conn.table_delete(&csv.staging_table).await?;
                csv.stale_dropped = true;
            }
            if let Some(uri) = csv.session_uri.take() {
                if let Ok(token) = conn.bearer().await {
                    let _ = conn.client.delete(uri).bearer_auth(token).send().await;
                }
            }
            ("apitap_injected_load".to_string(), None)
        } else {
            let job = Self::csv_put_chunk(conn, csv, tail, Some(total))
                .await?
                .ok_or_else(|| Error::Transfer("bigquery final chunk returned no job".into()))?;
            let job_id = job["jobReference"]["jobId"]
                .as_str()
                .ok_or_else(|| Error::Transfer("bigquery job response missing jobId".into()))?
                .to_string();
            (
                job_id,
                job["jobReference"]["location"].as_str().map(str::to_string),
            )
        };
        let conn_bg = conn.clone();
        let job_config = csv.job_config.clone();
        let expect_rows = csv.file_rows;
        let live = Arc::new(std::sync::Mutex::new((job_id, location)));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (task_live, task_stop) = (live.clone(), stop.clone());
        let pending = PendingJob {
            job: live,
            stop,
            handle: pipe::JoinOnce::new(tokio::spawn(async move {
                let mut first = injected_err;
                let (conn, live, keep, job_config) = (&conn_bg, &task_live, &keep, &job_config);
                let done = job_with_retry(
                    400,
                    || keep.is_some() && !task_stop.load(std::sync::atomic::Ordering::SeqCst),
                    |how| {
                        let first = first.take();
                        Box::pin(async move {
                            if let Some(e) = first {
                                return Err(e);
                            }
                            if how == Retry::NewId {
                                let bytes = keep.as_deref().unwrap_or_default();
                                let job = upload_whole(conn, job_config, bytes)
                                    .await
                                    .map_err(|e| ScriptErr::Final(e.to_string()))?;
                                let id = job["jobReference"]["jobId"]
                                    .as_str()
                                    .ok_or_else(|| {
                                        ScriptErr::Final("bigquery job response missing jobId".into())
                                    })?
                                    .to_string();
                                *live.lock().expect("job lock") = (
                                    id,
                                    job["jobReference"]["location"].as_str().map(str::to_string),
                                );
                            }
                            let (id, loc) = live.lock().expect("job lock").clone();
                            conn.poll(&id, loc.as_deref()).await
                        })
                    },
                )
                .await
                .map_err(ScriptErr::into_error)?;
                let job_id = live.lock().expect("job lock").0.clone();
                let out_rows: u64 = done["statistics"]["load"]["outputRows"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                if out_rows != expect_rows {
                    return Err(Error::Transfer(format!(
                        "bigquery load job {job_id} landed {out_rows} rows, worker \
                         sent {expect_rows} — refusing to continue on a partial load"
                    )));
                }
                Ok(out_rows)
            })),
        };
        pending_jobs.push_back(pending);
        csv.session_uri = None;
        csv.offset = 0;
        csv.queued_bytes = 0;
        csv.file_rows = 0;
        Ok(())
    }

    async fn csv_drain_aligned(conn: &BqConn, csv: &mut CsvLoaderState) -> Result<()> {
        loop {
            let ready = csv.gz.get_ref().len();
            if ready < SEND_THRESHOLD {
                return Ok(());
            }
            let take = (ready / UPLOAD_ALIGN) * UPLOAD_ALIGN;
            let chunk = bytes::Bytes::from(csv.gz.get_mut().drain(..take).collect::<Vec<u8>>());
            Self::csv_settle_inflight_put(csv).await?;
            if csv.session_uri.is_none() {
                Self::csv_begin_session(conn, csv).await?;
            }
            let uri = csv.session_uri.clone().expect("session begun above");
            let chunk_len = chunk.len() as u64;
            csv.queued_bytes += chunk_len;
            if csv.overlap_upload {
                let conn_bg = conn.clone();
                let offset = csv.offset;
                csv.inflight_put = Some(tokio::spawn(async move {
                    let (next_offset, _) =
                        put_chunk_uri(&conn_bg, &uri, offset, chunk, None).await?;
                    Ok(next_offset)
                }));
            } else {
                let (next_offset, _) = put_chunk_uri(conn, &uri, csv.offset, chunk, None).await?;
                csv.offset = next_offset;
            }
        }
    }

    async fn csv_drain_and_maybe_rotate(
        conn: &BqConn,
        csv: &mut CsvLoaderState,
        pending_jobs: &mut std::collections::VecDeque<PendingJob>,
    ) -> Result<()> {
        let t_up = std::time::Instant::now();
        Self::csv_drain_aligned(conn, csv).await?;
        let file_bytes = csv.queued_bytes + csv.gz.get_ref().len() as u64;
        if file_bytes >= ROTATE_HARD_BYTES
            || (file_bytes >= ROTATE_BYTES && csv.last_seal.elapsed().as_secs() >= ROTATE_SECS)
        {
            Self::csv_seal_file(conn, csv, pending_jobs).await?;
            csv.last_seal = std::time::Instant::now();
        }
        csv.t_upload += t_up.elapsed();
        Ok(())
    }

    /// Wait for every sealed file's load job, in seal order, and add up the rows
    /// it committed.
    ///
    /// Each handle LEAVES `jobs` as it is awaited, so an error part-way through
    /// leaves every un-awaited handle owned by the caller — `quiesce` then
    /// cancels them and waits for them to be TERMINAL. `mem::take` here would
    /// hand them all to the loop, and the early return would DROP them: a
    /// dropped `JoinHandle` is detached on tokio, so the job keeps loading while
    /// `pipeline::run`'s error arm runs `discard()` underneath it, and a job
    /// still PENDING re-creates the staging table it dropped (CREATE_IF_NEEDED,
    /// `bq_job_config`) — the next run then refuses it with `locked:`.
    async fn await_jobs(jobs: &mut std::collections::VecDeque<PendingJob>) -> Result<u64> {
        let mut committed = 0u64;
        // pop_front, not remove(0): each removal shifted the rest (P-e).
        while let Some(p) = jobs.front_mut() {
            // Keep `p` in `jobs` until joined so `quiesce()` still sees it on exit.
            let joined = p
                .handle
                .wait_or_exit()
                .await
                .map_err(|()| crate::pipeline::bootstrap_exit_error())?;
            let _ = jobs.pop_front();
            committed += joined
                .ok_or_else(|| Error::Transfer("bigquery job task had already been joined".into()))?
                .map_err(|e| Error::Transfer(format!("bigquery job task: {e}")))??;
        }
        Ok(committed)
    }

    /// Seal the last file, wait for every job, and only then advance the staged
    /// watermark. Every `?` here leaves through `finish`, which quiesces.
    async fn commit(&mut self) -> Result<u64> {
        match &mut self.mode {
            BqLoaderMode::Parquet(pq_l) => {
                pq_l.released_slot = true;
                let prev = pq_l
                    .slot
                    .active_loaders
                    .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                if prev > 1 {
                    return Ok(pq_l.own_rows);
                }
                pq_l.claimed_slot = true;
                if pq_l
                    .slot
                    .aborted
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    Self::drain_slot_jobs(&pq_l.slot, &mut self.pending_jobs);
                    return Err(crate::pipe::cancelled());
                }
                if let Err(e) = pq_l.slot.seal_file(true).await {
                    Self::drain_slot_jobs(&pq_l.slot, &mut self.pending_jobs);
                    return Err(e);
                }
                Self::drain_slot_jobs(&pq_l.slot, &mut self.pending_jobs);
                let t_poll = std::time::Instant::now();
                let n_jobs = self.pending_jobs.len();
                let committed = Self::await_jobs(&mut self.pending_jobs).await?;
                let (pushed_rows, total_bytes, wm) = {
                    let mut st = pq_l.slot.enc.lock().expect("bq pq enc");
                    (st.pushed_rows, st.total_bytes, st.pq.wm.take())
                };
                if std::env::var("APITAP_DEBUG").is_ok() {
                    eprintln!(
                        "[bq pq-writer] rows={} files={n_jobs} bytes_mb={:.1} transcode={:.2}s \
                         seal_wait={:.2}s job_wait={:.2}s",
                        pushed_rows,
                        total_bytes as f64 / (1024.0 * 1024.0),
                        pq_l.slot
                            .t_transcode_ns
                            .load(std::sync::atomic::Ordering::Relaxed) as f64
                            / 1e9,
                        pq_l.slot
                            .t_seal_wait_ns
                            .load(std::sync::atomic::Ordering::Relaxed) as f64
                            / 1e9,
                        t_poll.elapsed().as_secs_f64(),
                    );
                }
                if committed != pushed_rows {
                    return Err(Error::Transfer(format!(
                        "bigquery load jobs landed {committed} rows, writer sent {pushed_rows} — \
                         refusing to continue on a partial load"
                    )));
                }
                if let (Some((_, numeric)), Some(local)) = (pq_l.slot.hub.cursor, wm) {
                    let mut shared = pq_l.slot.hub.shared_wm.lock().expect("wm lock");
                    *shared = wm_max(shared.take(), Some(local), numeric);
                }
                Ok(pq_l.own_rows)
            }
            BqLoaderMode::Csv(csv) => {
                if csv.file_rows > 0 || csv.session_uri.is_some() || csv.inflight_put.is_some() {
                    Self::csv_seal_file(&self.conn, csv, &mut self.pending_jobs).await?;
                }
                let t_poll = std::time::Instant::now();
                let n_jobs = self.pending_jobs.len();
                let committed = Self::await_jobs(&mut self.pending_jobs).await?;
                if std::env::var("APITAP_DEBUG").is_ok() {
                    eprintln!(
                        "[bq loader] rows={} files={n_jobs} transcode={:.1}s gzip={:.1}s \
                         upload={:.1}s job_wait={:.1}s",
                        csv.rows,
                        csv.t_transcode.as_secs_f64(),
                        csv.t_gzip.as_secs_f64(),
                        csv.t_upload.as_secs_f64(),
                        t_poll.elapsed().as_secs_f64(),
                    );
                }
                if committed != csv.rows {
                    return Err(Error::Transfer(format!(
                        "bigquery load jobs landed {committed} rows, worker sent {} — \
                         refusing to continue on a partial load",
                        csv.rows
                    )));
                }
                if let (Some((_, numeric)), Some(local)) = (csv.cursor, csv.local_wm.take()) {
                    let mut shared = csv.shared_wm.lock().expect("wm lock");
                    *shared = wm_max(shared.take(), Some(local), numeric);
                }
                Ok(committed)
            }
        }
    }

    /// Bring every load job this loader submitted to a TERMINAL state and drop
    /// the resumable session. `abort` is this plus the cause; `finish`'s error
    /// arms run it too, because `finish` consumed the loader and cannot leave
    /// the work to `abort`.
    async fn quiesce(&mut self) {
        match &mut self.mode {
            BqLoaderMode::Parquet(pq_l) => {
                if !pq_l.released_slot {
                    pq_l.slot
                        .aborted
                        .store(true, std::sync::atomic::Ordering::Release);
                    let prev = pq_l
                        .slot
                        .active_loaders
                        .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                    pq_l.released_slot = true;
                    if prev == 1 {
                        pq_l.claimed_slot = true;
                    }
                }
                if pq_l.claimed_slot {
                    Self::drain_slot_jobs(&pq_l.slot, &mut self.pending_jobs);
                }
            }
            BqLoaderMode::Csv(csv) => {
                if let Some(h) = csv.inflight_put.take() {
                    h.abort();
                    let _ = h.await;
                }
            }
        }
        let exit_dl = crate::shutdown::process_exit_requested().then(|| tokio::time::Instant::now() + crate::shutdown::exit_remaining_reserved(std::time::Duration::from_millis(4500), crate::shutdown::EXIT_MARKER_RESERVE));
        let jobs: Vec<PendingJob> = std::mem::take(&mut self.pending_jobs).into_iter().collect();
        let csv_uri = match &mut self.mode {
            BqLoaderMode::Csv(csv) => csv.session_uri.take(),
            BqLoaderMode::Parquet(_) => None,
        };
        if let Some(dl) = exit_dl {
            let conn = &self.conn;
            for p in &jobs { p.stop.store(true, std::sync::atomic::Ordering::SeqCst); }
            let phase1_ids: Vec<(String, Option<String>)> = jobs.iter().map(|p| p.job.lock().expect("job lock").clone()).collect();
            let cancels = futures::future::join_all(phase1_ids.iter().filter(|(id, _)| !id.is_empty()).map(|(id, loc)| {
                let q = loc.as_deref().map(|l| format!("?location={}", crate::sink::s3::enc_seg(l))).unwrap_or_default();
                crate::shutdown::timeout_deadline(Some(dl), conn.api(reqwest::Method::POST, format!("{}/projects/{}/jobs/{}/cancel{q}", conn.api_base(), conn.project, id), None))
            }));
            let del_csv = async {
                if let Some(uri) = csv_uri {
                    let _ = crate::shutdown::timeout_deadline(Some(dl), async {
                        if let Ok(token) = conn.bearer().await { let _ = conn.client.delete(uri).bearer_auth(token).send().await; }
                    }).await;
                }
            };
            let _ = tokio::join!(cancels, del_csv);
            let outcomes = futures::future::join_all(jobs.into_iter().zip(phase1_ids).map(|(mut p, (p1_id, _))| async move {
                let mut incomplete = false;
                let rem = dl.saturating_duration_since(tokio::time::Instant::now());
                if matches!(p.handle.join_or_abort(rem).await, Some(Err(je)) if je.is_cancelled()) { incomplete = true; }
                let (id, location) = p.job.lock().expect("job lock").clone();
                if !id.is_empty() {
                    let q = location.as_deref().map(|l| format!("?location={}", crate::sink::s3::enc_seg(l))).unwrap_or_default();
                    if id != p1_id {
                        let _ = crate::shutdown::timeout_deadline(Some(dl), conn.api(reqwest::Method::POST, format!("{}/projects/{}/jobs/{}/cancel{q}", conn.api_base(), conn.project, id), None)).await;
                    }
                    match crate::shutdown::timeout_deadline(Some(dl), conn.poll(&id, location.as_deref())).await {
                        Ok(Ok(_)) | Ok(Err(ScriptErr::Failed(_))) => {}
                        _ => incomplete = true,
                    }
                }
                incomplete
            })).await;
            if outcomes.into_iter().any(|b| b) {
                self.quiesce_incomplete.store(true, std::sync::atomic::Ordering::Release);
            }
            return;
        }
        // Sealed files' jobs may already have committed into STAGING — harmless,
        // staging never reaches the final table on a failed run and the caller's
        // discard drops it. What must NOT happen is a job outliving `discard`
        // and re-creating a dropped table (CREATE_IF_NEEDED), so every job is
        // cancelled and then awaited to DONE before this returns.
        for mut p in jobs {
            // No new job for the file from here on (a retry after a
            // transient failure would start one this cancel never saw).
            p.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let (id, location) = p.job.lock().expect("job lock").clone();
            if !id.is_empty() {
                let loc = location
                    .as_deref()
                    .map(|l| format!("?location={}", crate::sink::s3::enc_seg(l)))
                    .unwrap_or_default();
                // best effort: jobs.cancel is asynchronous and may not stop a load job
                let _ = self.conn.api(reqwest::Method::POST, format!("{}/projects/{}/jobs/{}/cancel{loc}", self.conn.api_base(), self.conn.project, id), None).await;
            }
            // MANDATORY: return only once the job is TERMINAL (DONE, succeeded
            // or failed), so discard deletes a table no job can re-create.
            let _ = p.handle.join().await;
            // One extra poll: a transient error in the background task, or a
            // task aborted with the runtime, must not leave the end unproven.
            // The file's job as it stands now (a retry or just-finished POST may
            // have installed an id between the cancel and the join).
            let (id, location) = p.job.lock().expect("job lock").clone();
            if !id.is_empty() {
                let _ = self.conn.poll_job(&id, location.as_deref()).await;
            }
        }
        // Cancel the resumable session (CSV lane) so BigQuery DISCARDS the partial
        // upload — never finalize it into a load job.
        if let Some(uri) = csv_uri {
            if let Ok(token) = self.conn.bearer().await {
                let _ = self.conn.client.delete(uri).bearer_auth(token).send().await;
            }
        }
    }
}

impl Loader for BqLoader {
    fn framed_capable(&self) -> bool {
        matches!(self.mode, BqLoaderMode::Parquet(_))
    }

    async fn send_framed(
        &mut self,
        win: &[u8],
    ) -> Result<(usize, crate::wire::arrowcol::FramedPush)> {
        let BqLoaderMode::Parquet(pq_l) = &mut self.mode else {
            unreachable!("framed_capable");
        };
        let t0 = std::time::Instant::now();
        if let Some(plan) = &pq_l.slot.pg_plan {
            use crate::wire::arrowcol::FramedPush;
            use crate::wire::bqparquet::PgStageStop;
            let mut pos = 0usize;
            loop {
                let (next_pos, stop) =
                    pq_l.framer
                        .stage_pg_batch(win, pos, plan, pq_l.pg_budget)?;
                pos = next_pos;
                if pq_l.framer.st_rows() > 0 {
                    let batch_n = pq_l.framer.st_rows() as u64;
                    let mut st = pq_l.slot.enc.lock().expect("bq pq enc");
                    st.pq.push_pg_staged(win, &mut pq_l.framer)?;
                    st.file_rows += batch_n;
                    st.pushed_rows += batch_n;
                    pq_l.pg_budget = st.pq.rg_budget_rem();
                    drop(st);
                    pq_l.own_rows += batch_n;
                    crate::progress::add_rows(batch_n);
                }
                match stop {
                    PgStageStop::Full | PgStageStop::Trailer => {}
                    PgStageStop::NeedMore => {
                        pq_l.slot.t_transcode_ns.fetch_add(
                            t0.elapsed().as_nanos() as u64,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        pq_l.slot.seal_file(false).await?;
                        return Ok((pos, FramedPush::NeedMore));
                    }
                    PgStageStop::Control => {
                        pq_l.slot.t_transcode_ns.fetch_add(
                            t0.elapsed().as_nanos() as u64,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        pq_l.slot.seal_file(false).await?;
                        return Ok((pos, FramedPush::Control));
                    }
                    PgStageStop::Straddle(left) => {
                        pq_l.slot.t_transcode_ns.fetch_add(
                            t0.elapsed().as_nanos() as u64,
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        pq_l.slot.seal_file(false).await?;
                        return Ok((pos, FramedPush::Straddle(left)));
                    }
                }
            }
        }
        let (consumed, state, added) = {
            let mut st = pq_l.slot.enc.lock().expect("bq pq enc");
            let (consumed, state, added) = st.pq.push_pg_framed(&mut pq_l.framer, win)?;
            st.file_rows += added;
            st.pushed_rows += added;
            (consumed, state, added)
        };
        pq_l.own_rows += added;
        if added > 0 {
            crate::progress::add_rows(added);
        }
        pq_l.slot.t_transcode_ns.fetch_add(
            t0.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        pq_l.slot.seal_file(false).await?;
        Ok((consumed, state))
    }

    fn parquet_direct_capable(&self) -> bool {
        matches!(self.mode, BqLoaderMode::Parquet(_))
    }

    fn with_parquet_encoder<R>(
        &mut self,
        f: impl FnOnce(&mut crate::wire::bqparquet::ParquetEncoder) -> Result<(u64, R)>,
    ) -> Result<R> {
        let BqLoaderMode::Parquet(pq_l) = &mut self.mode else {
            unreachable!("parquet_direct_capable");
        };
        let t0 = std::time::Instant::now();
        let (added, out) = {
            let mut st = pq_l.slot.enc.lock().expect("bq pq enc");
            let (added, out) = f(&mut st.pq)?;
            st.file_rows += added;
            st.pushed_rows += added;
            (added, out)
        };
        pq_l.own_rows += added;
        pq_l.slot.t_transcode_ns.fetch_add(
            t0.elapsed().as_nanos() as u64,
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok(out)
    }

    async fn flush_parquet_parts(&mut self) -> Result<()> {
        if let BqLoaderMode::Parquet(pq_l) = &mut self.mode {
            pq_l.slot.seal_file(false).await?;
        }
        Ok(())
    }

    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        use std::io::Write;
        let t0 = std::time::Instant::now();
        match &mut self.mode {
            BqLoaderMode::Parquet(pq_l) => {
                let added = {
                    let mut st = pq_l.slot.enc.lock().expect("bq pq enc");
                    let added = st.pq.push_via_cursor(&mut pq_l.cursor, &buf)?;
                    st.file_rows += added;
                    st.pushed_rows += added;
                    added
                };
                pq_l.own_rows += added;
                pq_l.slot.t_transcode_ns.fetch_add(
                    t0.elapsed().as_nanos() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                pq_l.slot.seal_file(false).await
            }
            BqLoaderMode::Csv(csv) => {
                csv.ndjson.clear();
                let added = tsv_to_csv(
                    &buf,
                    &csv.delivered,
                    csv.csv_null_marker,
                    csv.cursor,
                    &mut csv.local_wm,
                    &mut csv.ndjson,
                    &mut csv.scratch,
                )?;
                csv.rows += added;
                csv.file_rows += added;
                let t1 = std::time::Instant::now();
                csv.gz
                    .write_all(&csv.ndjson)
                    .map_err(|e| Error::Transfer(format!("gzip encode: {e}")))?;
                let t2 = std::time::Instant::now();
                csv.t_transcode += t1 - t0;
                csv.t_gzip += t2 - t1;
                Self::csv_drain_and_maybe_rotate(&self.conn, csv, &mut self.pending_jobs).await
            }
        }
    }

    async fn finish(mut self) -> Result<u64> {
        // WHY the wrapper: `finish` CONSUMES the loader, so once it returns an
        // error nothing can reach `pending_jobs` — `abort` is unreachable and a
        // dropped handle detaches its job. The run's error arm then runs
        // `sink.discard()`, and a job that is still PENDING re-creates this
        // run's staging under CREATE_IF_NEEDED, so the next run refuses it with
        // `locked:`. Every error below therefore goes through the same
        // cancel-and-await-terminal that `abort` does.
        match self.commit().await {
            Ok(rows) => Ok(rows),
            Err(e) => {
                self.quiesce().await;
                Err(e)
            }
        }
    }

    async fn abort(mut self, cause: Error) -> Error {
        self.quiesce().await;
        cause
    }
}

// ============================================================================
// Sink
// ============================================================================

pub(crate) struct BqSink {
    conn: BqConn,
    final_table: String,
    /// The BASE staging name this run minted — every worker table is
    /// `<staging_table>_<i>`. The run's token is inside it, so no other run can
    /// ever hand a table to this run's `finalize`.
    staging_table: String,
    /// This run's announcement, held for the whole run (see `prepare`): unlike
    /// the SQL sinks, BigQuery's `prepare` creates no staging for a peer to see.
    announced: std::sync::Mutex<Option<crate::guard::Announced>>,
    /// This run's identity: it is IN `staging_table`, and it is what `prepare`
    /// compares a live peer's staging against.
    run: crate::naming::RunId,
    job_config: Value,
    /// Worker stagings that actually received data (see BqLoader.staging_table).
    staging_registry: Arc<std::sync::Mutex<Vec<String>>>,
    loader_seq: std::sync::atomic::AtomicUsize,
    /// Parquet lane: shared upload hub & round-robin writer slots (`max_writers = pipes`).
    pq_hub: Option<Arc<SharedBqHub>>,
    pq_writers: std::sync::Mutex<Vec<Arc<SharedBqWriter>>>,
    names: Vec<String>,
    parquet_lane: bool,
    /// The planner's rung for this run's parquet row groups (CSV ignores it).
    row_group: RowGroup,
    /// Fitted pipe count for this run (used to select CSV on explicit parallel<=3).
    pipes: usize,
    /// Lane preference: direct wire-to-Parquet wins on every automatic tier
    /// (including 0.5 vCPU / 256 MB); explicit `parallel<=3` keeps the text
    /// lane for legacy INT64-bool compatibility and lane tests.
    lane_order: [WireFormat; 2],
    delivered: Arc<Vec<Delivered>>,
    /// Incremental context for the state row (set in dest_state).
    source_id: Option<String>,
    cursor_col: Option<String>,
    mode_str: &'static str,
    /// (index, numeric) of the cursor column + the MAX the loaders observed —
    /// the staged watermark without a billed query against staging.
    cursor_track: Option<(usize, bool)>,
    staged_wm: Arc<std::sync::Mutex<Option<String>>>,
    /// A 0-row Replace still publishes an empty table (D4): set for a
    /// log_based bootstrap's load, never for a user's bulk replace.
    pub(crate) publish_empty: bool,
    /// Postgres `bool` columns an EXISTING target holds as INT64 (N19): the
    /// TSV lane used to create them that way. Read by `dest_state`.
    bool_as_int: std::collections::HashSet<String>,
    /// Binary columns an EXISTING target holds as STRING: before 0.65.0 a
    /// Postgres `bytea` landed as its `\\x`-hex text. Read by `dest_state`.
    bytes_as_string: std::collections::HashSet<String>,
    /// Unconstrained Postgres `numeric` columns an EXISTING target holds as
    /// FLOAT64 — what every release before 0.65.0 created. Read by `dest_state`.
    num_as_float: std::collections::HashSet<String>,
    /// Requested BigQuery CLUSTER BY columns (from `order_by`, max 4, filtered
    /// to clusterable column types in `prepare`). Applied natively on the Load
    /// Job so `copy` creates clustered tables without a post-bootstrap CTAS.
    cluster_by: Vec<String>,
    /// Cached target table layout parsed from `table_get(&self.final_table)` in
    /// `dest_state` (or lazily fetched in `prepare`) for `Mode::Append` (B332).
    append_target_layout: Option<BqTargetLayout>,
    /// True ONLY for CDC initial bootstrap runs (`transfer_within`). Never set
    /// for bulk full loads or Resync.
    pub(crate) is_cdc_bootstrap: bool,
    /// Tracks whether a CDC bootstrap copy job has been POSTed and has not yet
    /// reached a definite terminal state.
    copy_in_flight: std::sync::atomic::AtomicBool,
    /// Set when a CDC bootstrap copy/publish outcome is uncertain (transport/final
    /// error or shutdown grace expiry) so `discard()` leaves stagings and marker
    /// untouched.
    publish_uncertain: std::sync::atomic::AtomicBool,
    /// Set when `BqLoader::quiesce()` hits its shutdown budget before all load
    /// jobs are confirmed terminal so `discard()` keeps `__apitap_lock`.
    quiesce_incomplete: Arc<std::sync::atomic::AtomicBool>,
}

impl BqSink {
    fn keep_if_lock_must_stay(&self) -> bool {
        if !(self.quiesce_incomplete.load(std::sync::atomic::Ordering::Acquire)
            || self.publish_uncertain.load(std::sync::atomic::Ordering::Acquire)
            || self.copy_in_flight.load(std::sync::atomic::Ordering::Acquire))
        {
            return false;
        }
        self.keep_announcement_for_uncertain_publish();
        true
    }
    pub(crate) async fn connect(
        url: &str,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        Self::bind(BqConn::parse(url).await?, dest_table, shape, run)
    }

    /// Lane order for a run with `pipes` workers: auto runs always prefer
    /// Parquet (`PgCopyBinary`) even under tight memory caps, while an explicit
    /// `parallel<=3` keeps the text (`TabSeparated`) lane for legacy targets
    /// and lane-matrix tests.
    pub(crate) fn lane_order_for(pipes: usize, explicit_parallel: bool) -> [WireFormat; 2] {
        if explicit_parallel && pipes < 4 {
            [WireFormat::TabSeparated, WireFormat::PgCopyBinary]
        } else {
            [WireFormat::PgCopyBinary, WireFormat::TabSeparated]
        }
    }

    pub(crate) fn apply_explicit_parallel(&mut self, explicit: bool) {
        self.lane_order = Self::lane_order_for(self.pipes, explicit);
    }

    pub(crate) fn apply_cluster_by(&mut self, spec: Option<&str>) {
        self.cluster_by = parse_bq_cluster_cols(spec);
    }

    /// Bind one destination table onto an existing connection — a multi-table run
    /// authenticates ONCE (`BqConn::parse` signs a JWT and fetches an OAuth token;
    /// per-table auth would burst the token endpoint) and binds per table.
    pub(crate) fn bind(
        conn: BqConn,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        // The bulk sink builds its DDL and its cursor probe as text too — the
        // CDC lane's vetting never covered it, so a table name with a backtick
        // in it reached BigQuery raw from here.
        bq_ident("table", dest_table)?;
        let lane_order = Self::lane_order_for(shape.pipes, false);
        let bare = match dest_table.rsplit_once('.') {
            Some((qual, t)) if qual == conn.dataset => t,
            Some((qual, _)) => {
                return Err(Error::InvalidInput(format!(
                    "dest_table qualifier '{qual}' doesn't match the url dataset \
                     '{}' — the dataset comes from the url",
                    conn.dataset
                )))
            }
            None => dest_table,
        };
        Ok(Self {
            conn,
            final_table: bare.to_string(),
            // The run's token goes in the BASE name, so the per-worker `_<i>`
            // still hangs off it and every table this run creates carries the
            // identity. Before this, every run of a destination used the one
            // name `<bare>__apitap_staging_<i>`: A's workers streamed rows in,
            // B's prepare deleted those very tables and B's workers recreated
            // them, and A's finalize copied whatever was left over the
            // destination while returning A's row count.
            staging_table: crate::naming::artifact_ident_run(
                bare,
                crate::naming::Artifact::Staging,
                // BigQuery allows 1024 characters in a table id — nothing here
                // reaches it, so ROOMY is the honest limit to name.
                crate::naming::ROOMY,
                run,
            ),
            announced: std::sync::Mutex::new(None),
            run: run.clone(),
            job_config: Value::Null,
            staging_registry: Arc::new(std::sync::Mutex::new(Vec::new())),
            loader_seq: std::sync::atomic::AtomicUsize::new(0),
            pq_hub: None,
            pq_writers: std::sync::Mutex::new(Vec::new()),
            names: Vec::new(),
            parquet_lane: false,
            row_group: shape.row_group,
            pipes: shape.pipes,
            lane_order,
            delivered: Arc::new(Vec::new()),
            source_id: None,
            cursor_col: None,
            mode_str: "replace",
            cursor_track: None,
            staged_wm: Arc::new(std::sync::Mutex::new(None)),
            publish_empty: false,
            bool_as_int: std::collections::HashSet::new(),
            bytes_as_string: std::collections::HashSet::new(),
            num_as_float: std::collections::HashSet::new(),
            cluster_by: Vec::new(),
            append_target_layout: None,
            is_cdc_bootstrap: false,
            copy_in_flight: std::sync::atomic::AtomicBool::new(false),
            publish_uncertain: std::sync::atomic::AtomicBool::new(false),
            quiesce_incomplete: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    fn fq(&self, table: &str) -> String {
        format!("`{}.{}.{table}`", self.conn.project, self.conn.dataset)
    }

    fn unsupported_append_partition_error(bare: &str, pdesc: &str) -> Error {
        Error::InvalidInput(format!(
            "BigQuery destination table '{bare}' uses {pdesc}; Append copies from an \
             unpartitioned staging table, which BigQuery rejects for column- or \
             range-partitioned destination tables. Sync into a destination table \
             without column or range partitioning."
        ))
    }

    fn require_partition_filter_error(&self, cursor: &str) -> Error {
        let full = format!("{}.{}.{}", self.conn.project, self.conn.dataset, self.final_table);
        Error::InvalidInput(format!(
            "BigQuery destination table '{full}' has requirePartitionFilter enabled, so \
             Append cannot query MAX({cursor}) without a partition filter. Disable \
             require_partition_filter on `{full}` (ALTER TABLE `{full}` SET OPTIONS \
             (require_partition_filter = false)) or sync into an unpartitioned destination table."
        ))
    }

    /// A column's BigQuery type. One per SOURCE type, whichever lane runs
    /// (N19): the TSV lane delivers a Postgres `bool` as 0/1 and the parquet
    /// lane as a boolean, and the lane flips with the pipe count — so the
    /// table was INT64 on a small worker and BOOL on a big one, an append
    /// across the two failed and a replace retyped the column. A `bool` is
    /// BOOL (BigQuery's CSV reader takes 1/0 for one). A target an older
    /// release already made INT64 keeps INT64 on the TSV lane; the parquet
    /// lane cannot fill it and says how to realign.
    fn col_type(
        &self,
        engine: &str,
        c: &crate::plan::ColumnPlan,
        d: &Delivered,
    ) -> Result<&'static str> {
        if engine == "postgres" && unconstrained_numeric(c) {
            // BIGNUMERIC, exact: the value travels as its decimal text and
            // BigQuery parses it. 0.64.0 typed it from the delivery, FLOAT64,
            // and 99999999999999999.99 landed as 1e+17 with no error.
            return Ok(if self.num_as_float.contains(&c.name) {
                "FLOAT64"
            } else {
                "BIGNUMERIC"
            });
        }
        if bq_bytes_col(engine, c) {
            // BYTES on either lane; a target an older release made STRING
            // keeps its `\\x`-hex text (`lane_ok` holds it to the text lane).
            return Ok(if self.bytes_as_string.contains(&c.name) {
                "STRING"
            } else {
                "BYTES"
            });
        }
        if c.udt != "bool" {
            return Ok(bq_type_of(d));
        }
        if !self.bool_as_int.contains(&c.name) {
            return Ok("BOOL");
        }
        if self.parquet_lane {
            return Err(Error::InvalidInput(format!(
                "column {} is a boolean the destination holds as INT64 (an older apitap \
                 created it on the text lane), and this run's binary lane writes BOOL — run \
                 once with mode='replace' to make it BOOL, or parallel<=3 to keep the text lane",
                c.name
            )));
        }
        Ok("INT64")
    }

    /// Validate every column before staging, collecting all rejected columns
    /// into one error with source type and destination limit.
    fn validate_prepare_cols(&self, plan: &TablePlan, lane: &Lane) -> Result<Vec<&'static str>> {
        let mut col_types = Vec::with_capacity(plan.cols.len());
        let mut rejected = Vec::new();
        for (c, lc) in plan.cols.iter().zip(lane.cols.iter()) {
            if check_col_name(&c.name).is_err() {
                rejected.push(crate::plan::RejectedCol::rename(
                    c.name.clone(),
                    c.source_type_display(),
                    "BigQuery column names must match [A-Za-z_][A-Za-z0-9_]* and be <= 300 characters",
                ));
            }
            if self.parquet_lane && !bq_parquet_col_ok(plan.engine, c) {
                let limit = crate::wire::bqparquet::parquet_col_limit(
                    "BigQuery",
                    plan.engine,
                    &c.udt,
                    c.precision,
                )
                .unwrap_or_else(|| {
                    format!("{} is not supported on BigQuery", c.udt)
                });
                rejected.push(crate::plan::RejectedCol::cast(
                    c.name.clone(),
                    c.source_type_display(),
                    limit,
                ));
                continue;
            }
            match self.col_type(plan.engine, c, &lc.delivered) {
                Ok(ty) => col_types.push(ty),
                Err(_) => rejected.push(crate::plan::RejectedCol::dest_mismatch(
                    c.name.clone(),
                    c.source_type_display(),
                    "existing BigQuery column is INT64 (legacy text lane) while Parquet/binary lane writes BOOL",
                )),
            }
        }
        if !rejected.is_empty() {
            let prefix = "BigQuery: ";
            return Err(Error::InvalidInput(format!(
                "{prefix}{}",
                crate::plan::format_wire_rejection(&rejected, prefix.chars().count(), "")
            )));
        }
        Ok(col_types)
    }

    /// Collect dead staging tables and refuse live peers.
    ///
    /// This REPLACES the blind prefix sweep, which was this sink's shape of the
    /// defect: every run used the same staging names, so `prepare` deleted
    /// whatever it found — including a concurrent run's half-loaded worker
    /// tables — and that run's `finalize` then copied an empty set over the
    /// destination while reporting its own row count.
    ///
    /// Liveness is read from the NAME, not from the table's `creationTime`.
    /// BigQuery does expose one, but Postgres exposes nothing comparable, so
    /// the age lives in the token on every engine — one rule beats five clever
    /// ones. It costs nothing here either: this is the same single listing the
    /// sweep already made.
    /// This destination as the guard sees it.
    ///
    /// The announcement is held for the whole run, unlike the SQL sinks, which
    /// hand the job over to their staging table at the end of `prepare`.
    /// BigQuery's `prepare` creates nothing: the first load job of each worker
    /// creates its own staging table (`createDisposition: CREATE_IF_NEEDED`), so
    /// between `prepare` and the first landed row there would be nothing at all
    /// for a peer's scan to see.
    fn guard(&self) -> BqGuard {
        BqGuard::new(self.conn.clone())
    }

    /// Take the announcement back, if this run still holds one. Best-effort by
    /// contract: a failure to delete a marker must not fail a finished run.
    async fn release(&self) {
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if let Err(a) = crate::guard::release(&self.guard(), a).await {
                a.abandon();
            }
        }
    }

    async fn release_bounded(&self, limit: std::time::Duration) {
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if let Err(a) = crate::guard::release_with_timeout(&self.guard(), a, limit).await {
                a.abandon();
            }
        }
    }

    fn keep_announcement_for_uncertain_publish(&self) {
        if let Some(a) = self.announced.lock().expect("announcement").take() {
            a.keep_for_uncertain_publish();
        }
    }

    async fn ensure_state_table(&self) -> Result<()> {
        if self.conn.table_get(STATE_TABLE).await?.is_some() {
            return Ok(());
        }
        match self
            .conn
            .table_create(STATE_TABLE, &state_schema_fields())
            .await
        {
            Ok(()) => Ok(()),
            // Two first-runs can race the CREATE; whoever loses appends fine.
            Err(Error::Transfer(m)) if is_conflict(&m) => Ok(()),
            Err(e) => Err(e),
        }
    }

    /// One NDJSON state row. `offset_micros` orders rows written by the same
    /// run (a replace's barrier must sort OLDER than its own state row).
    /// BigQuery's own clock — state/barrier ordering must NEVER ride client
    /// wall clocks: two machines feeding one destination (the supported fan-in
    /// case) with a few seconds of skew could let a stale watermark outlive a
    /// replace barrier, silently skipping rows. A table-free SELECT bills 0.
    async fn server_now(&self) -> Result<chrono::DateTime<chrono::Utc>> {
        self.conn.server_now().await
    }

    fn state_row(
        &self,
        base: chrono::DateTime<chrono::Utc>,
        source_id: &str,
        watermark: Option<&str>,
        mode: &str,
        rows: u64,
        offset_micros: i64,
    ) -> String {
        let ts = base + chrono::Duration::microseconds(offset_micros);
        let mut row = json!({
            "dest_table": self.final_table,
            "source_id": source_id,
            "mode": mode,
            "last_rows": rows,
            "synced_at": ts.format("%Y-%m-%dT%H:%M:%S%.6fZ").to_string(),
        });
        if let Some(wm) = watermark {
            row["watermark"] = json!(wm);
        }
        if let Some(c) = &self.cursor_col {
            row["cursor_col"] = json!(c);
        }
        let mut line = row.to_string();
        line.push('\n');
        line
    }

    /// Replace's barrier and (when a cursor is tracked) this run's own state
    /// row land in ONE statement (or one load job): either commits atomically,
    /// so there is no window where the barrier exists without the state row
    /// (or vice versa).
    async fn write_barrier_and_state(&self, watermark: Option<&str>, rows: u64) -> Result<()> {
        let ((), now) = tokio::try_join!(self.ensure_state_table(), self.server_now())?;
        let mut lines = self.state_row(now, "*", None, "replace-barrier", 0, -1000);
        if let (Some(sid), Some(wm)) = (self.source_id.as_deref(), watermark) {
            lines.push_str(&self.state_row(now, sid, Some(wm), self.mode_str, rows, 0));
        }
        self.conn.append_state(lines.into_bytes()).await
    }

    /// `MAX(cursor)` of `table` as text, `None` when the table has no rows.
    /// `expr` renders the max in the SOURCE's own text style (see
    /// `cursor_max_expr`) so it compares soundly against state rows.
    /// B357: Query `COUNT(*)` and `MAX(cursor)` in ONE query so `dest_state`
    /// distinguishes an empty table (`count == 0`, full read) from a non-empty
    /// table whose cursor column is NULL in every row (`count > 0 && max.is_none()`).
    async fn count_and_max_cursor(&self, table: &str, expr: &str) -> Result<(u64, Option<String>)> {
        let rows = self
            .conn
            .query(&format!(
                "SELECT CAST(COUNT(*) AS STRING), {expr} FROM {}",
                self.fq(table)
            ))
            .await?;
        let row = rows.into_iter().next().unwrap_or_default();
        let count = row
            .first()
            .and_then(|c| c.as_deref())
            .unwrap_or("0")
            .parse::<u64>()
            .map_err(|e| Error::Transfer(format!("dest count parse: {e}")))?;
        let max_val = row.get(1).cloned().flatten();
        Ok((count, max_val))
    }

    /// PG-style rendering of MAX(cursor): BigQuery's CAST puts 'T' in
    /// DATETIMEs and renders offsets differently — the state rows carry the
    /// source's rendering, and mixed formats would misorder lexicographic
    /// watermark comparisons (a re-read means DUPLICATES here; BigQuery
    /// tables don't dedup).
    fn cursor_max_expr(engine: &str, udt: &str, cursor: &str) -> Result<String> {
        // `cursor=` is a user option that lands between backticks in a query.
        bq_ident("cursor column", cursor)?;
        let q = format!("`{cursor}`");
        Ok(match (engine, udt) {
            // tz-carrying types → BQ TIMESTAMP. NOTE the vocabularies invert:
            // PG "timestamp" is tz-LESS, MySQL "timestamp" is UTC-normalized.
            ("mysql", "timestamp") | (_, "timestamptz") => {
                format!("FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%E*S+00', MAX({q}), 'UTC')")
            }
            // tz-less types → BQ DATETIME.
            ("mysql", "datetime") | ("postgres", "timestamp") => {
                format!("FORMAT_DATETIME('%Y-%m-%d %H:%M:%E*S', MAX({q}))")
            }
            _ => format!("CAST(MAX({q}) AS STRING)"),
        })
    }

    /// One copy job from the workers' stagings into the final table, under a
    /// client job id (as `run_job`): asked again under the same id after a
    /// lost answer — a WRITE_APPEND copy run twice would land the rows twice
    /// — and run again under a new one only when it finished with a
    /// transient error, which copied nothing (`job_with_retry`).
    async fn copy_stagings_into_final(&self, sources: &[String], disposition: &str) -> Result<()> {
        let source_tables: Vec<Value> = sources
            .iter()
            .map(|t| {
                json!({
                    "projectId": self.conn.project, "datasetId": self.conn.dataset,
                    "tableId": t,
                })
            })
            .collect();
        let loc = self.conn.job_location().await?;
        let id = std::sync::Mutex::new(fresh_job_id());
        let prior_uncertain = std::sync::atomic::AtomicBool::new(false);
        let (id, loc, source_tables, prior_uncertain) =
            (&id, &loc, &source_tables, &prior_uncertain);
        match job_with_retry(
            400,
            || true,
            |how| {
                Box::pin(async move {
                    let job_id = {
                        let mut g = id.lock().expect("job id");
                        if how == Retry::NewId {
                            *g = fresh_job_id();
                            prior_uncertain.store(false, std::sync::atomic::Ordering::Release);
                        }
                        g.clone()
                    };
                    if let Some(e) = injected(BulkJob::Copy, &job_id) {
                        return Err(e);
                    }
                    let first_attempt_for_id =
                        !prior_uncertain.load(std::sync::atomic::Ordering::Acquire);
                    let res = self
                        .copy_once(source_tables, disposition, &job_id, loc, first_attempt_for_id)
                        .await;
                    if matches!(res, Err(ScriptErr::Transport(_) | ScriptErr::Final(_))) {
                        prior_uncertain.store(true, std::sync::atomic::Ordering::Release);
                    }
                    res
                })
            },
        )
        .await
        {
            Ok(_) => {
                self.copy_in_flight
                    .store(false, std::sync::atomic::Ordering::Release);
                Ok(())
            }
            Err(e @ ScriptErr::Failed(_)) => {
                self.copy_in_flight
                    .store(false, std::sync::atomic::Ordering::Release);
                Err(e.into_error())
            }
            Err(e @ (ScriptErr::Transport(_) | ScriptErr::Final(_))) => {
                if self.is_cdc_bootstrap && crate::shutdown::process_exit_requested() {
                    self.publish_uncertain
                        .store(true, std::sync::atomic::Ordering::Release);
                } else {
                    // Live process keeps exact 0.75.21 behavior: release lock
                    // and staging tables instead of wedging permanently.
                    self.copy_in_flight
                        .store(false, std::sync::atomic::Ordering::Release);
                }
                Err(e.into_error())
            }
        }
    }

    async fn copy_once(
        &self,
        source_tables: &[Value],
        disposition: &str,
        job_id: &str,
        loc: &str,
        first_attempt_for_id: bool,
    ) -> std::result::Result<Value, ScriptErr> {
        let body = json!({
            "jobReference": {"projectId": self.conn.project, "jobId": job_id, "location": loc},
            "configuration": { "copy": {
                "sourceTables": source_tables,
                "destinationTable": {
                    "projectId": self.conn.project, "datasetId": self.conn.dataset,
                    "tableId": self.final_table,
                },
                "writeDisposition": disposition,
                "createDisposition": "CREATE_IF_NEEDED",
            }}
        });
        if self.is_cdc_bootstrap {
            self.copy_in_flight
                .store(true, std::sync::atomic::Ordering::Release);
        }
        match self
            .conn
            .api(
                reqwest::Method::POST,
                format!("{}/projects/{}/jobs", self.conn.api_base(), self.conn.project),
                Some(&body),
            )
            .await
        {
            Ok(_) => {}
            // The id already names a job: this copy's earlier POST landed.
            Err(Error::Transfer(m)) if m.contains("bigquery 409 ") => {
                let job = self
                    .conn
                    .api(reqwest::Method::GET, self.conn.job_url(job_id, loc), None)
                    .await
                    .map_err(ScriptErr::transport)?;
                if !adopt_existing_copy(&job, &body) {
                    return Err(ScriptErr::Failed(format!("bigquery job id {job_id} belongs to another job")));
                }
            }
            Err(e) if first_attempt_for_id && is_definite_post_client_error(&e) => {
                // Definite 4xx (except 408/409/429) on the first POST for this
                // job id means BigQuery never created a copy job; clear
                // `copy_in_flight` so even during shutdown we drop lock +
                // staging tables cleanly.
                self.copy_in_flight
                    .store(false, std::sync::atomic::Ordering::Release);
                return Err(ScriptErr::failed(e));
            }
            Err(e) => return Err(ScriptErr::transport(e)),
        }
        self.conn.poll(job_id, Some(loc)).await
    }
}

/// The lease table, created on first use. DML, and legitimately: CDC into
/// BigQuery already requires a billing project because the apply itself is
/// row-level DML. The bulk lane's "state machinery never needs DML" promise is
/// untouched — bulk locks carry no lease.
pub(crate) async fn ensure_lease_table(conn: &BqConn) -> Result<()> {
    conn.ensure_dataset().await?;
    if conn.table_get(crate::lease::LEASE_TABLE).await?.is_some() {
        return Ok(());
    }
    match conn
        .table_create(
            crate::lease::LEASE_TABLE,
            &json!([
                {"name": "dest_key",   "type": "STRING"},
                {"name": "token",      "type": "STRING"},
                {"name": "expires_at", "type": "TIMESTAMP"},
                {"name": "collected",  "type": "BOOL"}
            ]),
        )
        .await
    {
        Ok(()) => Ok(()),
        // Two first-runs race the CREATE; whoever loses is fine.
        Err(Error::Transfer(m)) if is_conflict(&m) => Ok(()),
        Err(e) => Err(e),
    }
}

/// A run's fence table, fully qualified. See [`lease_open`].
pub(crate) fn fence_fq(conn: &BqConn, token: &str) -> String {
    conn.fq(&crate::naming::fence_ident(token))
}

/// Open a drain's lease rows AND its fence table, `_apitap_fence<token>`: one
/// row, `claimed = FALSE`, that every apply script of this run updates as its
/// first statement and a collector marks claimed. It is the run's own table,
/// never the shared `_apitap_lease`, so a sibling drain's keeper — which
/// writes `_apitap_lease` on every tick — never conflicts with this run's
/// scripts, and this run's keeper never has to go quiet during a long MERGE.
///
/// One script, idempotent under `cdc_script`'s whole-script retry. A failure
/// takes the fence back (best-effort): lease rows without a lock are inert, a
/// fence table without a run is a leak.
pub(crate) async fn lease_open(conn: &BqConn, keys: &[String], token: &str) -> Result<()> {
    ensure_lease_table(conn).await?;
    let rows = keys
        .iter()
        .map(|k| {
            format!(
                "('{}','{}', TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL {} SECOND), FALSE)",
                sql_str(k),
                sql_str(token),
                crate::lease::ttl_secs()
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let fence = fence_fq(conn, token);
    let sql = format!(
        "CREATE TABLE IF NOT EXISTS {fence} (claimed BOOL, n INT64);\n\
         INSERT INTO {fence} (claimed, n) SELECT FALSE, 0 FROM UNNEST([1]) \
           WHERE NOT EXISTS (SELECT 1 FROM {fence});\n\
         DELETE FROM {t} WHERE token = '{tok}';\n\
         INSERT INTO {t} (dest_key, token, expires_at, collected) VALUES {rows};",
        t = conn.fq(crate::lease::LEASE_TABLE),
        tok = sql_str(token),
    );
    // The fence is dropped only after a DEFINITE failure. After an unknown
    // one the script may still run and re-create it after the drop, with
    // lease rows beside it, and the drop only looked like cleanup (P2). An
    // unknown outcome leaves both as they are; the lease rows expire, and
    // the fence (empty) is the documented leak of a start that never
    // announced (R2-26 L4).
    if let Err((e, definite)) = conn.cdc_script_outcome(&sql).await {
        if definite {
            let _ = conn.table_delete(&crate::naming::fence_ident(token)).await;
        }
        return Err(e);
    }
    Ok(())
}

/// Renew every row this run still owns, in one statement. Never a collected
/// row: a renewal must not be able to un-claim what a collector took.
pub(crate) async fn lease_renew(conn: &BqConn, token: &str) -> Result<u64> {
    conn.cdc_script(&format!(
        "UPDATE {t} SET expires_at = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL {ttl} SECOND) \
         WHERE token = '{tok}' AND NOT collected",
        t = conn.fq(crate::lease::LEASE_TABLE),
        ttl = crate::lease::ttl_secs(),
        tok = sql_str(token),
    ))
    .await
    .map(|_| 1)
}

/// This run's keys whose row exists and is not collected. Expiry ignored:
/// only a CLAIM evicts.
pub(crate) async fn lease_unclaimed(conn: &BqConn, token: &str) -> Result<Vec<String>> {
    let rows = conn
        .cdc_query(&format!(
            "SELECT dest_key FROM {t} WHERE token = '{tok}' AND NOT collected",
            t = conn.fq(crate::lease::LEASE_TABLE),
            tok = sql_str(token),
        ))
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect())
}

/// Read one lease row. Shared by both lanes: a drain and a bulk run only see
/// each other's liveness because they read and write the same rows.
pub(crate) async fn lease_get(
    conn: &BqConn,
    key: &str,
    token: &str,
) -> Result<Option<crate::lease::Lease>> {
    let sql = format!(
        "SELECT TIMESTAMP_DIFF(expires_at, CURRENT_TIMESTAMP(), SECOND) AS e, collected AS c \
         FROM {t} WHERE dest_key = '{k}' AND token = '{tok}'",
        t = conn.fq(crate::lease::LEASE_TABLE),
        k = sql_str(key),
        tok = sql_str(token)
    );
    let rows = match conn.cdc_query(&sql).await {
        Ok(r) => r,
        // No lease store = nothing is leased, never an error.
        Err(Error::Transfer(m))
            if is_status(&m, 404) || m.contains("Not found") || m.contains("was not found") =>
        {
            return Ok(None)
        }
        Err(e) => return Err(e),
    };
    let Some(r) = rows.first() else {
        return Ok(None);
    };
    Ok(Some(crate::lease::Lease {
        expires_in: r
            .first()
            .cloned()
            .flatten()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        collected: matches!(
            r.get(1).cloned().flatten().as_deref(),
            Some("true") | Some("1")
        ),
    }))
}

/// Claim a lapsed lease and fence the run that held it.
///
/// 1. Take the row, lapsed or already taken, in one server-side statement.
/// 2. Decide by READING it: no row is `Absent`, a row still uncollected (its
///    owner renewed in time) is `Refused`.
/// 3. Mark the victim's fence claimed. Standalone DML, so BigQuery queues it
///    behind a victim transaction that has already updated the fence, and it
///    returns only after that one ended: whatever the victim committed, it
///    committed as the owner, before the collector reads a watermark. A
///    victim script that starts later finds the fence claimed and rolls back
///    whole. A missing fence is fine — a 0.56.0 victim never had one, and a
///    re-entered claim already deleted it.
/// 4. Delete the fence, so a victim script fails on it even if it somehow
///    raced step 3.
///
/// Re-entrant: an already-collected row is `Taken` and re-runs steps 3-4.
pub(crate) async fn lease_claim(
    conn: &BqConn,
    key: &str,
    token: &str,
) -> Result<crate::guard::Claim> {
    use crate::guard::Claim;
    let taken = conn
        .cdc_script(&format!(
            "UPDATE {t} SET collected = TRUE WHERE dest_key = '{k}' AND token = '{tok}' \
             AND (expires_at <= CURRENT_TIMESTAMP() OR collected);",
            t = conn.fq(crate::lease::LEASE_TABLE),
            k = sql_str(key),
            tok = sql_str(token),
        ))
        .await;
    match taken {
        Ok(()) => {}
        Err(Error::Transfer(m)) if m.contains("Not found") => return Ok(Claim::Absent),
        Err(e) => return Err(e),
    }
    match lease_get(conn, key, token).await? {
        None => return Ok(Claim::Absent),
        Some(l) if !l.collected => return Ok(Claim::Refused),
        Some(_) => {}
    }
    match conn
        .cdc_script(&format!(
            "UPDATE {} SET claimed = TRUE WHERE TRUE;",
            fence_fq(conn, token)
        ))
        .await
    {
        Ok(()) => {}
        Err(Error::Transfer(m)) if m.contains("Not found") => {}
        Err(e) => return Err(e),
    }
    conn.table_delete(&crate::naming::fence_ident(token))
        .await?;
    Ok(Claim::Taken)
}

/// The owner's own close. Best-effort: the run is over either way.
pub(crate) async fn lease_close(conn: &BqConn, key: &str, token: &str) {
    let _ = conn
        .cdc_script(&format!(
            "DELETE FROM {t} WHERE dest_key = '{k}' AND token = '{tok}'",
            t = conn.fq(crate::lease::LEASE_TABLE),
            k = sql_str(key),
            tok = sql_str(token)
        ))
        .await;
}

/// The guard's view of a BigQuery destination: the URL's dataset, spelled.
///
/// Its listing is the one place a name is decorated: every bulk worker writes
/// its own `<staging>_<i>` table, so a raw id is listed together with the
/// canonical name a run actually mints (`staging_base`). Classification reads
/// the canonical name; refusal, deletion and the operator's message use the
/// raw one. 0.56.0's CDC twin of the bulk scan classified raw ids, so a bulk
/// run's workers were foreign to a drain and it proceeded beside them.
pub(crate) struct BqGuard {
    conn: BqConn,
}

impl BqGuard {
    pub(crate) fn new(conn: BqConn) -> Self {
        BqGuard { conn }
    }

    /// The (canonical, raw) pairs of a dataset listing, for the kinds scanned.
    /// Pure, so the decoration rule is tested without a dataset.
    pub(crate) fn listed(
        names: &[String],
        bare: &str,
        kinds: &[crate::naming::Artifact],
    ) -> Vec<crate::guard::Listed> {
        let mut out = Vec::new();
        for raw in names {
            for &a in kinds {
                let (head, suffix) = crate::naming::artifact_match(bare, a, crate::naming::ROOMY);
                if !raw.starts_with(&head) {
                    continue;
                }
                if let Some(base) = staging_base(raw, suffix) {
                    out.push(crate::guard::Listed {
                        canonical: base.to_string(),
                        raw: raw.clone(),
                    });
                    break;
                }
            }
        }
        out
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for BqGuard {
    fn limit(&self) -> usize {
        crate::naming::ROOMY
    }

    fn dest_label(&self, bare: &str) -> String {
        format!("{}.{bare}", self.conn.dataset)
    }

    fn format_blocker_name(&self, raw: &str) -> String {
        format!("{}.{}.{raw}", self.conn.project, self.conn.dataset)
    }

    fn locked_cleanup_warning(&self) -> Option<std::borrow::Cow<'static, str>> {
        Some(std::borrow::Cow::Borrowed(
            "Before deleting any helper tables, verify that no old load or copy job \
             for this table is still running in BigQuery (delete staging tables before \
             lock tables).",
        ))
    }

    async fn list(
        &self,
        bare: &str,
        kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        // One paginated listing for all distinct heads (BigQuery's tables.list
        // has no server-side prefix filter). Every candidate is anchored on
        // both ends (`staging_base`, then `naming::classify`) before it is touched.
        let mut heads: Vec<String> = kinds
            .iter()
            .map(|&a| crate::naming::artifact_match(bare, a, crate::naming::ROOMY).0)
            .collect();
        heads.sort();
        heads.dedup();
        let mut names = self.conn.tables_matching_prefixes(&heads).await?;
        names.sort();
        names.dedup();
        Ok(Self::listed(&names, bare, kinds))
    }

    /// BigQuery has no zero-column table; nothing ever reads this one.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        let exists = |m: &str| is_conflict(m);
        match self.conn.table_create(raw, &lock_schema_fields()).await {
            Ok(()) => Ok(()),
            // Idempotent, like the SQL engines' IF NOT EXISTS.
            Err(Error::Transfer(m)) if exists(&m) => Ok(()),
            // A first run into a dataset that does not exist yet.
            Err(Error::Transfer(m)) if is_status(&m, 404) => {
                self.conn.ensure_dataset().await?;
                match self.conn.table_create(raw, &lock_schema_fields()).await {
                    Err(Error::Transfer(m)) if exists(&m) => Ok(()),
                    r => r,
                }
            }
            Err(e) => Err(e),
        }
    }

    /// `table_delete` maps a 404 to `Ok`: gone is gone.
    async fn drop_object(&self, raw: &str) -> Result<()> {
        self.conn.table_delete(raw).await
    }

    async fn lease_get(&self, key: &str, token: &str) -> Result<Option<crate::lease::Lease>> {
        lease_get(&self.conn, key, token).await
    }

    async fn lease_claim(&self, key: &str, token: &str) -> Result<crate::guard::Claim> {
        lease_claim(&self.conn, key, token).await
    }

    async fn lease_close(&self, proof: crate::guard::Released) {
        lease_close(&self.conn, &proof.key, &proof.token).await
    }

    /// A drain's run-scoped scratch: its CDC staging and its changelog/cluster
    /// rebuild temp, under that exact token. Both only ever hold what the WAL
    /// or the bootstrap can reproduce — a window replays, a bootstrap that did
    /// not finish is redone — so dropping them loses nothing. A bulk token has
    /// neither; the deletes are 404-tolerant.
    ///
    /// Every delete is attempted and the first failure reported: stopping at
    /// the first would leave the rest for a sweep that may never come again.
    async fn sweep_run(&self, bare: &str, token: &str) -> Result<()> {
        use crate::naming::{artifact_ident_tok, Artifact, ROOMY};
        let mut first = Ok(());
        let mut arts: Vec<Artifact> = vec![Artifact::ChangelogTmp];
        arts.extend(Artifact::cdc_staging_family());
        for a in arts {
            let r = self
                .conn
                .table_delete(&artifact_ident_tok(bare, a, ROOMY, token))
                .await;
            if first.is_ok() {
                first = r;
            }
        }
        first
    }
}

/// This sink gives every worker its OWN table — BigQuery rate-limits table
/// update operations per table, and one shared staging tripped
/// `rateLimitExceeded` at 10M rows — so what is on disk is `<minted>_<i>`, not
/// `<minted>`. `parse_peer` strips the artifact suffix from the END of a name,
/// so it cannot see a token through that trailing `_<i>`; the index comes off
/// here first, and only then is the base classified.
///
/// The other option was to mint per worker, with the index ahead of the token
/// (`<bare>_<i>` as the bare name), which `parse_peer` reads unaided. It was
/// rejected for two reasons: it takes the token off the ONE name this sink
/// treats as the run's identity — the base every worker table hangs off, the
/// value `finalize` copies from and `prepare` compares peers against — and it
/// makes worker 0 of `orders` indistinguishable from a staging of a real
/// neighbouring table called `orders_0`.
fn staging_base<'a>(name: &'a str, suffix: &str) -> Option<&'a str> {
    if name.ends_with(suffix) {
        return Some(name);
    }
    let (base, idx) = name.rsplit_once('_')?;
    // A worker index is digits and nothing else, and what remains must still be
    // a whole artifact name — so a user's `orders_2024` is not a candidate.
    if !idx.is_empty() && idx.bytes().all(|b| b.is_ascii_digit()) && base.ends_with(suffix) {
        Some(base)
    } else {
        None
    }
}

impl crate::sink::Sink for BqSink {
    type Loader = BqLoader;

    fn accepts(&self) -> &[WireFormat] {
        &self.lane_order
    }

    /// `drain_aligned` ships at ≥ SEND_THRESHOLD; the CSV lane strictly less.
    fn pipe_residency(_mode: Mode) -> crate::sink::PipeResidency {
        crate::wire::bqparquet::parquet_residency(false)
    }

    fn reader_fan_in(
        writer_pipes: usize,
        explicit_parallel: bool,
        table_pipe_cap: usize,
        mem_limit: Option<u64>,
    ) -> usize {
        if explicit_parallel || table_pipe_cap <= 1 {
            return writer_pipes;
        }
        let target = match mem_limit {
            Some(m) if m < (120 << 20) => writer_pipes,
            Some(m) if m < (200 << 20) => writer_pipes.max(4),
            _ => writer_pipes.max(8),
        };
        target.min(table_pipe_cap).max(writer_pipes)
    }

    fn lane_ok(&self, plan: &TablePlan, format: WireFormat) -> bool {
        match format {
            // Every column must decode exactly from PG binary — otherwise the
            // whole table falls through to the text lane instead of erroring.
            // A legacy STRING binary column holds hex text, which only the
            // text lane writes; raw bytes must never land in it.
            WireFormat::PgCopyBinary => {
                self.bytes_as_string.is_empty()
                    && plan.cols.iter().all(|c| bq_parquet_col_ok(plan.engine, c))
            }
            _ => true,
        }
    }

    fn lane_rejected_cols(
        &self,
        plan: &TablePlan,
        format: WireFormat,
    ) -> Vec<crate::plan::RejectedCol> {
        if format != WireFormat::PgCopyBinary {
            return Vec::new();
        }
        let mut out = Vec::new();
        for c in &plan.cols {
            if self.bytes_as_string.contains(&c.name) {
                out.push(crate::plan::RejectedCol::dest_mismatch(
                    c.name.clone(),
                    c.source_type_display(),
                    "existing BigQuery column is STRING while Parquet/binary lane writes BYTES",
                ));
            } else if !bq_parquet_col_ok(plan.engine, c) {
                let limit = crate::wire::bqparquet::parquet_col_limit(
                    "BigQuery",
                    plan.engine,
                    &c.udt,
                    c.precision,
                )
                .unwrap_or_else(|| {
                    format!("{} is not supported on BigQuery", c.udt)
                });
                out.push(crate::plan::RejectedCol::cast(
                    c.name.clone(),
                    c.source_type_display(),
                    limit,
                ));
            }
        }
        out
    }

    async fn prepare(
        &mut self,
        plan: &TablePlan,
        lane: &Lane,
        _durable: bool,
        mode: Mode,
    ) -> Result<()> {
        self.parquet_lane = lane.format == WireFormat::PgCopyBinary;
        let col_types = self.validate_prepare_cols(plan, lane)?;
        let mut fields = Vec::with_capacity(plan.cols.len());
        let mut delivered = Vec::with_capacity(plan.cols.len());
        let mut names = Vec::with_capacity(plan.cols.len());
        for ((c, lc), ty) in plan.cols.iter().zip(lane.cols.iter()).zip(col_types) {
            fields.push(json!({
                "name": c.name, "type": ty, "mode": "NULLABLE",
            }));
            names.push(c.name.clone());
            // The text lane delivers a `bytea` as its `\\x`-hex text; bound
            // for BYTES, the CSV writer turns that into the base64 BigQuery's
            // CSV reader takes.
            delivered.push(match ty {
                "BYTES" => Delivered::Bytes,
                // The decimal text as the source rendered it, digit for digit.
                "BIGNUMERIC" if unconstrained_numeric(c) => Delivered::Decimal { p: 0, s: 0 },
                _ => lc.delivered.clone(),
            });
        }
        self.names = names;
        // Resolve `Mode::Append` target layout and clustering BEFORE
        // `ensure_dataset` / `guard::announce` so standalone `prepare()`
        // refusals never leave a lock marker behind (B332).
        let cluster_fields = if mode == Mode::Replace {
            resolve_bq_cluster_fields(&self.cluster_by, &fields)
        } else if mode == Mode::Append {
            let layout = match &self.append_target_layout {
                Some(cached) => Some(cached.clone()),
                None => match self.conn.table_get(&self.final_table).await? {
                    Some(meta) => {
                        let parsed = BqTargetLayout::from_table_meta(&meta);
                        self.append_target_layout = Some(parsed.clone());
                        Some(parsed)
                    }
                    None => None,
                },
            };
            if let Some(layout) = layout {
                if let Some(pdesc) = layout.unsupported_append_partition.as_deref() {
                    return Err(Self::unsupported_append_partition_error(
                        &self.final_table,
                        pdesc,
                    ));
                }
                resolve_append_cluster_fields(
                    &self.final_table,
                    &self.cluster_by,
                    &layout.clustering_fields,
                )?
            } else {
                resolve_bq_cluster_fields(&self.cluster_by, &fields)
            }
        } else {
            Vec::new()
        };
        // Overlap dataset check with run announcement (`create_marker` creates the
        // dataset on 404, and `ensure_dataset` tolerates 409), saving one WAN RTT.
        // ANNOUNCE still completes strictly BEFORE `check_peers` runs.
        let guard = self.guard();
        let ((), a) = tokio::try_join!(
            self.conn.ensure_dataset(),
            crate::guard::announce(&guard, &self.final_table, &self.run),
        )?;
        *self.announced.lock().expect("announcement") = Some(a);
        crate::guard::check_peers(
            &self.guard(),
            &self.final_table,
            &self.run,
            crate::guard::Mine::DeleteLeftovers,
        )
        .await?;
        // Only track per-row cursor max when a watermark will be persisted: a
        // plain Replace names the PK as cursor just to split parallel reads, and
        // disabling cursor tracking unlocks lock-free `stage_pg_batch` + `push_pg_staged`.
        let wm_needed = mode != Mode::Replace
            || self.source_id.is_some()
            || crate::naming::flipped_bootstrap(self.run.kind(), mode);
        self.cursor_track = if wm_needed {
            plan.cursor.as_deref().and_then(|cursor| {
                plan.cols.iter().position(|c| c.name == cursor).map(|idx| {
                    let numeric = matches!(
                        lane.cols[idx].delivered,
                        Delivered::Int { .. } | Delivered::Decimal { .. }
                    );
                    (idx, numeric)
                })
            })
        } else {
            None
        };
        self.delivered = Arc::new(delivered);
        let mut load_cfg = json!({
            "destinationTable": {
                "projectId": self.conn.project, "datasetId": self.conn.dataset,
                "tableId": Value::Null, // per-file (Parquet) or per-loader (CSV)
            },
            // First job per staging table CREATES it with this schema.
            "schema": { "fields": fields },
            "createDisposition": "CREATE_IF_NEEDED",
            "sourceFormat": if self.parquet_lane { "PARQUET" } else { "CSV" },
            // CSV only: quoted fields may carry embedded newlines. A
            // single-column table needs an explicit NULL marker — a NULL row
            // would otherwise be a blank line, which CSV parsing drops.
            "nullMarker": if !self.parquet_lane && plan.cols.len() == 1 {
                json!("\\N")
            } else {
                Value::Null
            },
            "allowQuotedNewlines": !self.parquet_lane,
            "writeDisposition": "WRITE_APPEND",
            "maxBadRecords": 0,
        });
        if !cluster_fields.is_empty() {
            load_cfg["clustering"] = json!({ "fields": cluster_fields });
        }
        self.job_config = json!({ "configuration": { "load": load_cfg } });
        if self.parquet_lane {
            self.pq_writers.lock().expect("bq pq writers").clear();
            self.pq_hub = Some(Arc::new(SharedBqHub::new(
                self.conn.clone(),
                self.job_config.clone(),
                self.staging_table.clone(),
                self.staging_registry.clone(),
                self.cursor_track,
                self.staged_wm.clone(),
            )));
        } else {
            self.pq_hub = None;
        }
        Ok(())
    }

    async fn loader(&self) -> Result<BqLoader> {
        let i = self
            .loader_seq
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        if self.parquet_lane {
            let hub = self
                .pq_hub
                .as_ref()
                .expect("prepare initializes pq_hub")
                .clone();
            let max_writers = self.pipes.max(1);
            let mut slots = self.pq_writers.lock().expect("bq pq writers");
            if i < max_writers {
                let pq = crate::wire::bqparquet::ParquetEncoder::new(
                    self.names.clone(),
                    self.delivered.as_ref().clone(),
                    self.cursor_track,
                    self.row_group,
                )?;
                pq.out.set_ready_threshold(hub.file_seal_bytes);
                pq.out.set_crc32_enabled(false);
                let data_out = pq.out.clone();
                let pg_plan = pq.can_batch_pg().then(|| pq.pg_plan());
                let pg_budget = pq.rg_budget_rem();
                let slot = Arc::new(SharedBqWriter {
                    hub,
                    enc: std::sync::Mutex::new(BqEncState {
                        pq,
                        file_rows: 0,
                        pushed_rows: 0,
                        total_bytes: 0,
                    }),
                    pg_plan,
                    data_out,
                    seal_lock: tokio::sync::Mutex::new(()),
                    pending_jobs: std::sync::Mutex::new(std::collections::VecDeque::new()),
                    active_loaders: std::sync::atomic::AtomicUsize::new(1),
                    aborted: std::sync::atomic::AtomicBool::new(false),
                    t_transcode_ns: std::sync::atomic::AtomicU64::new(0),
                    t_seal_wait_ns: std::sync::atomic::AtomicU64::new(0),
                });
                slots.push(slot.clone());
                Ok(BqLoader::open_parquet(
                    self.conn.clone(),
                    slot,
                    self.names.len(),
                    pg_budget,
                    self.quiesce_incomplete.clone(),
                ))
            } else {
                let slot = slots[i % max_writers].clone();
                slot.active_loaders
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                Ok(BqLoader::open_parquet(
                    self.conn.clone(),
                    slot,
                    self.names.len(),
                    self.row_group.bytes(),
                    self.quiesce_incomplete.clone(),
                ))
            }
        } else {
            BqLoader::open_csv(
                self.conn.clone(),
                &self.job_config,
                // `staging_table` already ends in the artifact suffix and carries
                // this run's token, so the worker index hangs off a name no other
                // run can mint. `staging_base` is what reads the token back out
                // from under this `_<i>`.
                format!("{}_{i}", self.staging_table),
                self.staging_registry.clone(),
                self.delivered.clone(),
                self.names.len() == 1,
                self.cursor_track,
                self.staged_wm.clone(),
                self.quiesce_incomplete.clone(),
            )
        }
    }

    async fn rows_staged(&self, loaded: u64) -> Result<u64> {
        // Load jobs report outputRows and each loader verified its own count.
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
                "merge is not supported for BigQuery destinations yet — use append \
                 (BigQuery load+copy jobs are free; MERGE DML is planned)"
                    .into(),
            ));
        }
        self.source_id = Some(source_id.to_string());
        self.cursor_col = Some(cursor.to_string());
        self.mode_str = "append";
        let Some(meta) = self.conn.table_get(&self.final_table).await? else {
            self.append_target_layout = None;
            return Ok(DestState {
                exists: false,
                watermark: None,
            });
        };
        let layout = BqTargetLayout::from_table_meta(&meta);
        if mode == Mode::Append {
            if let Some(pdesc) = layout.unsupported_append_partition.as_deref() {
                return Err(Self::unsupported_append_partition_error(
                    &self.final_table,
                    pdesc,
                ));
            }
            resolve_append_cluster_fields(
                &self.final_table,
                &self.cluster_by,
                &layout.clustering_fields,
            )?;
            self.append_target_layout = Some(layout.clone());
        }
        let dest_cols: Vec<String> = meta["schema"]["fields"]
            .as_array()
            .map(|fs| {
                fs.iter()
                    .filter_map(|f| f["name"].as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
        let src_cols: Vec<String> = plan.cols.iter().map(|c| c.name.clone()).collect();
        if dest_cols != src_cols {
            return Err(Error::InvalidInput(format!(
                "destination columns {dest_cols:?} don't match the source {src_cols:?} — \
                 run once with mode='replace' to realign the schema"
            )));
        }
        self.bool_as_int = bool_cols_held_as_int(&meta, plan);
        self.bytes_as_string = bytes_cols_held_as_string(&meta, plan);
        self.num_as_float = held_as(&meta, plan, &["FLOAT", "FLOAT64"], |c| {
            plan.engine == "postgres" && unconstrained_numeric(c)
        });
        // An emptied table cannot carry a watermark — resync must work. Query
        // MAX(cursor) directly (table metadata like numRows can lag behind jobs);
        // NULL means empty (or an all-NULL cursor, same conclusion).
        let max_expr = Self::cursor_max_expr(
            plan.engine,
            plan.cols
                .iter()
                .find(|c| c.name == cursor)
                .map(|c| c.udt.as_str())
                .unwrap_or(""),
            cursor,
        )?;
        if mode == Mode::Append && layout.require_partition_filter {
            return Err(self.require_partition_filter_error(cursor));
        }
        // The state row BEFORE the emptiness check, and its whole vocabulary:
        // `naming::cursor_watermark` refuses a drain's row (an LSN is not a
        // cursor value) and another cursor's, whether or not the table has
        // rows. Until 0.57.0 this read took `watermark` alone, after the
        // emptiness return — an append onto a drained table resumed from the
        // LSN as if it were an id, and an emptied one overwrote the drain's
        // state.
        //
        // The state table is append-only: take MY newest row and check for other
        // sources' rows, both relative to the newest `*` replace-barrier — all
        // resolved server-side in one free SELECT (timestamps never round-trip
        // through text). `o` is referenced once, so its row is one row (its
        // cells never come from two tie-broken picks); `present` tells "no
        // row" from a row whose cells are NULL.
        let (own_state, siblings) = if self.conn.table_get(STATE_TABLE).await?.is_some() {
            let sql = format!(
                "WITH s AS (SELECT * FROM {state} WHERE dest_table = '{dt}'), \
                 b AS (SELECT IFNULL(MAX(synced_at), TIMESTAMP '1970-01-01') AS ts \
                       FROM s WHERE source_id = '*'), \
                 o AS (SELECT 'true' AS present, watermark, cursor_col, mode FROM s, b \
                       WHERE source_id = '{sid}' AND synced_at > b.ts \
                       ORDER BY synced_at DESC LIMIT 1), \
                 x AS (SELECT CAST(COUNT(*) > 0 AS STRING) AS sib FROM s, b \
                       WHERE source_id NOT IN ('*', '{sid}') AND synced_at > b.ts) \
                 SELECT o.present, o.watermark, o.cursor_col, o.mode, x.sib \
                 FROM x LEFT JOIN o ON TRUE",
                state = self.fq(STATE_TABLE),
                dt = sql_str(&self.final_table),
                sid = sql_str(source_id),
            );
            let rows = self.conn.query(&sql).await?;
            let row = rows.into_iter().next().unwrap_or_default();
            let cell = |i: usize| row.get(i).cloned().flatten();
            let own = (cell(0).as_deref() == Some("true"))
                .then(|| crate::naming::StateRow::new(cell(1), cell(2), cell(3)));
            let sib = cell(4).as_deref() == Some("true");
            // The SELECT above just paid for the table's whole append-only
            // history; if it has bloated past the threshold, fold it down to
            // what readers can still use. Best-effort — an error is noted
            // inside and never fails the run.
            self.conn.compact_state_if_bloated().await;
            (
                crate::naming::cursor_watermark(&self.final_table, cursor, own)?,
                sib,
            )
        } else {
            (None, false)
        };
        let (row_count, data_wm) =
            match self.count_and_max_cursor(&self.final_table, &max_expr).await {
                Ok(v) => v,
                Err(e) if mode == Mode::Append && is_bq_partition_filter_error(&e) => {
                    return Err(self.require_partition_filter_error(cursor));
                }
                Err(e) => return Err(e),
            };
        // An emptied table cannot carry a watermark — resync must work.
        if row_count == 0 {
            return Ok(DestState {
                exists: true,
                watermark: None,
            });
        }
        if own_state.is_none() && siblings {
            return Err(Error::InvalidInput(format!(
                "destination {} is fed by other sources (fan-in) but has no state row \
                 for THIS source — appending on the shared data watermark would skip \
                 rows; run once with mode='replace' or clean `_apitap_state`",
                self.final_table
            )));
        }
        // B357: Non-empty table, no own_state, no siblings, and NULL cursor in every row:
        // refuse Append uniformly (matching Postgres, MySQL, Iceberg, ClickHouse) instead
        // of returning watermark=None and re-copying the entire table on every cycle.
        if data_wm.is_none() && own_state.is_none() && mode == Mode::Append {
            return Err(crate::sink::postgres::null_cursor_refusal(
                &self.final_table,
                cursor,
            ));
        }
        let watermark = match (own_state, data_wm) {
            (Some(s), Some(d)) => {
                // Numeric when both parse; a numeric data max with garbage state
                // takes the data (bounded re-read, never a skip); two text values
                // (timestamps render sortably) compare lexicographically.
                Some(
                    match (s.parse::<i128>().is_ok(), d.parse::<i128>().is_ok()) {
                        (true, true) => wm_pick(true, s, d),
                        (true, false) => s,
                        (false, true) => d,
                        (false, false) => wm_pick(false, s, d),
                    },
                )
            }
            (Some(s), None) => Some(s),
            (None, d) => d,
        };
        Ok(DestState {
            exists: true,
            watermark,
        })
    }

    /// Delete every worker staging table this run registered.
    /// See [`crate::sink::Sink::discard`].
    ///
    /// The registry is the authority, not a name scan: a BigQuery load job
    /// fans out into `<base>_0 … _N` and only the registry knows which ones
    /// this run actually created. Every one of them carries this run's token.
    async fn release_lock(&self) {
        if self.keep_if_lock_must_stay() { return; }
        if crate::shutdown::process_exit_requested() {
            self.release_bounded(crate::shutdown::exit_cleanup_budget(
                crate::shutdown::PROCESS_EXIT_BUDGET,
            ))
            .await;
        } else {
            self.release().await;
        }
    }

    async fn discard(&self) -> Result<()> {
        if self
            .publish_uncertain
            .load(std::sync::atomic::Ordering::Acquire)
        {
            return Ok(());
        }
        if let Some(hub) = &self.pq_hub {
            hub.clear_pool();
        }
        if self.keep_if_lock_must_stay() { return Ok(()); }
        let stagings: Vec<String> = self.staging_registry.lock().expect("registry lock").clone();
        if crate::shutdown::process_exit_requested() {
            let drop_budget = crate::shutdown::exit_remaining_reserved(std::time::Duration::from_millis(2500), crate::shutdown::EXIT_MARKER_RESERVE);
            let rel_budget = crate::shutdown::exit_cleanup_budget(crate::shutdown::PROCESS_EXIT_BUDGET);
            let a = self.announced.lock().expect("announcement").take();
            tokio::join!(
                async {
                    if let Some(a) = a {
                        if let Err(a) = crate::guard::release_with_timeout(&self.guard(), a, rel_budget).await { a.abandon(); }
                    }
                },
                async {
                    if !drop_budget.is_zero() && !stagings.is_empty() {
                        let _ = tokio::time::timeout(drop_budget, self.delete_stagings(&stagings)).await;
                    }
                },
            );
            return Ok(());
        }
        let res = self.delete_stagings(&stagings).await;
        self.release().await;
        res
    }

    async fn finalize(&self, rows: u64, mode: Mode) -> Result<()> {
        if !self.is_cdc_bootstrap {
            let r = self.finalize_inner(rows, mode).await;
            // Either outcome ends the run, so the announcement goes either way.
            self.release_lock().await;
            return r;
        }
        match crate::pipeline::await_with_shutdown_grace(
            self.finalize_inner(rows, mode),
            std::time::Duration::from_secs(4),
        )
        .await
        {
            Ok(Ok(())) => {
                if crate::shutdown::process_exit_requested() {
                    self.release_bounded(crate::shutdown::exit_cleanup_budget(
                        crate::shutdown::PROCESS_EXIT_BUDGET,
                    ))
                    .await;
                } else {
                    self.release().await;
                }
                Ok(())
            }
            Ok(Err(e)) => {
                if crate::shutdown::process_exit_requested()
                    && (self
                        .publish_uncertain
                        .load(std::sync::atomic::Ordering::Acquire)
                        || self
                            .copy_in_flight
                            .load(std::sync::atomic::Ordering::Acquire))
                {
                    self.publish_uncertain
                        .store(true, std::sync::atomic::Ordering::Release);
                    self.keep_announcement_for_uncertain_publish();
                } else {
                    self.copy_in_flight
                        .store(false, std::sync::atomic::Ordering::Release);
                }
                Err(e)
            }
            Err(()) => {
                // Shutdown grace expired while publish/copy was still running:
                // keep marker and stagings ONLY if a copy job may genuinely
                // still be in flight.
                if self
                    .copy_in_flight
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    self.publish_uncertain
                        .store(true, std::sync::atomic::Ordering::Release);
                    self.keep_announcement_for_uncertain_publish();
                }
                Err(crate::pipeline::bootstrap_exit_error())
            }
        }
    }
}

impl BqSink {
    /// Delete every staging table with bounded concurrency (16 in-flight),
    /// attempting all deletes and returning the first error (if any) so `discard`
    /// never leaves trailing tables behind on a partial failure.
    async fn delete_stagings(&self, stagings: &[String]) -> Result<()> {
        use futures::StreamExt;
        let conn = self.conn.clone();
        let results: Vec<Result<()>> = futures::stream::iter(stagings.iter().cloned())
            .map(move |t| {
                let c = conn.clone();
                async move { c.table_delete(&t).await }
            })
            .buffer_unordered(16)
            .collect()
            .await;
        let mut first_err = None;
        for r in results {
            if let Err(e) = r {
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// The destination, replaced by an empty table with this run's columns
    /// (the schema `prepare` built for the load jobs).
    async fn publish_empty_target(&self) -> Result<()> {
        let fields = self.job_config["configuration"]["load"]["schema"]["fields"].clone();
        if !fields.is_array() {
            return Err(Error::Transfer(format!(
                "bigquery: no schema to publish an empty {} with (internal: prepare did not run)",
                self.final_table
            )));
        }
        if self.conn.table_get(&self.final_table).await?.is_some() {
            self.conn.table_delete(&self.final_table).await?;
        }
        self.conn.table_create(&self.final_table, &fields).await
    }

    /// Pre-probe `_apitap_state` in parallel with the Replace copy job:
    /// - when `source_id.is_some()` (flipped bootstrap), ensure the state table and
    ///   fetch server timestamp so the barrier+state row writes immediately after copy;
    /// - when `source_id.is_none()` (plain replace), only return `Some(now)` if
    ///   `_apitap_state` exists AND already holds at least one row for `self.final_table`,
    ///   avoiding a ~1.5 s no-op DML INSERT on fresh tables while preserving full
    ///   replace-barrier semantics whenever prior state exists.
    async fn probe_replace_barrier_time(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>> {
        if self.source_id.is_some() {
            let ((), now) = tokio::try_join!(self.ensure_state_table(), self.server_now())?;
            return Ok(Some(now));
        }
        if self.conn.table_get(STATE_TABLE).await?.is_none() {
            return Ok(None);
        }
        let sql = format!(
            "SELECT CAST(EXISTS(SELECT 1 FROM {state} WHERE dest_table = '{dt}') AS STRING), \
             FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', CURRENT_TIMESTAMP())",
            state = self.fq(STATE_TABLE),
            dt = sql_str(&self.final_table),
        );
        let rows = match self.conn.query(&sql).await {
            Ok(r) => r,
            Err(Error::Transfer(m))
                if is_status(&m, 404) || m.contains("Not found") || m.contains("was not found") =>
            {
                return Ok(None);
            }
            Err(e) => return Err(e),
        };
        let row = rows.into_iter().next().unwrap_or_default();
        if row.first().and_then(|c| c.as_deref()) != Some("true") {
            return Ok(None);
        }
        let txt = row
            .get(1)
            .and_then(|c| c.as_deref())
            .ok_or_else(|| Error::Transfer("bigquery CURRENT_TIMESTAMP returned nothing".into()))?;
        let now = chrono::DateTime::parse_from_rfc3339(txt)
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .map_err(|e| Error::Transfer(format!("bigquery CURRENT_TIMESTAMP parse: {e}")))?;
        Ok(Some(now))
    }

    async fn finalize_inner(&self, rows: u64, mode: Mode) -> Result<()> {
        if let Some(hub) = &self.pq_hub {
            hub.clear_pool();
        }
        let stagings: Vec<String> = self.staging_registry.lock().expect("registry lock").clone();
        if rows == 0 {
            self.delete_stagings(&stagings).await?;
            // D4: a log_based bootstrap of an empty source. The 0-row guard
            // left no target at all, so every later window failed "target
            // does not exist" forever; and a re-bootstrap from a now-empty
            // source kept the old rows under a fresh watermark. The bootstrap
            // is a Replace, so it lands what the source holds: nothing, in a
            // table with the source's columns.
            if self.publish_empty && mode == Mode::Replace {
                // `self.announced` (`__apitap_lock`) is held continuously from
                // `BqSink::prepare()` through all of `finalize_inner()` until
                // `self.release().await` runs after `finalize_inner()` returns.
                // Check `_apitap_source_rel` (and pre-fetch `server_now` only
                // if active oid rows exist) STRICTLY BEFORE modifying the target.
                let active_oid_ts_us = self
                    .conn
                    .active_source_rel_max_ts_us(&self.final_table)
                    .await?;
                let sr_barrier_ts_us = if let Some(max_oid_ts_us) = active_oid_ts_us {
                    let now = self.conn.server_now().await?;
                    Some(compute_source_rel_barrier_ts_us(now, max_oid_ts_us))
                } else {
                    None
                };
                self.publish_empty_target().await?;
                if self.conn.table_get(STATE_TABLE).await?.is_some() || self.source_id.is_some() {
                    self.write_barrier_and_state(None, 0).await?;
                }
                // B339: write `_apitap_source_rel` `*` barrier strictly AFTER
                // target publish and `_apitap_state` barrier finish cleanly,
                // using the pre-fetched timestamp; propagate any failure loudly.
                if let Some(ts_us) = sr_barrier_ts_us {
                    self.conn
                        .write_source_rels_at_us(
                            &[(self.final_table.clone(), "*".to_string(), None)],
                            ts_us,
                        )
                        .await?;
                }
            }
            return Ok(());
        }
        // The loaders tracked MAX(cursor) while transcoding — no billed query.
        let staged_wm = self.staged_wm.lock().expect("wm lock").clone();
        let t_fin = std::time::Instant::now();
        match mode {
            Mode::Replace => {
                // `self.announced` (`__apitap_lock`) is held continuously from
                // `BqSink::prepare()` through all of `finalize_inner()` until
                // `self.release().await` runs after `finalize_inner()` returns.
                // Read `_apitap_source_rel` STRICTLY BEFORE submitting any copy
                // job so 403/5xx aborts without touching the destination table.
                let active_oid_ts_us = self
                    .conn
                    .active_source_rel_max_ts_us(&self.final_table)
                    .await?;
                // Overlap the atomic copy job with probing `_apitap_state` + server clock
                // on non-CDC full loads; when `_apitap_source_rel` has active rows,
                // pre-fetch the clock (reusing `probe_replace_barrier_time`'s `now`)
                // strictly before publishing so zero `server_now()` runs after publish.
                let (barrier_now, sr_barrier_ts_us) = if let Some(max_oid_ts_us) = active_oid_ts_us {
                    let barrier_now = self.probe_replace_barrier_time().await?;
                    let sr_now = match barrier_now {
                        Some(now) => now,
                        None => self.conn.server_now().await?,
                    };
                    let sr_ts = compute_source_rel_barrier_ts_us(sr_now, max_oid_ts_us);
                    self.copy_stagings_into_final(&stagings, "WRITE_TRUNCATE")
                        .await?;
                    (barrier_now, Some(sr_ts))
                } else {
                    let ((), barrier_now) = tokio::try_join!(
                        self.copy_stagings_into_final(&stagings, "WRITE_TRUNCATE"),
                        self.probe_replace_barrier_time(),
                    )?;
                    (barrier_now, None)
                };
                if std::env::var("APITAP_DEBUG").is_ok() {
                    eprintln!(
                        "[bq finalize] copy={:.2}s stagings={} barrier={}",
                        t_fin.elapsed().as_secs_f64(),
                        stagings.len(),
                        barrier_now.is_some()
                    );
                }
                let state_fut = async {
                    if let Some(now) = barrier_now {
                        let mut lines = self.state_row(now, "*", None, "replace-barrier", 0, -1000);
                        if let (Some(sid), Some(wm)) =
                            (self.source_id.as_deref(), staged_wm.as_deref())
                        {
                            lines.push_str(&self.state_row(now, sid, Some(wm), self.mode_str, rows, 0));
                        }
                        self.conn.append_state(lines.into_bytes()).await?;
                    }
                    Ok(())
                };
                tokio::try_join!(self.delete_stagings(&stagings), state_fut)?;
                // B339: write `_apitap_source_rel` `*` barrier strictly AFTER
                // target publish AND `_apitap_state` barrier + staging cleanup
                // finish cleanly, never racing inside `try_join!` where a
                // `_apitap_source_rel` failure could cancel `state_fut` and
                // leave old watermarks active over replaced data; uses the
                // pre-fetched timestamp (zero post-publish `server_now()`) and
                // propagates any failure loudly.
                if let Some(ts_us) = sr_barrier_ts_us {
                    self.conn
                        .write_source_rels_at_us(
                            &[(self.final_table.clone(), "*".to_string(), None)],
                            ts_us,
                        )
                        .await?;
                }
                if std::env::var("APITAP_DEBUG").is_ok() {
                    eprintln!("[bq finalize] total={:.2}s", t_fin.elapsed().as_secs_f64());
                }
                Ok(())
            }
            Mode::Append => {
                let pre_state_fut = async {
                    if staged_wm.is_some() && self.source_id.is_some() {
                        let ((), now) =
                            tokio::try_join!(self.ensure_state_table(), self.server_now())?;
                        Ok(Some(now))
                    } else {
                        Ok(None)
                    }
                };
                let ((), append_now) = tokio::try_join!(
                    self.copy_stagings_into_final(&stagings, "WRITE_APPEND"),
                    pre_state_fut,
                )?;
                let state_fut = async {
                    if let (Some(now), Some(sid), Some(wm)) =
                        (append_now, self.source_id.as_deref(), staged_wm.as_deref())
                    {
                        let row = self.state_row(now, sid, Some(wm), self.mode_str, rows, 0);
                        self.conn.append_state(row.into_bytes()).await?;
                    }
                    Ok(())
                };
                tokio::try_join!(self.delete_stagings(&stagings), state_fut)?;
                Ok(())
            }
            // log_based is applied by crate::logbased::dest_bq, never the bulk
            // sink — reaching here means the bootstrap's Mode::Replace was left
            // as LogBased, which is a bug.
            Mode::LogBased => Err(Error::Transfer(
                "log_based reached the BigQuery bulk sink — the CDC path is \
                 logbased::dest_bq (internal invariant broken)"
                    .into(),
            )),
            Mode::Merge => Err(Error::InvalidInput(
                "merge is not supported for BigQuery destinations yet".into(),
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 0.65.0: binary columns are BYTES on BigQuery's parquet lane too — a
    /// Postgres `bytea` and MySQL's binary family, judged by engine (a
    /// Postgres `bit` is a bit string; MySQL `geometry` is not bytes) — and
    /// the gate the S3/GCS/Iceberg parquet sinks share is left as it was.
    #[test]
    fn binary_columns_ride_the_bigquery_parquet_lane() {
        let col = |udt: &str| crate::plan::ColumnPlan {
            name: "c".into(),
            nullable: true,
            int_pk: false,
            native_ddl: None,
            udt: udt.into(),
            precision: None,
            scale: None,
            base: None,
        };
        for udt in ["binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob", "bit"] {
            assert!(super::bq_bytes_col("mysql", &col(udt)), "{udt}");
            assert!(super::bq_parquet_col_ok("mysql", &col(udt)), "{udt}");
        }
        assert!(super::bq_bytes_col("postgres", &col("bytea")));
        assert!(super::bq_parquet_col_ok("postgres", &col("bytea")));
        assert!(!super::bq_bytes_col("postgres", &col("bit")));
        assert!(!super::bq_bytes_col("mysql", &col("geometry")));
        assert!(!super::bq_parquet_col_ok("mysql", &col("geometry")));
        assert!(!super::bq_bytes_col("github+api", &col("bytea")));
        // The shared parquet gate now encodes PG bytea & MySQL binary/blob as BYTE_ARRAY too.
        assert!(crate::wire::bqparquet::parquet_col_ok("postgres", "bytea", None));
        assert!(crate::wire::bqparquet::parquet_col_ok("mysql", "blob", None));
        assert!(!crate::wire::bqparquet::parquet_col_ok("postgres", "bit", None));
        assert!(!crate::wire::bqparquet::parquet_col_ok("mysql", "geometry", None));
    }

    /// D19: the state rows a load job carried, as one INSERT with the same
    /// values — a missing field NULL, the count a number, the stamp a
    /// TIMESTAMP — and a sandbox's DML refusal is told from a failed statement.
    #[test]
    fn state_rows_become_one_insert() {
        let nd = concat!(
            r#"{"dest_table":"t","source_id":"*","mode":"replace-barrier","last_rows":0,"synced_at":"2026-11-05T01:02:03.000004Z"}"#,
            "\n",
            r#"{"dest_table":"t","source_id":"pg:x","mode":"append","last_rows":12,"watermark":"o'k","cursor_col":"id","synced_at":"2026-11-05T01:02:03.001004Z"}"#,
            "\n"
        );
        let sql = super::state_insert_sql("`p.d._apitap_state`", nd.as_bytes()).unwrap();
        assert!(sql.starts_with("INSERT INTO `p.d._apitap_state` (dest_table, source_id"), "{sql}");
        assert!(sql.contains("('t', '*', NULL, NULL, 'replace-barrier', 0, TIMESTAMP '2026-11-05T01:02:03.000004Z')"), "{sql}");
        assert!(sql.contains("('t', 'pg:x', 'id', 'o\\'k', 'append', 12, TIMESTAMP '2026-11-05T01:02:03.001004Z')"), "{sql}");
        assert!(super::dml_unavailable(r#"{"reason":"billingNotEnabled","message":"Billing has not been enabled for this project."}"#));
        assert!(!super::dml_unavailable("Syntax error: Unexpected identifier"));
    }

    /// P2/R2-26 L2: a 308's Range is what the session kept.
    #[test]
    fn a_308_range_says_what_was_persisted() {
        assert_eq!(super::persisted_from(Some("bytes=0-1048575")), 1_048_576);
        assert_eq!(super::persisted_from(None), 0);
        assert_eq!(super::persisted_from(Some("junk")), 0);
    }

    /// P2: a status is read from the message's head, never from the URL.
    #[test]
    fn statuses_are_read_from_the_head_not_the_url() {
        let forbidden = "bigquery 403 Forbidden on https://bigquery.googleapis.com/bigquery/v2/projects/acme-409123/datasets/sales_2404/tables: rateLimitExceeded";
        assert!(!super::is_conflict(forbidden) && !super::is_status(forbidden, 404));
        assert!(super::is_conflict(
            "bigquery 409 Conflict on .../tables: Already Exists: Table p:d.t"
        ));
        assert!(super::is_status("bigquery 404 Not Found on .../d", 404));
    }

    /// P2/R2-26: control characters never reach a literal raw.
    #[test]
    fn literals_escape_control_characters() {
        assert_eq!(super::sql_str("a\nb\r\tc"), "a\\nb\\r\\tc");
        assert_eq!(super::sql_str("o'k\\"), "o\\'k\\\\");
        assert_eq!(super::sql_str("x\u{1}"), "x\\u0001");
        assert!(!super::sql_str("a\nb").contains('\n'));
    }

    /// P2: an upload error never carries the session URI; a truncated 200
    /// body is an error, not an empty answer (T7).
    #[test]
    fn upload_errors_hide_the_session_and_bodies_are_read_whole() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let e = reqwest::Client::new()
                .get("http://127.0.0.1:1/x?upload_id=SECRET")
                .send()
                .await
                .unwrap_err();
            let m = super::upload_err(e).to_string();
            assert!(!m.contains("SECRET"), "{m}");

            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = l.local_addr().unwrap().port();
            tokio::spawn(async move {
                let (mut c, _) = l.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let _ = c.read(&mut buf).await;
                let _ = c
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{\"a\"")
                    .await;
            });
            let resp = reqwest::get(format!("http://127.0.0.1:{port}/"))
                .await
                .unwrap();
            assert!(
                super::body_text(resp, "probe").await.is_err(),
                "a body cut short is an error"
            );
        });
    }

    /// A job task that resolves to `rows`, for the ownership tests below.
    fn job(id: &str, r: Result<u64>) -> PendingJob {
        PendingJob {
            job: Arc::new(std::sync::Mutex::new((id.to_string(), None))),
            stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            handle: pipe::JoinOnce::new(tokio::spawn(async move { r })),
        }
    }

    /// F-A: an error while waiting for one sealed file's job must leave every
    /// LATER job OWNED, because a dropped `JoinHandle` is detached on tokio —
    /// the job keeps loading, `discard` deletes the staging under it, and a
    /// PENDING job re-creates it (CREATE_IF_NEEDED), so the next run refuses
    /// `locked:`. 0.57.0 took the whole vector, so the early return dropped the
    /// rest and proved nothing.
    #[tokio::test]
    async fn an_error_mid_commit_leaves_every_later_job_owned() {
        let mut jobs: std::collections::VecDeque<_> = vec![
            job("first", Ok(10)),
            job("second", Err(Error::Transfer("job second failed".into()))),
            job("third", Ok(30)),
        ]
        .into();

        let err = BqLoader::await_jobs(&mut jobs)
            .await
            .expect_err("the failing job is the error");
        assert!(err.to_string().contains("second"), "got: {err}");

        assert_eq!(
            jobs.len(),
            1,
            "the un-awaited handle must still be owned by the loader: {jobs:?}"
        );
        assert_eq!(
            jobs[0].job.lock().unwrap().0, "third",
            "and it is the one that had not been awaited"
        );
        // Still live: awaiting it now is what `quiesce` does. A detached handle
        // could not be awaited at all — its value would already be gone.
        assert_eq!(BqLoader::await_jobs(&mut jobs).await.expect("third"), 30);
        assert!(jobs.is_empty(), "quiesce's loop drains the rest");
    }

    /// The clean path still adds up every job's committed rows.
    #[tokio::test]
    async fn commit_adds_up_every_jobs_rows() {
        let mut jobs: std::collections::VecDeque<_> = vec![job("a", Ok(7)), job("b", Ok(5))].into();
        assert_eq!(BqLoader::await_jobs(&mut jobs).await.expect("all done"), 12);
        assert!(jobs.is_empty(), "nothing is left to quiesce");
    }

    /// The body of `fn <header>`, brace matched with strings stepped over (a
    /// `format!` in these bodies carries `{committed}` and `{}`).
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

    /// What the ownership test above cannot reach: `finish`'s arms, because a
    /// BqLoader needs a BigQuery connection (jobs.cancel, poll_job). So the
    /// wiring is pinned by shape — `finish` consumes the loader, so its error
    /// arms must run the SAME routine `abort` runs, or a job outlives
    /// `discard`. This does NOT prove the cancel and the poll reach Google; that
    /// is `e2e_worker_cancel.py bq`.
    #[test]
    fn finish_quiesces_before_it_hands_back_its_error() {
        let src = include_str!("bigquery.rs");
        let finish = fn_body(src, "async fn finish(mut self) -> Result<u64> {");
        assert!(
            finish.contains("self.commit().await"),
            "finish delegates: {finish}"
        );
        assert!(
            finish.contains("self.quiesce().await"),
            "finish consumed the loader, so its error arm must quiesce: {finish}"
        );
        let abort = fn_body(src, "async fn abort(mut self, cause: Error) -> Error {");
        assert!(
            abort.contains("self.quiesce().await"),
            "abort shares it: {abort}"
        );
        let commit = fn_body(src, "async fn commit(&mut self) -> Result<u64> {");
        assert!(
            commit.contains("Self::await_jobs(&mut self.pending_jobs)"),
            "commit waits in place: {commit}"
        );
        assert!(
            !commit.contains("mem::take"),
            "commit must never take the whole list: {commit}"
        );
        let quiesce = fn_body(src, "async fn quiesce(&mut self) {");
        assert!(
            quiesce.contains("/cancel"),
            "every job is cancelled: {quiesce}"
        );
        assert!(
            quiesce.contains("p.handle.join().await"),
            "and awaited to terminal: {quiesce}"
        );
        assert!(
            quiesce.contains("poll_job"),
            "with one extra poll: {quiesce}"
        );
    }

    /// The compaction deletes only rows older than their OWN key's newest:
    /// widen the comparison to `<=` and every key loses its newest row too;
    /// drop a key column and one source's rows are deleted for another's.
    /// Its safety beside concurrent writers is asked of BigQuery by
    /// `e2e_bq_state_compact.py`; this pins the predicate that argument rests on.
    #[test]
    fn state_compaction_deletes_only_superseded_rows() {
        let sql = compact_state_sql("`p.d._apitap_state`");
        let flat = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            flat.starts_with("DELETE FROM `p.d._apitap_state` x WHERE EXISTS ("),
            "{flat}"
        );
        for part in [
            "MAX(synced_at) AS newest FROM `p.d._apitap_state` GROUP BY dest_table, source_id",
            "y.dest_table = x.dest_table",
            "y.source_id = x.source_id",
            "x.synced_at < y.newest",
        ] {
            assert!(flat.contains(part), "missing {part:?} in {flat}");
        }
        assert!(!flat.contains("<="), "{flat}");
    }

    fn t(d: Delivered, raw: &[u8]) -> String {
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        append_csv_value(raw, &d, &mut out, &mut scratch);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn csv_values_per_type() {
        assert_eq!(
            t(
                Delivered::Int {
                    bytes: 8,
                    unsigned: false
                },
                b"42"
            ),
            "42"
        );
        assert_eq!(t(Delivered::Bool, b"t"), "true");
        assert_eq!(t(Delivered::Bool, b"f"), "false");
        assert_eq!(t(Delivered::Float64, b"1.5"), "1.5");
        assert_eq!(t(Delivered::Float64, b"NaN"), "NaN");
        assert_eq!(
            t(Delivered::Decimal { p: 18, s: 4 }, b"12345.6789"),
            "12345.6789"
        );
        assert_eq!(
            t(Delivered::DateTime { utc: true }, b"2026-01-01 00:00:00+00"),
            "2026-01-01 00:00:00+00:00"
        );
        assert_eq!(
            t(
                Delivered::DateTime { utc: true },
                b"2026-01-01 00:00:00+05:30"
            ),
            "2026-01-01 00:00:00+05:30"
        );
        // text: raw when clean, quoted when empty or holding specials
        assert_eq!(t(Delivered::Text, b"hello"), "hello");
        assert_eq!(t(Delivered::Text, b""), "\"\""); // empty string, NOT NULL
        assert_eq!(t(Delivered::Text, b"a,b"), "\"a,b\"");
        assert_eq!(t(Delivered::Text, b"say \"hi\""), "\"say \"\"hi\"\"\"");
        // TSV-escaped newline unescapes, then rides inside quotes
        assert_eq!(t(Delivered::Text, b"a\\nb"), "\"a\nb\"");
        assert_eq!(t(Delivered::Json, br#"{"a": 1}"#), "\"{\"\"a\"\": 1}\"");
        assert_eq!(t(Delivered::Bytes, b"\\\\x4869"), "SGk=");
    }

    #[test]
    fn tsv_rows_to_csv_with_null_vs_empty() {
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Text,
        ];
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mut wm = None;
        let rows = tsv_to_csv(
            b"1\thello\n2\t\\N\n3\t\n",
            &delivered,
            false,
            None,
            &mut wm,
            &mut out,
            &mut scratch,
        )
        .unwrap();
        assert_eq!(rows, 3);
        // row 2: NULL -> unquoted empty; row 3: empty string -> quoted ""
        assert_eq!(String::from_utf8(out).unwrap(), "1,hello\n2,\n3,\"\"\n");
    }

    #[test]
    fn empty_line_is_a_real_row_for_single_text_column() {
        let delivered = vec![Delivered::Text];
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mut wm = None;
        let rows = tsv_to_csv(
            b"a\n\nb\n",
            &delivered,
            false,
            None,
            &mut wm,
            &mut out,
            &mut scratch,
        )
        .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(String::from_utf8(out).unwrap(), "a\n\"\"\nb\n");
    }

    #[test]
    fn tsv_field_count_mismatch_is_loud() {
        let delivered = vec![Delivered::Int {
            bytes: 8,
            unsigned: false,
        }];
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mut wm = None;
        assert!(tsv_to_csv(
            b"1\t2\n",
            &delivered,
            false,
            None,
            &mut wm,
            &mut out,
            &mut scratch
        )
        .is_err());
        assert!(tsv_to_csv(
            b"",
            &delivered,
            false,
            None,
            &mut wm,
            &mut out,
            &mut scratch
        )
        .is_ok());
    }

    #[test]
    fn loader_tracks_cursor_max_during_transcode() {
        let delivered = vec![
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Text,
        ];
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mut wm = None;
        tsv_to_csv(
            b"9\ta\n100\tb\n21\tc\n",
            &delivered,
            false,
            Some((0, true)),
            &mut wm,
            &mut out,
            &mut scratch,
        )
        .unwrap();
        assert_eq!(wm.as_deref(), Some("100")); // numeric, not lexicographic
        let mut wm2 = None;
        tsv_to_csv(
            b"\\N\tx\n",
            &delivered,
            false,
            Some((0, true)),
            &mut wm2,
            &mut out,
            &mut scratch,
        )
        .unwrap();
        assert_eq!(wm2, None);
    }

    #[test]
    fn bq_types_map_losslessly() {
        assert_eq!(
            bq_type_of(&Delivered::Int {
                bytes: 8,
                unsigned: true
            }),
            "NUMERIC"
        );
        assert_eq!(
            bq_type_of(&Delivered::Int {
                bytes: 8,
                unsigned: false
            }),
            "INT64"
        );
        assert_eq!(bq_type_of(&Delivered::Decimal { p: 18, s: 4 }), "NUMERIC");
        // NUMERIC holds <=29 integer digits at scale <=9 - (38,9) fits exactly.
        assert_eq!(bq_type_of(&Delivered::Decimal { p: 38, s: 9 }), "NUMERIC");
        assert_eq!(
            bq_type_of(&Delivered::Decimal { p: 40, s: 10 }),
            "BIGNUMERIC"
        );
        assert_eq!(bq_type_of(&Delivered::Decimal { p: 76, s: 30 }), "STRING");
        assert_eq!(
            bq_type_of(&Delivered::Decimal { p: 65, s: 30 }),
            "BIGNUMERIC"
        );
        assert_eq!(bq_type_of(&Delivered::DateTime { utc: true }), "TIMESTAMP");
        assert_eq!(bq_type_of(&Delivered::DateTime { utc: false }), "DATETIME");
        assert_eq!(bq_type_of(&Delivered::Json), "STRING"); // both lanes
    }

    #[test]
    fn base64_and_hex_roundtrip() {
        let mut out = Vec::new();
        base64_into(b"Man", &mut out);
        assert_eq!(out, b"TWFu");
        out.clear();
        base64_into(b"Ma", &mut out);
        assert_eq!(out, b"TWE=");
        out.clear();
        base64_into(b"M", &mut out);
        assert_eq!(out, b"TQ==");
    }

    #[test]
    fn column_names_validated_not_renamed() {
        assert!(check_col_name("valid_name1").is_ok());
        assert!(check_col_name("_leading").is_ok());
        assert!(check_col_name("1digit").is_err());
        assert!(check_col_name("has space").is_err());
        assert!(check_col_name("has-dash").is_err());
    }

    #[test]
    fn cursor_max_renders_in_source_style() {
        assert!(BqSink::cursor_max_expr("postgres", "timestamptz", "ts")
            .unwrap()
            .contains("FORMAT_TIMESTAMP"));
        // MySQL inverts the spellings: "timestamp"=UTC → TIMESTAMP,
        // "datetime"=tz-less → DATETIME.
        assert!(BqSink::cursor_max_expr("mysql", "timestamp", "ts")
            .unwrap()
            .contains("FORMAT_TIMESTAMP"));
        assert!(BqSink::cursor_max_expr("mysql", "datetime", "ts")
            .unwrap()
            .contains("FORMAT_DATETIME"));
        assert!(BqSink::cursor_max_expr("postgres", "timestamp", "ts")
            .unwrap()
            .contains("FORMAT_DATETIME"));
        assert!(BqSink::cursor_max_expr("postgres", "int8", "id")
            .unwrap()
            .starts_with("CAST(MAX"));
    }

    #[test]
    fn empty_bytea_stays_empty_not_null() {
        assert_eq!(t(Delivered::Bytes, b"\\\\x"), "\"\"");
        assert_eq!(t(Delivered::Bytes, b"\\\\x4869"), "SGk=");
    }

    #[test]
    fn single_column_null_marker_round_trip() {
        let delivered = vec![Delivered::Text];
        let mut out = Vec::new();
        let mut scratch = Vec::new();
        let mut wm = None;
        tsv_to_csv(
            b"a\n\\N\n\\\\N\n",
            &delivered,
            true,
            None,
            &mut wm,
            &mut out,
            &mut scratch,
        )
        .unwrap();
        // value 'a'; NULL -> marker; literal text "\N" -> quoted
        assert_eq!(String::from_utf8(out).unwrap(), "a\n\\N\n\"\\N\"\n");
    }

    #[test]
    fn wm_pick_never_skips() {
        assert_eq!(wm_pick(true, "1000".into(), "500".into()), "1000");
        assert_eq!(wm_pick(true, "500".into(), "1000".into()), "1000");
        assert_eq!(wm_pick(true, "garbage".into(), "500".into()), "500");
        assert_eq!(
            wm_pick(
                false,
                "2026-01-02 00:00:00+00".into(),
                "2026-01-01 00:00:00+00".into()
            ),
            "2026-01-02 00:00:00+00"
        );
    }

    #[test]
    fn bq_lane_order_defaults_to_parquet_unless_explicit_small_parallel() {
        for p in 1..=12 {
            assert_eq!(
                BqSink::lane_order_for(p, false),
                [WireFormat::PgCopyBinary, WireFormat::TabSeparated],
                "auto run with pipes={p} must prefer Parquet"
            );
        }
        for p in 1..=3 {
            assert_eq!(
                BqSink::lane_order_for(p, true),
                [WireFormat::TabSeparated, WireFormat::PgCopyBinary],
                "explicit parallel={p} keeps CSV lane"
            );
        }
        for p in 4..=12 {
            assert_eq!(
                BqSink::lane_order_for(p, true),
                [WireFormat::PgCopyBinary, WireFormat::TabSeparated],
                "explicit parallel={p} chooses Parquet lane"
            );
        }
    }

    #[test]
    fn url_requires_project_and_dataset() {
        // parse() is async because of the token exchange; check the URL part
        // synchronously through the error paths of a blocking runtime.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        for bad in [
            "bigquery://",
            "bigquery://proj",
            "bigquery://proj/ds?nope=1",
        ] {
            assert!(rt.block_on(BqConn::parse(bad)).is_err(), "{bad}");
        }
    }
}

#[cfg(test)]
mod ident_tests {
    use super::bq_ident;

    #[test]
    fn identifiers_that_cannot_be_quoted_are_refused() {
        assert!(bq_ident("column", "order_id").is_ok());
        assert!(bq_ident("column", "_apitap_at").is_ok());
        // Unicode names are legal in BigQuery and must not be refused.
        assert!(bq_ident("column", "pelanggan_terlambat").is_ok());
        // A backtick would close the quoting and hand the rest of the name to
        // the parser as SQL. BigQuery cannot escape it, so it cannot be used.
        assert!(bq_ident("column", "id` , (SELECT 1) AS `x").is_err());
        // A newline splits one statement across two lines on a reviewer's
        // screen while the parser reads it as one.
        assert!(bq_ident("table", "orders\nDROP").is_err());
        assert!(bq_ident("column", "back\\slash").is_err());
        assert!(bq_ident("dataset", "").is_err());
        assert!(bq_ident("column", &"x".repeat(1025)).is_err());
    }
}

#[cfg(test)]
mod guard_tests {
    use super::*;
    use crate::naming::{artifact_ident_run, blockers, Artifact, BulkKind, RunId, GUARDED, ROOMY};

    /// G8. A worker table is classified by the name its run minted and deleted
    /// by the name it has on disk. Classify the raw `_3` id instead — 0.56.0's
    /// CDC scan did — and a peer's workers are Foreign (nobody refuses) while
    /// this run's own retried worker is never cleaned up.
    #[test]
    fn bq_listing_classifies_canonical_deletes_raw() {
        let run = RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders");
        let peer = RunId::mint_bulk(BulkKind::Swap, "postgres://other/db::orders");
        let mine = artifact_ident_run("orders", Artifact::Staging, ROOMY, &run);
        let theirs = artifact_ident_run("orders", Artifact::Staging, ROOMY, &peer);
        let names = vec![
            format!("{theirs}_3"),
            format!("{mine}_3"),
            "orders_2024".to_string(),
            "orders".to_string(),
        ];
        let listed = BqGuard::listed(&names, "orders", GUARDED);
        assert!(
            listed.contains(&crate::guard::Listed {
                canonical: theirs.clone(),
                raw: format!("{theirs}_3")
            }),
            "{listed:?}"
        );
        assert_eq!(
            listed.len(),
            2,
            "a user's orders_2024 is no candidate: {listed:?}"
        );
        let scan = blockers(
            "orders",
            ROOMY,
            &run,
            GUARDED,
            listed
                .iter()
                .map(|l| (l.canonical.as_str(), l.raw.as_str())),
        );
        assert_eq!(scan.blockers.len(), 1, "{scan:?}");
        assert_eq!(
            scan.blockers[0].name(),
            format!("{theirs}_3"),
            "refused by its raw name"
        );
        assert_eq!(
            scan.mine_leftovers,
            vec![format!("{mine}_3")],
            "deleted by its raw name"
        );
    }

    #[test]
    fn bq_load_clustering_filters_types_and_caps_at_four() {
        let fields = vec![
            json!({"name": "id", "type": "INT64"}),
            json!({"name": "score", "type": "FLOAT64"}),
            json!({"name": "payload", "type": "JSON"}),
            json!({"name": "tenant_id", "type": "INT64"}),
            json!({"name": "region", "type": "STRING"}),
            json!({"name": "created_at", "type": "TIMESTAMP"}),
            json!({"name": "extra", "type": "STRING"}),
        ];
        let req = parse_bq_cluster_cols(Some("(`id`, score, payload, tenant_id, region, created_at, extra)"));
        assert_eq!(
            resolve_bq_cluster_fields(&req, &fields),
            vec!["id", "tenant_id", "region", "created_at"]
        );
        let sql = build_bq_tables_stats_sql("my-proj", "my_ds", &["public.bq_heavy_001".into(), "bq_heavy_002".into()]).unwrap();
        assert!(sql.contains("`my-proj.my_ds.__TABLES__`"));
        assert!(sql.contains("'bq_heavy_001', 'bq_heavy_002'"));
    }
}

fn parse_bq_cluster_cols(spec: Option<&str>) -> Vec<String> {
    let Some(raw) = spec else {
        return Vec::new();
    };
    let trimmed = raw.trim();
    let inner = trimmed
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .unwrap_or(trimmed);
    let mut out = Vec::new();
    for part in inner.split(',') {
        let col = part.trim().trim_matches('`').trim_matches('"').trim();
        if !col.is_empty() && bq_ident("cluster column", col).is_ok() && !out.iter().any(|x| x == col) {
            out.push(col.to_string());
        }
    }
    out
}

fn bq_type_clusterable(ty: &str) -> bool {
    matches!(
        ty,
        "STRING"
            | "INT64"
            | "NUMERIC"
            | "BIGNUMERIC"
            | "DATE"
            | "DATETIME"
            | "TIMESTAMP"
            | "BOOL"
            | "GEOGRAPHY"
    ) || ty.starts_with("RANGE")
}

fn resolve_bq_cluster_fields(requested: &[String], fields: &[Value]) -> Vec<String> {
    let mut out = Vec::new();
    for col in requested {
        if out.len() >= 4 {
            break;
        }
        let ok = fields.iter().any(|f| {
            f["name"].as_str() == Some(col.as_str())
                && f["type"].as_str().is_some_and(bq_type_clusterable)
        });
        if ok {
            out.push(col.clone());
        }
    }
    out
}

/// Parsed target table layout from BigQuery's `tables.get` response for
/// `Mode::Append` validation and staging load job clustering (B332).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct BqTargetLayout {
    clustering_fields: Vec<String>,
    /// Human-readable description of a column or integer-range partition that
    /// BigQuery rejects when copying from an unpartitioned staging table via
    /// `Mode::Append`, or `None` for unpartitioned / ingestion-time partitioned
    /// (`_PARTITIONTIME`) tables.
    unsupported_append_partition: Option<String>,
    require_partition_filter: bool,
}

impl BqTargetLayout {
    fn from_table_meta(meta: &Value) -> Self {
        let clustering_fields = meta
            .get("clustering")
            .and_then(|c| c.get("fields"))
            .and_then(|f| f.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();

        let time_part_field = meta
            .get("timePartitioning")
            .and_then(|tp| tp.get("field"))
            .and_then(|f| f.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let range_part = meta
            .get("rangePartitioning")
            .filter(|rp| !rp.is_null());

        let unsupported_append_partition = if let Some(field) = time_part_field {
            Some(format!("column time partitioning on '{field}'"))
        } else if let Some(rp) = range_part {
            let field = rp
                .get("field")
                .and_then(|f| f.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            Some(match field {
                Some(f) => format!("integer range partitioning on '{f}'"),
                None => "integer range partitioning".to_string(),
            })
        } else {
            None
        };

        let require_partition_filter = meta
            .get("requirePartitionFilter")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
            || meta
                .get("timePartitioning")
                .and_then(|tp| tp.get("requirePartitionFilter"))
                .and_then(|v| v.as_bool())
                .unwrap_or(false);

        Self {
            clustering_fields,
            unsupported_append_partition,
            require_partition_filter,
        }
    }
}

fn bq_cluster_lists_match(configured: &[String], target: &[String]) -> bool {
    configured.len() == target.len()
        && configured
            .iter()
            .zip(target.iter())
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
}

/// Resolve the clustering fields a `Mode::Append` staging load job must carry
/// so BigQuery's `WRITE_APPEND` copy into `dest_table` succeeds (B332).
fn resolve_append_cluster_fields(
    dest_table: &str,
    configured: &[String],
    target_clustering: &[String],
) -> Result<Vec<String>> {
    if configured.is_empty() {
        return Ok(target_clustering.to_vec());
    }
    if target_clustering.is_empty() {
        return Err(Error::InvalidInput(format!(
            "BigQuery destination table '{dest_table}' is not clustered, but \
             bq_cluster_by was configured as {configured:?} — BigQuery rejects \
             appending from a clustered staging table into an unclustered destination \
             table. Remove bq_cluster_by for Append (or run mode='replace' to rebuild \
             '{dest_table}' with clustering)."
        )));
    }
    if !bq_cluster_lists_match(configured, target_clustering) {
        return Err(Error::InvalidInput(format!(
            "BigQuery destination table '{dest_table}' is clustered by \
             {target_clustering:?}, which does not match configured bq_cluster_by \
             {configured:?} — BigQuery requires Append staging tables to use the \
             exact same clustering columns in the same order. Update bq_cluster_by \
             to match {target_clustering:?} or leave bq_cluster_by unset so Append \
             adopts the destination table's clustering automatically."
        )));
    }
    Ok(target_clustering.to_vec())
}

fn is_bq_partition_filter_error(e: &Error) -> bool {
    let msg = e.to_string();
    msg.contains("partition elimination")
        || msg.contains("requirePartitionFilter")
        || msg.contains("require_partition_filter")
}

fn build_bq_tables_stats_sql(project: &str, dataset: &str, tables: &[String]) -> Option<String> {
    let mut quoted = Vec::with_capacity(tables.len());
    for t in tables {
        let bare = t.rsplit_once('.').map_or(t.as_str(), |(_, b)| b);
        if bare.is_empty() || bare.contains('\'') || bare.contains('`') || bare.contains('\\') {
            continue;
        }
        quoted.push(format!("'{bare}'"));
    }
    if quoted.is_empty() {
        return None;
    }
    Some(format!(
        "SELECT CAST(COUNTIF(row_count > 0) AS STRING), CAST(COALESCE(SUM(row_count), 0) AS STRING) \
         FROM `{project}.{dataset}.__TABLES__` WHERE table_id IN ({})",
        quoted.join(", ")
    ))
}

/// Zero-cost metadata probe (`__TABLES__`, 0 bytes billed) returning
/// `(non_empty_tables, total_rows)` for live progress telemetry during
/// multi-table BigQuery bootstraps and CDC drains.
pub async fn live_table_stats(dst_url: &str, tables: &[String]) -> Result<(u64, u64)> {
    let conn = BqConn::parse(dst_url).await?;
    let Some(sql) = build_bq_tables_stats_sql(&conn.project, &conn.dataset, tables) else {
        return Ok((0, 0));
    };
    let rows = conn.query(&sql).await?;
    let Some(first) = rows.first() else {
        return Ok((0, 0));
    };
    let non_empty = first
        .first()
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    let total_rows = first
        .get(1)
        .and_then(|v| v.as_deref())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);
    Ok((non_empty, total_rows))
}

#[cfg(test)]
mod location_tests {
    use super::{
        compute_source_rel_barrier_ts_us, is_status, lease_get, parse_bq_timestamp_us, query_body,
        resolve_source_rels_rows, resumable_begin_once, upload_whole, with_job_reference, BqConn,
        BqGuard, BqSink, ResolveSourceRels,
    };
    use crate::error::Error;
    use crate::naming::{BulkKind, RunId};
    use crate::pipeline::PipeShape;
    use crate::plan::{ColumnPlan, Delivered, Lane, LaneCol, TablePlan, WireFormat};
    use crate::sink::Sink;
    use crate::wire::bqparquet::RowGroup;
    use crate::Mode;
    use serde_json::{json, Value};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_http_request(sock: &mut tokio::net::TcpStream) -> Option<(String, String)> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
            let n = sock.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let headers = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let req_line = headers.lines().next()?.to_string();
        let content_len = headers
            .lines()
            .skip(1)
            .find_map(|line| {
                let (k, v) = line.split_once(':')?;
                k.trim()
                    .eq_ignore_ascii_case("content-length")
                    .then(|| v.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_len {
            let n = sock.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        let body_end = (header_end + content_len).min(buf.len());
        let body = String::from_utf8_lossy(&buf[header_end..body_end]).into_owned();
        Some((req_line, body))
    }

    async fn write_http_response(
        sock: &mut tokio::net::TcpStream,
        status: &str,
        extra_headers: &str,
        body: &str,
    ) {
        let resp = format!(
            "HTTP/1.1 {status}\r\n\
             Content-Type: application/json\r\n\
             Content-Length: {}\r\n\
             {extra_headers}\
             Connection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = sock.write_all(resp.as_bytes()).await;
        let _ = sock.shutdown().await;
    }

    async fn spawn_mock_bq(
        dataset_location: &'static str,
    ) -> (String, Arc<Mutex<Vec<(String, String)>>>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let log_srv = log.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body));
                    if req_line.starts_with("GET /projects/proj/datasets/ds ") {
                        let b = format!(r#"{{"location":"{dataset_location}"}}"#);
                        write_http_response(&mut sock, "200 OK", "", &b).await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        let b = format!(
                            r#"{{"jobComplete":true,"jobReference":{{"jobId":"j1","location":"{dataset_location}"}},"totalRows":"1","rows":[{{"f":[{{"v":"2026-12-29T00:00:00.123456Z"}}]}}]}}"#
                        );
                        write_http_response(&mut sock, "200 OK", "", &b).await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        let b = format!(
                            r#"{{"jobReference":{{"jobId":"j_load","location":"{dataset_location}"}}}}"#
                        );
                        write_http_response(&mut sock, "200 OK", "", &b).await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/j_load?location=") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#)
                            .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=resumable ") {
                        let hdr = format!("Location: http://127.0.0.1:{port}/upload-session-1\r\n");
                        write_http_response(&mut sock, "200 OK", &hdr, "").await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });
        (base, log, handle)
    }

    #[test]
    fn query_body_and_with_job_reference_preserve_fields() {
        let qb = query_body("SELECT 1", Some("asia-southeast2"));
        assert_eq!(qb["query"], "SELECT 1");
        assert_eq!(qb["useLegacySql"], false);
        assert_eq!(qb["timeoutMs"], 60_000);
        assert_eq!(qb["location"], "asia-southeast2");

        let qb_no_loc = query_body("SELECT 1", None);
        assert_eq!(qb_no_loc["query"], "SELECT 1");
        assert!(qb_no_loc.get("location").is_none());

        let plain = json!({"configuration": {"load": {"maxBadRecords": 0}}});
        let updated = with_job_reference(&plain, "proj", "job_1", "EU");
        assert_eq!(updated["jobReference"]["projectId"], "proj");
        assert_eq!(updated["jobReference"]["jobId"], "job_1");
        assert_eq!(updated["jobReference"]["location"], "EU");
        assert_eq!(updated["configuration"]["load"]["maxBadRecords"], 0);

        let with_id = json!({
            "jobReference": {"jobId": "old_id"},
            "configuration": {"load": {}}
        });
        let updated_id = with_job_reference(&with_id, "proj", "fresh_id", "asia-southeast2");
        assert_eq!(updated_id["jobReference"]["jobId"], "fresh_id");
        assert_eq!(updated_id["jobReference"]["projectId"], "proj");
        assert_eq!(updated_id["jobReference"]["location"], "asia-southeast2");
    }

    #[tokio::test]
    async fn server_now_sends_dataset_location_and_caches_it() {
        let (base, log, srv) = spawn_mock_bq("asia-southeast2").await;
        let conn = BqConn::mock_for_test(base, "proj", "ds", None);
        let sink = BqSink::bind(
            conn,
            "orders",
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib8,
                pipes: 2,
            },
            &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
        )
        .unwrap();

        let expect = chrono::DateTime::parse_from_rfc3339("2026-12-29T00:00:00.123456Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        let t1 = sink.server_now().await.unwrap();
        let t2 = sink.server_now().await.unwrap();
        assert_eq!(t1, expect);
        assert_eq!(t2, expect);

        srv.abort();
        let seen = log.lock().unwrap();
        let ds_gets = seen
            .iter()
            .filter(|(line, _)| line.starts_with("GET /projects/proj/datasets/ds "))
            .count();
        assert_eq!(ds_gets, 1, "dataset location must be fetched once and cached: {seen:?}");

        let queries: Vec<&String> = seen
            .iter()
            .filter(|(line, _)| line.starts_with("POST /projects/proj/queries "))
            .map(|(_, body)| body)
            .collect();
        assert_eq!(queries.len(), 2, "expected two query requests: {seen:?}");
        for body in queries {
            let v: Value = serde_json::from_str(body).unwrap();
            assert_eq!(v["location"], "asia-southeast2");
            assert!(
                v["query"].as_str().unwrap().contains("CURRENT_TIMESTAMP()"),
                "unexpected server_now SQL: {v}"
            );
        }
    }

    #[tokio::test]
    async fn query_uses_explicit_url_location_without_dataset_get() {
        let (base, log, srv) = spawn_mock_bq("EU").await;
        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("EU".to_string()));
        let rows = conn.query("SELECT 1").await.unwrap();
        assert_eq!(rows.len(), 1);

        srv.abort();
        let seen = log.lock().unwrap();
        assert!(
            !seen.iter().any(|(line, _)| line.contains("/datasets/")),
            "explicit URL location must avoid datasets.get: {seen:?}"
        );
        let (_, qbody) = seen
            .iter()
            .find(|(line, _)| line.starts_with("POST /projects/proj/queries "))
            .expect("query POST missing");
        let v: Value = serde_json::from_str(qbody).unwrap();
        assert_eq!(v["location"], "EU");
    }

    #[tokio::test]
    async fn load_rows_and_resumable_begin_send_dataset_location() {
        let (base, log, srv) = spawn_mock_bq("asia-southeast2").await;
        let conn = BqConn::mock_for_test(base.clone(), "proj", "ds", None);
        conn.load_rows_once("_apitap_state", b"{}\n").await.unwrap();
        let uri = resumable_begin_once(&conn, &json!({"configuration": {"load": {}}}))
            .await
            .unwrap();
        assert_eq!(uri, format!("{base}/upload-session-1"));

        srv.abort();
        let seen = log.lock().unwrap();
        let (_, mp_body) = seen
            .iter()
            .find(|(line, _)| line.starts_with("POST /projects/proj/jobs?uploadType=multipart "))
            .expect("multipart POST missing");
        let cfg_str = mp_body
            .split("Content-Type: application/json; charset=UTF-8\r\n\r\n")
            .nth(1)
            .and_then(|s| s.split("\r\n--apitap_state_boundary").next())
            .expect("multipart JSON config missing");
        let mp_cfg: Value = serde_json::from_str(cfg_str).unwrap();
        assert_eq!(mp_cfg["jobReference"]["projectId"], "proj");
        assert_eq!(mp_cfg["jobReference"]["location"], "asia-southeast2");
        assert!(
            seen.iter().any(|(line, _)| {
                line.starts_with("GET /projects/proj/jobs/j_load?location=asia-southeast2 ")
            }),
            "load_rows poll must include location: {seen:?}"
        );

        let (_, res_body) = seen
            .iter()
            .find(|(line, _)| line.starts_with("POST /projects/proj/jobs?uploadType=resumable "))
            .expect("resumable POST missing");
        let res_cfg: Value = serde_json::from_str(res_body).unwrap();
        assert_eq!(res_cfg["jobReference"]["projectId"], "proj");
        assert_eq!(res_cfg["jobReference"]["location"], "asia-southeast2");
        assert!(
            mp_cfg["jobReference"]["jobId"]
                .as_str()
                .is_some_and(|s| s.starts_with("apitap_cdc_")),
            "multipart load must mint a jobId: {mp_cfg}"
        );
        assert!(
            res_cfg["jobReference"]["jobId"]
                .as_str()
                .is_some_and(|s| s.starts_with("apitap_cdc_")),
            "resumable begin must mint a jobId: {res_cfg}"
        );
    }

    #[tokio::test]
    async fn first_run_nonexistent_dataset_creates_dataset_caches_location_and_succeeds() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let exists = Arc::new(AtomicBool::new(false));
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let exists_srv = exists.clone();
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let exists_srv = exists_srv.clone();
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body));
                    if req_line.starts_with("GET /projects/proj/datasets/ds ") {
                        if exists_srv.load(Ordering::SeqCst) {
                            write_http_response(&mut sock, "200 OK", "", r#"{"location":"asia-southeast2"}"#).await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", r#"{"error":{"message":"Not found: Dataset proj:ds"}}"#).await;
                        }
                    } else if req_line.starts_with("POST /projects/proj/datasets ") {
                        exists_srv.store(true, Ordering::SeqCst);
                        write_http_response(&mut sock, "200 OK", "", r#"{"location":"asia-southeast2"}"#).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/") {
                        write_http_response(&mut sock, "404 Not Found", "", r#"{"error":{"message":"Not found: Table"}}"#).await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobComplete":true,"jobReference":{"jobId":"j1","location":"asia-southeast2"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-29T00:00:00.123456Z"}]}]}"#,
                        )
                        .await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", None);
        let mut sink = BqSink::bind(
            conn.clone(),
            "orders",
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib8,
                pipes: 2,
            },
            &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
        )
        .unwrap();

        let err = sink.server_now().await.unwrap_err();
        match err {
            Error::Transfer(m) => assert!(is_status(&m, 404), "expected 404: {m}"),
            other => panic!("expected Transfer 404, got {other:?}"),
        }
        assert!(conn.job_loc.get().is_none(), "404 must not poison job_loc");

        let mut plan = TablePlan {
            engine: "postgres",
            cols: vec![ColumnPlan {
                name: "id".into(),
                nullable: false,
                int_pk: true,
                native_ddl: Some("bigint".into()),
                udt: "int8".into(),
                precision: None,
                scale: None,
                base: None,
            }],
            cursor: Some("id".into()),
            pk_cols: vec!["id".into()],
            cursor_col: None,
            pg_rel: None,
        };
        assert!(sink.probe_replace_barrier_time().await.unwrap().is_none());
        let ds = sink
            .dest_state(&mut plan, Mode::Append, "id", "src1")
            .await
            .unwrap();
        assert!(!ds.exists && ds.watermark.is_none());
        assert!(lease_get(&conn, "orders", "tok1").await.unwrap().is_none());
        assert!(conn.job_loc.get().is_none(), "404 reads must not poison job_loc");

        conn.ensure_dataset().await.unwrap();
        assert_eq!(conn.job_loc.get().map(String::as_str), Some("asia-southeast2"));
        let gets_before = log
            .lock()
            .unwrap()
            .iter()
            .filter(|(line, _)| line.starts_with("GET /projects/proj/datasets/ds "))
            .count();

        let _now = sink.server_now().await.unwrap();
        srv.abort();

        let seen = log.lock().unwrap();
        let gets_after = seen
            .iter()
            .filter(|(line, _)| line.starts_with("GET /projects/proj/datasets/ds "))
            .count();
        assert_eq!(gets_after, gets_before, "created dataset location must be cached: {seen:?}");
        assert!(seen.iter().any(|(line, _)| line.starts_with("POST /projects/proj/datasets ")));
        let (_, qbody) = seen
            .iter()
            .find(|(line, _)| line.starts_with("POST /projects/proj/queries "))
            .expect("query POST missing");
        let qv: Value = serde_json::from_str(qbody).unwrap();
        assert_eq!(qv["location"], "asia-southeast2");
    }

    #[tokio::test]
    async fn datasets_get_403_falls_back_without_location_and_does_not_cache() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body));
                    if req_line.starts_with("GET /projects/proj/datasets/ds ") {
                        write_http_response(
                            &mut sock,
                            "403 Forbidden",
                            "",
                            r#"{"error":{"message":"bigquery.datasets.get denied"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobComplete":true,"jobReference":{"jobId":"j_403"},"totalRows":"1","rows":[{"f":[{"v":"1"}]}]}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_403_mp"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/j_403_mp ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#)
                            .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=resumable ") {
                        let hdr = format!("Location: http://127.0.0.1:{port}/upload-403\r\n");
                        write_http_response(&mut sock, "200 OK", &hdr, "").await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base.clone(), "proj", "ds", None);
        assert_eq!(conn.query("SELECT 1").await.unwrap().len(), 1);
        assert_eq!(conn.query("SELECT 1").await.unwrap().len(), 1);
        conn.load_rows_once("_apitap_state", b"{}\n").await.unwrap();
        let uri = resumable_begin_once(&conn, &json!({"configuration": {"load": {}}}))
            .await
            .unwrap();
        assert_eq!(uri, format!("{base}/upload-403"));
        assert!(conn.job_loc.get().is_none(), "403 must never be cached in job_loc");
        srv.abort();

        let seen = log.lock().unwrap();
        let ds_gets = seen
            .iter()
            .filter(|(line, _)| line.starts_with("GET /projects/proj/datasets/ds "))
            .count();
        assert_eq!(ds_gets, 4, "403 must not be cached across calls: {seen:?}");
        for (_, qbody) in seen
            .iter()
            .filter(|(line, _)| line.starts_with("POST /projects/proj/queries "))
        {
            let v: Value = serde_json::from_str(qbody).unwrap();
            assert!(v.get("location").is_none(), "403 fallback must omit location: {v}");
        }
        let (_, mp_body) = seen
            .iter()
            .find(|(line, _)| line.starts_with("POST /projects/proj/jobs?uploadType=multipart "))
            .unwrap();
        let mp_cfg_str = mp_body
            .split("Content-Type: application/json; charset=UTF-8\r\n\r\n")
            .nth(1)
            .and_then(|s| s.split("\r\n--apitap_state_boundary").next())
            .unwrap();
        let mp_cfg: Value = serde_json::from_str(mp_cfg_str).unwrap();
        assert!(mp_cfg.get("jobReference").is_none(), "403 multipart must omit jobReference: {mp_cfg}");
        let (_, res_body) = seen
            .iter()
            .find(|(line, _)| line.starts_with("POST /projects/proj/jobs?uploadType=resumable "))
            .unwrap();
        let res_cfg: Value = serde_json::from_str(res_body).unwrap();
        assert!(res_cfg.get("jobReference").is_none(), "403 resumable must omit jobReference: {res_cfg}");
    }

    #[tokio::test]
    async fn load_rows_and_resumable_begin_mint_distinct_job_ids_across_retries() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let mp_tries = Arc::new(AtomicUsize::new(0));
        let res_tries = Arc::new(AtomicUsize::new(0));
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let mp_srv = mp_tries.clone();
        let res_srv = res_tries.clone();
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mp_srv = mp_srv.clone();
                let res_srv = res_srv.clone();
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body));
                    if req_line.starts_with("GET /projects/proj/datasets/ds ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"location":"asia-southeast2"}"#).await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        if mp_srv.fetch_add(1, Ordering::SeqCst) == 0 {
                            write_http_response(&mut sock, "503 Service Unavailable", "", "backendError").await;
                        } else {
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobReference":{"jobId":"j_mp_ok","location":"asia-southeast2"}}"#,
                            )
                            .await;
                        }
                    } else if req_line.starts_with("GET /projects/proj/jobs/j_mp_ok?location=asia-southeast2 ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=resumable ") {
                        if res_srv.fetch_add(1, Ordering::SeqCst) == 0 {
                            write_http_response(&mut sock, "503 Service Unavailable", "", "backendError").await;
                        } else {
                            let hdr = format!("Location: http://127.0.0.1:{port}/upload-retry\r\n");
                            write_http_response(&mut sock, "200 OK", &hdr, "").await;
                        }
                    } else if req_line.starts_with("PUT /upload-retry ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_res_ok","location":"asia-southeast2"}}"#,
                        )
                        .await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", None);
        conn.load_rows("_apitap_state", b"{}\n".to_vec()).await.unwrap();
        let _ = upload_whole(&conn, &json!({"configuration": {"load": {}}}), b"x")
            .await
            .unwrap();
        srv.abort();

        let seen = log.lock().unwrap();
        let mp_ids: Vec<String> = seen
            .iter()
            .filter(|(line, _)| line.starts_with("POST /projects/proj/jobs?uploadType=multipart "))
            .map(|(_, body)| {
                let cfg_str = body
                    .split("Content-Type: application/json; charset=UTF-8\r\n\r\n")
                    .nth(1)
                    .and_then(|s| s.split("\r\n--apitap_state_boundary").next())
                    .unwrap();
                let v: Value = serde_json::from_str(cfg_str).unwrap();
                assert_eq!(v["jobReference"]["location"], "asia-southeast2");
                v["jobReference"]["jobId"].as_str().unwrap().to_string()
            })
            .collect();
        assert_eq!(mp_ids.len(), 2, "expected 2 multipart attempts: {mp_ids:?}");
        assert!(!mp_ids[0].is_empty() && mp_ids[0] != mp_ids[1], "multipart jobId must change per attempt: {mp_ids:?}");

        let res_ids: Vec<String> = seen
            .iter()
            .filter(|(line, _)| line.starts_with("POST /projects/proj/jobs?uploadType=resumable "))
            .map(|(_, body)| {
                let v: Value = serde_json::from_str(body).unwrap();
                assert_eq!(v["jobReference"]["location"], "asia-southeast2");
                v["jobReference"]["jobId"].as_str().unwrap().to_string()
            })
            .collect();
        assert_eq!(res_ids.len(), 2, "expected 2 resumable attempts: {res_ids:?}");
        assert!(!res_ids[0].is_empty() && res_ids[0] != res_ids[1], "resumable jobId must change per attempt: {res_ids:?}");
    }

    #[tokio::test]
    async fn resumable_begin_error_names_dataset_and_location() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let srv = tokio::spawn(async move {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let _ = read_http_request(&mut sock).await;
            write_http_response(&mut sock, "400 Bad Request", "", "Error: 3848323").await;
        });

        let conn = BqConn::mock_for_test(base, "proj", "eu_ds", Some("US".to_string()));
        let err = resumable_begin_once(&conn, &json!({"configuration": {"load": {}}}))
            .await
            .unwrap_err()
            .to_string();
        srv.abort();
        assert!(err.contains("eu_ds"), "{err}");
        assert!(err.contains("US"), "{err}");
        assert!(err.contains("Error: 3848323"), "{err}");
    }

    #[test]
    fn cdc_bootstrap_bq_definite_4xx_clears_in_flight_and_drops_lock_and_stagings() {
        for status in ["403 Forbidden", "400 Bad Request", "404 Not Found"] {
            for exiting in [false, true] {
                let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async {
                    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let port = listener.local_addr().unwrap().port();
                    let base = format!("http://127.0.0.1:{port}");
                    let deletes = Arc::new(Mutex::new(Vec::<String>::new()));
                    let deletes_srv = deletes.clone();
                    let status_s = status.to_string();
                    let srv = tokio::spawn(async move {
                        loop {
                            let Ok((mut sock, _)) = listener.accept().await else {
                                break;
                            };
                            let deletes_srv = deletes_srv.clone();
                            let status_s = status_s.clone();
                            tokio::spawn(async move {
                                let Some((req_line, _body)) = read_http_request(&mut sock).await
                                else {
                                    return;
                                };
                                if req_line.starts_with("DELETE ") {
                                    deletes_srv.lock().unwrap().push(req_line);
                                    write_http_response(&mut sock, "204 No Content", "", "").await;
                                } else if req_line
                                    .starts_with("POST /projects/proj/datasets/ds/tables ")
                                {
                                    write_http_response(&mut sock, "200 OK", "", "{}").await;
                                } else if req_line.starts_with(
                                    "GET /projects/proj/datasets/ds/tables/_apitap_state ",
                                ) {
                                    write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                                } else if req_line.starts_with("POST /projects/proj/jobs ") {
                                    write_http_response(
                                        &mut sock,
                                        &status_s,
                                        "",
                                        r#"{"error":{"message":"rejected"}}"#,
                                    )
                                    .await;
                                } else {
                                    write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                                }
                            });
                        }
                    });

                    let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
                    let run = RunId::mint_bulk(BulkKind::Swap, "mysql://h/db::orders");
                    let mut sink = BqSink::bind(
                        conn,
                        "orders",
                        PipeShape {
                            chunk: 4 << 20,
                            row_group: RowGroup::Mib8,
                            pipes: 2,
                        },
                        &run,
                    )
                    .unwrap();
                    sink.is_cdc_bootstrap = true;
                    let a = crate::guard::announce(&sink.guard(), &sink.final_table, &sink.run)
                        .await
                        .unwrap();
                    *sink.announced.lock().unwrap() = Some(a);
                    sink.staging_registry
                        .lock()
                        .unwrap()
                        .push("orders_tok__apitap_staging_0".into());

                    if exiting {
                        crate::shutdown::request_process_exit();
                    }
                    let err = sink
                        .finalize(10, Mode::Replace)
                        .await
                        .expect_err("definite 4xx copy must return Err");
                    let err_str = err.to_string();
                    assert!(!err_str.is_empty());
                    assert!(
                        !err_str.contains("transfer: transfer:"),
                        "definite 4xx must not double-wrap transfer prefix: {err_str}"
                    );
                    assert!(
                        !sink.copy_in_flight.load(Ordering::Acquire),
                        "definite {status} (exiting={exiting}) must clear copy_in_flight"
                    );
                    assert!(
                        !sink.publish_uncertain.load(Ordering::Acquire),
                        "definite {status} (exiting={exiting}) must not set publish_uncertain"
                    );
                    sink.discard().await.unwrap();
                    srv.abort();

                    let dels = deletes.lock().unwrap().clone();
                    assert!(
                        dels.iter().any(|l| l.contains("__apitap_lock")),
                        "definite {status} (exiting={exiting}) must drop lock: {dels:?}"
                    );
                    assert!(
                        dels.iter()
                            .any(|l| l.contains("orders_tok__apitap_staging_0")),
                        "definite {status} (exiting={exiting}) must drop staging: {dels:?}"
                    );
                });
            }
        }
    }

    #[test]
    fn cdc_bootstrap_bq_live_uncertain_copy_behaves_like_07521_and_releases_lock_and_stagings() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let deletes = Arc::new(Mutex::new(Vec::<String>::new()));
            let saw_copy = Arc::new(AtomicBool::new(false));
            let deletes_srv = deletes.clone();
            let copy_srv = saw_copy.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let deletes_srv = deletes_srv.clone();
                    let copy_srv = copy_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, _body)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("DELETE ") {
                            deletes_srv.lock().unwrap().push(req_line);
                            write_http_response(&mut sock, "204 No Content", "", "").await;
                        } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                            write_http_response(&mut sock, "200 OK", "", "{}").await;
                        } else if req_line
                            .starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ")
                        {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        } else if req_line.starts_with("POST /projects/proj/jobs ") {
                            copy_srv.store(true, Ordering::SeqCst);
                            write_http_response(
                                &mut sock,
                                "501 Not Implemented",
                                "",
                                r#"{"error":{"message":"not implemented"}}"#,
                            )
                            .await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });

            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let run = RunId::mint_bulk(BulkKind::Swap, "mysql://h/db::orders");
            let mut sink = BqSink::bind(
                conn,
                "orders",
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 2,
                },
                &run,
            )
            .unwrap();
            sink.is_cdc_bootstrap = true;
            let a = crate::guard::announce(&sink.guard(), &sink.final_table, &sink.run)
                .await
                .unwrap();
            *sink.announced.lock().unwrap() = Some(a);
            sink.staging_registry
                .lock()
                .unwrap()
                .push("orders_tok__apitap_staging_0".into());

            let err = sink
                .finalize(10, Mode::Replace)
                .await
                .expect_err("501 copy failure must return Err");
            assert!(!err.to_string().is_empty());
            assert!(saw_copy.load(Ordering::SeqCst));
            assert!(!sink.publish_uncertain.load(Ordering::Acquire));
            sink.discard().await.unwrap();
            srv.abort();

            let dels = deletes.lock().unwrap().clone();
            assert!(dels.iter().any(|l| l.contains("__apitap_lock")), "{dels:?}");
            assert!(
                dels.iter()
                    .any(|l| l.contains("orders_tok__apitap_staging_0")),
                "{dels:?}"
            );
        });
    }

    #[test]
    fn cdc_bootstrap_bq_shutdown_with_inflight_copy_keeps_marker_and_stagings() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let deletes = Arc::new(Mutex::new(Vec::<String>::new()));
            let saw_copy = Arc::new(AtomicBool::new(false));
            let deletes_srv = deletes.clone();
            let copy_srv = saw_copy.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let deletes_srv = deletes_srv.clone();
                    let copy_srv = copy_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, _body)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("DELETE ") {
                            deletes_srv.lock().unwrap().push(req_line);
                            write_http_response(&mut sock, "204 No Content", "", "").await;
                        } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                            write_http_response(&mut sock, "200 OK", "", "{}").await;
                        } else if req_line
                            .starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ")
                        {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        } else if req_line.starts_with("POST /projects/proj/jobs ") {
                            copy_srv.store(true, Ordering::SeqCst);
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobReference":{"jobId":"j_copy"}}"#,
                            )
                            .await;
                        } else if req_line.starts_with("GET /projects/proj/jobs/") {
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"status":{"state":"RUNNING"}}"#,
                            )
                            .await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });

            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let run = RunId::mint_bulk(BulkKind::Swap, "mysql://h/db::orders");
            let mut sink = BqSink::bind(
                conn,
                "orders",
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 2,
                },
                &run,
            )
            .unwrap();
            sink.is_cdc_bootstrap = true;
            let a = crate::guard::announce(&sink.guard(), &sink.final_table, &sink.run)
                .await
                .unwrap();
            *sink.announced.lock().unwrap() = Some(a);
            sink.staging_registry
                .lock()
                .unwrap()
                .push("orders_tok__apitap_staging_0".into());

            crate::shutdown::request_process_exit();
            crate::shutdown::set_process_exit_at_for_test(
                std::time::Instant::now() - std::time::Duration::from_millis(7300),
            );
            let err = sink
                .finalize(10, Mode::Replace)
                .await
                .expect_err("shutdown grace expiry during running copy must return Err");
            assert_eq!(
                err.to_string(),
                format!("transfer: {}", crate::pipeline::BOOTSTRAP_EXIT_ERR)
            );
            assert!(saw_copy.load(Ordering::SeqCst));
            assert!(sink.publish_uncertain.load(Ordering::Acquire));
            sink.discard()
                .await
                .expect("uncertain shutdown discard must be a no-op");
            srv.abort();

            assert!(
                deletes.lock().unwrap().is_empty(),
                "shutdown with in-flight BigQuery copy must keep marker and stagings: {:?}",
                *deletes.lock().unwrap()
            );
        });
    }

    #[test]
    fn cdc_bootstrap_bq_shutdown_discard_drops_lock_and_stagings_concurrently() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let deletes = Arc::new(Mutex::new(Vec::<String>::new()));
            let deletes_srv = deletes.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let deletes_srv = deletes_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, _body)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("DELETE ") {
                            deletes_srv.lock().unwrap().push(req_line);
                            write_http_response(&mut sock, "204 No Content", "", "").await;
                        } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                            write_http_response(&mut sock, "200 OK", "", "{}").await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });

            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let run = RunId::mint_bulk(BulkKind::Swap, "mysql://h/db::orders");
            let mut sink = BqSink::bind(
                conn,
                "orders",
                PipeShape {
                    chunk: 4 << 20,
                    row_group: RowGroup::Mib8,
                    pipes: 2,
                },
                &run,
            )
            .unwrap();
            sink.is_cdc_bootstrap = true;
            let a = crate::guard::announce(&sink.guard(), &sink.final_table, &sink.run)
                .await
                .unwrap();
            *sink.announced.lock().unwrap() = Some(a);
            {
                let mut reg = sink.staging_registry.lock().unwrap();
                reg.push("orders_tok__apitap_staging_0".into());
                reg.push("orders_tok__apitap_staging_1".into());
            }

            crate::shutdown::request_process_exit();
            sink.discard().await.unwrap();
            srv.abort();

            let dels = deletes.lock().unwrap().clone();
            assert!(
                dels.iter().any(|l| l.contains("__apitap_lock")),
                "shutdown discard must drop lock marker: {dels:?}"
            );
            assert!(
                dels.iter()
                    .any(|l| l.contains("orders_tok__apitap_staging_0")),
                "shutdown discard must drop staging 0: {dels:?}"
            );
            assert!(
                dels.iter()
                    .any(|l| l.contains("orders_tok__apitap_staging_1")),
                "shutdown discard must drop staging 1: {dels:?}"
            );
        });
    }

    fn bq_ts_us(rfc3339: &str) -> i64 {
        parse_bq_timestamp_us(rfc3339).expect("valid rfc3339")
    }

    fn parse_multipart_ndjson(body: &str) -> Vec<Value> {
        let payload = body
            .split("Content-Type: application/octet-stream\r\n\r\n")
            .nth(1)
            .and_then(|s| s.split("\r\n--apitap_state_boundary").next())
            .expect("multipart octet-stream payload");
        payload
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str::<Value>(l).expect("ndjson row"))
            .collect()
    }

    fn rows_json_from_source_rel(entries: &[(String, String, Option<u32>, i64)]) -> Value {
        let rows: Vec<Value> = entries
            .iter()
            .map(|(dt, sid, relid, ts)| {
                let rel_v = match relid {
                    Some(o) => json!(o.to_string()),
                    None => Value::Null,
                };
                json!({
                    "f": [
                        {"v": dt},
                        {"v": sid},
                        {"v": rel_v},
                        {"v": ts.to_string()},
                    ]
                })
            })
            .collect();
        json!({ "rows": rows })
    }

    #[tokio::test]
    async fn dest_bq_source_rel_steady_state_issues_zero_billed_queries_and_zero_jobs() {
        let t1 = bq_ts_us("2026-12-29T01:00:00.000000Z");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body));
                    if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                        let b = rows_json_from_source_rel(&[
                            ("orders".into(), "src1".into(), Some(1001), t1),
                            ("users".into(), "src1".into(), Some(1002), t1),
                        ]);
                        write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"2"}"#).await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        let map = conn.read_source_rels().await.unwrap().unwrap();
        assert_eq!(map.get(&("orders".into(), "src1".into())), Some(&1001));
        assert_eq!(map.get(&("users".into(), "src1".into())), Some(&1002));
        srv.abort();

        let seen = log.lock().unwrap();
        assert_eq!(
            seen.iter().filter(|(l, _)| l.contains("/queries")).count(),
            0,
            "steady state must issue zero SQL queries: {seen:?}"
        );
        assert_eq!(
            seen.iter().filter(|(l, _)| l.contains("/jobs")).count(),
            0,
            "steady state must issue zero jobs: {seen:?}"
        );
        assert_eq!(
            seen.iter()
                .filter(|(l, _)| l.contains("/tables/_apitap_source_rel/data?"))
                .count(),
            1,
            "expected exactly 1 tabledata.list: {seen:?}"
        );
    }

    #[tokio::test]
    async fn dest_bq_source_rel_legacy_adopts_in_one_batch_and_does_not_rewrite_on_next_run() {
        let rows_store: Arc<Mutex<Vec<(String, String, Option<u32>, i64)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let table_exists = Arc::new(AtomicBool::new(false));
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let rows_srv = rows_store.clone();
        let exists_srv = table_exists.clone();
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let rows_srv = rows_srv.clone();
                let exists_srv = exists_srv.clone();
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body.clone()));
                    if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                        let b = rows_json_from_source_rel(&rows_srv.lock().unwrap());
                        write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        if exists_srv.load(Ordering::SeqCst) {
                            let n = rows_srv.lock().unwrap().len();
                            write_http_response(&mut sock, "200 OK", "", &format!(r#"{{"numRows":"{n}"}}"#)).await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                        exists_srv.store(true, Ordering::SeqCst);
                        write_http_response(&mut sock, "200 OK", "", "{}").await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobComplete":true,"jobReference":{"jobId":"j_ts","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-29T02:00:00.000000Z"}]}]}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        for row in parse_multipart_ndjson(&body) {
                            rows_srv.lock().unwrap().push((
                                row["dest_table"].as_str().unwrap().into(),
                                row["source_id"].as_str().unwrap().into(),
                                row["relid"].as_u64().map(|v| v as u32),
                                bq_ts_us(row["synced_at"].as_str().unwrap()),
                            ));
                        }
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_sr","location":"US"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/j_sr?location=US ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        // Run 1: table 404 -> create once + 1 server_now + 1 batched load job.
        assert!(conn.read_source_rels().await.unwrap().is_none());
        conn.ensure_source_rel_table().await.unwrap();
        conn.write_source_rels(
            &[
                ("ds.orders".into(), "src1".into(), Some(10)),
                ("users".into(), "src1".into(), Some(20)),
            ],
            false,
        )
        .await
        .unwrap();
        let jobs_after_r1 = log
            .lock()
            .unwrap()
            .iter()
            .filter(|(l, _)| l.starts_with("POST /projects/proj/jobs?uploadType=multipart "))
            .count();
        let ts_after_r1 = log
            .lock()
            .unwrap()
            .iter()
            .filter(|(l, _)| l.starts_with("POST /projects/proj/queries "))
            .count();
        assert_eq!(jobs_after_r1, 1);
        assert_eq!(ts_after_r1, 1);

        // Run 2: reads both normalized entries with 0 writes / 0 queries / 0 jobs.
        let r2 = conn.read_source_rels().await.unwrap().unwrap();
        assert_eq!(r2.get(&("orders".into(), "src1".into())), Some(&10));
        assert_eq!(r2.get(&("users".into(), "src1".into())), Some(&20));
        srv.abort();
        let seen = log.lock().unwrap();
        assert_eq!(
            seen.iter()
                .filter(|(l, _)| l.starts_with("POST /projects/proj/jobs?uploadType=multipart "))
                .count(),
            1
        );
        assert_eq!(
            seen.iter()
                .filter(|(l, _)| l.starts_with("POST /projects/proj/queries "))
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn dest_bq_source_rel_clock_skew_10m_behind_resync_adopt_then_recreate_refuses() {
        // Server barrier is 10 minutes ahead of a skewed agent clock (represented by
        // using a far-future BigQuery timestamp `2099-01-01T00:10:00Z` while agent's
        // wall clock is centuries behind — adoption MUST use server_now `T+1s`).
        let barrier_ts = bq_ts_us("2099-01-01T00:10:00.000000Z");
        let rows_store: Arc<Mutex<Vec<(String, String, Option<u32>, i64)>>> = Arc::new(Mutex::new(
            vec![("orders".into(), "*".into(), None, barrier_ts)],
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let rows_srv = rows_store.clone();
        let load_count = Arc::new(AtomicUsize::new(0));
        let load_srv = load_count.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let rows_srv = rows_srv.clone();
                let load_srv = load_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                        let b = rows_json_from_source_rel(&rows_srv.lock().unwrap());
                        write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        let n = rows_srv.lock().unwrap().len();
                        write_http_response(&mut sock, "200 OK", "", &format!(r#"{{"numRows":"{n}"}}"#)).await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobComplete":true,"jobReference":{"jobId":"j_clk","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2099-01-01T00:10:01.000000Z"}]}]}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        load_srv.fetch_add(1, Ordering::SeqCst);
                        for row in parse_multipart_ndjson(&body) {
                            rows_srv.lock().unwrap().push((
                                row["dest_table"].as_str().unwrap().into(),
                                row["source_id"].as_str().unwrap().into(),
                                row["relid"].as_u64().map(|v| v as u32),
                                bq_ts_us(row["synced_at"].as_str().unwrap()),
                            ));
                        }
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_ld","location":"US"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/j_ld?location=US ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        // Run 1: behind barrier -> None -> adopt oid 16384 using server_now (T + 1s).
        let m1 = conn.read_source_rels().await.unwrap().unwrap();
        assert_eq!(m1.get(&("orders".into(), "src1".into())), None);
        conn.write_source_rels(&[("orders".into(), "src1".into(), Some(16384))], false)
            .await
            .unwrap();
        assert_eq!(load_count.load(Ordering::SeqCst), 1);

        // Run 2: sees 16384 (strictly newer than barrier) -> 0 additional writes.
        let m2 = conn.read_source_rels().await.unwrap().unwrap();
        assert_eq!(m2.get(&("orders".into(), "src1".into())), Some(&16384));
        assert_eq!(load_count.load(Ordering::SeqCst), 1);

        srv.abort();
    }

    #[tokio::test]
    async fn dest_bq_full_load_non_cdc_table_writes_nothing_to_source_rel() {
        let t1 = bq_ts_us("2026-12-29T01:00:00.000000Z");
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body));
                    if req_line.starts_with("POST /projects/proj/jobs ") && !req_line.contains("uploadType=") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_copy","location":"US"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                        let b = rows_json_from_source_rel(&[("orders".into(), "src1".into(), Some(100), t1)]);
                        write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"1"}"#).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ") {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                        write_http_response(&mut sock, "200 OK", "", "{}").await;
                    } else if req_line.starts_with("DELETE /projects/proj/datasets/ds/tables/") {
                        write_http_response(&mut sock, "200 OK", "", "{}").await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        let mut sink = BqSink::bind(
            conn,
            "analytics_full",
            PipeShape { chunk: 4 << 20, row_group: RowGroup::Mib8, pipes: 1 },
            &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::analytics_full"),
        )
        .unwrap();
        sink.staging_registry.lock().unwrap().push("analytics_full_tok__apitap_staging_0".into());
        sink.finalize_inner(10, Mode::Replace).await.unwrap();

        // Also verify empty publish_empty Replace writes nothing to _apitap_source_rel.
        sink.staging_registry.lock().unwrap().clear();
        sink.publish_empty = true;
        sink.job_config = json!({"configuration": {"load": {"schema": {"fields": [{"name": "id", "type": "INT64"}]}}}});
        sink.finalize_inner(0, Mode::Replace).await.unwrap();

        srv.abort();
        let seen = log.lock().unwrap();
        assert!(
            !seen.iter().any(|(l, _)| l.starts_with("POST /projects/proj/queries ")),
            "non-CDC full load must not call server_now: {seen:?}"
        );
        assert!(
            !seen.iter().any(|(l, _)| l.contains("uploadType=multipart")),
            "non-CDC full load must not write _apitap_source_rel: {seen:?}"
        );
    }

    #[tokio::test]
    async fn dest_bq_replace_barrier_written_after_publish_and_error_propagates() {
        let t1 = bq_ts_us("2026-12-29T01:00:00.000000Z");
        // (a) `_apitap_source_rel` barrier write fails (403 & 503) ->
        // finalize_inner returns Err, AND target publish + `_apitap_state` `*`
        // barrier both completed strictly BEFORE `_apitap_source_rel` was attempted.
        for (status, needle) in [("403 Forbidden", "403"), ("503 Service Unavailable", "503")] {
            let events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let ev_srv = events.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let ev_srv = ev_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, body)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("POST /projects/proj/jobs ") && !req_line.contains("uploadType=") {
                            if body.contains("_apitap_state") {
                                assert!(
                                    body.contains("replace-barrier"),
                                    "state write must be a replace-barrier: {body}"
                                );
                                ev_srv.lock().unwrap().push("state_barrier".into());
                                write_http_response(&mut sock, "200 OK", "", r#"{"jobReference":{"jobId":"j_state","location":"US"}}"#).await;
                            } else {
                                ev_srv.lock().unwrap().push("copy".into());
                                write_http_response(&mut sock, "200 OK", "", r#"{"jobReference":{"jobId":"j_copy","location":"US"}}"#).await;
                            }
                        } else if req_line.starts_with("GET /projects/proj/jobs/") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                            let b = rows_json_from_source_rel(&[("orders".into(), "src1".into(), Some(100), t1)]);
                            write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"1"}"#).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"1"}"#).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/orders ") {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                            ev_srv.lock().unwrap().push("empty_create".into());
                            write_http_response(&mut sock, "200 OK", "", "{}").await;
                        } else if req_line.starts_with("POST /projects/proj/queries ") {
                            if body.contains("_apitap_state") {
                                write_http_response(
                                    &mut sock,
                                    "200 OK",
                                    "",
                                    r#"{"jobComplete":true,"jobReference":{"jobId":"j_probe","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"true"},{"v":"2026-12-29T02:00:00.000000Z"}]}]}"#,
                                )
                                .await;
                            } else {
                                ev_srv.lock().unwrap().push("server_now".into());
                                write_http_response(
                                    &mut sock,
                                    "200 OK",
                                    "",
                                    r#"{"jobComplete":true,"jobReference":{"jobId":"j_ts","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-29T02:00:00.000000Z"}]}]}"#,
                                )
                                .await;
                            }
                        } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                            ev_srv.lock().unwrap().push("source_rel_barrier".into());
                            write_http_response(&mut sock, status, "", r#"{"error":{"message":"backend failure"}}"#).await;
                        } else if req_line.starts_with("DELETE ") {
                            write_http_response(&mut sock, "200 OK", "", "{}").await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });
            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let mut sink = BqSink::bind(
                conn,
                "orders",
                PipeShape { chunk: 4 << 20, row_group: RowGroup::Mib8, pipes: 1 },
                &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
            )
            .unwrap();
            sink.staging_registry.lock().unwrap().push("orders_tok__apitap_staging_0".into());
            let err = sink.finalize_inner(5, Mode::Replace).await.expect_err("barrier write error must propagate");
            assert!(err.to_string().contains(needle), "expected {needle} in {err}");
            {
                let evs = events.lock().unwrap();
                let copy_i = evs.iter().position(|e| e == "copy").expect("copy ran");
                let state_i = evs.iter().position(|e| e == "state_barrier").expect("state barrier must have been written");
                let sr_i = evs.iter().position(|e| e == "source_rel_barrier").expect("source_rel barrier attempted");
                assert!(
                    copy_i < state_i && state_i < sr_i,
                    "rows > 0 ({status}): state_barrier must finish strictly before source_rel_barrier: {evs:?}"
                );
                assert!(
                    !evs[copy_i..].iter().any(|e| e == "server_now"),
                    "rows > 0 ({status}): no post-publish server_now query allowed: {evs:?}"
                );
            }

            // Empty publish_empty Replace must also commit `_apitap_state` barrier
            // strictly before attempting `_apitap_source_rel` barrier, with no
            // post-publish `server_now()` query after `state_barrier`.
            events.lock().unwrap().clear();
            sink.staging_registry.lock().unwrap().clear();
            sink.publish_empty = true;
            sink.job_config = json!({"configuration": {"load": {"schema": {"fields": [{"name": "id", "type": "INT64"}]}}}});
            let err_empty = sink.finalize_inner(0, Mode::Replace).await.expect_err("empty barrier write error must propagate");
            assert!(err_empty.to_string().contains(needle), "expected {needle} in {err_empty}");
            srv.abort();
            let evs = events.lock().unwrap();
            let create_i = evs.iter().position(|e| e == "empty_create").expect("empty target created");
            let state_i = evs.iter().position(|e| e == "state_barrier").expect("empty state barrier must have been written");
            let sr_i = evs.iter().position(|e| e == "source_rel_barrier").expect("empty source_rel barrier attempted");
            assert!(
                create_i < state_i && state_i < sr_i,
                "rows == 0 ({status}): state_barrier must finish strictly before source_rel_barrier: {evs:?}"
            );
            assert!(
                !evs[state_i..].iter().any(|e| e == "server_now"),
                "rows == 0 ({status}): no server_now query allowed after state_barrier: {evs:?}"
            );
        }

        // Tight `< 1 ms` clock guard: barrier timestamp stays strictly > max active oid
        // timestamp and strictly < server_now; normal case subtracts 1_000 us.
        let base_ts = bq_ts_us("2026-12-29T02:00:00.000000Z");
        let tight_now = chrono::DateTime::<chrono::Utc>::from_timestamp_micros(base_ts + 500).unwrap();
        let tight_barrier = compute_source_rel_barrier_ts_us(tight_now, base_ts);
        assert_eq!(tight_barrier, base_ts + 1);
        assert!(tight_barrier > base_ts && tight_barrier < base_ts + 500);
        let normal_now =
            chrono::DateTime::<chrono::Utc>::from_timestamp_micros(base_ts + 10_000).unwrap();
        assert_eq!(
            compute_source_rel_barrier_ts_us(normal_now, base_ts),
            base_ts + 9_000
        );

        // (b) Barrier succeeds for `orders` without clearing sibling `users`.
        {
            let rows_store: Arc<Mutex<Vec<(String, String, Option<u32>, i64)>>> = Arc::new(Mutex::new(vec![
                ("orders".into(), "src1".into(), Some(100), t1),
                ("users".into(), "src1".into(), Some(200), t1),
            ]));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let rows_srv = rows_store.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let rows_srv = rows_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, body)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("POST /projects/proj/jobs ") && !req_line.contains("uploadType=") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"jobReference":{"jobId":"j_copy","location":"US"}}"#).await;
                        } else if req_line.starts_with("GET /projects/proj/jobs/") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                            let b = rows_json_from_source_rel(&rows_srv.lock().unwrap());
                            write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                            let n = rows_srv.lock().unwrap().len();
                            write_http_response(&mut sock, "200 OK", "", &format!(r#"{{"numRows":"{n}"}}"#)).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ") {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        } else if req_line.starts_with("POST /projects/proj/queries ") {
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobComplete":true,"jobReference":{"jobId":"j_ts","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-29T02:00:00.000000Z"}]}]}"#,
                            )
                            .await;
                        } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                            for row in parse_multipart_ndjson(&body) {
                                rows_srv.lock().unwrap().push((
                                    row["dest_table"].as_str().unwrap().into(),
                                    row["source_id"].as_str().unwrap().into(),
                                    row["relid"].as_u64().map(|v| v as u32),
                                    bq_ts_us(row["synced_at"].as_str().unwrap()),
                                ));
                            }
                            write_http_response(&mut sock, "200 OK", "", r#"{"jobReference":{"jobId":"j_bw","location":"US"}}"#).await;
                        } else if req_line.starts_with("DELETE ") {
                            write_http_response(&mut sock, "200 OK", "", "{}").await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });
            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let sink = BqSink::bind(
                conn.clone(),
                "orders",
                PipeShape { chunk: 4 << 20, row_group: RowGroup::Mib8, pipes: 1 },
                &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
            )
            .unwrap();
            sink.staging_registry.lock().unwrap().push("orders_tok__apitap_staging_0".into());
            sink.finalize_inner(5, Mode::Replace).await.unwrap();
            let after = conn.read_source_rels().await.unwrap().unwrap();
            assert_eq!(after.get(&("orders".into(), "src1".into())), None);
            assert_eq!(after.get(&("users".into(), "src1".into())), Some(&200));
            // Next CDC run adopts the recreated table's new oid cleanly.
            conn.write_source_rels(&[("orders".into(), "src1".into(), Some(999))], false)
                .await
                .unwrap();
            let adopted = conn.read_source_rels().await.unwrap().unwrap();
            assert_eq!(adopted.get(&("orders".into(), "src1".into())), Some(&999));
            assert_eq!(adopted.get(&("users".into(), "src1".into())), Some(&200));
            srv.abort();
        }
    }

    #[tokio::test]
    async fn dest_bq_replace_source_rel_read_403_aborts_before_publish() {
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let seen_srv = seen.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let seen_srv = seen_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, _)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    seen_srv.lock().unwrap().push(req_line.clone());
                    if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        write_http_response(
                            &mut sock,
                            "403 Forbidden",
                            "",
                            r#"{"error":{"message":"permission denied"}}"#,
                        )
                        .await;
                    } else {
                        write_http_response(&mut sock, "500 Internal Server Error", "", "unexpected call")
                            .await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        let mut sink = BqSink::bind(
            conn,
            "orders",
            PipeShape { chunk: 4 << 20, row_group: RowGroup::Mib8, pipes: 1 },
            &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
        )
        .unwrap();

        // Case 1: rows > 0 -> 403 aborts before any copy job, query, or target delete.
        sink.staging_registry
            .lock()
            .unwrap()
            .push("orders_tok__apitap_staging_0".into());
        let err = sink
            .finalize_inner(5, Mode::Replace)
            .await
            .expect_err("403 reading _apitap_source_rel must abort before publish");
        assert!(err.to_string().contains("403"), "got {err}");
        {
            let log = seen.lock().unwrap();
            assert!(!log.iter().any(|l| l.starts_with("POST /projects/proj/jobs")), "must not submit jobs: {log:?}");
            assert!(!log.iter().any(|l| l.starts_with("POST /projects/proj/queries")), "must not run queries: {log:?}");
            assert!(!log.iter().any(|l| l.starts_with("DELETE /projects/proj/datasets/ds/tables/orders")), "must not delete orders: {log:?}");
        }

        // Case 2: rows == 0 && publish_empty -> 403 aborts before deleting/creating target table.
        seen.lock().unwrap().clear();
        sink.staging_registry.lock().unwrap().clear();
        sink.publish_empty = true;
        sink.job_config = json!({"configuration": {"load": {"schema": {"fields": [{"name": "id", "type": "INT64"}]}}}});
        let err_empty = sink
            .finalize_inner(0, Mode::Replace)
            .await
            .expect_err("403 reading _apitap_source_rel must abort before empty publish");
        assert!(err_empty.to_string().contains("403"), "got {err_empty}");
        srv.abort();
        let log = seen.lock().unwrap();
        assert!(!log.iter().any(|l| l.starts_with("DELETE /projects/proj/datasets/ds/tables/orders")), "must not delete orders: {log:?}");
        assert!(!log.iter().any(|l| l.starts_with("POST /projects/proj/datasets/ds/tables")), "must not create target table: {log:?}");
        assert!(!log.iter().any(|l| l.starts_with("POST /projects/proj/queries")), "must not run queries: {log:?}");
    }

    #[tokio::test]
    async fn dest_bq_source_rel_propagates_403_and_500_fail_closed() {
        for (status, needle) in [("403 Forbidden", "403"), ("500 Internal Server Error", "500")] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    tokio::spawn(async move {
                        let Some((_, _)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        write_http_response(&mut sock, status, "", r#"{"error":{"message":"denied"}}"#).await;
                    });
                }
            });
            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let err = conn.read_source_rels().await.expect_err("must fail closed");
            assert!(err.to_string().contains(needle), "expected {needle} in {err}");
            srv.abort();
        }
    }

    #[test]
    fn dest_bq_source_rel_normalizes_schema_qualified_and_bare_dest_table() {
        let rows = vec![
            ("ds.orders".into(), "src1".into(), Some(10), 100),
            ("orders".into(), "*".into(), None, 200),
            ("orders".into(), "src1".into(), Some(20), 300),
            ("other_ds.users".into(), "src1".into(), Some(30), 150),
        ];
        match resolve_source_rels_rows(&rows) {
            ResolveSourceRels::Resolved(m) => {
                assert_eq!(m.get(&("orders".into(), "src1".into())), Some(&20));
                assert_eq!(m.get(&("users".into(), "src1".into())), Some(&30));
            }
            ResolveSourceRels::Ambiguous => panic!("unexpected ambiguity"),
        }
    }

    #[tokio::test]
    async fn dest_bq_source_rel_falls_back_to_query_past_cap_and_handles_pagination() {
        // Case A: 2-page tabledata.list with zero SQL queries.
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let queries = Arc::new(AtomicUsize::new(0));
            let q_srv = queries.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let q_srv = q_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, _)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.contains("pageToken=p2") {
                            let b = rows_json_from_source_rel(&[("orders".into(), "src1".into(), Some(22), 200)]);
                            write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                            let mut b = rows_json_from_source_rel(&[("orders".into(), "src1".into(), Some(11), 100)]);
                            b["pageToken"] = json!("p2");
                            write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"2"}"#).await;
                        } else if req_line.starts_with("POST /projects/proj/queries ") {
                            q_srv.fetch_add(1, Ordering::SeqCst);
                            write_http_response(&mut sock, "500 Internal Server Error", "", "no sql expected").await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });
            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let m = conn.read_source_rels().await.unwrap().unwrap();
            assert_eq!(m.get(&("orders".into(), "src1".into())), Some(&22));
            assert_eq!(queries.load(Ordering::SeqCst), 0);
            srv.abort();
        }

        // Case B: numRows > 50_000 -> falls back to SQL QUALIFY ROW_NUMBER().
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let saw_qualify = Arc::new(AtomicBool::new(false));
            let sq_srv = saw_qualify.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let sq_srv = sq_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, body)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"50001"}"#).await;
                        } else if req_line.starts_with("POST /projects/proj/queries ") {
                            if body.contains("QUALIFY ROW_NUMBER()") {
                                sq_srv.store(true, Ordering::SeqCst);
                            }
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobComplete":true,"jobReference":{"jobId":"j_fb","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"orders"},{"v":"src1"},{"v":"777"}]}]}"#,
                            )
                            .await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });
            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let m = conn.read_source_rels().await.unwrap().unwrap();
            assert!(saw_qualify.load(Ordering::SeqCst));
            assert_eq!(m.get(&("orders".into(), "src1".into())), Some(&777));
            srv.abort();
        }

        // Case C: exact microsecond tie with different relids -> falls back to SQL.
        {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let queries = Arc::new(AtomicUsize::new(0));
            let q_srv = queries.clone();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let q_srv = q_srv.clone();
                    tokio::spawn(async move {
                        let Some((req_line, _)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel/data?") {
                            let b = rows_json_from_source_rel(&[
                                ("orders".into(), "src1".into(), Some(10), 500),
                                ("orders".into(), "src1".into(), Some(20), 500),
                            ]);
                            write_http_response(&mut sock, "200 OK", "", &b.to_string()).await;
                        } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                            write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"2"}"#).await;
                        } else if req_line.starts_with("POST /projects/proj/queries ") {
                            q_srv.fetch_add(1, Ordering::SeqCst);
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobComplete":true,"jobReference":{"jobId":"j_tie","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"orders"},{"v":"src1"},{"v":"20"}]}]}"#,
                            )
                            .await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });
            let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
            let m = conn.read_source_rels().await.unwrap().unwrap();
            assert_eq!(queries.load(Ordering::SeqCst), 1);
            assert_eq!(m.get(&("orders".into(), "src1".into())), Some(&20));
            srv.abort();
        }
    }

    #[tokio::test]
    async fn dest_bq_source_rel_tolerates_409_create_race_and_never_uses_insert_all() {
        let log: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let log_srv = log.clone();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let log_srv = log_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, _)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push(req_line.clone());
                    if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_source_rel ") {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                        write_http_response(
                            &mut sock,
                            "409 Conflict",
                            "",
                            r#"{"error":{"code":409,"message":"Already Exists"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobComplete":true,"jobReference":{"jobId":"j_ts","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-29T02:00:00.000000Z"}]}]}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_sr","location":"US"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/j_sr?location=US ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        conn.ensure_source_rel_table().await.unwrap();
        conn.write_source_rels(&[("orders".into(), "src1".into(), Some(100))], false)
            .await
            .unwrap();
        srv.abort();
        let seen = log.lock().unwrap();
        assert!(!seen.iter().any(|l| l.contains("insertAll")), "never use insertAll: {seen:?}");
    }

    #[tokio::test]
    async fn bigquery_locked_error_qualifies_tables_orders_staging_first_and_warns() {
        use crate::guard::{check_peers, Mine};
        use crate::naming::{artifact_ident_run, Artifact, ROOMY};

        let mine = RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders");
        let peer = RunId::mint_bulk(BulkKind::Swap, "postgres://other/db::orders");
        let lock = artifact_ident_run("orders", Artifact::Lock, ROOMY, &peer);
        let staging = artifact_ident_run("orders", Artifact::Staging, ROOMY, &peer);
        let staging_0 = format!("{staging}_0");
        let staging_1 = format!("{staging}_1");

        let spawn_tables = |ids: Vec<String>| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let base = format!("http://127.0.0.1:{port}");
            let body = json!({
                "tables": ids
                    .into_iter()
                    .map(|id| json!({ "tableReference": { "tableId": id } }))
                    .collect::<Vec<_>>()
            })
            .to_string();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let body = body.clone();
                    tokio::spawn(async move {
                        let Some((req_line, _)) = read_http_request(&mut sock).await else {
                            return;
                        };
                        if req_line.starts_with("GET /projects/my-proj/datasets/my_ds/tables?") {
                            write_http_response(&mut sock, "200 OK", "", &body).await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    });
                }
            });
            (base, srv)
        };

        // 1. Live peer bulk run: lock listed first in API response; staging tables must appear first.
        let (base, srv) = spawn_tables(vec![lock.clone(), staging_1.clone(), staging_0.clone()]).await;
        let conn = BqConn::mock_for_test(base, "my-proj", "my_ds", Some("US".into()));
        let err = check_peers(&BqGuard::new(conn), "orders", &mine, Mine::DeleteLeftovers)
            .await
            .expect_err("peer bulk artifacts must lock");
        srv.abort();
        assert!(matches!(err, Error::Locked(_)), "got {err:?}");
        let msg = err.to_string();
        let fq_s0 = format!("my-proj.my_ds.{staging_0}");
        let fq_s1 = format!("my-proj.my_ds.{staging_1}");
        let fq_lock = format!("my-proj.my_ds.{lock}");
        let p_s0 = msg.find(&fq_s0).expect("staging_0 qualified");
        let p_s1 = msg.find(&fq_s1).expect("staging_1 qualified");
        let p_lock = msg.find(&fq_lock).expect("lock qualified");
        assert!(p_s0 < p_lock && p_s1 < p_lock, "staging must precede lock: {msg}");
        assert!(
            msg.contains("verify that no old load or copy job for this table is still running in BigQuery"),
            "missing BigQuery active-job warning: {msg}"
        );

        // 2. Legacy pre-0.55.0 staging table: qualified name + BigQuery active-job warning.
        let (base2, srv2) = spawn_tables(vec!["orders__apitap_staging".into()]).await;
        let conn2 = BqConn::mock_for_test(base2, "my-proj", "my_ds", Some("US".into()));
        let err2 = check_peers(&BqGuard::new(conn2), "orders", &mine, Mine::DeleteLeftovers)
            .await
            .expect_err("legacy staging must lock");
        srv2.abort();
        assert!(matches!(err2, Error::Locked(_)), "got {err2:?}");
        let msg2 = err2.to_string();
        assert!(msg2.contains("my-proj.my_ds.orders__apitap_staging"), "{msg2}");
        assert!(
            msg2.contains("verify that no old load or copy job for this table is still running in BigQuery"),
            "{msg2}"
        );
    }

    async fn spawn_append_layout_mock_bq(
        table_meta: Value,
        max_query_400: Option<&'static str>,
    ) -> (String, Arc<Mutex<Vec<(String, String)>>>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let base = format!("http://127.0.0.1:{port}");
        let log: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let log_srv = log.clone();
        let meta_body = table_meta.to_string();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let log_srv = log_srv.clone();
                let meta_body = meta_body.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    log_srv.lock().unwrap().push((req_line.clone(), body.clone()));
                    if req_line.starts_with("GET /projects/proj/datasets/ds ") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"location":"US"}"#).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/orders ") {
                        write_http_response(&mut sock, "200 OK", "", &meta_body).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ") {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables?") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"tables":[]}"#).await;
                    } else if req_line.starts_with("POST /projects/proj/datasets/ds/tables ") {
                        write_http_response(&mut sock, "200 OK", "", "{}").await;
                    } else if req_line.starts_with("DELETE /projects/proj/datasets/ds/tables/") {
                        write_http_response(&mut sock, "200 OK", "", "{}").await;
                    } else if req_line.starts_with("POST /projects/proj/jobs?uploadType=multipart ") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_state","location":"US"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("POST /projects/proj/jobs ") && !req_line.contains("uploadType=") {
                        write_http_response(
                            &mut sock,
                            "200 OK",
                            "",
                            r#"{"jobReference":{"jobId":"j_copy","location":"US"}}"#,
                        )
                        .await;
                    } else if req_line.starts_with("GET /projects/proj/jobs/") {
                        write_http_response(&mut sock, "200 OK", "", r#"{"status":{"state":"DONE"}}"#).await;
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        if body.contains("CURRENT_TIMESTAMP") {
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobComplete":true,"jobReference":{"jobId":"j_now","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-30T00:00:00.000000Z"}]}]}"#,
                            )
                            .await;
                        } else if let Some(err_body) = max_query_400 {
                            write_http_response(&mut sock, "400 Bad Request", "", err_body).await;
                        } else {
                            write_http_response(
                                &mut sock,
                                "200 OK",
                                "",
                                r#"{"jobComplete":true,"jobReference":{"jobId":"j_max","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"1"},{"v":"100"}]}]}"#,
                            )
                            .await;
                        }
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });
        (base, log, handle)
    }

    fn append_test_plan_and_lane(format: WireFormat) -> (TablePlan, Lane) {
        let plan = TablePlan {
            engine: "postgres",
            cols: vec![
                ColumnPlan {
                    name: "tenant_id".into(),
                    nullable: false,
                    int_pk: false,
                    native_ddl: Some("bigint".into()),
                    udt: "int8".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
                ColumnPlan {
                    name: "id".into(),
                    nullable: false,
                    int_pk: true,
                    native_ddl: Some("bigint".into()),
                    udt: "int8".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
            ],
            cursor: Some("id".into()),
            pk_cols: vec!["id".into()],
            cursor_col: None,
            pg_rel: None,
        };
        let lane = Lane {
            format,
            cols: vec![
                LaneCol {
                    delivered: Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    select: "\"tenant_id\"".into(),
                },
                LaneCol {
                    delivered: Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    select: "\"id\"".into(),
                },
            ],
            raw_frames: false,
            push_where: None,
        };
        (plan, lane)
    }

    fn append_test_sink(base: String) -> BqSink {
        let conn = BqConn::mock_for_test(base, "proj", "ds", Some("US".into()));
        BqSink::bind(
            conn,
            "orders",
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib8,
                pipes: 2,
            },
            &RunId::mint_bulk(BulkKind::Swap, "postgres://h/db::orders"),
        )
        .unwrap()
    }

    fn append_test_schema() -> Value {
        json!({
            "fields": [
                {"name": "tenant_id", "type": "INT64"},
                {"name": "id", "type": "INT64"},
            ]
        })
    }

    #[test]
    fn append_to_clustered_table_adopts_clustering_fields_for_parquet_and_csv_and_copies() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let meta = json!({
                "schema": append_test_schema(),
                "clustering": {"fields": ["tenant_id", "id"]},
            });
            let (base, log, srv) = spawn_append_layout_mock_bq(meta, None).await;
            let (mut plan, pq_lane) = append_test_plan_and_lane(WireFormat::PgCopyBinary);
            let (_, csv_lane) = append_test_plan_and_lane(WireFormat::TabSeparated);

            let mut sink = append_test_sink(base.clone());
            let ds = sink
                .dest_state(&mut plan, Mode::Append, "id", "src1")
                .await
                .unwrap();
            assert!(ds.exists);
            assert_eq!(ds.watermark.as_deref(), Some("100"));

            sink.prepare(&plan, &pq_lane, false, Mode::Append)
                .await
                .unwrap();
            assert_eq!(
                sink.job_config["configuration"]["load"]["sourceFormat"],
                "PARQUET"
            );
            assert_eq!(
                sink.job_config["configuration"]["load"]["clustering"]["fields"],
                json!(["tenant_id", "id"])
            );
            let table_gets = log
                .lock()
                .unwrap()
                .iter()
                .filter(|(l, _)| l.starts_with("GET /projects/proj/datasets/ds/tables/orders "))
                .count();
            assert_eq!(table_gets, 1, "prepare must reuse table_get cached by dest_state");

            sink.staging_registry
                .lock()
                .unwrap()
                .push("orders_tok__apitap_staging_0".into());
            *sink.staged_wm.lock().unwrap() = Some("105".into());
            sink.finalize(5, Mode::Append).await.unwrap();
            let copy_body = log
                .lock()
                .unwrap()
                .iter()
                .find(|(l, _)| {
                    l.starts_with("POST /projects/proj/jobs ") && !l.contains("uploadType=")
                })
                .map(|(_, b)| b.clone())
                .expect("copy job POST missing");
            let copy_json: Value = serde_json::from_str(&copy_body).unwrap();
            assert_eq!(
                copy_json["configuration"]["copy"]["writeDisposition"],
                "WRITE_APPEND"
            );

            // Standalone prepare() fallback on CSV lane without prior dest_state.
            let mut csv_sink = append_test_sink(base.clone());
            csv_sink
                .prepare(&plan, &csv_lane, false, Mode::Append)
                .await
                .unwrap();
            assert_eq!(
                csv_sink.job_config["configuration"]["load"]["sourceFormat"],
                "CSV"
            );
            assert_eq!(
                csv_sink.job_config["configuration"]["load"]["clustering"]["fields"],
                json!(["tenant_id", "id"])
            );
            csv_sink.discard().await.unwrap();

            // Matching explicit bq_cluster_by (case-insensitive) adopts exact target casing.
            let mut explicit_sink = append_test_sink(base);
            explicit_sink.apply_cluster_by(Some("TENANT_ID, ID"));
            explicit_sink
                .dest_state(&mut plan, Mode::Append, "id", "src1")
                .await
                .unwrap();
            explicit_sink
                .prepare(&plan, &pq_lane, false, Mode::Append)
                .await
                .unwrap();
            assert_eq!(
                explicit_sink.job_config["configuration"]["load"]["clustering"]["fields"],
                json!(["tenant_id", "id"])
            );
            explicit_sink.discard().await.unwrap();

            srv.abort();
        });
    }

    #[tokio::test]
    async fn append_rejects_column_partitioned_table_before_max_cursor() {
        let meta = json!({
            "schema": append_test_schema(),
            "timePartitioning": {"type": "DAY", "field": "created_at"},
        });
        let (base, log, srv) = spawn_append_layout_mock_bq(meta, None).await;
        let (mut plan, _) = append_test_plan_and_lane(WireFormat::PgCopyBinary);
        let mut sink = append_test_sink(base);

        let err = sink
            .dest_state(&mut plan, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        srv.abort();
        assert!(matches!(err, Error::InvalidInput(_)), "got {err:?}");
        let msg = err.to_string();
        assert_eq!(
            msg,
            "invalid input: BigQuery destination table 'orders' uses column time partitioning on 'created_at'; Append copies from an unpartitioned staging table, which BigQuery rejects for column- or range-partitioned destination tables. Sync into a destination table without column or range partitioning."
        );
        assert!(!msg.to_ascii_lowercase().contains("cdc"), "{msg}");
        assert!(!msg.contains("log_based"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("recreate"), "{msg}");
        assert!(
            !log.lock()
                .unwrap()
                .iter()
                .any(|(l, _)| l.starts_with("POST /projects/proj/queries ")),
            "must reject before MAX(cursor) query"
        );
    }

    #[tokio::test]
    async fn append_rejects_range_partitioned_table_before_max_cursor() {
        let meta = json!({
            "schema": append_test_schema(),
            "rangePartitioning": {
                "field": "bucket",
                "range": {"start": "0", "end": "100", "interval": "10"},
            },
        });
        let (base, log, srv) = spawn_append_layout_mock_bq(meta, None).await;
        let (mut plan, _) = append_test_plan_and_lane(WireFormat::PgCopyBinary);
        let mut sink = append_test_sink(base);

        let err = sink
            .dest_state(&mut plan, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        srv.abort();
        assert!(matches!(err, Error::InvalidInput(_)), "got {err:?}");
        let msg = err.to_string();
        assert_eq!(
            msg,
            "invalid input: BigQuery destination table 'orders' uses integer range partitioning on 'bucket'; Append copies from an unpartitioned staging table, which BigQuery rejects for column- or range-partitioned destination tables. Sync into a destination table without column or range partitioning."
        );
        assert!(!msg.to_ascii_lowercase().contains("cdc"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("recreate"), "{msg}");
        assert!(
            !log.lock()
                .unwrap()
                .iter()
                .any(|(l, _)| l.starts_with("POST /projects/proj/queries ")),
            "must reject before MAX(cursor) query"
        );
    }

    #[test]
    fn append_allows_ingestion_time_partitioned_table_without_partition_filter() {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            for time_part in [
                json!({"type": "DAY"}),
                json!({"type": "DAY", "field": ""}),
            ] {
                let meta = json!({
                    "schema": append_test_schema(),
                    "timePartitioning": time_part,
                    "requirePartitionFilter": false,
                    "clustering": {"fields": ["tenant_id", "id"]},
                });
                let (base, _log, srv) = spawn_append_layout_mock_bq(meta, None).await;
                let (mut plan, pq_lane) = append_test_plan_and_lane(WireFormat::PgCopyBinary);
                let mut sink = append_test_sink(base);

                let ds = sink
                    .dest_state(&mut plan, Mode::Append, "id", "src1")
                    .await
                    .unwrap();
                assert!(ds.exists);
                assert_eq!(ds.watermark.as_deref(), Some("100"));

                sink.prepare(&plan, &pq_lane, false, Mode::Append)
                    .await
                    .unwrap();
                assert_eq!(
                    sink.job_config["configuration"]["load"]["clustering"]["fields"],
                    json!(["tenant_id", "id"])
                );
                sink.discard().await.unwrap();
                srv.abort();
            }
        });
    }

    #[tokio::test]
    async fn append_rejects_ingestion_time_partitioned_table_with_require_partition_filter() {
        let expected = "invalid input: BigQuery destination table 'proj.ds.orders' has requirePartitionFilter enabled, so Append cannot query MAX(id) without a partition filter. Disable require_partition_filter on `proj.ds.orders` (ALTER TABLE `proj.ds.orders` SET OPTIONS (require_partition_filter = false)) or sync into an unpartitioned destination table.";

        // (a) Proactive check from table_get requirePartitionFilter=true.
        let meta_a = json!({
            "schema": append_test_schema(),
            "timePartitioning": {"type": "DAY"},
            "requirePartitionFilter": true,
        });
        let (base_a, log_a, srv_a) = spawn_append_layout_mock_bq(meta_a, None).await;
        let (mut plan_a, _) = append_test_plan_and_lane(WireFormat::PgCopyBinary);
        let mut sink_a = append_test_sink(base_a);
        let err_a = sink_a
            .dest_state(&mut plan_a, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        srv_a.abort();
        assert!(matches!(err_a, Error::InvalidInput(_)), "got {err_a:?}");
        assert_eq!(err_a.to_string(), expected);
        assert!(
            !log_a
                .lock()
                .unwrap()
                .iter()
                .any(|(l, _)| l.starts_with("POST /projects/proj/queries ")),
            "must fail before querying MAX(id)"
        );

        // (b) Reactive fallback when table_get omits requirePartitionFilter and BigQuery rejects MAX(id).
        let meta_b = json!({
            "schema": append_test_schema(),
            "timePartitioning": {"type": "DAY"},
        });
        let (base_b, _log_b, srv_b) = spawn_append_layout_mock_bq(
            meta_b,
            Some(r#"{"error":{"message":"Cannot query over table 'proj.ds.orders' without a filter over column(s) '_PARTITIONTIME' that can be used for partition elimination"}}"#),
        )
        .await;
        let (mut plan_b, _) = append_test_plan_and_lane(WireFormat::PgCopyBinary);
        let mut sink_b = append_test_sink(base_b);
        let err_b = sink_b
            .dest_state(&mut plan_b, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        srv_b.abort();
        assert!(matches!(err_b, Error::InvalidInput(_)), "got {err_b:?}");
        assert_eq!(err_b.to_string(), expected);
    }

    #[tokio::test]
    async fn append_rejects_explicit_cluster_by_mismatch_before_loading() {
        let clustered = json!({
            "schema": append_test_schema(),
            "clustering": {"fields": ["tenant_id", "id"]},
        });
        let (base, log, srv) = spawn_append_layout_mock_bq(clustered, None).await;
        let (mut plan, pq_lane) = append_test_plan_and_lane(WireFormat::PgCopyBinary);

        // (a) Wrong order.
        let mut s_order = append_test_sink(base.clone());
        s_order.apply_cluster_by(Some("id, tenant_id"));
        let err_order = s_order
            .dest_state(&mut plan, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        assert!(matches!(err_order, Error::InvalidInput(_)));
        let om = err_order.to_string();
        assert!(om.contains("[\"tenant_id\", \"id\"]"), "{om}");
        assert!(om.contains("[\"id\", \"tenant_id\"]"), "{om}");

        // (b) Wrong column.
        let mut s_col = append_test_sink(base.clone());
        s_col.apply_cluster_by(Some("other_col"));
        let err_col = s_col
            .dest_state(&mut plan, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        assert!(matches!(err_col, Error::InvalidInput(_)));
        let cm = err_col.to_string();
        assert!(cm.contains("[\"tenant_id\", \"id\"]"), "{cm}");
        assert!(cm.contains("[\"other_col\"]"), "{cm}");

        // (d) Standalone prepare() without dest_state fails before creating any lock marker.
        let mut s_prep = append_test_sink(base);
        s_prep.apply_cluster_by(Some("id, tenant_id"));
        let err_prep = s_prep
            .prepare(&plan, &pq_lane, false, Mode::Append)
            .await
            .unwrap_err();
        assert!(matches!(err_prep, Error::InvalidInput(_)));
        assert!(
            !log.lock()
                .unwrap()
                .iter()
                .any(|(l, _)| l.starts_with("POST /projects/proj/queries ")),
            "mismatched clustering must reject before MAX(id)"
        );
        assert!(
            !log.lock()
                .unwrap()
                .iter()
                .any(|(l, _)| l.starts_with("POST /projects/proj/datasets/ds/tables ")),
            "standalone prepare() refusal must not create lock marker"
        );
        srv.abort();

        // (c) Unclustered target with explicit bq_cluster_by.
        let unclustered = json!({
            "schema": append_test_schema(),
        });
        let (base_u, log_u, srv_u) = spawn_append_layout_mock_bq(unclustered, None).await;
        let mut s_uncl = append_test_sink(base_u);
        s_uncl.apply_cluster_by(Some("id"));
        let err_uncl = s_uncl
            .dest_state(&mut plan, Mode::Append, "id", "src1")
            .await
            .unwrap_err();
        srv_u.abort();
        assert!(matches!(err_uncl, Error::InvalidInput(_)));
        let um = err_uncl.to_string();
        assert!(um.contains("not clustered"), "{um}");
        assert!(um.contains("[\"id\"]"), "{um}");
        assert!(
            !log_u
                .lock()
                .unwrap()
                .iter()
                .any(|(l, _)| l.starts_with("POST /projects/proj/queries ")),
            "unclustered mismatch must reject before MAX(id)"
        );
    }

    #[tokio::test]
    async fn b357_bigquery_dest_state_all_null_cursor_four_cases_and_cursor_change() {
        #[derive(Clone)]
        struct B357State {
            has_state_table: bool,
            own_state_wm: Option<String>,
            own_state_cursor: Option<String>,
            siblings: bool,
            row_count: u64,
            max_by_cursor: std::collections::HashMap<String, Option<String>>,
        }

        let st = Arc::new(Mutex::new(B357State {
            has_state_table: false,
            own_state_wm: None,
            own_state_cursor: None,
            siblings: false,
            row_count: 0,
            max_by_cursor: std::collections::HashMap::from([
                ("null_cur".into(), None),
                ("id".into(), Some("42".into())),
            ]),
        }));
        let query_count = Arc::new(AtomicUsize::new(0));
        let st_srv = st.clone();
        let qc_srv = query_count.clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let srv = tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let st_c = st_srv.clone();
                let qc_c = qc_srv.clone();
                tokio::spawn(async move {
                    let Some((req_line, body)) = read_http_request(&mut sock).await else {
                        return;
                    };
                    if req_line.starts_with("GET /projects/proj/datasets/ds/tables/orders ") {
                        let meta = json!({
                            "schema": {
                                "fields": [
                                    {"name": "id", "type": "INT64"},
                                    {"name": "null_cur", "type": "INT64"},
                                ]
                            }
                        });
                        write_http_response(&mut sock, "200 OK", "", &meta.to_string()).await;
                    } else if req_line.starts_with("GET /projects/proj/datasets/ds/tables/_apitap_state ") {
                        let has = st_c.lock().unwrap().has_state_table;
                        if has {
                            write_http_response(&mut sock, "200 OK", "", r#"{"numRows":"1"}"#).await;
                        } else {
                            write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                        }
                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                        qc_c.fetch_add(1, Ordering::SeqCst);
                        let qv: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                        let sql = qv["query"].as_str().unwrap_or("");
                        let snap = st_c.lock().unwrap().clone();
                        if sql.contains("_apitap_state") {
                            let present = if snap.own_state_wm.is_some() {
                                json!("true")
                            } else {
                                Value::Null
                            };
                            let wm = snap.own_state_wm.map(Value::String).unwrap_or(Value::Null);
                            let cur = snap.own_state_cursor.map(Value::String).unwrap_or(Value::Null);
                            let mode = if present == "true" { json!("append") } else { Value::Null };
                            let sib = json!(if snap.siblings { "true" } else { "false" });
                            let resp = json!({
                                "jobComplete": true,
                                "jobReference": {"jobId": "j_state", "location": "US"},
                                "totalRows": "1",
                                "rows": [{"f": [{"v": present}, {"v": wm}, {"v": cur}, {"v": mode}, {"v": sib}]}]
                            });
                            write_http_response(&mut sock, "200 OK", "", &resp.to_string()).await;
                        } else {
                            assert!(
                                sql.contains("COUNT(*)") && sql.contains("MAX("),
                                "must query COUNT(*) and MAX(cursor) in ONE query: {sql}"
                            );
                            let max_v = if sql.contains("`null_cur`") {
                                snap.max_by_cursor.get("null_cur").cloned().flatten()
                            } else {
                                snap.max_by_cursor.get("id").cloned().flatten()
                            };
                            let resp = json!({
                                "jobComplete": true,
                                "jobReference": {"jobId": "j_cm", "location": "US"},
                                "totalRows": "1",
                                "rows": [{"f": [
                                    {"v": snap.row_count.to_string()},
                                    {"v": max_v.map(Value::String).unwrap_or(Value::Null)},
                                ]}]
                            });
                            write_http_response(&mut sock, "200 OK", "", &resp.to_string()).await;
                        }
                    } else {
                        write_http_response(&mut sock, "404 Not Found", "", "{}").await;
                    }
                });
            }
        });

        let mk_plan = |cursor: &str| TablePlan {
            engine: "postgres",
            cols: vec![
                ColumnPlan {
                    name: "id".into(),
                    nullable: false,
                    int_pk: true,
                    native_ddl: Some("bigint".into()),
                    udt: "int8".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
                ColumnPlan {
                    name: "null_cur".into(),
                    nullable: true,
                    int_pk: false,
                    native_ddl: Some("bigint".into()),
                    udt: "int8".into(),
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

        // Case 1: Empty table (row_count == 0, MAX == NULL) -> full read (watermark = None).
        {
            let mut sink = append_test_sink(base.clone());
            let mut plan = mk_plan("null_cur");
            let ds = sink
                .dest_state(&mut plan, Mode::Append, "null_cur", "src1")
                .await
                .unwrap();
            assert!(ds.exists && ds.watermark.is_none());
            assert_eq!(query_count.load(Ordering::SeqCst), 1, "must use single COUNT(*)+MAX query");
        }

        // Case 2: Non-empty + own_state exists + MAX(cursor) == NULL -> MUST use own_state!
        {
            let mut g = st.lock().unwrap();
            g.has_state_table = true;
            g.own_state_wm = Some("77".into());
            g.own_state_cursor = Some("null_cur".into());
            g.siblings = false;
            g.row_count = 5;
            drop(g);
            let mut sink = append_test_sink(base.clone());
            let mut plan = mk_plan("null_cur");
            let ds = sink
                .dest_state(&mut plan, Mode::Append, "null_cur", "src1")
                .await
                .unwrap();
            assert!(ds.exists);
            assert_eq!(ds.watermark.as_deref(), Some("77"));
        }

        // Case 3: Non-empty + no own_state + sibling sources -> existing fan-in error!
        {
            let mut g = st.lock().unwrap();
            g.has_state_table = true;
            g.own_state_wm = None;
            g.own_state_cursor = None;
            g.siblings = true;
            g.row_count = 5;
            drop(g);
            let mut sink = append_test_sink(base.clone());
            let mut plan = mk_plan("null_cur");
            let err = sink
                .dest_state(&mut plan, Mode::Append, "null_cur", "src1")
                .await
                .unwrap_err();
            assert!(err.to_string().contains("fan-in"), "got: {err}");
        }

        // Case 4: Non-empty + neither own_state nor siblings + MAX == NULL + Append -> null_cursor_refusal!
        {
            let mut g = st.lock().unwrap();
            g.has_state_table = false;
            g.own_state_wm = None;
            g.siblings = false;
            g.row_count = 5;
            drop(g);
            let mut sink = append_test_sink(base.clone());
            let mut plan = mk_plan("null_cur");
            let err = sink
                .dest_state(&mut plan, Mode::Append, "null_cur", "src1")
                .await
                .unwrap_err();
            let expected = crate::sink::postgres::null_cursor_refusal("orders", "null_cur").to_string();
            assert_eq!(err.to_string(), expected);
        }

        // Case 5: Changing cursor column to non-NULL `id` after refusal succeeds cleanly.
        {
            let mut sink = append_test_sink(base);
            let mut plan = mk_plan("id");
            let ds = sink
                .dest_state(&mut plan, Mode::Append, "id", "src1")
                .await
                .unwrap();
            assert!(ds.exists);
            assert_eq!(ds.watermark.as_deref(), Some("42"));
        }

        srv.abort();
    }

}

#[cfg(test)]
mod col_rejection_tests {
    use super::*;
    use crate::naming::{BulkKind, RunId};
    use crate::pipeline::PipeShape;
    use crate::plan::{ColumnPlan, Delivered, Lane, LaneCol, TablePlan, WireFormat};
    use crate::sink::Sink;
    use crate::source::Source;
    use crate::wire::bqparquet::RowGroup;

    fn mk_col(
        name: &str,
        udt: &str,
        p: Option<i32>,
        s: Option<i32>,
        native: Option<&str>,
    ) -> ColumnPlan {
        ColumnPlan {
            name: name.into(),
            nullable: true,
            int_pk: false,
            native_ddl: native.map(str::to_string),
            udt: udt.into(),
            precision: p,
            scale: s,
            base: None,
        }
    }

    fn mk_sink() -> BqSink {
        let conn = BqConn::mock_for_test("http://127.0.0.1:0".into(), "proj", "ds", Some("US".into()));
        BqSink::bind(
            conn,
            "orders",
            PipeShape {
                chunk: 4 << 20,
                row_group: RowGroup::Mib8,
                pipes: 2,
            },
            &RunId::mint_bulk(BulkKind::Swap, "mysql://h/db::orders"),
        )
        .unwrap()
    }

    #[test]
    fn lane_rejected_cols_reports_single_and_multiple_and_keeps_accepted_mapping() {
        let mut sink = mk_sink();
        let accepted = TablePlan {
            engine: "mysql",
            cols: vec![
                mk_col("n38_9", "decimal", Some(38), Some(9), Some("decimal(38,9)")),
                mk_col("n38_10", "decimal", Some(38), Some(10), Some("decimal(38,10)")),
                mk_col("raw", "blob", None, None, Some("blob")),
            ],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        assert!(sink.lane_ok(&accepted, WireFormat::PgCopyBinary));
        assert!(sink.lane_rejected_cols(&accepted, WireFormat::PgCopyBinary).is_empty());
        assert_eq!(bq_type_of(&Delivered::Decimal { p: 38, s: 9 }), "NUMERIC");
        assert_eq!(bq_type_of(&Delivered::Decimal { p: 38, s: 10 }), "BIGNUMERIC");
        assert_eq!(bq_type_of(&Delivered::Int { bytes: 8, unsigned: true }), "NUMERIC");
        assert_eq!(bq_type_of(&Delivered::Bytes), "BYTES");

        let single = TablePlan {
            engine: "mysql",
            cols: vec![mk_col("amt", "decimal", Some(40), Some(2), Some("decimal(40,2)"))],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        assert!(!sink.lane_ok(&single, WireFormat::PgCopyBinary));
        let rej_one = sink.lane_rejected_cols(&single, WireFormat::PgCopyBinary);
        assert_eq!(rej_one.len(), 1);
        assert_eq!(rej_one[0].name, "amt");
        assert_eq!(rej_one[0].source_type, "decimal(40,2)");
        assert!(rej_one[0].limit.contains("38") && !rej_one[0].limit.contains("9 fractional"), "{rej_one:?}");

        sink.bytes_as_string.insert("legacy_bin".to_string());
        let multi = TablePlan {
            engine: "mysql",
            cols: vec![
                mk_col("id", "bigint", None, None, Some("bigint")),
                mk_col("amt", "decimal", Some(40), Some(2), Some("decimal(40,2)")),
                mk_col("rate", "decimal", Some(65), Some(30), Some("decimal(65,30)")),
                mk_col("shape", "geometry", None, None, Some("geometry")),
                mk_col("legacy_bin", "blob", None, None, Some("blob")),
            ],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        assert!(!sink.lane_ok(&multi, WireFormat::PgCopyBinary));
        let rej = sink.lane_rejected_cols(&multi, WireFormat::PgCopyBinary);
        let names: Vec<&str> = rej.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(names, vec!["amt", "rate", "shape", "legacy_bin"]);
        assert_eq!(rej[0].source_type, "decimal(40,2)");
        assert_eq!(rej[1].source_type, "decimal(65,30)");
        assert_eq!(rej[2].source_type, "geometry");
        assert_eq!(rej[3].remedy, crate::plan::ColRemedy::ResyncOrAlterDest);
        assert!(rej[3].limit.contains("STRING") && rej[3].limit.contains("BYTES"));

        let legacy_only = crate::plan::format_wire_rejection(&rej[3..], 10, "");
        assert!(legacy_only.contains("run Resync (mode='replace')"), "{legacy_only}");
        assert!(!legacy_only.contains("cast"), "{legacy_only}");
    }

    #[test]
    fn validate_prepare_cols_reports_all_failures_at_once_and_dedupes_double_reject() {
        let mut sink = mk_sink();
        sink.parquet_lane = true;
        sink.bool_as_int.insert("flag".to_string());
        let plan = TablePlan {
            engine: "mysql",
            cols: vec![
                mk_col("bad-name", "decimal", Some(40), Some(2), Some("decimal(40,2)")),
                mk_col("amt", "decimal", Some(40), Some(2), Some("decimal(40,2)")),
                mk_col("flag", "bool", None, None, Some("bool")),
            ],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let lane = Lane {
            format: WireFormat::PgCopyBinary,
            cols: vec![
                LaneCol { delivered: Delivered::Decimal { p: 40, s: 2 }, select: "a".into() },
                LaneCol { delivered: Delivered::Decimal { p: 40, s: 2 }, select: "b".into() },
                LaneCol { delivered: Delivered::Bool, select: "c".into() },
            ],
            raw_frames: false,
            push_where: None,
        };
        let err = sink.validate_prepare_cols(&plan, &lane).unwrap_err().to_string();
        assert!(err.contains("Columns its wire format can't carry: bad-name (decimal(40,2)), amt (decimal(40,2)), flag (bool) — cast or rename them"), "{err}");
        assert_eq!(err.matches("bad-name (decimal(40,2))").count(), 1, "{err}");
        assert!(!err.contains("9 fractional"), "{err}");
        assert!(err.contains("INT64"), "{err}");
        assert!(!err.contains("more limit"), "{err}");
        assert!(err.contains("run Resync (mode='replace')"), "{err}");
        assert!(160 + err.chars().count() <= 2000, "len={}: {err}", 160 + err.chars().count());

        let flag_only_plan = TablePlan {
            engine: "mysql",
            cols: vec![mk_col("flag", "bool", None, None, Some("bool"))],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let flag_only_lane = Lane {
            format: WireFormat::PgCopyBinary,
            cols: vec![LaneCol { delivered: Delivered::Bool, select: "c".into() }],
            raw_frames: false,
            push_where: None,
        };
        let flag_err = sink.validate_prepare_cols(&flag_only_plan, &flag_only_lane).unwrap_err().to_string();
        assert!(flag_err.contains("INT64"), "{flag_err}");
        assert!(flag_err.contains("run Resync (mode='replace')"), "{flag_err}");
        assert!(160 + flag_err.chars().count() <= 2000, "len={}: {flag_err}", 160 + flag_err.chars().count());
    }

    #[test]
    fn invalid_bq_column_name_suggests_rename_not_cast() {
        let sink = mk_sink();
        let single_plan = TablePlan {
            engine: "postgres",
            cols: vec![mk_col("order-id", "int8", None, None, Some("bigint"))],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let single_lane = Lane {
            format: WireFormat::TabSeparated,
            cols: vec![LaneCol {
                delivered: Delivered::Int {
                    bytes: 8,
                    unsigned: false,
                },
                select: "\"order-id\"".into(),
            }],
            raw_frames: false,
            push_where: None,
        };
        let err_one = sink.validate_prepare_cols(&single_plan, &single_lane).unwrap_err().to_string();
        assert!(err_one.contains("order-id (bigint)"), "{err_one}");
        assert!(err_one.contains("rename it at the source"), "{err_one}");
        assert!(err_one.contains("[A-Za-z_][A-Za-z0-9_]*"), "{err_one}");
        assert!(!err_one.contains("cast"), "{err_one}");

        let two_plan = TablePlan {
            engine: "postgres",
            cols: vec![
                mk_col("order-id", "int8", None, None, Some("bigint")),
                mk_col("1st_col", "text", None, None, Some("text")),
            ],
            cursor: None,
            pk_cols: Vec::new(),
            cursor_col: None,
            pg_rel: None,
        };
        let two_lane = Lane {
            format: WireFormat::TabSeparated,
            cols: vec![
                LaneCol {
                    delivered: Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    select: "\"order-id\"".into(),
                },
                LaneCol {
                    delivered: Delivered::Text,
                    select: "\"1st_col\"".into(),
                },
            ],
            raw_frames: false,
            push_where: None,
        };
        let err_two = sink.validate_prepare_cols(&two_plan, &two_lane).unwrap_err().to_string();
        assert!(err_two.contains("order-id (bigint)"), "{err_two}");
        assert!(err_two.contains("1st_col (text)"), "{err_two}");
        assert!(err_two.contains("rename them at the source"), "{err_two}");
        assert!(!err_two.contains("cast"), "{err_two}");
    }

    #[tokio::test]
    async fn postgres_unconstrained_and_wide_numeric_negotiate_via_csv_text_lane() {
        let src = crate::source::postgres::PgSource::mock_for_test();
        let cases = [
            (
                "combined",
                vec![
                    mk_col("id", "int8", None, None, Some("bigint")),
                    mk_col("uncon", "numeric", None, None, Some("numeric")),
                    mk_col("med", "numeric", Some(45), Some(10), Some("numeric(45,10)")),
                    mk_col("wide", "numeric", Some(60), Some(20), Some("numeric(60,20)")),
                ],
                vec!["INT64", "BIGNUMERIC", "BIGNUMERIC", "STRING"],
            ),
            (
                "unconstrained_only",
                vec![
                    mk_col("id", "int8", None, None, Some("bigint")),
                    mk_col("uncon", "numeric", None, None, Some("numeric")),
                ],
                vec!["INT64", "BIGNUMERIC"],
            ),
            (
                "wide_60_20_only",
                vec![
                    mk_col("id", "int8", None, None, Some("bigint")),
                    mk_col("wide", "numeric", Some(60), Some(20), Some("numeric(60,20)")),
                ],
                vec!["INT64", "STRING"],
            ),
        ];

        for (label, cols, expected_types) in cases {
            let mut sink = mk_sink();
            let plan = TablePlan {
                engine: "postgres",
                cols,
                cursor: None,
                pk_cols: Vec::new(),
                cursor_col: None,
                pg_rel: None,
            };
            assert!(!sink.lane_ok(&plan, WireFormat::PgCopyBinary), "{label}");
            assert!(sink.lane_ok(&plan, WireFormat::TabSeparated), "{label}");
            assert!(src.can_produce(&plan, WireFormat::TabSeparated), "{label}");

            let format = sink
                .accepts()
                .iter()
                .copied()
                .find(|f| sink.lane_ok(&plan, *f) && src.can_produce(&plan, *f));
            assert_eq!(format, Some(WireFormat::TabSeparated), "{label}");

            let lane = src.plan_lane(&plan, WireFormat::TabSeparated);
            sink.parquet_lane = lane.format == WireFormat::PgCopyBinary;
            assert!(!sink.parquet_lane, "{label}");
            assert_eq!(sink.validate_prepare_cols(&plan, &lane).unwrap(), expected_types, "{label}");
        }
    }

    #[test]
    fn bq_quiesce_incomplete_and_poll_failed_terminal_behavior() {
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            // Part A: quiesce_incomplete keeps __apitap_lock held even at t = 9s.
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let saw_delete = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let saw_del_srv = saw_delete.clone();
            let srv = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    let saw_del = saw_del_srv.clone();
                    tokio::spawn(async move {
                        use tokio::io::{AsyncReadExt, AsyncWriteExt};
                        let mut buf = [0u8; 4096];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        if req.starts_with("DELETE ") {
                            saw_del.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        if req.contains("j_slow") && req.starts_with("GET ") {
                            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                            return;
                        }
                        let body = if req.starts_with("POST ") {
                            "{}"
                        } else {
                            "{\"status\":{\"state\":\"DONE\",\"errorResult\":{\"message\":\"cancelled\"}}}"
                        };
                        let resp = format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            });
            let conn = BqConn::mock_for_test(format!("http://127.0.0.1:{port}"), "proj", "ds", Some("US".into()));
            let sink = BqSink::bind(conn.clone(), "orders", PipeShape { chunk: 4 << 20, row_group: RowGroup::Mib8, pipes: 1 }, &RunId::mint_bulk(BulkKind::Swap, "src1")).unwrap();
            *sink.announced.lock().unwrap() = Some(crate::guard::Announced::for_test(vec!["lock_tbl".into()]));
            sink.quiesce_incomplete.store(true, std::sync::atomic::Ordering::Release);
            crate::shutdown::request_process_exit();
            crate::shutdown::set_process_exit_at_for_test(
                std::time::Instant::now() - std::time::Duration::from_secs(9),
            );
            sink.release_lock().await;
            sink.discard().await.unwrap();
            assert!(!saw_delete.load(std::sync::atomic::Ordering::SeqCst), "quiesce_incomplete must keep lock held at t = 9s");

            // Part B: DONE+errorResult (ScriptErr::Failed) counts as terminal; hung job sets quiesce_incomplete.
            let flag_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut l_ok = BqLoader::open_csv(conn.clone(), &json!({"configuration":{"load":{"destinationTable":{}}}}), "stg".into(), Arc::new(std::sync::Mutex::new(Vec::new())), Arc::new(Vec::new()), false, None, Arc::new(std::sync::Mutex::new(None)), flag_ok.clone()).unwrap();
            l_ok.pending_jobs.push_back(PendingJob {
                job: Arc::new(std::sync::Mutex::new(("j_done_err".into(), None))),
                stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                handle: pipe::JoinOnce::new(tokio::spawn(async { Ok(0u64) })),
            });
            crate::shutdown::set_process_exit_at_for_test(std::time::Instant::now());
            l_ok.quiesce().await;
            assert!(!flag_ok.load(std::sync::atomic::Ordering::Acquire), "DONE+errorResult must be terminal");

            let flag_slow = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let mut l_slow = BqLoader::open_csv(conn, &json!({"configuration":{"load":{"destinationTable":{}}}}), "stg".into(), Arc::new(std::sync::Mutex::new(Vec::new())), Arc::new(Vec::new()), false, None, Arc::new(std::sync::Mutex::new(None)), flag_slow.clone()).unwrap();
            l_slow.pending_jobs.push_back(PendingJob {
                job: Arc::new(std::sync::Mutex::new(("j_slow".into(), None))),
                stop: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                handle: pipe::JoinOnce::new(tokio::spawn(async { Ok(0u64) })),
            });
            crate::shutdown::set_process_exit_at_for_test(std::time::Instant::now() - std::time::Duration::from_millis(6900));
            l_slow.quiesce().await;
            assert!(flag_slow.load(std::sync::atomic::Ordering::Acquire), "timed-out poll must set quiesce_incomplete");
            srv.abort();
        });
    }
}
