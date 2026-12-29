//! Google Cloud Storage destination:
//! `gcs://bucket[/prefix]?format=csv|parquet[&credentials=/path/key.json]`.
//!
//! A table lands as FILES: `format=csv` (default) writes ONE gzipped CSV object
//! (`<prefix><table>.csv.gz`, header row included) — workers stream their own
//! staging parts and finalize COMPOSES them server-side, so the final object
//! appears atomically or not at all. `format=parquet` writes a directory of
//! part files (`<prefix><table>/part-NNNNN.parquet`, ZSTD, one per worker) —
//! the columnar convention every reader expects; parts can't be concatenated,
//! so the directory swap is per-object (each rewrite is atomic, the set is
//! not — documented).
//!
//! Both lanes reuse proven machinery: the CSV bytes come from the same
//! TSV→CSV transcoder as the BigQuery load lane ([`crate::wire::csvout`]),
//! the Parquet bytes from the same encoder ([`crate::wire::bqparquet`]), and
//! auth is the shared service-account flow ([`crate::gcp`]) with the storage
//! read-write scope. Uploads stream through GCS resumable sessions in
//! 256 KiB-aligned chunks — file size never bounds memory.
//!
//! Incremental modes are refused (objects have no upsert) — `mode="replace"`.

use crate::error::{Error, Result};
use crate::plan::{Delivered, Lane, TablePlan, WireFormat};
use crate::wire::bqparquet::{ParquetEncoder, RowGroup, SEND_THRESHOLD};
use crate::wire::csvout::{csv_quote_into, tsv_to_csv};
use crate::Mode;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const SCOPE: &str = "https://www.googleapis.com/auth/devstorage.read_write";
const DEFAULT_BASE: &str = "https://storage.googleapis.com";
/// Resumable-chunk alignment GCS requires for every non-final chunk.
pub(crate) const UPLOAD_ALIGN: usize = 256 * 1024;
const _: () = assert!(SEND_THRESHOLD % UPLOAD_ALIGN == 0);
/// GCS compose caps at 32 source objects (header + ≤31 parts; pipe profiles
/// top out well under this).
const COMPOSE_MAX: usize = 32;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum GcsFormat {
    Csv,
    Parquet,
}

#[derive(Clone)]
enum GcsAuth {
    /// Auto-refreshing GCP OAuth2 provider (service-account JSON or Cloud Run /
    /// GCE Metadata Server ADC).
    Provider(crate::gcp::GcpAuth),
    /// Static or catalog-vended OAuth2 bearer token (`gcs.oauth2.token`).
    StaticToken(Arc<String>),
}

/// The once-per-destination resources: HTTP client + auth + layout.
#[derive(Clone)]
pub(crate) struct GcsConn {
    client: reqwest::Client,
    auth: GcsAuth,
    /// `https://storage.googleapis.com` in production; overridable for local mock tests.
    api_base: String,
    bucket: String,
    /// Normalized to end with '/' when non-empty.
    prefix: String,
    format: GcsFormat,
}

fn header_gcs_generation(r: &reqwest::Response) -> Option<String> {
    r.headers()
        .get("x-goog-generation")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn json_gcs_generation(body: &[u8]) -> Option<String> {
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    let g = v.get("generation")?;
    match g {
        serde_json::Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_string()),
        serde_json::Value::Number(n) => n.as_u64().map(|u| u.to_string()),
        _ => None,
    }
}

/// RFC 3986 percent-encode for one URL component ('/' included — object names
/// ride as a single path component in the JSON API).
fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Decode one percent-encoded path segment from the user's URL (Url::path()
/// returns it ENCODED; without this a prefix with a space double-encodes).
fn decode_component(s: &str) -> Result<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' {
            let hex = b
                .get(i + 1..i + 3)
                .and_then(|h| std::str::from_utf8(h).ok())
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| {
                    // The component is NOT echoed — same rule as the s3 and
                    // iceberg twins of this decoder, whose query values carry
                    // real secrets; a shared contract stays shared.
                    Error::InvalidInput(
                        "gcs url: invalid percent-escape in a url component — \
                         percent-encode it fully, e.g. quote(value, safe='')"
                            .into(),
                    )
                })?;
            out.push(hex);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|e| Error::InvalidInput(format!("gcs url path is not UTF-8: {e}")))
}

impl GcsConn {
    pub(crate) async fn parse(url: &str) -> Result<Self> {
        let u = reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("gcs url", url, e))?;
        let bucket = u
            .host_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidInput(
                    "gcs url needs a bucket: gcs://<bucket>[/prefix]?format=csv|parquet\
                     [&credentials=/path/key.json]"
                        .into(),
                )
            })?
            .to_string();
        let mut prefix = u
            .path()
            .trim_matches('/')
            .split('/')
            .map(decode_component)
            .collect::<Result<Vec<_>>>()?
            .join("/");
        if !prefix.is_empty() && !prefix.ends_with('/') {
            prefix.push('/');
        }
        let mut credentials_path = None;
        let mut format = GcsFormat::Csv;
        // Raw pairs, percent-decoded WITHOUT '+'-as-space (query_pairs is form
        // decoding — it would mangle a key path containing a literal '+').
        for pair in u.query().unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let (k, v) = (decode_component(k)?, decode_component(v)?);
            match k.as_str() {
                "credentials" => credentials_path = Some(v),
                "format" => {
                    format = match v.as_str() {
                        "csv" => GcsFormat::Csv,
                        "parquet" => GcsFormat::Parquet,
                        other => {
                            return Err(Error::InvalidInput(format!(
                                "gcs url: unknown format '{other}' (supported: csv, parquet)"
                            )))
                        }
                    }
                }
                other => {
                    return Err(Error::InvalidInput(format!(
                        "unknown gcs url parameter '{other}' (supported: format, credentials)"
                    )))
                }
            }
        }
        let client = crate::http::client();
        let auth = crate::gcp::GcpAuth::resolve(client.clone(), credentials_path, SCOPE, "gcs")
            .await?;
        Ok(Self {
            client,
            auth: GcsAuth::Provider(auth),
            api_base: DEFAULT_BASE.to_string(),
            bucket,
            prefix,
            format,
        })
    }

    /// Construct a GCS client backed by a static or catalog-vended OAuth2 bearer
    /// token (used by the Iceberg BigLake `gs://` destination).
    pub(crate) fn from_static_token(
        client: reqwest::Client,
        bucket: String,
        token: String,
        endpoint: Option<String>,
    ) -> Self {
        let api_base = endpoint
            .map(|e| e.trim_end_matches('/').to_string())
            .filter(|e| !e.is_empty())
            .unwrap_or_else(|| DEFAULT_BASE.to_string());
        Self {
            client,
            auth: GcsAuth::StaticToken(Arc::new(token)),
            api_base,
            bucket,
            prefix: String::new(),
            format: GcsFormat::Parquet,
        }
    }

    /// Construct a GCS client sharing an auto-refreshing GCP OAuth2 provider
    /// (service-account JSON or Cloud Run / GCE Metadata Server ADC, used by
    /// the Iceberg BigLake `gs://` destination when the catalog does not vend
    /// a separate `gcs.oauth2.token`).
    pub(crate) fn from_gcp_auth(
        client: reqwest::Client,
        bucket: String,
        auth: crate::gcp::GcpAuth,
        endpoint: Option<String>,
    ) -> Self {
        let api_base = endpoint
            .map(|e| e.trim_end_matches('/').to_string())
            .filter(|e| !e.is_empty())
            .unwrap_or_else(|| DEFAULT_BASE.to_string());
        Self {
            client,
            auth: GcsAuth::Provider(auth),
            api_base,
            bucket,
            prefix: String::new(),
            format: GcsFormat::Parquet,
        }
    }

    fn api_url(&self) -> String {
        format!("{}/storage/v1", self.api_base)
    }

    fn upload_url(&self) -> String {
        format!("{}/upload/storage/v1", self.api_base)
    }

    /// The current bearer token, auto-refreshed ahead of expiry.
    async fn bearer(&self) -> Result<String> {
        match &self.auth {
            GcsAuth::StaticToken(tok) => Ok(tok.as_ref().clone()),
            GcsAuth::Provider(auth) => auth.bearer().await,
        }
    }

    /// Send with up to STORE_ATTEMPTS: transport errors, 5xx, 408 and 429
    /// retry with growing backoff
    /// (every call here is idempotent — range re-PUTs included, per the
    /// resumable protocol). 4xx and success return immediately.
    async fn send_retry(
        &self,
        build: impl Fn() -> reqwest::RequestBuilder,
        what: &str,
    ) -> Result<reqwest::Response> {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match build().send().await {
                Ok(resp)
                    if crate::http::store_retryable(resp.status())
                        && resp.status() != reqwest::StatusCode::NOT_IMPLEMENTED
                        && attempt < crate::http::STORE_ATTEMPTS =>
                {
                    let wait = crate::http::store_backoff(
                        attempt,
                        resp.headers().get(reqwest::header::RETRY_AFTER),
                    );
                    tokio::time::sleep(wait).await;
                }
                Ok(resp) => return Ok(resp),
                Err(_) if attempt < crate::http::STORE_ATTEMPTS => {
                    tokio::time::sleep(crate::http::store_backoff(attempt, None)).await;
                }
                // http::why leaves the URL out: a resumable session URI
                // authorises its upload (P2).
                Err(e) => {
                    return Err(Error::Transfer(format!(
                        "gcs {what}: {}",
                        crate::http::why(e)
                    )))
                }
            }
        }
    }

    async fn check(resp: reqwest::Response, what: &str) -> Result<reqwest::Response> {
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(Error::Transfer(format!(
                "gcs {what} ({status}): {}",
                body.chars().take(400).collect::<String>().trim()
            )));
        }
        Ok(resp)
    }

    pub(crate) async fn simple_upload(&self, object: &str, bytes: Vec<u8>) -> Result<()> {
        let url = format!(
            "{}/b/{}/o?uploadType=media&name={}",
            self.upload_url(),
            self.bucket,
            enc(object)
        );
        let tok = self.bearer().await?;
        let body = bytes::Bytes::from(bytes);
        let resp = self
            .send_retry(
                || {
                    self.client
                        .post(&url)
                        .bearer_auth(&tok)
                        .header("content-type", "application/octet-stream")
                        .header("content-length", body.len().to_string())
                        .body(body.clone())
                },
                "upload",
            )
            .await?;
        Self::check(resp, "upload").await.map(|_| ())
    }

    /// Media upload returning the GCS object generation when present (from the
    /// `x-goog-generation` header or JSON metadata body).
    pub(crate) async fn simple_upload_etag(
        &self,
        object: &str,
        bytes: Vec<u8>,
    ) -> Result<Option<String>> {
        let url = format!(
            "{}/b/{}/o?uploadType=media&name={}",
            self.upload_url(),
            self.bucket,
            enc(object)
        );
        let tok = self.bearer().await?;
        let body = bytes::Bytes::from(bytes);
        let resp = self
            .send_retry(
                || {
                    self.client
                        .post(&url)
                        .bearer_auth(&tok)
                        .header("content-type", "application/octet-stream")
                        .header("content-length", body.len().to_string())
                        .body(body.clone())
                },
                "upload",
            )
            .await?;
        let resp = Self::check(resp, "upload").await?;
        let hdr_gen = header_gcs_generation(&resp);
        let resp_body = resp.bytes().await.unwrap_or_default();
        Ok(hdr_gen.or_else(|| json_gcs_generation(&resp_body)))
    }

    /// Conditional media upload guarded by `ifGenerationMatch=<if_gen>`.
    pub(crate) async fn simple_upload_if_generation_match(
        &self,
        object: &str,
        bytes: Vec<u8>,
        if_gen: &str,
    ) -> Result<crate::ice_marker::ConditionalPut> {
        let url = format!(
            "{}/b/{}/o?uploadType=media&name={}&ifGenerationMatch={}",
            self.upload_url(),
            self.bucket,
            enc(object),
            enc(if_gen)
        );
        let tok = self.bearer().await?;
        let body = bytes::Bytes::from(bytes);
        let resp = self
            .send_retry(
                || {
                    self.client
                        .post(&url)
                        .bearer_auth(&tok)
                        .header("content-type", "application/octet-stream")
                        .header("content-length", body.len().to_string())
                        .body(body.clone())
                },
                "upload if-generation-match",
            )
            .await?;
        let status = resp.status();
        if status.is_success() {
            let hdr_gen = header_gcs_generation(&resp);
            let resp_body = resp.bytes().await.unwrap_or_default();
            return Ok(crate::ice_marker::ConditionalPut::Written {
                etag: hdr_gen.or_else(|| json_gcs_generation(&resp_body)),
            });
        }
        if matches!(
            status,
            reqwest::StatusCode::PRECONDITION_FAILED
                | reqwest::StatusCode::CONFLICT
                | reqwest::StatusCode::NOT_FOUND
        ) {
            return Ok(crate::ice_marker::ConditionalPut::PreconditionFailed);
        }
        if status == reqwest::StatusCode::NOT_IMPLEMENTED {
            return Ok(crate::ice_marker::ConditionalPut::Unsupported);
        }
        let text = resp.text().await.unwrap_or_default();
        Err(Error::Transfer(format!(
            "gcs upload if-generation-match ({status}): {}",
            text.chars().take(400).collect::<String>().trim()
        )))
    }

    /// Whole-object GET returning `Ok(None)` on 404, else `(bytes, generation)`.
    pub(crate) async fn get_object_with_generation(
        &self,
        object: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let url = format!(
            "{}/b/{}/o/{}?alt=media",
            self.api_url(),
            self.bucket,
            enc(object)
        );
        let tok = self.bearer().await?;
        let resp = self
            .send_retry(|| self.client.get(&url).bearer_auth(&tok), "get")
            .await?;
        let status = resp.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let resp = Self::check(resp, "get").await?;
        let hdr_gen = header_gcs_generation(&resp);
        let bytes = resp
            .bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| Error::Transfer(format!("gcs get {object}: {}", crate::http::why(e))))?;
        Ok(Some((bytes, hdr_gen)))
    }

    pub(crate) async fn simple_upload_recycle(
        &self,
        object: &str,
        bytes: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let url = format!(
            "{}/b/{}/o?uploadType=media&name={}",
            self.upload_url(),
            self.bucket,
            enc(object)
        );
        let tok = self.bearer().await?;
        let body = bytes::Bytes::from(bytes);
        let resp = self
            .send_retry(
                || {
                    self.client
                        .post(&url)
                        .bearer_auth(&tok)
                        .header("content-type", "application/octet-stream")
                        .header("content-length", body.len().to_string())
                        .body(body.clone())
                },
                "upload",
            )
            .await?;
        Self::check(resp, "upload").await?;
        Ok(crate::sink::s3::try_recycle_bytes_vec(body))
    }

    pub(crate) async fn get_object(&self, object: &str) -> Result<Vec<u8>> {
        let url = format!(
            "{}/b/{}/o/{}?alt=media",
            self.api_url(),
            self.bucket,
            enc(object)
        );
        let tok = self.bearer().await?;
        let resp = self
            .send_retry(|| self.client.get(&url).bearer_auth(&tok), "get")
            .await?;
        let resp = Self::check(resp, "get").await?;
        resp.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| Error::Transfer(format!("gcs get {object}: {}", crate::http::why(e))))
    }

    pub(crate) async fn get_range(&self, object: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        Ok(self.get_range_bytes(object, start, len).await?.to_vec())
    }

    pub(crate) async fn get_range_bytes(
        &self,
        object: &str,
        start: u64,
        len: u64,
    ) -> Result<bytes::Bytes> {
        let url = format!(
            "{}/b/{}/o/{}?alt=media",
            self.api_url(),
            self.bucket,
            enc(object)
        );
        let range = format!("bytes={start}-{}", start + len - 1);
        let tok = self.bearer().await?;
        let resp = self
            .send_retry(
                || {
                    self.client
                        .get(&url)
                        .bearer_auth(&tok)
                        .header("range", range.clone())
                },
                "range get",
            )
            .await?;
        let resp = Self::check(resp, "range get").await?;
        resp.bytes()
            .await
            .map_err(|e| Error::Transfer(format!("gcs range get {object}: {}", crate::http::why(e))))
    }

    pub(crate) async fn begin_resumable(&self, object: &str) -> Result<String> {
        let url = format!(
            "{}/b/{}/o?uploadType=resumable&name={}",
            self.upload_url(),
            self.bucket,
            enc(object)
        );
        let tok = self.bearer().await?;
        let resp = self
            .send_retry(
                || {
                    self.client
                        .post(&url)
                        .bearer_auth(&tok)
                        .header("content-length", "0")
                },
                "resumable begin",
            )
            .await?;
        let resp = Self::check(resp, "resumable begin").await?;
        resp.headers()
            .get("location")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .ok_or_else(|| Error::Transfer("gcs resumable begin: no session Location".into()))
    }

    /// One resumable PUT. Non-final chunks must be 256 KiB-aligned; `total`
    /// marks the final chunk. 308 = accepted-incomplete, 2xx = object done.
    pub(crate) async fn put_chunk(
        &self,
        session: &str,
        start: u64,
        bytes: Vec<u8>,
        total: Option<u64>,
        crc32c: Option<&str>,
    ) -> Result<()> {
        let end = start + bytes.len() as u64;
        let range = match (bytes.is_empty(), total) {
            (true, Some(t)) => format!("bytes */{t}"),
            (false, Some(t)) => format!("bytes {start}-{}/{t}", end - 1),
            (false, None) => format!("bytes {start}-{}/*", end - 1),
            (true, None) => return Ok(()),
        };
        let resp = self
            .send_retry(
                || {
                    let r = self
                        .client
                        .put(session)
                        .header("content-range", range.clone())
                        .header("content-length", bytes.len().to_string());
                    let r = match crc32c {
                        Some(c) => r.header("x-goog-hash", format!("crc32c={c}")),
                        None => r,
                    };
                    r.body(bytes.clone())
                },
                "chunk upload",
            )
            .await?;
        let status = resp.status();
        // The status CONTRACT, not just "no error": a non-final chunk must get
        // 308 with the full range confirmed (GCS may accept FEWER bytes and
        // still answer 308); the FINAL chunk must get 2xx — a final 308 means
        // the object was never finalized, and treating it as success silently
        // drops this worker's whole part from the composed result.
        match (status.as_u16(), total) {
            (308, None) => {
                let confirmed = resp
                    .headers()
                    .get("range")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|r| r.rsplit('-').next())
                    .and_then(|n| n.parse::<u64>().ok());
                if confirmed == Some(end - 1) {
                    Ok(())
                } else {
                    Err(Error::Transfer(format!(
                        "gcs chunk upload: 308 confirmed bytes up to {confirmed:?}, \
                         expected {} — resumable session out of sync",
                        end - 1
                    )))
                }
            }
            (_, Some(_)) if status.is_success() => Ok(()),
            _ => {
                let body = resp.text().await.unwrap_or_default();
                Err(Error::Transfer(format!(
                    "gcs chunk upload ({status}, final={}): {}",
                    total.is_some(),
                    body.chars().take(400).collect::<String>().trim()
                )))
            }
        }
    }

    /// Cancel a resumable session so GCS discards the partial object.
    pub(crate) async fn cancel(&self, session: &str) {
        let _ = self.client.delete(session).send().await;
    }

    pub(crate) async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut url = format!(
                "{}/b/{}/o?prefix={}&fields=items(name),nextPageToken",
                self.api_url(),
                self.bucket,
                enc(prefix)
            );
            if let Some(t) = &token {
                url.push_str(&format!("&pageToken={}", enc(t)));
            }
            let tok = self.bearer().await?;
            let resp = self
                .send_retry(|| self.client.get(&url).bearer_auth(&tok), "list")
                .await?;
            let v: serde_json::Value = Self::check(resp, "list")
                .await?
                .json()
                .await
                .map_err(|e| Error::Transfer(format!("gcs list response: {e}")))?;
            for item in v["items"].as_array().unwrap_or(&Vec::new()) {
                if let Some(n) = item["name"].as_str() {
                    out.push(n.to_string());
                }
            }
            match v["nextPageToken"].as_str() {
                Some(t) => token = Some(t.to_string()),
                None => return Ok(out),
            }
        }
    }

    pub(crate) async fn delete(&self, object: &str) -> Result<()> {
        let url = format!("{}/b/{}/o/{}", self.api_url(), self.bucket, enc(object));
        let tok = self.bearer().await?;
        let resp = self
            .send_retry(|| self.client.delete(&url).bearer_auth(&tok), "delete")
            .await?;
        // 404 tolerated: sweeps race their own prior runs.
        if resp.status().is_success() || resp.status().as_u16() == 404 {
            return Ok(());
        }
        Self::check(resp, "delete").await.map(|_| ())
    }

    /// Server-side concatenation — the final CSV object appears in ONE
    /// metadata operation (atomic visibility), no bytes re-uploaded.
    async fn compose(&self, sources: &[String], dest: &str) -> Result<()> {
        if sources.len() > COMPOSE_MAX {
            return Err(Error::Transfer(format!(
                "gcs compose: {} parts exceeds the {COMPOSE_MAX}-object limit — \
                 lower parallel",
                sources.len()
            )));
        }
        let url = format!(
            "{}/b/{}/o/{}/compose",
            self.api_url(),
            self.bucket,
            enc(dest)
        );
        let body = serde_json::json!({
            "sourceObjects": sources.iter().map(|s| serde_json::json!({"name": s})).collect::<Vec<_>>(),
            "destination": {"contentType": "application/gzip"},
        });
        let tok = self.bearer().await?;
        let resp = self
            .send_retry(
                || self.client.post(&url).bearer_auth(&tok).json(&body),
                "compose",
            )
            .await?;
        Self::check(resp, "compose").await.map(|_| ())
    }

    /// Server-side copy (rewrite loop — handles the token protocol for any size).
    async fn rewrite(&self, src: &str, dst: &str) -> Result<()> {
        let mut token: Option<String> = None;
        loop {
            let mut url = format!(
                "{}/b/{}/o/{}/rewriteTo/b/{}/o/{}",
                self.api_url(),
                self.bucket,
                enc(src),
                self.bucket,
                enc(dst)
            );
            if let Some(t) = &token {
                url.push_str(&format!("?rewriteToken={}", enc(t)));
            }
            let tok = self.bearer().await?;
            let resp = self
                .send_retry(
                    || {
                        self.client
                            .post(&url)
                            .bearer_auth(&tok)
                            .header("content-length", "0")
                    },
                    "rewrite",
                )
                .await?;
            let v: serde_json::Value = Self::check(resp, "rewrite")
                .await?
                .json()
                .await
                .map_err(|e| Error::Transfer(format!("gcs rewrite response: {e}")))?;
            if v["done"].as_bool() == Some(true) {
                return Ok(());
            }
            token = v["rewriteToken"].as_str().map(str::to_string);
            if token.is_none() {
                return Err(Error::Transfer(
                    "gcs rewrite: not done and no rewriteToken".into(),
                ));
            }
        }
    }
}

pub(crate) struct GcsSink {
    conn: GcsConn,
    /// The table's file name (schema qualifiers dropped by dispatch).
    bare: String,
    /// The staging prefix shared by every run of this table — where a peer
    /// scan looks. Nothing is ever written directly here any more.
    staging_root: String,
    /// THIS run's staging directory: `staging_root` + the run token + `/`.
    /// Every part this run writes, lists, composes and deletes is under it.
    staging: String,
    /// This run's identity — the segment name above, and what the peer scan
    /// compares a live peer's segment against.
    run: crate::naming::RunId,
    names: Arc<Vec<String>>,
    delivered: Arc<Vec<Delivered>>,
    /// The planner's rung for this run's parquet row groups (CSV ignores it).
    row_group: RowGroup,
    next_part: Arc<AtomicU64>,
    /// This run's announcement, held for the whole run: a run's segment comes
    /// into existence only with its first part, so a lock dropped early would
    /// leave the run invisible to a peer's scan until the first bytes land.
    announced: std::sync::Mutex<Option<crate::guard::Announced>>,
}

/// The guard's view of a GCS destination: one staging root, spelled. The key
/// layout is S3's (`crate::sink::s3::segment_listed`), and so is the absence of
/// a lease store: a dead run's lock here says "nothing collects it".
pub(crate) struct GcsGuard {
    conn: GcsConn,
    root: String,
}

impl GcsGuard {
    pub(crate) fn new(conn: GcsConn, root: String) -> Self {
        GcsGuard { conn, root }
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for GcsGuard {
    fn limit(&self) -> usize {
        crate::naming::ROOMY
    }

    fn dest_label(&self, bare: &str) -> String {
        format!("gcs://{}/{}{bare}", self.conn.bucket, self.conn.prefix)
    }

    async fn list(
        &self,
        bare: &str,
        _kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        let keys = self.conn.list(&self.root).await?;
        let url = format!("gcs://{}/{}", self.conn.bucket, self.root);
        Ok(crate::sink::s3::segment_listed(
            &self.root,
            bare,
            &keys,
            &format!(
                "the objects under gcs://{}/{}",
                self.conn.bucket, self.conn.prefix
            ),
            &|seg| format!("the objects under {url}{seg}/"),
        ))
    }

    /// Zero bytes: the key is the whole message.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        let key = crate::sink::s3::lock_key_of(&self.root, raw)
            .ok_or_else(|| Error::Transfer(format!("gcs: {raw} is not a lock name")))?;
        self.conn.simple_upload(&key, Vec::new()).await
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        match crate::sink::s3::lock_key_of(&self.root, raw) {
            Some(key) => self.conn.delete(&key).await,
            None if raw.starts_with(&self.root) => self.conn.delete(raw).await,
            None => Err(Error::Transfer(format!("gcs: cannot drop {raw}"))),
        }
    }

    async fn lease_get(&self, _key: &str, _token: &str) -> Result<Option<crate::lease::Lease>> {
        Ok(None)
    }

    async fn lease_claim(&self, _key: &str, _token: &str) -> Result<crate::guard::Claim> {
        Ok(crate::guard::Claim::Absent)
    }

    async fn lease_close(&self, _proof: crate::guard::Released) {}
}

impl GcsSink {
    pub(crate) fn bind(
        conn: GcsConn,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        // The CSV lane composes header + one part per pipe; GCS compose caps at
        // 32 sources. Refuse BEFORE uploading anything, not after.
        if conn.format == GcsFormat::Csv && shape.pipes + 1 > COMPOSE_MAX {
            return Err(Error::InvalidInput(format!(
                "format=csv supports at most {} pipes (GCS composes header + one \
                 part per pipe, 32-object limit) — lower parallel or use \
                 format=parquet",
                COMPOSE_MAX - 1
            )));
        }
        let bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t);
        // Every run of a table used to stage into ONE directory, and prepare
        // began by emptying it: run A uploaded its parts, run B's prepare
        // deleted them, and A's finalize then composed whatever was left over
        // the destination while reporting A's row count. The token makes each
        // run's parts its own, so a compose can only ever see what this run
        // wrote.
        //
        // Placement differs from the SQL sinks on purpose: there the token
        // lives INSIDE the table identifier, because a table has no path to
        // hang it on. Here it is a path SEGMENT under the same staging prefix
        // deployments already have — the prefix stays exactly what it was, and
        // liveness is still read from the token, the same rule as everywhere.
        let (head, suffix) = crate::naming::artifact_match(
            bare,
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
        );
        let staging_root = format!("{}{head}{suffix}/", conn.prefix);
        let staging = format!("{staging_root}{}/", run.token());
        Ok(Self {
            conn,
            bare: bare.to_string(),
            staging_root,
            staging,
            run: run.clone(),
            names: Arc::new(Vec::new()),
            delivered: Arc::new(Vec::new()),
            row_group: shape.row_group,
            next_part: Arc::new(AtomicU64::new(0)),
            announced: std::sync::Mutex::new(None),
        })
    }

    /// This destination as the guard sees it: the table's staging root.
    fn guard(&self) -> GcsGuard {
        GcsGuard::new(self.conn.clone(), self.staging_root.clone())
    }

    /// Take the announcement back, if this run still holds one. Best-effort by
    /// contract: a failure to delete the lock must not fail a finished run.
    async fn release(&self) {
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if let Err(a) = crate::guard::release(&self.guard(), a).await {
                a.abandon();
            }
        }
    }

    fn ext(&self) -> &'static str {
        match self.conn.format {
            GcsFormat::Csv => "csv.gz",
            GcsFormat::Parquet => "parquet",
        }
    }
}

impl crate::sink::Sink for GcsSink {
    type Loader = GcsLoader;

    fn accepts(&self) -> &[WireFormat] {
        match self.conn.format {
            // The format is the USER'S explicit choice — exactly one lane each,
            // no silent fallback to a different file format.
            GcsFormat::Csv => &[WireFormat::TabSeparated],
            GcsFormat::Parquet => &[WireFormat::PgCopyBinary],
        }
    }

    /// The worst of its two formats: the CSV lane holds ≤ SEND_THRESHOLD of
    /// gzip plus chunk-scale `csv`, which the parquet price covers.
    fn pipe_residency(_mode: Mode) -> crate::sink::PipeResidency {
        crate::wire::bqparquet::parquet_residency(false)
    }

    async fn prepare(
        &mut self,
        plan: &TablePlan,
        lane: &Lane,
        _durable: bool,
        _mode: Mode,
    ) -> Result<()> {
        // A single-column table's NULL row would be a BLANK CSV line — which
        // every standard reader silently drops. No honest spelling exists
        // (quoted "" means empty string), so refuse instead of losing rows.
        if self.conn.format == GcsFormat::Csv && plan.cols.len() == 1 && plan.cols[0].nullable {
            return Err(Error::InvalidInput(format!(
                "single nullable column '{}' can't round-trip through CSV (a NULL \
                 row is a blank line, dropped by CSV readers) — use format=parquet, \
                 or a NOT NULL source column",
                plan.cols[0].name
            )));
        }
        if self.conn.format == GcsFormat::Parquet {
            crate::wire::bqparquet::validate_parquet_cols("GCS", plan, " or use format=csv")?;
        }
        let mut delivered = Vec::with_capacity(plan.cols.len());
        let mut names = Vec::with_capacity(plan.cols.len());
        for (c, lc) in plan.cols.iter().zip(lane.cols.iter()) {
            names.push(c.name.clone());
            delivered.push(lc.delivered.clone());
        }
        self.names = Arc::new(names);
        self.delivered = Arc::new(delivered);
        // Reap crashed runs' parts, refuse a live peer — and then write only
        // under THIS run's segment, which no other run can name. There is
        // nothing to delete first: a colliding key would mean a colliding
        // token, which is loud rather than destructive.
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
            crate::guard::Mine::Keep,
        )
        .await?;
        if self.conn.format == GcsFormat::Csv {
            // The header is its own tiny gzip member, named to sort BEFORE the
            // part files so finalize's sorted compose puts it first —
            // concatenated gzip members are one valid gzip stream.
            let mut line = Vec::new();
            for (i, c) in plan.cols.iter().enumerate() {
                if i > 0 {
                    line.push(b',');
                }
                csv_quote_into(c.name.as_bytes(), &mut line);
            }
            line.push(b'\n');
            let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            let bytes = gz
                .write_all(&line)
                .and_then(|_| gz.finish())
                .map_err(|e| Error::Transfer(format!("gcs header gzip: {e}")))?;
            self.conn
                .simple_upload(&format!("{}00-header.csv.gz", self.staging), bytes)
                .await?;
        }
        Ok(())
    }

    async fn loader(&self) -> Result<GcsLoader> {
        let n = self.next_part.fetch_add(1, Ordering::Relaxed);
        let object = format!("{}part-{n:05}.{}", self.staging, self.ext());
        let session = self.conn.begin_resumable(&object).await?;
        let pq = match self.conn.format {
            GcsFormat::Parquet => Some(ParquetEncoder::new(
                self.names.as_ref().clone(),
                self.delivered.as_ref().clone(),
                None,
                self.row_group,
            )?),
            GcsFormat::Csv => None,
        };
        Ok(GcsLoader {
            conn: self.conn.clone(),
            session,
            delivered: self.delivered.clone(),
            pq,
            gz: match self.conn.format {
                GcsFormat::Csv => Some(flate2::write::GzEncoder::new(
                    Vec::new(),
                    flate2::Compression::fast(),
                )),
                GcsFormat::Parquet => None,
            },
            csv: Vec::new(),
            scratch: Vec::new(),
            wm: None,
            offset: 0,
            crc: CRC32C.digest(),
            rows: 0,
        })
    }

    async fn rows_staged(&self, loaded: u64) -> Result<u64> {
        Ok(loaded)
    }

    /// Delete this run's staging objects. See [`crate::sink::Sink::discard`].
    ///
    /// `self.staging` carries this run's segment, so the listing can only
    /// return objects this run wrote. The published object
    /// (`prefix/<table>.csv.gz` or `prefix/<table>/`) is never touched: a
    /// failed run must leave the last good version exactly as it was.
    async fn release_lock(&self) {
        self.release().await;
    }

    async fn discard(&self) -> Result<()> {
        let mut first_err = None;
        // A failed list must not skip the release below (M-32).
        match self.conn.list(&self.staging).await {
            Ok(objs) => {
                for p in objs {
                    if let Err(e) = self.conn.delete(&p).await {
                        first_err.get_or_insert(e);
                    }
                }
            }
            Err(e) => {
                // This run's part names are its own counter's: delete them by
                // name, or the staging left behind reads as a live peer.
                for n in 0..self.next_part.load(Ordering::Relaxed) {
                    let _ = self
                        .conn
                        .delete(&format!("{}part-{n:05}.{}", self.staging, self.ext()))
                        .await;
                }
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
        let r = self.finalize_inner(rows, mode).await;
        // Either outcome ends the run, so the announcement goes either way.
        self.release().await;
        r
    }
}

impl GcsSink {
    async fn finalize_inner(&self, rows: u64, _mode: Mode) -> Result<()> {
        let mut parts = self.conn.list(&self.staging).await?;
        parts.sort();
        if rows == 0 {
            // 0-row guard: destination untouched, staging swept.
            for p in &parts {
                self.conn.delete(p).await?;
            }
            return Ok(());
        }
        // Once the data has LANDED, cleanup failures must not fail the run —
        // a reported failure with a fully-landed destination is a lie, and the
        // next prepare sweeps staging anyway. Hence best-effort deletes below.
        match self.conn.format {
            GcsFormat::Csv => {
                let dest = format!("{}{}.csv.gz", self.conn.prefix, self.bare);
                self.conn.compose(&parts, &dest).await?;
                for p in &parts {
                    let _ = self.conn.delete(p).await;
                }
                // A previous format=parquet run of this table would otherwise
                // stay live next to the new CSV forever.
                let dir = format!("{}{}/", self.conn.prefix, self.bare);
                for old in self.conn.list(&dir).await.unwrap_or_default() {
                    if crate::sink::s3::is_own_part(&dir, &old) {
                        let _ = self.conn.delete(&old).await;
                    }
                }
            }
            GcsFormat::Parquet => {
                let dir = format!("{}{}/", self.conn.prefix, self.bare);
                let stale: Vec<String> = self.conn.list(&dir).await?;
                // A new generation of names (MASTER review M-32): a rewrite
                // failing midway used to leave the live `part-NNNNN` names
                // half new, half old. Now it removes what it added and the
                // previous generation stays whole.
                let gen = crate::sink::s3::part_generation();
                let mut fresh: Vec<String> = Vec::with_capacity(parts.len());
                for (i, p) in parts.iter().enumerate() {
                    let dst = format!("{dir}part-{gen}-{i:05}.parquet");
                    if let Err(e) = self.conn.rewrite(p, &dst).await {
                        for f in &fresh {
                            let _ = self.conn.delete(f).await;
                        }
                        return Err(e);
                    }
                    fresh.push(dst);
                }
                // The previous generation goes now; a delete that FAILS
                // leaves duplicate rows for readers, so it fails the run,
                // naming them. Only apitap's OWN part files are swept.
                let mut left = Vec::new();
                for s in stale {
                    if !fresh.contains(&s)
                        && crate::sink::s3::is_own_part(&dir, &s)
                        && self.conn.delete(&s).await.is_err()
                    {
                        left.push(s);
                    }
                }
                for p in &parts {
                    let _ = self.conn.delete(p).await;
                }
                if !left.is_empty() {
                    return Err(crate::sink::s3::stale_parts_left(&dir, &left));
                }
                // A previous format=csv run of this table would otherwise stay
                // live next to the new parts forever.
                let _ = self
                    .conn
                    .delete(&format!("{}{}.csv.gz", self.conn.prefix, self.bare))
                    .await;
            }
        }
        Ok(())
    }
}

/// apitap's own part-file names (`part-NNNNN.parquet` under a table dir).
/// The sweeps ask `s3::is_own_part`, which also requires a direct child.
#[cfg(test)]
fn is_part_object(name: &str) -> bool {
    crate::sink::s3::is_part_object(name)
}

pub(crate) struct GcsLoader {
    conn: GcsConn,
    session: String,
    delivered: Arc<Vec<Delivered>>,
    /// Parquet lane encoder; None = the CSV lane.
    pq: Option<ParquetEncoder>,
    /// CSV lane gzip stream; its inner Vec is the pending upload buffer.
    gz: Option<flate2::write::GzEncoder<Vec<u8>>>,
    csv: Vec<u8>,
    scratch: Vec<u8>,
    wm: Option<String>,
    offset: u64,
    rows: u64,
    /// CRC32C of every byte sent so far (see `finish`).
    crc: crc::Digest<'static, u32>,
}

static CRC32C: crc::Crc<u32> = crc::Crc::<u32>::new(&crc::CRC_32_ISCSI);

/// A CRC32C as `x-goog-hash` spells it: base64 of the big-endian bytes.
fn crc32c_b64(v: u32) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(v.to_be_bytes())
}

impl GcsLoader {
    /// Upload the aligned prefix of `pending`, leaving the remainder buffered.
    async fn drain(&mut self, pending: &mut Vec<u8>) -> Result<()> {
        let take = (pending.len() / UPLOAD_ALIGN) * UPLOAD_ALIGN;
        if take == 0 {
            return Ok(());
        }
        let chunk: Vec<u8> = pending.drain(..take).collect();
        self.crc.update(&chunk);
        self.conn
            .put_chunk(&self.session, self.offset, chunk, None, None)
            .await?;
        self.offset += take as u64;
        Ok(())
    }
}

impl crate::sink::Loader for GcsLoader {
    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        match &mut self.pq {
            Some(pq) => {
                self.rows += pq.push(&buf)?;
                let Some(mut pending) = pq.out.take_ready() else {
                    return Ok(());
                };
                self.drain(&mut pending).await?;
                let mut b = self
                    .pq
                    .as_mut()
                    .expect("pq lane")
                    .out
                    .0
                    .lock()
                    .expect("parquet buf");
                // The encoder may have appended while we uploaded — put the
                // unaligned remainder back IN FRONT.
                pending.extend_from_slice(&b);
                *b = pending;
            }
            None => {
                self.csv.clear();
                self.rows += tsv_to_csv(
                    &buf,
                    &self.delivered,
                    false,
                    None,
                    &mut self.wm,
                    &mut self.csv,
                    &mut self.scratch,
                )?;
                let gz = self.gz.as_mut().expect("csv lane");
                gz.write_all(&self.csv)
                    .map_err(|e| Error::Transfer(format!("gcs gzip: {e}")))?;
                if gz.get_ref().len() >= SEND_THRESHOLD {
                    let mut pending = std::mem::take(self.gz.as_mut().expect("csv lane").get_mut());
                    self.drain(&mut pending).await?;
                    *self.gz.as_mut().expect("csv lane").get_mut() = pending;
                }
            }
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<u64> {
        // Any failure cancels the session, as abort does: finish consumes the
        // loader, so nothing else could, and the partial part object stayed
        // until the session expired (P2).
        let tail = match (self.pq.take(), self.gz.take()) {
            (Some(mut pq), _) => pq.finish_file().map(|_| pq.out.take_all()),
            (None, Some(gz)) => gz
                .finish()
                .map_err(|e| Error::Transfer(format!("gcs gzip finish: {e}"))),
            (None, None) => Ok(Vec::new()),
        };
        let pending = match tail {
            Ok(p) => p,
            Err(e) => {
                self.conn.cancel(&self.session).await;
                return Err(e);
            }
        };
        let total = self.offset + pending.len() as u64;
        // The whole object's CRC32C rides the final chunk: the server checks it
        // and refuses a mismatch. Nothing checked the bytes before, so on a
        // plain-http path a chunk corrupted in flight was accepted (P2).
        let mut crc = std::mem::replace(&mut self.crc, CRC32C.digest());
        crc.update(&pending);
        let sum = crc32c_b64(crc.finalize());
        if let Err(e) = self
            .conn
            .put_chunk(&self.session, self.offset, pending, Some(total), Some(&sum))
            .await
        {
            self.conn.cancel(&self.session).await;
            return Err(e);
        }
        Ok(self.rows)
    }

    async fn abort(self, cause: Error) -> Error {
        // Cancel the session so GCS discards the partial part object.
        self.conn.cancel(&self.session).await;
        cause
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// P2: the object checksum is CRC32C, spelled as x-goog-hash wants it
    /// (the RFC 3720 check value, and an incremental digest equals one pass).
    #[test]
    fn the_object_checksum_is_crc32c_in_base64() {
        assert_eq!(CRC32C.checksum(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c_b64(0xE306_9283), "4waSgw==");
        let mut d = CRC32C.digest();
        d.update(b"1234");
        d.update(b"56789");
        assert_eq!(d.finalize(), 0xE306_9283);
    }

    #[test]
    fn enc_and_decode_component_roundtrip() {
        assert_eq!(enc("e2e/año 1.csv.gz"), "e2e%2Fa%C3%B1o%201.csv.gz");
        assert_eq!(decode_component("a%C3%B1o%201").unwrap(), "año 1");
        // '+' is a literal plus in a path, never a space.
        assert_eq!(decode_component("k+ey.json").unwrap(), "k+ey.json");
        assert!(decode_component("bad%zz").is_err());
    }

    #[test]
    fn stale_sweep_only_touches_our_part_files() {
        assert!(is_part_object("e2e/events/part-00003.parquet"));
        assert!(!is_part_object("e2e/events/part-3.parquet"));
        assert!(!is_part_object("e2e/events/users-notes.parquet"));
        assert!(!is_part_object("e2e/events/part-00003.csv"));
        assert!(!is_part_object("e2e/events/README.md"));
    }

    /// The three things the peer scan has to tell apart, and what each one
    /// costs when it is wrong: a run segment misread as legacy deletes a live
    /// peer's parts (the defect), a legacy object misread as foreign leaks
    /// forever, and a foreign object misread as either deletes a user's data.
    #[test]
    fn a_staging_key_is_classified_by_its_run_segment() {
        use crate::sink::s3::{classify, Staged};
        let root = "e2e/events__apitap_staging/";
        let id = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "gcs://b/e2e");
        let tok = id.token().to_string();
        match classify(root, &format!("{root}{tok}/part-00000.parquet")) {
            Staged::Run { seg } => {
                assert_eq!(seg, tok);
                let peer = crate::naming::parse_peer(
                    &format!("{seg}__apitap_staging"),
                    crate::naming::Artifact::Staging,
                )
                .unwrap();
                assert_eq!(peer.kind, crate::naming::LandKind::Swap);
            }
            _ => panic!("a token segment must read as a run"),
        }
        // The pre-token layout put parts directly under the prefix.
        assert!(matches!(
            classify(root, &format!("{root}part-00000.parquet")),
            Staged::Legacy
        ));
        // Anything else under the prefix, and anything outside it, is not
        // ours to delete.
        assert!(matches!(
            classify(root, &format!("{root}notes/keep.txt")),
            Staged::Foreign
        ));
        assert!(matches!(
            classify(root, "e2e/events/part-00000.parquet"),
            Staged::Foreign
        ));
    }

    /// Two runs of one table must land in DIFFERENT directories — that is the
    /// whole fix, and a shared prefix would put it straight back.
    #[test]
    fn two_runs_never_share_a_staging_directory() {
        let root = "e2e/events__apitap_staging/";
        let a = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "gcs://b/e2e");
        let b = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "gcs://b/e2e");
        assert_ne!(
            format!("{root}{}/", a.token()),
            format!("{root}{}/", b.token())
        );
    }

    /// Real Google Cloud Storage (GFE) rejects any POST/PUT lacking an explicit
    /// `Content-Length` header with `411 Length Required` — including 0-byte
    /// lock markers from `GcsGuard::create_marker` and 0-byte final chunks.
    #[tokio::test]
    async fn uploads_and_empty_markers_always_send_explicit_content_length() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let has_cl = req
                    .lines()
                    .any(|l| l.to_ascii_lowercase().starts_with("content-length:"));
                let resp = if has_cl {
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
                } else {
                    "HTTP/1.1 411 Length Required\r\nContent-Length: 15\r\nConnection: close\r\n\r\nLength Required"
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            }
        });

        let conn = GcsConn::from_static_token(
            reqwest::Client::new(),
            "e2e-bkt".into(),
            "tok".into(),
            Some(format!("http://{addr}")),
        );
        conn.simple_upload("staging/lock", Vec::new()).await.unwrap();
        let _ = conn
            .simple_upload_recycle("staging/part", Vec::new())
            .await
            .unwrap();
        conn.put_chunk(
            &format!("http://{addr}/upload/session"),
            0,
            Vec::new(),
            Some(0),
            None,
        )
        .await
        .unwrap();
        srv.await.unwrap();
    }
}
