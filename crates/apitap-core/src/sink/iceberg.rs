//! Apache Iceberg destination: `iceberg://<catalog-host[:port]>/<namespace>`
//! against any REST catalog (Lakekeeper, Polaris, Nessie, Glue REST, R2 Data
//! Catalog, S3 Tables …) with S3-compatible object storage underneath.
//!
//! All three modes are real Iceberg semantics, not emulation:
//!
//! - `replace` → an **overwrite snapshot**: the new manifest list carries only
//!   the fresh data manifests. Old snapshots (and time travel) stay intact —
//!   readers flip atomically at the catalog commit.
//! - `append` → an **append snapshot**: existing manifests are carried over,
//!   one new data manifest is added. The cursor watermark rides in a table
//!   property (`apitap.watermark.<source>`) **in the same commit** — state and
//!   data are transactional exactly like the Postgres `_apitap_state` story.
//! - `merge` → a **row-delta snapshot** (merge-on-read upsert): the delta's
//!   merge-key values become an equality-delete file at the new sequence
//!   number (killing older rows with those keys), and the delta lands as data
//!   files in the same snapshot — same-sequence data is exempt from the
//!   deletes by spec, which is precisely upsert.
//!
//! The commit protocol is hand-rolled REST (`POST …/tables/<t>` with
//! requirements + updates) over `iceberg-rust`'s spec primitives (schema,
//! Avro manifest/manifest-list writers, snapshot & update serde) — the crate's
//! own `Transaction` only ships `fast_append` today. Manifests are written
//! through an in-memory FileIO and PUT with the same SigV4 client the `s3://`
//! sink uses; data files stream through the identical multipart path.
//!
//! Two runs of one destination need less machinery here than on the SQL
//! sinks and not none. Every object a run writes already carries a per-run
//! uuid and the publish is a catalog compare-and-swap, so there is no shared
//! staging object to drop out from under a peer — but the watermark rides in a
//! table PROPERTY, and the REST spec has no requirement that can assert a
//! property, so two same-source appends still read one watermark and land the
//! delta twice. The shared guard, over `IceGuard`, closes that with the same
//! run token the SQL sinks put in their staging names, carried by a marker
//! object; `IceGuard`'s doc comment has the full matrix.
//!
//! v1 scope, loudly enforced: format-version 2 tables, single-level
//! namespaces, single-column integer/text/uuid merge keys, storage the
//! catalog locates at `s3://…`. Snapshot expiry/compaction is table
//! maintenance and stays with the catalog/engine, not the transfer tool.

use crate::aws::{
    payload_hash, sigv4_canonical_uri, sigv4_headers_for_service, try_read_credentials,
    try_resolve_container_credentials, AwsCredProvider, AwsCreds,
};
use crate::error::{Error, Result};
use crate::plan::{
    resolve_watermark, wm_max, Delivered, DestState, Lane, TablePlan, WireFormat, WmArbitration,
};
use crate::sink::gcs::{GcsConn, UPLOAD_ALIGN as GCS_UPLOAD_ALIGN};
use crate::sink::s3::{Multipart, S3Conn};
use crate::wire::bqparquet::{
    merge_key_ok, parquet_field, ColMinMax, FileColStats, ParquetEncoder, RowGroup,
};
use crate::Mode;
use iceberg::io::{FileIO, FileWrite};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, FormatVersion, ManifestFile,
    ManifestList, ManifestListWriter, ManifestWriterBuilder, NestedField, Operation, PrimitiveType,
    Schema, Snapshot, SnapshotReference, SnapshotRetention, Struct, Summary, TableMetadata,
    Type as IceType, MAIN_BRANCH, UNASSIGNED_SEQUENCE_NUMBER,
};
use iceberg::{TableRequirement, TableUpdate};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// One finished equality-delete file, streamed per data file in merge mode.
struct DeleteDone {
    /// Full `s3://…` URI (what goes in the deletes manifest).
    path: String,
    /// Object key inside the bucket (what the cleanup path deletes).
    key: String,
    rows: u64,
    bytes: u64,
}

/// One finished data file, reported by its loader for the commit.
struct FileDone {
    /// Full `s3://…` URI (what goes in the manifest).
    path: String,
    /// Object key inside the bucket (what the cleanup path deletes).
    key: String,
    rows: u64,
    bytes: u64,
    /// Max cursor value seen, rendered source-style.
    wm: Option<String>,
    /// Merge only: (rows at `wm`, their tuple hash) — see `ParquetEncoder::tie`.
    tie: (u64, u128),
    /// Merge only: the key companion committed in the same snapshot.
    delete: Option<DeleteDone>,
    /// Per-column file-level counts and min/max bounds for Iceberg v2 manifests.
    stats: Vec<FileColStats>,
}

// ============================================================================
// Connection: URL parse + hand-rolled REST catalog client
// ============================================================================

/// Cached OAuth2 client_credentials bearer token with auto-refresh 5 min before expiry.
struct CachedOAuthToken {
    access_token: String,
    refresh_at: std::time::Instant,
}

/// Iceberg REST OAuth2 `client_credentials` token manager (`/v1/oauth/tokens`).
struct OAuth2Client {
    http: reqwest::Client,
    token_url: String,
    client_id: String,
    client_secret: String,
    scope: Option<String>,
    cached: tokio::sync::Mutex<Option<CachedOAuthToken>>,
}

impl OAuth2Client {
    fn new(
        http: reqwest::Client,
        token_url: String,
        client_id: String,
        client_secret: String,
        scope: Option<String>,
    ) -> Self {
        Self {
            http,
            token_url,
            client_id,
            client_secret,
            scope,
            cached: tokio::sync::Mutex::new(None),
        }
    }

    async fn bearer_token(&self) -> Result<String> {
        let mut guard = self.cached.lock().await;
        let now = std::time::Instant::now();
        if let Some(tok) = guard.as_ref() {
            if now < tok.refresh_at {
                return Ok(tok.access_token.clone());
            }
        }
        let mut form = format!(
            "grant_type=client_credentials&client_id={}&client_secret={}",
            enc_q(&self.client_id),
            enc_q(&self.client_secret)
        );
        if let Some(sc) = self.scope.as_deref().filter(|s| !s.is_empty()) {
            form.push_str("&scope=");
            form.push_str(&enc_q(sc));
        }
        let resp = self
            .http
            .post(&self.token_url)
            .header("content-type", "application/x-www-form-urlencoded")
            .header("accept", "application/json")
            .body(form)
            .send()
            .await
            .map_err(|e| {
                Error::Transfer(format!(
                    "iceberg oauth2 token request to {}: {}",
                    self.token_url,
                    crate::http::why(e)
                ))
            })?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            let excerpt = super::char_excerpt(&text, 300);
            return Err(Error::Transfer(format!(
                "iceberg oauth2 token exchange failed ({status}): {excerpt}"
            )));
        }
        let v: serde_json::Value = serde_json::from_str(&text)
            .map_err(|e| Error::Transfer(format!("iceberg oauth2 token response bad JSON: {e}")))?;
        let access_token = v["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::Transfer("iceberg oauth2 response missing 'access_token'".into())
            })?
            .to_string();
        let expires_in = v["expires_in"].as_u64().unwrap_or(3600);
        // Refresh 5 minutes before expiry (if expires_in <= 300s, refresh on next call).
        let refresh_at = now + std::time::Duration::from_secs(expires_in.saturating_sub(300));
        *guard = Some(CachedOAuthToken {
            access_token: access_token.clone(),
            refresh_at,
        });
        Ok(access_token)
    }
}

/// Catalog authentication mode for Iceberg REST API calls.
#[derive(Clone)]
enum CatalogAuth {
    None,
    Bearer(String),
    OAuth2(Arc<OAuth2Client>),
    SigV4 {
        creds: AwsCredProvider,
        service: String,
        region: String,
    },
    Gcp(crate::gcp::GcpAuth),
}

/// One scoped credential entry from Iceberg REST `storage-credentials` (spec v1.7+).
#[derive(Clone, Debug, serde::Deserialize)]
pub(crate) struct StorageCredential {
    pub(crate) prefix: String,
    #[serde(default)]
    pub(crate) config: HashMap<String, String>,
}

/// Vended storage config returned alongside `TableMetadata` by `load_table` /
/// `create_table` (`config` map + optional `storage-credentials` array).
#[derive(Clone, Default, Debug)]
pub(crate) struct VendedConfig {
    pub(crate) config: HashMap<String, String>,
    pub(crate) storage_credentials: Vec<StorageCredential>,
}

impl VendedConfig {
    /// Merge table-level `config` with the longest matching `storage-credentials`
    /// prefix for `location` (`storage-credentials` wins on key collisions).
    pub(crate) fn merged_for(&self, location: &str) -> HashMap<String, String> {
        let mut out = self.config.clone();
        let loc_norm = location.trim_end_matches('/');
        let best = self
            .storage_credentials
            .iter()
            .filter(|sc| {
                let p = sc.prefix.trim_end_matches('/');
                !p.is_empty()
                    && (loc_norm == p
                        || loc_norm
                            .strip_prefix(p)
                            .is_some_and(|rest| rest.starts_with('/')))
            })
            .max_by_key(|sc| sc.prefix.trim_end_matches('/').len());
        if let Some(sc) = best {
            for (k, v) in &sc.config {
                out.insert(k.clone(), v.clone());
            }
        }
        out
    }
}

/// Table metadata + catalog-vended storage config returned by `load_table` / `create_table`.
#[derive(Clone)]
pub(crate) struct LoadedTable {
    pub(crate) metadata: TableMetadata,
    pub(crate) vended: VendedConfig,
}

#[derive(serde::Deserialize)]
struct TableRestResp {
    metadata: TableMetadata,
    #[serde(default)]
    config: HashMap<String, String>,
    #[serde(default, rename = "storage-credentials")]
    storage_credentials: Vec<StorageCredential>,
}

/// Detect AWS S3 Tables or AWS Glue Iceberg REST hostnames and return
/// `(signing_name, region)`.
fn aws_cloud_catalog(host: &str) -> Option<(&'static str, String)> {
    let h = host.to_ascii_lowercase();
    let rest = h
        .strip_suffix(".amazonaws.com")
        .or_else(|| h.strip_suffix(".amazonaws.com.cn"))?;
    if let Some(region) = rest
        .strip_prefix("s3tables.")
        .or_else(|| rest.strip_prefix("s3tables-fips."))
    {
        if !region.is_empty() && !region.contains('.') {
            return Some(("s3tables", region.to_string()));
        }
    }
    if let Some(region) = rest
        .strip_prefix("glue.")
        .or_else(|| rest.strip_prefix("glue-fips."))
    {
        if !region.is_empty() && !region.contains('.') {
            return Some(("glue", region.to_string()));
        }
    }
    None
}

fn is_biglake_host(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    h == "biglake.googleapis.com" || h.ends_with(".biglake.googleapis.com")
}

#[derive(Clone)]
pub(crate) struct IcebergConn {
    http: reqwest::Client,
    /// `scheme://host[:port][/base]` — no trailing slash.
    base: String,
    /// Catalog-assigned path prefix from `GET /v1/config` ("" when absent).
    prefix: String,
    /// Multi-level namespace separator from `GET /v1/config` (default `\u{001F}`).
    ns_sep: String,
    warehouse: Option<String>,
    auth: CatalogAuth,
    /// Optional GCP billing project sent as `x-goog-user-project` (BigLake REST).
    gcp_project: Option<String>,
    /// Send `X-Iceberg-Access-Delegation: vended-credentials` on table load/create.
    vended_credentials: bool,
    /// One or more namespace levels (`["ns"]` or `["parent", "child"]`).
    pub(crate) namespace: Vec<String>,
    /// User-supplied `?endpoint=` (S3-compatible endpoint or GCS mock override).
    s3_endpoint: Option<String>,
    /// Catalog `/v1/config` default `s3.endpoint` when user did not pass `?endpoint=`.
    config_s3_endpoint: Option<String>,
    /// Whether the user explicitly passed `?region=`.
    region_explicit: bool,
    region: String,
    /// Catalog `/v1/config` default `client.region` / `s3.region`.
    config_region: Option<String>,
    /// Optional fallback AWS credentials for S3 storage when the catalog does
    /// not vend temporary credentials (static keys or ECS/Fargate Task Role).
    creds: Option<AwsCredProvider>,
    /// Explicit base storage URI from URL `?location=s3://...` or `gs://...`
    /// (normalized without trailing `/`). Used as namespace `properties.location`
    /// when creating the namespace and `<base>/<table>` on `create_table`.
    base_location: Option<String>,
    /// Fallback base storage URI harvested from `GET /namespaces/{ns}`
    /// `properties.location` when the URL omitted `?location=`.
    ns_location: Arc<Mutex<Option<String>>>,
    /// `true` when the catalog hostname is AWS Glue Iceberg REST
    /// (`glue.<region>.amazonaws.com` / `glue-fips.<region>.amazonaws.com`).
    aws_glue_host: bool,
    /// `int_encoding=delta`: DELTA_BINARY_PACKED for integer/date/timestamp/
    /// decimal columns that take no dictionary (default `plain`). An opt-in:
    /// Spark/Flink read these pages only with Iceberg ≥ 1.10 (round I §10).
    pub(crate) int_delta: bool,
}

fn dec(s: &str) -> Result<String> {
    // Same contract as the s3/gcs URL decoders: percent-escapes, '+' literal.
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
                    // The component is NOT echoed: this decoder runs on query
                    // values too, and here those include secret_access_key
                    // and token — the component may BE the secret.
                    Error::InvalidInput(
                        "iceberg url: invalid percent-escape in a url component — \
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
        .map_err(|e| Error::InvalidInput(format!("iceberg url is not UTF-8: {e}")))
}

struct ParsedIceUrl {
    base: String,
    warehouse: Option<String>,
    namespace: Vec<String>,
    auth_mode: Option<String>,
    signing_name: Option<String>,
    signing_region: Option<String>,
    token: Option<String>,
    oauth2_client_id: Option<String>,
    oauth2_client_secret: Option<String>,
    oauth2_scope: Option<String>,
    oauth2_token_url: Option<String>,
    credentials_path: Option<String>,
    gcp_project: Option<String>,
    access_delegation: Option<bool>,
    vended_credentials: bool,
    s3_endpoint: Option<String>,
    region_explicit: bool,
    region: String,
    creds: Option<AwsCreds>,
    base_location: Option<String>,
    aws_glue_host: bool,
    int_delta: bool,
    is_biglake: bool,
}

fn parse_iceberg_url_parts(url: &str) -> Result<ParsedIceUrl> {
    let u = reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("iceberg url", url, e))?;
    let scheme_tls: Option<bool> = match u.scheme() {
        "iceberg" => None,
        "iceberg+http" => Some(false),
        "iceberg+https" => Some(true),
        other => {
            return Err(Error::InvalidInput(format!(
                "iceberg url has unsupported scheme '{other}' (expected iceberg://, iceberg+http://, or iceberg+https://)"
            )))
        }
    };
    let host = u
        .host_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::InvalidInput(
                "iceberg url needs the REST catalog host: \
                 iceberg://<host[:port]>/<namespace>?warehouse=…\
                 [&base=catalog][&endpoint=…][&access_key_id=…&secret_access_key=…]"
                    .into(),
            )
        })?
        .to_string();
    let raw_path = u.path().trim_matches('/');
    if raw_path.is_empty() {
        return Err(Error::InvalidInput(
            "iceberg url needs a namespace: iceberg://host:port/<namespace>".into(),
        ));
    }
    let mut namespace = Vec::new();
    for seg in raw_path.split('/') {
        let d = dec(seg)?;
        if d.is_empty() {
            return Err(Error::InvalidInput(
                "iceberg url has an empty namespace segment".into(),
            ));
        }
        namespace.push(d);
    }

    let (mut warehouse, mut base, mut token, mut tls) = (None, None, None, None);
    let (mut endpoint, mut region) = (None, None);
    let (mut key_id, mut secret, mut session) = (None, None, None);
    let (mut auth_mode, mut signing_name, mut signing_region) = (None, None, None);
    let (mut credentials_path, mut gcp_project, mut access_delegation) = (None, None, None);
    let (mut oauth_credential, mut oauth_client_id, mut oauth_client_secret) = (None, None, None);
    let (mut oauth_scope, mut oauth_server_uri): (Option<String>, Option<String>) = (None, None);
    let mut base_location = None;
    let mut int_delta = false;

    for pair in u.query().unwrap_or("").split('&').filter(|p| !p.is_empty()) {
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let (k, v) = (dec(k)?, dec(v)?);
        match k.as_str() {
            "warehouse" => warehouse = Some(v),
            "base" => base = Some(v.trim_matches('/').to_string()),
            "token" => token = Some(v),
            "credential" => oauth_credential = Some(v),
            "client_id" => oauth_client_id = Some(v),
            "client_secret" => oauth_client_secret = Some(v),
            "scope" => oauth_scope = Some(v),
            "oauth2_server_uri" => oauth_server_uri = Some(v),
            "tls" => tls = Some(v == "1" || v == "true"),
            "endpoint" => endpoint = Some(v),
            "region" => region = Some(v),
            "access_key_id" => key_id = Some(v),
            "secret_access_key" => secret = Some(v),
            "session_token" => session = Some(v),
            "auth" => {
                let norm = v.to_ascii_lowercase();
                match norm.as_str() {
                    "none" | "sigv4" | "gcp" | "bearer" | "oauth2" => auth_mode = Some(norm),
                    bad => {
                        return Err(Error::InvalidInput(format!(
                            "iceberg url parameter auth='{bad}' isn't supported — \
                             use none, bearer, oauth2, sigv4, or gcp"
                        )))
                    }
                }
            }
            "signing_name" => signing_name = Some(v),
            "signing_region" => signing_region = Some(v),
            "credentials" => credentials_path = Some(v),
            "project" => gcp_project = Some(v),
            "access_delegation" => {
                let norm = v.to_ascii_lowercase();
                match norm.as_str() {
                    "vended-credentials" | "true" | "1" => access_delegation = Some(true),
                    "none" | "false" | "0" => access_delegation = Some(false),
                    bad => {
                        return Err(Error::InvalidInput(format!(
                            "iceberg url parameter access_delegation='{bad}' isn't supported — \
                             use vended-credentials or none"
                        )))
                    }
                }
            }
            "location" => {
                let trimmed = v.trim();
                if trimmed.is_empty() {
                    return Err(Error::InvalidInput(
                        "iceberg url parameter 'location' cannot be empty — \
                         use e.g. location=s3://<bucket>/<prefix>"
                            .into(),
                    ));
                }
                split_storage_uri(trimmed)?;
                base_location = Some(trimmed.trim_end_matches('/').to_string());
            }
            "int_encoding" => {
                int_delta = match v.as_str() {
                    "plain" => false,
                    "delta" => true,
                    bad => {
                        return Err(Error::InvalidInput(format!(
                            "iceberg url parameter int_encoding='{bad}' isn't supported — \
                             use plain (default) or delta. delta writes DELTA_BINARY_PACKED \
                             pages for integer/date/timestamp/decimal columns that take no \
                             dictionary (smaller and faster to write; Spark/Flink need \
                             Iceberg >= 1.10 to read them with vectorized reads, which is \
                             their default — older runtimes fail on these files)"
                        )))
                    }
                }
            }
            other => {
                return Err(Error::InvalidInput(format!(
                    "unknown iceberg url parameter '{other}' (supported: warehouse, base, \
                     token, credential, client_id, client_secret, scope, oauth2_server_uri, \
                     tls, endpoint, region, access_key_id, secret_access_key, \
                     session_token, auth, signing_name, signing_region, credentials, \
                     project, access_delegation, location, int_encoding)"
                )))
            }
        }
    }

    // Parse OAuth2 credentials (`credential=CLIENT_ID:CLIENT_SECRET` split on first ':'
    // OR `client_id=...&client_secret=...`).
    let (oauth2_client_id, oauth2_client_secret) = if let Some(cred) = oauth_credential {
        let Some((cid, csec)) = cred.split_once(':') else {
            return Err(Error::InvalidInput(
                "iceberg url parameter 'credential' must be '<client_id>:<client_secret>'".into(),
            ));
        };
        if cid.is_empty() || csec.is_empty() {
            return Err(Error::InvalidInput(
                "iceberg url parameter 'credential' requires non-empty client_id and client_secret"
                    .into(),
            ));
        }
        (Some(cid.to_string()), Some(csec.to_string()))
    } else {
        match (oauth_client_id, oauth_client_secret) {
            (Some(cid), Some(csec)) if !cid.is_empty() && !csec.is_empty() => {
                (Some(cid), Some(csec))
            }
            (None, None) => (None, None),
            _ => {
                return Err(Error::InvalidInput(
                    "iceberg url: pass both client_id and client_secret (or credential=<id>:<secret>)"
                        .into(),
                ));
            }
        }
    };
    let has_oauth2_creds = oauth2_client_id.is_some() && oauth2_client_secret.is_some();

    let aws_detected = aws_cloud_catalog(&host);
    let biglake_detected = is_biglake_host(&host);
    let host_lower = host.to_ascii_lowercase();
    let is_r2_catalog = host_lower == "catalog.cloudflarestorage.com"
        || host_lower.ends_with(".catalog.cloudflarestorage.com");

    // Auto-normalize legacy path-embedded REST bases when `?base=` is omitted:
    // - /polaris/api/catalog/<ns>
    // - /api/2.1/unity-catalog/iceberg-rest/<ns>
    // - /api/2.1/unity-catalog/iceberg/<ns>
    // - catalog.cloudflarestorage.com/<acct>/<bucket>/<ns>
    if base.is_none() {
        let ns_refs: Vec<&str> = namespace.iter().map(String::as_str).collect();
        if ns_refs.len() >= 4
            && ns_refs[0].eq_ignore_ascii_case("polaris")
            && ns_refs[1].eq_ignore_ascii_case("api")
            && ns_refs[2].eq_ignore_ascii_case("catalog")
        {
            base = Some("polaris/api/catalog".to_string());
            namespace = namespace.split_off(3);
        } else if ns_refs.len() >= 5
            && ns_refs[0].eq_ignore_ascii_case("api")
            && ns_refs[1] == "2.1"
            && ns_refs[2].eq_ignore_ascii_case("unity-catalog")
            && ns_refs[3].eq_ignore_ascii_case("iceberg-rest")
        {
            base = Some("api/2.1/unity-catalog/iceberg-rest".to_string());
            namespace = namespace.split_off(4);
        } else if ns_refs.len() >= 5
            && ns_refs[0].eq_ignore_ascii_case("api")
            && ns_refs[1] == "2.1"
            && ns_refs[2].eq_ignore_ascii_case("unity-catalog")
            && ns_refs[3].eq_ignore_ascii_case("iceberg")
        {
            base = Some("api/2.1/unity-catalog/iceberg".to_string());
            namespace = namespace.split_off(4);
        } else if is_r2_catalog && namespace.len() >= 3 {
            base = Some(format!("{}/{}", namespace[0], namespace[1]));
            namespace = namespace.split_off(2);
        } else if aws_detected.is_some() {
            base = Some("iceberg".to_string());
        } else if biglake_detected {
            base = Some("iceberg/v1/restcatalog".to_string());
        }
    }

    // Resolve auth mode: explicit `?auth=` beats params (`credential`/`client_id`,
    // `signing_name`, `credentials`, `token`) which beat host auto-detection.
    if auth_mode.is_none() {
        if has_oauth2_creds {
            auth_mode = Some("oauth2".to_string());
        } else if signing_name.is_some() {
            auth_mode = Some("sigv4".to_string());
        } else if credentials_path.is_some() {
            auth_mode = Some("gcp".to_string());
        } else if token.is_some() {
            auth_mode = Some("bearer".to_string());
        } else if aws_detected.is_some() {
            auth_mode = Some("sigv4".to_string());
        } else if biglake_detected {
            auth_mode = Some("gcp".to_string());
        }
    }

    if signing_name.is_none() {
        if let Some((svc, _)) = &aws_detected {
            signing_name = Some((*svc).to_string());
        } else if auth_mode.as_deref() == Some("sigv4") {
            signing_name = Some("execute-api".to_string());
        }
    }

    // Loopback catalogs default to http (dev: Lakekeeper/MinIO on one box);
    // anything remote defaults to https. `iceberg+http://`/`iceberg+https://`
    // and explicit `tls=0/1` override in order.
    let local = host == "localhost"
        || host.starts_with("127.")
        || host == "[::1]"
        || host.starts_with("host.docker.internal");
    let effective_tls = tls.or(scheme_tls);
    let scheme = match effective_tls {
        Some(true) => "https",
        Some(false) => "http",
        None if local => "http",
        None => "https",
    };
    let port = u.port().map(|p| format!(":{p}")).unwrap_or_default();
    let base = match base {
        Some(b) if !b.is_empty() => format!("{scheme}://{host}{port}/{b}"),
        _ => format!("{scheme}://{host}{port}"),
    };

    let oauth2_scope = if has_oauth2_creds {
        match oauth_scope {
            Some(s) if s.is_empty() => None,
            Some(s) => Some(s),
            None => Some("PRINCIPAL_ROLE:ALL".to_string()),
        }
    } else {
        oauth_scope.filter(|s| !s.is_empty())
    };
    let oauth2_token_url = if has_oauth2_creds || auth_mode.as_deref() == Some("oauth2") {
        let resolved = match oauth_server_uri.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            Some(u_str) if u_str.starts_with("http://") || u_str.starts_with("https://") => {
                u_str.to_string()
            }
            Some(rel) => format!("{base}/{}", rel.trim_start_matches('/')),
            None => format!("{base}/v1/oauth/tokens"),
        };
        Some(resolved)
    } else {
        None
    };

    let region_explicit = region.is_some();
    let region = region
        .or_else(|| aws_detected.as_ref().map(|(_, r)| r.clone()))
        .or_else(|| std::env::var("AWS_REGION").ok())
        .unwrap_or_else(|| "us-east-1".into());
    if signing_region.is_none() {
        signing_region = Some(region.clone());
    }

    let is_sigv4 = auth_mode.as_deref() == Some("sigv4");
    let is_oauth2 = auth_mode.as_deref() == Some("oauth2");
    let creds = try_read_credentials(key_id, secret, session)?;

    let is_gcp = auth_mode.as_deref() == Some("gcp");
    let vended_credentials = access_delegation
        .unwrap_or_else(|| is_sigv4 || is_gcp || is_oauth2 || biglake_detected || creds.is_none());

    let aws_glue_host = matches!(&aws_detected, Some(("glue", _)));

    Ok(ParsedIceUrl {
        base,
        warehouse,
        namespace,
        auth_mode,
        signing_name,
        signing_region,
        token,
        oauth2_client_id,
        oauth2_client_secret,
        oauth2_scope,
        oauth2_token_url,
        credentials_path,
        gcp_project,
        access_delegation,
        vended_credentials,
        s3_endpoint: endpoint,
        region_explicit,
        region,
        creds,
        base_location,
        aws_glue_host,
        int_delta,
        is_biglake: biglake_detected,
    })
}

enum CreateTableOutcome {
    Created(LoadedTable),
    AlreadyExists(LoadedTable),
}

impl IcebergConn {
    pub(crate) async fn parse(url: &str) -> Result<Self> {
        let p = parse_iceberg_url_parts(url)?;
        let http = crate::http::client();
        let aws_provider = match p.creds {
            Some(c) => Some(AwsCredProvider::from_static(c)),
            None => try_resolve_container_credentials(&http).await?,
        };
        let is_sigv4 = p.auth_mode.as_deref() == Some("sigv4");
        let is_gcp = p.auth_mode.as_deref() == Some("gcp");
        let is_oauth2 = p.auth_mode.as_deref() == Some("oauth2");
        let vended_credentials = p
            .access_delegation
            .unwrap_or_else(|| {
                is_sigv4 || is_gcp || is_oauth2 || p.is_biglake || aws_provider.is_none()
            });
        let mut gcp_project = p.gcp_project;
        let auth = match p.auth_mode.as_deref() {
            Some("oauth2") => {
                let (cid, csec) = match (p.oauth2_client_id, p.oauth2_client_secret) {
                    (Some(id), Some(sec)) => (id, sec),
                    _ => {
                        return Err(Error::InvalidInput(
                            "iceberg: auth=oauth2 requires ?credential=<client_id>:<client_secret> \
                             or ?client_id=…&client_secret=…"
                                .into(),
                        ))
                    }
                };
                let token_url = p
                    .oauth2_token_url
                    .unwrap_or_else(|| format!("{}/v1/oauth/tokens", p.base));
                CatalogAuth::OAuth2(Arc::new(OAuth2Client::new(
                    http.clone(),
                    token_url,
                    cid,
                    csec,
                    p.oauth2_scope,
                )))
            }
            Some("sigv4") => CatalogAuth::SigV4 {
                creds: aws_provider.clone().ok_or_else(|| {
                    Error::InvalidInput(
                        "iceberg: auth=sigv4 requires AWS credentials \
                         (?access_key_id=…&secret_access_key=…, AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY, \
                         or an AWS ECS/Fargate Task Role)"
                            .into(),
                    )
                })?,
                service: p.signing_name.unwrap_or_else(|| "execute-api".to_string()),
                region: p.signing_region.unwrap_or_else(|| p.region.clone()),
            },
            Some("gcp") => {
                let auth_gcp = crate::gcp::GcpAuth::resolve(
                    http.clone(),
                    p.credentials_path,
                    crate::gcp::CLOUD_PLATFORM_SCOPE,
                    "iceberg",
                )
                .await?;
                if gcp_project.is_none() {
                    gcp_project = auth_gcp.project_id().map(str::to_string);
                }
                CatalogAuth::Gcp(auth_gcp)
            }
            Some("bearer") => {
                let tok = p.token.ok_or_else(|| {
                    Error::InvalidInput("iceberg: auth=bearer requires ?token=…".into())
                })?;
                CatalogAuth::Bearer(tok)
            }
            Some("none") | None => match p.token {
                Some(tok) => CatalogAuth::Bearer(tok),
                None => CatalogAuth::None,
            },
            Some(other) => {
                return Err(Error::InvalidInput(format!(
                    "iceberg: unsupported auth mode '{other}'"
                )))
            }
        };
        let mut conn = Self {
            http,
            base: p.base,
            prefix: String::new(),
            ns_sep: "\u{001f}".to_string(),
            warehouse: p.warehouse,
            auth,
            gcp_project,
            vended_credentials,
            namespace: p.namespace,
            s3_endpoint: p.s3_endpoint,
            config_s3_endpoint: None,
            region_explicit: p.region_explicit,
            region: p.region,
            config_region: None,
            creds: aws_provider,
            base_location: p.base_location,
            ns_location: Arc::new(Mutex::new(None)),
            aws_glue_host: p.aws_glue_host,
            int_delta: p.int_delta,
        };
        conn.fetch_config().await?;
        Ok(conn)
    }

    pub(crate) fn namespace_display(&self) -> String {
        self.namespace.join(".")
    }

    /// Stable process-local scope identifying this catalog endpoint, warehouse,
    /// and namespace for `ProofOfDeath` observation keys.
    pub(crate) fn catalog_scope(&self) -> String {
        format!(
            "{}|{}|{}",
            self.base,
            self.warehouse.as_deref().unwrap_or(""),
            self.namespace_display()
        )
    }

    fn namespace_path_for(&self, levels: &[String]) -> String {
        let sep_enc = if self.ns_sep.starts_with('%') && self.ns_sep.len() == 3 {
            self.ns_sep.clone()
        } else {
            enc_q(&self.ns_sep)
        };
        levels
            .iter()
            .map(|s| enc_q(s))
            .collect::<Vec<_>>()
            .join(&sep_enc)
    }

    fn namespace_path(&self) -> String {
        self.namespace_path_for(&self.namespace)
    }

    async fn build_req(
        &self,
        method: reqwest::Method,
        url: String,
        json_body: Option<&serde_json::Value>,
        extra_headers: &[(&str, &str)],
    ) -> Result<reqwest::RequestBuilder> {
        let body_bytes = match json_body {
            Some(v) => Some(
                serde_json::to_vec(v)
                    .map_err(|e| Error::Transfer(format!("iceberg catalog JSON encode: {e}")))?,
            ),
            None => None,
        };
        let mut r = self.http.request(method.clone(), &url);
        if let Some(proj) = &self.gcp_project {
            r = r.header("x-goog-user-project", proj);
        }
        for (k, v) in extra_headers {
            r = r.header(*k, *v);
        }
        match &self.auth {
            CatalogAuth::None => {}
            CatalogAuth::Bearer(t) => {
                r = r.bearer_auth(t);
            }
            CatalogAuth::OAuth2(oauth) => {
                let tok = oauth.bearer_token().await?;
                r = r.bearer_auth(tok);
            }
            CatalogAuth::Gcp(gcp_auth) => {
                let tok = gcp_auth.bearer().await?;
                r = r.bearer_auth(tok);
            }
            CatalogAuth::SigV4 {
                creds,
                service,
                region,
            } => {
                let current_creds = creds.get().await?;
                let parsed = reqwest::Url::parse(&url)
                    .map_err(|e| Error::Transfer(format!("iceberg catalog url: {e}")))?;
                let host = match (parsed.host_str(), parsed.port()) {
                    (Some(h), Some(p)) => format!("{h}:{p}"),
                    (Some(h), None) => h.to_string(),
                    _ => {
                        return Err(Error::Transfer(
                            "iceberg catalog url missing host for SigV4".into(),
                        ))
                    }
                };
                let canonical_uri = sigv4_canonical_uri(parsed.path(), service);
                let mut query = Vec::new();
                if let Some(raw_q) = parsed.query() {
                    for pair in raw_q.split('&').filter(|p| !p.is_empty()) {
                        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                        query.push((dec(k)?, dec(v)?));
                    }
                }
                let amz_date = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
                let body_hash = payload_hash(body_bytes.as_deref().unwrap_or(&[]));
                let headers = sigv4_headers_for_service(
                    &current_creds,
                    service,
                    method.as_str(),
                    &host,
                    &canonical_uri,
                    &query,
                    region,
                    &amz_date,
                    &body_hash,
                    &[],
                );
                for (k, v) in headers {
                    r = r.header(k, v);
                }
            }
        }
        if let Some(bytes) = body_bytes {
            r = r
                .header("content-type", "application/json")
                .body(bytes);
        }
        Ok(r)
    }

    fn v1(&self, rest: &str) -> String {
        if self.prefix.is_empty() {
            format!("{}/v1/{rest}", self.base)
        } else {
            format!("{}/v1/{}/{rest}", self.base, self.prefix)
        }
    }

    fn delegation_headers(&self) -> &'static [(&'static str, &'static str)] {
        if self.vended_credentials {
            &[("x-iceberg-access-delegation", "vended-credentials")]
        } else {
            &[]
        }
    }

    async fn body_ok(r: reqwest::Response, what: &str) -> Result<serde_json::Value> {
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        if !status.is_success() {
            let excerpt = super::char_excerpt(&text, 500);
            return Err(Error::Transfer(format!(
                "iceberg catalog {what}: {status} {excerpt}"
            )));
        }
        serde_json::from_str(&text)
            .map_err(|e| Error::Transfer(format!("iceberg catalog {what}: bad JSON: {e}")))
    }

    fn is_stale_conn_err(e: &reqwest::Error) -> bool {
        if e.is_timeout() || e.is_status() || e.is_decode() || e.is_redirect() {
            return false;
        }
        let mut msg = e.to_string().to_ascii_lowercase();
        let mut src = std::error::Error::source(e);
        while let Some(s) = src {
            msg.push_str(": ");
            msg.push_str(&s.to_string().to_ascii_lowercase());
            src = s.source();
        }
        [
            "connection closed",
            "closed before message completed",
            "sendrequest",
            "broken pipe",
            "connection reset",
            "unexpected eof",
            "connection aborted",
        ]
        .iter()
        .any(|needle| msg.contains(needle))
    }

    /// Send an idempotent (or 409/404-idempotent) catalog request, retrying
    /// once with a freshly built and signed request if a pooled keep-alive
    /// socket closed on the far side (e.g. AWS S3 Tables idle close).
    async fn send_retry(
        &self,
        err_prefix: &str,
        method: reqwest::Method,
        url: String,
        body: Option<&serde_json::Value>,
        extra_headers: &[(&str, &str)],
    ) -> Result<reqwest::Response> {
        let first = self
            .build_req(method.clone(), url.clone(), body, extra_headers)
            .await?
            .send()
            .await;
        match first {
            Ok(r) => Ok(r),
            Err(e) if Self::is_stale_conn_err(&e) => self
                .build_req(method, url, body, extra_headers)
                .await?
                .send()
                .await
                .map_err(|e2| Error::Transfer(format!("{err_prefix}: {}", crate::http::why(e2)))),
            Err(e) => Err(Error::Transfer(format!("{err_prefix}: {}", crate::http::why(e)))),
        }
    }

    /// `GET /v1/config` — resolves the path prefix some catalogs (Lakekeeper,
    /// S3 Tables, BigLake) put in front of every route, plus optional default
    /// region/endpoint/namespace-separator.
    async fn fetch_config(&mut self) -> Result<()> {
        let mut url = format!("{}/v1/config", self.base);
        if let Some(w) = &self.warehouse {
            url.push_str(&format!("?warehouse={}", enc_q(w)));
        }
        let r = self
            .send_retry("iceberg catalog config", reqwest::Method::GET, url, None, &[])
            .await?;
        let v = Self::body_ok(r, "config").await?;
        let cfg_str = |key: &str| -> Option<String> {
            v["overrides"][key]
                .as_str()
                .or_else(|| v["defaults"][key].as_str())
                .map(str::to_string)
        };
        self.prefix = cfg_str("prefix")
            .unwrap_or_default()
            .trim_matches('/')
            .to_string();
        if let Some(sep) = cfg_str("namespace-separator").filter(|s| !s.is_empty()) {
            self.ns_sep = sep;
        }
        self.config_region = cfg_str("client.region").or_else(|| cfg_str("s3.region"));
        self.config_s3_endpoint = cfg_str("s3.endpoint");
        if self.gcp_project.is_none() {
            self.gcp_project = cfg_str("header.x-goog-user-project");
        }
        Ok(())
    }

    fn is_glue_sigv4(&self) -> bool {
        matches!(
            &self.auth,
            CatalogAuth::SigV4 { service, .. } if service.eq_ignore_ascii_case("glue")
        )
    }

    fn is_s3_tables_warehouse(&self) -> bool {
        self.warehouse.as_deref().is_some_and(|w| {
            let wl = w.to_ascii_lowercase();
            wl.contains(":s3tables:") || wl.contains("s3tablescatalog")
        })
    }

    pub(crate) fn is_aws_glue_datacatalog(&self) -> bool {
        self.aws_glue_host && !self.is_s3_tables_warehouse()
    }

    fn effective_base_location(&self) -> Option<String> {
        self.base_location
            .clone()
            .or_else(|| self.ns_location.lock().expect("iceberg ns_location").clone())
    }

    fn harvest_ns_location(&self, text: &str) {
        if self.base_location.is_some() {
            return;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(text) else {
            return;
        };
        let Some(loc) = v
            .get("properties")
            .and_then(|p| p.get("location"))
            .and_then(|s| s.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return;
        };
        if split_storage_uri(loc).is_ok() {
            *self.ns_location.lock().expect("iceberg ns_location") =
                Some(loc.trim_end_matches('/').to_string());
        }
    }

    fn missing_glue_location_err(&self, table: &str, detail: Option<&str>) -> Error {
        let suffix = match detail {
            Some(d) if !d.is_empty() => format!(" (catalog replied: {d})"),
            _ => String::new(),
        };
        Error::InvalidInput(format!(
            "iceberg table '{table}' requires a storage location on AWS Glue Iceberg REST — \
             add '&location=s3://<bucket>/<prefix>' to the iceberg:// destination URL \
             (or set a default Location URI on Glue database '{}'){suffix}",
            self.namespace_display()
        ))
    }

    /// Pre-flight check for `log_based` bootstrap on real AWS Glue Data Catalog:
    /// verifies that either `?location=` or the existing Glue database's
    /// `properties.location` provides a storage location BEFORE creating any
    /// source replication slot or publication.
    pub(crate) async fn preflight_glue_location(&self, first_missing_table: &str) -> Result<()> {
        if !self.is_aws_glue_datacatalog() || self.effective_base_location().is_some() {
            return Ok(());
        }
        let get = self
            .send_retry(
                "iceberg catalog",
                reqwest::Method::GET,
                self.v1(&format!("namespaces/{}", self.namespace_path())),
                None,
                &[],
            )
            .await?;
        if get.status().is_success() {
            if let Ok(text) = get.text().await {
                self.harvest_ns_location(&text);
            }
        }
        if self.effective_base_location().is_none() {
            return Err(self.missing_glue_location_err(first_missing_table, None));
        }
        Ok(())
    }

    async fn ensure_namespace(&self) -> Result<()> {
        let get = self
            .send_retry(
                "iceberg catalog",
                reqwest::Method::GET,
                self.v1(&format!("namespaces/{}", self.namespace_path())),
                None,
                &[],
            )
            .await?;
        if get.status().is_success() {
            if let Ok(text) = get.text().await {
                self.harvest_ns_location(&text);
            }
            return Ok(());
        }
        // Create missing levels top-down for multi-level namespaces (e.g. BigLake/Polaris).
        for depth in 1..=self.namespace.len() {
            let levels = &self.namespace[..depth];
            let props = if depth == self.namespace.len() {
                if let Some(loc) = &self.base_location {
                    serde_json::json!({"location": loc})
                } else {
                    serde_json::json!({})
                }
            } else {
                serde_json::json!({})
            };
            let body = serde_json::json!({"namespace": levels, "properties": props});
            let r = self
                .send_retry(
                    "iceberg catalog",
                    reqwest::Method::POST,
                    self.v1("namespaces"),
                    Some(&body),
                    &[],
                )
                .await?;
            // 409 = already exists or raced another creator; success for "ensure".
            if r.status().as_u16() == 409 {
                if depth == self.namespace.len() && self.base_location.is_none() {
                    if let Ok(g2) = self
                        .send_retry(
                            "iceberg catalog",
                            reqwest::Method::GET,
                            self.v1(&format!("namespaces/{}", self.namespace_path())),
                            None,
                            &[],
                        )
                        .await
                    {
                        if g2.status().is_success() {
                            if let Ok(text) = g2.text().await {
                                self.harvest_ns_location(&text);
                            }
                        }
                    }
                }
            } else if !r.status().is_success() {
                Self::body_ok(r, "create namespace").await?;
            }
        }
        Ok(())
    }

    /// `None` when the table doesn't exist. Returns `TableMetadata` + vended
    /// `config` / `storage-credentials` when the catalog provides them.
    async fn load_table(&self, table: &str) -> Result<Option<LoadedTable>> {
        let r = self
            .send_retry(
                "iceberg catalog",
                reqwest::Method::GET,
                self.v1(&format!(
                    "namespaces/{}/tables/{}",
                    self.namespace_path(),
                    enc_q(table)
                )),
                None,
                self.delegation_headers(),
            )
            .await?;
        if r.status().as_u16() == 404 {
            return Ok(None);
        }
        if r.status().is_success() {
            let bytes = r.bytes().await.map_err(|e| {
                Error::Transfer(format!("iceberg catalog load table: {}", crate::http::why(e)))
            })?;
            let parsed: TableRestResp = serde_json::from_slice(&bytes).map_err(|e| {
                Error::Transfer(format!("iceberg: table metadata didn't parse: {e}"))
            })?;
            return Ok(Some(LoadedTable {
                metadata: parsed.metadata,
                vended: VendedConfig {
                    config: parsed.config,
                    storage_credentials: parsed.storage_credentials,
                },
            }));
        }
        let v = Self::body_ok(r, "load table").await?;
        let parsed: TableRestResp = serde_json::from_value(v)
            .map_err(|e| Error::Transfer(format!("iceberg: table metadata didn't parse: {e}")))?;
        Ok(Some(LoadedTable {
            metadata: parsed.metadata,
            vended: VendedConfig {
                config: parsed.config,
                storage_credentials: parsed.storage_credentials,
            },
        }))
    }

    /// `DELETE …/tables/{t}` (no purge: the caller only drops a table that
    /// never had a snapshot, so it references no data).
    async fn drop_table(&self, table: &str) -> Result<()> {
        let r = self
            .send_retry(
                "iceberg catalog",
                reqwest::Method::DELETE,
                self.v1(&format!(
                    "namespaces/{}/tables/{}",
                    self.namespace_path(),
                    enc_q(table)
                )),
                None,
                &[],
            )
            .await?;
        if r.status().is_success() || r.status().as_u16() == 404 {
            Ok(())
        } else {
            Self::body_ok(r, "drop table").await.map(|_| ())
        }
    }

    async fn create_table(
        &self,
        table: &str,
        schema: &Schema,
        epoch_lease: Option<&crate::ice_marker::EpochLease>,
    ) -> Result<CreateTableOutcome> {
        let base_loc = self.effective_base_location();
        if base_loc.is_none() && self.is_aws_glue_datacatalog() {
            return Err(self.missing_glue_location_err(table, None));
        }
        let mut props = serde_json::json!({
            "write.parquet.compression-codec": "snappy",
            "created-by": "apitap",
            // Never the catalog's default: apitap writes v2 manifests and
            // snapshots, which a v3 table would reject or mis-take (P2).
            "format-version": "2",
        });
        if let Some(lease) = epoch_lease {
            props[crate::ice_marker::EPOCH_PROP_KEY] =
                serde_json::Value::String(lease.to_prop_value());
        }
        let mut body = serde_json::json!({
            "name": table,
            "schema": serde_json::to_value(schema)
                .map_err(|e| Error::Transfer(format!("iceberg: schema serialize: {e}")))?,
            "stage-create": false,
            "properties": props,
        });
        if let Some(base) = &base_loc {
            body["location"] =
                serde_json::Value::String(format!("{}/{}", base.trim_end_matches('/'), table));
        }
        let r = self
            .send_retry(
                "iceberg catalog",
                reqwest::Method::POST,
                self.v1(&format!("namespaces/{}/tables", self.namespace_path())),
                Some(&body),
                self.delegation_headers(),
            )
            .await?;
        if r.status().as_u16() == 409 {
            // Raced another creator — caller inspects `apitap.epoch` and fences or aborts.
            let loaded = self.load_table(table).await?.ok_or_else(|| {
                Error::Transfer("iceberg: create raced but table then vanished".into())
            })?;
            return Ok(CreateTableOutcome::AlreadyExists(loaded));
        }
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        if !status.is_success() {
            let excerpt = super::char_excerpt(&text, 500);
            if status.as_u16() == 400 && base_loc.is_none() && !self.is_s3_tables_warehouse() {
                let tl = text.to_ascii_lowercase();
                if (self.is_glue_sigv4() && tl.contains("location"))
                    || tl.contains("location information cannot be null")
                {
                    return Err(self.missing_glue_location_err(
                        table,
                        Some(&format!("{status} {excerpt}")),
                    ));
                }
            }
            return Err(Error::Transfer(format!(
                "iceberg catalog create table: {status} {excerpt}"
            )));
        }
        let v: serde_json::Value = serde_json::from_str(&text)
            .map_err(|e| Error::Transfer(format!("iceberg catalog create table: bad JSON: {e}")))?;
        let parsed: TableRestResp = serde_json::from_value(v)
            .map_err(|e| Error::Transfer(format!("iceberg: created metadata didn't parse: {e}")))?;
        Ok(CreateTableOutcome::Created(LoadedTable {
            metadata: parsed.metadata,
            vended: VendedConfig {
                config: parsed.config,
                storage_credentials: parsed.storage_credentials,
            },
        }))
    }

    /// One optimistic-concurrency commit attempt. The three outcomes the
    /// caller must tell apart are `Done`, `Conflict` (someone else committed
    /// first — reload and retry) and `Unknown` (a 5xx, 408, 429, or a
    /// transport error after the POST was sent: the request may or may not
    /// have landed). A definite 4xx comes back as `Err` (system review
    /// 2026-10-07, H1).
    async fn commit_table(
        &self,
        table: &str,
        requirements: &[TableRequirement],
        updates: &[TableUpdate],
    ) -> Result<CommitTry> {
        Ok(match self.commit_table_meta(table, requirements, updates).await? {
            CommitTryMeta::Done(_) => CommitTry::Done,
            CommitTryMeta::Conflict => CommitTry::Conflict,
            CommitTryMeta::Unknown(e) => CommitTry::Unknown(e),
        })
    }

    async fn commit_table_meta(
        &self,
        table: &str,
        requirements: &[TableRequirement],
        updates: &[TableUpdate],
    ) -> Result<CommitTryMeta> {
        match self
            .commit_table_meta_status(table, requirements, updates)
            .await?
        {
            CommitTryMetaStatus::Done(meta) => Ok(CommitTryMeta::Done(meta)),
            CommitTryMetaStatus::Conflict => Ok(CommitTryMeta::Conflict),
            CommitTryMetaStatus::Unknown { err, .. } => Ok(CommitTryMeta::Unknown(err)),
            CommitTryMetaStatus::Rejected { err, .. } => Err(err),
        }
    }

    async fn commit_table_meta_status(
        &self,
        table: &str,
        requirements: &[TableRequirement],
        updates: &[TableUpdate],
    ) -> Result<CommitTryMetaStatus> {
        #[derive(serde::Serialize)]
        struct CommitIdent<'a> {
            namespace: &'a [String],
            name: &'a str,
        }
        #[derive(serde::Serialize)]
        struct CommitTableReq<'a> {
            identifier: CommitIdent<'a>,
            requirements: &'a [TableRequirement],
            updates: &'a [TableUpdate],
        }
        #[derive(serde::Deserialize)]
        struct CommitTableResp {
            metadata: TableMetadata,
        }
        let body = serde_json::to_value(CommitTableReq {
            identifier: CommitIdent {
                namespace: &self.namespace,
                name: table,
            },
            requirements,
            updates,
        })
        .map_err(|e| Error::Transfer(format!("iceberg commit serialize: {e}")))?;
        let req = self
            .build_req(
                reqwest::Method::POST,
                self.v1(&format!(
                    "namespaces/{}/tables/{}",
                    self.namespace_path(),
                    enc_q(table)
                )),
                Some(&body),
                &[],
            )
            .await?;
        let r = match req.send().await {
            Ok(r) => r,
            // A transport error after the POST was sent is the ambiguous
            // case: the request may have been applied. The caller settles it
            // against the table's own metadata, never by assuming failure.
            Err(e) => {
                return Ok(CommitTryMetaStatus::Unknown {
                    status: None,
                    err: Error::Transfer(format!("iceberg commit: {e}")),
                })
            }
        };
        let status = r.status().as_u16();
        match commit_status_class(status) {
            // A 2xx IS done (P0-5): harvest the returned TableMetadata when
            // present so consecutive CDC windows skip a redundant GET; an
            // empty/truncated 2xx body still succeeds with `None`.
            CommitClass::Done => {
                let meta = r
                    .bytes()
                    .await
                    .ok()
                    .and_then(|b| serde_json::from_slice::<CommitTableResp>(&b).ok())
                    .map(|resp| resp.metadata);
                Ok(CommitTryMetaStatus::Done(meta))
            }
            CommitClass::Conflict => Ok(CommitTryMetaStatus::Conflict),
            CommitClass::Unknown => Ok(CommitTryMetaStatus::Unknown {
                status: Some(status),
                err: Self::body_ok(r, "commit").await.unwrap_err(),
            }),
            CommitClass::Failed => match Self::body_ok(r, "commit").await {
                Ok(_) => Ok(CommitTryMetaStatus::Done(None)),
                Err(err) => Ok(CommitTryMetaStatus::Rejected { status, err }),
            },
        }
    }
}

/// How a whole commit run ended. `Unknown` is NOT `Err`: the caller must
/// not sweep under it — the catalog might have landed the snapshot, and
/// deleting files a committed snapshot references corrupts the table. The
/// caller surfaces the error (a re-run settles it) and keeps its orphans
/// (review P0-5).
enum CommitEnd {
    Done,
    Unknown(Error),
}

enum CdcCommitEnd {
    Done(Option<TableMetadata>),
    Unknown(Error),
}

/// What one commit attempt told us.
enum CommitTry {
    Done,
    Conflict,
    /// The request may or may not have landed; the client-chosen snapshot id
    /// decides (see `snapshot_landed`).
    Unknown(Error),
}

enum CommitTryMeta {
    Done(Option<TableMetadata>),
    Conflict,
    Unknown(Error),
}

enum CommitTryMetaStatus {
    Done(Option<TableMetadata>),
    Conflict,
    Unknown { status: Option<u16>, err: Error },
    Rejected { status: u16, err: Error },
}

/// HTTP status → attempt class. Pure, so the ambiguous/definite split is
/// unit-testable: a 5xx/408/429 is `Unknown` (retryable and never a reason to
/// sweep), a 4xx that is not a concurrency conflict is a definite rejection.
#[derive(Debug, PartialEq, Eq)]
enum CommitClass {
    Done,
    Conflict,
    Unknown,
    Failed,
}

fn commit_status_class(status: u16) -> CommitClass {
    if (200..300).contains(&status) {
        CommitClass::Done
    } else if matches!(status, 409 | 412) {
        CommitClass::Conflict
    } else if (500..600).contains(&status) || matches!(status, 408 | 429) {
        CommitClass::Unknown
    } else {
        CommitClass::Failed
    }
}

/// The one rule an ambiguous commit is judged by: the snapshot id is chosen by
/// THIS client (`fresh_snapshot_id`), so the table's own metadata answers
/// whether the commit landed. An ambiguous failure that nevertheless left a
/// snapshot must be treated as success — the failure path sweeps the run's
/// data files, and deleting files a committed snapshot references corrupts
/// the table (system review 2026-10-07, H1).
fn snapshot_landed(meta: &TableMetadata, snapshot_id: i64) -> bool {
    meta.snapshots().any(|s| s.snapshot_id() == snapshot_id)
}

fn enc_q(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

// ============================================================================
// Type mapping + schema checks
// ============================================================================

/// The Iceberg type each [`Delivered`] lands as. Must stay in lockstep with
/// `parquet_field` — Iceberg readers resolve parquet columns BY FIELD ID and
/// then trust this declared type.
fn ice_type(d: &Delivered) -> IceType {
    match d {
        Delivered::Int { .. } => IceType::Primitive(PrimitiveType::Long),
        Delivered::Float32 => IceType::Primitive(PrimitiveType::Float),
        Delivered::Float64 => IceType::Primitive(PrimitiveType::Double),
        Delivered::Bool => IceType::Primitive(PrimitiveType::Boolean),
        Delivered::Decimal { p, s } => {
            let (precision, scale) = crate::wire::bqparquet::decimal_ps(*p, *s);
            IceType::Primitive(PrimitiveType::Decimal { precision, scale })
        }
        Delivered::Date => IceType::Primitive(PrimitiveType::Date),
        Delivered::DateTime { utc: true } => IceType::Primitive(PrimitiveType::Timestamptz),
        Delivered::DateTime { utc: false } => IceType::Primitive(PrimitiveType::Timestamp),
        // Parquet writes uuid/json as UTF-8 strings — declare what the bytes are.
        Delivered::Uuid | Delivered::Json | Delivered::Text => {
            IceType::Primitive(PrimitiveType::String)
        }
        Delivered::Bytes => IceType::Primitive(PrimitiveType::Binary),
    }
}

fn build_schema(names: &[String], delivered: &[Delivered]) -> Result<Schema> {
    let fields: Vec<_> = names
        .iter()
        .zip(delivered.iter())
        .enumerate()
        .map(|(i, (n, d))| Arc::new(NestedField::optional(i as i32 + 1, n, ice_type(d))))
        .collect();
    Schema::builder()
        .with_schema_id(0)
        .with_fields(fields)
        .build()
        .map_err(|e| Error::Transfer(format!("iceberg schema: {e}")))
}

/// Iceberg v2 spec safe type promotion rules:
/// - `int -> long`
/// - `float -> double`
/// - `decimal(P1, S) -> decimal(P2, S)` where `P2 > P1` (same scale)
fn is_safe_iceberg_widening(from: &IceType, to: &IceType) -> bool {
    matches!(
        (from, to),
        (
            IceType::Primitive(PrimitiveType::Int),
            IceType::Primitive(PrimitiveType::Long)
        ) | (
            IceType::Primitive(PrimitiveType::Float),
            IceType::Primitive(PrimitiveType::Double)
        )
    ) || matches!(
        (from, to),
        (
            IceType::Primitive(PrimitiveType::Decimal {
                precision: p1,
                scale: s1
            }),
            IceType::Primitive(PrimitiveType::Decimal {
                precision: p2,
                scale: s2
            })
        ) if s1 == s2 && p2 > p1
    )
}

enum SchemaPlan {
    Conforms {
        ids: Vec<i32>,
        required: Vec<bool>,
    },
    Evolve {
        new_schema: Schema,
        ids: Vec<i32>,
        required: Vec<bool>,
    },
}

/// Compare the existing Iceberg table schema against the incoming source
/// `(names, delivered)`. Handles:
/// - exact match (`SchemaPlan::Conforms`),
/// - `ADD COLUMN` (assigning monotonic `field_id > max(last_column_id, all schema ids)`),
/// - `DROP COLUMN` (omitting dropped columns from the new schema while never
///   decreasing `last_column_id`, so re-adding a dropped name gets a fresh `field_id`),
/// - safe Iceberg v2 type widening (`Int -> Long`, `Float -> Double`,
///   `Decimal(p1, s) -> Decimal(p2, s)` for `p2 > p1`).
/// Incompatible type drift (e.g., `Long -> String`, scale change, decimal
/// precision shrink) is refused loudly as `"schema drift"`.
fn plan_schema_evolution(
    meta: &TableMetadata,
    names: &[String],
    delivered: &[Delivered],
) -> Result<SchemaPlan> {
    let cur_schema = meta.current_schema();
    let theirs = cur_schema.as_struct().fields();
    let mut max_id = meta.last_column_id();
    for s in meta.schemas_iter() {
        max_id = max_id.max(s.highest_field_id());
    }
    let mut next_id = max_id + 1;
    let new_schema_id = meta
        .schemas_iter()
        .map(|s| s.schema_id())
        .max()
        .unwrap_or(0)
        + 1;

    let mut ids = Vec::with_capacity(names.len());
    let mut required = Vec::with_capacity(names.len());
    let mut new_fields = Vec::with_capacity(names.len());
    let mut changed = false;

    for (n, d) in names.iter().zip(delivered.iter()) {
        let want = ice_type(d);
        if let Some(f) = theirs.iter().find(|f| &f.name == n) {
            if f.field_type.as_ref() == &want {
                ids.push(f.id);
                required.push(f.required);
                new_fields.push(f.clone());
            } else if is_safe_iceberg_widening(f.field_type.as_ref(), &want) {
                changed = true;
                ids.push(f.id);
                required.push(f.required);
                let widened = if f.required {
                    NestedField::required(f.id, &f.name, want)
                } else {
                    NestedField::optional(f.id, &f.name, want)
                };
                new_fields.push(Arc::new(widened));
            } else {
                return Err(Error::InvalidInput(format!(
                    "iceberg: column '{n}' is {} in the destination but the source delivers {} — \
                     schema drift; drop the table or align it",
                    f.field_type, want
                )));
            }
        } else {
            changed = true;
            let id = next_id;
            next_id += 1;
            ids.push(id);
            required.push(false);
            new_fields.push(Arc::new(NestedField::optional(id, n, want)));
        }
    }

    if theirs.iter().any(|f| !names.iter().any(|n| n == &f.name)) {
        changed = true;
    }

    if !changed {
        return Ok(SchemaPlan::Conforms { ids, required });
    }

    let new_schema = Schema::builder()
        .with_schema_id(new_schema_id)
        .with_fields(new_fields)
        .build()
        .map_err(|e| Error::Transfer(format!("iceberg evolved schema: {e}")))?;
    Ok(SchemaPlan::Evolve {
        new_schema,
        ids,
        required,
    })
}

/// Ensure `loaded` conforms to `(names, delivered)`, committing an atomic
/// Iceberg REST schema evolution (`AddSchema` + `SetCurrentSchema(-1)`) with
/// optimistic concurrency retry whenever safe evolution is required.
/// Returns `(updated_loaded, field_ids, field_required, evolved)`.
async fn evolve_or_conform_table(
    conn: &IcebergConn,
    table: &str,
    mut loaded: LoadedTable,
    names: &[String],
    delivered: &[Delivered],
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
) -> Result<(LoadedTable, Vec<i32>, Vec<bool>, bool)> {
    for attempt in 0..3u32 {
        if let Some(lease) = epoch_lease {
            crate::ice_marker::check_epoch_props(loaded.metadata.properties(), lease)?;
        }
        match plan_schema_evolution(&loaded.metadata, names, delivered)? {
            SchemaPlan::Conforms { ids, required } => {
                return Ok((loaded, ids, required, attempt > 0));
            }
            SchemaPlan::Evolve {
                new_schema,
                ids,
                required,
            } => {
                let mut reqs = vec![
                    TableRequirement::UuidMatch {
                        uuid: loaded.metadata.uuid(),
                    },
                    TableRequirement::CurrentSchemaIdMatch {
                        current_schema_id: loaded.metadata.current_schema_id(),
                    },
                ];
                if epoch_lease.is_some() {
                    reqs.push(TableRequirement::RefSnapshotIdMatch {
                        r#ref: MAIN_BRANCH.to_string(),
                        snapshot_id: loaded.metadata.current_snapshot_id(),
                    });
                }
                let updates = vec![
                    TableUpdate::AddSchema { schema: new_schema },
                    TableUpdate::SetCurrentSchema { schema_id: -1 },
                ];
                match conn.commit_table_meta(table, &reqs, &updates).await? {
                    CommitTryMeta::Done(Some(new_meta)) => {
                        loaded.metadata = new_meta;
                        return Ok((loaded, ids, required, true));
                    }
                    CommitTryMeta::Done(None) => {
                        let fresh = conn.load_table(table).await?.ok_or_else(|| {
                            Error::Transfer(format!(
                                "iceberg: table '{table}' vanished after schema evolution"
                            ))
                        })?;
                        if let Some(lease) = epoch_lease {
                            crate::ice_marker::check_epoch_props(
                                fresh.metadata.properties(),
                                lease,
                            )?;
                        }
                        loaded = fresh;
                        return Ok((loaded, ids, required, true));
                    }
                    CommitTryMeta::Conflict => {
                        loaded = conn.load_table(table).await?.ok_or_else(|| {
                            Error::Transfer(format!(
                                "iceberg: table '{table}' vanished during schema evolution"
                            ))
                        })?;
                        if let Some(lease) = epoch_lease {
                            crate::ice_marker::check_epoch_props(
                                loaded.metadata.properties(),
                                lease,
                            )?;
                        }
                        continue;
                    }
                    CommitTryMeta::Unknown(e) => {
                        let fresh = conn.load_table(table).await?.ok_or_else(|| {
                            Error::Transfer(format!(
                                "iceberg: table '{table}' vanished after ambiguous schema evolution"
                            ))
                        })?;
                        if let Some(lease) = epoch_lease {
                            crate::ice_marker::check_epoch_props(
                                fresh.metadata.properties(),
                                lease,
                            )?;
                        }
                        loaded = fresh;
                        if matches!(
                            plan_schema_evolution(&loaded.metadata, names, delivered)?,
                            SchemaPlan::Conforms { .. }
                        ) {
                            let SchemaPlan::Conforms { ids, required } =
                                plan_schema_evolution(&loaded.metadata, names, delivered)?
                            else {
                                unreachable!()
                            };
                            return Ok((loaded, ids, required, true));
                        }
                        if attempt == 2 {
                            return Err(e);
                        }
                        tokio::time::sleep(std::time::Duration::from_millis(200u64 << attempt))
                            .await;
                    }
                }
            }
        }
    }
    Err(Error::Transfer(format!(
        "iceberg: schema evolution on '{table}' conflicted 3 times — re-run"
    )))
}

/// Populate Iceberg v2 manifest column statistics (`value_counts`,
/// `null_value_counts`, `nan_value_counts`, `lower_bounds`, `upper_bounds`)
/// on a `DataFileBuilder` from the encoder's O(ncols) `FileColStats`.
fn apply_col_stats_to_datafile(
    b: &mut DataFileBuilder,
    field_ids: &[i32],
    delivered: &[Delivered],
    stats: &[FileColStats],
) {
    if stats.len() != field_ids.len() || stats.len() != delivered.len() {
        return;
    }
    let mut value_counts = HashMap::with_capacity(stats.len());
    let mut null_value_counts = HashMap::with_capacity(stats.len());
    let mut nan_value_counts = HashMap::new();
    let mut lower_bounds = HashMap::with_capacity(stats.len());
    let mut upper_bounds = HashMap::with_capacity(stats.len());

    for ((&fid, d), st) in field_ids.iter().zip(delivered.iter()).zip(stats.iter()) {
        value_counts.insert(fid, st.value_count);
        null_value_counts.insert(fid, st.null_count);
        if let Some(nans) = st.nan_count {
            nan_value_counts.insert(fid, nans);
        }
        let Some(mm) = &st.min_max else {
            continue;
        };
        match (mm, d) {
            (ColMinMax::Bool(lo, hi), _) => {
                lower_bounds.insert(fid, Datum::bool(*lo));
                upper_bounds.insert(fid, Datum::bool(*hi));
            }
            (ColMinMax::I32(lo, hi), Delivered::Date) => {
                lower_bounds.insert(fid, Datum::date(*lo));
                upper_bounds.insert(fid, Datum::date(*hi));
            }
            (ColMinMax::I32(lo, hi), _) => {
                lower_bounds.insert(fid, Datum::int(*lo));
                upper_bounds.insert(fid, Datum::int(*hi));
            }
            (ColMinMax::I64(lo, hi), Delivered::DateTime { utc: true }) => {
                lower_bounds.insert(fid, Datum::timestamptz_micros(*lo));
                upper_bounds.insert(fid, Datum::timestamptz_micros(*hi));
            }
            (ColMinMax::I64(lo, hi), Delivered::DateTime { utc: false }) => {
                lower_bounds.insert(fid, Datum::timestamp_micros(*lo));
                upper_bounds.insert(fid, Datum::timestamp_micros(*hi));
            }
            (ColMinMax::I64(lo, hi), _) => {
                lower_bounds.insert(fid, Datum::long(*lo));
                upper_bounds.insert(fid, Datum::long(*hi));
            }
            (ColMinMax::F32(lo, hi), _) => {
                if !lo.is_nan() && !hi.is_nan() {
                    lower_bounds.insert(fid, Datum::float(*lo));
                    upper_bounds.insert(fid, Datum::float(*hi));
                }
            }
            (ColMinMax::F64(lo, hi), _) => {
                if !lo.is_nan() && !hi.is_nan() {
                    lower_bounds.insert(fid, Datum::double(*lo));
                    upper_bounds.insert(fid, Datum::double(*hi));
                }
            }
            (
                ColMinMax::Dec128 {
                    min,
                    max,
                    precision,
                    scale,
                },
                _,
            ) => {
                let pt = PrimitiveType::Decimal {
                    precision: *precision,
                    scale: *scale,
                };
                if let (Ok(lo_d), Ok(hi_d)) = (
                    Datum::try_from_bytes(&min.to_be_bytes(), pt.clone()),
                    Datum::try_from_bytes(&max.to_be_bytes(), pt),
                ) {
                    lower_bounds.insert(fid, lo_d);
                    upper_bounds.insert(fid, hi_d);
                }
            }
            (ColMinMax::Utf8 { min, max }, _) => {
                lower_bounds.insert(fid, Datum::string(min.as_str()));
                if let Some(hi) = max {
                    upper_bounds.insert(fid, Datum::string(hi.as_str()));
                }
            }
            (ColMinMax::Binary { min, max }, _) => {
                lower_bounds.insert(fid, Datum::binary(min.clone()));
                if let Some(hi) = max {
                    upper_bounds.insert(fid, Datum::binary(hi.clone()));
                }
            }
        }
    }

    b.value_counts(value_counts)
        .null_value_counts(null_value_counts)
        .nan_value_counts(nan_value_counts)
        .lower_bounds(lower_bounds)
        .upper_bounds(upper_bounds);
}

/// Existing table: verify it matches what we deliver and return the table's
/// own field id for each of OUR columns, in our column order — parquet field
/// ids must be the TABLE's ids, whoever created it.
/// The destination's field id for each source column, and whether the
/// table declares that field REQUIRED (a foreign-written table can; the
/// tables apitap creates never do). The encoder refuses a NULL there (N27).
fn conform_ids(
    meta: &TableMetadata,
    names: &[String],
    delivered: &[Delivered],
) -> Result<(Vec<i32>, Vec<bool>)> {
    let schema = meta.current_schema();
    let theirs = schema.as_struct().fields();
    if theirs.len() != names.len() {
        return Err(Error::InvalidInput(format!(
            "iceberg: destination table has {} columns, the source delivers {} — \
             run once with mode='replace' after dropping the table, or align the schema",
            theirs.len(),
            names.len()
        )));
    }
    let mut ids = Vec::with_capacity(names.len());
    let mut required = Vec::with_capacity(names.len());
    for (n, d) in names.iter().zip(delivered.iter()) {
        let f = theirs.iter().find(|f| &f.name == n).ok_or_else(|| {
            Error::InvalidInput(format!(
                "iceberg: destination table has no column '{n}' — schema drift; \
                 drop the table or align it"
            ))
        })?;
        let want = ice_type(d);
        if f.field_type.as_ref() != &want {
            return Err(Error::InvalidInput(format!(
                "iceberg: column '{n}' is {} in the destination but the source delivers {} — \
                 schema drift; drop the table or align it",
                f.field_type, want
            )));
        }
        ids.push(f.id);
        required.push(f.required);
    }
    Ok((ids, required))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StorageScheme {
    S3,
    Gcs,
}

/// `s3://` / `s3a://` / `s3n://` / `gs://` / `gcs://` → (scheme, bucket, key-without-leading-slash).
fn split_storage_uri(uri: &str) -> Result<(StorageScheme, String, String)> {
    let (scheme, rest) = if let Some(r) = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
        .or_else(|| uri.strip_prefix("s3n://"))
    {
        (StorageScheme::S3, r)
    } else if let Some(r) = uri
        .strip_prefix("gs://")
        .or_else(|| uri.strip_prefix("gcs://"))
    {
        (StorageScheme::Gcs, r)
    } else {
        return Err(Error::InvalidInput(format!(
            "iceberg: table location '{uri}' isn't s3:// or gs:// — only S3-compatible \
             and Google Cloud Storage (GCS) backends are supported"
        )));
    };
    let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
    if bucket.is_empty() {
        return Err(Error::InvalidInput(format!(
            "iceberg: table location '{uri}' has an empty bucket name"
        )));
    }
    Ok((scheme, bucket.to_string(), key.trim_matches('/').to_string()))
}

/// Table-property prefix used by `IceGuard` on Amazon S3 Tables (where vended
/// S3 credentials deny `s3:DeleteObject`, so object-based claim markers cannot
/// be dropped after a run).
const RUN_CLAIM_PROP_PREFIX: &str = "apitap.run.";

/// Detect Amazon S3 Tables managed storage (direct `s3tables` REST endpoint,
/// AWS Glue federated `s3tablescatalog` warehouse, or S3 Tables' internal
/// `--table-s3` backing bucket suffix). On S3-Tables-managed storage, vended
/// S3 credentials deny `s3:DeleteObject` (`403 AccessDenied`) because AWS S3
/// Tables manages object GC internally.
fn is_s3_tables_managed(conn: &IcebergConn, bucket: &str) -> bool {
    let svc_is_s3t = matches!(
        &conn.auth,
        CatalogAuth::SigV4 { service, .. } if service.eq_ignore_ascii_case("s3tables")
    );
    let wh_is_s3t = conn.warehouse.as_deref().is_some_and(|w| {
        let wl = w.to_ascii_lowercase();
        wl.contains(":s3tables:") || wl.contains("s3tablescatalog")
    });
    svc_is_s3t || wh_is_s3t || bucket.ends_with("--table-s3")
}

/// Unified object-storage handle for an Iceberg table (`s3://` or `gs://`).
/// Static enum dispatch keeps the S3 hot path identical with zero vtable or
/// extra allocation overhead.
#[derive(Clone)]
pub(crate) enum IceStorage {
    S3 {
        conn: S3Conn,
        /// `false` on Amazon S3 Tables managed buckets, where vended creds deny
        /// `s3:DeleteObject` and S3 Tables' own maintenance GCs unreferenced files.
        delete_supported: bool,
    },
    Gcs(GcsConn),
}

impl IceStorage {
    pub(crate) async fn put_object(&self, key: &str, body: Vec<u8>) -> Result<()> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.put_object(key, body).await,
            IceStorage::Gcs(gcs) => gcs.simple_upload(key, body).await,
        }
    }

    pub(crate) async fn put_object_etag(
        &self,
        key: &str,
        body: Vec<u8>,
    ) -> Result<Option<String>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.put_object_etag(key, body).await,
            IceStorage::Gcs(gcs) => gcs.simple_upload_etag(key, body).await,
        }
    }

    pub(crate) async fn put_object_if_match(
        &self,
        key: &str,
        body: Vec<u8>,
        if_match: &str,
    ) -> Result<crate::ice_marker::ConditionalPut> {
        match self {
            IceStorage::S3 { conn: s3, .. } => {
                s3.put_object_if_match(key, body, if_match).await
            }
            IceStorage::Gcs(gcs) => {
                gcs.simple_upload_if_generation_match(key, body, if_match)
                    .await
            }
        }
    }

    pub(crate) async fn get_object_with_etag(
        &self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.get_object_with_etag(key).await,
            IceStorage::Gcs(gcs) => gcs.get_object_with_generation(key).await,
        }
    }

    pub(crate) async fn put_object_unsigned(&self, key: &str, body: Vec<u8>) -> Result<()> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.put_object_unsigned(key, body).await,
            IceStorage::Gcs(gcs) => gcs.simple_upload(key, body).await,
        }
    }

    pub(crate) async fn put_object_unsigned_recycle(
        &self,
        key: &str,
        body: Vec<u8>,
    ) -> Result<Vec<u8>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.put_object_unsigned_recycle(key, body).await,
            IceStorage::Gcs(gcs) => gcs.simple_upload_recycle(key, body).await,
        }
    }

    pub(crate) async fn get_object(&self, key: &str) -> Result<Vec<u8>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.get_object(key).await,
            IceStorage::Gcs(gcs) => gcs.get_object(key).await,
        }
    }

    pub(crate) async fn get_range(&self, key: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.get_range(key, start, len).await,
            IceStorage::Gcs(gcs) => gcs.get_range(key, start, len).await,
        }
    }

    pub(crate) async fn get_range_into_vec(
        &self,
        key: &str,
        start: u64,
        len: u64,
        mut buf: Vec<u8>,
    ) -> Result<Vec<u8>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.get_range_into_vec(key, start, len, buf).await,
            IceStorage::Gcs(gcs) => {
                let b = gcs.get_range_bytes(key, start, len).await?;
                buf.clear();
                buf.extend_from_slice(&b);
                Ok(buf)
            }
        }
    }

    pub(crate) async fn get_ranges_into_vecs(
        &self,
        reqs: &[(&str, u64, u64)],
        bufs: Vec<Vec<u8>>,
    ) -> Result<Vec<(Vec<u8>, usize)>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.get_ranges_into_vecs(reqs, bufs).await,
            IceStorage::Gcs(gcs) => {
                let mut out = Vec::with_capacity(reqs.len());
                for ((key, start, len), mut buf) in reqs.iter().zip(bufs.into_iter()) {
                    let b = gcs.get_range_bytes(key, *start, *len).await?;
                    let n = b.len();
                    if buf.len() < n {
                        buf.resize(n, 0);
                    }
                    buf[..n].copy_from_slice(&b);
                    out.push((buf, n));
                }
                Ok(out)
            }
        }
    }

    pub(crate) async fn get_range_bytes(
        &self,
        key: &str,
        start: u64,
        len: u64,
    ) -> Result<bytes::Bytes> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.get_range_bytes(key, start, len).await,
            IceStorage::Gcs(gcs) => gcs.get_range_bytes(key, start, len).await,
        }
    }

    pub(crate) async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        match self {
            IceStorage::S3 { conn: s3, .. } => s3.list(prefix).await,
            IceStorage::Gcs(gcs) => gcs.list(prefix).await,
        }
    }

    pub(crate) async fn delete(&self, key: &str) -> Result<()> {
        match self {
            IceStorage::S3 {
                delete_supported: false,
                ..
            } => Ok(()),
            IceStorage::S3 { conn: s3, .. } => s3.delete(key).await,
            IceStorage::Gcs(gcs) => gcs.delete(key).await,
        }
    }

    async fn abort_stale_uploads(&self, prefix: &str) {
        if let IceStorage::S3 {
            conn: s3,
            delete_supported: true,
        } = self
        {
            if let Ok(ups) = s3.list_multipart_uploads(prefix).await {
                for (k, id) in ups {
                    let _ = s3.abort_multipart(&k, &id).await;
                }
            }
        }
    }
}

struct DoneUpload {
    key: String,
    bytes: u64,
}

struct GcsMultipart {
    key: String,
    session: Option<String>,
    offset: u64,
    /// Unaligned remainder (< 256 KiB) carried between resumable chunks.
    tail: Vec<u8>,
}

impl GcsMultipart {
    fn lazy(key: String) -> Self {
        Self {
            key,
            session: None,
            offset: 0,
            tail: Vec::new(),
        }
    }

    async fn put_recycled(
        &mut self,
        gcs: &GcsConn,
        mut b: Vec<u8>,
        out: &crate::wire::bqparquet::SharedBuf,
    ) -> Result<()> {
        if b.is_empty() {
            out.give_back(b);
            return Ok(());
        }
        let total_avail = self.tail.len() + b.len();
        let aligned = (total_avail / GCS_UPLOAD_ALIGN) * GCS_UPLOAD_ALIGN;
        if aligned == 0 {
            self.tail.extend_from_slice(&b);
            b.clear();
            out.give_back(b);
            return Ok(());
        }
        if self.session.is_none() {
            self.session = Some(gcs.begin_resumable(&self.key).await?);
        }
        let session = self.session.as_deref().expect("resumable session");
        let chunk = if self.tail.is_empty() && aligned == b.len() {
            std::mem::take(&mut b)
        } else {
            let take_from_b = aligned - self.tail.len();
            let mut c = Vec::with_capacity(aligned);
            c.extend_from_slice(&self.tail);
            c.extend_from_slice(&b[..take_from_b]);
            self.tail.clear();
            self.tail.extend_from_slice(&b[take_from_b..]);
            b.clear();
            out.give_back(b);
            c
        };
        gcs.put_chunk(session, self.offset, chunk, None, None)
            .await?;
        self.offset += aligned as u64;
        Ok(())
    }

    async fn complete(mut self, gcs: &GcsConn, tail_bytes: Vec<u8>) -> Result<DoneUpload> {
        let last = if self.tail.is_empty() {
            tail_bytes
        } else {
            self.tail.extend_from_slice(&tail_bytes);
            std::mem::take(&mut self.tail)
        };
        match self.session {
            None => {
                let bytes = last.len() as u64;
                gcs.simple_upload(&self.key, last).await?;
                Ok(DoneUpload {
                    key: self.key,
                    bytes,
                })
            }
            Some(session) => {
                let total = self.offset + last.len() as u64;
                gcs.put_chunk(&session, self.offset, last, Some(total), None)
                    .await?;
                Ok(DoneUpload {
                    key: self.key,
                    bytes: total,
                })
            }
        }
    }

    async fn abort(&self, gcs: &GcsConn) {
        if let Some(session) = &self.session {
            gcs.cancel(session).await;
        }
    }
}

enum IceMultipart {
    S3(Multipart),
    Gcs(GcsMultipart),
}

impl IceMultipart {
    fn lazy(store: &IceStorage, key: String) -> Self {
        match store {
            IceStorage::S3 { .. } => IceMultipart::S3(Multipart::lazy(key)),
            IceStorage::Gcs(_) => IceMultipart::Gcs(GcsMultipart::lazy(key)),
        }
    }

    fn key(&self) -> &str {
        match self {
            IceMultipart::S3(mp) => &mp.key,
            IceMultipart::Gcs(gm) => &gm.key,
        }
    }

    async fn put_recycled_with_crc32(
        &mut self,
        store: &IceStorage,
        b: Vec<u8>,
        crc: String,
        out: &crate::wire::bqparquet::SharedBuf,
    ) -> Result<()> {
        match (self, store) {
            (IceMultipart::S3(mp), IceStorage::S3 { conn: s3, .. }) => {
                mp.put_recycled_with_crc32(s3, b, crc, out).await
            }
            (IceMultipart::Gcs(gm), IceStorage::Gcs(gcs)) => gm.put_recycled(gcs, b, out).await,
            _ => unreachable!("IceMultipart variant matches IceStorage variant"),
        }
    }

    async fn complete_with_crc32(
        self,
        store: &IceStorage,
        tail: Vec<u8>,
        crc: String,
    ) -> Result<DoneUpload> {
        match (self, store) {
            (IceMultipart::S3(mp), IceStorage::S3 { conn: s3, .. }) => {
                let d = mp.complete_with_crc32(s3, tail, crc).await?;
                Ok(DoneUpload {
                    key: d.key,
                    bytes: d.bytes,
                })
            }
            (IceMultipart::Gcs(gm), IceStorage::Gcs(gcs)) => gm.complete(gcs, tail).await,
            _ => unreachable!("IceMultipart variant matches IceStorage variant"),
        }
    }

    async fn complete(self, store: &IceStorage, tail: Vec<u8>) -> Result<DoneUpload> {
        match (self, store) {
            (IceMultipart::S3(mp), IceStorage::S3 { conn: s3, .. }) => {
                let d = mp.complete(s3, tail).await?;
                Ok(DoneUpload {
                    key: d.key,
                    bytes: d.bytes,
                })
            }
            (IceMultipart::Gcs(gm), IceStorage::Gcs(gcs)) => gm.complete(gcs, tail).await,
            _ => unreachable!("IceMultipart variant matches IceStorage variant"),
        }
    }

    async fn abort(&self, store: &IceStorage) {
        match (self, store) {
            (IceMultipart::S3(mp), IceStorage::S3 { conn: s3, .. }) => mp.abort(s3).await,
            (IceMultipart::Gcs(gm), IceStorage::Gcs(gcs)) => gm.abort(gcs).await,
            _ => unreachable!("IceMultipart variant matches IceStorage variant"),
        }
    }
}

// ============================================================================
// The sink
// ============================================================================

/// The guard's view of an Iceberg table: its claim markers, spelled.
///
/// # Why this sink needs the check but not the rename half of the fix
///
/// The defect this pattern exists for — two runs sharing one staging
/// object, so B's `prepare` drops what A is streaming into and A's
/// `finalize` publishes B's empty replacement — cannot happen here, and it
/// is worth being precise about why, because "already safe" was very
/// nearly the whole answer:
///
/// * Every object a run PUTs (data files, manifests, manifest lists) is
///   already keyed by its own `run_id`, a per-`bind` uuid. Two runs
///   never write the same key, and nothing here drops anything on the way
///   in.
/// * The publish is a catalog compare-and-swap: the commit carries
///   `assert-table-uuid` and `assert-ref-snapshot-id`, so a run can only
///   move `main` from the snapshot it actually read. Losing that race is a
///   409/412, and the loop reloads and rebuilds rather than clobbering.
///
/// So the *staging* half of the fix is structural here and needs no token.
/// What CAS does **not** protect is the state that rides beside the data,
/// and that is where two runs still hurt each other:
///
/// * **Two appends from the same source.** Both read
///   `apitap.watermark.<source>` in `dest_state`, both drain everything
///   past it, and both commit — the second retries, carries the first's
///   manifests over, and lands the same rows a second time. Duplicate
///   rows, two green runs. CAS cannot see it: the Iceberg REST spec has
///   requirements for the table uuid, refs, schema and spec ids — and none
///   at all for a property value, so a watermark simply cannot be asserted
///   in the commit that consumes it.
/// * **A replace beside anything.** A replace's manifest list carries only
///   its own data manifests. If it loses the CAS to a concurrent append,
///   the retry re-derives from the winner's metadata and overwrites it
///   anyway — the append's rows leave the live table after it reported
///   success. (They survive in snapshot history, so this is recoverable by
///   time travel, which is exactly why it is silent.)
///
/// Both cells are precisely what [`crate::naming::peer_blocks`] encodes,
/// so the marker gives this sink the same refusal the SQL destinations get
/// — and the same *permission*: two appends from DIFFERENT sources into
/// one table are the documented fan-in, and stay allowed.
///
/// # What the marker is, and what it is not
///
/// A one-line object whose NAME is the run token, in a prefix nothing else
/// writes — the body is there only so a human who finds one knows what it
/// is; nothing reads it. Listing them is one LIST of a few keys, placing
/// one is a single PUT.
///
/// **The PUT comes FIRST**, and that ordering is the whole guarantee. Until
/// 0.56.0 the marker was placed after the listing "so a run never trips over
/// its own marker", and this comment said so: "two runs whose listings both
/// precede the other's PUT will both proceed". They will not any more. A run
/// proceeds only on a listing taken AFTER its own announcement, so a
/// concurrent pair cannot both miss each other; at most one proceeds, and if
/// each sees the other, both yield — a loud double failure with nothing
/// written. The run's own marker is simply skipped in the loop, which is
/// what "tripping over it" was really about.
///
/// The marker keeps its `Artifact::Staging` spelling rather than moving to
/// `Artifact::Lock` like the other sinks' announcements. A 0.55.x run's
/// marker is in flight during any rolling upgrade, and a name classified
/// against a different artifact kind reads as `Foreign` — the new run would
/// not see the old one at all. The kind is private to this prefix; the
/// ordering is the part that matters.
///
/// Reaping is safe here only because the marker references nothing. The
/// obvious alternative — treating a run's uncommitted DATA files as its
/// claim, since they already carry a per-run prefix — was rejected: a data
/// file's name cannot tell a live upload from one a snapshot already
/// commits, so the listing would read finished runs as live peers (a false
/// refusal for the whole horizon) and a sweep would delete referenced
/// files (a corrupt table). The marker has neither failure mode.
///
/// The CDC drain's per-window commits (`CdcBound::cdc_commit`) place no
/// marker: they are driven by `logbased::dest_ice` and never build an
/// `IcebergSink`, so no `RunId` reaches them. A log_based run's *bootstrap*
/// does come through here (its full load runs in `Mode::Replace`), so the
/// expensive half of that lane is covered; the incremental windows are not.
/// That is the same coverage the Postgres sink has, whose check also lives
/// in `prepare`.
#[derive(Clone)]
enum IceGuardBackend {
    /// Standard S3/MinIO/R2/GCS catalogs: claim markers are tiny objects under
    /// `<table location>/metadata/apitap-runs/` (preserving 0.55.x+ compatibility).
    ObjectStore {
        s3: IceStorage,
        /// `<table location>/metadata/apitap-runs/` — its own prefix, not
        /// `metadata/` itself, which holds every manifest the table ever had.
        prefix: String,
    },
    /// Amazon S3 Tables managed storage: vended S3 creds deny `s3:DeleteObject`
    /// (`403 AccessDenied`), so claim markers live in catalog table properties
    /// (`apitap.run.<marker>`) updated via Iceberg REST `set-properties` /
    /// `remove-properties` (no S3 delete ever required).
    CatalogProperties {
        conn: IcebergConn,
        table: String,
        /// Per-attempt mutex shared with `IcebergSink`'s `commit_table` calls
        /// ONLY on `CatalogProperties` (NEVER on `ObjectStore`).
        commit_mu: Option<Arc<tokio::sync::Mutex<()>>>,
    },
}

#[derive(Clone)]
pub(crate) struct IceGuard {
    backend: IceGuardBackend,
    label: String,
    holder: String,
    epoch: u64,
    takeover: bool,
    #[allow(dead_code)]
    catalog_scope: String,
    created_etags: Arc<Mutex<HashMap<String, String>>>,
    /// Optional catalog handle used on `ObjectStore` ONLY when a marker
    /// disappears, to distinguish takeover (`Fenced`) from manual deletion
    /// (`MarkerRemoved`) without extra catalog reads on healthy renewals.
    epoch_conn: Option<(IcebergConn, String)>,
}

enum IceMarkerRenewerBackend {
    ObjectStore {
        s3: IceStorage,
        targets: Vec<(String, tokio::sync::Mutex<Option<String>>)>,
        use_if_match: std::sync::atomic::AtomicBool,
        catalog_epoch_check: Option<(IcebergConn, String, crate::ice_marker::CatalogEpochHook)>,
    },
    CatalogProperties {
        conn: IcebergConn,
        table: String,
        prop_keys: Vec<String>,
        epoch_hook: Option<crate::ice_marker::CatalogEpochHook>,
        commit_mu: Option<Arc<tokio::sync::Mutex<()>>>,
    },
}

struct IceMarkerRenewer {
    backend: IceMarkerRenewerBackend,
    label: String,
    base_marker: crate::ice_marker::RunMarkerV2,
    seq_floor: AtomicU64,
}

impl IceMarkerRenewer {
    fn check_owned_marker(
        &self,
        name: &str,
        raw: &[u8],
    ) -> std::result::Result<crate::ice_marker::RunMarkerV2, String> {
        match crate::ice_marker::parse_run_marker_bytes(raw) {
            crate::ice_marker::ParsedRunMarker::V2(m)
                if m.holder == self.base_marker.holder && m.epoch == self.base_marker.epoch =>
            {
                Ok(m)
            }
            crate::ice_marker::ParsedRunMarker::V2(m) => Err(format!(
                "{}: marker {name} superseded by holder '{}' epoch {}",
                self.label, m.holder, m.epoch
            )),
            crate::ice_marker::ParsedRunMarker::Legacy => {
                Err(format!("{}: marker {name} replaced by legacy marker", self.label))
            }
            crate::ice_marker::ParsedRunMarker::Invalid(why) => {
                Err(format!("{}: marker {name} became invalid ({why})", self.label))
            }
        }
    }

    async fn classify_deleted_marker(
        &self,
        key: &str,
        catalog_epoch_check: &Option<(IcebergConn, String, crate::ice_marker::CatalogEpochHook)>,
    ) -> crate::ice_marker::RenewOutcome {
        if let Some((conn, table, hook)) = catalog_epoch_check {
            if let Ok(Some(loaded)) = conn.load_table(table).await {
                // Only genuine epoch loss (`Error::Fenced`) triggers Fenced;
                // corrupt/unparseable `apitap.epoch` never falsely claims takeover.
                if let Err(Error::Fenced(reason)) = hook(loaded.metadata.properties()) {
                    return crate::ice_marker::RenewOutcome::Fenced(reason);
                }
            }
        }
        crate::ice_marker::RenewOutcome::MarkerRemoved(format!(
            "{}: marker {key} was deleted",
            self.label
        ))
    }
}

#[async_trait::async_trait]
impl crate::ice_marker::MarkerRenewer for IceMarkerRenewer {
    async fn reset_uncertain(&self) {
        if let IceMarkerRenewerBackend::ObjectStore { targets, .. } = &self.backend {
            for (_, etag_mu) in targets {
                *etag_mu.lock().await = None;
            }
        }
    }

    async fn renew(&self, seq: u64) -> Result<crate::ice_marker::RenewOutcome> {
        use crate::ice_marker::{ConditionalPut, RenewOutcome};
        match &self.backend {
            IceMarkerRenewerBackend::ObjectStore {
                s3,
                targets,
                use_if_match,
                catalog_epoch_check,
            } => {
                let mut write_seq = seq.max(self.seq_floor.load(Ordering::Acquire).saturating_add(1));
                for (key, etag_mu) in targets {
                    let mut etag_guard = etag_mu.lock().await;
                    if use_if_match.load(Ordering::Acquire) {
                        if etag_guard.is_none() {
                            let Some((bytes, fresh_etag)) = s3.get_object_with_etag(key).await? else {
                                return Ok(self
                                    .classify_deleted_marker(key, catalog_epoch_check)
                                    .await);
                            };
                            let existing = match self.check_owned_marker(key, &bytes) {
                                Ok(m) => m,
                                Err(msg) => return Ok(RenewOutcome::Fenced(msg)),
                            };
                            write_seq = write_seq.max(existing.seq.saturating_add(1));
                            *etag_guard = fresh_etag;
                        }
                        if let Some(prev_etag) = etag_guard.clone() {
                            let body = self.base_marker.with_seq(write_seq).to_json_bytes();
                            match s3.put_object_if_match(key, body, &prev_etag).await? {
                                ConditionalPut::Written { etag } => {
                                    *etag_guard = etag;
                                }
                                ConditionalPut::PreconditionFailed => {
                                    let Some((bytes, fresh_etag)) =
                                        s3.get_object_with_etag(key).await?
                                    else {
                                        return Ok(self
                                            .classify_deleted_marker(key, catalog_epoch_check)
                                            .await);
                                    };
                                    let existing = match self.check_owned_marker(key, &bytes) {
                                        Ok(m) => m,
                                        Err(msg) => return Ok(RenewOutcome::Fenced(msg)),
                                    };
                                    let retry_seq = write_seq.max(existing.seq.saturating_add(1));
                                    write_seq = retry_seq;
                                    let retry_body =
                                        self.base_marker.with_seq(retry_seq).to_json_bytes();
                                    if let Some(fe) = fresh_etag {
                                        match s3.put_object_if_match(key, retry_body, &fe).await? {
                                            ConditionalPut::Written { etag } => {
                                                *etag_guard = etag;
                                            }
                                            ConditionalPut::PreconditionFailed => {
                                                *etag_guard = None;
                                                let Some((bytes2, _)) =
                                                    s3.get_object_with_etag(key).await?
                                                else {
                                                    return Ok(self
                                                        .classify_deleted_marker(
                                                            key,
                                                            catalog_epoch_check,
                                                        )
                                                        .await);
                                                };
                                                if let Err(msg) =
                                                    self.check_owned_marker(key, &bytes2)
                                                {
                                                    return Ok(RenewOutcome::Fenced(msg));
                                                }
                                                return Err(Error::Transfer(format!(
                                                    "{}: marker {key} etag changed concurrently on retry",
                                                    self.label
                                                )));
                                            }
                                            ConditionalPut::Unsupported => {
                                                use_if_match.store(false, Ordering::Release);
                                                *etag_guard = s3
                                                    .put_object_etag(
                                                        key,
                                                        self.base_marker
                                                            .with_seq(retry_seq)
                                                            .to_json_bytes(),
                                                    )
                                                    .await?;
                                            }
                                        }
                                    } else {
                                        *etag_guard =
                                            s3.put_object_etag(key, retry_body).await?;
                                    }
                                }
                                ConditionalPut::Unsupported => {
                                    use_if_match.store(false, Ordering::Release);
                                    let Some((bytes, _)) = s3.get_object_with_etag(key).await?
                                    else {
                                        return Ok(self
                                            .classify_deleted_marker(key, catalog_epoch_check)
                                            .await);
                                    };
                                    let existing = match self.check_owned_marker(key, &bytes) {
                                        Ok(m) => m,
                                        Err(msg) => return Ok(RenewOutcome::Fenced(msg)),
                                    };
                                    write_seq = write_seq.max(existing.seq.saturating_add(1));
                                    *etag_guard = s3
                                        .put_object_etag(
                                            key,
                                            self.base_marker.with_seq(write_seq).to_json_bytes(),
                                        )
                                        .await?;
                                }
                            }
                            continue;
                        }
                    }
                    let Some((bytes, _)) = s3.get_object_with_etag(key).await? else {
                        return Ok(self
                            .classify_deleted_marker(key, catalog_epoch_check)
                            .await);
                    };
                    let existing = match self.check_owned_marker(key, &bytes) {
                        Ok(m) => m,
                        Err(msg) => return Ok(RenewOutcome::Fenced(msg)),
                    };
                    write_seq = write_seq.max(existing.seq.saturating_add(1));
                    *etag_guard = s3
                        .put_object_etag(
                            key,
                            self.base_marker.with_seq(write_seq).to_json_bytes(),
                        )
                        .await?;
                }
                self.seq_floor.fetch_max(write_seq, Ordering::AcqRel);
                Ok(RenewOutcome::Renewed)
            }
            IceMarkerRenewerBackend::CatalogProperties {
                conn,
                table,
                prop_keys,
                epoch_hook,
                commit_mu,
            } => {
                let mut last_err: Option<Error> = None;
                for attempt in 0..3u32 {
                    let outcome: Option<Result<RenewOutcome>> = {
                        let _cat_guard = match commit_mu {
                            Some(mu) => Some(mu.lock().await),
                            None => None,
                        };
                        let Some(loaded) = conn.load_table(table).await? else {
                            return Ok(RenewOutcome::MarkerRemoved(format!(
                                "{}: table '{table}' vanished during marker renewal",
                                self.label
                            )));
                        };
                        let props = loaded.metadata.properties();
                        // Check `apitap.epoch` FIRST before checking missing marker keys,
                        // so a takeover that removed our marker returns `Fenced` (not
                        // `MarkerRemoved`) and aborts the copy early. Corrupt values
                        // return non-Fenced errors without falsely claiming takeover.
                        if let Some(hook) = epoch_hook {
                            match hook(props) {
                                Ok(()) => {}
                                Err(Error::Fenced(reason)) => {
                                    return Ok(RenewOutcome::Fenced(reason));
                                }
                                Err(other) => return Err(other),
                            }
                        }
                        let mut max_seen_seq = 0u64;
                        for pk in prop_keys {
                            let Some(raw) = props.get(pk) else {
                                return Ok(RenewOutcome::MarkerRemoved(format!(
                                    "{}: marker property '{pk}' was removed",
                                    self.label
                                )));
                            };
                            let existing = match self.check_owned_marker(pk, raw.as_bytes()) {
                                Ok(m) => m,
                                Err(msg) => return Ok(RenewOutcome::Fenced(msg)),
                            };
                            max_seen_seq = max_seen_seq.max(existing.seq);
                        }
                        let write_seq = seq
                            .max(self.seq_floor.load(Ordering::Acquire).saturating_add(1))
                            .max(max_seen_seq.saturating_add(1));
                        let marker_json = self.base_marker.with_seq(write_seq).to_json();
                        let mut updates_map = HashMap::with_capacity(prop_keys.len());
                        for pk in prop_keys {
                            updates_map.insert(pk.clone(), marker_json.clone());
                        }
                        let reqs = vec![
                            TableRequirement::UuidMatch {
                                uuid: loaded.metadata.uuid(),
                            },
                            TableRequirement::RefSnapshotIdMatch {
                                r#ref: MAIN_BRANCH.to_string(),
                                snapshot_id: loaded.metadata.current_snapshot_id(),
                            },
                        ];
                        let upds = vec![TableUpdate::SetProperties {
                            updates: updates_map,
                        }];
                        match conn.commit_table(table, &reqs, &upds).await? {
                            CommitTry::Done => {
                                self.seq_floor.fetch_max(write_seq, Ordering::AcqRel);
                                Some(Ok(RenewOutcome::Renewed))
                            }
                            CommitTry::Conflict => {
                                last_err = Some(Error::Transfer(format!(
                                    "iceberg: run claim renewal conflict on '{table}'"
                                )));
                                None
                            }
                            CommitTry::Unknown(e) => match conn.load_table(table).await {
                                Ok(None) => Some(Ok(RenewOutcome::MarkerRemoved(format!(
                                    "{}: table '{table}' vanished after ambiguous renewal",
                                    self.label
                                )))),
                                Ok(Some(fresh)) => {
                                    let fprops = fresh.metadata.properties();
                                    if let Some(hook) = epoch_hook {
                                        match hook(fprops) {
                                            Ok(()) => {}
                                            Err(Error::Fenced(reason)) => {
                                                return Ok(RenewOutcome::Fenced(reason));
                                            }
                                            Err(other) => return Err(other),
                                        }
                                    }
                                    let mut all_landed = true;
                                    for pk in prop_keys {
                                        let Some(raw) = fprops.get(pk) else {
                                            return Ok(RenewOutcome::MarkerRemoved(format!(
                                                "{}: marker property '{pk}' was removed",
                                                self.label
                                            )));
                                        };
                                        let existing =
                                            match self.check_owned_marker(pk, raw.as_bytes()) {
                                                Ok(m) => m,
                                                Err(msg) => return Ok(RenewOutcome::Fenced(msg)),
                                            };
                                        if existing.seq < write_seq {
                                            all_landed = false;
                                        }
                                    }
                                    if all_landed {
                                        self.seq_floor.fetch_max(write_seq, Ordering::AcqRel);
                                        Some(Ok(RenewOutcome::Renewed))
                                    } else {
                                        Some(Err(e))
                                    }
                                }
                                Err(_) => Some(Err(e)),
                            },
                        }
                    };
                    if let Some(res) = outcome {
                        return res;
                    }
                    if attempt < 2 {
                        tokio::time::sleep(std::time::Duration::from_millis(50u64 << attempt))
                            .await;
                    }
                }
                Err(last_err.unwrap_or_else(|| {
                    Error::Transfer(format!("iceberg: could not renew run claim on '{table}'"))
                }))
            }
        }
    }
}

impl IceGuard {
    fn renew_secs(&self) -> u64 {
        match &self.backend {
            IceGuardBackend::ObjectStore { .. } => crate::ice_marker::OBJECT_STORE_RENEW_SECS,
            IceGuardBackend::CatalogProperties { .. } => {
                crate::ice_marker::CATALOG_PROPS_RENEW_SECS
            }
        }
    }

    fn initial_marker(&self) -> crate::ice_marker::RunMarkerV2 {
        crate::ice_marker::RunMarkerV2::new(&self.holder, self.epoch, 0, self.renew_secs())
            .expect("valid IceGuard v2 marker")
            .with_takeover(self.takeover)
    }

    fn make_renewer(
        &self,
        names: &[String],
        epoch_hook: Option<crate::ice_marker::CatalogEpochHook>,
    ) -> Option<Arc<IceMarkerRenewer>> {
        let mut unique: Vec<String> = Vec::with_capacity(names.len());
        for n in names {
            if !unique.iter().any(|x| x == n) {
                unique.push(n.clone());
            }
        }
        if unique.is_empty() {
            return None;
        }
        let backend = match &self.backend {
            IceGuardBackend::ObjectStore { s3, prefix } => {
                let etags = self
                    .created_etags
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let targets = unique
                    .into_iter()
                    .map(|name| {
                        let key = if name.starts_with(prefix) {
                            name.clone()
                        } else {
                            format!("{prefix}{name}")
                        };
                        let etag = etags.get(&name).cloned();
                        (key, tokio::sync::Mutex::new(etag))
                    })
                    .collect();
                let catalog_epoch_check = match (&self.epoch_conn, epoch_hook) {
                    (Some((conn, table)), Some(hook)) => Some((conn.clone(), table.clone(), hook)),
                    _ => None,
                };
                IceMarkerRenewerBackend::ObjectStore {
                    s3: s3.clone(),
                    targets,
                    use_if_match: std::sync::atomic::AtomicBool::new(true),
                    catalog_epoch_check,
                }
            }
            IceGuardBackend::CatalogProperties {
                conn,
                table,
                commit_mu,
            } => {
                let prop_keys = unique
                    .into_iter()
                    .map(|name| {
                        let marker = name.strip_prefix(RUN_CLAIM_PROP_PREFIX).unwrap_or(&name);
                        format!("{RUN_CLAIM_PROP_PREFIX}{marker}")
                    })
                    .collect();
                IceMarkerRenewerBackend::CatalogProperties {
                    conn: conn.clone(),
                    table: table.clone(),
                    prop_keys,
                    epoch_hook,
                    commit_mu: commit_mu.clone(),
                }
            }
        };
        Some(Arc::new(IceMarkerRenewer {
            backend,
            label: self.label.clone(),
            base_marker: self.initial_marker(),
            seq_floor: AtomicU64::new(0),
        }))
    }

    fn start_keeper_with(
        &self,
        names: &[String],
        epoch_hook: Option<crate::ice_marker::CatalogEpochHook>,
        fence_signal: crate::ice_marker::FenceSignal,
        interval_override: Option<std::time::Duration>,
    ) -> Option<crate::ice_marker::MarkerKeeper> {
        let renewer = self.make_renewer(names, epoch_hook)?;
        let every = interval_override
            .unwrap_or_else(|| std::time::Duration::from_secs(self.renew_secs()));
        Some(crate::ice_marker::MarkerKeeper::start_with_signal(
            every,
            renewer,
            fence_signal,
        ))
    }

    #[allow(dead_code)]
    pub(crate) async fn read_marker_raw(&self, raw: &str) -> Result<Option<Vec<u8>>> {
        match &self.backend {
            IceGuardBackend::ObjectStore { s3, prefix } => {
                let key = if raw.starts_with(prefix) {
                    raw.to_string()
                } else {
                    format!("{prefix}{raw}")
                };
                Ok(s3.get_object_with_etag(&key).await?.map(|(b, _)| b))
            }
            IceGuardBackend::CatalogProperties { conn, table, .. } => {
                let marker = raw.strip_prefix(RUN_CLAIM_PROP_PREFIX).unwrap_or(raw);
                let prop_key = format!("{RUN_CLAIM_PROP_PREFIX}{marker}");
                let Some(loaded) = conn.load_table(table).await? else {
                    return Ok(None);
                };
                Ok(loaded
                    .metadata
                    .properties()
                    .get(&prop_key)
                    .map(|v| v.as_bytes().to_vec()))
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn observe_marker(
        &self,
        observer: &crate::ice_marker::ProofOfDeath,
        raw: &str,
    ) -> Result<Option<crate::ice_marker::LivenessVerdict>> {
        let marker_name = match &self.backend {
            IceGuardBackend::ObjectStore { prefix, .. } => raw.strip_prefix(prefix).unwrap_or(raw),
            IceGuardBackend::CatalogProperties { .. } => {
                raw.strip_prefix(RUN_CLAIM_PROP_PREFIX).unwrap_or(raw)
            }
        };
        let key = crate::ice_marker::observer_key(&self.catalog_scope, &self.label, marker_name);
        match self.read_marker_raw(raw).await? {
            None => {
                observer.clear(&key);
                Ok(None)
            }
            Some(bytes) => Ok(Some(observer.observe_raw(&key, &bytes))),
        }
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for IceGuard {
    fn limit(&self) -> usize {
        crate::naming::ROOMY
    }

    fn dest_label(&self, _bare: &str) -> String {
        self.label.clone()
    }

    /// The claim keeps the `Staging` spelling 0.55.1 and 0.56.0 Iceberg runs
    /// scan for (see above), so a lock is written under it.
    fn spelling(&self, a: crate::naming::Artifact) -> crate::naming::Artifact {
        match a {
            crate::naming::Artifact::Lock => crate::naming::Artifact::Staging,
            other => other,
        }
    }

    /// B350: S3 Tables (`CatalogProperties`) stores run claims as table
    /// properties prefixed with `apitap.run.`. Restore the full property key
    /// for `Error::Locked` display (avoiding double-prefixing) while keeping
    /// `ObjectStore` key paths unchanged.
    fn format_blocker_name(&self, raw: &str) -> String {
        match &self.backend {
            IceGuardBackend::ObjectStore { .. } => raw.to_string(),
            IceGuardBackend::CatalogProperties { .. } => {
                if raw.starts_with(RUN_CLAIM_PROP_PREFIX) {
                    raw.to_string()
                } else {
                    format!("{RUN_CLAIM_PROP_PREFIX}{raw}")
                }
            }
        }
    }

    /// B350: Clarify for S3 Tables (`CatalogProperties`) that `apitap.run.*`
    /// is an Iceberg table property on `self.label`, not a table or S3 object.
    fn locked_cleanup_warning(&self) -> Option<std::borrow::Cow<'static, str>> {
        match &self.backend {
            IceGuardBackend::ObjectStore { .. } => None,
            IceGuardBackend::CatalogProperties { .. } => Some(std::borrow::Cow::Owned(format!(
                "Note: each `{RUN_CLAIM_PROP_PREFIX}*` entry named above is an Iceberg table \
                 property on Iceberg table `{}` (not a table or S3 object). After confirming no \
                 other run is active, remove that table property from `{}` (e.g. via Iceberg \
                 table properties remove-properties / UNSET TBLPROPERTIES).",
                self.label, self.label
            ))),
        }
    }

    async fn list(
        &self,
        _bare: &str,
        _kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        match &self.backend {
            IceGuardBackend::ObjectStore { s3, prefix } => Ok(s3
                .list(prefix)
                .await?
                .into_iter()
                .map(|key| crate::guard::Listed {
                    canonical: key.rsplit('/').next().unwrap_or(&key).to_string(),
                    raw: key,
                })
                .collect()),
            IceGuardBackend::CatalogProperties { conn, table, .. } => {
                let Some(loaded) = conn.load_table(table).await? else {
                    return Ok(Vec::new());
                };
                Ok(loaded
                    .metadata
                    .properties()
                    .keys()
                    .filter_map(|k| k.strip_prefix(RUN_CLAIM_PROP_PREFIX))
                    .map(crate::guard::Listed::same)
                    .collect())
            }
        }
    }

    /// Write a structured `v:2` claim marker (`seq = 0`) and record its ETag
    /// for conditional renewals on direct object stores.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        let marker = self.initial_marker();
        match &self.backend {
            IceGuardBackend::ObjectStore { s3, prefix } => {
                let etag = s3
                    .put_object_etag(&format!("{prefix}{raw}"), marker.to_json_bytes())
                    .await?;
                if let Some(etag) = etag {
                    self.created_etags
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(raw.to_string(), etag);
                }
                Ok(())
            }
            IceGuardBackend::CatalogProperties { conn, table, .. } => {
                let marker_name = raw.strip_prefix(RUN_CLAIM_PROP_PREFIX).unwrap_or(raw);
                let prop_key = format!("{RUN_CLAIM_PROP_PREFIX}{marker_name}");
                let prop_val = marker.to_json();
                let mut last_err: Option<Error> = None;
                for attempt in 0..4u32 {
                    let loaded = conn.load_table(table).await?.ok_or_else(|| {
                        Error::Transfer(format!(
                            "iceberg: table '{table}' vanished before run claim"
                        ))
                    })?;
                    if loaded.metadata.properties().contains_key(&prop_key) {
                        return Ok(());
                    }
                    let reqs = vec![TableRequirement::UuidMatch {
                        uuid: loaded.metadata.uuid(),
                    }];
                    let upds = vec![TableUpdate::SetProperties {
                        updates: HashMap::from([(prop_key.clone(), prop_val.clone())]),
                    }];
                    match conn.commit_table(table, &reqs, &upds).await? {
                        CommitTry::Done => return Ok(()),
                        CommitTry::Conflict => {
                            last_err = Some(Error::Transfer(format!(
                                "iceberg: run claim property conflict on '{table}'"
                            )));
                        }
                        CommitTry::Unknown(e) => {
                            if let Ok(Some(fresh)) = conn.load_table(table).await {
                                if fresh.metadata.properties().contains_key(&prop_key) {
                                    return Ok(());
                                }
                            }
                            last_err = Some(e);
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50u64 << attempt)).await;
                }
                Err(last_err.unwrap_or_else(|| {
                    Error::Transfer(format!("iceberg: could not set run claim on '{table}'"))
                }))
            }
        }
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        match &self.backend {
            IceGuardBackend::ObjectStore { s3, prefix } => {
                let key = if raw.starts_with(prefix) {
                    raw.to_string()
                } else {
                    format!("{prefix}{raw}")
                };
                s3.delete(&key).await
            }
            IceGuardBackend::CatalogProperties { conn, table, .. } => {
                let marker = raw.strip_prefix(RUN_CLAIM_PROP_PREFIX).unwrap_or(raw);
                let prop_key = format!("{RUN_CLAIM_PROP_PREFIX}{marker}");
                let mut last_err: Option<Error> = None;
                for attempt in 0..4u32 {
                    // Table gone (e.g. discard dropped a 0-snapshot created table)
                    // or property already removed atomically inside commit_inner:
                    // observed gone -> Ok.
                    let Some(loaded) = conn.load_table(table).await? else {
                        return Ok(());
                    };
                    if !loaded.metadata.properties().contains_key(&prop_key) {
                        return Ok(());
                    }
                    let reqs = vec![TableRequirement::UuidMatch {
                        uuid: loaded.metadata.uuid(),
                    }];
                    let upds = vec![TableUpdate::RemoveProperties {
                        removals: vec![prop_key.clone()],
                    }];
                    match conn.commit_table(table, &reqs, &upds).await? {
                        CommitTry::Done => return Ok(()),
                        CommitTry::Conflict => {
                            last_err = Some(Error::Transfer(format!(
                                "iceberg: run claim removal conflict on '{table}'"
                            )));
                        }
                        CommitTry::Unknown(e) => {
                            match conn.load_table(table).await {
                                Ok(None) => return Ok(()),
                                Ok(Some(fresh))
                                    if !fresh.metadata.properties().contains_key(&prop_key) =>
                                {
                                    return Ok(());
                                }
                                _ => {}
                            }
                            last_err = Some(e);
                        }
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50u64 << attempt)).await;
                }
                Err(last_err.unwrap_or_else(|| {
                    Error::Transfer(format!("iceberg: could not clear run claim on '{table}'"))
                }))
            }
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

pub(crate) struct IcebergSink {
    conn: IcebergConn,
    table: String,
    /// Per-run prefix for every object this run PUTs — data files, manifests,
    /// manifest lists. Deliberately still a uuid rather than the run token:
    /// these keys must never collide across runs, because a collision would
    /// have one run silently overwrite another's uncommitted parquet, and 122
    /// random bits is the stronger guarantee for that particular job. The
    /// token answers a different question — *who* is running, since when, in
    /// what mode, from what source — and it rides the `claim` marker instead.
    run_id: String,
    /// This run's identity, in the claim marker's name.
    run: crate::naming::RunId,
    /// This run's claim, from `prepare` to the end of the run. See `IceGuard`.
    announced: std::sync::Mutex<Option<crate::guard::Announced>>,
    // Resolved by dest_state/prepare (both run before loaders):
    meta: Option<TableMetadata>,
    s3: Option<IceStorage>,
    /// `true` for Amazon S3 Tables managed storage (`s3:DeleteObject` denied),
    /// where `IceGuard` uses catalog table properties instead of S3 marker objects.
    s3_tables_managed: bool,
    /// Table location, no trailing slash (`s3://bucket/…/table` or `gs://bucket/…/table`).
    location: String,
    /// Key prefix inside the bucket for `location` ("" or "…/", '/'-terminated).
    key_prefix: String,
    names: Arc<Vec<String>>,
    delivered: Arc<Vec<Delivered>>,
    /// The planner's rung for this run's parquet row groups.
    row_group: RowGroup,
    /// Maximum concurrent `ParquetEncoder + Multipart` writer slots (`shape.pipes`);
    /// extra reader pipes fan into these slots round-robin.
    max_writers: usize,
    writers: Mutex<Vec<Arc<SharedIceWriter>>>,
    next_loader: std::sync::atomic::AtomicUsize,
    field_ids: Arc<Vec<i32>>,
    field_required: Arc<Vec<bool>>,
    cursor: Option<(usize, bool)>,
    /// Merge only: `1..K` (column index, table field id) pairs for single or
    /// composite equality-delete merge keys.
    merge_keys: Vec<(usize, i32)>,
    source_id: Option<String>,
    done: Arc<Mutex<Vec<FileDone>>>,
    next_file: AtomicU64,
    // -- request diet (round I F3): a stateful idle run paid 3 namespace +
    // 3 table GETs (dest_state, prepare, dest_state again after the claim).
    /// The namespace is known to exist (checked once per run).
    ns_ok: bool,
    /// The table `dest_state` loaded, handed to `prepare` (the commit's
    /// requirements catch a table that moved in between).
    loaded: Option<LoadedTable>,
    /// The footer bootstrap of the last `dest_state`: (snapshot, cursor,
    /// result). The post-claim re-read reuses it when the snapshot is the
    /// same — the footers it read cannot have changed.
    boot: Option<(Option<i64>, String, Option<String>)>,
    /// A watermark `dest_state` derived from the DATA (no stored state):
    /// a run that then moves 0 rows stores it, so the next idle run is
    /// stateful instead of re-reading every footer (F2, QA D5).
    seeded: Option<String>,
    /// Merge: the stored (watermark, tie) this run's delta starts from.
    stored_tie: Option<(String, String)>,
    /// The table this run created (its uuid): a run that fails before any
    /// snapshot takes it back (round I D4 — readers met a schema-only table).
    created: Option<uuid::Uuid>,
    /// True ONLY for CDC initial bootstrap runs (`transfer_within`). Never set
    /// for bulk full loads or Resync.
    pub(crate) is_cdc_bootstrap: bool,
    /// Set when a CDC bootstrap commit ends with an unknown outcome (including
    /// shutdown grace expiry) so `discard()` leaves files, table, and marker
    /// untouched.
    commit_unknown: std::sync::atomic::AtomicBool,
    /// Initial `apitap.watermark.<src>` value observed before commit attempts (Wajib 6).
    initial_wm_prop: Option<Option<String>>,
    /// Keep the run marker on uncertain outcome for cursorless bulk Append (Wajib 6).
    keep_marker_on_unknown: std::sync::atomic::AtomicBool,
    /// Unique holder identity written into `v:2` run markers.
    marker_holder: String,
    /// Table epoch carried in `v:2` run markers.
    marker_epoch: u64,
    /// Whether this run acquired its lease via dead-holder takeover (persisted
    /// in `v:2` run markers so fast-path cleanup never removes them).
    marker_takeover: bool,
    /// Snapshot ID created by this sink's own 0-file fence commit on a
    /// previously 0-snapshot table, so a flipped bootstrap never mistakes its
    /// own fence snapshot for a foreign peer commit.
    fenced_snapshot_id: Option<i64>,
    /// Permanent `apitap.epoch` lease enforced on this sink (`Some` for
    /// standalone `Mode::Replace`, takeover Append/Merge, and CDC initial
    /// bootstrap; `None` otherwise).
    epoch_lease: Option<crate::ice_marker::EpochLease>,
    /// Shared bootstrap controller when running inside a CDC initial bootstrap
    /// group, so fencing ANY sibling suppresses `drop_table` across the group.
    bootstrap_ctrl: Option<Arc<crate::pipeline::BootstrapCtrl>>,
    /// Shared group-wide `v:2` marker handle for CDC initial bootstrap. When
    /// set, this sink registers newly created/loaded tables on it instead of
    /// owning a separate per-sink marker/keeper.
    group_markers: Option<Arc<GroupMarkerHandle>>,
    /// Early-abort signal tripped strictly on `RenewOutcome::Fenced` or
    /// `Error::Fenced` from the catalog.
    fence_signal: crate::ice_marker::FenceSignal,
    /// Per-attempt mutex shared with `IceMarkerRenewer` ONLY on
    /// `CatalogProperties` (`s3_tables_managed == true`). NEVER locked on
    /// `ObjectStore` so slow catalog commits never block S3/GCS renewals.
    cat_commit_mu: Arc<tokio::sync::Mutex<()>>,
    /// Background renewal loop; runs through final commit and is stopped and
    /// joined before releasing the marker.
    keeper: tokio::sync::Mutex<Option<crate::ice_marker::MarkerKeeper>>,
    #[cfg(test)]
    keeper_interval_override: Option<std::time::Duration>,
    #[cfg(test)]
    proof_observer_override: Option<Arc<crate::ice_marker::ProofOfDeath>>,
    #[cfg(test)]
    proof_now_override: Option<std::time::Instant>,
}

impl IcebergSink {
    pub(crate) fn bind(
        conn: IcebergConn,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        Self::bind_with_cap(conn, dest_table, shape, run, false)
    }

    pub(crate) fn bind_with_cap(
        conn: IcebergConn,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
        explicit_parallel: bool,
    ) -> Result<Self> {
        let bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t);
        let max_writers = if !explicit_parallel
            && crate::pipeline::cpu_limit_cores().is_some_and(|c| c <= 1.0)
        {
            shape.pipes.clamp(1, 4)
        } else {
            shape.pipes.max(1)
        };
        let run_id = uuid::Uuid::new_v4().simple().to_string();
        Ok(Self {
            conn,
            table: bare.to_string(),
            marker_holder: run_id.clone(),
            marker_epoch: 0,
            marker_takeover: false,
            fenced_snapshot_id: None,
            epoch_lease: None,
            bootstrap_ctrl: None,
            group_markers: None,
            fence_signal: crate::ice_marker::FenceSignal::new(),
            cat_commit_mu: Arc::new(tokio::sync::Mutex::new(())),
            keeper: tokio::sync::Mutex::new(None),
            #[cfg(test)]
            keeper_interval_override: None,
            #[cfg(test)]
            proof_observer_override: None,
            #[cfg(test)]
            proof_now_override: None,
            run_id,
            run: run.clone(),
            announced: std::sync::Mutex::new(None),
            meta: None,
            s3: None,
            s3_tables_managed: false,
            location: String::new(),
            key_prefix: String::new(),
            names: Arc::new(Vec::new()),
            delivered: Arc::new(Vec::new()),
            row_group: shape.row_group,
            max_writers,
            writers: Mutex::new(Vec::new()),
            next_loader: std::sync::atomic::AtomicUsize::new(0),
            field_ids: Arc::new(Vec::new()),
            field_required: Arc::new(Vec::new()),
            cursor: None,
            merge_keys: Vec::new(),
            source_id: None,
            done: Arc::new(Mutex::new(Vec::new())),
            next_file: AtomicU64::new(0),
            ns_ok: false,
            loaded: None,
            boot: None,
            seeded: None,
            stored_tie: None,
            created: None,
            is_cdc_bootstrap: false,
            commit_unknown: std::sync::atomic::AtomicBool::new(false),
            initial_wm_prop: None,
            keep_marker_on_unknown: std::sync::atomic::AtomicBool::new(false),
        })
    }

    fn set_epoch_lease_with_marker_epoch(
        &mut self,
        lease: crate::ice_marker::EpochLease,
        marker_epoch: u64,
    ) {
        self.marker_holder = lease.holder.clone();
        self.marker_epoch = marker_epoch;
        self.marker_takeover = lease.from_takeover;
        self.epoch_lease = Some(lease);
    }

    pub(crate) fn set_epoch_lease(&mut self, lease: crate::ice_marker::EpochLease) {
        let marker_epoch = lease.epoch;
        self.set_epoch_lease_with_marker_epoch(lease, marker_epoch);
    }

    pub(crate) fn attach_bootstrap_ctrl(&mut self, ctrl: Arc<crate::pipeline::BootstrapCtrl>) {
        self.bootstrap_ctrl = Some(Arc::clone(&ctrl));
        self.fence_signal =
            crate::ice_marker::FenceSignal::with_callback(Arc::new(move |reason| {
                ctrl.mark_fenced(reason);
            }));
    }

    pub(crate) fn set_group_markers(&mut self, gm: Arc<GroupMarkerHandle>) {
        self.fence_signal = gm.fence_signal();
        self.set_epoch_lease(gm.lease().clone());
        self.group_markers = Some(gm);
    }

    fn is_fenced(&self) -> bool {
        self.fence_signal.is_fenced()
            || self.bootstrap_ctrl.as_ref().is_some_and(|c| c.is_fenced())
            || self
                .group_markers
                .as_ref()
                .is_some_and(|gm| gm.fence_signal().is_fenced())
    }

    async fn ensure_namespace_once(&mut self) -> Result<()> {
        if !self.ns_ok {
            self.conn.ensure_namespace().await?;
            self.ns_ok = true;
        }
        Ok(())
    }

    /// Where claim markers live. Its own prefix, not `metadata/` itself: that
    /// directory holds every manifest and metadata JSON the table has ever
    /// had, and listing it on each `prepare` would cost thousands of keys to
    /// find a handful.
    fn claim_prefix(&self) -> String {
        format!("{}metadata/apitap-runs/", self.key_prefix)
    }

    /// This destination as the guard sees it: S3-Tables-managed tables store
    /// claim markers in catalog table properties (zero `s3:DeleteObject`),
    /// while standard S3/GCS tables use `<table location>/metadata/apitap-runs/`.
    fn guard(&self) -> IceGuard {
        let label = format!("{}.{}", self.conn.namespace_display(), self.table);
        let backend = if self.s3_tables_managed {
            IceGuardBackend::CatalogProperties {
                conn: self.conn.clone(),
                table: self.table.clone(),
                commit_mu: Some(Arc::clone(&self.cat_commit_mu)),
            }
        } else {
            IceGuardBackend::ObjectStore {
                s3: self.s3.clone().expect("storage bound before the claim"),
                prefix: self.claim_prefix(),
            }
        };
        IceGuard {
            backend,
            label,
            holder: self.marker_holder.clone(),
            epoch: self.marker_epoch,
            takeover: self.marker_takeover,
            catalog_scope: self.conn.catalog_scope(),
            created_etags: Arc::new(Mutex::new(HashMap::new())),
            epoch_conn: Some((self.conn.clone(), self.table.clone())),
        }
    }

    async fn stop_keeper(&self) {
        let keeper = { self.keeper.lock().await.take() };
        if let Some(mut k) = keeper {
            k.stop().await;
        }
    }

    /// Drop this run's claim. Best effort on purpose: the transfer is already
    /// decided by the time this runs, and a marker left behind is named by the
    /// next run's refusal rather than turned into a failure of this one.
    async fn release(&self) {
        if self.must_keep_marker() {
            self.stop_keeper().await;
            self.abandon_marker_local();
            return;
        }
        self.stop_keeper().await;
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if self.s3.is_some() {
                let guard = self.guard();
                let res = if self.is_fenced() {
                    let g = &guard;
                    let h = &self.marker_holder;
                    let ep = self.marker_epoch;
                    crate::guard::release_checked(&guard, a, |name| async move {
                        match g.read_marker_raw(&name).await {
                            Ok(Some(bytes)) => matches!(
                                crate::ice_marker::parse_run_marker_bytes(&bytes),
                                crate::ice_marker::ParsedRunMarker::V2(m)
                                    if m.holder == *h && m.epoch == ep
                            ),
                            _ => false,
                        }
                    })
                    .await
                } else {
                    crate::guard::release(&guard, a).await
                };
                if let Err(a) = res {
                    a.abandon();
                }
            } else {
                a.abandon();
            }
        }
    }

    async fn release_bounded(&self, limit: std::time::Duration) {
        self.stop_keeper().await;
        let a = self.announced.lock().expect("announcement").take();
        if let Some(a) = a {
            if self.s3.is_some() {
                let guard = self.guard();
                let res = if self.is_fenced() {
                    let deadline = tokio::time::Instant::now() + limit;
                    let g = &guard;
                    let h = &self.marker_holder;
                    let ep = self.marker_epoch;
                    crate::guard::release_checked(&guard, a, |name| async move {
                        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                        if left.is_zero() {
                            return false;
                        }
                        match tokio::time::timeout(left, g.read_marker_raw(&name)).await {
                            Ok(Ok(Some(bytes))) => matches!(
                                crate::ice_marker::parse_run_marker_bytes(&bytes),
                                crate::ice_marker::ParsedRunMarker::V2(m)
                                    if m.holder == *h && m.epoch == ep
                            ),
                            _ => false,
                        }
                    })
                    .await
                } else {
                    crate::guard::release_with_timeout(&guard, a, limit).await
                };
                if let Err(a) = res {
                    a.abandon();
                }
            } else {
                a.abandon();
            }
        }
    }

    fn wm_prop(&self) -> String {
        wm_prop_for(self.source_id.as_deref().unwrap_or("default"))
    }

    fn tie_prop(&self) -> String {
        tie_prop_for(self.source_id.as_deref().unwrap_or("default"))
    }

    fn cur_prop(&self) -> String {
        cur_prop_for(self.source_id.as_deref().unwrap_or("default"))
    }

    /// Bind the object-storage client (`s3://` or `gs://`) from the
    /// catalog-assigned table location and any vended credentials.
    fn bind_storage(&mut self, loaded: &LoadedTable) -> Result<()> {
        let (s3, location, key_prefix, s3_tables_managed) =
            storage_for(&self.conn, &loaded.metadata, &loaded.vended)?;
        self.key_prefix = key_prefix;
        self.s3 = Some(s3);
        self.s3_tables_managed = s3_tables_managed;
        self.location = location;
        self.meta = Some(loaded.metadata.clone());
        Ok(())
    }

    fn uri_to_key(&self, uri: &str) -> Result<String> {
        uri_key(uri)
    }
}

/// Isolated single-attempt atomic 0-file fence commit: `AddSnapshot` (0 data
/// files, `Operation::Append`, carrying over existing manifests when populated)
/// + `SetSnapshotRef("main")` + `SetProperties { "apitap.epoch" }`, guarded by
/// `UuidMatch` + `RefSnapshotIdMatch` from the exact `meta` whose
/// `apitap.epoch` was just checked. Live S3 Tables verification confirmed that
/// 0-file `AddSnapshot` returns HTTP 200 on both populated and empty tables and
/// rejects stale-metadata commits with HTTP 409, whereas property-only commits
/// do not; takeover fencing MUST always use `AddSnapshot` with no property-only
/// fallback.
#[allow(clippy::too_many_arguments)]
async fn commit_epoch_fence_once(
    conn: &IcebergConn,
    table: &str,
    s3: &IceStorage,
    location: &str,
    key_prefix: &str,
    meta: &TableMetadata,
    lease: &crate::ice_marker::EpochLease,
    attempt: u32,
) -> Result<(CommitTryMeta, i64, Option<String>)> {
    let snapshot_id = fresh_snapshot_id(meta);
    let seq = meta.next_sequence_number();
    let parent = meta.current_snapshot_id();
    let mut manifests: Vec<ManifestFile> = Vec::new();
    if let Some(snap) = meta.current_snapshot() {
        let list_key = uri_key(snap.manifest_list())?;
        let bytes = s3.get_object(&list_key).await?;
        let list = ManifestList::parse_with_version(&bytes, meta.format_version())
            .map_err(|e| Error::Transfer(format!("iceberg: fence manifest list parse: {e}")))?;
        manifests.extend(list.consume_entries());
    }
    let list_buf = Arc::new(Mutex::new(Vec::new()));
    {
        let mut lw = ManifestListWriter::v2(
            Box::new(SharedWrite(list_buf.clone())),
            snapshot_id,
            parent,
            seq,
        );
        lw.add_manifests(manifests.into_iter())
            .map_err(|e| Error::Transfer(format!("iceberg: fence manifest list write: {e}")))?;
        lw.close()
            .await
            .map_err(|e| Error::Transfer(format!("iceberg: fence manifest list close: {e}")))?;
    }
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    let list_key = format!("{key_prefix}metadata/snap-{snapshot_id}-fence-a{attempt}-{nonce}.avro");
    let list_path = format!("{location}/metadata/snap-{snapshot_id}-fence-a{attempt}-{nonce}.avro");
    let list_bytes = std::mem::take(&mut *list_buf.lock().expect("fence list buf"));
    s3.put_object(&list_key, list_bytes).await?;

    let mut summary_props = HashMap::from([
        ("added-data-files".to_string(), "0".to_string()),
        ("added-records".to_string(), "0".to_string()),
        ("added-files-size".to_string(), "0".to_string()),
        ("changed-partition-count".to_string(), "0".to_string()),
    ]);
    if let Some(parent_snap) = meta.current_snapshot() {
        // Carry forward ONLY `total-*` keys already present on the parent
        // snapshot; never invent "0" for missing totals on a populated parent
        // because `ice_read::row_estimate` trusts `total-records` over manifest sums.
        for (k, v) in &parent_snap.summary().additional_properties {
            if k.starts_with("total-") {
                summary_props.insert(k.clone(), v.clone());
            }
        }
    } else {
        for k in [
            "total-data-files",
            "total-files-size",
            "total-records",
            "total-delete-files",
            "total-position-deletes",
            "total-equality-deletes",
        ] {
            summary_props.insert(k.to_string(), "0".to_string());
        }
    }

    let snapshot = Snapshot::builder()
        .with_manifest_list(list_path)
        .with_snapshot_id(snapshot_id)
        .with_parent_snapshot_id(parent)
        .with_sequence_number(seq)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: summary_props,
        })
        .with_schema_id(meta.current_schema_id())
        .with_timestamp_ms(snapshot_ts(meta))
        .build();
    let reqs = vec![
        TableRequirement::UuidMatch { uuid: meta.uuid() },
        TableRequirement::RefSnapshotIdMatch {
            r#ref: MAIN_BRANCH.to_string(),
            snapshot_id: parent,
        },
    ];
    let upds = vec![
        TableUpdate::AddSnapshot { snapshot },
        TableUpdate::SetSnapshotRef {
            ref_name: MAIN_BRANCH.to_string(),
            reference: SnapshotReference::new(
                snapshot_id,
                SnapshotRetention::branch(None, None, None),
            ),
        },
        TableUpdate::SetProperties {
            updates: HashMap::from([(
                crate::ice_marker::EPOCH_PROP_KEY.to_string(),
                lease.to_prop_value(),
            )]),
        },
    ];
    match conn.commit_table_meta(table, &reqs, &upds).await {
        Ok(res) => Ok((res, snapshot_id, Some(list_key))),
        Err(e) => {
            let _ = s3.delete(&list_key).await;
            Err(e)
        }
    }
}

/// Return `Some(snap_id)` ONLY if `meta` contains one of our attempted fence
/// snapshots in `tried` AND that committed snapshot itself has
/// `parent_snapshot_id().is_none()`. If an old writer committed data before
/// a 409 retry of our fence landed, our fence snapshot sits on top of that
/// data (`parent_snapshot_id().is_some()`), so this returns `None` and the
/// `flipped` guard will refuse to overwrite committed rows.
fn zero_parent_fence_snapshot_id(meta: &TableMetadata, tried: &[i64]) -> Option<i64> {
    tried.iter().rev().copied().find_map(|id| {
        meta.snapshot_by_id(id)
            .filter(|s| s.parent_snapshot_id().is_none())
            .map(|_| id)
    })
}

/// Atomically fence an already-loaded table with `lease` using the single-`meta`
/// check/commit invariant. Returns the resulting [`LoadedTable`] and, if a fence
/// snapshot we committed itself had no parent snapshot, its snapshot id.
async fn fence_table_epoch_loaded_with_id(
    conn: &IcebergConn,
    table: &str,
    mut loaded: LoadedTable,
    lease: &crate::ice_marker::EpochLease,
) -> Result<(LoadedTable, Option<i64>)> {
    let mut tried: Vec<i64> = Vec::new();
    for attempt in 0..3u32 {
        crate::ice_marker::check_epoch_props(loaded.metadata.properties(), lease)?;
        if crate::ice_marker::parse_table_epoch_strict(loaded.metadata.properties())?
            .is_some_and(|c| c.matches(lease))
        {
            let zp = zero_parent_fence_snapshot_id(&loaded.metadata, &tried);
            return Ok((loaded, zp));
        }
        let (s3, location, key_prefix, _) = storage_for(conn, &loaded.metadata, &loaded.vended)?;
        let (res, snap_id, list_key) = commit_epoch_fence_once(
            conn,
            table,
            &s3,
            &location,
            &key_prefix,
            &loaded.metadata,
            lease,
            attempt,
        )
        .await?;
        tried.push(snap_id);
        match res {
            CommitTryMeta::Done(Some(new_meta)) => {
                let zp = zero_parent_fence_snapshot_id(&new_meta, &tried);
                loaded.metadata = new_meta;
                return Ok((loaded, zp));
            }
            CommitTryMeta::Done(None) => {
                let fresh = conn.load_table(table).await?.ok_or_else(|| {
                    Error::Transfer(format!("iceberg: table '{table}' vanished after epoch fence"))
                })?;
                crate::ice_marker::check_epoch_props(fresh.metadata.properties(), lease)?;
                let zp = zero_parent_fence_snapshot_id(&fresh.metadata, &tried);
                return Ok((fresh, zp));
            }
            CommitTryMeta::Conflict => {
                if let Some(k) = &list_key {
                    let _ = s3.delete(k).await;
                }
                loaded = conn.load_table(table).await?.ok_or_else(|| {
                    Error::Transfer(format!(
                        "iceberg: table '{table}' vanished during epoch fence conflict"
                    ))
                })?;
                crate::ice_marker::check_epoch_props(loaded.metadata.properties(), lease)?;
                if tried.iter().any(|id| snapshot_landed(&loaded.metadata, *id)) {
                    let zp = zero_parent_fence_snapshot_id(&loaded.metadata, &tried);
                    return Ok((loaded, zp));
                }
            }
            CommitTryMeta::Unknown(e) => {
                let fresh = conn.load_table(table).await?.ok_or_else(|| {
                    Error::Transfer(format!(
                        "iceberg: table '{table}' vanished after ambiguous epoch fence"
                    ))
                })?;
                crate::ice_marker::check_epoch_props(fresh.metadata.properties(), lease)?;
                if tried.iter().any(|id| snapshot_landed(&fresh.metadata, *id))
                    || crate::ice_marker::parse_table_epoch_strict(fresh.metadata.properties())?
                        .is_some_and(|c| c.matches(lease))
                {
                    let zp = zero_parent_fence_snapshot_id(&fresh.metadata, &tried);
                    return Ok((fresh, zp));
                }
                if attempt == 2 {
                    return Err(e);
                }
                tokio::time::sleep(std::time::Duration::from_millis(250u64 << attempt)).await;
                loaded = fresh;
            }
        }
    }
    Err(Error::Transfer(format!(
        "iceberg: epoch fence on '{table}' conflicted 3 times — re-run"
    )))
}

/// Atomically fence an already-loaded table with `lease` using the single-`meta`
/// check/commit invariant. Returns the resulting [`LoadedTable`] so callers can
/// inspect watermarks and properties from that exact metadata.
async fn fence_table_epoch_loaded(
    conn: &IcebergConn,
    table: &str,
    loaded: LoadedTable,
    lease: &crate::ice_marker::EpochLease,
) -> Result<LoadedTable> {
    Ok(fence_table_epoch_loaded_with_id(conn, table, loaded, lease)
        .await?
        .0)
}

pub(crate) async fn fence_table_epoch(
    conn: &IcebergConn,
    table: &str,
    lease: &crate::ice_marker::EpochLease,
) -> Result<LoadedTable> {
    let bare = table.rsplit_once('.').map_or(table, |(_, t)| t);
    let loaded = conn.load_table(bare).await?.ok_or_else(|| {
        Error::Transfer(format!("iceberg: table '{bare}' does not exist to fence"))
    })?;
    fence_table_epoch_loaded(conn, bare, loaded, lease).await
}

/// Read a table's current `apitap.epoch` value (0 if absent) and all `v:2`
/// marker epochs currently present on either `CatalogProperties` or
/// `ObjectStore`.
async fn read_loaded_table_epochs(
    conn: &IcebergConn,
    loaded: &LoadedTable,
) -> Result<(u64, Vec<u64>)> {
    let table_epoch = crate::ice_marker::parse_table_epoch_strict(loaded.metadata.properties())?
        .map(|l| l.epoch)
        .unwrap_or(0);
    let mut marker_epochs = Vec::new();
    let (s3, _location, key_prefix, s3_tables_managed) =
        storage_for(conn, &loaded.metadata, &loaded.vended)?;
    if s3_tables_managed {
        for (k, v) in loaded.metadata.properties() {
            if k.starts_with(RUN_CLAIM_PROP_PREFIX) {
                if let crate::ice_marker::ParsedRunMarker::V2(m) =
                    crate::ice_marker::parse_run_marker(v)
                {
                    marker_epochs.push(m.epoch);
                }
            }
        }
    } else {
        let prefix = format!("{key_prefix}metadata/apitap-runs/");
        for key in s3.list(&prefix).await? {
            if let Some((bytes, _)) = s3.get_object_with_etag(&key).await? {
                if let crate::ice_marker::ParsedRunMarker::V2(m) =
                    crate::ice_marker::parse_run_marker_bytes(&bytes)
                {
                    marker_epochs.push(m.epoch);
                }
            }
        }
    }
    Ok((table_epoch, marker_epochs))
}

/// Compute `max(all table apitap.epoch (missing = 0), all v:2 marker epochs) + 1`
/// across a group of destination tables using bounded concurrency.
pub(crate) async fn compute_group_next_epoch(conn: &IcebergConn, tables: &[&str]) -> Result<u64> {
    use futures::stream::StreamExt as _;
    let conc = crate::logbased::ice_recovery::ice_meta_concurrency(tables.iter().copied());
    let results: Vec<Result<(u64, Vec<u64>)>> = futures::stream::iter(tables.iter().copied())
        .map(|raw| async move {
            let bare = raw.rsplit_once('.').map_or(raw, |(_, t)| t);
            let Some(loaded) = conn.load_table(bare).await? else {
                return Ok((0, Vec::new()));
            };
            read_loaded_table_epochs(conn, &loaded).await
        })
        .buffered(conc)
        .collect()
        .await;
    let mut table_epochs = Vec::with_capacity(results.len());
    let mut marker_epochs = Vec::new();
    for r in results {
        let (te, mes) = r?;
        table_epochs.push(te);
        marker_epochs.extend(mes);
    }
    Ok(crate::ice_marker::compute_next_epoch(
        table_epochs,
        marker_epochs,
    ))
}

fn build_ice_guard_for_loaded(
    conn: &IcebergConn,
    bare: &str,
    loaded: &LoadedTable,
    holder: &str,
    epoch: u64,
    takeover: bool,
    commit_mu: Option<Arc<tokio::sync::Mutex<()>>>,
) -> Result<(IceGuard, bool)> {
    let (s3, _location, key_prefix, s3_tables_managed) =
        storage_for(conn, &loaded.metadata, &loaded.vended)?;
    let label = format!("{}.{}", conn.namespace_display(), bare);
    let backend = if s3_tables_managed {
        IceGuardBackend::CatalogProperties {
            conn: conn.clone(),
            table: bare.to_string(),
            commit_mu,
        }
    } else {
        IceGuardBackend::ObjectStore {
            s3,
            prefix: format!("{key_prefix}metadata/apitap-runs/"),
        }
    };
    let guard = IceGuard {
        backend,
        label,
        holder: holder.to_string(),
        epoch,
        takeover,
        catalog_scope: conn.catalog_scope(),
        created_etags: Arc::new(Mutex::new(HashMap::new())),
        epoch_conn: Some((conn.clone(), bare.to_string())),
    };
    Ok((guard, s3_tables_managed))
}

struct TableMarkerEntry {
    guard: IceGuard,
    announced: Option<crate::guard::Announced>,
    keeper: Option<crate::ice_marker::MarkerKeeper>,
    cat_commit_mu: Arc<tokio::sync::Mutex<()>>,
    s3_tables_managed: bool,
}

impl Drop for TableMarkerEntry {
    fn drop(&mut self) {
        let _ = self.keeper.take();
        if let Some(a) = self.announced.take() {
            a.abandon();
        }
    }
}

/// Group-wide `v:2` run marker and renewal coordinator for an Iceberg CDC
/// initial bootstrap group. Holds our markers across all existing tables up
/// front and every newly created table immediately after `create_table`,
/// keeping renewals alive until after the final group watermark commit (or
/// releasing them cleanly on graceful stop / fenced cleanup).
pub(crate) struct GroupMarkerHandle {
    conn: IcebergConn,
    run: crate::naming::RunId,
    lease: crate::ice_marker::EpochLease,
    fence_signal: crate::ice_marker::FenceSignal,
    entries: tokio::sync::Mutex<std::collections::BTreeMap<String, TableMarkerEntry>>,
    interval_override: Option<std::time::Duration>,
}

impl GroupMarkerHandle {
    pub(crate) fn new(
        conn: IcebergConn,
        run: crate::naming::RunId,
        lease: crate::ice_marker::EpochLease,
        fence_signal: crate::ice_marker::FenceSignal,
    ) -> Arc<Self> {
        Self::with_interval_override(conn, run, lease, fence_signal, None)
    }

    pub(crate) fn with_interval_override(
        conn: IcebergConn,
        run: crate::naming::RunId,
        lease: crate::ice_marker::EpochLease,
        fence_signal: crate::ice_marker::FenceSignal,
        interval_override: Option<std::time::Duration>,
    ) -> Arc<Self> {
        Arc::new(Self {
            conn,
            run,
            lease,
            fence_signal,
            entries: tokio::sync::Mutex::new(std::collections::BTreeMap::new()),
            interval_override,
        })
    }

    pub(crate) fn lease(&self) -> &crate::ice_marker::EpochLease {
        &self.lease
    }

    pub(crate) fn fence_signal(&self) -> crate::ice_marker::FenceSignal {
        self.fence_signal.clone()
    }

    /// Announce our `v:2` markers concurrently across all existing group tables,
    /// then run a post-announce peer re-check. If any announcement fails or a
    /// peer marker is detected, release all of our own markers immediately and
    /// return the error.
    pub(crate) async fn start_and_verify(
        conn: IcebergConn,
        run: crate::naming::RunId,
        lease: crate::ice_marker::EpochLease,
        fence_signal: crate::ice_marker::FenceSignal,
        existing_tables: &[(String, LoadedTable)],
        interval_override: Option<std::time::Duration>,
    ) -> Result<Arc<Self>> {
        use futures::stream::StreamExt as _;
        let gm = Self::with_interval_override(conn, run, lease, fence_signal, interval_override);
        let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
            existing_tables.iter().map(|(t, _)| t.as_str()),
        );
        let results: Vec<Result<Arc<tokio::sync::Mutex<()>>>> =
            futures::stream::iter(existing_tables.iter())
                .map(|(t, loaded)| {
                    let gm = Arc::clone(&gm);
                    async move { gm.mark_table_loaded(t, loaded).await }
                })
                .buffer_unordered(conc)
                .collect()
                .await;
        if let Some(e) = crate::logbased::ice_recovery::first_error_prefer_fenced(results) {
            gm.release_all(false).await;
            return Err(e);
        }
        if let Err(e) = gm.verify_no_peers().await {
            gm.release_all(false).await;
            return Err(e);
        }
        Ok(gm)
    }

    /// Re-scan all currently marked tables (outside the `entries` mutex) to
    /// catch simultaneous cold starts that both observed `Clean`.
    pub(crate) async fn verify_no_peers(&self) -> Result<()> {
        use futures::stream::StreamExt as _;
        let snapshot: Vec<(String, IceGuard)> = {
            let map = self.entries.lock().await;
            map.iter()
                .map(|(bare, entry)| (bare.clone(), entry.guard.clone()))
                .collect()
        };
        if snapshot.is_empty() {
            return Ok(());
        }
        let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
            snapshot.iter().map(|(bare, _)| bare.as_str()),
        );
        let run = &self.run;
        let results: Vec<Result<()>> = futures::stream::iter(snapshot.into_iter())
            .map(|(bare, guard)| async move { check_iceberg_peers_v2_aware(&guard, &bare, run).await })
            .buffer_unordered(conc)
            .collect()
            .await;
        if let Some(e) = crate::logbased::ice_recovery::first_error_prefer_fenced(results) {
            return Err(e);
        }
        Ok(())
    }

    /// Idempotently announce our `v:2` marker and start its `MarkerKeeper` on
    /// `table` without holding `self.entries` across network I/O. Returns the
    /// per-table commit mutex shared with `CatalogProperties` renewals (unused
    /// on `ObjectStore`).
    pub(crate) async fn mark_table_loaded(
        &self,
        table: &str,
        loaded: &LoadedTable,
    ) -> Result<Arc<tokio::sync::Mutex<()>>> {
        let bare = table.rsplit_once('.').map_or(table, |(_, t)| t).to_string();
        {
            let map = self.entries.lock().await;
            if let Some(existing) = map.get(&bare) {
                return Ok(Arc::clone(&existing.cat_commit_mu));
            }
        }
        let cat_commit_mu = Arc::new(tokio::sync::Mutex::new(()));
        let (guard, s3_tables_managed) = build_ice_guard_for_loaded(
            &self.conn,
            &bare,
            loaded,
            &self.lease.holder,
            self.lease.epoch,
            self.lease.from_takeover,
            s3_tables_managed_mu(&cat_commit_mu),
        )?;
        let a = crate::guard::announce(&guard, &bare, &self.run).await?;
        let marker_names: Vec<String> = a.names().to_vec();
        let mut map = self.entries.lock().await;
        if let Some(existing) = map.get(&bare) {
            a.abandon();
            return Ok(Arc::clone(&existing.cat_commit_mu));
        }
        let keeper = guard.start_keeper_with(
            &marker_names,
            Some(crate::ice_marker::epoch_hook_for(&self.lease)),
            self.fence_signal.clone(),
            self.interval_override,
        );
        map.insert(
            bare,
            TableMarkerEntry {
                guard,
                announced: Some(a),
                keeper,
                cat_commit_mu: Arc::clone(&cat_commit_mu),
                s3_tables_managed,
            },
        );
        Ok(cat_commit_mu)
    }

    /// Acquire the per-attempt commit mutex ONLY when `table` uses
    /// `CatalogProperties`. Returns `None` on `ObjectStore` so slow catalog
    /// commits never block S3/GCS renewals.
    pub(crate) async fn lock_catalog_commit(
        &self,
        table: &str,
    ) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let bare = table.rsplit_once('.').map_or(table, |(_, t)| t);
        let maybe_mu = {
            let map = self.entries.lock().await;
            map.get(bare)
                .filter(|e| e.s3_tables_managed)
                .map(|e| Arc::clone(&e.cat_commit_mu))
        };
        match maybe_mu {
            Some(mu) => Some(mu.lock_owned().await),
            None => None,
        }
    }

    pub(crate) async fn is_own_marker(&self, table: &str, raw: &str) -> bool {
        let bare = table.rsplit_once('.').map_or(table, |(_, t)| t);
        let map = self.entries.lock().await;
        map.get(bare)
            .and_then(|e| e.announced.as_ref())
            .is_some_and(|a| a.names().iter().any(|n| n == raw || raw.ends_with(n)))
    }

    /// Stop and join all keepers concurrently, then release all held markers
    /// concurrently with bounded concurrency (`ice_meta_concurrency`). During
    /// process exit, both `owned_only` and normal releases are bounded by
    /// `exit_remaining(PROCESS_EXIT_BUDGET)`.
    pub(crate) async fn release_all(&self, owned_only: bool) {
        use futures::stream::StreamExt as _;
        let mut drained: Vec<(String, TableMarkerEntry)> = {
            let mut map = self.entries.lock().await;
            std::mem::take(&mut *map).into_iter().collect()
        };
        if drained.is_empty() {
            return;
        }
        let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
            drained.iter().map(|(bare, _)| bare.as_str()),
        );
        // Phase 1: stop and join every keeper concurrently first.
        let keepers: Vec<crate::ice_marker::MarkerKeeper> = drained
            .iter_mut()
            .filter_map(|(_, entry)| entry.keeper.take())
            .collect();
        futures::future::join_all(keepers.into_iter().map(|mut k| async move {
            k.stop().await;
        }))
        .await;

        // Phase 2: release every marker concurrently, bounded by exit cleanup budget.
        let exiting = crate::shutdown::process_exit_requested();
        let exit_budget = exiting.then(|| {
            crate::shutdown::exit_cleanup_budget(crate::shutdown::PROCESS_EXIT_BUDGET)
        });
        if exit_budget.is_some_and(|rem| rem.is_zero()) {
            for (_, mut entry) in drained {
                if let Some(a) = entry.announced.take() {
                    a.abandon();
                }
            }
            return;
        }
        let holder = self.lease.holder.clone();
        let epoch = self.lease.epoch;
        let deadline = exit_budget.map(|rem| tokio::time::Instant::now() + rem);
        let release_fut = futures::stream::iter(drained.into_iter())
            .map(|(_, mut entry)| {
                let holder = holder.clone();
                async move {
                    let Some(a) = entry.announced.take() else {
                        return;
                    };
                    if owned_only {
                        let guard = &entry.guard;
                        let h = &holder;
                        let res = crate::guard::release_checked(guard, a, |name| async move {
                            let read_res = match deadline {
                                Some(dl) => {
                                    let left = dl.saturating_duration_since(tokio::time::Instant::now());
                                    if left.is_zero() {
                                        return false;
                                    }
                                    match tokio::time::timeout(left, guard.read_marker_raw(&name)).await {
                                        Ok(r) => r,
                                        Err(_) => return false,
                                    }
                                }
                                None => guard.read_marker_raw(&name).await,
                            };
                            match read_res {
                                Ok(Some(bytes)) => matches!(
                                    crate::ice_marker::parse_run_marker_bytes(&bytes),
                                    crate::ice_marker::ParsedRunMarker::V2(m)
                                        if m.holder == *h && m.epoch == epoch
                                ),
                                _ => false,
                            }
                        })
                        .await;
                        if let Err(a) = res {
                            a.abandon();
                        }
                    } else if let Some(dl) = deadline {
                        let rem = dl.saturating_duration_since(tokio::time::Instant::now());
                        if let Err(a) = crate::guard::release_with_timeout(&entry.guard, a, rem).await {
                            a.abandon();
                        }
                    } else if let Err(a) = crate::guard::release(&entry.guard, a).await {
                        a.abandon();
                    }
                }
            })
            .buffer_unordered(conc)
            .collect::<Vec<()>>();
        if let Some(rem) = exit_budget {
            let _ = tokio::time::timeout(rem, release_fut).await;
        } else {
            release_fut.await;
        }
    }
}

fn s3_tables_managed_mu(mu: &Arc<tokio::sync::Mutex<()>>) -> Option<Arc<tokio::sync::Mutex<()>>> {
    Some(Arc::clone(mu))
}

#[derive(Debug, Clone)]
pub(crate) struct DeadMarker {
    pub(crate) table: String,
    pub(crate) raw: String,
    pub(crate) obs_key: String,
    pub(crate) marker: crate::ice_marker::RunMarkerV2,
}

pub(crate) enum GroupMarkerScan {
    Clean {
        existing_tables: Vec<(String, LoadedTable)>,
        next_epoch: u64,
    },
    NeedsTakeover {
        existing_tables: Vec<(String, LoadedTable)>,
        dead_markers: Vec<DeadMarker>,
        next_epoch: u64,
    },
}

pub(crate) enum TakeoverOutcome {
    Ready {
        lease: crate::ice_marker::EpochLease,
        group_markers: Arc<GroupMarkerHandle>,
        #[allow(dead_code)]
        fenced_tables: HashMap<String, LoadedTable>,
    },
    CompleteWatermarksResume {
        fenced_tables: HashMap<String, LoadedTable>,
    },
}

struct TableMarkerScan {
    table: String,
    loaded: Option<LoadedTable>,
    table_epoch: u64,
    marker_epochs: Vec<u64>,
    active: Vec<(String, crate::ice_marker::RunMarkerV2, std::time::Duration, std::time::Duration)>,
    dead: Vec<DeadMarker>,
}

/// Inspect all group tables in deterministic sorted order with bounded
/// concurrency. Classifies blocking markers strictly using `guard::inspect_peers`
/// and fresh reads fed to the process-local monotonic `ProofOfDeath` observer.
///
/// Legacy `<= 0.75.21` markers, invalid JSON markers, and `v:2` markers with
/// `epoch == 0` (Append/Merge without `apitap.epoch` fencing) are NEVER
/// auto-recoverable and always return the manual refusal immediately.
fn take_legacy_refusal(legacy_refusal: &mut Option<Error>, label: &str) -> Error {
    legacy_refusal.take().unwrap_or_else(|| {
        Error::Locked(format!(
            "{label}: another apitap run holds a non-recoverable marker on this table"
        ))
    })
}

/// Re-read a stale completed-bootstrap `v:2` marker immediately before
/// deleting it on the fast path (zero fence commit). Deletes strictly when the
/// re-read still matches `(expected.epoch, expected.holder)` with
/// `takeover == false`. Returns `true` if the marker is now gone (deleted or
/// vanished), `false` if it changed or deletion failed.
async fn try_fast_delete_stale_completed_marker(
    guard: &IceGuard,
    raw: &str,
    obs_key: &str,
    expected: &crate::ice_marker::RunMarkerV2,
    observer: &crate::ice_marker::ProofOfDeath,
) -> bool {
    use crate::guard::GuardStore as _;
    let re_read = match guard.read_marker_raw(raw).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            observer.clear(obs_key);
            return true;
        }
        Err(e) => {
            let msg = format!(
                "iceberg: could not re-read stale marker on '{}' before fast cleanup ({e}); leaving untouched",
                guard.label
            );
            crate::progress::note(&msg);
            eprintln!("[iceberg] {msg}");
            return false;
        }
    };
    let still_eligible = matches!(
        crate::ice_marker::parse_run_marker_bytes(&re_read),
        crate::ice_marker::ParsedRunMarker::V2(m)
            if m.is_auto_recoverable()
                && !m.takeover
                && m.epoch == expected.epoch
                && m.holder == expected.holder
    );
    if !still_eligible {
        return false;
    }
    match guard.drop_object(raw).await {
        Ok(()) => {
            observer.clear(obs_key);
            true
        }
        Err(e) => {
            let msg = format!(
                "iceberg: could not delete stale completed marker on '{}' ({e}); continuing",
                guard.label
            );
            crate::progress::note(&msg);
            eprintln!("[iceberg] {msg}");
            false
        }
    }
}

/// Fast-path stale marker cleanup for `ResumeAfterPendingBootstrap` (complete
/// group watermarks only; NEVER called on steady-state `NormalDrain`). Deletes
/// ONLY `v:2` markers with `epoch >= 1`, `takeover == false`, and
/// `(marker.epoch, marker.holder) == table.apitap.epoch`, re-reading right
/// before delete, with ZERO fence commits. Returns bare table names whose
/// catalog properties changed so `IceStore` can invalidate cached metadata.
pub(crate) async fn cleanup_stale_markers_on_resume_pending(
    conn: &IcebergConn,
    tables: &[&str],
    run: &crate::naming::RunId,
    observer: &crate::ice_marker::ProofOfDeath,
) -> Vec<String> {
    use futures::stream::StreamExt as _;
    let mut sorted: Vec<String> = tables
        .iter()
        .map(|raw| raw.rsplit_once('.').map_or(*raw, |(_, t)| t).to_string())
        .collect();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.is_empty() {
        return Vec::new();
    }
    let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
        sorted.iter().map(String::as_str),
    );
    let results: Vec<Option<String>> = futures::stream::iter(sorted.into_iter())
        .map(|bare| async move {
            let Ok(Some(loaded)) = conn.load_table(&bare).await else {
                return None;
            };
            let Ok(Some(table_lease)) =
                crate::ice_marker::parse_table_epoch_strict(loaded.metadata.properties())
            else {
                return None;
            };
            if table_lease.epoch == 0 {
                return None;
            }
            let Ok((guard, s3_tables_managed)) =
                build_ice_guard_for_loaded(conn, &bare, &loaded, run.token(), 0, false, None)
            else {
                return None;
            };
            let Ok(inspection) = crate::guard::inspect_peers(&guard, &bare, run).await else {
                return None;
            };
            let mut deleted_prop = false;
            for pb in &inspection.blockers {
                if pb.is_legacy_name {
                    continue;
                }
                let marker_name = match &guard.backend {
                    IceGuardBackend::ObjectStore { prefix: p, .. } => {
                        pb.raw.strip_prefix(p).unwrap_or(&pb.raw)
                    }
                    IceGuardBackend::CatalogProperties { .. } => pb
                        .raw
                        .strip_prefix(RUN_CLAIM_PROP_PREFIX)
                        .unwrap_or(&pb.raw),
                };
                let obs_key = crate::ice_marker::observer_key(
                    &guard.catalog_scope,
                    &guard.label,
                    marker_name,
                );
                let Ok(Some(bytes)) = guard.read_marker_raw(&pb.raw).await else {
                    continue;
                };
                if let crate::ice_marker::ParsedRunMarker::V2(m) =
                    crate::ice_marker::parse_run_marker_bytes(&bytes)
                {
                    if m.is_auto_recoverable()
                        && !m.takeover
                        && m.epoch == table_lease.epoch
                        && m.holder == table_lease.holder
                        && try_fast_delete_stale_completed_marker(
                            &guard, &pb.raw, &obs_key, &m, observer,
                        )
                        .await
                        && s3_tables_managed
                    {
                        deleted_prop = true;
                    }
                }
            }
            deleted_prop.then_some(bare)
        })
        .buffer_unordered(conc)
        .collect()
        .await;
    results.into_iter().flatten().collect()
}

pub(crate) async fn inspect_group_run_markers(
    conn: &IcebergConn,
    tables: &[&str],
    run: &crate::naming::RunId,
    observer: &crate::ice_marker::ProofOfDeath,
    now: std::time::Instant,
) -> Result<GroupMarkerScan> {
    inspect_group_run_markers_with(conn, tables, run, observer, now, false).await
}

async fn inspect_group_run_markers_with(
    conn: &IcebergConn,
    tables: &[&str],
    run: &crate::naming::RunId,
    observer: &crate::ice_marker::ProofOfDeath,
    now: std::time::Instant,
    allow_completed_bootstrap_fast_cleanup: bool,
) -> Result<GroupMarkerScan> {
    use futures::stream::StreamExt as _;
    let mut sorted: Vec<String> = tables
        .iter()
        .map(|raw| raw.rsplit_once('.').map_or(*raw, |(_, t)| t).to_string())
        .collect();
    sorted.sort_unstable();
    sorted.dedup();
    let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
        sorted.iter().map(String::as_str),
    );
    let results: Vec<Result<TableMarkerScan>> = futures::stream::iter(sorted.into_iter())
        .map(|bare| async move {
            let prefix = crate::ice_marker::observer_table_prefix(
                &conn.catalog_scope(),
                &format!("{}.{}", conn.namespace_display(), bare),
            );
            let Some(loaded) = conn.load_table(&bare).await? else {
                observer.clear_prefix(&prefix);
                return Ok(TableMarkerScan {
                    table: bare,
                    loaded: None,
                    table_epoch: 0,
                    marker_epochs: Vec::new(),
                    active: Vec::new(),
                    dead: Vec::new(),
                });
            };
            let table_lease =
                crate::ice_marker::parse_table_epoch_strict(loaded.metadata.properties())?;
            let table_epoch = table_lease.as_ref().map(|l| l.epoch).unwrap_or(0);
            let has_watermark = loaded
                .metadata
                .properties()
                .keys()
                .any(|k| k.starts_with("apitap.watermark."));
            let has_open_bootstrap_pending = loaded
                .metadata
                .properties()
                .iter()
                .any(|(k, v)| {
                    k.starts_with("apitap.bootstrap-pending.") && !is_bootstrap_pending_closed(v)
                });
            let (guard, _) = build_ice_guard_for_loaded(
                conn,
                &bare,
                &loaded,
                run.token(),
                0,
                false,
                None,
            )?;
            let crate::guard::PeerInspection {
                blockers,
                mut legacy_refusal,
            } = crate::guard::inspect_peers(&guard, &bare, run).await?;
            let mut marker_epochs = Vec::new();
            let mut active = Vec::new();
            let mut dead = Vec::new();
            let mut live_keys = std::collections::HashSet::new();
            for pb in &blockers {
                if pb.is_legacy_name {
                    observer.clear_prefix(&prefix);
                    return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label));
                }
                let marker_name = match &guard.backend {
                    IceGuardBackend::ObjectStore { prefix: p, .. } => {
                        pb.raw.strip_prefix(p).unwrap_or(&pb.raw)
                    }
                    IceGuardBackend::CatalogProperties { .. } => pb
                        .raw
                        .strip_prefix(RUN_CLAIM_PROP_PREFIX)
                        .unwrap_or(&pb.raw),
                };
                let obs_key = crate::ice_marker::observer_key(
                    &guard.catalog_scope,
                    &guard.label,
                    marker_name,
                );
                let Some(bytes) = guard.read_marker_raw(&pb.raw).await? else {
                    observer.clear(&obs_key);
                    continue;
                };
                match crate::ice_marker::parse_run_marker_bytes(&bytes) {
                    crate::ice_marker::ParsedRunMarker::V2(m) if m.is_auto_recoverable() => {
                        // Fast-path stale completed-bootstrap marker cleanup:
                        // requires watermark present, NO open
                        // apitap.bootstrap-pending.*, !marker.takeover, and
                        // exact (epoch, holder) == table.apitap.epoch; re-reads
                        // before delete and performs zero fence commits.
                        if allow_completed_bootstrap_fast_cleanup
                            && has_watermark
                            && !has_open_bootstrap_pending
                            && !m.takeover
                            && table_lease
                                .as_ref()
                                .is_some_and(|tl| tl.epoch == m.epoch && tl.holder == m.holder)
                            && try_fast_delete_stale_completed_marker(
                                &guard, &pb.raw, &obs_key, &m, observer,
                            )
                            .await
                        {
                            continue;
                        }
                        marker_epochs.push(m.epoch);
                        live_keys.insert(obs_key.clone());
                        match observer.observe_at(&obs_key, &m, now) {
                            crate::ice_marker::LivenessVerdict::Alive {
                                marker,
                                observed_for,
                                dead_after,
                            } => {
                                active.push((guard.label.clone(), marker, observed_for, dead_after));
                            }
                            crate::ice_marker::LivenessVerdict::ProvenDead { marker, .. } => {
                                dead.push(DeadMarker {
                                    table: bare.clone(),
                                    raw: pb.raw.clone(),
                                    obs_key,
                                    marker,
                                });
                            }
                            crate::ice_marker::LivenessVerdict::LegacyManualOnly => {
                                return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label));
                            }
                        }
                    }
                    crate::ice_marker::ParsedRunMarker::V2(_)
                    | crate::ice_marker::ParsedRunMarker::Legacy
                    | crate::ice_marker::ParsedRunMarker::Invalid(_) => {
                        // `epoch == 0` (Append/Merge), legacy <= 0.75.21, or invalid
                        // markers are NEVER auto-recoverable.
                        observer.clear(&obs_key);
                        return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label));
                    }
                }
            }
            observer.retain_prefix(&prefix, &live_keys);
            Ok(TableMarkerScan {
                table: bare,
                loaded: Some(loaded),
                table_epoch,
                marker_epochs,
                active,
                dead,
            })
        })
        .buffered(conc)
        .collect()
        .await;

    let mut existing_tables = Vec::new();
    let mut table_epochs = Vec::new();
    let mut marker_epochs = Vec::new();
    let mut active_blockers = Vec::new();
    let mut dead_markers = Vec::new();
    for r in results {
        let scan = r?;
        table_epochs.push(scan.table_epoch);
        marker_epochs.extend(scan.marker_epochs);
        if let Some(loaded) = scan.loaded {
            existing_tables.push((scan.table, loaded));
        }
        active_blockers.extend(scan.active);
        dead_markers.extend(scan.dead);
    }
    if let Some((label, marker, observed_for, _)) = active_blockers
        .into_iter()
        .max_by_key(|(_, _, _, dead_after)| *dead_after)
    {
        return Err(crate::ice_marker::v2_active_lock_error(
            &label,
            &marker,
            observed_for,
        ));
    }
    let next_epoch = crate::ice_marker::compute_next_epoch(table_epochs, marker_epochs);
    if dead_markers.is_empty() {
        Ok(GroupMarkerScan::Clean {
            existing_tables,
            next_epoch,
        })
    } else {
        Ok(GroupMarkerScan::NeedsTakeover {
            existing_tables,
            dead_markers,
            next_epoch,
        })
    }
}

/// Delete proven-dead markers matching their exact `(holder, epoch)` while
/// holding the per-attempt `CatalogProperties` mutex when applicable.
/// Never touches `data/{old_run_id}-*` files.
async fn delete_dead_markers(
    conn: &IcebergConn,
    loaded_by_table: &HashMap<String, LoadedTable>,
    dead_markers: &[DeadMarker],
    observer: &crate::ice_marker::ProofOfDeath,
    group_markers: Option<&GroupMarkerHandle>,
    cat_mu_override: Option<&Arc<tokio::sync::Mutex<()>>>,
) -> Result<()> {
    use crate::guard::GuardStore as _;
    for dm in dead_markers {
        if let Some(gm) = group_markers {
            if gm.is_own_marker(&dm.table, &dm.raw).await {
                continue;
            }
        }
        let Some(loaded) = loaded_by_table.get(&dm.table) else {
            observer.clear(&dm.obs_key);
            continue;
        };
        let (guard, s3_tables_managed) = build_ice_guard_for_loaded(
            conn,
            &dm.table,
            loaded,
            &dm.marker.holder,
            dm.marker.epoch,
            dm.marker.takeover,
            None,
        )?;
        let _gm_guard = match group_markers {
            Some(gm) => gm.lock_catalog_commit(&dm.table).await,
            None => None,
        };
        let _local_guard = match (group_markers, cat_mu_override, s3_tables_managed) {
            (None, Some(mu), true) => Some(mu.lock().await),
            _ => None,
        };
        if let Some(bytes) = guard.read_marker_raw(&dm.raw).await? {
            let still_same_dead = matches!(
                crate::ice_marker::parse_run_marker_bytes(&bytes),
                crate::ice_marker::ParsedRunMarker::V2(m)
                    if m.holder == dm.marker.holder && m.epoch == dm.marker.epoch
            );
            if still_same_dead {
                guard.drop_object(&dm.raw).await?;
            }
        }
        observer.clear(&dm.obs_key);
    }
    Ok(())
}

/// After fencing a table on `create_table` 409-won (or takeover `prepare()` on
/// a newly-appeared table), delete any lower-epoch `v:2` peer markers strictly
/// after our own marker is written, refusing legacy/`epoch == 0`/equal-or-higher
/// peer markers.
async fn cleanup_lower_epoch_peers_after_fence(
    conn: &IcebergConn,
    table: &str,
    loaded: &LoadedTable,
    run: &crate::naming::RunId,
    lease: &crate::ice_marker::EpochLease,
    group_markers: Option<&GroupMarkerHandle>,
    own_names: &[String],
    cat_mu_override: Option<&Arc<tokio::sync::Mutex<()>>>,
) -> Result<()> {
    use crate::guard::GuardStore as _;
    let bare = table.rsplit_once('.').map_or(table, |(_, t)| t);
    let (guard, s3_tables_managed) = build_ice_guard_for_loaded(
        conn,
        bare,
        loaded,
        &lease.holder,
        lease.epoch,
        lease.from_takeover,
        None,
    )?;
    let crate::guard::PeerInspection {
        blockers,
        mut legacy_refusal,
    } = crate::guard::inspect_peers(&guard, bare, run).await?;
    for pb in &blockers {
        if own_names.iter().any(|n| n == &pb.raw || pb.raw.ends_with(n)) {
            continue;
        }
        if let Some(gm) = group_markers {
            if gm.is_own_marker(bare, &pb.raw).await {
                continue;
            }
        }
        if pb.is_legacy_name {
            return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label));
        }
        let _gm_guard = match group_markers {
            Some(gm) => gm.lock_catalog_commit(bare).await,
            None => None,
        };
        let _local_guard = match (group_markers, cat_mu_override, s3_tables_managed) {
            (None, Some(mu), true) => Some(mu.lock().await),
            _ => None,
        };
        let Some(bytes) = guard.read_marker_raw(&pb.raw).await? else {
            continue;
        };
        match crate::ice_marker::parse_run_marker_bytes(&bytes) {
            crate::ice_marker::ParsedRunMarker::V2(m)
                if m.epoch >= 1 && m.epoch < lease.epoch =>
            {
                guard.drop_object(&pb.raw).await?;
            }
            crate::ice_marker::ParsedRunMarker::V2(m) if m.is_auto_recoverable() => {
                return Err(crate::ice_marker::v2_active_lock_error(
                    &guard.label,
                    &m,
                    std::time::Duration::ZERO,
                ));
            }
            _ => return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label)),
        }
    }
    Ok(())
}

/// Non-takeover `v:2`-aware peer check: returns `v2_active_lock_error` (zero
/// raw object path / zero delete instructions) for active `v:2` (`epoch >= 1`)
/// markers, and `legacy_refusal` for legacy / invalid / `epoch == 0` markers.
async fn check_iceberg_peers_v2_aware(
    guard: &IceGuard,
    bare: &str,
    run: &crate::naming::RunId,
) -> Result<()> {
    let crate::guard::PeerInspection {
        blockers,
        mut legacy_refusal,
    } = crate::guard::inspect_peers(guard, bare, run).await?;
    let mut active: Option<(crate::ice_marker::RunMarkerV2, std::time::Duration)> = None;
    for pb in &blockers {
        if pb.is_legacy_name {
            return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label));
        }
        let Some(bytes) = guard.read_marker_raw(&pb.raw).await? else {
            // Vanished mid-read; keep inspecting remaining peer markers.
            continue;
        };
        match crate::ice_marker::parse_run_marker_bytes(&bytes) {
            crate::ice_marker::ParsedRunMarker::V2(m) if m.is_auto_recoverable() => {
                let dead_after = m.dead_after();
                if active
                    .as_ref()
                    .is_none_or(|(_, prev)| dead_after > *prev)
                {
                    active = Some((m, dead_after));
                }
            }
            _ => return Err(take_legacy_refusal(&mut legacy_refusal, &guard.label)),
        }
    }
    if let Some((m, _)) = active {
        return Err(crate::ice_marker::v2_active_lock_error(
            &guard.label,
            &m,
            std::time::Duration::ZERO,
        ));
    }
    Ok(())
}

/// Strict Steps 2 -> 6 of B328 part B dead-holder takeover (Step 1 fresh
/// proof-of-death read already completed in [`inspect_group_run_markers`]):
/// 2. Fence ALL existing tables in deterministic sorted order (`t1 < t2 < ...`).
///    Abort immediately on `t1` race without touching `t2..tn`, markers, or slot.
/// 3. Check complete watermarks on the EXACT Step 2 metadata. If complete,
///    return `CompleteWatermarksResume` without dropping the slot or re-copying.
/// 4. Write OUR OWN `v:2` markers (and start keepers) on all existing tables.
/// 5. Delete ONLY the old holder's proven-dead markers (never old data files!).
/// 6. Conditionally drop the old Postgres replication slot LAST.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn execute_group_takeover<CheckWm, DropSlot, DropFut>(
    conn: &IcebergConn,
    run: &crate::naming::RunId,
    holder: String,
    mut existing_tables: Vec<(String, LoadedTable)>,
    dead_markers: Vec<DeadMarker>,
    my_epoch: u64,
    observer: &crate::ice_marker::ProofOfDeath,
    fence_signal: crate::ice_marker::FenceSignal,
    interval_override: Option<std::time::Duration>,
    check_complete_watermarks: CheckWm,
    drop_old_slot: DropSlot,
) -> Result<TakeoverOutcome>
where
    CheckWm: FnOnce(&HashMap<String, LoadedTable>) -> Result<bool>,
    DropSlot: FnOnce() -> DropFut,
    DropFut: std::future::Future<Output = Result<()>>,
{
    let lease = crate::ice_marker::EpochLease::for_takeover(my_epoch, holder)?;
    existing_tables.sort_by(|a, b| a.0.cmp(&b.0));

    // Step 2: fence every existing table sequentially in deterministic order.
    let mut fenced_tables: HashMap<String, LoadedTable> =
        HashMap::with_capacity(existing_tables.len());
    let mut fenced_order: Vec<(String, LoadedTable)> =
        Vec::with_capacity(existing_tables.len());
    for (bare, loaded) in existing_tables {
        let fenced = match fence_table_epoch_loaded(conn, &bare, loaded, &lease).await {
            Ok(f) => f,
            Err(e) => {
                if matches!(&e, Error::Fenced(_)) {
                    fence_signal.trip(e.to_string());
                }
                return Err(e);
            }
        };
        fenced_tables.insert(bare.clone(), fenced.clone());
        fenced_order.push((bare, fenced));
    }

    // Step 3: inspect watermarks on the EXACT metadata returned by Step 2.
    if check_complete_watermarks(&fenced_tables)? {
        // Delete proven-dead markers strictly matching (holder, epoch) so they
        // do not block later Compact/Resync; warn and continue CDC on failure.
        for dm in &dead_markers {
            if let Err(e) = delete_dead_markers(
                conn,
                &fenced_tables,
                std::slice::from_ref(dm),
                observer,
                None,
                None,
            )
            .await
            {
                let msg = format!(
                    "iceberg: could not remove dead marker on '{}' during CompleteWatermarksResume ({e}); continuing CDC",
                    dm.table
                );
                crate::progress::note(&msg);
                eprintln!("[iceberg] {msg}");
            }
        }
        return Ok(TakeoverOutcome::CompleteWatermarksResume { fenced_tables });
    }

    // Step 4: write OUR OWN `v:2` markers concurrently on all existing tables
    // BEFORE removing any old dead marker.
    let group_markers = GroupMarkerHandle::with_interval_override(
        conn.clone(),
        run.clone(),
        lease.clone(),
        fence_signal,
        interval_override,
    );
    {
        use futures::stream::StreamExt as _;
        let conc = crate::logbased::ice_recovery::ice_meta_concurrency(
            fenced_order.iter().map(|(bare, _)| bare.as_str()),
        );
        let mark_results: Vec<Result<Arc<tokio::sync::Mutex<()>>>> =
            futures::stream::iter(fenced_order.iter())
                .map(|(bare, loaded)| {
                    let gm = Arc::clone(&group_markers);
                    async move { gm.mark_table_loaded(bare, loaded).await }
                })
                .buffer_unordered(conc)
                .collect()
                .await;
        if let Some(e) = crate::logbased::ice_recovery::first_error_prefer_fenced(mark_results) {
            group_markers.release_all(true).await;
            return Err(e);
        }
    }

    // Step 5: delete ONLY the old holder's proven-dead markers (never old data files).
    if let Err(e) = delete_dead_markers(
        conn,
        &fenced_tables,
        &dead_markers,
        observer,
        Some(&group_markers),
        None,
    )
    .await
    {
        group_markers.release_all(true).await;
        return Err(e);
    }

    // Step 6: conditionally drop the old Postgres replication slot LAST.
    if let Err(e) = drop_old_slot().await {
        group_markers.release_all(true).await;
        return Err(e);
    }

    Ok(TakeoverOutcome::Ready {
        lease,
        group_markers,
        fenced_tables,
    })
}

fn wm_prop_for(source_id: &str) -> String {
    format!("apitap.watermark.{source_id}")
}

/// Companion property recording WHICH column the watermark tracks — the
/// Postgres sink's state table has a cursor_col column for the same
/// reason: a run that switches cursors must not reuse the old value.
fn cur_prop_for(source_id: &str) -> String {
    format!("apitap.watermark-cursor.{source_id}")
}

/// Companion property recording the row/IO counter for a CDC watermark —
/// prefixed with `apitap.watermark-` so replace and state-contract clears
/// sweep it automatically alongside the watermark and cursor properties.
fn rows_prop_for(source_id: &str) -> String {
    format!("apitap.watermark-rows.{source_id}")
}

/// F1: the boundary rows a merge's watermark was written with, as
/// `<count>:<hash hex>` (rows at the watermark value; wrapping sum of each
/// raw COPY tuple's MD5).
fn tie_prop_for(source_id: &str) -> String {
    format!("apitap.watermark-tie.{source_id}")
}

fn tie_render(t: (u64, u128)) -> String {
    format!("{}:{:032x}", t.0, t.1)
}

/// A parquet footer of `flen` bytes (+ 8 for its length and magic) must fit
/// in `have` bytes: the manifest's file size, then the bytes actually read.
/// Both come from outside (a manifest, a remote footer); a mismatch wrapped
/// `size - flen - 8` or underflowed the slice and panicked (P2, T3).
fn footer_fits(path: &str, have: u64, flen: u64) -> Result<()> {
    if flen.checked_add(8).is_some_and(|need| need <= have) {
        Ok(())
    } else {
        Err(Error::Transfer(format!(
            "iceberg: {path}: parquet footer of {flen} bytes past the {have} bytes there"
        )))
    }
}

/// A new snapshot's timestamp: now, but never before the table's last update.
/// Iceberg-Java catalogs refuse a snapshot log that goes back more than a
/// minute, so a writer whose clock ran behind the previous one had every
/// commit rejected until its clock was fixed (P2).
fn snapshot_ts(meta: &TableMetadata) -> i64 {
    chrono::Utc::now()
        .timestamp_millis()
        .max(meta.last_updated_ms() + 1)
}

/// (object-storage client, table location, '/'-terminated key prefix,
/// `s3_tables_managed`) from catalog metadata + any vended storage credentials.
fn storage_for(
    conn: &IcebergConn,
    meta: &TableMetadata,
    vended: &VendedConfig,
) -> Result<(IceStorage, String, String, bool)> {
    let (storage, _bucket, location, key_prefix, s3_tables_managed) =
        storage_for_with_options(conn, meta, vended, false, None)?;
    Ok((storage, location, key_prefix, s3_tables_managed))
}

/// Shared storage builder for both write (v2-only) and read (v1 + v2) paths.
/// Returns `(storage, bucket, location, key_prefix, s3_tables_managed)`.
fn storage_for_with_options(
    conn: &IcebergConn,
    meta: &TableMetadata,
    vended: &VendedConfig,
    allow_v1: bool,
    oauth_gcs_fallback: Option<String>,
) -> Result<(IceStorage, String, String, String, bool)> {
    // Write path enforces v2 only (P2, R2-25); read path supports v1 and v2.
    if !allow_v1 && meta.format_version() != FormatVersion::V2 {
        return Err(Error::InvalidInput(format!(
            "iceberg: this is a format-version {} table — apitap writes v2 tables \
             only (recreate the table as v2)",
            meta.format_version() as u8
        )));
    }
    let location = meta.location().trim_end_matches('/').to_string();
    let (scheme, bucket, key) = split_storage_uri(&location)?;
    let key_prefix = if key.is_empty() {
        String::new()
    } else {
        format!("{key}/")
    };
    let vcfg = vended.merged_for(&location);
    let mut s3_tables_managed = false;
    let storage = match scheme {
        StorageScheme::S3 => {
            s3_tables_managed = is_s3_tables_managed(conn, &bucket);
            let vended_creds = match (
                vcfg.get("s3.access-key-id"),
                vcfg.get("s3.secret-access-key"),
            ) {
                (Some(ak), Some(sk)) if !ak.is_empty() && !sk.is_empty() => Some(AwsCreds {
                    access_key_id: ak.clone(),
                    secret_access_key: sk.clone(),
                    session_token: vcfg
                        .get("s3.session-token")
                        .filter(|t| !t.is_empty())
                        .cloned(),
                }),
                _ => None,
            };
            let creds = vended_creds
                .map(AwsCredProvider::from_static)
                .or_else(|| conn.creds.clone())
                .ok_or_else(|| {
                    Error::InvalidInput(
                        "iceberg: s3:// table location has no credentials — catalog did not vend \
                         s3.access-key-id/s3.secret-access-key, and neither ?access_key_id=…&\
                         secret_access_key=…, AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY, nor an \
                         AWS ECS/Fargate Task Role is configured"
                            .into(),
                    )
                })?;
            let vended_region = vcfg
                .get("s3.region")
                .or_else(|| vcfg.get("client.region"))
                .filter(|r| !r.is_empty())
                .cloned();
            let region = if conn.region_explicit {
                conn.region.clone()
            } else {
                vended_region
                    .or_else(|| conn.config_region.clone())
                    .unwrap_or_else(|| conn.region.clone())
            };
            let endpoint = conn
                .s3_endpoint
                .clone()
                .or_else(|| vcfg.get("s3.endpoint").filter(|e| !e.is_empty()).cloned())
                .or_else(|| conn.config_s3_endpoint.clone());
            let s3 = S3Conn::from_parts_with_client(
                bucket.clone(),
                endpoint,
                region,
                creds,
                conn.http.clone(),
            )?;
            IceStorage::S3 {
                conn: s3,
                delete_supported: !s3_tables_managed,
            }
        }
        StorageScheme::Gcs => {
            let endpoint = conn.s3_endpoint.clone();
            let gcs = if let Some(tok) = vcfg
                .get("gcs.oauth2.token")
                .filter(|t| !t.is_empty())
                .cloned()
            {
                GcsConn::from_static_token(conn.http.clone(), bucket.clone(), tok, endpoint)
            } else {
                match &conn.auth {
                    CatalogAuth::Gcp(gcp_auth) => GcsConn::from_gcp_auth(
                        conn.http.clone(),
                        bucket.clone(),
                        gcp_auth.clone(),
                        endpoint,
                    ),
                    CatalogAuth::Bearer(tok) => GcsConn::from_static_token(
                        conn.http.clone(),
                        bucket.clone(),
                        tok.clone(),
                        endpoint,
                    ),
                    CatalogAuth::OAuth2(_) => {
                        if let Some(tok) = oauth_gcs_fallback {
                            GcsConn::from_static_token(
                                conn.http.clone(),
                                bucket.clone(),
                                tok,
                                endpoint,
                            )
                        } else {
                            return Err(Error::InvalidInput(
                                "iceberg: gs:// table location has no GCS credentials — catalog \
                                 did not vend gcs.oauth2.token; pass ?credentials=/path/sa.json \
                                 or ?token=…"
                                    .into(),
                            ));
                        }
                    }
                    _ => {
                        return Err(Error::InvalidInput(
                            "iceberg: gs:// table location has no GCS credentials — catalog did \
                             not vend gcs.oauth2.token; pass ?credentials=/path/sa.json (or set \
                             GOOGLE_APPLICATION_CREDENTIALS) or ?token=…"
                                .into(),
                        ))
                    }
                }
            };
            IceStorage::Gcs(gcs)
        }
    };
    Ok((storage, bucket, location, key_prefix, s3_tables_managed))
}

/// Open an Iceberg REST table for reading (supports both v1 and v2 tables).
/// Returns `(conn, loaded_table, object_storage, storage_bucket)`.
pub(crate) async fn open_for_read(
    url: &str,
    table: &str,
) -> Result<(IcebergConn, LoadedTable, IceStorage, String)> {
    let mut conn = IcebergConn::parse(url).await?;
    let trimmed_table = table.trim();
    if trimmed_table.is_empty() {
        return Err(Error::InvalidInput(
            "iceberg read: table name cannot be empty".into(),
        ));
    }
    let leaf_table = if let Some((ns_prefix, tbl)) = trimmed_table.rsplit_once('.') {
        let cur_ns = conn.namespace.join(".");
        if !ns_prefix.eq_ignore_ascii_case(&cur_ns) {
            let override_ns: Vec<String> = ns_prefix
                .split('.')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            if !override_ns.is_empty() {
                conn.namespace = override_ns;
            }
        }
        tbl.trim()
    } else {
        trimmed_table
    };

    let loaded = conn.load_table(leaf_table).await?.ok_or_else(|| {
        Error::InvalidInput(format!(
            "iceberg: table '{leaf_table}' not found in namespace '{}'",
            conn.namespace_display()
        ))
    })?;
    let oauth_gcs_fallback = match &conn.auth {
        CatalogAuth::OAuth2(oauth) if loaded.metadata.location().starts_with("gs://") || loaded.metadata.location().starts_with("gcs://") => {
            oauth.bearer_token().await.ok()
        }
        _ => None,
    };
    let (storage, bucket, _location, _prefix, _s3t) =
        storage_for_with_options(&conn, &loaded.metadata, &loaded.vended, true, oauth_gcs_fallback)?;
    Ok((conn, loaded, storage, bucket))
}

/// Validate that `uri` belongs to `bucket` and return its object key (no leading '/').
pub(crate) fn object_key_for_uri(bucket: &str, uri: &str) -> Result<String> {
    let (_scheme, uri_bucket, key) = split_storage_uri(uri)?;
    if uri_bucket != bucket {
        return Err(Error::InvalidInput(format!(
            "iceberg: object URI '{uri}' is in bucket '{uri_bucket}', expected '{bucket}'"
        )));
    }
    Ok(key)
}

fn uri_key(uri: &str) -> Result<String> {
    split_storage_uri(uri).map(|(_, _, k)| k)
}

/// Micros-since-epoch xor'd with fresh randomness, masked positive — unique
/// against the metadata's snapshot list.
fn fresh_snapshot_id(meta: &TableMetadata) -> i64 {
    let mut id =
        (uuid::Uuid::new_v4().as_u128() as i64 ^ chrono::Utc::now().timestamp_micros()) & i64::MAX;
    while meta.snapshots().any(|s| s.snapshot_id() == id) {
        id = (id + 1) & i64::MAX;
    }
    id
}

impl IcebergSink {
    /// `max(cursor)` over the destination's CURRENT snapshot, from parquet
    /// footer statistics — the Iceberg equivalent of the Postgres sink's
    /// `SELECT max(cursor)` bootstrap. A few KB of ranged GETs per data file;
    /// no data pages are read.
    async fn dest_data_max(&self, meta: &TableMetadata, cursor: &str) -> Result<Option<String>> {
        use iceberg::spec::{DataContentType as DC, Manifest};
        let s3 = self.s3.clone().expect("storage bound");
        let Some(snap) = meta.current_snapshot() else {
            return Ok(None);
        };
        let list_bytes = s3
            .get_object(&self.uri_to_key(snap.manifest_list())?)
            .await?;
        let list = ManifestList::parse_with_version(&list_bytes, meta.format_version())
            .map_err(|e| Error::Transfer(format!("iceberg: manifest list didn't parse: {e}")))?;
        let mut acc: Option<String> = None;
        let mut numeric = false;
        let mut saw_file = false;
        // Rows whose cursor is NULL in every row group (D22): they bound
        // nothing, but a table of ONLY such rows has no watermark at all.
        let mut null_only = false;
        for mf in list.entries() {
            let m_bytes = s3.get_object(&self.uri_to_key(&mf.manifest_path)?).await?;
            let manifest = Manifest::parse_avro(&m_bytes)
                .map_err(|e| Error::Transfer(format!("iceberg: manifest didn't parse: {e}")))?;
            for entry in manifest.entries() {
                let df = entry.data_file();
                if df.content_type() != DC::Data || !entry.is_alive() {
                    continue;
                }
                saw_file = true;
                let Some((v, num)) = self
                    .footer_cursor_max(&s3, df.file_path(), df.file_size_in_bytes(), cursor)
                    .await?
                else {
                    // A 0-row file (some writers land them), or one whose
                    // cursor is NULL throughout — nothing to learn.
                    null_only |= df.record_count() > 0;
                    continue;
                };
                numeric = num;
                acc = wm_max(acc, Some(v), num);
            }
        }
        let _ = numeric;
        if !saw_file {
            return Ok(None);
        }
        if acc.is_none() && null_only {
            // No watermark is not "copy everything": that would land every
            // row a second time.
            return Err(Error::InvalidInput(format!(
                "iceberg: every row of the destination has a NULL '{cursor}', so \
                 there is no watermark to resume an append from — use a cursor the \
                 rows carry"
            )));
        }
        Ok(acc)
    }

    /// The cursor column's max in one parquet file, read from its footer.
    async fn footer_cursor_max(
        &self,
        s3: &IceStorage,
        path: &str,
        size: u64,
        cursor: &str,
    ) -> Result<Option<(String, bool)>> {
        use parquet::file::metadata::ParquetMetaDataReader;

        let key = self.uri_to_key(path)?;
        let tail_len = size.min(128 * 1024);
        let mut tail = s3.get_range(&key, size - tail_len, tail_len).await?;
        if tail.len() < 8 || &tail[tail.len() - 4..] != b"PAR1" {
            return Err(Error::Transfer(format!("iceberg: {path} isn't parquet")));
        }
        let flen =
            u32::from_le_bytes(tail[tail.len() - 8..tail.len() - 4].try_into().unwrap()) as u64;
        footer_fits(path, size, flen)?;
        if flen + 8 > tail_len {
            tail = s3.get_range(&key, size - flen - 8, flen + 8).await?;
        }
        footer_fits(path, tail.len() as u64, flen)?;
        let meta_slice = &tail[tail.len() - 8 - flen as usize..tail.len() - 8];
        let md = ParquetMetaDataReader::decode_metadata(meta_slice)
            .map_err(|e| Error::Transfer(format!("iceberg: {path} footer: {e}")))?;
        footer_max(&md, path, cursor)
    }
}

/// The cursor column's max from one decoded parquet footer, rendered like
/// the wire path renders it; `bool` = compare numerically. Judged per FILE:
/// one table may hold 0.68.0 files (decimals as FIXED(16)) next to newer
/// ones (INT32 / INT64 / minimum-width FIXED) for the same field id.
fn footer_max(
    md: &parquet::file::metadata::ParquetMetaData,
    path: &str,
    cursor: &str,
) -> Result<Option<(String, bool)>> {
    use parquet::basic::{LogicalType, TimeUnit, Type as PhysicalType};
    use parquet::file::statistics::Statistics;
    {
        let descr = md.file_metadata().schema_descr();
        let idx = (0..descr.num_columns())
            .find(|&i| descr.column(i).name() == cursor)
            .ok_or_else(|| {
                Error::Transfer(format!(
                    "iceberg bootstrap: data file {path} has no column '{cursor}'"
                ))
            })?;
        let col = descr.column(idx);
        let no_stats = || {
            Error::InvalidInput(format!(
                "iceberg: can't derive a bootstrap watermark for '{cursor}' from \
                 {path} (missing/inexact column statistics) — run once with \
                 mode='replace', or use an integer/timestamp cursor"
            ))
        };
        if md.file_metadata().num_rows() == 0 {
            return Ok(None);
        }
        let mut max_i: Option<i64> = None;
        let mut max_s: Option<String> = None;
        // FIXED_LEN_BYTE_ARRAY decimals (a MySQL BIGINT UNSIGNED lands as
        // decimal(20,0)): big-endian two's complement, read as i128.
        let mut max_d: Option<i128> = None;
        let mut counted = false;
        for rg in md.row_groups() {
            let stats = rg.column(idx).statistics();
            // A row group whose cursor is NULL in every row has statistics
            // with no min/max. The delta never selects a NULL cursor, so the
            // group says nothing about the watermark; refusing it ("run once
            // with mode='replace'") was a loop, since a replace seeds no
            // watermark and the next append read these footers again (D22).
            if stats.and_then(|st| st.null_count_opt()) == Some(rg.num_rows() as u64) {
                continue;
            }
            counted = true;
            match stats {
                Some(Statistics::Int64(v)) => {
                    let m = *v.max_opt().ok_or_else(no_stats)?;
                    max_i = Some(max_i.map_or(m, |a| a.max(m)));
                }
                Some(Statistics::Int32(v)) => {
                    let m = *v.max_opt().ok_or_else(no_stats)? as i64;
                    max_i = Some(max_i.map_or(m, |a| a.max(m)));
                }
                Some(Statistics::FixedLenByteArray(v)) => {
                    let b = v.max_opt().ok_or_else(no_stats)?.data();
                    if b.is_empty() || b.len() > 16 {
                        return Err(no_stats());
                    }
                    let mut buf = if b[0] & 0x80 != 0 {
                        [0xffu8; 16]
                    } else {
                        [0u8; 16]
                    };
                    buf[16 - b.len()..].copy_from_slice(b);
                    let m = i128::from_be_bytes(buf);
                    max_d = Some(max_d.map_or(m, |a| a.max(m)));
                }
                Some(Statistics::ByteArray(v)) => {
                    if !v.max_is_exact() {
                        return Err(no_stats());
                    }
                    let m = v
                        .max_opt()
                        .and_then(|b| std::str::from_utf8(b.data()).ok())
                        .ok_or_else(no_stats)?
                        .to_string();
                    max_s = Some(max_s.map_or(m.clone(), |a| a.max(m)));
                }
                _ => return Err(no_stats()),
            }
        }
        if !counted {
            return Ok(None);
        }
        match (col.physical_type(), col.logical_type(), max_i, max_s) {
            (
                PhysicalType::INT64,
                Some(LogicalType::Timestamp {
                    is_adjusted_to_u_t_c,
                    unit,
                }),
                Some(m),
                _,
            ) => {
                if !matches!(unit, TimeUnit::MICROS(_)) {
                    return Err(Error::InvalidInput(format!(
                        "iceberg bootstrap: '{cursor}' uses a non-microsecond \
                         timestamp unit — not supported"
                    )));
                }
                Ok(Some((
                    crate::wire::bqparquet::render_ts_micros(m, is_adjusted_to_u_t_c)?,
                    false,
                )))
            }
            (PhysicalType::INT32, Some(LogicalType::Date), Some(m), _) => {
                Ok(Some((crate::wire::bqparquet::render_date_days(m)?, false)))
            }
            (
                PhysicalType::INT64 | PhysicalType::INT32,
                None | Some(LogicalType::Integer { .. }),
                Some(m),
                _,
            ) => Ok(Some((m.to_string(), true))),
            // A whole-number decimal is an integer cursor (an UNSIGNED BIGINT,
            // or a NUMERIC(p,0)): the run-1 bootstrap writes it so, and run 2
            // used to refuse to read it back (MASTER review M-34). A scaled
            // decimal is refused as a cursor upstream and stays refused here.
            (
                PhysicalType::INT64 | PhysicalType::INT32,
                Some(LogicalType::Decimal { scale: 0, .. }),
                Some(m),
                _,
            ) => Ok(Some((m.to_string(), true))),
            (
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
                Some(LogicalType::Decimal { scale: 0, .. }),
                _,
                _,
            ) => match max_d {
                Some(m) => Ok(Some((m.to_string(), true))),
                None => Err(no_stats()),
            },
            (PhysicalType::BYTE_ARRAY, _, _, Some(m)) => Ok(Some((m, false))),
            _ => Err(no_stats()),
        }
    }
}

impl crate::sink::Sink for IcebergSink {
    type Loader = IcebergLoader;

    fn accepts(&self) -> &[WireFormat] {
        &[WireFormat::PgCopyBinary]
    }

    /// Merge's companion key file adds one more part buffer plus its page.
    fn pipe_residency(mode: Mode) -> crate::sink::PipeResidency {
        crate::wire::bqparquet::parquet_residency(mode == Mode::Merge)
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

    async fn dest_state(
        &mut self,
        plan: &mut TablePlan,
        mode: Mode,
        cursor: &str,
        source_id: &str,
    ) -> Result<DestState> {
        self.source_id = Some(source_id.to_string());
        if mode == Mode::Merge && plan.pk_cols.is_empty() {
            return Err(Error::InvalidInput(
                "iceberg merge needs a primary key on the source table".into(),
            ));
        }
        self.ensure_namespace_once().await?;
        let Some(loaded) = self.conn.load_table(&self.table).await? else {
            self.loaded = None;
            return Ok(DestState {
                exists: false,
                watermark: None,
            });
        };
        let meta = &loaded.metadata;
        let props = meta.properties();
        // The one verdict both lanes use: a drain's watermark (cursor `_lsn`)
        // and another cursor's are both refused. A cursor switch used to
        // re-bootstrap quietly from the data instead, appending whatever the
        // new column's max let through.
        let own =
            crate::naming::cursor_watermark(&self.table, cursor, state_row_of(props, source_id))?;
        let sibling = props
            .keys()
            .any(|k| k.starts_with("apitap.watermark.") && *k != self.wm_prop());
        // No state anywhere (fresh table, or the last write was a replace,
        // which clears state): bootstrap from the DATA, like the Postgres
        // sink's `SELECT max(cursor)` — here that means the parquet footer
        // statistics of the committed data files, a few KB of ranged GETs.
        // Works on tables apitap never wrote (Spark/Trino/pyiceberg output).
        let data_max = if own.is_none() && !sibling {
            let snap = meta.current_snapshot_id();
            match &self.boot {
                Some((s, c, max)) if *s == snap && c == cursor => max.clone(),
                _ => {
                    self.bind_storage(&loaded)?;
                    let max = self.dest_data_max(&loaded.metadata, cursor).await?;
                    self.boot = Some((snap, cursor.to_string(), max.clone()));
                    max
                }
            }
        } else {
            None
        };
        let stateless = own.is_none() && !sibling;
        // The watermark property lands in the SAME catalog commit as the data
        // — state alone is authoritative, like the Postgres sink.
        let watermark = resolve_watermark(
            own,
            data_max,
            sibling,
            WmArbitration::StateAuthoritative,
            "iceberg",
            source_id,
        )?;
        self.stored_tie = match (props.get(&self.wm_prop()), props.get(&self.tie_prop())) {
            (Some(w), Some(t)) if mode == Mode::Merge => Some((w.clone(), t.clone())),
            _ => None,
        };
        self.seeded = if stateless {
            watermark.clone()
        } else {
            None
        };
        self.initial_wm_prop = Some(props.get(&self.wm_prop()).cloned());
        self.loaded = Some(loaded);
        Ok(DestState {
            exists: true,
            watermark,
        })
    }

    async fn prepare(
        &mut self,
        plan: &TablePlan,
        lane: &Lane,
        _durable: bool,
        mode: Mode,
    ) -> Result<()> {
        crate::wire::bqparquet::validate_parquet_cols("Iceberg", plan, "")?;
        let mut names = Vec::with_capacity(plan.cols.len());
        let mut delivered = Vec::with_capacity(plan.cols.len());
        for (c, lc) in plan.cols.iter().zip(lane.cols.iter()) {
            names.push(c.name.clone());
            delivered.push(lc.delivered.clone());
        }
        self.ensure_namespace_once().await?;
        let found = match self.loaded.take() {
            Some(m) => Some(m),
            None => self.conn.load_table(&self.table).await?,
        };
        let mut pending_dead_markers: Vec<DeadMarker> = Vec::new();
        let mut fenced_here = false;
        let (loaded, _created_fresh) = match found {
            Some(m) => {
                // The bulk commit writes `partition(Struct::empty())`; an
                // EXISTING partitioned table would instead fail inside
                // iceberg-rust's construct_partition_summaries (a zip_eq
                // panic) AFTER the whole load, leaving the claim behind and
                // every later run refused (review round 2 R2-5). Same rule
                // cdc_bind applies, moved up front where it costs nothing.
                if !m.metadata.default_partition_spec().is_unpartitioned() {
                    return Err(Error::InvalidInput(format!(
                        "iceberg table '{}' is partitioned — apitap writes unpartitioned tables only; land into an unpartitioned table, or export and partition it on the warehouse side",
                        self.table
                    )));
                }
                let mut cur_loaded = m;
                if self.group_markers.is_none()
                    && matches!(mode, Mode::Replace | Mode::Append | Mode::Merge)
                {
                    #[cfg(test)]
                    let (obs_arc, now) = (
                        self.proof_observer_override.clone(),
                        self.proof_now_override.unwrap_or_else(std::time::Instant::now),
                    );
                    #[cfg(test)]
                    let observer = obs_arc
                        .as_deref()
                        .unwrap_or_else(|| crate::ice_marker::global_proof_of_death());
                    #[cfg(not(test))]
                    let (observer, now) = (
                        crate::ice_marker::global_proof_of_death(),
                        std::time::Instant::now(),
                    );
                    match inspect_group_run_markers_with(
                        &self.conn,
                        &[self.table.as_str()],
                        &self.run,
                        observer,
                        now,
                        !self.is_cdc_bootstrap,
                    )
                    .await?
                    {
                        GroupMarkerScan::Clean { next_epoch, .. } => {
                            if mode == Mode::Replace && self.epoch_lease.is_none() {
                                self.set_epoch_lease(crate::ice_marker::EpochLease::new(
                                    next_epoch,
                                    self.marker_holder.clone(),
                                )?);
                            }
                        }
                        GroupMarkerScan::NeedsTakeover {
                            dead_markers,
                            next_epoch,
                            ..
                        } => {
                            let lease = match self.epoch_lease.clone() {
                                Some(mut l) => {
                                    l.from_takeover = true;
                                    l
                                }
                                None => crate::ice_marker::EpochLease::for_takeover(
                                    next_epoch,
                                    self.marker_holder.clone(),
                                )?,
                            };
                            // Append/Merge takeover fences the table with the new
                            // epoch and checks apitap.epoch on commit, while keeping
                            // its own v:2 run marker at epoch 0 so no peer ever
                            // auto-takes-over an Append/Merge writer.
                            let marker_epoch = if mode == Mode::Replace {
                                lease.epoch
                            } else {
                                0
                            };
                            self.set_epoch_lease_with_marker_epoch(lease.clone(), marker_epoch);
                            cur_loaded = match fence_table_epoch_loaded_with_id(
                                &self.conn,
                                &self.table,
                                cur_loaded,
                                &lease,
                            )
                            .await
                            {
                                Ok((f, zero_parent_fence_id)) => {
                                    if let Some(id) = zero_parent_fence_id {
                                        self.fenced_snapshot_id = Some(id);
                                    }
                                    f
                                }
                                Err(e) => {
                                    if matches!(&e, Error::Fenced(_)) {
                                        self.fence_signal.trip(e.to_string());
                                    }
                                    return Err(e);
                                }
                            };
                            fenced_here = true;
                            pending_dead_markers = dead_markers;
                        }
                    }
                }
                if let Some(lease) = self.epoch_lease.clone() {
                    if let Err(e) = crate::ice_marker::check_epoch_props(
                        cur_loaded.metadata.properties(),
                        &lease,
                    ) {
                        if matches!(&e, Error::Fenced(_)) {
                            self.fence_signal.trip(e.to_string());
                        }
                        return Err(e);
                    }
                    // Fence a loaded table inside `prepare()` ONLY when this
                    // lease came from a dead-holder takeover (catches a table
                    // created by a woken old holder after Step 2) and it does
                    // not yet carry our exact `(epoch, holder)`. Healthy normal
                    // runs (`from_takeover == false`) add zero extra snapshots.
                    if lease.from_takeover && !fenced_here {
                        let already_ours = crate::ice_marker::parse_table_epoch_strict(
                            cur_loaded.metadata.properties(),
                        )?
                        .is_some_and(|c| c.matches(&lease));
                        if !already_ours {
                            cur_loaded = match fence_table_epoch_loaded_with_id(
                                &self.conn,
                                &self.table,
                                cur_loaded,
                                &lease,
                            )
                            .await
                            {
                                Ok((f, zero_parent_fence_id)) => {
                                    if let Some(id) = zero_parent_fence_id {
                                        self.fenced_snapshot_id = Some(id);
                                    }
                                    f
                                }
                                Err(e) => {
                                    if matches!(&e, Error::Fenced(_)) {
                                        self.fence_signal.trip(e.to_string());
                                    }
                                    return Err(e);
                                }
                            };
                            fenced_here = true;
                        }
                    }
                }
                (cur_loaded, false)
            }
            None => {
                if mode == Mode::Replace && self.epoch_lease.is_none() {
                    self.set_epoch_lease(crate::ice_marker::EpochLease::new(
                        1,
                        self.marker_holder.clone(),
                    )?);
                }
                let schema = build_schema(&names, &delivered)?;
                match self
                    .conn
                    .create_table(&self.table, &schema, self.epoch_lease.as_ref())
                    .await?
                {
                    CreateTableOutcome::Created(m) => {
                        self.created = Some(m.metadata.uuid());
                        (m, true)
                    }
                    CreateTableOutcome::AlreadyExists(m) => {
                        if !m.metadata.default_partition_spec().is_unpartitioned() {
                            return Err(Error::InvalidInput(format!(
                                "iceberg table '{}' is partitioned — apitap writes unpartitioned tables only; land into an unpartitioned table, or export and partition it on the warehouse side",
                                self.table
                            )));
                        }
                        let settled = if let Some(lease) = self.epoch_lease.clone() {
                            let cur = crate::ice_marker::parse_table_epoch_strict(
                                m.metadata.properties(),
                            )?;
                            match cur {
                                Some(c) if c.matches(&lease) => m,
                                Some(c)
                                    if crate::ice_marker::is_fenced_by(
                                        c.epoch,
                                        &c.holder,
                                        lease.epoch,
                                        &lease.holder,
                                    ) =>
                                {
                                    let e = Error::Fenced(format!(
                                        "table {} advanced to {}:{} (ours is {}:{})",
                                        crate::ice_marker::EPOCH_PROP_KEY,
                                        c.epoch,
                                        c.holder,
                                        lease.epoch,
                                        lease.holder
                                    ));
                                    self.fence_signal.trip(e.to_string());
                                    return Err(e);
                                }
                                Some(_) | None => {
                                    match fence_table_epoch_loaded_with_id(
                                        &self.conn,
                                        &self.table,
                                        m,
                                        &lease,
                                    )
                                    .await
                                    {
                                        Ok((f, zero_parent_fence_id)) => {
                                            self.marker_takeover = true;
                                            if let Some(id) = zero_parent_fence_id {
                                                self.fenced_snapshot_id = Some(id);
                                            }
                                            fenced_here = true;
                                            f
                                        }
                                        Err(e) => {
                                            if matches!(&e, Error::Fenced(_)) {
                                                self.fence_signal.trip(e.to_string());
                                            }
                                            return Err(e);
                                        }
                                    }
                                }
                            }
                        } else {
                            m
                        };
                        (settled, false)
                    }
                }
            }
        };
        let (loaded, ids, required, _evolved) = match evolve_or_conform_table(
            &self.conn,
            &self.table,
            loaded,
            &names,
            &delivered,
            self.epoch_lease.as_ref(),
        )
        .await
        {
            Ok(v) => v,
            Err(e) => {
                if matches!(&e, Error::Fenced(_)) {
                    self.fence_signal.trip(e.to_string());
                }
                return Err(e);
            }
        };
        // The encoder tracks the cursor max per ROW (render + compare), and
        // only a run that stores a watermark needs it: a replace names the
        // single int PK as its cursor just to split its read, and paid that
        // per-row work for nothing (round I perf: cmp_numeric_text in a
        // cursor-less replace). A flipped bootstrap does store one.
        let wm_needed =
            mode != Mode::Replace || crate::naming::flipped_bootstrap(self.run.kind(), mode);
        self.cursor = plan.cursor.as_ref().filter(|_| wm_needed).and_then(|cur| {
            names.iter().position(|n| n == cur).map(|i| {
                // A whole-number decimal (a MySQL BIGINT UNSIGNED arrives as
                // decimal(20,0)) compares as a number: as a string, "99" beat
                // "100" and the stored watermark went BACK (M-34, measured).
                (
                    i,
                    matches!(
                        delivered[i],
                        Delivered::Int { .. } | Delivered::Decimal { s: 0, .. }
                    ),
                )
            })
        });
        self.merge_keys.clear();
        if mode == Mode::Merge {
            if plan.pk_cols.is_empty() {
                return Err(Error::InvalidInput(
                    "iceberg merge needs a primary key".into(),
                ));
            }
            for key in &plan.pk_cols {
                let idx = names.iter().position(|n| n == key).ok_or_else(|| {
                    Error::InvalidInput(format!(
                        "iceberg merge: key column '{key}' not delivered"
                    ))
                })?;
                merge_key_ok(&delivered[idx])?;
                self.merge_keys.push((idx, ids[idx]));
            }
        }
        self.bind_storage(&loaded)?;
        if self.initial_wm_prop.is_none() {
            self.initial_wm_prop = Some(loaded.metadata.properties().get(&self.wm_prop()).cloned());
        }
        // Before a single byte moves, and after storage is bound (the marker
        // lives under the table's own location, which only the catalog knows).
        if let Some(gm) = self.group_markers.clone() {
            // Group-wide marker lifecycle: marks newly created tables
            // immediately after `create_table` (and is idempotent for existing
            // tables already marked before copying began).
            let shared_mu = gm.mark_table_loaded(&self.table, &loaded).await?;
            self.cat_commit_mu = shared_mu;
            if fenced_here {
                if let Some(lease) = &self.epoch_lease {
                    cleanup_lower_epoch_peers_after_fence(
                        &self.conn,
                        &self.table,
                        &loaded,
                        &self.run,
                        lease,
                        Some(&gm),
                        &[],
                        None,
                    )
                    .await?;
                }
            }
        } else {
            let guard = self.guard();
            let a = crate::guard::announce(&guard, &self.table, &self.run).await?;
            let marker_names: Vec<String> = a.names().to_vec();
            *self.announced.lock().expect("announcement") = Some(a);
            if !pending_dead_markers.is_empty() {
                let mut map = HashMap::with_capacity(1);
                map.insert(self.table.clone(), loaded.clone());
                let filtered: Vec<DeadMarker> = pending_dead_markers
                    .into_iter()
                    .filter(|dm| !marker_names.iter().any(|n| n == &dm.raw || dm.raw.ends_with(n)))
                    .collect();
                let epoch_hook = self
                    .epoch_lease
                    .as_ref()
                    .map(crate::ice_marker::epoch_hook_for);
                #[cfg(test)]
                let interval_override = self.keeper_interval_override;
                #[cfg(not(test))]
                let interval_override = None;
                self.stop_keeper().await;
                *self.keeper.lock().await = guard.start_keeper_with(
                    &marker_names,
                    epoch_hook,
                    self.fence_signal.clone(),
                    interval_override,
                );
                delete_dead_markers(
                    &self.conn,
                    &map,
                    &filtered,
                    crate::ice_marker::global_proof_of_death(),
                    None,
                    Some(&self.cat_commit_mu),
                )
                .await?;
            } else {
                if fenced_here {
                    if let Some(lease) = &self.epoch_lease {
                        cleanup_lower_epoch_peers_after_fence(
                            &self.conn,
                            &self.table,
                            &loaded,
                            &self.run,
                            lease,
                            None,
                            &marker_names,
                            Some(&self.cat_commit_mu),
                        )
                        .await?;
                    }
                } else {
                    check_iceberg_peers_v2_aware(&guard, &self.table, &self.run).await?;
                }
                let epoch_hook = self
                    .epoch_lease
                    .as_ref()
                    .map(crate::ice_marker::epoch_hook_for);
                #[cfg(test)]
                let interval_override = self.keeper_interval_override;
                #[cfg(not(test))]
                let interval_override = None;
                self.stop_keeper().await;
                *self.keeper.lock().await = guard.start_keeper_with(
                    &marker_names,
                    epoch_hook,
                    self.fence_signal.clone(),
                    interval_override,
                );
            }
        }
        self.names = Arc::new(names);
        self.delivered = Arc::new(delivered);
        self.field_ids = Arc::new(ids);
        self.field_required = Arc::new(required);
        Ok(())
    }

    async fn loader(&self) -> Result<IcebergLoader> {
        let ncols = self.names.len();
        let idx = self
            .next_loader
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut slots = self.writers.lock().expect("ice writers");
        if idx < self.max_writers {
            let s3 = self.s3.clone().expect("prepare ran");
            let n = self.next_file.fetch_add(1, Ordering::Relaxed);
            let key = format!("{}data/{}-{n:05}.parquet", self.key_prefix, self.run_id);
            let path = format!("{}/data/{}-{n:05}.parquet", self.location, self.run_id);
            // Lazy: nothing is requested until a part is full, and a file under
            // one part lands as a single PUT — a 0-row pipe costs no request
            // (F3; 0.68.0 created and aborted 2 uploads on every idle run).
            let data = IceMultipart::lazy(&s3, key);
            // Merge only: a second multipart streams the equality-delete keys in
            // lockstep with the data file (one delete file per data file, I6).
            let del = if !self.merge_keys.is_empty() {
                let dkey = format!(
                    "{}data/{}-{n:05}-deletes.parquet",
                    self.key_prefix, self.run_id
                );
                let dpath = format!(
                    "{}/data/{}-{n:05}-deletes.parquet",
                    self.location, self.run_id
                );
                Some((IceMultipart::lazy(&s3, dkey), dpath))
            } else {
                None
            };
            let key_cols = (!self.merge_keys.is_empty())
                .then(|| self.merge_keys.iter().map(|&(i, _)| i).collect());
            let mut pq = ParquetEncoder::new_ext(
                self.names.as_ref().clone(),
                self.delivered.as_ref().clone(),
                self.cursor,
                Some(self.field_ids.as_ref().clone()),
                key_cols,
                self.row_group,
                crate::wire::bqparquet::ParquetLane::Iceberg,
            )?;
            pq.require(&self.field_required);
            pq.int_delta(self.conn.int_delta);
            let tie_on = !self.merge_keys.is_empty();
            if tie_on {
                pq.track_ties();
            }
            let data_out = pq.out.clone();
            let key_out = pq.key_file.as_ref().map(|k| k.out.clone());
            let pg_plan = if pq.can_batch_pg() {
                Some(pq.pg_plan())
            } else {
                None
            };
            let pg_budget = pq.rg_budget_rem();
            let slot = Arc::new(SharedIceWriter {
                s3,
                path,
                enc: Mutex::new(pq),
                pg_plan,
                data_out,
                key_out,
                uploads: tokio::sync::Mutex::new(IceUploads { data, del }),
                active_loaders: std::sync::atomic::AtomicUsize::new(1),
                total_rows: AtomicU64::new(0),
                aborted: std::sync::atomic::AtomicBool::new(false),
                tie_on,
                done: self.done.clone(),
                fence_signal: self.fence_signal.clone(),
            });
            slots.push(slot.clone());
            Ok(IcebergLoader {
                slot,
                framer: crate::wire::bqparquet::PgParquetFramer::new(ncols),
                cursor: crate::wire::bqparquet::PgCopyCursor::default(),
                pg_budget,
                own_rows: 0,
            })
        } else {
            let slot = slots[idx % self.max_writers].clone();
            slot.active_loaders
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            Ok(IcebergLoader {
                slot,
                framer: crate::wire::bqparquet::PgParquetFramer::new(ncols),
                cursor: crate::wire::bqparquet::PgCopyCursor::default(),
                pg_budget: self.row_group.bytes(),
                own_rows: 0,
            })
        }
    }

    /// F1: a merge whose whole delta is the stored boundary — every row at
    /// the stored watermark, same count, same tuple hash — changed nothing:
    /// report 0 rows, so `finalize` sweeps its files and commits no
    /// snapshot. `>=` stays (a tie is never skipped): a late row at the
    /// watermark, a boundary row changed in place, or anything above it
    /// fails the match and commits exactly as before.
    async fn rows_staged(&self, loaded: u64) -> Result<u64> {
        let Some((wm, tie)) = &self.stored_tie else {
            return Ok(loaded);
        };
        let numeric = self.cursor.map(|(_, n)| n).unwrap_or(false);
        let files = self.done.lock().expect("done list");
        let (new_wm, new_tie) = merged_tie(&files, numeric);
        if loaded > 0 && new_wm.as_deref() == Some(wm.as_str()) && tie_render(new_tie) == *tie
            && new_tie.0 == loaded
        {
            return Ok(0);
        }
        Ok(loaded)
    }

    /// Release the claim marker and sweep any data files this run wrote but
    /// never committed. See [`crate::sink::Sink::discard`].
    ///
    /// Before 0.55.1 the claim was released only inside `finalize`, so a run
    /// that died during the LOAD — the long part — left its marker forever and
    /// every later run of the table was refused. The uncommitted parquet
    /// objects are swept on the same pass: no snapshot references them, so
    /// they are bytes nobody can reach and everybody pays for.
    async fn release_lock(&self) {
        self.release_or_exit().await;
    }

    async fn discard(&self) -> Result<()> {
        self.stop_keeper().await;
        if self.commit_unknown.load(Ordering::Acquire) {
            // Commit outcome was uncertain (or shutdown grace elapsed while
            // commit was still in flight): NEVER sweep data files and NEVER
            // drop the table, but ALWAYS release the run marker (strictly after
            // `pipeline::run` ran `ctrl.run_before_release()` / conditional
            // `drop_slot`). Iceberg's `RefSnapshotIdMatch` protects the table.
            self.release_or_exit().await;
            return Ok(());
        }
        let Some(s3) = self.s3.clone() else {
            return Ok(()); // prepare never got as far as binding storage
        };
        // Belt for `abort_multipart_noted` failing (as `S3Sink::discard`): this
        // run's data/delete-file uploads all carry its run id under data/, and
        // an incomplete one has no completed object for `sweep` to reach.
        let prefix = format!("{}data/{}-", self.key_prefix, self.run_id);
        let files = std::mem::take(&mut *self.done.lock().expect("done list"));
        let is_fenced = self.is_fenced();
        if crate::shutdown::process_exit_requested() {
            self.release_then_sweep_exit(&s3, Some(&prefix), &files).await;
            return Ok(());
        }
        if self.is_cdc_bootstrap {
            if !is_fenced {
                if let Some(uuid) = self.created {
                    if let Ok(Some(m)) = self.conn.load_table(&self.table).await {
                        if m.metadata.uuid() == uuid && m.metadata.snapshots().next().is_none() {
                            let _ = self.conn.drop_table(&self.table).await;
                        }
                    }
                }
            }
            self.release().await;
            s3.abort_stale_uploads(&prefix).await;
            sweep(&s3, &files).await;
            return Ok(());
        }
        s3.abort_stale_uploads(&prefix).await;
        sweep(&s3, &files).await;
        if !is_fenced {
            if let Some(uuid) = self.created {
                // Still ours (same uuid) and zero snapshots (ruling 6): this
                // run's claim is held until the release below, so no peer can
                // have committed into it. Best-effort, like the sweep.
                if let Ok(Some(m)) = self.conn.load_table(&self.table).await {
                    if m.metadata.uuid() == uuid && m.metadata.snapshots().next().is_none() {
                        let _ = self.conn.drop_table(&self.table).await;
                    }
                }
            }
        }
        self.release().await;
        Ok(())
    }

    async fn finalize(&self, rows: u64, mode: Mode) -> Result<()> {
        // Keep `MarkerKeeper` running through final commit on BOTH
        // `ObjectStore` and `CatalogProperties`; `release()` / `discard()`
        // stop and join it strictly before releasing the marker.
        let s3 = self.s3.clone().expect("prepare ran");
        let files = std::mem::take(&mut *self.done.lock().expect("done list"));
        if let Err(e) = self.fence_signal.check() {
            if self.is_cdc_bootstrap {
                *self.done.lock().expect("done list") = files;
            } else {
                sweep(&s3, &files).await;
                self.release().await;
            }
            return Err(e);
        }
        if rows == 0 {
            if crate::shutdown::process_exit_requested() {
                self.release_then_sweep_exit(&s3, None, &files).await;
                return Ok(());
            }
            sweep(&s3, &files).await;
            if matches!(mode, Mode::Append | Mode::Merge) {
                self.store_seeded_watermark().await;
            }
            self.release().await;
            return Ok(());
        }
        let commit_res = crate::pipeline::await_with_shutdown_grace_reserved(
            self.commit(&s3, &files, mode),
            std::time::Duration::from_secs(4),
            crate::shutdown::EXIT_MARKER_RESERVE,
        )
        .await
        .unwrap_or_else(|()| {
            Ok(CommitEnd::Unknown(Error::Transfer(
                ICEBERG_COMMIT_UNKNOWN_EXIT_ERR.into(),
            )))
        });
        if self.is_cdc_bootstrap {
            return match commit_res {
                Ok(CommitEnd::Done) => {
                    self.release_or_exit().await;
                    Ok(())
                }
                Ok(CommitEnd::Unknown(e)) => {
                    // The catalog might have landed the snapshot (or shutdown
                    // grace expired while commit was still in flight): skip
                    // sweeping files and skip `drop_table`; release the marker
                    // in `discard()` after `ctrl.run_before_release()` finishes
                    // (slot drop first, then marker release).
                    self.commit_unknown.store(true, Ordering::Release);
                    Err(e)
                }
                Err(e) => {
                    // Definite failure: restore `files` and keep the marker so
                    // `pipeline::run` runs `ctrl.run_before_release()` strictly
                    // BEFORE `discard()` drops any 0-snapshot table, releases
                    // the marker, and sweeps `files`.
                    *self.done.lock().expect("done list") = files;
                    Err(e)
                }
            };
        }
        let out = match commit_res {
            Ok(CommitEnd::Done) => Ok(()),
            Ok(CommitEnd::Unknown(e)) => {
                // The catalog might have landed the snapshot: sweeping its
                // files would corrupt a live table. Orphans are the cheaper
                // risk; a re-run settles it (review P0-5).
                self.commit_unknown.store(true, Ordering::Release);
                if matches!(mode, Mode::Append)
                    && self.cursor.is_none()
                    && crate::shutdown::process_exit_requested()
                {
                    self.keep_marker_on_unknown.store(true, Ordering::Release);
                }
                Err(e)
            }
            Err(e) => {
                if !matches!(&e, Error::Fenced(_)) || !self.commit_unknown.load(Ordering::Acquire) {
                    if crate::shutdown::process_exit_requested() {
                        self.release_then_sweep_exit(&s3, None, &files).await;
                        return Err(e);
                    }
                    // The commit never happened — no snapshot references these
                    // objects; sweep them so a failed run leaves no stray bytes.
                    // (0.56.0 never swept the one merge delete object here.)
                    sweep(&s3, &files).await;
                }
                Err(e)
            }
        };
        // Released on both arms: a run that failed at the commit is just as
        // finished as one that succeeded, and leaving its marker would make the
        // next run wait out the reap horizon for nothing.
        self.release_or_exit().await;
        out
    }
}

pub(crate) const ICEBERG_COMMIT_UNKNOWN_EXIT_ERR: &str =
    "iceberg commit outcome unknown after process exit requested";

impl IcebergSink {
    fn abandon_marker_local(&self) {
        if let Some(a) = self.announced.lock().expect("announcement").take() {
            a.abandon();
        }
    }

    fn must_keep_marker(&self) -> bool {
        self.keep_marker_on_unknown.load(Ordering::Acquire)
    }

    async fn release_or_exit(&self) {
        if self.must_keep_marker() {
            self.stop_keeper().await;
            self.abandon_marker_local();
            return;
        }
        if crate::shutdown::process_exit_requested() {
            self.release_bounded(crate::shutdown::exit_cleanup_budget(crate::shutdown::PROCESS_EXIT_BUDGET)).await;
        } else {
            self.release().await;
        }
    }

    async fn release_then_sweep_exit(&self, s3: &IceStorage, prefix: Option<&str>, files: &[FileDone]) {
        if self.must_keep_marker() {
            self.stop_keeper().await;
            self.abandon_marker_local();
        } else {
            self.release_bounded(crate::shutdown::exit_cleanup_budget(crate::shutdown::PROCESS_EXIT_BUDGET)).await;
        }
        let rem = crate::shutdown::exit_remaining_reserved(std::time::Duration::from_millis(2500), crate::shutdown::EXIT_MARKER_RESERVE);
        let done = if rem >= std::time::Duration::from_millis(250) {
            tokio::time::timeout(rem, async {
                if let Some(p) = prefix { s3.abort_stale_uploads(p).await; }
                sweep(s3, files).await;
            }).await.is_ok()
        } else {
            false
        };
        if !done && (prefix.is_some() || !files.is_empty()) {
            let pfx = prefix.unwrap_or(&self.key_prefix);
            let msg = format!("iceberg exit sweep incomplete; orphan data files may remain under prefix {pfx}");
            crate::progress::warn(&msg);
            eprintln!("[iceberg] {msg}");
        }
    }

    /// F2: a 0-row incremental run that bootstrapped its watermark from the
    /// footers stores it as a properties-only commit (no snapshot), guarded
    /// by the snapshot it read: if anything committed since, the stamp is
    /// skipped and the next run bootstraps again — never a watermark over
    /// data it did not see. Best-effort: the run moved nothing, so a failed
    /// stamp is a note, not an error.
    async fn store_seeded_watermark(&self) {
        let (Some(wm), Some(meta), Some((ci, _))) = (&self.seeded, &self.meta, self.cursor) else {
            return;
        };
        let updates = vec![TableUpdate::SetProperties {
            updates: HashMap::from([
                (self.wm_prop(), wm.clone()),
                (self.cur_prop(), self.names[ci].clone()),
            ]),
        }];
        let requirements = vec![
            TableRequirement::UuidMatch { uuid: meta.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: meta.current_snapshot_id(),
            },
        ];
        let commit_try = {
            let _cat_guard = if self.s3_tables_managed {
                Some(self.cat_commit_mu.lock().await)
            } else {
                None
            };
            self.conn
                .commit_table(&self.table, &requirements, &updates)
                .await
        };
        match commit_try {
            Ok(CommitTry::Done) | Ok(CommitTry::Conflict) => {}
            Ok(CommitTry::Unknown(e)) | Err(e) => crate::progress::note(&format!(
                "iceberg: could not store the bootstrapped watermark of {} ({e}); \
                 the next run reads it from the data files again",
                self.table
            )),
        }
    }
}

/// The run's max watermark and the tie at it, over every pipe's file: the
/// pipes whose own max equals the run's max contribute (count and hash both
/// add — the hash is an order-independent sum).
fn merged_tie(files: &[FileDone], numeric: bool) -> (Option<String>, (u64, u128)) {
    let wm = files
        .iter()
        .fold(None, |acc, f| wm_max(acc, f.wm.clone(), numeric));
    let mut tie = (0u64, 0u128);
    for f in files {
        if f.wm.is_some() && f.wm == wm {
            tie.0 += f.tie.0;
            tie.1 = tie.1.wrapping_add(f.tie.1);
        }
    }
    (wm, tie)
}

/// Delete every object this run completed but never committed — the data file
/// and, in merge mode, its streamed key companion. Written once so no cleanup
/// path can forget the companion (0.56.0's leak).
async fn sweep(s3: &IceStorage, files: &[FileDone]) {
    for f in files {
        let _ = s3.delete(&f.key).await;
        if let Some(d) = &f.delete {
            let _ = s3.delete(&d.key).await;
        }
    }
}

impl IcebergSink {
    /// `commit_inner`, with the rule its `?` exits could not express: once an
    /// attempt answered ambiguously, ANY later failure (a manifest GET, a
    /// PUT) is Unknown too — that attempt may still land and reference these
    /// files, so the caller must not sweep them (MASTER review M-14).
    async fn commit(&self, s3: &IceStorage, files: &[FileDone], mode: Mode) -> Result<CommitEnd> {
        let mut ambiguous = false;
        match self.commit_inner(s3, files, mode, &mut ambiguous).await {
            Err(e @ Error::Fenced(_)) => {
                self.fence_signal.trip(e.to_string());
                if ambiguous {
                    self.commit_unknown.store(true, Ordering::Release);
                }
                Err(e)
            }
            Err(e) if ambiguous => Ok(CommitEnd::Unknown(e)),
            other => other,
        }
    }

    async fn commit_inner(
        &self,
        s3: &IceStorage,
        files: &[FileDone],
        mode: Mode,
        ambiguous: &mut bool,
    ) -> Result<CommitEnd> {
        let meta0 = self.meta.clone().expect("prepare ran");
        let schema = meta0.current_schema().clone();
        let pspec = meta0.default_partition_spec().as_ref().clone();

        // -- data files (immutable across commit retries)
        let added_rows: u64 = files.iter().map(|f| f.rows).sum();
        let added_bytes: u64 = files.iter().map(|f| f.bytes).sum();
        let data_files: Vec<DataFile> = files
            .iter()
            .map(|f| {
                let mut b = DataFileBuilder::default();
                b.content(DataContentType::Data)
                    .file_path(f.path.clone())
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition_value(&pspec))
                    .record_count(f.rows)
                    .file_size_in_bytes(f.bytes);
                apply_col_stats_to_datafile(
                    &mut b,
                    self.field_ids.as_ref(),
                    self.delivered.as_ref(),
                    &f.stats,
                );
                b.build()
                    .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))
            })
            .collect::<Result<_>>()?;

        // -- merge: one equality-delete file per data file, streamed by the
        // loaders (the delta's keys never gather in memory; I4/I6)
        let merge_fids: Vec<i32> = self.merge_keys.iter().map(|&(_, fid)| fid).collect();
        let delete_files = delete_data_files(
            files,
            mode,
            &merge_fids,
            &partition_value(&pspec),
        )?;

        // -- new watermark: the freshest cursor value this run shipped
        let numeric = self.cursor.map(|(_, n)| n).unwrap_or(false);
        let new_wm = files
            .iter()
            .fold(None, |acc, f| wm_max(acc, f.wm.clone(), numeric));

        // -- optimistic-concurrency commit loop
        let (schema_id0, spec_id0) = (meta0.current_schema_id(), meta0.default_partition_spec_id());
        let mut meta = meta0;
        // Every attempt's snapshot id: a late-landing 504 from an earlier
        // attempt must be visible to every later reload, or the next attempt
        // commits the same content twice (review P0-5c).
        // Do NOT seed `tried` with `self.fenced_snapshot_id`, or `Unknown` /
        // `Conflict` checks would mistake the 0-file fence snapshot for a
        // landed data commit and return `Done` with zero data written.
        let mut tried: Vec<i64> = Vec::new();
        // Once ANY attempt answers Unknown, a later plain failure still
        // leaves an earlier attempt able to land late — every later error
        // stays Unknown so the sweep never touches its files (round-2 §1.2).
        // The flag is the caller's, so a `?` exit is judged by it too (M-14).
        for attempt in 0..3u32 {
            self.fence_signal.check()?;
            if let Some(lease) = &self.epoch_lease {
                if let Err(e) = crate::ice_marker::check_epoch_props(meta.properties(), lease) {
                    if matches!(&e, Error::Fenced(_)) {
                        self.fence_signal.trip(e.to_string());
                    }
                    return Err(e);
                }
            }
            if matches!(mode, Mode::Append) && self.cursor.is_some() {
                if let Some(ref initial) = self.initial_wm_prop {
                    if meta.properties().get(&self.wm_prop()) != initial.as_ref() {
                        return Err(Error::Transfer(
                            "iceberg append watermark changed before commit; refusing to duplicate rows"
                                .into(),
                        ));
                    }
                }
            }
            // The files were written with the schema and spec the load began
            // with; another writer that evolved either since (a drop and a
            // re-add gives the column a new field id) would have readers see
            // NULL where these files hold values. Only the snapshot ref was
            // required before, so a schema-only change passed (P2).
            if meta.current_schema_id() != schema_id0
                || meta.default_partition_spec_id() != spec_id0
            {
                let e = Error::Transfer(format!(
                    "iceberg: the table's schema or partition spec changed during this load \
                     (schema {} -> {}, spec {} -> {}); its files were written for the old one, \
                     so nothing is committed. Re-run against the new schema.",
                    schema_id0,
                    meta.current_schema_id(),
                    spec_id0,
                    meta.default_partition_spec_id()
                ));
                if *ambiguous {
                    return Ok(CommitEnd::Unknown(e));
                }
                return Err(e);
            }
            let io = FileIO::new_with_memory();
            // D7: this attempt's metadata objects, deleted when the attempt is
            // known not to have landed (refused, or conflicted) — never on an
            // Unknown answer, which may still land and reference them.
            let mut written: Vec<String> = Vec::new();
            let snapshot_id = fresh_snapshot_id(&meta);
            tried.push(snapshot_id);
            let seq = meta.next_sequence_number();
            let parent = meta.current_snapshot_id();
            // A flipped bootstrap (a first append landing as an overwrite)
            // found the table empty. A snapshot that is not one of its own
            // attempts means a peer published meanwhile: overwriting it would
            // drop the peer's rows from the live table after it reported
            // success (MASTER review M-34). Refuse instead.
            let flipped = crate::naming::flipped_bootstrap(self.run.kind(), mode);
            if flipped
                && parent.is_some_and(|p| !tried.contains(&p) && self.fenced_snapshot_id != Some(p))
            {
                return Err(Error::InvalidInput(format!(
                    "another run published {} while this first run was loading it — \
                     the table now has data and this run would have overwritten it. \
                     Re-run: the table's state makes this an incremental load.",
                    self.table
                )));
            }

            // Data manifest (avro via memory FileIO, PUT by our own client).
            let mut manifests: Vec<ManifestFile> = Vec::new();
            if matches!(mode, Mode::Append | Mode::Merge) {
                if let Some(snap) = meta.current_snapshot() {
                    let list_key = self.uri_to_key(snap.manifest_list())?;
                    let bytes = s3.get_object(&list_key).await?;
                    let list = ManifestList::parse_with_version(&bytes, meta.format_version())
                        .map_err(|e| {
                            Error::Transfer(format!("iceberg: manifest list didn't parse: {e}"))
                        })?;
                    manifests.extend(list.consume_entries());
                }
            }
            let (mut data_mf, data_bytes) = write_manifest_avro(
                &io,
                schema.clone(),
                pspec.clone(),
                snapshot_id,
                false,
                &data_files,
                &format!("memory://{}-m0-a{attempt}.avro", self.run_id),
            )
            .await?;
            let data_key = format!(
                "{}metadata/{}-a{attempt}-m0.avro",
                self.key_prefix, self.run_id
            );
            s3.put_object(&data_key, data_bytes).await?;
            written.push(data_key.clone());
            data_mf.manifest_path = format!(
                "{}/metadata/{}-a{attempt}-m0.avro",
                self.location, self.run_id
            );
            manifests.push(data_mf);

            if !delete_files.is_empty() {
                let (mut del_mf, del_bytes) = write_manifest_avro(
                    &io,
                    schema.clone(),
                    pspec.clone(),
                    snapshot_id,
                    true,
                    &delete_files,
                    &format!("memory://{}-m1-a{attempt}.avro", self.run_id),
                )
                .await?;
                let del_key = format!(
                    "{}metadata/{}-a{attempt}-m1.avro",
                    self.key_prefix, self.run_id
                );
                s3.put_object(&del_key, del_bytes).await?;
                written.push(del_key.clone());
                del_mf.manifest_path = format!(
                    "{}/metadata/{}-a{attempt}-m1.avro",
                    self.location, self.run_id
                );
                manifests.push(del_mf);
            }

            // Manifest list.
            let list_buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut lw = ManifestListWriter::v2(
                    Box::new(SharedWrite(list_buf.clone())),
                    snapshot_id,
                    parent,
                    seq,
                );
                lw.add_manifests(manifests.into_iter())
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
                lw.close()
                    .await
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
            }
            let list_key = format!(
                "{}metadata/snap-{snapshot_id}-{attempt}-{}.avro",
                self.key_prefix, self.run_id
            );
            let list_path = format!(
                "{}/metadata/snap-{snapshot_id}-{attempt}-{}.avro",
                self.location, self.run_id
            );
            let list_bytes = std::mem::take(&mut *list_buf.lock().expect("list buf"));
            s3.put_object(&list_key, list_bytes).await?;
            written.push(list_key.clone());

            // Snapshot + updates + requirements.
            let operation = match mode {
                Mode::Replace => Operation::Overwrite,
                Mode::Append => Operation::Append,
                // Row-delta commits (merge, and log_based's delta) stamp overwrite.
                Mode::Merge | Mode::LogBased => Operation::Overwrite,
            };
            let mut props = HashMap::from([
                ("added-data-files".to_string(), data_files.len().to_string()),
                ("added-records".to_string(), added_rows.to_string()),
                ("added-files-size".to_string(), added_bytes.to_string()),
            ]);
            if !delete_files.is_empty() {
                props.insert(
                    "added-delete-files".to_string(),
                    delete_files.len().to_string(),
                );
                props.insert(
                    "added-equality-deletes".to_string(),
                    delete_files
                        .iter()
                        .map(|d| d.record_count())
                        .sum::<u64>()
                        .to_string(),
                );
            }
            let snapshot = Snapshot::builder()
                .with_manifest_list(list_path)
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(seq)
                .with_summary(Summary {
                    operation,
                    additional_properties: props,
                })
                .with_schema_id(meta.current_schema_id())
                .with_timestamp_ms(snapshot_ts(&meta))
                .build();

            let mut updates = vec![
                TableUpdate::AddSnapshot { snapshot },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: SnapshotReference::new(
                        snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
            ];
            // Watermark state rides the same commit. Replace clears EVERY
            // source's state and writes none (house semantics: a replace run
            // never seeds state; the next incremental bootstraps from data —
            // here, footer statistics). Append/merge write their own key.
            let mut prop_removals: Vec<String> = Vec::new();
            if mode == Mode::Replace {
                prop_removals.extend(
                    meta.properties()
                        .keys()
                        .filter(|k| {
                            k.starts_with("apitap.watermark.")
                                || k.starts_with("apitap.watermark-cursor.")
                                || k.starts_with("apitap.watermark-tie.")
                                || k.starts_with("apitap.watermark-rows.")
                        })
                        // A flipped bootstrap sets its own keys below; removing
                        // and setting one key in a single commit is not ordered.
                        .filter(|k| !(flipped && (**k == self.wm_prop() || **k == self.cur_prop())))
                        .cloned(),
                );
            }
            if self.s3_tables_managed {
                if let Some(a) = self.announced.lock().expect("announcement").as_ref() {
                    for n in a.names() {
                        let k = format!("{RUN_CLAIM_PROP_PREFIX}{n}");
                        if !prop_removals.contains(&k) {
                            prop_removals.push(k);
                        }
                    }
                }
            }
            if !prop_removals.is_empty() {
                updates.push(TableUpdate::RemoveProperties {
                    removals: prop_removals,
                });
            }
            // A flipped bootstrap is a first incremental run: it seeds its own
            // state like any append, or run 2 must rebuild the watermark from
            // footer statistics — which a decimal cursor could not (M-34).
            let mut set_props: HashMap<String, String> = HashMap::new();
            if mode != Mode::Replace || flipped {
                if let Some(wm) = &new_wm {
                    let cursor_name = self
                        .cursor
                        .map(|(i, _)| self.names[i].clone())
                        .unwrap_or_default();
                    set_props.insert(self.wm_prop(), wm.clone());
                    set_props.insert(self.cur_prop(), cursor_name);
                    if mode == Mode::Merge {
                        set_props.insert(self.tie_prop(), tie_render(merged_tie(files, numeric).1));
                    }
                }
            }
            if let Some(lease) = &self.epoch_lease {
                set_props.insert(
                    crate::ice_marker::EPOCH_PROP_KEY.to_string(),
                    lease.to_prop_value(),
                );
            }
            if !set_props.is_empty() {
                updates.push(TableUpdate::SetProperties { updates: set_props });
            }
            let requirements = vec![
                TableRequirement::UuidMatch { uuid: meta.uuid() },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: schema_id0,
                },
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: spec_id0,
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: parent,
                },
            ];

            // Serialize ONLY `CatalogProperties` (`s3_tables_managed`) commit
            // attempts with marker renewals, releasing the mutex strictly
            // before cleanup, reload, or retry backoff. `ObjectStore` never
            // acquires this mutex so slow catalog commits never block S3/GCS
            // marker renewals.
            let commit_res = {
                let _cat_guard = if self.s3_tables_managed {
                    Some(self.cat_commit_mu.lock().await)
                } else {
                    None
                };
                self.conn
                    .commit_table(&self.table, &requirements, &updates)
                    .await
            };
            let commit_try = match commit_res {
                Ok(t) => t,
                Err(e) => {
                    // A definite refusal: THIS attempt did not land.
                    for k in &written {
                        let _ = s3.delete(k).await;
                    }
                    if *ambiguous {
                        return Ok(CommitEnd::Unknown(e));
                    }
                    return Err(e);
                }
            };
            match commit_try {
                CommitTry::Done => return Ok(CommitEnd::Done),
                CommitTry::Conflict => {
                    // Someone committed between our load and now: reload,
                    // re-derive parent/sequence, rebuild manifests, try again.
                    // This attempt's requirements failed, so it did not land.
                    for k in &written {
                        let _ = s3.delete(k).await;
                    }
                }
                CommitTry::Unknown(e) => {
                    // The status is unknown, but the snapshot id is OURS:
                    // reload and ask whether any attempt's snapshot exists.
                    // If one does, the commit landed — returning Done keeps
                    // the caller from sweeping the files it references (a
                    // lost 5xx used to delete them and corrupt the table).
                    // A FAILING reload is unknown, not failed (review
                    // P0-5b): the sweep must not run on a maybe-committed
                    // snapshot either.
                    let fresh = match self.conn.load_table(&self.table).await {
                        Ok(Some(t)) => t.metadata,
                        Ok(None) => {
                            return Ok(CommitEnd::Unknown(Error::Transfer(
                                "iceberg: table vanished after an ambiguous commit".into(),
                            )))
                        }
                        Err(re) => return Ok(CommitEnd::Unknown(re)),
                    };
                    if tried.iter().any(|id| snapshot_landed(&fresh, *id)) {
                        return Ok(CommitEnd::Done);
                    }
                    *ambiguous = true;
                    if let Some(lease) = &self.epoch_lease {
                        if let Err(fe) =
                            crate::ice_marker::check_epoch_props(fresh.properties(), lease)
                        {
                            if matches!(&fe, Error::Fenced(_)) {
                                self.fence_signal.trip(fe.to_string());
                            }
                            return Err(fe);
                        }
                    }
                    if attempt == 2 {
                        return Ok(CommitEnd::Unknown(e));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250u64 << attempt)).await;
                    meta = fresh;
                    continue;
                }
            }
            meta = match self.conn.load_table(&self.table).await {
                Ok(Some(t)) => t.metadata,
                // Ambiguous like the Unknown arm: don't claim failure.
                Ok(None) => {
                    return Ok(CommitEnd::Unknown(Error::Transfer(
                        "iceberg: table vanished mid-commit".into(),
                    )))
                }
                Err(re) => return Ok(CommitEnd::Unknown(re)),
            };
            // A conflict can mask a LATE landing of an earlier attempt (the
            // late-504 double-commit, review P0-5c).
            if tried.iter().any(|id| snapshot_landed(&meta, *id)) {
                return Ok(CommitEnd::Done);
            }
            if let Some(lease) = &self.epoch_lease {
                if let Err(fe) = crate::ice_marker::check_epoch_props(meta.properties(), lease) {
                    if matches!(&fe, Error::Fenced(_)) {
                        self.fence_signal.trip(fe.to_string());
                    }
                    return Err(fe);
                }
            }
        }
        if *ambiguous {
            return Ok(CommitEnd::Unknown(Error::Transfer(
                "iceberg: commit conflicted 3 times (after an ambiguous attempt) — \
                 another writer is racing this table; a re-run settles it"
                    .into(),
            )));
        }
        Err(Error::Transfer(
            "iceberg: commit conflicted 3 times — another writer is racing this \
             table; re-run the transfer"
                .into(),
        ))
    }
}

/// One equality-delete `DataFile` per data file, in merge mode. Pure, so the
/// one-to-one rule (I6) is unit-testable: every data file must carry its
/// streamed key companion, with the same row count and the table's field id.
/// Replace/append must carry none.
/// A data file's partition under an unpartitioned spec: empty, or one null
/// per field when every field is a `void` transform (a v1 table's removed
/// partition fields, kept by an upgrade to v2). Such a table was refused as
/// "partitioned", and an empty struct beside void fields would fail the
/// manifest's per-field zip (P2, R3-22).
fn partition_value(spec: &iceberg::spec::PartitionSpec) -> Struct {
    if spec.fields().is_empty() {
        Struct::empty()
    } else {
        Struct::from_iter(spec.fields().iter().map(|_| None))
    }
}

fn delete_data_files(
    files: &[FileDone],
    mode: Mode,
    fids: &[i32],
    part: &Struct,
) -> Result<Vec<DataFile>> {
    if mode != Mode::Merge {
        if files.iter().any(|f| f.delete.is_some()) {
            return Err(Error::Transfer(format!(
                "iceberg: {mode:?} run has delete files — refusing to commit"
            )));
        }
        return Ok(Vec::new());
    }
    if fids.is_empty() {
        return Err(Error::Transfer(
            "iceberg merge: no merge-key field id resolved in prepare".into(),
        ));
    }
    files
        .iter()
        .map(|f| {
            let d = f.delete.as_ref().ok_or_else(|| {
                Error::Transfer(format!(
                    "iceberg merge: data file {} has no delete file — refusing to commit",
                    f.path
                ))
            })?;
            if d.rows != f.rows {
                return Err(Error::Transfer(format!(
                    "iceberg merge: delete file for {} has {} keys for {} rows",
                    f.path, d.rows, f.rows
                )));
            }
            DataFileBuilder::default()
                .content(DataContentType::EqualityDeletes)
                .file_path(d.path.clone())
                .file_format(DataFileFormat::Parquet)
                .partition(part.clone())
                .record_count(d.rows)
                .file_size_in_bytes(d.bytes)
                .equality_ids(Some(fids.to_vec()))
                .build()
                .map_err(|e| Error::Transfer(format!("iceberg delete file: {e}")))
        })
        .collect()
}

/// One Avro manifest, written through an in-memory FileIO (the spec writers
/// demand an `OutputFile`), handed back as bytes for our own PUT.
async fn write_manifest_avro(
    io: &FileIO,
    schema: iceberg::spec::SchemaRef,
    pspec: iceberg::spec::PartitionSpec,
    snapshot_id: i64,
    deletes: bool,
    dfs: &[DataFile],
    mem_path: &str,
) -> Result<(ManifestFile, Vec<u8>)> {
    write_manifest_avro_seq(
        io,
        schema,
        pspec,
        snapshot_id,
        UNASSIGNED_SEQUENCE_NUMBER,
        deletes,
        dfs,
        mem_path,
    )
    .await
}

/// Like [`write_manifest_avro`], stamping an explicit Iceberg v2 sequence number
/// (`seq != UNASSIGNED_SEQUENCE_NUMBER`) on both every `ManifestEntry` and the
/// returned `ManifestFile` so multi-window batched commits preserve strict
/// per-window delete-vs-data ordering across all readers.
#[allow(clippy::too_many_arguments)]
async fn write_manifest_avro_seq(
    io: &FileIO,
    schema: iceberg::spec::SchemaRef,
    pspec: iceberg::spec::PartitionSpec,
    snapshot_id: i64,
    seq: i64,
    deletes: bool,
    dfs: &[DataFile],
    mem_path: &str,
) -> Result<(ManifestFile, Vec<u8>)> {
    let out = io
        .new_output(mem_path)
        .map_err(|e| Error::Transfer(format!("iceberg manifest io: {e}")))?;
    let b = ManifestWriterBuilder::new(out, Some(snapshot_id), schema, pspec);
    let mut w = if deletes {
        b.build_v2_deletes()
    } else {
        b.build_v2_data()
    };
    for df in dfs {
        w.add_file(df.clone(), seq)
            .map_err(|e| Error::Transfer(format!("iceberg manifest: {e}")))?;
    }
    let mut mf = w
        .write_manifest_file()
        .await
        .map_err(|e| Error::Transfer(format!("iceberg manifest: {e}")))?;
    if seq != UNASSIGNED_SEQUENCE_NUMBER {
        mf.sequence_number = seq;
        mf.min_sequence_number = seq;
    }
    let bytes = io
        .new_input(mem_path)
        .map_err(|e| Error::Transfer(format!("iceberg manifest io: {e}")))?
        .read()
        .await
        .map_err(|e| Error::Transfer(format!("iceberg manifest io: {e}")))?
        .to_vec();
    Ok((mf, bytes))
}

/// `FileWrite` into a shared Vec — the manifest-list writer wants an owned
/// `Box<dyn FileWrite>`, we want the bytes back to PUT ourselves.
struct SharedWrite(Arc<Mutex<Vec<u8>>>);

#[async_trait::async_trait]
impl FileWrite for SharedWrite {
    async fn write(&mut self, bs: bytes::Bytes) -> iceberg::Result<()> {
        self.0.lock().expect("shared write").extend_from_slice(&bs);
        Ok(())
    }
    async fn close(&mut self) -> iceberg::Result<()> {
        Ok(())
    }
}

/// One column of equality-delete keys for single or composite PK Iceberg CDC.
#[derive(Clone, Debug)]
pub(crate) enum DeleteCol {
    Int(Vec<i64>),
    Text(Vec<String>),
    /// Whole-number decimal keys (`scale == 0`, e.g. MySQL `BIGINT UNSIGNED` as `decimal(20, 0)`).
    Dec { precision: u32, vals: Vec<i128> },
}

impl DeleteCol {
    pub(crate) fn len(&self) -> usize {
        match self {
            DeleteCol::Int(v) => v.len(),
            DeleteCol::Text(v) => v.len(),
            DeleteCol::Dec { vals, .. } => vals.len(),
        }
    }
}

/// A 1..K-column parquet file holding the equality-delete key tuples.
/// Every column's field id must be the TABLE's own field id for that column.
fn write_delete_parquet(
    names: &[&str],
    delivered: &[&Delivered],
    field_ids: &[i32],
    cols: &[DeleteCol],
) -> Result<Vec<u8>> {
    if names.is_empty()
        || names.len() != delivered.len()
        || names.len() != field_ids.len()
        || names.len() != cols.len()
    {
        return Err(Error::Transfer(
            "delete parquet: mismatched key column count".into(),
        ));
    }
    let nrows = cols[0].len();
    for c in cols {
        if c.len() != nrows {
            return Err(Error::Transfer(
                "delete parquet: key column row counts differ".into(),
            ));
        }
    }
    use parquet::basic::Compression;
    use parquet::data_type::{
        ByteArray, ByteArrayType, FixedLenByteArray, FixedLenByteArrayType, Int32Type, Int64Type,
    };
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type;

    let mut fields = Vec::with_capacity(names.len());
    for ((&name, &d), &fid) in names.iter().zip(delivered.iter()).zip(field_ids.iter()) {
        // The same gate the bulk encoder's key companion asks (I7/I5): one
        // spelling for what a merge key may be.
        merge_key_ok(d)?;
        fields.push(parquet_field(
            name,
            d,
            fid,
            crate::wire::bqparquet::ParquetLane::Iceberg,
        )?);
    }
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(fields)
            .build()
            .map_err(|e| Error::Transfer(format!("delete parquet schema: {e}")))?,
    );
    let props = Arc::new(
        WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build(),
    );
    let mut w = SerializedFileWriter::new(Vec::new(), schema, props)
        .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
    {
        let mut rg = w
            .next_row_group()
            .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
        let defs = vec![1i16; nrows];
        for (d, dcol) in delivered.iter().zip(cols.iter()) {
            let mut col = rg
                .next_column()
                .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?
                .expect("delete key column");
            match (d, dcol) {
                (Delivered::Int { .. }, DeleteCol::Int(ints)) => {
                    col.typed::<Int64Type>()
                        .write_batch(ints, Some(&defs), None)
                        .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
                }
                (Delivered::Decimal { p, s: 0 }, DeleteCol::Dec { precision, vals }) => {
                    let (dp, _) = crate::wire::bqparquet::decimal_ps(*p, 0);
                    if dp != *precision {
                        return Err(Error::Transfer(format!(
                            "delete parquet: decimal precision mismatch ({dp} != {precision})"
                        )));
                    }
                    match crate::wire::bqparquet::dec_phys(
                        dp,
                        crate::wire::bqparquet::ParquetLane::Iceberg,
                    ) {
                        crate::wire::bqparquet::DecPhys::Int32 => {
                            let ints: Vec<i32> = vals
                                .iter()
                                .map(|&v| {
                                    i32::try_from(v).map_err(|_| {
                                        Error::Transfer(
                                            "delete parquet: decimal(p<=9) overflows i32".into(),
                                        )
                                    })
                                })
                                .collect::<Result<_>>()?;
                            col.typed::<Int32Type>()
                                .write_batch(&ints, Some(&defs), None)
                                .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
                        }
                        crate::wire::bqparquet::DecPhys::Int64 => {
                            let ints: Vec<i64> = vals
                                .iter()
                                .map(|&v| {
                                    i64::try_from(v).map_err(|_| {
                                        Error::Transfer(
                                            "delete parquet: decimal(p<=18) overflows i64".into(),
                                        )
                                    })
                                })
                                .collect::<Result<_>>()?;
                            col.typed::<Int64Type>()
                                .write_batch(&ints, Some(&defs), None)
                                .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
                        }
                        crate::wire::bqparquet::DecPhys::Fixed(len) => {
                            let mut arena = Vec::with_capacity(vals.len() * len);
                            for &v in vals {
                                let be = v.to_be_bytes();
                                arena.extend_from_slice(&be[16 - len..]);
                            }
                            let arena = bytes::Bytes::from(arena);
                            let fvals: Vec<FixedLenByteArray> = (0..vals.len())
                                .map(|i| FixedLenByteArray::from(ByteArray::from(arena.slice(i * len..(i + 1) * len))))
                                .collect();
                            col.typed::<FixedLenByteArrayType>()
                                .write_batch(&fvals, Some(&defs), None)
                                .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
                        }
                    }
                }
                (_, DeleteCol::Text(texts)) => {
                    // One buffer, sliced per key (a refcount bump each), instead
                    // of one allocation per key — the bulk encoder's arena rule.
                    let mut arena = Vec::with_capacity(texts.iter().map(|s| s.len()).sum());
                    for s in texts {
                        arena.extend_from_slice(s.as_bytes());
                    }
                    let arena = bytes::Bytes::from(arena);
                    let mut o = 0usize;
                    let vals: Vec<ByteArray> = texts
                        .iter()
                        .map(|s| {
                            o += s.len();
                            ByteArray::from(arena.slice(o - s.len()..o))
                        })
                        .collect();
                    col.typed::<ByteArrayType>()
                        .write_batch(&vals, Some(&defs), None)
                        .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
                }
                _ => {
                    return Err(Error::Transfer(
                        "delete parquet: key column type does not match DeleteCol variant".into(),
                    ));
                }
            }
            col.close()
                .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
        }
        rg.close()
            .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
    }
    w.into_inner()
        .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))
}

// ============================================================================
// log_based CDC surface (crate::logbased::dest_ice drives this)
// ============================================================================

// The cursor name a log_based watermark records (the SQL dests'
// `_apitap_state.cursor_col = '_lsn'` contract).
use crate::naming::STATE_CURSOR_LSN as CDC_CURSOR;

const NUMERIC_OID: u32 = 1700;

/// This source's state on the table, as the row the SQL destinations would
/// hold, for `naming::state_verdict` to judge. `None` = no table, or no
/// watermark-cursor property for this source (fresh, or replaced — the replace
/// path strips every apitap watermark property).
///
/// Iceberg records no mode, so it is read off the cursor: `_lsn` is only ever
/// written by a drain, any other cursor only by append/merge.
fn state_row_of(
    props: &HashMap<String, String>,
    source_id: &str,
) -> Option<crate::naming::StateRow> {
    let cur = props.get(&cur_prop_for(source_id))?;
    let mode = if cur == CDC_CURSOR {
        crate::naming::STATE_MODE_CDC
    } else {
        "append/merge"
    };
    Some(crate::naming::StateRow::new(
        props.get(&wm_prop_for(source_id)).cloned(),
        Some(cur.clone()),
        Some(mode.to_string()),
    ))
}

pub(crate) async fn cdc_load_table(
    conn: &IcebergConn,
    table: &str,
) -> Result<Option<LoadedTable>> {
    conn.load_table(table).await
}

/// Pre-check an Iceberg table's run markers (`metadata/apitap-runs/` or
/// `apitap.run.*` catalog properties) using `inspect_group_run_markers`.
/// Returns `Ok(())` when the table does not exist yet or has no blocking peer
/// markers, `v2_active_lock_error` for active `v:2` (`epoch >= 1`) leases, and
/// manual refusal for legacy / `epoch == 0` markers.
pub(crate) async fn cdc_check_run_markers(
    conn: &IcebergConn,
    table: &str,
    run: &crate::naming::RunId,
) -> Result<()> {
    match inspect_group_run_markers(
        conn,
        &[table],
        run,
        crate::ice_marker::global_proof_of_death(),
        std::time::Instant::now(),
    )
    .await?
    {
        GroupMarkerScan::Clean { .. } | GroupMarkerScan::NeedsTakeover { .. } => Ok(()),
    }
}

pub(crate) fn cdc_state_from_meta(
    meta: &TableMetadata,
    source_id: &str,
) -> Option<crate::naming::StateRow> {
    state_row_of(meta.properties(), source_id)
}

pub(crate) fn cdc_watermark_and_rows_from_meta(
    meta: &TableMetadata,
    source_id: &str,
) -> Option<(u64, u64)> {
    let props = meta.properties();
    if props.get(&cur_prop_for(source_id)).map(String::as_str) != Some(CDC_CURSOR) {
        return None;
    }
    let wm = props.get(&wm_prop_for(source_id))?.trim().parse::<u64>().ok()?;
    let rows = props
        .get(&rows_prop_for(source_id))
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0);
    Some((wm, rows))
}

#[allow(dead_code)]
pub(crate) async fn cdc_read_state(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
) -> Result<Option<crate::naming::StateRow>> {
    let Some(loaded) = conn.load_table(table).await? else {
        return Ok(None);
    };
    Ok(state_row_of(loaded.metadata.properties(), source_id))
}

/// Property key marking an in-progress initial CDC snapshot on Iceberg.
/// Intentionally outside `apitap.watermark.*` so 0.75.20's fan-in guard
/// (`k.starts_with("apitap.watermark.")`) never treats it as another source.
pub(crate) fn bootstrap_pending_prop_for(source_id: &str) -> String {
    format!("apitap.bootstrap-pending.{source_id}")
}

/// Tombstone value written via `SetProperties` if a catalog rejects
/// `RemoveProperties` with a permanent 4xx status. Treated as "no marker"
/// everywhere in the engine so future healthy cycles perform zero writes.
pub(crate) const BOOTSTRAP_PENDING_CLOSED: &str = "closed";

pub(crate) fn is_bootstrap_pending_closed(val: &str) -> bool {
    val == BOOTSTRAP_PENDING_CLOSED
}

/// True for permanent 4xx rejections (including 403 Forbidden) and 501 Not
/// Implemented on `RemoveProperties`, where falling back to
/// `SetProperties(apitap.bootstrap-pending.<sid> = "closed")` is safe.
/// Excludes 401 (unauthenticated), 408 (timeout), 409/412 (conflict),
/// 429 (throttle), and all other 5xx codes (500, 502, 503, 504).
pub(crate) fn is_remove_props_permanent_4xx(status: u16) -> bool {
    status == 501
        || ((400..500).contains(&status) && !matches!(status, 401 | 408 | 409 | 412 | 429))
}

/// Proof payload stored under [`bootstrap_pending_prop_for`] during an initial
/// `Dest::Ice` CDC bootstrap. Removed strictly after all N tables commit their
/// watermark and source identity (`set_source_rel` / `stamp`).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct BootstrapPendingMarker {
    pub v: u32,
    pub group_sig: String,
    pub lsn: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slot_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_id: Option<u64>,
}

impl BootstrapPendingMarker {
    pub(crate) fn new_pg(group_sig: &str, lsn: u64, relid: u32, slot_name: &str) -> Self {
        Self {
            v: 1,
            group_sig: group_sig.to_string(),
            lsn,
            relid: Some(relid),
            slot_name: Some(slot_name.to_string()),
            server_id: None,
        }
    }

    pub(crate) fn new_mysql(group_sig: &str, lsn: u64, server_id: u64) -> Self {
        Self {
            v: 1,
            group_sig: group_sig.to_string(),
            lsn,
            relid: None,
            slot_name: None,
            server_id: Some(server_id),
        }
    }

    pub(crate) fn to_json(&self) -> String {
        serde_json::to_string(self).expect("BootstrapPendingMarker always serializes")
    }

    pub(crate) fn parse_pg(raw: &str) -> Option<Self> {
        let m: Self = serde_json::from_str(raw).ok()?;
        (m.v == 1
            && !m.group_sig.is_empty()
            && m.relid.is_some()
            && m.slot_name.as_deref().is_some_and(|s| !s.is_empty()))
        .then_some(m)
    }

    pub(crate) fn parse_mysql(raw: &str) -> Option<Self> {
        let m: Self = serde_json::from_str(raw).ok()?;
        (m.v == 1 && !m.group_sig.is_empty() && m.server_id.is_some()).then_some(m)
    }
}

pub(crate) fn cdc_bootstrap_pending_from_meta(
    meta: &TableMetadata,
    source_id: &str,
) -> Option<String> {
    meta.properties()
        .get(&bootstrap_pending_prop_for(source_id))
        .filter(|v| !is_bootstrap_pending_closed(v))
        .cloned()
}

/// Props-only watermark write (bootstrap finish, and windows with no traffic
/// for the table). No snapshot: the data did not change.
/// Remove one source's CDC watermark properties. A failed group bootstrap must
/// leave no state, and on Iceberg the state IS a pair of table properties.
pub(crate) async fn cdc_clear_watermark(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
) -> Result<()> {
    let Some(loaded) = conn.load_table(table).await? else {
        return Ok(());
    };
    let meta = loaded.metadata;
    let removals: Vec<String> = [
        wm_prop_for(source_id),
        cur_prop_for(source_id),
        rows_prop_for(source_id),
        bootstrap_pending_prop_for(source_id),
    ]
    .into_iter()
    .filter(|k| meta.properties().contains_key(k))
    .collect();
    if removals.is_empty() {
        return Ok(());
    }
    let requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
    // Every outcome, not `.map(|_| ())`: an Unknown (a 5xx, a lost answer)
    // read as cleared, leaving a failed bootstrap's watermark with no error
    // anywhere (P2). A Conflict is the table replaced — its properties went
    // with it.
    match conn
        .commit_table(
            table,
            &requirements,
            &[TableUpdate::RemoveProperties { removals }],
        )
        .await?
    {
        CommitTry::Done | CommitTry::Conflict => Ok(()),
        CommitTry::Unknown(e) => Err(e),
    }
}

/// Strict recovery clear for B316: removes the watermark, cursor, rows,
/// `bootstrap-pending`, `source-relid`, and any extra source-id state rows
/// (e.g. MySQL `server-identity:*`, `mysql-cols:*`, `mysnap-meta:*`) in ONE
/// catalog commit, propagating `Conflict`, `Unknown`, and rejection errors.
/// Only falls back to `SetProperties(..., "closed")` on permanent 4xx when
/// `bootstrap-pending` is the sole key being removed (never while watermarks
/// remain, which would discard recovery proof).
pub(crate) async fn cdc_clear_bootstrap_recovery(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    extra_source_ids: &[String],
) -> Result<()> {
    cdc_clear_bootstrap_recovery_with_epoch(conn, table, source_id, extra_source_ids, None).await
}

pub(crate) async fn cdc_clear_bootstrap_recovery_with_epoch(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    extra_source_ids: &[String],
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
) -> Result<()> {
    let pending_key = bootstrap_pending_prop_for(source_id);
    let mut candidates = vec![
        wm_prop_for(source_id),
        cur_prop_for(source_id),
        rows_prop_for(source_id),
        pending_key.clone(),
        relid_prop_for(source_id),
    ];
    for extra in extra_source_ids {
        candidates.push(wm_prop_for(extra));
        candidates.push(cur_prop_for(extra));
        candidates.push(rows_prop_for(extra));
    }
    let max_attempts = if epoch_lease.is_some() { 3u32 } else { 1u32 };
    let mut loaded_opt = conn.load_table(table).await?;
    for attempt in 0..max_attempts {
        let Some(loaded) = loaded_opt.take() else {
            return Ok(());
        };
        let meta = loaded.metadata;
        if let Some(lease) = epoch_lease {
            crate::ice_marker::check_epoch_props(meta.properties(), lease)?;
        }
        let props = meta.properties();
        let mut removals = Vec::new();
        for k in &candidates {
            if k == crate::ice_marker::EPOCH_PROP_KEY {
                continue;
            }
            let present = if *k == pending_key {
                props.get(k).is_some_and(|v| !is_bootstrap_pending_closed(v))
            } else {
                props.contains_key(k)
            };
            if present && !removals.contains(k) {
                removals.push(k.clone());
            }
        }
        if removals.is_empty() {
            return Ok(());
        }
        let mut requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
        if epoch_lease.is_some() {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: meta.current_snapshot_id(),
            });
        }
        let pending_only = removals.len() == 1 && removals[0] == pending_key;
        match conn
            .commit_table_meta_status(
                table,
                &requirements,
                &[TableUpdate::RemoveProperties { removals }],
            )
            .await?
        {
            CommitTryMetaStatus::Done(_) => return Ok(()),
            CommitTryMetaStatus::Conflict => {
                if let Some(lease) = epoch_lease {
                    let fresh = conn.load_table(table).await?.ok_or_else(|| {
                        Error::Transfer(format!(
                            "log_based: iceberg table '{table}' vanished during bootstrap recovery clear"
                        ))
                    })?;
                    crate::ice_marker::check_epoch_props(fresh.metadata.properties(), lease)?;
                    if attempt + 1 < max_attempts {
                        loaded_opt = Some(fresh);
                        continue;
                    }
                }
                return Err(Error::Transfer(format!(
                    "log_based: iceberg bootstrap recovery clear for '{table}' conflicted — \
                     was the table modified by another writer?"
                )));
            }
            CommitTryMetaStatus::Unknown { err, .. } => return Err(err),
            CommitTryMetaStatus::Rejected { status, err } => {
                if !pending_only || !is_remove_props_permanent_4xx(status) {
                    return Err(err);
                }
                let mut updates = HashMap::with_capacity(1);
                updates.insert(pending_key.clone(), BOOTSTRAP_PENDING_CLOSED.to_string());
                match conn
                    .commit_table_meta(
                        table,
                        &requirements,
                        &[TableUpdate::SetProperties { updates }],
                    )
                    .await?
                {
                    CommitTryMeta::Done(_) => return Ok(()),
                    CommitTryMeta::Conflict => {
                        if let Some(lease) = epoch_lease {
                            let fresh = conn.load_table(table).await?.ok_or_else(|| {
                                Error::Transfer(format!(
                                    "log_based: iceberg table '{table}' vanished during bootstrap recovery clear fallback"
                                ))
                            })?;
                            crate::ice_marker::check_epoch_props(
                                fresh.metadata.properties(),
                                lease,
                            )?;
                            if attempt + 1 < max_attempts {
                                loaded_opt = Some(fresh);
                                continue;
                            }
                        }
                        return Err(Error::Transfer(format!(
                            "log_based: iceberg bootstrap recovery clear fallback for '{table}' conflicted — \
                             was the table modified by another writer?"
                        )));
                    }
                    CommitTryMeta::Unknown(e) => return Err(e),
                }
            }
        }
    }
    Err(Error::Transfer(format!(
        "log_based: iceberg bootstrap recovery clear for '{table}' conflicted 3 times"
    )))
}

/// Strictly close `apitap.bootstrap-pending.<source_id>` on `table` once
/// bootstrap (and source-identity stamping) has completed across the group.
/// If the catalog rejects `RemoveProperties` with a permanent 4xx (including
/// 403) or 501 Not Implemented (excluding 401/408/409/412/429 and other 5xx),
/// falls back to setting the property to `"closed"` using the exact same
/// `UuidMatch` requirement without touching watermarks.
pub(crate) async fn cdc_remove_bootstrap_pending(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
) -> Result<Option<TableMetadata>> {
    cdc_remove_bootstrap_pending_with_epoch(conn, table, source_id, None).await
}

pub(crate) async fn cdc_remove_bootstrap_pending_with_epoch(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
) -> Result<Option<TableMetadata>> {
    let key = bootstrap_pending_prop_for(source_id);
    let max_attempts = if epoch_lease.is_some() { 3u32 } else { 1u32 };
    let mut loaded_opt = conn.load_table(table).await?;
    for attempt in 0..max_attempts {
        let Some(loaded) = loaded_opt.take() else {
            return Ok(None);
        };
        let meta = loaded.metadata;
        if let Some(lease) = epoch_lease {
            crate::ice_marker::check_epoch_props(meta.properties(), lease)?;
        }
        if meta
            .properties()
            .get(&key)
            .is_none_or(|v| is_bootstrap_pending_closed(v))
        {
            return Ok(Some(meta));
        }
        let mut requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
        if epoch_lease.is_some() {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: meta.current_snapshot_id(),
            });
        }
        match conn
            .commit_table_meta_status(
                table,
                &requirements,
                &[TableUpdate::RemoveProperties {
                    removals: vec![key.clone()],
                }],
            )
            .await?
        {
            CommitTryMetaStatus::Done(new_meta) => return Ok(new_meta),
            CommitTryMetaStatus::Conflict => {
                if let Some(lease) = epoch_lease {
                    let fresh = conn.load_table(table).await?.ok_or_else(|| {
                        Error::Transfer(format!(
                            "log_based: iceberg table '{table}' vanished during bootstrap-pending close"
                        ))
                    })?;
                    crate::ice_marker::check_epoch_props(fresh.metadata.properties(), lease)?;
                    if attempt + 1 < max_attempts {
                        loaded_opt = Some(fresh);
                        continue;
                    }
                }
                return Err(Error::Transfer(format!(
                    "log_based: iceberg bootstrap-pending close for '{table}' conflicted — \
                     was the table modified by another writer?"
                )));
            }
            CommitTryMetaStatus::Unknown { status: None, err } => return Err(err),
            CommitTryMetaStatus::Unknown {
                status: Some(status),
                err,
            }
            | CommitTryMetaStatus::Rejected { status, err } => {
                if !is_remove_props_permanent_4xx(status) {
                    return Err(err);
                }
                let mut updates = HashMap::with_capacity(1);
                updates.insert(key.clone(), BOOTSTRAP_PENDING_CLOSED.to_string());
                match conn
                    .commit_table_meta(
                        table,
                        &requirements,
                        &[TableUpdate::SetProperties { updates }],
                    )
                    .await?
                {
                    CommitTryMeta::Done(new_meta) => return Ok(new_meta),
                    CommitTryMeta::Conflict => {
                        if let Some(lease) = epoch_lease {
                            let fresh = conn.load_table(table).await?.ok_or_else(|| {
                                Error::Transfer(format!(
                                    "log_based: iceberg table '{table}' vanished during bootstrap-pending close fallback"
                                ))
                            })?;
                            crate::ice_marker::check_epoch_props(
                                fresh.metadata.properties(),
                                lease,
                            )?;
                            if attempt + 1 < max_attempts {
                                loaded_opt = Some(fresh);
                                continue;
                            }
                        }
                        return Err(Error::Transfer(format!(
                            "log_based: iceberg bootstrap-pending close fallback for '{table}' conflicted — \
                             was the table modified by another writer?"
                        )));
                    }
                    CommitTryMeta::Unknown(e) => return Err(e),
                }
            }
        }
    }
    Err(Error::Transfer(format!(
        "log_based: iceberg bootstrap-pending close for '{table}' conflicted 3 times"
    )))
}

/// Batched props-only watermark commit for one Iceberg table — collapses
/// bootstrap's `(main, mysnap-meta, mysql-cols, bootstrap-pending)` or
/// multi-source marks into ONE catalog POST.
///
/// Steady-state CDC drain passes `epoch_lease = None` and NEVER checks
/// `apitap.epoch`. Bootstrap finish passes `Some(lease)` and enforces the
/// single-`meta` check + `RefSnapshotIdMatch` invariant with immediate
/// `Error::Fenced` on epoch loss after 409 reload.
pub(crate) async fn cdc_set_watermarks_with_props(
    conn: &IcebergConn,
    table: &str,
    mut cached: Option<TableMetadata>,
    marks: &[(String, String, u64)],
    extra_props: &[(String, String)],
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
) -> Result<Option<TableMetadata>> {
    if marks.is_empty() && extra_props.is_empty() {
        return Ok(None);
    }
    let mut prop_updates =
        HashMap::with_capacity(marks.len() * 3 + extra_props.len() + usize::from(epoch_lease.is_some()));
    for (source_id, watermark, rows) in marks {
        prop_updates.insert(wm_prop_for(source_id), watermark.clone());
        prop_updates.insert(cur_prop_for(source_id), CDC_CURSOR.to_string());
        prop_updates.insert(rows_prop_for(source_id), rows.to_string());
    }
    for (k, v) in extra_props {
        prop_updates.insert(k.clone(), v.clone());
    }
    if let Some(lease) = epoch_lease {
        // Record `apitap.epoch` in the same SetProperties update for subsequent
        // metadata readers. Note that on S3 Tables this is NOT a concurrent
        // fencing barrier against stale metadata; only `AddSnapshot` in
        // `commit_epoch_fence_once` rejects stale-metadata commits with HTTP 409.
        prop_updates.insert(
            crate::ice_marker::EPOCH_PROP_KEY.to_string(),
            lease.to_prop_value(),
        );
    }
    let updates = vec![TableUpdate::SetProperties {
        updates: prop_updates,
    }];
    let max_attempts = if epoch_lease.is_some() { 3u32 } else { 1u32 };
    for attempt in 0..max_attempts {
        let meta = match cached.take() {
            Some(m) => m,
            None => conn
                .load_table(table)
                .await?
                .map(|l| l.metadata)
                .ok_or_else(|| {
                    Error::Transfer(format!(
                        "log_based: iceberg table '{table}' is GONE — dropped mid-run? \
                         The next run re-bootstraps with a full load"
                    ))
                })?,
        };
        if let Some(lease) = epoch_lease {
            crate::ice_marker::check_epoch_props(meta.properties(), lease)?;
        }
        let mut requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
        if epoch_lease.is_some() {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: meta.current_snapshot_id(),
            });
        }
        match conn.commit_table_meta(table, &requirements, &updates).await? {
            CommitTryMeta::Done(new_meta) => return Ok(new_meta),
            CommitTryMeta::Conflict => {
                if let Some(lease) = epoch_lease {
                    let fresh = conn
                        .load_table(table)
                        .await?
                        .map(|l| l.metadata)
                        .ok_or_else(|| {
                            Error::Transfer(format!(
                                "log_based: iceberg table '{table}' is GONE — dropped mid-run?"
                            ))
                        })?;
                    crate::ice_marker::check_epoch_props(fresh.properties(), lease)?;
                    if attempt + 1 < max_attempts {
                        cached = Some(fresh);
                        continue;
                    }
                }
                // UuidMatch only fails when the table was dropped and recreated —
                // stamping an LSN onto a stranger's table would corrupt it.
                return Err(Error::Transfer(format!(
                    "log_based: iceberg watermark commit for '{table}' conflicted — \
                     was the table replaced by another writer?"
                )));
            }
            // Props-only commit: no snapshot id exists to settle an ambiguous
            // answer. Fail loudly; the caller's next run retries the stamp.
            CommitTryMeta::Unknown(e) => return Err(e),
        }
    }
    Err(Error::Transfer(format!(
        "log_based: iceberg watermark commit for '{table}' conflicted 3 times"
    )))
}

pub(crate) async fn cdc_set_watermarks(
    conn: &IcebergConn,
    table: &str,
    cached: Option<TableMetadata>,
    marks: &[(String, String, u64)],
) -> Result<Option<TableMetadata>> {
    cdc_set_watermarks_with_props(conn, table, cached, marks, &[], None).await
}

#[allow(dead_code)]
pub(crate) async fn cdc_set_watermark(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    lsn: u64,
) -> Result<()> {
    cdc_set_watermarks(
        conn,
        table,
        None,
        &[(source_id.to_string(), lsn.to_string(), 0)],
    )
    .await
    .map(|_| ())
}

/// The source relation oid a CDC table was bootstrapped from (N7) — on
/// Iceberg, like the watermark, a table property.
fn relid_prop_for(source_id: &str) -> String {
    format!("apitap.source-relid.{source_id}")
}

pub(crate) async fn cdc_source_rel(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
) -> Result<Option<u32>> {
    let Some(loaded) = conn.load_table(table).await? else {
        return Ok(None);
    };
    Ok(loaded
        .metadata
        .properties()
        .get(&relid_prop_for(source_id))
        .and_then(|v| v.parse().ok()))
}

pub(crate) async fn cdc_set_source_rel(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    relid: u32,
    epoch_lease: Option<&crate::ice_marker::EpochLease>,
) -> Result<()> {
    let updates = vec![TableUpdate::SetProperties {
        updates: HashMap::from([(relid_prop_for(source_id), relid.to_string())]),
    }];
    let max_attempts = if epoch_lease.is_some() { 3u32 } else { 1u32 };
    let mut cached: Option<TableMetadata> = None;
    for attempt in 0..max_attempts {
        let meta = match cached.take() {
            Some(m) => m,
            None => conn
                .load_table(table)
                .await?
                .map(|l| l.metadata)
                .ok_or_else(|| {
                    Error::Transfer(format!(
                        "log_based: iceberg table '{table}' is GONE — dropped mid-run?"
                    ))
                })?,
        };
        if let Some(lease) = epoch_lease {
            crate::ice_marker::check_epoch_props(meta.properties(), lease)?;
        }
        let mut requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
        if epoch_lease.is_some() {
            requirements.push(TableRequirement::RefSnapshotIdMatch {
                r#ref: MAIN_BRANCH.to_string(),
                snapshot_id: meta.current_snapshot_id(),
            });
        }
        match conn.commit_table(table, &requirements, &updates).await? {
            CommitTry::Done => return Ok(()),
            CommitTry::Conflict => {
                if let Some(lease) = epoch_lease {
                    let fresh = conn
                        .load_table(table)
                        .await?
                        .map(|l| l.metadata)
                        .ok_or_else(|| {
                            Error::Transfer(format!(
                                "log_based: iceberg table '{table}' is GONE — dropped mid-run?"
                            ))
                        })?;
                    crate::ice_marker::check_epoch_props(fresh.properties(), lease)?;
                    if attempt + 1 < max_attempts {
                        cached = Some(fresh);
                        continue;
                    }
                }
                return Err(Error::Transfer(format!(
                    "log_based: iceberg source-relid commit for '{table}' conflicted — \
                     was the table replaced by another writer?"
                )));
            }
            CommitTry::Unknown(e) => return Err(e),
        }
    }
    Err(Error::Transfer(format!(
        "log_based: iceberg source-relid commit for '{table}' conflicted 3 times"
    )))
}

/// [`Delivered`] for a WAL column by its Postgres type OID — MUST agree with
/// `delivered_of_udt` in the Postgres source (the bootstrap's full load built
/// the table from it). NUMERIC is handled by the caller: its precision/scale
/// live in atttypmod, which the WAL relation capture doesn't carry, so the
/// table's own declared decimal is authoritative there.
fn oid_delivered(oid: u32) -> Option<Delivered> {
    Some(match oid {
        21 => Delivered::Int {
            bytes: 2,
            unsigned: false,
        },
        23 => Delivered::Int {
            bytes: 4,
            unsigned: false,
        },
        20 => Delivered::Int {
            bytes: 8,
            unsigned: false,
        },
        700 => Delivered::Float32,
        701 => Delivered::Float64,
        16 => Delivered::Bool,
        1082 => Delivered::Date,
        1114 => Delivered::DateTime { utc: false },
        1184 => Delivered::DateTime { utc: true },
        2950 => Delivered::Uuid,
        17 => Delivered::Bytes,
        114 | 3802 => Delivered::Json,
        19 | 25 | 1042 | 1043 => Delivered::Text,
        _ => return None,
    })
}

/// One iceberg table, loaded and conformed against the WAL's column layout —
/// everything a window apply needs.
pub(crate) struct CdcBound {
    conn: IcebergConn,
    table: String,
    meta: TableMetadata,
    s3: IceStorage,
    location: String,
    key_prefix: String,
    names: Vec<String>,
    pub(crate) delivered: Vec<Delivered>,
    pub(crate) field_ids: Vec<i32>,
    pub(crate) field_required: Vec<bool>,
}

/// Map an Iceberg primitive field type back to its canonical [`Delivered`] for
/// non-OID sources (MySQL/MariaDB binlog, where `wal_oids` are all `0`).
/// Bijective with [`ice_type`] so [`conform_ids`] agrees on every column.
fn ice_field_delivered(col: &str, ty: &IceType) -> Result<Delivered> {
    match ty {
        IceType::Primitive(PrimitiveType::Boolean) => Ok(Delivered::Bool),
        IceType::Primitive(PrimitiveType::Int) => Ok(Delivered::Int {
            bytes: 4,
            unsigned: false,
        }),
        IceType::Primitive(PrimitiveType::Long) => Ok(Delivered::Int {
            bytes: 8,
            unsigned: false,
        }),
        IceType::Primitive(PrimitiveType::Float) => Ok(Delivered::Float32),
        IceType::Primitive(PrimitiveType::Double) => Ok(Delivered::Float64),
        IceType::Primitive(PrimitiveType::Decimal { precision, scale }) => {
            Ok(Delivered::Decimal {
                p: *precision as u16,
                s: *scale as u16,
            })
        }
        IceType::Primitive(PrimitiveType::Date) => Ok(Delivered::Date),
        IceType::Primitive(PrimitiveType::Timestamp) => Ok(Delivered::DateTime { utc: false }),
        IceType::Primitive(PrimitiveType::Timestamptz) => Ok(Delivered::DateTime { utc: true }),
        IceType::Primitive(PrimitiveType::String) => Ok(Delivered::Text),
        IceType::Primitive(PrimitiveType::Binary) => Ok(Delivered::Bytes),
        other => Err(Error::InvalidInput(format!(
            "log_based: column '{col}' has iceberg type {other} which cannot ride \
             the iceberg parquet CDC lane — drop the table or align the schema"
        ))),
    }
}

/// Resolve each WAL/binlog column's `Delivered` type, preferring explicit
/// `wal_delivered[i]` (from PG `RelationCol.type_mod` or MySQL catalog
/// `ColumnPlan`) and falling back to existing Iceberg schema / OID lookup.
fn resolve_cdc_delivered(
    schema: &Schema,
    wal_cols: &[String],
    wal_oids: &[u32],
    wal_delivered: &[Option<Delivered>],
) -> Result<Vec<Delivered>> {
    wal_cols
        .iter()
        .zip(wal_oids.iter())
        .enumerate()
        .map(|(i, (n, &oid))| {
            if let Some(d) = wal_delivered.get(i).and_then(|x| x.clone()) {
                return Ok(d);
            }
            if oid == 0 {
                let f = schema
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|f| &f.name == n)
                    .ok_or_else(|| {
                        Error::InvalidInput(format!(
                            "iceberg: destination table has no column '{n}' — schema drift; \
                             drop the table or align it"
                        ))
                    })?;
                return ice_field_delivered(n, f.field_type.as_ref());
            }
            if oid == NUMERIC_OID {
                return match schema
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|f| &f.name == n)
                    .map(|f| f.field_type.as_ref())
                {
                    Some(IceType::Primitive(PrimitiveType::Decimal { precision, scale })) => {
                        Ok(Delivered::Decimal {
                            p: *precision as u16,
                            s: *scale as u16,
                        })
                    }
                    _ => Err(Error::InvalidInput(format!(
                        "log_based: column '{n}' is numeric on the source but not \
                         a decimal at the iceberg destination — schema drift; drop \
                         the table to re-bootstrap"
                    ))),
                };
            }
            oid_delivered(oid).ok_or_else(|| {
                Error::InvalidInput(format!(
                    "log_based: column '{n}' (type oid {oid}) can't ride the \
                     iceberg parquet lane — cast it away on the source or use \
                     another destination"
                ))
            })
        })
        .collect()
}

/// Check whether `loaded` requires an automatic Iceberg schema evolution for
/// `(wal_cols, wal_oids, wal_delivered)` without performing any network I/O.
pub(crate) fn cdc_needs_schema_evolution(
    loaded: &LoadedTable,
    wal_cols: &[String],
    wal_oids: &[u32],
    wal_delivered: &[Option<Delivered>],
) -> Result<bool> {
    let delivered =
        resolve_cdc_delivered(loaded.metadata.current_schema(), wal_cols, wal_oids, wal_delivered)?;
    Ok(matches!(
        plan_schema_evolution(&loaded.metadata, wal_cols, &delivered)?,
        SchemaPlan::Evolve { .. }
    ))
}

/// Bind an already-loaded [`LoadedTable`] to the stream's column layout,
/// automatically evolving the Iceberg table schema (`ADD COLUMN`, `DROP COLUMN`,
/// or safe Iceberg v2 widening) when needed. Returns `(bound, Some(new_meta))`
/// when schema evolution committed a new schema so callers update their cache.
pub(crate) async fn cdc_bind_or_evolve(
    conn: &IcebergConn,
    table: &str,
    loaded: LoadedTable,
    wal_cols: &[String],
    wal_oids: &[u32],
    wal_delivered: &[Option<Delivered>],
) -> Result<(CdcBound, Option<TableMetadata>)> {
    if !loaded.metadata.default_partition_spec().is_unpartitioned() {
        return Err(Error::InvalidInput(format!(
            "log_based: iceberg table '{table}' is partitioned — the log_based \
             apply writes unpartitioned tables only (same as merge)"
        )));
    }
    let delivered =
        resolve_cdc_delivered(loaded.metadata.current_schema(), wal_cols, wal_oids, wal_delivered)?;
    let (updated, field_ids, field_required, evolved) =
        evolve_or_conform_table(conn, table, loaded, wal_cols, &delivered, None).await?;
    let LoadedTable {
        metadata: meta,
        vended,
    } = updated;
    let evolved_meta = evolved.then(|| meta.clone());
    let (s3, location, key_prefix, _) = storage_for(conn, &meta, &vended)?;
    Ok((
        CdcBound {
            conn: conn.clone(),
            table: table.to_string(),
            meta,
            s3,
            location,
            key_prefix,
            names: wal_cols.to_vec(),
            delivered,
            field_ids,
            field_required,
        },
        evolved_meta,
    ))
}

/// Bind an already-loaded [`TableMetadata`] to the stream's column layout without
/// an extra catalog GET. `wal_oids[i] == 0` derives [`Delivered`] from the
/// table's Iceberg schema (MySQL/MariaDB binlog lane).
pub(crate) fn cdc_bind_from_meta(
    conn: &IcebergConn,
    table: &str,
    loaded: LoadedTable,
    wal_cols: &[String],
    wal_oids: &[u32],
) -> Result<CdcBound> {
    let LoadedTable {
        metadata: meta,
        vended,
    } = loaded;
    if !meta.default_partition_spec().is_unpartitioned() {
        return Err(Error::InvalidInput(format!(
            "log_based: iceberg table '{table}' is partitioned — the log_based \
             apply writes unpartitioned tables only (same as merge)"
        )));
    }
    let delivered = resolve_cdc_delivered(meta.current_schema(), wal_cols, wal_oids, &[])?;
    let (field_ids, field_required) = conform_ids(&meta, wal_cols, &delivered)?;
    let (s3, location, key_prefix, _) = storage_for(conn, &meta, &vended)?;
    Ok(CdcBound {
        conn: conn.clone(),
        table: table.to_string(),
        meta,
        s3,
        location,
        key_prefix,
        names: wal_cols.to_vec(),
        delivered,
        field_ids,
        field_required,
    })
}

/// Bind an already-loaded [`LoadedTable`] against an explicit `delivered`
/// vector (used by `mysnap` to verify exact 1-to-1 MySQL→Iceberg schema match).
pub(crate) fn cdc_bind_delivered_from_meta(
    conn: &IcebergConn,
    table: &str,
    loaded: LoadedTable,
    cols: &[String],
    delivered: Vec<Delivered>,
) -> Result<CdcBound> {
    let meta = loaded.metadata;
    let vended = loaded.vended;
    if !meta.default_partition_spec().is_unpartitioned() {
        return Err(Error::InvalidInput(format!(
            "log_based: iceberg table '{table}' is partitioned — the log_based \
             apply writes unpartitioned tables only (same as merge)"
        )));
    }
    let (field_ids, field_required) = conform_ids(&meta, cols, &delivered)?;
    let (s3, location, key_prefix, _) = storage_for(conn, &meta, &vended)?;
    Ok(CdcBound {
        conn: conn.clone(),
        table: table.to_string(),
        meta,
        s3,
        location,
        key_prefix,
        names: cols.to_vec(),
        delivered,
        field_ids,
        field_required,
    })
}

#[allow(dead_code)]
pub(crate) async fn cdc_bind(
    conn: &IcebergConn,
    table: &str,
    wal_cols: &[String],
    wal_oids: &[u32],
) -> Result<CdcBound> {
    let loaded = conn.load_table(table).await?.ok_or_else(|| {
        Error::Transfer(format!(
            "log_based: iceberg table '{table}' has a watermark but is GONE — \
             dropped? The state went with it; the next run re-bootstraps"
        ))
    })?;
    cdc_bind_from_meta(conn, table, loaded, wal_cols, wal_oids)
}

/// One collapsed window, rendered: the data-file bytes (with O(ncols) column
/// stats) plus the `1..K` equality-delete key columns.
pub(crate) struct CdcWindow {
    /// Finished parquet bytes, row count, and column stats (`None`: delete-only/truncate window).
    pub(crate) data: Option<(Vec<u8>, u64, Vec<FileColStats>)>,
    pub(crate) delete_cols: Vec<DeleteCol>,
    pub(crate) truncate: bool,
    pub(crate) end_lsn: u64,
}

/// Lightweight (`~500 B`) metadata for a CDC window whose Parquet files are
/// already uploaded to S3/GCS and whose byte buffers have been dropped, waiting
/// for a single batched Iceberg REST `AddSnapshot` commit.
pub(crate) struct UploadedCdcWindow {
    pub(crate) data_file: Option<DataFile>,
    pub(crate) delete_file: Option<DataFile>,
    pub(crate) uploaded_keys: Vec<String>,
    pub(crate) added_rows: u64,
    pub(crate) added_bytes: u64,
    pub(crate) delete_rows: u64,
    pub(crate) truncate: bool,
    pub(crate) source_id: String,
    pub(crate) end_lsn: u64,
    pub(crate) rows: u64,
    pub(crate) extra_marks: Vec<(String, String, u64)>,
}

impl CdcBound {
    pub(crate) fn storage(&self) -> &IceStorage {
        &self.s3
    }

    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    pub(crate) fn key_prefix(&self) -> &str {
        &self.key_prefix
    }

    pub(crate) fn int_delta(&self) -> bool {
        self.conn.int_delta
    }

    pub(crate) fn schema_id(&self) -> i32 {
        self.meta.current_schema_id()
    }

    /// Upload a rendered CDC window's `data.parquet` and `deletes.parquet` to
    /// S3/GCS immediately and drop all byte buffers before returning lightweight
    /// `UploadedCdcWindow` metadata (~500 B) for batched catalog commit.
    pub(crate) async fn upload_cdc_window(
        &self,
        source_id: &str,
        pk_indices: &[usize],
        w: CdcWindow,
        rows: u64,
        extra_marks: Vec<(String, String, u64)>,
    ) -> Result<UploadedCdcWindow> {
        let run_id = uuid::Uuid::new_v4().simple().to_string();
        let CdcWindow {
            data,
            delete_cols,
            truncate,
            end_lsn,
        } = w;
        let pval = partition_value(self.meta.default_partition_spec());
        let mut uploaded_keys: Vec<String> = Vec::with_capacity(2);
        let (data_file, added_rows, added_bytes, d_up) = match data {
            Some((dbytes, drows, dstats)) => {
                let dkey = format!("{}data/{run_id}-cdc.parquet", self.key_prefix);
                let dpath = format!("{}/data/{run_id}-cdc.parquet", self.location);
                let dsize = dbytes.len() as u64;
                let mut b = DataFileBuilder::default();
                b.content(DataContentType::Data)
                    .file_path(dpath)
                    .file_format(DataFileFormat::Parquet)
                    .partition(pval.clone())
                    .record_count(drows)
                    .file_size_in_bytes(dsize);
                apply_col_stats_to_datafile(&mut b, &self.field_ids, &self.delivered, &dstats);
                let df = b
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))?;
                uploaded_keys.push(dkey.clone());
                (Some(df), drows, dsize, Some((dkey, dbytes)))
            }
            None => (None, 0, 0, None),
        };
        let n_del = delete_cols.first().map_or(0, DeleteCol::len);
        let (delete_file, l_up) = if n_del > 0 {
            let pk_names: Vec<&str> = pk_indices
                .iter()
                .map(|&i| self.names[i].as_str())
                .collect();
            let pk_deliv: Vec<&Delivered> = pk_indices.iter().map(|&i| &self.delivered[i]).collect();
            let pk_fids: Vec<i32> = pk_indices.iter().map(|&i| self.field_ids[i]).collect();
            let lbytes = write_delete_parquet(&pk_names, &pk_deliv, &pk_fids, &delete_cols)?;
            let lkey = format!("{}data/{run_id}-deletes.parquet", self.key_prefix);
            let lpath = format!("{}/data/{run_id}-deletes.parquet", self.location);
            let lsize = lbytes.len() as u64;
            let lf = DataFileBuilder::default()
                .content(DataContentType::EqualityDeletes)
                .file_path(lpath)
                .file_format(DataFileFormat::Parquet)
                .partition(pval)
                .record_count(n_del as u64)
                .file_size_in_bytes(lsize)
                .equality_ids(Some(pk_fids))
                .build()
                .map_err(|e| Error::Transfer(format!("iceberg delete file: {e}")))?;
            uploaded_keys.push(lkey.clone());
            (Some(lf), Some((lkey, lbytes)))
        } else {
            (None, None)
        };

        let d_key_opt = d_up.as_ref().map(|(k, _)| k.clone());
        let l_key_opt = l_up.as_ref().map(|(k, _)| k.clone());
        let (r_d, r_l) = tokio::join!(
            async {
                if let Some((k, b)) = d_up {
                    self.s3.put_object_unsigned(&k, b).await
                } else {
                    Ok(())
                }
            },
            async {
                if let Some((k, b)) = l_up {
                    self.s3.put_object_unsigned(&k, b).await
                } else {
                    Ok(())
                }
            },
        );
        match (r_d, r_l) {
            (Ok(()), Ok(())) => Ok(UploadedCdcWindow {
                data_file,
                delete_file,
                uploaded_keys,
                added_rows,
                added_bytes,
                delete_rows: n_del as u64,
                truncate,
                source_id: source_id.to_string(),
                end_lsn,
                rows,
                extra_marks,
            }),
            (Err(e), Ok(())) => {
                if let Some(k) = l_key_opt {
                    let _ = self.s3.delete(&k).await;
                }
                Err(e)
            }
            (Ok(()), Err(e)) => {
                if let Some(k) = d_key_opt {
                    let _ = self.s3.delete(&k).await;
                }
                Err(e)
            }
            (Err(e), Err(_)) => Err(e),
        }
    }

    /// Sweep pre-uploaded Parquet objects for a batch that aborted before commit.
    pub(crate) async fn sweep_uploaded_windows(&self, windows: &[UploadedCdcWindow]) {
        for w in windows {
            for k in &w.uploaded_keys {
                let _ = self.s3.delete(k).await;
            }
        }
    }

    /// Commit `1..W` pre-uploaded CDC windows in **ONE** Iceberg REST
    /// `AddSnapshot` POST while assigning strictly monotonic per-window
    /// sequence numbers (`base_seq + k`) to each window's data & delete
    /// manifests so cross-window `INSERT -> UPDATE -> DELETE -> INSERT` chains
    /// resolve identically across DuckDB, Spark, Trino, and PyIceberg.
    pub(crate) async fn cdc_commit_batch(
        &self,
        windows: Vec<UploadedCdcWindow>,
    ) -> Result<Option<TableMetadata>> {
        if windows.is_empty() {
            return Ok(None);
        }
        let run_id = uuid::Uuid::new_v4().simple().to_string();
        let all_uploaded: Vec<String> = windows
            .iter()
            .flat_map(|w| w.uploaded_keys.iter().cloned())
            .collect();
        let mut ambiguous = false;
        let r = match self
            .cdc_commit_batch_inner(&windows, &run_id, &mut ambiguous)
            .await
        {
            Err(e) if ambiguous => Ok(CdcCommitEnd::Unknown(e)),
            other => other,
        };
        match r {
            Ok(CdcCommitEnd::Done(new_meta)) => Ok(new_meta),
            Ok(CdcCommitEnd::Unknown(e)) => Err(e),
            Err(e) => {
                for k in &all_uploaded {
                    let _ = self.s3.delete(k).await;
                }
                Err(e)
            }
        }
    }

    async fn cdc_commit_batch_inner(
        &self,
        windows: &[UploadedCdcWindow],
        run_id: &str,
        ambiguous: &mut bool,
    ) -> Result<CdcCommitEnd> {
        let last_trunc = windows.iter().rposition(|w| w.truncate);
        let active = match last_trunc {
            Some(idx) => &windows[idx..],
            None => windows,
        };
        let has_truncate = last_trunc.is_some();

        let schema = self.meta.current_schema().clone();
        let pspec = self.meta.default_partition_spec().as_ref().clone();
        let (schema_id0, spec_id0) = (
            self.meta.current_schema_id(),
            self.meta.default_partition_spec_id(),
        );
        let mut meta = self.meta.clone();
        let mut tried: Vec<i64> = Vec::new();

        for attempt in 0..3u32 {
            if meta.current_schema_id() != schema_id0
                || meta.default_partition_spec_id() != spec_id0
            {
                let e = Error::Transfer(format!(
                    "iceberg: the table's schema or partition spec changed during this load \
                     (schema {} -> {}, spec {} -> {}); its files were written for the old one, \
                     so nothing is committed. Re-run against the new schema.",
                    schema_id0,
                    meta.current_schema_id(),
                    spec_id0,
                    meta.default_partition_spec_id()
                ));
                if *ambiguous {
                    return Ok(CdcCommitEnd::Unknown(e));
                }
                return Err(e);
            }
            let io = FileIO::new_with_memory();
            let mut written: Vec<String> = Vec::new();
            let snapshot_id = fresh_snapshot_id(&meta);
            tried.push(snapshot_id);
            let base_seq = meta.next_sequence_number();
            let snap_seq = if active.len() <= 1 {
                base_seq
            } else {
                base_seq + active.len() as i64 - 1
            };
            let parent = meta.current_snapshot_id();

            let mut new_mfs: Vec<ManifestFile> = Vec::with_capacity(active.len() * 2);
            let mut mf_uploads: Vec<(String, Vec<u8>)> = Vec::with_capacity(active.len() * 2);
            let mut added_data_files = 0usize;
            let mut added_del_files = 0usize;
            let mut added_rows = 0u64;
            let mut added_bytes = 0u64;
            let mut added_eq_deletes = 0u64;

            for (k, w) in active.iter().enumerate() {
                let win_seq = base_seq + k as i64;
                if let Some(df) = &w.data_file {
                    let (mut mf, bytes) = write_manifest_avro_seq(
                        &io,
                        schema.clone(),
                        pspec.clone(),
                        snapshot_id,
                        win_seq,
                        false,
                        std::slice::from_ref(df),
                        &format!("memory://{run_id}-w{k}-m0-a{attempt}.avro"),
                    )
                    .await?;
                    let key =
                        format!("{}metadata/{run_id}-a{attempt}-w{k}-m0.avro", self.key_prefix);
                    mf.manifest_path =
                        format!("{}/metadata/{run_id}-a{attempt}-w{k}-m0.avro", self.location);
                    written.push(key.clone());
                    new_mfs.push(mf);
                    mf_uploads.push((key, bytes));
                    added_data_files += 1;
                    added_rows += w.added_rows;
                    added_bytes += w.added_bytes;
                }
                if let Some(df) = &w.delete_file {
                    let (mut mf, bytes) = write_manifest_avro_seq(
                        &io,
                        schema.clone(),
                        pspec.clone(),
                        snapshot_id,
                        win_seq,
                        true,
                        std::slice::from_ref(df),
                        &format!("memory://{run_id}-w{k}-m1-a{attempt}.avro"),
                    )
                    .await?;
                    let key =
                        format!("{}metadata/{run_id}-a{attempt}-w{k}-m1.avro", self.key_prefix);
                    mf.manifest_path =
                        format!("{}/metadata/{run_id}-a{attempt}-w{k}-m1.avro", self.location);
                    written.push(key.clone());
                    new_mfs.push(mf);
                    mf_uploads.push((key, bytes));
                    added_del_files += 1;
                    added_eq_deletes += w.delete_rows;
                }
            }

            let prev_list_key = if !has_truncate {
                meta.current_snapshot()
                    .map(|snap| uri_key(snap.manifest_list()))
                    .transpose()?
            } else {
                None
            };

            // Wave 1 (1 RTT): upload all manifests concurrently alongside GET prev snap.avro
            use futures::stream::{self, TryStreamExt};
            let s3_ref = &self.s3;
            let wave1 = tokio::try_join!(
                async move {
                    stream::iter(mf_uploads.into_iter().map(Ok))
                        .try_for_each_concurrent(8, |(k, b)| async move {
                            s3_ref.put_object(&k, b).await
                        })
                        .await
                },
                async {
                    if let Some(ref k) = prev_list_key {
                        Ok(Some(self.s3.get_object(k).await?))
                    } else {
                        Ok(None)
                    }
                },
            );
            let prev_bytes = match wave1 {
                Ok(((), prev)) => prev,
                Err(e) => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                    if *ambiguous {
                        return Ok(CdcCommitEnd::Unknown(e));
                    }
                    return Err(e);
                }
            };

            let mut manifests: Vec<ManifestFile> = Vec::new();
            if let Some(bytes) = prev_bytes {
                let list = ManifestList::parse_with_version(&bytes, meta.format_version())
                    .map_err(|e| {
                        Error::Transfer(format!("iceberg: manifest list didn't parse: {e}"))
                    })?;
                manifests.extend(list.consume_entries());
            }
            manifests.extend(new_mfs);

            let list_buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut lw = ManifestListWriter::v2(
                    Box::new(SharedWrite(list_buf.clone())),
                    snapshot_id,
                    parent,
                    snap_seq,
                );
                lw.add_manifests(manifests.into_iter())
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
                lw.close()
                    .await
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
            }
            let list_key = format!(
                "{}metadata/snap-{snapshot_id}-{attempt}-{run_id}.avro",
                self.key_prefix
            );
            let list_path = format!(
                "{}/metadata/snap-{snapshot_id}-{attempt}-{run_id}.avro",
                self.location
            );
            let list_bytes = std::mem::take(&mut *list_buf.lock().expect("list buf"));
            if let Err(e) = self.s3.put_object(&list_key, list_bytes).await {
                for k in &written {
                    let _ = self.s3.delete(k).await;
                }
                if *ambiguous {
                    return Ok(CdcCommitEnd::Unknown(e));
                }
                return Err(e);
            }
            written.push(list_key.clone());

            let mut props = HashMap::from([
                ("added-data-files".to_string(), added_data_files.to_string()),
                ("added-records".to_string(), added_rows.to_string()),
                ("added-files-size".to_string(), added_bytes.to_string()),
            ]);
            if added_del_files > 0 {
                props.insert("added-delete-files".to_string(), added_del_files.to_string());
                props.insert(
                    "added-equality-deletes".to_string(),
                    added_eq_deletes.to_string(),
                );
            }
            let snapshot = Snapshot::builder()
                .with_manifest_list(list_path)
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(snap_seq)
                .with_summary(Summary {
                    operation: Operation::Overwrite,
                    additional_properties: props,
                })
                .with_schema_id(meta.current_schema_id())
                .with_timestamp_ms(snapshot_ts(&meta))
                .build();

            let mut prop_updates = HashMap::new();
            for w in windows {
                prop_updates.insert(wm_prop_for(&w.source_id), w.end_lsn.to_string());
                prop_updates.insert(cur_prop_for(&w.source_id), CDC_CURSOR.to_string());
                prop_updates.insert(rows_prop_for(&w.source_id), w.rows.to_string());
                for (sid, wm, r) in &w.extra_marks {
                    prop_updates.insert(wm_prop_for(sid), wm.clone());
                    prop_updates.insert(cur_prop_for(sid), CDC_CURSOR.to_string());
                    prop_updates.insert(rows_prop_for(sid), r.to_string());
                }
            }
            let updates = vec![
                TableUpdate::AddSnapshot { snapshot },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: SnapshotReference::new(
                        snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
                TableUpdate::SetProperties {
                    updates: prop_updates,
                },
            ];
            let requirements = vec![
                TableRequirement::UuidMatch { uuid: meta.uuid() },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: schema_id0,
                },
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: spec_id0,
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: parent,
                },
            ];
            let commit_try = match self
                .conn
                .commit_table_meta(&self.table, &requirements, &updates)
                .await
            {
                Ok(t) => t,
                Err(e) => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                    if *ambiguous {
                        return Ok(CdcCommitEnd::Unknown(e));
                    }
                    return Err(e);
                }
            };
            match commit_try {
                CommitTryMeta::Done(new_meta) => return Ok(CdcCommitEnd::Done(new_meta)),
                CommitTryMeta::Conflict => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                }
                CommitTryMeta::Unknown(e) => {
                    let fresh = match self.conn.load_table(&self.table).await {
                        Ok(Some(t)) => t.metadata,
                        Ok(None) => {
                            return Ok(CdcCommitEnd::Unknown(Error::Transfer(
                                "iceberg: table vanished after an ambiguous commit".into(),
                            )))
                        }
                        Err(re) => return Ok(CdcCommitEnd::Unknown(re)),
                    };
                    if tried.iter().any(|id| snapshot_landed(&fresh, *id)) {
                        return Ok(CdcCommitEnd::Done(Some(fresh)));
                    }
                    *ambiguous = true;
                    if attempt == 2 {
                        return Ok(CdcCommitEnd::Unknown(e));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250u64 << attempt)).await;
                    meta = fresh;
                    continue;
                }
            }
            meta = match self.conn.load_table(&self.table).await {
                Ok(Some(t)) => t.metadata,
                Ok(None) => {
                    return Ok(CdcCommitEnd::Unknown(Error::Transfer(
                        "iceberg: table vanished mid-commit".into(),
                    )))
                }
                Err(re) => return Ok(CdcCommitEnd::Unknown(re)),
            };
            if tried.iter().any(|id| snapshot_landed(&meta, *id)) {
                return Ok(CdcCommitEnd::Done(Some(meta)));
            }
        }
        if *ambiguous {
            return Ok(CdcCommitEnd::Unknown(Error::Transfer(
                "iceberg: commit conflicted 3 times (after an ambiguous attempt) — \
                 another writer is racing this table; a re-run settles it"
                    .into(),
            )));
        }
        Err(Error::Transfer(
            "iceberg: commit conflicted 3 times — another writer is racing this \
             table; re-run the transfer"
                .into(),
        ))
    }

    /// ONE snapshot carries the window's data file, its equality-delete file
    /// and the LSN watermark(s) — the same all-or-nothing story as the Postgres
    /// dest's single transaction. Same-snapshot data is exempt from its own
    /// deletes (sequence inheritance), which is exactly the upsert we need.
    /// A WAL TRUNCATE starts the manifest list fresh (no carry-over).
    pub(crate) async fn cdc_commit(
        &self,
        source_id: &str,
        pk_indices: &[usize],
        w: CdcWindow,
        rows: u64,
        extra_marks: &[(String, String, u64)],
    ) -> Result<Option<TableMetadata>> {
        let run_id = uuid::Uuid::new_v4().simple().to_string();
        let mut uploaded: Vec<String> = Vec::new();
        // Same rule as `commit` (M-14): a failure after an ambiguous attempt
        // is Unknown, never a reason to delete what that attempt references.
        let mut ambiguous = false;
        let r = match self
            .cdc_commit_inner(
                source_id,
                pk_indices,
                w,
                rows,
                extra_marks,
                &run_id,
                &mut uploaded,
                &mut ambiguous,
            )
            .await
        {
            Err(e) if ambiguous => Ok(CdcCommitEnd::Unknown(e)),
            other => other,
        };
        match r {
            Ok(CdcCommitEnd::Done(new_meta)) => Ok(new_meta),
            Ok(CdcCommitEnd::Unknown(e)) => {
                // Maybe-committed: leave the uploaded objects (review P0-5).
                Err(e)
            }
            Err(e) => {
                // The commit never happened — no snapshot references these
                // objects; sweep them so a failed window leaves no stray bytes.
                for k in &uploaded {
                    let _ = self.s3.delete(k).await;
                }
                Err(e)
            }
        }
    }

    /// Atomic `Operation::Overwrite` snapshot for consistent-snapshot catch-up
    /// (`mysnap`): references ONLY the newly pre-uploaded Parquet data files
    /// (zero carry-over manifests, zero equality-delete files) and commits all
    /// watermark properties in ONE REST catalog POST.
    pub(crate) async fn cdc_commit_preuploaded_overwrite(
        &self,
        run_id: &str,
        uploaded_keys: &[String],
        data_specs: Vec<(String, u64, u64, Vec<FileColStats>)>,
        marks: &[(String, u64, u64)],
    ) -> Result<()> {
        let mut ambiguous = false;
        let r = match self
            .cdc_commit_preuploaded_overwrite_inner(run_id, data_specs, marks, &mut ambiguous)
            .await
        {
            Err(e) if ambiguous => Ok(CommitEnd::Unknown(e)),
            other => other,
        };
        match r {
            Ok(CommitEnd::Done) => Ok(()),
            Ok(CommitEnd::Unknown(e)) => Err(e),
            Err(e) => {
                for k in uploaded_keys {
                    let _ = self.s3.delete(k).await;
                }
                Err(e)
            }
        }
    }

    async fn cdc_commit_preuploaded_overwrite_inner(
        &self,
        run_id: &str,
        data_specs: Vec<(String, u64, u64, Vec<FileColStats>)>,
        marks: &[(String, u64, u64)],
        ambiguous: &mut bool,
    ) -> Result<CommitEnd> {
        let mut data_files = Vec::with_capacity(data_specs.len());
        let mut added_rows = 0u64;
        let mut added_bytes = 0u64;
        let pval = partition_value(self.meta.default_partition_spec());
        for (dpath, drows, dsize, dstats) in data_specs {
            let mut b = DataFileBuilder::default();
            b.content(DataContentType::Data)
                .file_path(dpath)
                .file_format(DataFileFormat::Parquet)
                .partition(pval.clone())
                .record_count(drows)
                .file_size_in_bytes(dsize);
            apply_col_stats_to_datafile(&mut b, &self.field_ids, &self.delivered, &dstats);
            let df = b
                .build()
                .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))?;
            data_files.push(df);
            added_rows += drows;
            added_bytes += dsize;
        }

        let schema = self.meta.current_schema().clone();
        let pspec = self.meta.default_partition_spec().as_ref().clone();
        let (schema_id0, spec_id0) = (
            self.meta.current_schema_id(),
            self.meta.default_partition_spec_id(),
        );
        let mut meta = self.meta.clone();
        let mut tried: Vec<i64> = Vec::new();
        for attempt in 0..3u32 {
            if meta.current_schema_id() != schema_id0
                || meta.default_partition_spec_id() != spec_id0
            {
                let e = Error::Transfer(format!(
                    "iceberg: the table's schema or partition spec changed during this load \
                     (schema {} -> {}, spec {} -> {}); its files were written for the old one, \
                     so nothing is committed. Re-run against the new schema.",
                    schema_id0,
                    meta.current_schema_id(),
                    spec_id0,
                    meta.default_partition_spec_id()
                ));
                if *ambiguous {
                    return Ok(CommitEnd::Unknown(e));
                }
                return Err(e);
            }
            let io = FileIO::new_with_memory();
            let mut written: Vec<String> = Vec::new();
            let snapshot_id = fresh_snapshot_id(&meta);
            tried.push(snapshot_id);
            let seq = meta.next_sequence_number();
            let parent = meta.current_snapshot_id();

            let mut manifests: Vec<ManifestFile> = Vec::with_capacity(1);
            let mut manifest_upload: Option<(String, Vec<u8>)> = None;
            if !data_files.is_empty() {
                let (mut mf, bytes) = write_manifest_avro(
                    &io,
                    schema.clone(),
                    pspec.clone(),
                    snapshot_id,
                    false,
                    &data_files,
                    &format!("memory://{run_id}-m0-a{attempt}.avro"),
                )
                .await?;
                let key = format!("{}metadata/{run_id}-a{attempt}-m0.avro", self.key_prefix);
                mf.manifest_path =
                    format!("{}/metadata/{run_id}-a{attempt}-m0.avro", self.location);
                manifests.push(mf);
                written.push(key.clone());
                manifest_upload = Some((key, bytes));
            }

            let list_buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut lw = ManifestListWriter::v2(
                    Box::new(SharedWrite(list_buf.clone())),
                    snapshot_id,
                    parent,
                    seq,
                );
                lw.add_manifests(manifests.into_iter())
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
                lw.close()
                    .await
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
            }
            let list_key = format!(
                "{}metadata/snap-{snapshot_id}-{attempt}-{run_id}.avro",
                self.key_prefix
            );
            let list_path = format!(
                "{}/metadata/snap-{snapshot_id}-{attempt}-{run_id}.avro",
                self.location
            );
            let list_bytes = std::mem::take(&mut *list_buf.lock().expect("list buf"));
            written.push(list_key.clone());
            if let Some((mkey, mbytes)) = manifest_upload {
                tokio::try_join!(
                    self.s3.put_object_unsigned(&mkey, mbytes),
                    self.s3.put_object_unsigned(&list_key, list_bytes),
                )?;
            } else {
                self.s3.put_object_unsigned(&list_key, list_bytes).await?;
            }

            let props = HashMap::from([
                ("added-data-files".to_string(), data_files.len().to_string()),
                ("added-records".to_string(), added_rows.to_string()),
                ("added-files-size".to_string(), added_bytes.to_string()),
            ]);
            let snapshot = Snapshot::builder()
                .with_manifest_list(list_path)
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(seq)
                .with_summary(Summary {
                    operation: Operation::Overwrite,
                    additional_properties: props,
                })
                .with_schema_id(meta.current_schema_id())
                .with_timestamp_ms(snapshot_ts(&meta))
                .build();

            let mut prop_updates = HashMap::with_capacity(marks.len() * 3);
            for (sid, lsn, rows) in marks {
                prop_updates.insert(wm_prop_for(sid), lsn.to_string());
                prop_updates.insert(cur_prop_for(sid), CDC_CURSOR.to_string());
                prop_updates.insert(rows_prop_for(sid), rows.to_string());
            }
            let updates = vec![
                TableUpdate::AddSnapshot { snapshot },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: SnapshotReference::new(
                        snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
                TableUpdate::SetProperties {
                    updates: prop_updates,
                },
            ];
            let requirements = vec![
                TableRequirement::UuidMatch { uuid: meta.uuid() },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: schema_id0,
                },
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: spec_id0,
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: parent,
                },
            ];
            let commit_try = match self
                .conn
                .commit_table(&self.table, &requirements, &updates)
                .await
            {
                Ok(t) => t,
                Err(e) => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                    if *ambiguous {
                        return Ok(CommitEnd::Unknown(e));
                    }
                    return Err(e);
                }
            };
            match commit_try {
                CommitTry::Done => return Ok(CommitEnd::Done),
                CommitTry::Conflict => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                }
                CommitTry::Unknown(e) => {
                    let fresh = match self.conn.load_table(&self.table).await {
                        Ok(Some(t)) => t.metadata,
                        Ok(None) => {
                            return Ok(CommitEnd::Unknown(Error::Transfer(
                                "iceberg: table vanished after an ambiguous commit".into(),
                            )))
                        }
                        Err(re) => return Ok(CommitEnd::Unknown(re)),
                    };
                    if tried.iter().any(|id| snapshot_landed(&fresh, *id)) {
                        return Ok(CommitEnd::Done);
                    }
                    *ambiguous = true;
                    if attempt == 2 {
                        return Ok(CommitEnd::Unknown(e));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250u64 << attempt)).await;
                    meta = fresh;
                    continue;
                }
            }
            meta = match self.conn.load_table(&self.table).await {
                Ok(Some(t)) => t.metadata,
                Ok(None) => {
                    return Ok(CommitEnd::Unknown(Error::Transfer(
                        "iceberg: table vanished mid-commit".into(),
                    )))
                }
                Err(re) => return Ok(CommitEnd::Unknown(re)),
            };
            if tried.iter().any(|id| snapshot_landed(&meta, *id)) {
                return Ok(CommitEnd::Done);
            }
        }
        if *ambiguous {
            return Ok(CommitEnd::Unknown(Error::Transfer(
                "iceberg: commit conflicted 3 times (after an ambiguous attempt) — \
                 another writer is racing this table; a re-run settles it"
                    .into(),
            )));
        }
        Err(Error::Transfer(
            "iceberg: commit conflicted 3 times — another writer is racing this \
             table; re-run the transfer"
                .into(),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    async fn cdc_commit_inner(
        &self,
        source_id: &str,
        pk_indices: &[usize],
        w: CdcWindow,
        rows: u64,
        extra_marks: &[(String, String, u64)],
        run_id: &str,
        uploaded: &mut Vec<String>,
        ambiguous: &mut bool,
    ) -> Result<CdcCommitEnd> {
        let CdcWindow {
            data,
            delete_cols,
            truncate,
            end_lsn,
        } = w;
        let pval = partition_value(self.meta.default_partition_spec());
        let (data_file, added_rows, added_bytes, mut pending_data) = match data {
            Some((dbytes, drows, dstats)) => {
                let dkey = format!("{}data/{run_id}-cdc.parquet", self.key_prefix);
                let dpath = format!("{}/data/{run_id}-cdc.parquet", self.location);
                let dsize = dbytes.len() as u64;
                let mut b = DataFileBuilder::default();
                b.content(DataContentType::Data)
                    .file_path(dpath)
                    .file_format(DataFileFormat::Parquet)
                    .partition(pval.clone())
                    .record_count(drows)
                    .file_size_in_bytes(dsize);
                apply_col_stats_to_datafile(&mut b, &self.field_ids, &self.delivered, &dstats);
                let df = b
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))?;
                uploaded.push(dkey.clone());
                (Some(df), drows, dsize, Some((dkey, dbytes)))
            }
            None => (None, 0, 0, None),
        };
        let n_del = delete_cols.first().map_or(0, DeleteCol::len);
        let (delete_file, mut pending_del) = if n_del > 0 {
            let pk_names: Vec<&str> = pk_indices
                .iter()
                .map(|&i| self.names[i].as_str())
                .collect();
            let pk_deliv: Vec<&Delivered> = pk_indices.iter().map(|&i| &self.delivered[i]).collect();
            let pk_fids: Vec<i32> = pk_indices.iter().map(|&i| self.field_ids[i]).collect();
            let lbytes = write_delete_parquet(&pk_names, &pk_deliv, &pk_fids, &delete_cols)?;
            let lkey = format!("{}data/{run_id}-deletes.parquet", self.key_prefix);
            let lpath = format!("{}/data/{run_id}-deletes.parquet", self.location);
            let lsize = lbytes.len() as u64;
            let lf = DataFileBuilder::default()
                .content(DataContentType::EqualityDeletes)
                .file_path(lpath)
                .file_format(DataFileFormat::Parquet)
                .partition(pval)
                .record_count(n_del as u64)
                .file_size_in_bytes(lsize)
                .equality_ids(Some(pk_fids))
                .build()
                .map_err(|e| Error::Transfer(format!("iceberg delete file: {e}")))?;
            uploaded.push(lkey.clone());
            (Some(lf), Some((lkey, lbytes)))
        } else {
            (None, None)
        };

        let schema = self.meta.current_schema().clone();
        let pspec = self.meta.default_partition_spec().as_ref().clone();
        let (schema_id0, spec_id0) = (
            self.meta.current_schema_id(),
            self.meta.default_partition_spec_id(),
        );
        let mut meta = self.meta.clone();
        // See `commit`: every attempt's id is remembered for the later
        // reloads (review P0-5c).
        let mut tried: Vec<i64> = Vec::new();
        // Once ANY attempt answers Unknown, a later plain failure still
        // leaves an earlier attempt able to land late — every later error
        // stays Unknown so the sweep never touches its files (round-2 §1.2).
        // The flag is the caller's, so a `?` exit is judged by it too (M-14).
        for attempt in 0..3u32 {
            // The files were written with the schema and spec the load began
            // with; another writer that evolved either since (a drop and a
            // re-add gives the column a new field id) would have readers see
            // NULL where these files hold values. Only the snapshot ref was
            // required before, so a schema-only change passed (P2).
            if meta.current_schema_id() != schema_id0
                || meta.default_partition_spec_id() != spec_id0
            {
                let e = Error::Transfer(format!(
                    "iceberg: the table's schema or partition spec changed during this load \
                     (schema {} -> {}, spec {} -> {}); its files were written for the old one, \
                     so nothing is committed. Re-run against the new schema.",
                    schema_id0,
                    meta.current_schema_id(),
                    spec_id0,
                    meta.default_partition_spec_id()
                ));
                if *ambiguous {
                    return Ok(CdcCommitEnd::Unknown(e));
                }
                return Err(e);
            }
            let io = FileIO::new_with_memory();
            // D7, as in the bulk commit: this attempt's metadata objects.
            let mut written: Vec<String> = Vec::new();
            let snapshot_id = fresh_snapshot_id(&meta);
            tried.push(snapshot_id);
            let seq = meta.next_sequence_number();
            let parent = meta.current_snapshot_id();

            // Build m0/m1 manifests in memory before Wave 1 so ALL 5 independent
            // S3 calls (PUT data, PUT deletes, PUT m0, PUT m1, GET prev list)
            // run concurrently in ONE RTT instead of 4 sequential WAN RTTs.
            let m0_prep = if let Some(df) = &data_file {
                let (mut mf, bytes) = write_manifest_avro(
                    &io,
                    schema.clone(),
                    pspec.clone(),
                    snapshot_id,
                    false,
                    std::slice::from_ref(df),
                    &format!("memory://{run_id}-m0-a{attempt}.avro"),
                )
                .await?;
                let key = format!("{}metadata/{run_id}-a{attempt}-m0.avro", self.key_prefix);
                mf.manifest_path =
                    format!("{}/metadata/{run_id}-a{attempt}-m0.avro", self.location);
                written.push(key.clone());
                Some((mf, key, bytes))
            } else {
                None
            };
            let m1_prep = if let Some(df) = &delete_file {
                let (mut mf, bytes) = write_manifest_avro(
                    &io,
                    schema.clone(),
                    pspec.clone(),
                    snapshot_id,
                    true,
                    std::slice::from_ref(df),
                    &format!("memory://{run_id}-m1-a{attempt}.avro"),
                )
                .await?;
                let key = format!("{}metadata/{run_id}-a{attempt}-m1.avro", self.key_prefix);
                mf.manifest_path =
                    format!("{}/metadata/{run_id}-a{attempt}-m1.avro", self.location);
                written.push(key.clone());
                Some((mf, key, bytes))
            } else {
                None
            };
            let prev_list_key = if !truncate {
                meta.current_snapshot()
                    .map(|snap| uri_key(snap.manifest_list()))
                    .transpose()?
            } else {
                None
            };
            let d_up = pending_data.take();
            let l_up = pending_del.take();
            let (m0_mf, m0_up) = match m0_prep {
                Some((mf, k, b)) => (Some(mf), Some((k, b))),
                None => (None, None),
            };
            let (m1_mf, m1_up) = match m1_prep {
                Some((mf, k, b)) => (Some(mf), Some((k, b))),
                None => (None, None),
            };

            // Wave 1 (1 RTT): PUT data.parquet + PUT deletes.parquet + PUT m0.avro + PUT m1.avro + GET prev snap.avro
            let wave1 = tokio::try_join!(
                async {
                    if let Some((k, b)) = d_up {
                        self.s3.put_object_unsigned(&k, b).await
                    } else {
                        Ok(())
                    }
                },
                async {
                    if let Some((k, b)) = l_up {
                        self.s3.put_object_unsigned(&k, b).await
                    } else {
                        Ok(())
                    }
                },
                async {
                    if let Some((k, b)) = m0_up {
                        self.s3.put_object(&k, b).await
                    } else {
                        Ok(())
                    }
                },
                async {
                    if let Some((k, b)) = m1_up {
                        self.s3.put_object(&k, b).await
                    } else {
                        Ok(())
                    }
                },
                async {
                    if let Some(ref k) = prev_list_key {
                        Ok(Some(self.s3.get_object(k).await?))
                    } else {
                        Ok(None)
                    }
                },
            );
            let prev_bytes = match wave1 {
                Ok((_, _, _, _, prev)) => prev,
                Err(e) => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                    if *ambiguous {
                        return Ok(CdcCommitEnd::Unknown(e));
                    }
                    return Err(e);
                }
            };

            let mut manifests: Vec<ManifestFile> = Vec::new();
            if let Some(bytes) = prev_bytes {
                let list = ManifestList::parse_with_version(&bytes, meta.format_version())
                    .map_err(|e| {
                        Error::Transfer(format!("iceberg: manifest list didn't parse: {e}"))
                    })?;
                manifests.extend(list.consume_entries());
            }
            if let Some(mf) = m0_mf {
                manifests.push(mf);
            }
            if let Some(mf) = m1_mf {
                manifests.push(mf);
            }

            let list_buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut lw = ManifestListWriter::v2(
                    Box::new(SharedWrite(list_buf.clone())),
                    snapshot_id,
                    parent,
                    seq,
                );
                lw.add_manifests(manifests.into_iter())
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
                lw.close()
                    .await
                    .map_err(|e| Error::Transfer(format!("iceberg manifest list: {e}")))?;
            }
            let list_key = format!(
                "{}metadata/snap-{snapshot_id}-{attempt}-{run_id}.avro",
                self.key_prefix
            );
            let list_path = format!(
                "{}/metadata/snap-{snapshot_id}-{attempt}-{run_id}.avro",
                self.location
            );
            let list_bytes = std::mem::take(&mut *list_buf.lock().expect("list buf"));
            // Wave 2 (1 RTT): PUT snap-{snapshot_id}.avro
            if let Err(e) = self.s3.put_object(&list_key, list_bytes).await {
                for k in &written {
                    let _ = self.s3.delete(k).await;
                }
                if *ambiguous {
                    return Ok(CdcCommitEnd::Unknown(e));
                }
                return Err(e);
            }
            written.push(list_key.clone());

            let mut props = HashMap::from([
                (
                    "added-data-files".to_string(),
                    if data_file.is_some() { "1" } else { "0" }.to_string(),
                ),
                ("added-records".to_string(), added_rows.to_string()),
                ("added-files-size".to_string(), added_bytes.to_string()),
            ]);
            if delete_file.is_some() {
                props.insert("added-delete-files".to_string(), "1".to_string());
                props.insert("added-equality-deletes".to_string(), n_del.to_string());
            }
            let snapshot = Snapshot::builder()
                .with_manifest_list(list_path)
                .with_snapshot_id(snapshot_id)
                .with_parent_snapshot_id(parent)
                .with_sequence_number(seq)
                .with_summary(Summary {
                    operation: Operation::Overwrite,
                    additional_properties: props,
                })
                .with_schema_id(meta.current_schema_id())
                .with_timestamp_ms(snapshot_ts(&meta))
                .build();

            let mut prop_updates = HashMap::with_capacity((1 + extra_marks.len()) * 3);
            prop_updates.insert(wm_prop_for(source_id), end_lsn.to_string());
            prop_updates.insert(cur_prop_for(source_id), CDC_CURSOR.to_string());
            prop_updates.insert(rows_prop_for(source_id), rows.to_string());
            for (sid, wm, r) in extra_marks {
                prop_updates.insert(wm_prop_for(sid), wm.clone());
                prop_updates.insert(cur_prop_for(sid), CDC_CURSOR.to_string());
                prop_updates.insert(rows_prop_for(sid), r.to_string());
            }
            let updates = vec![
                TableUpdate::AddSnapshot { snapshot },
                TableUpdate::SetSnapshotRef {
                    ref_name: MAIN_BRANCH.to_string(),
                    reference: SnapshotReference::new(
                        snapshot_id,
                        SnapshotRetention::branch(None, None, None),
                    ),
                },
                // Watermark state rides the SAME commit — data and LSN move
                // together or not at all.
                TableUpdate::SetProperties {
                    updates: prop_updates,
                },
            ];
            let requirements = vec![
                TableRequirement::UuidMatch { uuid: meta.uuid() },
                TableRequirement::CurrentSchemaIdMatch {
                    current_schema_id: schema_id0,
                },
                TableRequirement::DefaultSpecIdMatch {
                    default_spec_id: spec_id0,
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: parent,
                },
            ];
            // Wave 3 (1 RTT): POST /v1/.../tables/{t} returning updated TableMetadata
            let commit_try = match self
                .conn
                .commit_table_meta(&self.table, &requirements, &updates)
                .await
            {
                Ok(t) => t,
                Err(e) => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                    if *ambiguous {
                        return Ok(CdcCommitEnd::Unknown(e));
                    }
                    return Err(e);
                }
            };
            match commit_try {
                CommitTryMeta::Done(new_meta) => return Ok(CdcCommitEnd::Done(new_meta)),
                CommitTryMeta::Conflict => {
                    for k in &written {
                        let _ = self.s3.delete(k).await;
                    }
                }
                CommitTryMeta::Unknown(e) => {
                    // The snapshot id is OURS: the table's metadata decides
                    // whether the ambiguous answer was a landed commit, and a
                    // landed one must never be reported as a failure — the
                    // caller would re-apply the window or sweep files the
                    // snapshot references (system review 2026-10-07, H1). A
                    // failing reload is unknown, not failed (review P0-5b).
                    let fresh = match self.conn.load_table(&self.table).await {
                        Ok(Some(t)) => t.metadata,
                        Ok(None) => {
                            return Ok(CdcCommitEnd::Unknown(Error::Transfer(
                                "iceberg: table vanished after an ambiguous commit".into(),
                            )))
                        }
                        Err(re) => return Ok(CdcCommitEnd::Unknown(re)),
                    };
                    if tried.iter().any(|id| snapshot_landed(&fresh, *id)) {
                        return Ok(CdcCommitEnd::Done(Some(fresh)));
                    }
                    *ambiguous = true;
                    if attempt == 2 {
                        return Ok(CdcCommitEnd::Unknown(e));
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(250u64 << attempt)).await;
                    meta = fresh;
                    continue;
                }
            }
            meta = match self.conn.load_table(&self.table).await {
                Ok(Some(t)) => t.metadata,
                // Ambiguous like the Unknown arm: don't claim failure.
                Ok(None) => {
                    return Ok(CdcCommitEnd::Unknown(Error::Transfer(
                        "iceberg: table vanished mid-commit".into(),
                    )))
                }
                Err(re) => return Ok(CdcCommitEnd::Unknown(re)),
            };
            // A conflict can mask a LATE landing of an earlier attempt (the
            // late-504 double-commit, review P0-5c).
            if tried.iter().any(|id| snapshot_landed(&meta, *id)) {
                return Ok(CdcCommitEnd::Done(Some(meta)));
            }
        }
        if *ambiguous {
            return Ok(CdcCommitEnd::Unknown(Error::Transfer(
                "iceberg: commit conflicted 3 times (after an ambiguous attempt) — \
                 another writer is racing this table; a re-run settles it"
                    .into(),
            )));
        }
        Err(Error::Transfer(
            "iceberg: commit conflicted 3 times — another writer is racing this \
             table; re-run the transfer"
                .into(),
        ))
    }
}

// ============================================================================
// Loader — M lightweight readers fanning into K shared parquet data files
// ============================================================================

struct IceUploads {
    data: IceMultipart,
    del: Option<(IceMultipart, String)>,
}

pub(crate) struct SharedIceWriter {
    s3: IceStorage,
    path: String,
    enc: Mutex<ParquetEncoder>,
    pg_plan: Option<Arc<crate::wire::bqparquet::PgPqPlan>>,
    data_out: crate::wire::bqparquet::SharedBuf,
    key_out: Option<crate::wire::bqparquet::SharedBuf>,
    uploads: tokio::sync::Mutex<IceUploads>,
    active_loaders: std::sync::atomic::AtomicUsize,
    total_rows: AtomicU64,
    aborted: std::sync::atomic::AtomicBool,
    tie_on: bool,
    done: Arc<Mutex<Vec<FileDone>>>,
    fence_signal: crate::ice_marker::FenceSignal,
}

impl SharedIceWriter {
    async fn drain_parts(&self) -> Result<()> {
        self.fence_signal.check()?;
        if crate::shutdown::process_exit_requested() {
            return Err(crate::pipeline::bootstrap_exit_error());
        }
        let data_ready = self.data_out.has_ready();
        let key_ready = self.key_out.as_ref().is_some_and(|k| k.has_ready());
        if !data_ready && !key_ready {
            return Ok(());
        }
        // Backpressure once 12 MiB (+4 MiB past one part) is queued while a
        // sibling is uploading, capping peak transient upload RAM inside 256 MB
        // while still overlapping ~1 full compressed row group of encoding with HTTP.
        const URGENT_BUF: usize = crate::wire::bqparquet::SEND_THRESHOLD + (4 << 20);
        let urgent = self.data_out.len() >= URGENT_BUF
            || self
                .key_out
                .as_ref()
                .is_some_and(|k| k.len() >= URGENT_BUF);
        let mut up = if urgent {
            crate::shutdown::race_exit(self.uploads.lock())
                .await
                .map_err(|()| crate::pipeline::bootstrap_exit_error())?
        } else {
            match self.uploads.try_lock() {
                Ok(g) => g,
                Err(_) => return Ok(()),
            }
        };
        while let Some((b, crc)) = self.data_out.take_ready_with_crc32() {
            let res = crate::shutdown::race_exit(up.data.put_recycled_with_crc32(&self.s3, b, crc, &self.data_out)).await;
            match res {
                Ok(r) => r?,
                Err(()) => { drop(up); self.abort_uploads().await; return Err(crate::pipeline::bootstrap_exit_error()); }
            }
        }
        if let (Some((d, _)), Some(kout)) = (&mut up.del, &self.key_out) {
            while let Some((b, crc)) = kout.take_ready_with_crc32() {
                let res = crate::shutdown::race_exit(d.put_recycled_with_crc32(&self.s3, b, crc, kout)).await;
                match res {
                    Ok(r) => r?,
                    Err(()) => { drop(up); self.abort_uploads().await; return Err(crate::pipeline::bootstrap_exit_error()); }
                }
            }
        }
        Ok(())
    }

    async fn abort_uploads(&self) {
        let _ = crate::shutdown::timeout_reserved(std::time::Duration::from_millis(1000), async {
            let up = self.uploads.lock().await;
            up.data.abort(&self.s3).await;
            if let Some((d, _)) = &up.del { d.abort(&self.s3).await; }
        }).await;
    }

    async fn finish_last(&self) -> Result<()> {
        if self.aborted.load(Ordering::Acquire) {
            self.abort_uploads().await;
            return Err(crate::pipe::cancelled());
        }
        if crate::shutdown::process_exit_requested() {
            self.abort_uploads().await;
            return Err(crate::pipeline::bootstrap_exit_error());
        }
        let mut up = crate::shutdown::race_exit(self.uploads.lock())
            .await
            .map_err(|()| crate::pipeline::bootstrap_exit_error())?;
        {
            let IceUploads { data, del } = &mut *up;
            while let Some((b, crc)) = self.data_out.take_ready_with_crc32() {
                let res = crate::shutdown::race_exit(data.put_recycled_with_crc32(&self.s3, b, crc, &self.data_out)).await;
                let r = match res {
                    Ok(r) => r,
                    Err(()) => { drop(up); self.abort_uploads().await; return Err(crate::pipeline::bootstrap_exit_error()); }
                };
                if let Err(e) = r {
                    data.abort(&self.s3).await;
                    if let Some((d, _)) = del.as_ref() {
                        d.abort(&self.s3).await;
                    }
                    return Err(e);
                }
            }
            if let (Some((d, _)), Some(kout)) = (del.as_mut(), &self.key_out) {
                while let Some((b, crc)) = kout.take_ready_with_crc32() {
                    let res = crate::shutdown::race_exit(d.put_recycled_with_crc32(&self.s3, b, crc, kout)).await;
                    let r = match res {
                        Ok(r) => r,
                        Err(()) => { drop(up); self.abort_uploads().await; return Err(crate::pipeline::bootstrap_exit_error()); }
                    };
                    if let Err(e) = r {
                        data.abort(&self.s3).await;
                        d.abort(&self.s3).await;
                        return Err(e);
                    }
                }
            }
        }

        let finish_res = {
            let mut pq = self.enc.lock().expect("iceberg parquet enc");
            pq.finish_file().map(|key_rows| {
                let data_tail = pq.out.take_all_with_crc32();
                let key_tail = pq.key_file.as_ref().map(|k| k.out.take_all_with_crc32());
                let tie = pq.tie();
                let wm = pq.wm.take();
                let stats = pq.take_file_stats();
                (key_rows, data_tail, key_tail, tie, wm, stats)
            })
        };
        let (key_rows, data_tail, key_tail, tie, wm, stats) = match finish_res {
            Ok(v) => v,
            Err(e) => {
                up.data.abort(&self.s3).await;
                if let Some((d, _)) = &up.del {
                    d.abort(&self.s3).await;
                }
                return Err(e);
            }
        };

        let slot_rows = self.total_rows.load(Ordering::Acquire);
        if slot_rows == 0 {
            up.data.abort(&self.s3).await;
            if let Some((d, _)) = &up.del {
                d.abort(&self.s3).await;
            }
            return Ok(());
        }

        let data_mp = std::mem::replace(&mut up.data, IceMultipart::lazy(&self.s3, String::new()));
        let del_mp = up.del.take();
        drop(up);

        let mut delete = None;
        if let Some((d, dpath)) = del_mp {
            let n = key_rows.unwrap_or(0);
            if key_rows != Some(slot_rows) {
                data_mp.abort(&self.s3).await;
                d.abort(&self.s3).await;
                return Err(Error::Transfer(format!(
                    "iceberg merge: delete file has {n} keys for {slot_rows} rows"
                )));
            }
            let del_key = d.key().to_string();
            let comp_res = crate::shutdown::race_exit(async {
                match key_tail {
                    Some((kt, kcrc)) => d.complete_with_crc32(&self.s3, kt, kcrc).await,
                    None => d.complete(&self.s3, Vec::new()).await,
                }
            }).await;
            let d = match comp_res {
                Ok(Ok(d)) => d,
                Err(()) => {
                    let _ = crate::shutdown::timeout_reserved(
                        std::time::Duration::from_millis(1000),
                        data_mp.abort(&self.s3),
                    )
                    .await;
                    self.done.lock().expect("done list").push(FileDone {
                        path: self.path.clone(),
                        key: del_key,
                        rows: 0,
                        bytes: 0,
                        tie: (0, 0),
                        wm: None,
                        delete: None,
                        stats: Vec::new(),
                    });
                    return Err(crate::pipeline::bootstrap_exit_error());
                }
                Ok(Err(e)) => {
                    data_mp.abort(&self.s3).await;
                    return Err(e);
                }
            };
            delete = Some(DeleteDone {
                path: dpath,
                key: d.key.clone(),
                rows: slot_rows,
                bytes: d.bytes,
            });
        }
        let (data_tail_bytes, data_tail_crc) = data_tail;
        let data_key = data_mp.key().to_string();
        let data = match crate::shutdown::race_exit(data_mp.complete_with_crc32(&self.s3, data_tail_bytes, data_tail_crc)).await {
            Ok(Ok(d)) => d,
            Err(()) => {
                self.done.lock().expect("done list").push(FileDone {
                    path: self.path.clone(),
                    key: data_key,
                    rows: 0,
                    bytes: 0,
                    tie: (0, 0),
                    wm: None,
                    delete,
                    stats: Vec::new(),
                });
                return Err(crate::pipeline::bootstrap_exit_error());
            }
            Ok(Err(e)) => {
                if let Some(del) = &delete {
                    let _ = self.s3.delete(&del.key).await;
                }
                return Err(e);
            }
        };
        self.done.lock().expect("done list").push(FileDone {
            path: self.path.clone(),
            key: data.key,
            rows: slot_rows,
            bytes: data.bytes,
            tie,
            wm,
            delete,
            stats,
        });
        Ok(())
    }
}

pub(crate) struct IcebergLoader {
    slot: Arc<SharedIceWriter>,
    framer: crate::wire::bqparquet::PgParquetFramer,
    cursor: crate::wire::bqparquet::PgCopyCursor,
    pg_budget: usize,
    own_rows: u64,
}

impl crate::sink::Loader for IcebergLoader {
    fn framed_capable(&self) -> bool {
        true
    }

    async fn send_framed(
        &mut self,
        win: &[u8],
    ) -> Result<(usize, crate::wire::arrowcol::FramedPush)> {
        self.slot.fence_signal.check()?;
        if let Some(plan) = &self.slot.pg_plan {
            use crate::wire::arrowcol::FramedPush;
            use crate::wire::bqparquet::PgStageStop;
            let mut pos = 0usize;
            loop {
                let (next_pos, stop) =
                    self.framer.stage_pg_batch(win, pos, plan, self.pg_budget)?;
                pos = next_pos;
                if self.framer.st_rows() > 0 {
                    let batch_n = self.framer.st_rows() as u64;
                    let mut pq = self.slot.enc.lock().expect("iceberg parquet enc");
                    pq.push_pg_staged(win, &mut self.framer)?;
                    self.pg_budget = pq.rg_budget_rem();
                    drop(pq);
                    self.own_rows += batch_n;
                    crate::progress::add_rows(batch_n);
                }
                match stop {
                    PgStageStop::Full | PgStageStop::Trailer => {}
                    PgStageStop::NeedMore => {
                        self.slot.drain_parts().await?;
                        return Ok((pos, FramedPush::NeedMore));
                    }
                    PgStageStop::Control => {
                        self.slot.drain_parts().await?;
                        return Ok((pos, FramedPush::Control));
                    }
                    PgStageStop::Straddle(left) => {
                        self.slot.drain_parts().await?;
                        return Ok((pos, FramedPush::Straddle(left)));
                    }
                }
            }
        }
        let (consumed, state, rows) = {
            let mut pq = self.slot.enc.lock().expect("iceberg parquet enc");
            pq.push_pg_framed(&mut self.framer, win)?
        };
        self.own_rows += rows;
        if rows > 0 {
            crate::progress::add_rows(rows);
        }
        self.slot.drain_parts().await?;
        Ok((consumed, state))
    }

    fn parquet_direct_capable(&self) -> bool {
        !self.slot.tie_on
    }

    fn with_parquet_encoder<R>(
        &mut self,
        f: impl FnOnce(&mut ParquetEncoder) -> Result<(u64, R)>,
    ) -> Result<R> {
        self.slot.fence_signal.check()?;
        let mut pq = self.slot.enc.lock().expect("iceberg parquet enc");
        let (rows, out) = f(&mut pq)?;
        drop(pq);
        self.own_rows += rows;
        Ok(out)
    }

    async fn flush_parquet_parts(&mut self) -> Result<()> {
        self.slot.fence_signal.check()?;
        self.slot.drain_parts().await
    }

    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        self.slot.fence_signal.check()?;
        let rows = {
            let mut pq = self.slot.enc.lock().expect("iceberg parquet enc");
            pq.push_via_cursor(&mut self.cursor, &buf)?
        };
        self.own_rows += rows;
        self.slot.drain_parts().await
    }

    async fn finish(self) -> Result<u64> {
        if let Err(e) = self.slot.fence_signal.check() {
            self.slot.aborted.store(true, Ordering::Release);
            let prev = self
                .slot
                .active_loaders
                .fetch_sub(1, Ordering::AcqRel);
            if prev == 1 {
                self.slot.abort_uploads().await;
            }
            return Err(e);
        }
        self.slot
            .total_rows
            .fetch_add(self.own_rows, Ordering::AcqRel);
        let prev = self
            .slot
            .active_loaders
            .fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.slot.finish_last().await?;
        }
        Ok(self.own_rows)
    }

    async fn abort(self, cause: Error) -> Error {
        self.slot.aborted.store(true, Ordering::Release);
        let prev = self
            .slot
            .active_loaders
            .fetch_sub(1, Ordering::AcqRel);
        if prev == 1 {
            self.slot.abort_uploads().await;
        }
        cause
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Round I §10: `int_encoding` is validated in the URL parse, before any
    /// request (the host here is unreachable), with the reader requirement in
    /// the message; s3:// does not know the parameter at all.
    #[tokio::test]
    async fn int_encoding_is_validated_before_anything_moves() {
        let e = IcebergConn::parse("iceberg://127.0.0.1:9/ns?int_encoding=fast")
            .await
            .err()
            .expect("refused")
            .to_string();
        assert!(e.contains("int_encoding='fast'") && e.contains("1.10"), "{e}");
        let e = crate::sink::s3::S3Conn::parse(
            "s3://b/p?format=parquet&int_encoding=delta&access_key_id=a&secret_access_key=b",
        )
        .await
        .err()
        .expect("refused")
        .to_string();
        assert!(e.contains("unknown s3 url parameter 'int_encoding'"), "{e}");
        // plain and delta pass the parse and fail only later, at the
        // (unreachable) catalog.
        for v in ["plain", "delta"] {
            let e = IcebergConn::parse(&format!("iceberg://127.0.0.1:9/ns?int_encoding={v}"))
                .await
                .err()
                .expect("no catalog on port 9")
                .to_string();
            assert!(!e.contains("int_encoding"), "{v}: {e}");
        }
    }

    /// P2/T3: a footer that claims more than is there is an error.
    #[test]
    fn a_footer_past_the_file_is_an_error() {
        assert!(super::footer_fits("f", 100, 50).is_ok());
        assert!(super::footer_fits("f", 100, 200).is_err());
        assert!(super::footer_fits("f", 50, 60).is_err());
        assert!(super::footer_fits("f", 100, u64::MAX).is_err());
    }

    /// E1 / D2, the cross-file fact: one table can hold 0.68.0 data files
    /// (every decimal FIXED(16)) and newer ones (INT32 / INT64 / minimum
    /// FIXED) for the same field id. The watermark bootstrap reads each
    /// footer on its own, and the run's max is the max over both kinds —
    /// whichever file holds it. RED on 0.68.0: the new file is FIXED(16) too.
    #[test]
    fn bootstrap_reads_old_fixed16_and_new_narrow_decimal_footers_in_one_run() {
        use crate::wire::bqparquet::{ParquetEncoder, RowGroup};
        use crate::wire::pgcopy as pgc;
        use parquet::basic::{LogicalType, Repetition, Type as P};
        use parquet::data_type::{FixedLenByteArray, FixedLenByteArrayType};
        use parquet::file::properties::WriterProperties;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type;

        // 0.68.0's layout, written by hand: FIXED(16), decimal(p, 0).
        let old_file = |p: i32, vals: &[i128]| -> Vec<u8> {
            let field = Type::primitive_type_builder("k", P::FIXED_LEN_BYTE_ARRAY)
                .with_repetition(Repetition::OPTIONAL)
                .with_id(Some(1))
                .with_length(16)
                .with_logical_type(Some(LogicalType::Decimal {
                    scale: 0,
                    precision: p,
                }))
                .with_precision(p)
                .with_scale(0)
                .build()
                .unwrap();
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![Arc::new(field)])
                    .build()
                    .unwrap(),
            );
            let mut out = Vec::new();
            let mut w = SerializedFileWriter::new(
                &mut out,
                schema,
                Arc::new(WriterProperties::builder().build()),
            )
            .unwrap();
            let mut rg = w.next_row_group().unwrap();
            let mut col = rg.next_column().unwrap().unwrap();
            let v: Vec<FixedLenByteArray> = vals
                .iter()
                .map(|x| FixedLenByteArray::from(x.to_be_bytes().to_vec()))
                .collect();
            col.typed::<FixedLenByteArrayType>()
                .write_batch(&v, Some(&vec![1; v.len()]), None)
                .unwrap();
            col.close().unwrap();
            rg.close().unwrap();
            w.close().unwrap();
            out
        };
        let new_file = |p: u16, vals: &[i128]| -> Vec<u8> {
            let mut s = Vec::new();
            pgc::header(&mut s);
            for x in vals {
                pgc::tuple_start(1, &mut s);
                pgc::numeric_field_from_str(&x.to_string(), &mut s).unwrap();
            }
            pgc::trailer(&mut s);
            let mut enc = ParquetEncoder::new_ext(
                vec!["k".into()],
                vec![Delivered::Decimal { p, s: 0 }],
                None,
                Some(vec![1]),
                None,
                RowGroup::Mib24,
                crate::wire::bqparquet::ParquetLane::Iceberg,
            )
            .unwrap();
            enc.push(&s).unwrap();
            enc.finish_file().unwrap();
            enc.out.take_all()
        };
        let footer = |b: Vec<u8>| {
            let r = SerializedFileReader::new(bytes::Bytes::from(b)).unwrap();
            let phys = r.metadata().file_metadata().schema_descr().column(0).physical_type();
            let len = r.metadata().file_metadata().schema_descr().column(0).type_length();
            let got = footer_max(r.metadata(), "f.parquet", "k").unwrap().unwrap();
            (phys, len, got)
        };
        for (p, phys, len) in [(9u16, P::INT32, -1), (18, P::INT64, -1), (20, P::FIXED_LEN_BYTE_ARRAY, 9)]
        {
            let top = 10i128.pow(p as u32) - 1;
            // Max in the OLD file, then max in the NEW file.
            for (old_vals, new_vals, want) in [
                (vec![-5, top], vec![-top, 7], top),
                (vec![-top, 3], vec![top - 1, 0], top - 1),
            ] {
                let (op, olen, (ov, onum)) = footer(old_file(p as i32, &old_vals));
                assert_eq!((op, olen), (P::FIXED_LEN_BYTE_ARRAY, 16));
                let (np, nlen, (nv, nnum)) = footer(new_file(p, &new_vals));
                assert_eq!(np, phys, "p={p}: new file's physical type");
                if len > 0 {
                    assert_eq!(nlen, len, "p={p}");
                }
                assert!(onum && nnum, "p={p}: a whole-number decimal is a numeric cursor");
                let max = wm_max(Some(ov), Some(nv), true).unwrap();
                assert_eq!(max, want.to_string(), "p={p}");
            }
        }
    }

    /// A 5xx/408/429 commit answer is AMBIGUOUS, not a failure: the request
    /// may have landed, and the caller's failure path sweeps the run's data
    /// files — deleting what a committed snapshot references corrupts the
    /// table (system review 2026-10-07, H1). Only a non-conflict 4xx is a
    /// definite rejection.
    #[test]
    fn ambiguous_commit_statuses_are_never_failures() {
        assert_eq!(commit_status_class(200), CommitClass::Done);
        assert_eq!(commit_status_class(204), CommitClass::Done);
        assert_eq!(commit_status_class(409), CommitClass::Conflict);
        assert_eq!(commit_status_class(412), CommitClass::Conflict);
        for s in [500, 502, 503, 504, 408, 429] {
            assert_eq!(commit_status_class(s), CommitClass::Unknown, "status {s}");
        }
        for s in [400, 401, 403, 404, 422] {
            assert_eq!(commit_status_class(s), CommitClass::Failed, "status {s}");
        }
    }

    #[test]
    fn storage_uri_split_handles_s3_and_gcs() {
        assert_eq!(
            split_storage_uri("s3://lake/wh/ns/t").unwrap(),
            (StorageScheme::S3, "lake".into(), "wh/ns/t".into())
        );
        assert_eq!(
            split_storage_uri("s3a://lake").unwrap(),
            (StorageScheme::S3, "lake".into(), "".into())
        );
        assert_eq!(
            split_storage_uri("s3n://lake/p/").unwrap(),
            (StorageScheme::S3, "lake".into(), "p".into())
        );
        assert_eq!(
            split_storage_uri("gs://my-bucket/wh/ns/t").unwrap(),
            (StorageScheme::Gcs, "my-bucket".into(), "wh/ns/t".into())
        );
        assert_eq!(
            split_storage_uri("gcs://my-bucket").unwrap(),
            (StorageScheme::Gcs, "my-bucket".into(), "".into())
        );
        assert!(split_storage_uri("abfs://nope/x").is_err());
        assert!(split_storage_uri("http://nope/x").is_err());
        assert!(split_storage_uri("gs:///empty-bucket").is_err());
    }

    #[test]
    fn cloud_host_autodetection_s3tables_glue_and_biglake() {
        let s3t = parse_iceberg_url_parts(
            "iceberg://s3tables.us-west-2.amazonaws.com/analytics\
             ?warehouse=arn%3Aaws%3As3tables%3Aus-west-2%3A123456789012%3Abucket%2Fmy-bkt\
             &access_key_id=AK&secret_access_key=SK&session_token=ST",
        )
        .unwrap();
        assert_eq!(s3t.base, "https://s3tables.us-west-2.amazonaws.com/iceberg");
        assert_eq!(s3t.auth_mode.as_deref(), Some("sigv4"));
        assert_eq!(s3t.signing_name.as_deref(), Some("s3tables"));
        assert_eq!(s3t.region, "us-west-2");
        assert_eq!(s3t.signing_region.as_deref(), Some("us-west-2"));
        assert_eq!(s3t.namespace, vec!["analytics"]);
        assert!(s3t.vended_credentials);

        let glue = parse_iceberg_url_parts(
            "iceberg://glue.eu-west-1.amazonaws.com/sales\
             ?warehouse=123456789012&access_key_id=AK&secret_access_key=SK",
        )
        .unwrap();
        assert_eq!(glue.base, "https://glue.eu-west-1.amazonaws.com/iceberg");
        assert_eq!(glue.auth_mode.as_deref(), Some("sigv4"));
        assert_eq!(glue.signing_name.as_deref(), Some("glue"));
        assert_eq!(glue.region, "eu-west-1");
        assert!(glue.vended_credentials);

        let bl = parse_iceberg_url_parts(
            "iceberg://biglake.googleapis.com/org/analytics\
             ?warehouse=gs%3A%2F%2Fmy-lake&token=tok123&project=my-gcp-proj",
        )
        .unwrap();
        assert_eq!(
            bl.base,
            "https://biglake.googleapis.com/iceberg/v1/restcatalog"
        );
        assert_eq!(bl.auth_mode.as_deref(), Some("bearer"));
        assert_eq!(bl.namespace, vec!["org", "analytics"]);
        assert_eq!(bl.gcp_project.as_deref(), Some("my-gcp-proj"));
        assert!(bl.vended_credentials);
        if std::env::var("AWS_ACCESS_KEY_ID").is_err() {
            assert!(bl.creds.is_none());
        }

        // Longest storage-credentials prefix wins over table-level config.
        let v = VendedConfig {
            config: HashMap::from([
                ("s3.access-key-id".into(), "BASE_AK".into()),
                ("client.region".into(), "us-east-1".into()),
            ]),
            storage_credentials: vec![
                StorageCredential {
                    prefix: "s3://bucket".into(),
                    config: HashMap::from([("s3.access-key-id".into(), "SHORT_AK".into())]),
                },
                StorageCredential {
                    prefix: "s3://bucket/wh/orders".into(),
                    config: HashMap::from([
                        ("s3.access-key-id".into(), "LONG_AK".into()),
                        ("s3.session-token".into(), "LONG_TOK".into()),
                    ]),
                },
            ],
        };
        let merged = v.merged_for("s3://bucket/wh/orders");
        assert_eq!(merged.get("s3.access-key-id").map(String::as_str), Some("LONG_AK"));
        assert_eq!(merged.get("s3.session-token").map(String::as_str), Some("LONG_TOK"));
        assert_eq!(merged.get("client.region").map(String::as_str), Some("us-east-1"));
    }

    #[test]
    fn delivered_types_map_to_iceberg() {
        assert_eq!(
            ice_type(&Delivered::Int {
                bytes: 8,
                unsigned: false
            }),
            IceType::Primitive(PrimitiveType::Long)
        );
        assert_eq!(
            ice_type(&Delivered::DateTime { utc: true }),
            IceType::Primitive(PrimitiveType::Timestamptz)
        );
        assert_eq!(
            ice_type(&Delivered::Decimal { p: 0, s: 0 }),
            IceType::Primitive(PrimitiveType::Decimal {
                precision: 38,
                scale: 0
            })
        );
        assert_eq!(
            ice_type(&Delivered::Uuid),
            IceType::Primitive(PrimitiveType::String)
        );
    }

    #[test]
    fn wal_oids_deliver_like_the_bootstrap() {
        // Must agree with delivered_of_udt in source/postgres.rs — the
        // bootstrap's full load built the table's schema from it.
        assert_eq!(
            oid_delivered(20),
            Some(Delivered::Int {
                bytes: 8,
                unsigned: false
            })
        );
        assert_eq!(
            oid_delivered(21),
            Some(Delivered::Int {
                bytes: 2,
                unsigned: false
            })
        );
        assert_eq!(oid_delivered(1184), Some(Delivered::DateTime { utc: true }));
        assert_eq!(
            oid_delivered(1114),
            Some(Delivered::DateTime { utc: false })
        );
        assert_eq!(oid_delivered(2950), Some(Delivered::Uuid));
        assert_eq!(oid_delivered(1042), Some(Delivered::Text));
        assert_eq!(oid_delivered(3802), Some(Delivered::Json));
        assert_eq!(oid_delivered(17), Some(Delivered::Bytes));
        assert_eq!(oid_delivered(869), None); // inet — the bootstrap's lane gate refuses it
        assert_eq!(oid_delivered(NUMERIC_OID), None); // numeric defers to the table's decimal
    }

    #[test]
    fn delete_parquet_is_a_readable_file() {
        let d = Delivered::Int {
            bytes: 8,
            unsigned: false,
        };
        let bytes = write_delete_parquet(&["id"], &[&d], &[1], &[DeleteCol::Int(vec![1, 2, 3])])
            .unwrap();
        // PAR1 magic at both ends — a structurally complete file.
        assert_eq!(&bytes[..4], b"PAR1");
        assert_eq!(&bytes[bytes.len() - 4..], b"PAR1");
    }

    fn key_col_schema(
        bytes: Vec<u8>,
    ) -> (
        parquet::basic::Type,
        i32,
        Option<parquet::basic::LogicalType>,
    ) {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let col = reader.metadata().file_metadata().schema_descr().column(0);
        (
            col.physical_type(),
            col.self_type().get_basic_info().id(),
            col.logical_type(),
        )
    }

    /// T5. The delete file and the streamed key companion share one schema
    /// spelling (`parquet_field`), so the field id, physical type and logical
    /// type are the data column's own. 0.56.0 had two spellings; the RED
    /// control drops `with_id` from the shared one and both lose the id.
    #[test]
    fn delete_file_schema_is_the_data_columns_own() {
        use parquet::basic::{LogicalType, Type as PhysicalType};
        let uuid = "0f14d0ab-9605-4a62-a9e4-5ed26688389b".to_string();
        let bytes = write_delete_parquet(
            &["id"],
            &[&Delivered::Uuid],
            &[7],
            &[DeleteCol::Text(vec![uuid])],
        )
        .unwrap();
        assert_eq!(
            key_col_schema(bytes),
            (PhysicalType::BYTE_ARRAY, 7, Some(LogicalType::String))
        );

        // The bulk merge lane's companion: id from the table's own field ids.
        let mut enc = ParquetEncoder::new_ext(
            vec!["id".into()],
            vec![Delivered::Uuid],
            None,
            Some(vec![7]),
            Some(vec![0]),
            RowGroup::Mib24,
            crate::wire::bqparquet::ParquetLane::Iceberg,
        )
        .unwrap();
        let mut stream = b"PGCOPY\n\xff\r\n\0".to_vec();
        stream.extend_from_slice(&[0u8; 8]);
        stream.extend_from_slice(&1i16.to_be_bytes());
        stream.extend_from_slice(&16i32.to_be_bytes());
        stream.extend_from_slice(&(0..16).map(|i| i as u8).collect::<Vec<u8>>());
        stream.extend_from_slice(&(-1i16).to_be_bytes());
        enc.push(&stream).unwrap();
        assert_eq!(enc.finish_file().unwrap(), Some(1));
        let key_bytes = enc.key_file.as_ref().unwrap().out.0.lock().unwrap().clone();
        assert_eq!(
            key_col_schema(key_bytes),
            (PhysicalType::BYTE_ARRAY, 7, Some(LogicalType::String))
        );
    }

    fn done(path: &str, rows: u64, delete: bool) -> FileDone {
        FileDone {
            path: format!("s3://lake/{path}"),
            key: path.to_string(),
            rows,
            bytes: rows * 10,
            wm: None,
            tie: (0, 0),
            delete: delete.then(|| DeleteDone {
                path: format!("s3://lake/{path}-deletes.parquet"),
                key: format!("{path}-deletes.parquet"),
                rows,
                bytes: rows,
            }),
            stats: Vec::new(),
        }
    }

    /// T6. I6: a merge commits one equality-delete file per data file, with
    /// the same record count and the table's field id; a missing companion or
    /// a mismatched row count refuses BEFORE the catalog commit.
    #[test]
    fn delete_data_files_is_one_per_data_file() {
        let files = vec![
            done("d0", 3, true),
            done("d1", 4, true),
            done("d2", 5, true),
        ];
        let dfs = delete_data_files(&files, Mode::Merge, &[7], &Struct::empty()).unwrap();
        assert_eq!(dfs.len(), 3);
        for (df, f) in dfs.iter().zip(&files) {
            assert_eq!(df.content_type(), DataContentType::EqualityDeletes);
            assert_eq!(df.record_count(), f.rows);
            assert_eq!(df.file_size_in_bytes(), f.delete.as_ref().unwrap().bytes);
            assert_eq!(df.file_path(), f.delete.as_ref().unwrap().path);
            assert_eq!(df.equality_ids(), Some(vec![7]));
        }
        // A data file without its companion cannot commit.
        let missing = vec![done("d0", 3, true), done("d1", 4, false)];
        assert!(delete_data_files(&missing, Mode::Merge, &[7], &Struct::empty()).is_err());
        // ...and neither can a record-count mismatch.
        let mut bad = vec![done("d0", 3, true)];
        bad[0].delete.as_mut().unwrap().rows = 2;
        assert!(delete_data_files(&bad, Mode::Merge, &[7], &Struct::empty()).is_err());
        // Merge without a key id is a prepare bug, not an empty commit.
        assert!(delete_data_files(&files, Mode::Merge, &[], &Struct::empty()).is_err());
        // Replace/append carry no delete files.
        let replaced = vec![done("d0", 3, false)];
        assert!(
            delete_data_files(&replaced, Mode::Replace, &[], &Struct::empty())
                .unwrap()
                .is_empty()
        );
        assert!(delete_data_files(&files, Mode::Replace, &[], &Struct::empty()).is_err());
    }

    #[test]
    fn ice_field_delivered_bijective_with_ice_type_and_rows_prop_contract() {
        let cases = [
            Delivered::Bool,
            Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            Delivered::Float32,
            Delivered::Float64,
            Delivered::Decimal { p: 18, s: 4 },
            Delivered::Decimal { p: 38, s: 18 },
            Delivered::Date,
            Delivered::DateTime { utc: false },
            Delivered::DateTime { utc: true },
            Delivered::Text,
            Delivered::Bytes,
        ];
        for d in cases {
            let it = ice_type(&d);
            let back = ice_field_delivered("c", &it).unwrap();
            assert_eq!(ice_type(&back), it, "roundtrip for {d:?}");
        }
        // `rows_prop_for` MUST start with `apitap.watermark` so state clears
        // and replace property sweeps remove it automatically.
        let rp = rows_prop_for("server-identity:mysnap-meta:src1");
        assert!(rp.starts_with("apitap.watermark-rows."), "rp={rp}");
    }

    // ========================================================================
    // Mock-server E2E tests: AWS S3 Tables, AWS Glue REST, GCP BigLake (gs://)
    // ========================================================================

    #[derive(Clone)]
    struct MockReq {
        method: String,
        target: String,
        headers: HashMap<String, String>,
        body: Vec<u8>,
    }

    async fn read_http_req(stream: &mut tokio::net::TcpStream) -> Option<MockReq> {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        let mut tmp = [0u8; 8192];
        let header_end = loop {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = std::str::from_utf8(&buf[..header_end - 4]).ok()?;
        let mut lines = head.split("\r\n");
        let first = lines.next()?;
        let mut parts = first.split_whitespace();
        let method = parts.next()?.to_string();
        let target = parts.next()?.to_string();
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
            }
        }
        let content_len: usize = headers
            .get("content-length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);
        let mut body = buf[header_end..].to_vec();
        while body.len() < content_len {
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(content_len);
        Some(MockReq {
            method,
            target,
            headers,
            body,
        })
    }

    async fn write_http_resp(
        stream: &mut tokio::net::TcpStream,
        status: &str,
        extra_headers: &[(&str, &str)],
        body: &[u8],
    ) {
        use tokio::io::AsyncWriteExt;
        let mut resp = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n", body.len());
        for (k, v) in extra_headers {
            resp.push_str(&format!("{k}: {v}\r\n"));
        }
        resp.push_str("\r\n");
        let _ = stream.write_all(resp.as_bytes()).await;
        let _ = stream.write_all(body).await;
    }

    fn pgcopy_int_text_rows(rows: &[(i64, &str)]) -> Vec<u8> {
        let mut out = b"PGCOPY\n\xff\r\n\0".to_vec();
        out.extend_from_slice(&[0u8; 8]);
        for (id, name) in rows {
            out.extend_from_slice(&2i16.to_be_bytes());
            out.extend_from_slice(&8i32.to_be_bytes());
            out.extend_from_slice(&id.to_be_bytes());
            out.extend_from_slice(&(name.len() as i32).to_be_bytes());
            out.extend_from_slice(name.as_bytes());
        }
        out.extend_from_slice(&(-1i16).to_be_bytes());
        out
    }

    fn make_table_metadata_json(location: &str, uuid_str: &str, snapshots: &[serde_json::Value], current_snap: Option<i64>, props: &HashMap<String, String>) -> serde_json::Value {
        let mut refs = serde_json::Map::new();
        if let Some(sid) = current_snap {
            refs.insert(
                "main".into(),
                serde_json::json!({"snapshot-id": sid, "type": "branch"}),
            );
        }
        let mut obj = serde_json::json!({
            "format-version": 2,
            "table-uuid": uuid_str,
            "location": location,
            "last-sequence-number": snapshots.len() as i64,
            "last-updated-ms": 1700000000000i64,
            "last-column-id": 2,
            "current-schema-id": 0,
            "schemas": [{
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {"id": 1, "name": "id", "required": false, "type": "long"},
                    {"id": 2, "name": "name", "required": false, "type": "string"}
                ]
            }],
            "default-spec-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "last-partition-id": 999,
            "default-sort-order-id": 0,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "properties": props,
            "snapshots": snapshots,
            "refs": refs
        });
        if let Some(sid) = current_snap {
            obj["current-snapshot-id"] = serde_json::json!(sid);
        }
        obj
    }

    fn apply_mock_commit(
        state: &mut (Vec<serde_json::Value>, Option<i64>, HashMap<String, String>),
        body: &[u8],
    ) {
        let v: serde_json::Value = serde_json::from_slice(body).unwrap();
        for upd in v["updates"].as_array().unwrap() {
            match upd["action"].as_str().unwrap_or("") {
                "add-snapshot" => {
                    state.0.push(upd["snapshot"].clone());
                }
                "set-snapshot-ref" => {
                    state.1 = upd["snapshot-id"].as_i64();
                }
                "set-properties" => {
                    if let Some(map) = upd["updates"].as_object() {
                        for (k, val) in map {
                            if let Some(s) = val.as_str() {
                                state.2.insert(k.clone(), s.to_string());
                            }
                        }
                    }
                }
                "remove-properties" => {
                    if let Some(arr) = upd["removals"].as_array() {
                        for k in arr {
                            if let Some(s) = k.as_str() {
                                state.2.remove(s);
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }

    fn run_iceberg_test_under_pe_guard<F: std::future::Future<Output = ()>>(fut: F) {
        let _pe_guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut);
    }

    #[test]
    fn mock_aws_s3tables_and_glue_sigv4_vended_creds_e2e() {
        run_iceberg_test_under_pe_guard(mock_aws_s3tables_and_glue_sigv4_vended_creds_e2e_inner());
    }
    async fn mock_aws_s3tables_and_glue_sigv4_vended_creds_e2e_inner() {
        use crate::plan::{ColumnPlan, LaneCol, TablePlan};
        use crate::sink::{Loader, Sink};

        for (signing_name, prefix_val, warehouse_val, loc_val, deny_s3_delete) in [
            (
                "s3tables",
                "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Fmy-tables",
                "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Fmy-tables",
                "s3://63a8e430-uuid--table-s3/wh/orders",
                true,
            ),
            (
                "glue",
                "",
                "123456789012%3As3tablescatalog%2Fmy-tables",
                "s3://63a8e430-uuid--table-s3/wh/orders",
                true,
            ),
            (
                "glue",
                "",
                "123456789012",
                "s3://vended-bkt/wh/orders",
                false,
            ),
        ] {
            let cat_creds = AwsCreds {
                access_key_id: "CAT_AKID".into(),
                secret_access_key: "CAT_SECRET".into(),
                session_token: Some("CAT_SESS".into()),
            };
            // Mock S3 server: captures every auth header & stores objects in memory.
            // On S3-Tables-managed legs (`deny_s3_delete = true`), reproduces real
            // Amazon S3 Tables behavior: `s3:DeleteObject` returns `403 AccessDenied`.
            let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let s3_port = s3_listener.local_addr().unwrap().port();
            let s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
            let s3_auths: Arc<Mutex<Vec<(String, Option<String>)>>> = Arc::new(Mutex::new(Vec::new()));
            let s3_delete_calls = Arc::new(AtomicU64::new(0));
            let s3_objs_srv = s3_objs.clone();
            let s3_auths_srv = s3_auths.clone();
            let s3_del_srv = s3_delete_calls.clone();
            let s3_task = tokio::spawn(async move {
                while let Ok((mut sock, _)) = s3_listener.accept().await {
                    let objs = s3_objs_srv.clone();
                    let auths = s3_auths_srv.clone();
                    let del_calls = s3_del_srv.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else {
                            return;
                        };
                        auths.lock().unwrap().push((
                            req.headers.get("authorization").cloned().unwrap_or_default(),
                            req.headers.get("x-amz-security-token").cloned(),
                        ));
                        let (path, query) = req
                            .target
                            .split_once('?')
                            .unwrap_or((req.target.as_str(), ""));
                        let key = path.trim_start_matches('/');
                        match req.method.as_str() {
                            "GET" if query.contains("list-type=2") => {
                                let prefix = query
                                    .split('&')
                                    .find_map(|p| p.strip_prefix("prefix="))
                                    .and_then(|v| dec(v).ok())
                                    .unwrap_or_default();
                                let bkt = key.trim_end_matches('/');
                                let full_prefix = format!("{bkt}/{prefix}");
                                let keys: Vec<String> = objs
                                    .lock()
                                    .unwrap()
                                    .keys()
                                    .filter(|k| k.starts_with(&full_prefix))
                                    .map(|k| k.strip_prefix(&format!("{bkt}/")).unwrap_or(k).to_string())
                                    .collect();
                                let mut xml = String::from(
                                    "<ListBucketResult><IsTruncated>false</IsTruncated>",
                                );
                                for k in keys {
                                    xml.push_str(&format!("<Contents><Key>{k}</Key></Contents>"));
                                }
                                xml.push_str("</ListBucketResult>");
                                write_http_resp(&mut sock, "200 OK", &[], xml.as_bytes()).await;
                            }
                            "GET" => {
                                let found = objs.lock().unwrap().get(key).cloned();
                                if let Some(data) = found {
                                    if let Some(rng) = req.headers.get("range") {
                                        let span = rng.strip_prefix("bytes=").unwrap();
                                        let (a, b) = span.split_once('-').unwrap();
                                        let start: usize = a.parse().unwrap();
                                        let end: usize = b.parse().unwrap();
                                        let slice = &data[start..=end.min(data.len() - 1)];
                                        write_http_resp(&mut sock, "206 Partial Content", &[], slice).await;
                                    } else {
                                        write_http_resp(&mut sock, "200 OK", &[], &data).await;
                                    }
                                } else {
                                    write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                                }
                            }
                            "PUT" => {
                                objs.lock().unwrap().insert(key.to_string(), req.body);
                                write_http_resp(
                                    &mut sock,
                                    "200 OK",
                                    &[("ETag", "\"mock-etag\"")],
                                    b"",
                                )
                                .await;
                            }
                            "DELETE" => {
                                del_calls.fetch_add(1, Ordering::SeqCst);
                                if deny_s3_delete {
                                    write_http_resp(
                                        &mut sock,
                                        "403 Forbidden",
                                        &[],
                                        b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>",
                                    )
                                    .await;
                                } else {
                                    objs.lock().unwrap().remove(key);
                                    write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                                }
                            }
                            _ => write_http_resp(&mut sock, "405 Method Not Allowed", &[], b"").await,
                        }
                    });
                }
            });

            // Mock AWS Iceberg REST Catalog server: cryptographically verifies SigV4 on every call!
            let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let cat_port = cat_listener.local_addr().unwrap().port();
            let table_state = Arc::new(Mutex::new((
                false, // exists
                Vec::<serde_json::Value>::new(),
                None::<i64>,
                HashMap::<String, String>::new(),
            )));
            let cat_sig_ok = Arc::new(AtomicU64::new(0));
            let cat_delegation_seen = Arc::new(AtomicU64::new(0));
            let ts_srv = table_state.clone();
            let sig_ok_srv = cat_sig_ok.clone();
            let del_srv = cat_delegation_seen.clone();
            let cat_creds_srv = cat_creds.clone();
            let svc_owned = signing_name.to_string();
            let pref_owned = prefix_val.to_string();
            let loc_owned = loc_val.to_string();
            let cat_task = tokio::spawn(async move {
                let uuid = "11111111-2222-3333-4444-555555555555";
                let loc = loc_owned;
                let s3_ep = format!("http://127.0.0.1:{s3_port}");
                while let Ok((mut sock, _)) = cat_listener.accept().await {
                    let ts = ts_srv.clone();
                    let sig_ok = sig_ok_srv.clone();
                    let del = del_srv.clone();
                    let creds = cat_creds_srv.clone();
                    let svc = svc_owned.clone();
                    let pref = pref_owned.clone();
                    let loc = loc.clone();
                    let s3_ep = s3_ep.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else {
                            return;
                        };
                        let (path, raw_q) = req
                            .target
                            .split_once('?')
                            .unwrap_or((req.target.as_str(), ""));
                        // Cryptographically verify SigV4 header against expected signature!
                        let amz_date = req.headers.get("x-amz-date").cloned().unwrap_or_default();
                        let host = req.headers.get("host").cloned().unwrap_or_default();
                        let body_hash = payload_hash(&req.body);
                        assert_eq!(
                            req.headers.get("x-amz-content-sha256").map(String::as_str),
                            Some(body_hash.as_str()),
                            "x-amz-content-sha256 mismatch on {} {}",
                            req.method,
                            req.target
                        );
                        let mut qpairs = Vec::new();
                        for pair in raw_q.split('&').filter(|p| !p.is_empty()) {
                            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                            qpairs.push((dec(k).unwrap(), dec(v).unwrap()));
                        }
                        let expected = sigv4_headers_for_service(
                            &creds,
                            &svc,
                            &req.method,
                            &host,
                            &sigv4_canonical_uri(path, &svc),
                            &qpairs,
                            "us-west-2",
                            &amz_date,
                            &body_hash,
                            &[],
                        );
                        assert_eq!(
                            req.headers.get("authorization").map(String::as_str),
                            Some(expected[0].1.as_str()),
                            "SigV4 mismatch on {} {} (service={})",
                            req.method,
                            req.target,
                            svc
                        );
                        sig_ok.fetch_add(1, Ordering::SeqCst);

                        if req.method == "GET" && path.ends_with("/v1/config") {
                            let body = serde_json::json!({
                                "overrides": {"prefix": pref},
                                "defaults": {}
                            })
                            .to_string();
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], body.as_bytes()).await;
                        } else if req.method == "GET" && path.ends_with("/namespaces/analytics") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"namespace\":[\"analytics\"]}").await;
                        } else if req.method == "GET" && path.ends_with("/tables/orders") {
                            if req.headers.get("x-iceberg-access-delegation").map(String::as_str) == Some("vended-credentials") {
                                del.fetch_add(1, Ordering::SeqCst);
                            }
                            let resp_opt = {
                                let st = ts.lock().unwrap();
                                if !st.0 {
                                    None
                                } else {
                                    Some(
                                        serde_json::json!({
                                            "metadata": make_table_metadata_json(&loc, uuid, &st.1, st.2, &st.3),
                                            "config": {"s3.endpoint": s3_ep},
                                            "storage-credentials": [{
                                                "prefix": loc,
                                                "config": {
                                                    "s3.access-key-id": "VEND_AKID",
                                                    "s3.secret-access-key": "VEND_SECRET",
                                                    "s3.session-token": "VEND_SESS",
                                                    "client.region": "eu-central-1"
                                                }
                                            }]
                                        })
                                        .to_string(),
                                    )
                                }
                            };
                            if let Some(resp) = resp_opt {
                                write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                            } else {
                                write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                            }
                        } else if req.method == "POST" && path.ends_with("/tables") {
                            if req.headers.get("x-iceberg-access-delegation").map(String::as_str) == Some("vended-credentials") {
                                del.fetch_add(1, Ordering::SeqCst);
                            }
                            let resp = {
                                let mut st = ts.lock().unwrap();
                                st.0 = true;
                                serde_json::json!({
                                    "metadata": make_table_metadata_json(&loc, uuid, &st.1, st.2, &st.3),
                                    "config": {
                                        "s3.endpoint": s3_ep,
                                        "s3.access-key-id": "VEND_AKID",
                                        "s3.secret-access-key": "VEND_SECRET",
                                        "s3.session-token": "VEND_SESS",
                                        "client.region": "eu-central-1"
                                    }
                                })
                                .to_string()
                            };
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                        } else if req.method == "POST" && path.ends_with("/tables/orders") {
                            let resp = {
                                let mut st = ts.lock().unwrap();
                                let mut inner = (st.1.clone(), st.2, st.3.clone());
                                apply_mock_commit(&mut inner, &req.body);
                                st.1 = inner.0;
                                st.2 = inner.1;
                                st.3 = inner.2;
                                serde_json::json!({
                                    "metadata": make_table_metadata_json(&loc, uuid, &st.1, st.2, &st.3)
                                })
                                .to_string()
                            };
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                        }
                    });
                }
            });

            let url = format!(
                "iceberg://127.0.0.1:{cat_port}/analytics\
                 ?base=iceberg&warehouse={warehouse_val}\
                 &auth=sigv4&signing_name={signing_name}&signing_region=us-west-2\
                 &access_key_id=CAT_AKID&secret_access_key=CAT_SECRET&session_token=CAT_SESS"
            );
            let conn = IcebergConn::parse(&url).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
            let shape = crate::pipeline::PipeShape {
                chunk: 64 << 10,
                row_group: RowGroup::Mib8,
                pipes: 1,
            };
            let mut sink = IcebergSink::bind(conn.clone(), "orders", shape, &run).unwrap();
            let mut plan = TablePlan {
                engine: "postgres",
                cols: vec![
                    ColumnPlan {
                        name: "id".into(),
                        nullable: false,
                        int_pk: true,
                        native_ddl: None,
                        udt: "int8".into(),
                        precision: None,
                        scale: None,
                        base: None,
                    },
                    ColumnPlan {
                        name: "name".into(),
                        nullable: true,
                        int_pk: false,
                        native_ddl: None,
                        udt: "text".into(),
                        precision: None,
                        scale: None,
                        base: None,
                    },
                ],
                pk_cols: vec!["id".into()],
                cursor: Some("id".into()),
                cursor_col: None,
                pg_rel: None,
            };
            let lane = Lane {
                format: WireFormat::PgCopyBinary,
                cols: vec![
                    LaneCol {
                        delivered: Delivered::Int {
                            bytes: 8,
                            unsigned: false,
                        },
                        select: "\"id\"".into(),
                    },
                    LaneCol {
                        delivered: Delivered::Text,
                        select: "\"name\"".into(),
                    },
                ],
                raw_frames: false,
                push_where: None,
            };
            sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
            let mut loader = sink.loader().await.unwrap();
            loader
                .send(pgcopy_int_text_rows(&[(1, "alpha"), (2, "beta")]))
                .await
                .unwrap();
            assert_eq!(loader.finish().await.unwrap(), 2);
            sink.finalize(2, Mode::Replace).await.unwrap();

            // Run 2 (Append), Run 3 (0-row idle Append -> exercises drop_object RemoveProperties),
            // and Run 4 (Merge) MUST all succeed cleanly with zero leftover claim markers!
            let run2 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let mut sink2 = IcebergSink::bind(conn.clone(), "orders", shape, &run2).unwrap();
            let ds2 = sink2
                .dest_state(&mut plan, Mode::Append, "id", "src1")
                .await
                .unwrap();
            assert!(ds2.exists && ds2.watermark.as_deref() == Some("2"));
            sink2.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            let mut l2 = sink2.loader().await.unwrap();
            l2.send(pgcopy_int_text_rows(&[(3, "gamma")])).await.unwrap();
            assert_eq!(l2.finish().await.unwrap(), 1);
            sink2.finalize(1, Mode::Append).await.unwrap();

            // Run 3: 0-row idle append (commit_inner doesn't run -> release() drops claim property!)
            let run3 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let mut sink3 = IcebergSink::bind(conn.clone(), "orders", shape, &run3).unwrap();
            let ds3 = sink3
                .dest_state(&mut plan, Mode::Append, "id", "src1")
                .await
                .unwrap();
            assert_eq!(ds3.watermark.as_deref(), Some("3"));
            sink3.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            sink3.finalize(0, Mode::Append).await.unwrap();

            // Run 4: Merge (exercises equality-delete + atomic claim cleanup on merge commit)
            let run4 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let mut sink4 = IcebergSink::bind(conn.clone(), "orders", shape, &run4).unwrap();
            let ds4 = sink4
                .dest_state(&mut plan, Mode::Merge, "id", "src1")
                .await
                .unwrap();
            assert_eq!(ds4.watermark.as_deref(), Some("3"));
            sink4.prepare(&plan, &lane, false, Mode::Merge).await.unwrap();
            let mut l4 = sink4.loader().await.unwrap();
            l4.send(pgcopy_int_text_rows(&[(3, "gamma2"), (4, "delta")])).await.unwrap();
            assert_eq!(l4.finish().await.unwrap(), 2);
            sink4.finalize(2, Mode::Merge).await.unwrap();

            // Assertions:
            // 1. Every catalog call passed cryptographic SigV4 verification.
            assert!(cat_sig_ok.load(Ordering::SeqCst) >= 5);
            // 2. X-Iceberg-Access-Delegation: vended-credentials was sent on load/create.
            assert!(cat_delegation_seen.load(Ordering::SeqCst) >= 2);
            // 3. Every S3 call used VENDED creds + VENDED session token + eu-central-1, NEVER CAT_AKID!
            let auths = s3_auths.lock().unwrap();
            assert!(!auths.is_empty());
            for (auth_hdr, tok) in auths.iter() {
                assert!(
                    auth_hdr.contains("Credential=VEND_AKID/") && auth_hdr.contains("/eu-central-1/s3/aws4_request"),
                    "expected vended S3 creds & region, got: {auth_hdr}"
                );
                assert_eq!(tok.as_deref(), Some("VEND_SESS"));
            }
            // 4. On S3-Tables-managed legs, ZERO s3:DeleteObject calls were ever sent,
            //    ZERO metadata/apitap-runs/ S3 objects were written, and ZERO apitap.run.*
            //    properties remain in table metadata.
            if deny_s3_delete {
                assert_eq!(
                    s3_delete_calls.load(Ordering::SeqCst),
                    0,
                    "S3 Tables leg must never call s3:DeleteObject"
                );
                assert!(
                    !s3_objs.lock().unwrap().keys().any(|k| k.contains("apitap-runs/")),
                    "S3 Tables leg must not place claim markers in S3"
                );
            }
            {
                let st = table_state.lock().unwrap();
                assert_eq!(st.1.len(), 3, "expected 3 snapshots (replace, append, merge)");
                assert!(
                    !st.3.keys().any(|k| k.starts_with("apitap.run.")),
                    "leftover apitap.run.* properties: {:?}",
                    st.3
                );
            }
            assert!(s3_objs.lock().unwrap().keys().any(|k| k.ends_with(".parquet")));

            cat_task.abort();
            s3_task.abort();
        }
    }

    #[test]
    fn mock_gcp_biglake_gcs_vended_token_and_resumable_e2e() {
        run_iceberg_test_under_pe_guard(mock_gcp_biglake_gcs_vended_token_and_resumable_e2e_inner());
    }
    async fn mock_gcp_biglake_gcs_vended_token_and_resumable_e2e_inner() {
        use crate::plan::{ColumnPlan, LaneCol, TablePlan};
        use crate::sink::{Loader, Sink};

        // Mock GCS server: enforces vended bearer token, 256 KiB resumable chunk alignment,
        // range GET for parquet footer watermark bootstrap, list & delete.
        let gcs_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gcs_port = gcs_listener.local_addr().unwrap().port();
        let gcs_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let gcs_sessions: Arc<Mutex<HashMap<String, (String, Vec<u8>)>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let gcs_resumable_chunks = Arc::new(AtomicU64::new(0));
        let gcs_range_gets = Arc::new(AtomicU64::new(0));
        let objs_srv = gcs_objs.clone();
        let sess_srv = gcs_sessions.clone();
        let chunks_srv = gcs_resumable_chunks.clone();
        let rgets_srv = gcs_range_gets.clone();
        let gcs_task = tokio::spawn(async move {
            let next_sess = Arc::new(AtomicU64::new(1));
            while let Ok((mut sock, _)) = gcs_listener.accept().await {
                let objs = objs_srv.clone();
                let sess = sess_srv.clone();
                let chunks = chunks_srv.clone();
                let rgets = rgets_srv.clone();
                let ns = next_sess.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, raw_q) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    if req.method == "PUT" && path.starts_with("/upload/session/") {
                        let sid = path.trim_start_matches("/upload/session/");
                        let cr = req.headers.get("content-range").cloned().unwrap_or_default();
                        let range_part = cr.strip_prefix("bytes ").unwrap();
                        let (span, total_str) = range_part.split_once('/').unwrap();
                        let outcome: std::result::Result<(String, Vec<u8>), String> = {
                            let mut s = sess.lock().unwrap();
                            let (obj_name, buf) = s.get_mut(sid).unwrap();
                            if span != "*" {
                                let (start_s, end_s) = span.split_once('-').unwrap();
                                let start: usize = start_s.parse().unwrap();
                                let end: usize = end_s.parse().unwrap();
                                assert_eq!(start, buf.len(), "resumable offset mismatch");
                                assert_eq!(end - start + 1, req.body.len());
                                buf.extend_from_slice(&req.body);
                            }
                            chunks.fetch_add(1, Ordering::SeqCst);
                            if total_str == "*" {
                                // GCS requires every non-final chunk to be 256 KiB-aligned!
                                assert_eq!(req.body.len() % GCS_UPLOAD_ALIGN, 0, "non-final chunk must be 256 KiB aligned");
                                Err(format!("bytes=0-{}", buf.len() - 1))
                            } else {
                                let total: usize = total_str.parse().unwrap();
                                assert_eq!(buf.len(), total);
                                let name = obj_name.clone();
                                let data = std::mem::take(buf);
                                s.remove(sid);
                                Ok((name, data))
                            }
                        };
                        match outcome {
                            Err(range_hdr) => {
                                write_http_resp(
                                    &mut sock,
                                    "308 Resume Incomplete",
                                    &[("Range", &range_hdr)],
                                    b"",
                                )
                                .await;
                            }
                            Ok((name, data)) => {
                                objs.lock().unwrap().insert(name, data);
                                write_http_resp(&mut sock, "200 OK", &[], b"{}").await;
                            }
                        }
                        return;
                    }
                    // Every non-session-PUT GCS call MUST carry the vended GCS bearer token!
                    assert_eq!(
                        req.headers.get("authorization").map(String::as_str),
                        Some("Bearer vended-gcs-tok"),
                        "GCS call missing vended token: {} {}",
                        req.method,
                        req.target
                    );
                    if req.method == "POST" && raw_q.contains("uploadType=media") {
                        let name = raw_q
                            .split('&')
                            .find_map(|p| p.strip_prefix("name="))
                            .and_then(|v| dec(v).ok())
                            .unwrap();
                        objs.lock().unwrap().insert(name, req.body);
                        write_http_resp(&mut sock, "200 OK", &[], b"{}").await;
                    } else if req.method == "POST" && raw_q.contains("uploadType=resumable") {
                        let name = raw_q
                            .split('&')
                            .find_map(|p| p.strip_prefix("name="))
                            .and_then(|v| dec(v).ok())
                            .unwrap();
                        let id = ns.fetch_add(1, Ordering::SeqCst);
                        sess.lock().unwrap().insert(id.to_string(), (name, Vec::new()));
                        let loc = format!("http://127.0.0.1:{gcs_port}/upload/session/{id}");
                        write_http_resp(&mut sock, "200 OK", &[("Location", &loc)], b"").await;
                    } else if req.method == "GET" && raw_q.contains("alt=media") {
                        let obj_enc = path.rsplit("/o/").next().unwrap();
                        let name = dec(obj_enc).unwrap();
                        let found = objs.lock().unwrap().get(&name).cloned();
                        if let Some(data) = found {
                            if let Some(rng) = req.headers.get("range") {
                                rgets.fetch_add(1, Ordering::SeqCst);
                                let span = rng.strip_prefix("bytes=").unwrap();
                                let (a, b) = span.split_once('-').unwrap();
                                let start: usize = a.parse().unwrap();
                                let end: usize = b.parse().unwrap();
                                let slice = &data[start..=end.min(data.len() - 1)];
                                write_http_resp(&mut sock, "206 Partial Content", &[], slice).await;
                            } else {
                                write_http_resp(&mut sock, "200 OK", &[], &data).await;
                            }
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    } else if req.method == "GET" && path.ends_with("/o") {
                        let prefix = raw_q
                            .split('&')
                            .find_map(|p| p.strip_prefix("prefix="))
                            .and_then(|v| dec(v).ok())
                            .unwrap_or_default();
                        let items: Vec<serde_json::Value> = objs
                            .lock()
                            .unwrap()
                            .keys()
                            .filter(|k| k.starts_with(&prefix))
                            .map(|k| serde_json::json!({"name": k}))
                            .collect();
                        let body = serde_json::json!({"items": items}).to_string();
                        write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], body.as_bytes()).await;
                    } else if req.method == "DELETE" {
                        let obj_enc = path.rsplit("/o/").next().unwrap();
                        let name = dec(obj_enc).unwrap();
                        objs.lock().unwrap().remove(&name);
                        write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                    }
                });
            }
        });

        // 1. Direct GcsMultipart unaligned chunking + 256 KiB alignment + Range GET verification.
        let gcs_conn = GcsConn::from_static_token(
            crate::http::client(),
            "my-lake".into(),
            "vended-gcs-tok".into(),
            Some(format!("http://127.0.0.1:{gcs_port}")),
        );
        let shared = crate::wire::bqparquet::SharedBuf::default();
        let mut gm = GcsMultipart::lazy("test/resumable.bin".into());
        let p1 = vec![0xAAu8; 300 * 1024]; // unaligned > 256 KiB
        let p2 = vec![0xBBu8; 300 * 1024]; // carries 44 KiB tail -> 344 KiB -> 256 KiB chunk + 88 KiB tail
        let tail = vec![0xCCu8; 100 * 1024]; // final chunk = 188 KiB
        gm.put_recycled(&gcs_conn, p1.clone(), &shared).await.unwrap();
        gm.put_recycled(&gcs_conn, p2.clone(), &shared).await.unwrap();
        let done = gm.complete(&gcs_conn, tail.clone()).await.unwrap();
        assert_eq!(done.bytes, (700 * 1024) as u64);
        assert_eq!(gcs_resumable_chunks.load(Ordering::SeqCst), 3);
        let got = gcs_conn.get_object("test/resumable.bin").await.unwrap();
        assert_eq!(got.len(), 700 * 1024);
        assert_eq!(&got[..300 * 1024], p1.as_slice());
        assert_eq!(&got[300 * 1024..600 * 1024], p2.as_slice());
        assert_eq!(&got[600 * 1024..], tail.as_slice());
        let ranged = gcs_conn.get_range("test/resumable.bin", (600 * 1024) as u64, 16).await.unwrap();
        assert_eq!(ranged, vec![0xCCu8; 16]);
        gcs_conn.delete("test/resumable.bin").await.unwrap();

        // 2. Full BigLake REST catalog + gs:// IcebergSink (Replace + Merge + CDC window).
        let bl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bl_port = bl_listener.local_addr().unwrap().port();
        let bl_state = Arc::new(Mutex::new((
            false,
            Vec::<serde_json::Value>::new(),
            None::<i64>,
            HashMap::<String, String>::new(),
        )));
        let bl_created_ns: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let bl_state_srv = bl_state.clone();
        let bl_ns_srv = bl_created_ns.clone();
        let bl_task = tokio::spawn(async move {
            let uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee";
            let loc = "gs://my-lake/org/analytics/orders";
            while let Ok((mut sock, _)) = bl_listener.accept().await {
                let st_arc = bl_state_srv.clone();
                let ns_arc = bl_ns_srv.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    // BigLake enforces Bearer token + x-goog-user-project on every REST call.
                    assert_eq!(
                        req.headers.get("authorization").map(String::as_str),
                        Some("Bearer cat-gcp-tok")
                    );
                    assert_eq!(
                        req.headers.get("x-goog-user-project").map(String::as_str),
                        Some("my-gcp-proj")
                    );
                    let (path, _) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    if req.method == "GET" && path == "/iceberg/v1/restcatalog/v1/config" {
                        let body = r#"{"overrides":{"prefix":"projects/my-gcp-proj/catalogs/my-lake"},"defaults":{}}"#;
                        write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], body.as_bytes()).await;
                    } else if req.method == "GET"
                        && path == "/iceberg/v1/restcatalog/v1/projects/my-gcp-proj/catalogs/my-lake/namespaces/org%1Fanalytics"
                    {
                        let has_ns = ns_arc
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|n| n == &vec!["org".to_string(), "analytics".to_string()]);
                        if has_ns {
                            write_http_resp(&mut sock, "200 OK", &[], b"{}").await;
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                        }
                    } else if req.method == "POST"
                        && path == "/iceberg/v1/restcatalog/v1/projects/my-gcp-proj/catalogs/my-lake/namespaces"
                    {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        let lvls: Vec<String> = v["namespace"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|x| x.as_str().unwrap().to_string())
                            .collect();
                        ns_arc.lock().unwrap().push(lvls);
                        write_http_resp(&mut sock, "200 OK", &[], b"{}").await;
                    } else if req.method == "GET"
                        && path == "/iceberg/v1/restcatalog/v1/projects/my-gcp-proj/catalogs/my-lake/namespaces/org%1Fanalytics/tables/orders"
                    {
                        assert_eq!(
                            req.headers.get("x-iceberg-access-delegation").map(String::as_str),
                            Some("vended-credentials")
                        );
                        let resp_opt = {
                            let st = st_arc.lock().unwrap();
                            if !st.0 {
                                None
                            } else {
                                Some(
                                    serde_json::json!({
                                        "metadata": make_table_metadata_json(loc, uuid, &st.1, st.2, &st.3),
                                        "config": {"gcs.oauth2.token": "vended-gcs-tok"}
                                    })
                                    .to_string(),
                                )
                            }
                        };
                        if let Some(resp) = resp_opt {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                        }
                    } else if req.method == "POST"
                        && path == "/iceberg/v1/restcatalog/v1/projects/my-gcp-proj/catalogs/my-lake/namespaces/org%1Fanalytics/tables"
                    {
                        assert_eq!(
                            req.headers.get("x-iceberg-access-delegation").map(String::as_str),
                            Some("vended-credentials")
                        );
                        let resp = {
                            let mut st = st_arc.lock().unwrap();
                            st.0 = true;
                            serde_json::json!({
                                "metadata": make_table_metadata_json(loc, uuid, &st.1, st.2, &st.3),
                                "config": {"gcs.oauth2.token": "vended-gcs-tok"}
                            })
                            .to_string()
                        };
                        write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                    } else if req.method == "POST"
                        && path == "/iceberg/v1/restcatalog/v1/projects/my-gcp-proj/catalogs/my-lake/namespaces/org%1Fanalytics/tables/orders"
                    {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        assert_eq!(
                            v["identifier"]["namespace"],
                            serde_json::json!(["org", "analytics"])
                        );
                        let resp = {
                            let mut st = st_arc.lock().unwrap();
                            let mut inner = (st.1.clone(), st.2, st.3.clone());
                            apply_mock_commit(&mut inner, &req.body);
                            st.1 = inner.0;
                            st.2 = inner.1;
                            st.3 = inner.2;
                            serde_json::json!({
                                "metadata": make_table_metadata_json(loc, uuid, &st.1, st.2, &st.3)
                            })
                            .to_string()
                        };
                        write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    }
                });
            }
        });

        let url = format!(
            "iceberg://127.0.0.1:{bl_port}/org/analytics\
             ?base=iceberg/v1/restcatalog&warehouse=gs%3A%2F%2Fmy-lake\
             &token=cat-gcp-tok&project=my-gcp-proj\
             &endpoint=http%3A%2F%2F127.0.0.1%3A{gcs_port}"
        );
        let conn = IcebergConn::parse(&url).await.unwrap();
        let mut plan = TablePlan {
            engine: "postgres",
            cols: vec![
                ColumnPlan {
                    name: "id".into(),
                    nullable: false,
                    int_pk: true,
                    native_ddl: None,
                    udt: "int8".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
                ColumnPlan {
                    name: "name".into(),
                    nullable: true,
                    int_pk: false,
                    native_ddl: None,
                    udt: "text".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
            ],
            pk_cols: vec!["id".into()],
            cursor: Some("id".into()),
            cursor_col: None,
            pg_rel: None,
        };
        let lane = Lane {
            format: WireFormat::PgCopyBinary,
            cols: vec![
                LaneCol {
                    delivered: Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    select: "\"id\"".into(),
                },
                LaneCol {
                    delivered: Delivered::Text,
                    select: "\"name\"".into(),
                },
            ],
            raw_frames: false,
            push_where: None,
        };
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };

        // Replace run creates multi-level namespace ["org"], ["org", "analytics"] and lands snapshot 1.
        let run1 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink1 = IcebergSink::bind(conn.clone(), "orders", shape, &run1).unwrap();
        sink1.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut l1 = sink1.loader().await.unwrap();
        l1.send(pgcopy_int_text_rows(&[(1, "one"), (2, "two")])).await.unwrap();
        assert_eq!(l1.finish().await.unwrap(), 2);
        sink1.finalize(2, Mode::Replace).await.unwrap();
        assert_eq!(
            *bl_created_ns.lock().unwrap(),
            vec![vec!["org".to_string()], vec!["org".to_string(), "analytics".to_string()]]
        );

        // Merge run bootstraps watermark via GCS Range GET on parquet footer, writes data + delete file, lands snapshot 2.
        let run2 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
        let mut sink2 = IcebergSink::bind(conn.clone(), "orders", shape, &run2).unwrap();
        let ds = sink2.dest_state(&mut plan, Mode::Merge, "id", "src1").await.unwrap();
        assert!(ds.exists);
        assert_eq!(ds.watermark.as_deref(), Some("2"));
        assert!(gcs_range_gets.load(Ordering::SeqCst) >= 2, "expected parquet footer range GET on GCS");
        sink2.prepare(&plan, &lane, false, Mode::Merge).await.unwrap();
        let mut l2 = sink2.loader().await.unwrap();
        l2.send(pgcopy_int_text_rows(&[(2, "two-updated"), (3, "three")])).await.unwrap();
        assert_eq!(l2.finish().await.unwrap(), 2);
        sink2.finalize(2, Mode::Merge).await.unwrap();
        assert_eq!(bl_state.lock().unwrap().1.len(), 2);

        // CDC commit over BigLake gs:// with vended GCS token lands snapshot 3!
        let loaded = cdc_load_table(&conn, "orders").await.unwrap().unwrap();
        let bound = cdc_bind_from_meta(
            &conn,
            "orders",
            loaded,
            &["id".into(), "name".into()],
            &[20, 25],
        )
        .unwrap();
        bound
            .cdc_commit(
                "src1",
                &[0],
                CdcWindow {
                    data: None,
                    delete_cols: vec![DeleteCol::Int(vec![1])],
                    truncate: false,
                    end_lsn: 42,
                },
                1,
                &[],
            )
            .await
            .unwrap();
        assert_eq!(bl_state.lock().unwrap().1.len(), 3);
        assert!(gcs_objs.lock().unwrap().keys().any(|k| k.ends_with("-deletes.parquet")));

        bl_task.abort();
        gcs_task.abort();
    }

    #[tokio::test]
    async fn load_table_retries_once_when_pooled_keepalive_closes_mid_request() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let accepts_srv = accepts.clone();
        let retry_had_sigv4 = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let retry_sigv4_srv = retry_had_sigv4.clone();

        let srv = tokio::spawn(async move {
            // Connection #1: serve GET /v1/config with keep-alive, then drop socket
            // as soon as the client sends request #2 on the pooled keep-alive socket.
            let (mut s1, _) = listener.accept().await.unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf = vec![0u8; 8192];
            let mut n = 0usize;
            while !buf[..n].windows(4).any(|w| w == b"\r\n\r\n") {
                let k = s1.read(&mut buf[n..]).await.unwrap();
                assert!(k > 0);
                n += k;
            }
            let body = r#"{"defaults":{},"overrides":{}}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
                body.len(),
                body
            );
            s1.write_all(resp.as_bytes()).await.unwrap();
            s1.flush().await.unwrap();

            // Wait for the client to start sending request #2 on the pooled socket,
            // then close immediately without responding (simulating AWS S3 Tables
            // closing an idle keep-alive socket mid-SendRequest).
            let mut b2 = [0u8; 64];
            let _ = s1.read(&mut b2).await;
            drop(s1);

            // Connection #2: retry on a fresh socket with fresh SigV4 auth -> 404.
            let (mut s2, _) = listener.accept().await.unwrap();
            accepts_srv.fetch_add(1, Ordering::SeqCst);
            let mut buf2 = vec![0u8; 8192];
            let mut n2 = 0usize;
            while !buf2[..n2].windows(4).any(|w| w == b"\r\n\r\n") {
                let k = s2.read(&mut buf2[n2..]).await.unwrap();
                assert!(k > 0);
                n2 += k;
            }
            let hdrs = String::from_utf8_lossy(&buf2[..n2]).to_ascii_lowercase();
            if hdrs.contains("authorization: aws4-hmac-sha256 ") {
                retry_sigv4_srv.store(true, Ordering::SeqCst);
            }
            let resp2 = "HTTP/1.1 404 Not Found\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}";
            s2.write_all(resp2.as_bytes()).await.unwrap();
            s2.flush().await.unwrap();
        });

        let url = format!(
            "iceberg://{addr}/ns?tls=false&auth=sigv4&signing_name=s3tables&region=ap-southeast-2&access_key_id=AKID&secret_access_key=SECRET"
        );
        let conn = IcebergConn::parse(&url).await.unwrap();
        let res = conn.load_table("orders").await.unwrap();
        assert!(res.is_none(), "expected 404 -> Ok(None)");
        assert_eq!(accepts.load(Ordering::SeqCst), 2, "must reconnect once on stale socket");
        assert!(
            retry_had_sigv4.load(Ordering::SeqCst),
            "retry request must carry freshly signed SigV4 authorization"
        );
        srv.abort();
    }

    #[tokio::test]
    async fn cdc_commit_harvests_updated_metadata_and_skips_next_window_load_table() {
        use crate::lease::{Fence as _, Watermark};
        use crate::logbased::dest_ice::IceStore;
        use std::sync::atomic::AtomicUsize;

        let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_port = s3_listener.local_addr().unwrap().port();
        let s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let s3_objs_srv = s3_objs.clone();
        let s3_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = s3_listener.accept().await else {
                    break;
                };
                let objs = s3_objs_srv.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let key = req
                        .target
                        .split('?')
                        .next()
                        .unwrap()
                        .trim_start_matches("/bkt/")
                        .to_string();
                    match req.method.as_str() {
                        "PUT" => {
                            objs.lock().unwrap().insert(key, req.body);
                            write_http_resp(&mut sock, "200 OK", &[("ETag", "\"ok\"")], b"").await;
                        }
                        "GET" => {
                            let found = objs.lock().unwrap().get(&key).cloned();
                            if let Some(data) = found {
                                write_http_resp(&mut sock, "200 OK", &[], &data).await;
                            } else {
                                write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                            }
                        }
                        _ => write_http_resp(&mut sock, "204 No Content", &[], b"").await,
                    }
                });
            }
        });

        let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cat_port = cat_listener.local_addr().unwrap().port();
        let table_gets = Arc::new(AtomicUsize::new(0));
        let table_gets_srv = table_gets.clone();
        let uuid_str = uuid::Uuid::new_v4().to_string();
        let loc = "s3://bkt/orders".to_string();
        let cat_state: Arc<Mutex<(Vec<serde_json::Value>, Option<i64>, HashMap<String, String>)>> =
            Arc::new(Mutex::new((Vec::new(), None, HashMap::new())));
        let cat_state_srv = cat_state.clone();
        let uuid_srv = uuid_str.clone();
        let loc_srv = loc.clone();
        let cat_task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = cat_listener.accept().await else {
                    break;
                };
                let gets = table_gets_srv.clone();
                let st = cat_state_srv.clone();
                let u = uuid_srv.clone();
                let l = loc_srv.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let path = req.target.split('?').next().unwrap();
                    if req.method == "GET" && path == "/v1/config" {
                        let body = r#"{"defaults":{},"overrides":{}}"#;
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            body.as_bytes(),
                        )
                        .await;
                    } else if req.method == "GET" && path == "/v1/namespaces/ns/tables/orders" {
                        gets.fetch_add(1, Ordering::SeqCst);
                        let resp = {
                            let s = st.lock().unwrap();
                            serde_json::json!({
                                "metadata": make_table_metadata_json(&l, &u, &s.0, s.1, &s.2)
                            })
                            .to_string()
                        };
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            resp.as_bytes(),
                        )
                        .await;
                    } else if req.method == "POST" && path == "/v1/namespaces/ns/tables/orders" {
                        let resp = {
                            let mut s = st.lock().unwrap();
                            apply_mock_commit(&mut s, &req.body);
                            serde_json::json!({
                                "metadata": make_table_metadata_json(&l, &u, &s.0, s.1, &s.2)
                            })
                            .to_string()
                        };
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            resp.as_bytes(),
                        )
                        .await;
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    }
                });
            }
        });

        let url = format!(
            "iceberg://127.0.0.1:{cat_port}/ns?tls=false&endpoint=http://127.0.0.1:{s3_port}&access_key_id=AK&secret_access_key=SK"
        );
        let store = IceStore::connect(&url).await.unwrap();
        let wal_cols = vec!["id".to_string(), "name".to_string()];
        let oids = vec![20u32, 25u32];

        // Window 1: loads table metadata once, commits snapshot 1.
        let mut u1 = store.open_unit(&["orders".into()], "tok1").await.unwrap();
        let b1 = u1.bind("orders", &wal_cols, &oids, &[]).await.unwrap();
        u1.stage(
            "orders",
            b1,
            vec![0],
            CdcWindow {
                data: None,
                delete_cols: vec![DeleteCol::Int(vec![1])],
                truncate: false,
                end_lsn: 100,
            },
        )
        .unwrap();
        store
            .close_unit(
                u1,
                "tok1",
                vec![Watermark::Set {
                    table: "orders".into(),
                    source_id: "src1".into(),
                    lsn: 100,
                    rows: 1,
                }],
            )
            .await
            .unwrap();

        // Window 2: must reuse the TableMetadata harvested from Window 1's commit
        // response — ZERO extra GET /tables/orders!
        let mut u2 = store.open_unit(&["orders".into()], "tok1").await.unwrap();
        let b2 = u2.bind("orders", &wal_cols, &oids, &[]).await.unwrap();
        u2.stage(
            "orders",
            b2,
            vec![0],
            CdcWindow {
                data: None,
                delete_cols: vec![DeleteCol::Int(vec![2])],
                truncate: false,
                end_lsn: 200,
            },
        )
        .unwrap();
        store
            .close_unit(
                u2,
                "tok1",
                vec![Watermark::Set {
                    table: "orders".into(),
                    source_id: "src1".into(),
                    lsn: 200,
                    rows: 1,
                }],
            )
            .await
            .unwrap();

        assert_eq!(cat_state.lock().unwrap().0.len(), 2, "both snapshots must land");
        assert_eq!(
            table_gets.load(Ordering::SeqCst),
            1,
            "window 2 must reuse TableMetadata harvested from window 1's commit response (0 extra GETs)"
        );

        cat_task.abort();
        s3_task.abort();
    }

    #[test]
    fn aws_glue_create_table_propagates_url_or_namespace_location_and_refuses_null_location() {
        run_iceberg_test_under_pe_guard(aws_glue_create_table_propagates_url_or_namespace_location_and_refuses_null_location_inner());
    }
    async fn aws_glue_create_table_propagates_url_or_namespace_location_and_refuses_null_location_inner() {
        use crate::plan::{ColumnPlan, LaneCol, TablePlan};
        use crate::sink::Sink;

        let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_port = s3_listener.local_addr().unwrap().port();
        let s3_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = s3_listener.accept().await {
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    match req.method.as_str() {
                        "PUT" => {
                            write_http_resp(&mut sock, "200 OK", &[("ETag", "\"ok\"")], b"").await;
                        }
                        "GET" if req.target.contains("list-type=2") => {
                            write_http_resp(
                                &mut sock,
                                "200 OK",
                                &[],
                                b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>",
                            )
                            .await;
                        }
                        _ => {
                            write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                        }
                    }
                });
            }
        });

        let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cat_port = cat_listener.local_addr().unwrap().port();
        let posted_ns: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
        let posted_table_locs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let posted_ns_srv = posted_ns.clone();
        let posted_tbl_srv = posted_table_locs.clone();
        let cat_task = tokio::spawn(async move {
            let uuid = "22222222-3333-4444-5555-666666666666";
            let s3_ep = format!("http://127.0.0.1:{s3_port}");
            while let Ok((mut sock, _)) = cat_listener.accept().await {
                let ns_log = posted_ns_srv.clone();
                let tbl_log = posted_tbl_srv.clone();
                let s3_ep = s3_ep.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let path = req.target.split('?').next().unwrap_or("");
                    if req.method == "GET" && path == "/iceberg/v1/config" {
                        let body = r#"{"overrides":{"prefix":"catalogs/111122223333"},"defaults":{}}"#;
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            body.as_bytes(),
                        )
                        .await;
                    } else if req.method == "GET"
                        && path == "/iceberg/v1/catalogs/111122223333/namespaces/new_ns"
                    {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    } else if req.method == "POST"
                        && path == "/iceberg/v1/catalogs/111122223333/namespaces"
                    {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        ns_log.lock().unwrap().push(v);
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{}",
                        )
                        .await;
                    } else if req.method == "GET"
                        && path == "/iceberg/v1/catalogs/111122223333/namespaces/existing_ns"
                    {
                        let body = r#"{"namespace":["existing_ns"],"properties":{"location":"s3://test-bkt/db_pref/"}}"#;
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            body.as_bytes(),
                        )
                        .await;
                    } else if req.method == "GET"
                        && path == "/iceberg/v1/catalogs/111122223333/namespaces/noloc_ns"
                    {
                        let body = r#"{"namespace":["noloc_ns"],"properties":{}}"#;
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            body.as_bytes(),
                        )
                        .await;
                    } else if req.method == "GET" && path.ends_with("/tables/orders") {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    } else if req.method == "POST" && path.ends_with("/tables") {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        let loc = v
                            .get("location")
                            .and_then(|s| s.as_str())
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        match loc {
                            Some(req_loc) => {
                                tbl_log.lock().unwrap().push(req_loc.to_string());
                                let resp = serde_json::json!({
                                    "metadata": make_table_metadata_json(
                                        req_loc,
                                        uuid,
                                        &[],
                                        None,
                                        &HashMap::new()
                                    ),
                                    "config": {"s3.endpoint": s3_ep}
                                })
                                .to_string();
                                write_http_resp(
                                    &mut sock,
                                    "200 OK",
                                    &[("Content-Type", "application/json")],
                                    resp.as_bytes(),
                                )
                                .await;
                            }
                            None => {
                                let err = r#"{"error":{"code":400,"message":"Location information cannot be null while creating an iceberg table","type":"InvalidInputException"}}"#;
                                write_http_resp(
                                    &mut sock,
                                    "400 Bad Request",
                                    &[("Content-Type", "application/json")],
                                    err.as_bytes(),
                                )
                                .await;
                            }
                        }
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    }
                });
            }
        });

        let plan = TablePlan {
            engine: "postgres",
            cols: vec![
                ColumnPlan {
                    name: "id".into(),
                    nullable: false,
                    int_pk: true,
                    native_ddl: None,
                    udt: "int8".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
                ColumnPlan {
                    name: "name".into(),
                    nullable: true,
                    int_pk: false,
                    native_ddl: None,
                    udt: "text".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
            ],
            pk_cols: vec!["id".into()],
            cursor: Some("id".into()),
            cursor_col: None,
            pg_rel: None,
        };
        let lane = Lane {
            format: WireFormat::PgCopyBinary,
            cols: vec![
                LaneCol {
                    delivered: Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    select: "\"id\"".into(),
                },
                LaneCol {
                    delivered: Delivered::Text,
                    select: "\"name\"".into(),
                },
            ],
            raw_frames: false,
            push_where: None,
        };
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };

        // 1. Explicit URL &location= creates missing namespace with properties.location
        //    and creates the table with location="<base>/<table>".
        let url_with_loc = format!(
            "iceberg://127.0.0.1:{cat_port}/new_ns\
             ?base=iceberg&warehouse=111122223333\
             &location=s3%3A%2F%2Ftest-bkt%2Fglue_pref\
             &auth=sigv4&signing_name=glue&signing_region=ap-southeast-2\
             &access_key_id=AKID&secret_access_key=SECRET&tls=0"
        );
        let conn1 = IcebergConn::parse(&url_with_loc).await.unwrap();
        let run1 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink1 = IcebergSink::bind(conn1, "orders", shape, &run1).unwrap();
        sink1.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        sink1.finalize(0, Mode::Replace).await.unwrap();
        {
            let ns_posts = posted_ns.lock().unwrap();
            assert_eq!(ns_posts.len(), 1);
            assert_eq!(
                ns_posts[0]["properties"]["location"].as_str(),
                Some("s3://test-bkt/glue_pref")
            );
        }
        assert_eq!(
            posted_table_locs.lock().unwrap().as_slice(),
            &["s3://test-bkt/glue_pref/orders".to_string()]
        );

        // 2. Omitted URL &location= falls back to existing namespace properties.location
        //    returned by GET /namespaces/existing_ns (stripping trailing '/').
        let url_from_ns = format!(
            "iceberg://127.0.0.1:{cat_port}/existing_ns\
             ?base=iceberg&warehouse=111122223333\
             &auth=sigv4&signing_name=glue&signing_region=ap-southeast-2\
             &access_key_id=AKID&secret_access_key=SECRET&tls=0"
        );
        let conn2 = IcebergConn::parse(&url_from_ns).await.unwrap();
        let run2 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink2 = IcebergSink::bind(conn2, "orders", shape, &run2).unwrap();
        sink2.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        sink2.finalize(0, Mode::Replace).await.unwrap();
        assert_eq!(
            posted_table_locs.lock().unwrap().as_slice(),
            &[
                "s3://test-bkt/glue_pref/orders".to_string(),
                "s3://test-bkt/db_pref/orders".to_string(),
            ]
        );

        // 3. Neither URL &location= nor namespace properties.location -> actionable InvalidInput.
        let url_no_loc = format!(
            "iceberg://127.0.0.1:{cat_port}/noloc_ns\
             ?base=iceberg&warehouse=111122223333\
             &auth=sigv4&signing_name=glue&signing_region=ap-southeast-2\
             &access_key_id=AKID&secret_access_key=SECRET&tls=0"
        );
        let conn3 = IcebergConn::parse(&url_no_loc).await.unwrap();
        let run3 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink3 = IcebergSink::bind(conn3, "orders", shape, &run3).unwrap();
        let err = sink3
            .prepare(&plan, &lane, false, Mode::Replace)
            .await
            .unwrap_err();
        match err {
            Error::InvalidInput(msg) => {
                assert!(
                    msg.contains("&location=s3://") && msg.contains("noloc_ns"),
                    "expected actionable Glue location hint, got: {msg}"
                );
            }
            other => panic!("expected Error::InvalidInput, got: {other:?}"),
        }

        // 4. Malformed &location= values are rejected immediately at URL parse time.
        assert!(matches!(
            parse_iceberg_url_parts(
                "iceberg://glue.ap-southeast-2.amazonaws.com/db?location=&access_key_id=A&secret_access_key=B"
            ),
            Err(Error::InvalidInput(_))
        ));
        assert!(matches!(
            parse_iceberg_url_parts(
                "iceberg://glue.ap-southeast-2.amazonaws.com/db?location=https://example.com/foo&access_key_id=A&secret_access_key=B"
            ),
            Err(Error::InvalidInput(_))
        ));

        cat_task.abort();
        s3_task.abort();
    }

    #[test]
    fn plan_schema_evolution_add_drop_readd_widen_and_refuse_incompatible() {
        use iceberg::spec::TableMetadataBuilder;

        let init_schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(1, "id", IceType::Primitive(PrimitiveType::Int))),
                Arc::new(NestedField::optional(2, "name", IceType::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::optional(3, "score", IceType::Primitive(PrimitiveType::Float))),
                Arc::new(NestedField::optional(
                    4,
                    "amount",
                    IceType::Primitive(PrimitiveType::Decimal {
                        precision: 10,
                        scale: 2,
                    }),
                )),
            ])
            .build()
            .unwrap();
        let meta0 = TableMetadataBuilder::new(
            init_schema,
            iceberg::spec::UnboundPartitionSpec::builder().build(),
            iceberg::spec::SortOrder::unsorted_order(),
            "s3://b/t".to_string(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;

        // 1. Safe widening (Int->Long, Float->Double, Decimal(10,2)->Decimal(18,2)) + ADD COLUMN.
        let plan1 = plan_schema_evolution(
            &meta0,
            &["id".into(), "name".into(), "score".into(), "amount".into(), "tier".into()],
            &[
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Text,
                Delivered::Float64,
                Delivered::Decimal { p: 18, s: 2 },
                Delivered::Text,
            ],
        )
        .unwrap();
        let (schema1, ids1) = match plan1 {
            SchemaPlan::Evolve { new_schema, ids, .. } => (new_schema, ids),
            SchemaPlan::Conforms { .. } => panic!("expected evolution"),
        };
        assert_eq!(ids1, vec![1, 2, 3, 4, 5]);
        assert_eq!(schema1.schema_id(), 1);
        let meta1 = TableMetadataBuilder::new_from_metadata(meta0, None)
            .add_schema(schema1)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(meta1.last_column_id(), 5);

        // 2. DROP COLUMN (`name`) keeps monotonic last_column_id == 5.
        let plan2 = plan_schema_evolution(
            &meta1,
            &["id".into(), "score".into(), "amount".into(), "tier".into()],
            &[
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Float64,
                Delivered::Decimal { p: 18, s: 2 },
                Delivered::Text,
            ],
        )
        .unwrap();
        let (schema2, ids2) = match plan2 {
            SchemaPlan::Evolve { new_schema, ids, .. } => (new_schema, ids),
            SchemaPlan::Conforms { .. } => panic!("expected drop evolution"),
        };
        assert_eq!(ids2, vec![1, 3, 4, 5]);
        let meta2 = TableMetadataBuilder::new_from_metadata(meta1, None)
            .add_schema(schema2)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(meta2.last_column_id(), 5);

        // 3. Re-adding dropped column name (`name` as BIGINT) gets brand-new field_id 6!
        let plan3 = plan_schema_evolution(
            &meta2,
            &["id".into(), "score".into(), "amount".into(), "tier".into(), "name".into()],
            &[
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Float64,
                Delivered::Decimal { p: 18, s: 2 },
                Delivered::Text,
                Delivered::Int { bytes: 8, unsigned: false },
            ],
        )
        .unwrap();
        let (schema3, ids3) = match plan3 {
            SchemaPlan::Evolve { new_schema, ids, .. } => (new_schema, ids),
            SchemaPlan::Conforms { .. } => panic!("expected re-add evolution"),
        };
        assert_eq!(ids3, vec![1, 3, 4, 5, 6]);
        let meta3 = TableMetadataBuilder::new_from_metadata(meta2, None)
            .add_schema(schema3)
            .unwrap()
            .set_current_schema(-1)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        assert_eq!(meta3.last_column_id(), 6);

        // 4. Incompatible drift refused loudly: Long -> String, decimal scale change, decimal shrink.
        for bad_delivered in [
            vec![
                Delivered::Text,
                Delivered::Float64,
                Delivered::Decimal { p: 18, s: 2 },
                Delivered::Text,
                Delivered::Int { bytes: 8, unsigned: false },
            ],
            vec![
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Float64,
                Delivered::Decimal { p: 18, s: 4 },
                Delivered::Text,
                Delivered::Int { bytes: 8, unsigned: false },
            ],
            vec![
                Delivered::Int { bytes: 8, unsigned: false },
                Delivered::Float64,
                Delivered::Decimal { p: 12, s: 2 },
                Delivered::Text,
                Delivered::Int { bytes: 8, unsigned: false },
            ],
        ] {
            let err = plan_schema_evolution(
                &meta3,
                &["id".into(), "score".into(), "amount".into(), "tier".into(), "name".into()],
                &bad_delivered,
            )
            .err()
            .expect("must refuse incompatible drift")
            .to_string();
            assert!(err.contains("schema drift"), "{err}");
        }
    }

    #[test]
    fn multi_col_delete_parquet_and_datafile_col_stats() {
        use parquet::file::reader::{FileReader, SerializedFileReader};
        let d_int = Delivered::Int { bytes: 8, unsigned: false };
        let bytes = write_delete_parquet(
            &["tenant_id", "order_id"],
            &[&Delivered::Text, &d_int],
            &[11, 22],
            &[
                DeleteCol::Text(vec!["t1".into(), "t2".into()]),
                DeleteCol::Int(vec![100, 200]),
            ],
        )
        .unwrap();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let sdescr = reader.metadata().file_metadata().schema_descr();
        assert_eq!(sdescr.num_columns(), 2);
        assert_eq!(sdescr.column(0).self_type().get_basic_info().id(), 11);
        assert_eq!(sdescr.column(1).self_type().get_basic_info().id(), 22);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 2);

        // Verify apply_col_stats_to_datafile populates counts & bounds incl. 38-digit decimal & float NaN.
        let mut b = DataFileBuilder::default();
        b.content(DataContentType::Data)
            .file_path("s3://b/d.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(3)
            .file_size_in_bytes(512);
        let stats = vec![
            FileColStats {
                value_count: 3,
                null_count: 0,
                nan_count: None,
                min_max: Some(ColMinMax::I32(20_000, 20_500)),
            },
            FileColStats {
                value_count: 3,
                null_count: 0,
                nan_count: Some(1),
                min_max: Some(ColMinMax::F64(0.0, 9.5)),
            },
            FileColStats {
                value_count: 3,
                null_count: 1,
                nan_count: None,
                min_max: Some(ColMinMax::Dec128 {
                    min: -123456789012345678901234567890i128,
                    max: 123456789012345678901234567890i128,
                    precision: 38,
                    scale: 2,
                }),
            },
        ];
        apply_col_stats_to_datafile(
            &mut b,
            &[1, 2, 3],
            &[
                Delivered::Date,
                Delivered::Float64,
                Delivered::Decimal { p: 38, s: 2 },
            ],
            &stats,
        );
        let df = b.build().unwrap();
        assert_eq!(df.value_counts().get(&1), Some(&3));
        assert_eq!(df.null_value_counts().get(&3), Some(&1));
        assert_eq!(df.nan_value_counts().get(&2), Some(&1));
        assert_eq!(df.lower_bounds().get(&1), Some(&Datum::date(20_000)));
        assert_eq!(df.upper_bounds().get(&1), Some(&Datum::date(20_500)));
        assert_eq!(df.lower_bounds().get(&2), Some(&Datum::double(0.0)));
        assert_eq!(df.upper_bounds().get(&2), Some(&Datum::double(9.5)));
        assert!(df.lower_bounds().contains_key(&3));
        assert!(df.upper_bounds().contains_key(&3));
    }

    #[test]
    fn oauth2_and_path_base_normalization_parse() {
        // Legacy Polaris path-embedded REST base + credential=id:secret
        let p = parse_iceberg_url_parts(
            "iceberg://acct.snowflakecomputing.com/polaris/api/catalog/analytics?warehouse=wh1&credential=my_cid:my:secret",
        )
        .expect("polaris oauth2 url must parse");
        assert_eq!(p.base, "https://acct.snowflakecomputing.com/polaris/api/catalog");
        assert_eq!(p.namespace, vec!["analytics"]);
        assert_eq!(p.auth_mode.as_deref(), Some("oauth2"));

        // Legacy Databricks Unity Catalog path-embedded REST base
        let d = parse_iceberg_url_parts(
            "iceberg://ws.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest/main/sales?client_id=cid&client_secret=csec",
        )
        .expect("databricks unity-catalog url must parse");
        assert_eq!(d.base, "https://ws.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest");
        assert_eq!(d.namespace, vec!["main", "sales"]);
        assert_eq!(d.auth_mode.as_deref(), Some("oauth2"));

        // Legacy Databricks /iceberg/ path
        let d2 = parse_iceberg_url_parts(
            "iceberg://ws.cloud.databricks.com/api/2.1/unity-catalog/iceberg/sales?token=dapi123",
        )
        .expect("databricks legacy /iceberg url must parse");
        assert_eq!(d2.base, "https://ws.cloud.databricks.com/api/2.1/unity-catalog/iceberg");
        assert_eq!(d2.namespace, vec!["sales"]);

        // Legacy Cloudflare R2 path-embedded <acct>/<bucket>/<ns>
        let r2 = parse_iceberg_url_parts(
            "iceberg://catalog.cloudflarestorage.com/acct123/mybucket/default?token=r2tok",
        )
        .expect("r2 legacy path url must parse");
        assert_eq!(r2.base, "https://catalog.cloudflarestorage.com/acct123/mybucket");
        assert_eq!(r2.namespace, vec!["default"]);

        // iceberg+http:// forces http unless tls=1
        let http_u = parse_iceberg_url_parts("iceberg+http://lake.internal:8181/ns?warehouse=w")
            .expect("iceberg+http must parse");
        assert_eq!(http_u.base, "http://lake.internal:8181");
        assert_eq!(p.oauth2_client_id.as_deref(), Some("my_cid"));
        assert_eq!(p.oauth2_client_secret.as_deref(), Some("my:secret"));
        assert_eq!(p.oauth2_scope.as_deref(), Some("PRINCIPAL_ROLE:ALL"));
        assert_eq!(
            p.oauth2_token_url.as_deref(),
            Some("https://acct.snowflakecomputing.com/polaris/api/catalog/v1/oauth/tokens")
        );

        // Custom oauth2_server_uri + explicit scope
        let custom = parse_iceberg_url_parts(
            "iceberg://cat.example.com/ns?auth=oauth2&client_id=c1&client_secret=s1&scope=CATALOG:READ&oauth2_server_uri=https://idp.example.com/oauth/token",
        )
        .expect("custom oauth2 url must parse");
        assert_eq!(custom.oauth2_scope.as_deref(), Some("CATALOG:READ"));
        assert_eq!(
            custom.oauth2_token_url.as_deref(),
            Some("https://idp.example.com/oauth/token")
        );

        // Invalid credential without ':' must error
        assert!(parse_iceberg_url_parts("iceberg://cat.example.com/ns?credential=nocolon").is_err());

        // object_key_for_uri validation
        assert_eq!(
            object_key_for_uri("my-bucket", "s3://my-bucket/wh/tbl/data/0001.parquet").unwrap(),
            "wh/tbl/data/0001.parquet"
        );
        assert!(object_key_for_uri("other-bucket", "s3://my-bucket/a.parquet").is_err());
    }

    #[tokio::test]
    async fn oauth2_client_exchanges_caches_and_refreshes_token() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let calls = Arc::new(AtomicU64::new(0));
        let calls_srv = Arc::clone(&calls);

        let srv = tokio::spawn(async move {
            for idx in 0..2u64 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]).to_string();
                assert!(req.contains("POST /v1/oauth/tokens HTTP/1.1"), "{req}");
                assert!(req.contains("grant_type=client_credentials"), "{req}");
                assert!(req.contains("client_id=cid_1"), "{req}");
                assert!(req.contains("client_secret=sec_1"), "{req}");
                assert!(req.contains("scope=PRINCIPAL_ROLE%3AALL"), "{req}");
                calls_srv.fetch_add(1, Ordering::SeqCst);
                let (tok, exp) = if idx == 0 {
                    // First token expires in 200s (< 300s 5-min window) -> next call must refresh.
                    ("tok_short", 200)
                } else {
                    // Second token expires in 3600s -> cached and reused.
                    ("tok_long", 3600)
                };
                let body = format!("{{\"access_token\":\"{tok}\",\"expires_in\":{exp}}}");
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let client = OAuth2Client::new(
            crate::http::client(),
            format!("http://{addr}/v1/oauth/tokens"),
            "cid_1".into(),
            "sec_1".into(),
            Some("PRINCIPAL_ROLE:ALL".into()),
        );
        assert_eq!(client.bearer_token().await.unwrap(), "tok_short");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Short expiry (<= 300s) triggers refresh immediately.
        assert_eq!(client.bearer_token().await.unwrap(), "tok_long");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        // Long expiry (3600s) returns cached token without a 3rd HTTP request.
        assert_eq!(client.bearer_token().await.unwrap(), "tok_long");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        srv.await.unwrap();
    }

    #[test]
    fn decimal_scale_zero_delete_parquet_encodes_u64_boundaries_and_composite_keys() {
        use parquet::basic::Type as PhysicalType;
        use parquet::file::reader::{FileReader, SerializedFileReader};
        use parquet::record::Field;

        let d_u64 = Delivered::Decimal { p: 20, s: 0 };
        let vals = vec![
            0i128,
            1i128,
            i64::MAX as i128,
            (i64::MAX as i128) + 1, // 2^63 = 9223372036854775808
            u64::MAX as i128,       // 18446744073709551615
        ];

        // 1. Composite (Text, Decimal(20,0)) equality-delete file.
        let bytes = write_delete_parquet(
            &["tenant_id", "id"],
            &[&Delivered::Text, &d_u64],
            &[10, 20],
            &[
                DeleteCol::Text(vec![
                    "t0".into(),
                    "t1".into(),
                    "t2".into(),
                    "t3".into(),
                    "t4".into(),
                ]),
                DeleteCol::Dec {
                    precision: 20,
                    vals: vals.clone(),
                },
            ],
        )
        .unwrap();
        let reader = SerializedFileReader::new(bytes::Bytes::from(bytes)).unwrap();
        let sdescr = reader.metadata().file_metadata().schema_descr();
        assert_eq!(sdescr.num_columns(), 2);
        assert_eq!(sdescr.column(0).self_type().get_basic_info().id(), 10);
        assert_eq!(sdescr.column(1).self_type().get_basic_info().id(), 20);
        assert_eq!(sdescr.column(1).physical_type(), PhysicalType::FIXED_LEN_BYTE_ARRAY);
        assert_eq!(sdescr.column(1).type_length(), 9);
        assert_eq!(reader.metadata().file_metadata().num_rows(), 5);

        let decoded: Vec<(String, i128)> = reader
            .get_row_iter(None)
            .unwrap()
            .map(|r| {
                let r = r.unwrap();
                let mut it = r.get_column_iter();
                let t = match it.next().unwrap().1 {
                    Field::Str(s) => s.clone(),
                    other => panic!("unexpected col0 {other:?}"),
                };
                let id_val = match it.next().unwrap().1 {
                    Field::Decimal(dec) => {
                        let bs = dec.data();
                        assert_eq!(bs.len(), 9);
                        let mut full = [if bs[0] & 0x80 != 0 { 0xFF } else { 0x00 }; 16];
                        full[16 - bs.len()..].copy_from_slice(bs);
                        i128::from_be_bytes(full)
                    }
                    other => panic!("unexpected col1 {other:?}"),
                };
                (t, id_val)
            })
            .collect();
        let expected: Vec<(String, i128)> = vals
            .iter()
            .enumerate()
            .map(|(i, &v)| (format!("t{i}"), v))
            .collect();
        assert_eq!(decoded, expected);

        // 2. Narrow whole-number decimals use INT32 (p<=9) and INT64 (p<=18) per Iceberg spec.
        let b9 = write_delete_parquet(
            &["k9"],
            &[&Delivered::Decimal { p: 9, s: 0 }],
            &[1],
            &[DeleteCol::Dec {
                precision: 9,
                vals: vec![0, 999_999_999],
            }],
        )
        .unwrap();
        let r9 = SerializedFileReader::new(bytes::Bytes::from(b9)).unwrap();
        assert_eq!(
            r9.metadata().file_metadata().schema_descr().column(0).physical_type(),
            PhysicalType::INT32
        );

        let b18 = write_delete_parquet(
            &["k18"],
            &[&Delivered::Decimal { p: 18, s: 0 }],
            &[1],
            &[DeleteCol::Dec {
                precision: 18,
                vals: vec![0, 999_999_999_999_999_999],
            }],
        )
        .unwrap();
        let r18 = SerializedFileReader::new(bytes::Bytes::from(b18)).unwrap();
        assert_eq!(
            r18.metadata().file_metadata().schema_descr().column(0).physical_type(),
            PhysicalType::INT64
        );

        // 3. Non-zero scale decimal is refused as equality-delete key.
        assert!(write_delete_parquet(
            &["amt"],
            &[&Delivered::Decimal { p: 18, s: 2 }],
            &[1],
            &[DeleteCol::Dec {
                precision: 18,
                vals: vec![100],
            }],
        )
        .is_err());
    }

    #[tokio::test]
    async fn decimal_scale_zero_iceberg_v2_update_delete_duckdb_readback() {
        use crate::wire::bqparquet::{ParquetEncoder, ParquetLane, RowGroup};
        use crate::wire::pgoutput::{Cell, Tuple};
        use iceberg::spec::{Snapshot, SnapshotReference, SnapshotRetention, Summary, TableMetadataBuilder};
        use std::path::Path;

        let dir = std::env::temp_dir().join(format!(
            "apitap_ice_u64_duckdb_{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let write_data_pq = |names: &[&str], delivered: &[Delivered], fids: &[i32], rows: &[Vec<&str>]| -> Vec<u8> {
            let mut enc = ParquetEncoder::new_ext(
                names.iter().map(|s| (*s).to_string()).collect(),
                delivered.to_vec(),
                None,
                Some(fids.to_vec()),
                None,
                RowGroup::Mib24,
                ParquetLane::Iceberg,
            )
            .unwrap();
            for row in rows {
                let cells: Vec<Cell> = row
                    .iter()
                    .map(|c| Cell::Text(bytes::Bytes::copy_from_slice(c.as_bytes())))
                    .collect();
                let tup = Tuple::from_cells(&cells);
                enc.push_text_tuple(&tup, true).unwrap();
            }
            enc.finish_file().unwrap();
            enc.out.take_all()
        };

        let write_v2_table = |tbl_dir: std::path::PathBuf,
                              schema: Schema,
                              eq_fids: Vec<i32>,
                              data1_bytes: Vec<u8>,
                              data1_rows: u64,
                              del2_bytes: Vec<u8>,
                              del2_rows: u64,
                              data2_bytes: Vec<u8>,
                              data2_rows: u64| async move {
            let data_dir = tbl_dir.join("data");
            let meta_dir = tbl_dir.join("metadata");
            std::fs::create_dir_all(&data_dir).unwrap();
            std::fs::create_dir_all(&meta_dir).unwrap();

            let d1_path = data_dir.join("data-1.parquet");
            let del2_path = data_dir.join("eq-del-2.parquet");
            let d2_path = data_dir.join("data-2.parquet");
            std::fs::write(&d1_path, &data1_bytes).unwrap();
            std::fs::write(&del2_path, &del2_bytes).unwrap();
            std::fs::write(&d2_path, &data2_bytes).unwrap();

            let io = FileIO::new_with_memory();
            let schema_ref = Arc::new(schema.clone());
            let pspec = iceberg::spec::PartitionSpec::unpartition_spec();
            let part = Struct::empty();

            let df1 = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(d1_path.to_string_lossy().to_string())
                .file_format(DataFileFormat::Parquet)
                .partition(part.clone())
                .record_count(data1_rows)
                .file_size_in_bytes(data1_bytes.len() as u64)
                .build()
                .unwrap();
            let (mut mf1, mf1_bytes) = write_manifest_avro_seq(
                &io,
                schema_ref.clone(),
                pspec.clone(),
                1001,
                1,
                false,
                &[df1],
                "memory:///m1.avro",
            )
            .await
            .unwrap();
            let m1_path = meta_dir.join("m1.avro");
            std::fs::write(&m1_path, &mf1_bytes).unwrap();
            mf1.manifest_path = m1_path.to_string_lossy().to_string();
            mf1.manifest_length = mf1_bytes.len() as i64;

            let df_del2 = DataFileBuilder::default()
                .content(DataContentType::EqualityDeletes)
                .file_path(del2_path.to_string_lossy().to_string())
                .file_format(DataFileFormat::Parquet)
                .partition(part.clone())
                .record_count(del2_rows)
                .file_size_in_bytes(del2_bytes.len() as u64)
                .equality_ids(Some(eq_fids))
                .build()
                .unwrap();
            let (mut mf_del2, mf_del2_bytes) = write_manifest_avro_seq(
                &io,
                schema_ref.clone(),
                pspec.clone(),
                1002,
                2,
                true,
                &[df_del2],
                "memory:///m2-del.avro",
            )
            .await
            .unwrap();
            let m2_del_path = meta_dir.join("m2-del.avro");
            std::fs::write(&m2_del_path, &mf_del2_bytes).unwrap();
            mf_del2.manifest_path = m2_del_path.to_string_lossy().to_string();
            mf_del2.manifest_length = mf_del2_bytes.len() as i64;

            let df2 = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(d2_path.to_string_lossy().to_string())
                .file_format(DataFileFormat::Parquet)
                .partition(part)
                .record_count(data2_rows)
                .file_size_in_bytes(data2_bytes.len() as u64)
                .build()
                .unwrap();
            let (mut mf_d2, mf_d2_bytes) = write_manifest_avro_seq(
                &io,
                schema_ref,
                pspec,
                1002,
                2,
                false,
                &[df2],
                "memory:///m2-data.avro",
            )
            .await
            .unwrap();
            let m2_data_path = meta_dir.join("m2-data.avro");
            std::fs::write(&m2_data_path, &mf_d2_bytes).unwrap();
            mf_d2.manifest_path = m2_data_path.to_string_lossy().to_string();
            mf_d2.manifest_length = mf_d2_bytes.len() as i64;

            let list_buf = Arc::new(Mutex::new(Vec::new()));
            {
                let mut lw = ManifestListWriter::v2(
                    Box::new(SharedWrite(list_buf.clone())),
                    1002,
                    None,
                    2,
                );
                lw.add_manifests(vec![mf1, mf_del2, mf_d2].into_iter()).unwrap();
                lw.close().await.unwrap();
            }
            let list_path = meta_dir.join("snap-1002.avro");
            std::fs::write(&list_path, &*list_buf.lock().unwrap()).unwrap();

            let meta0 = TableMetadataBuilder::new(
                schema,
                iceberg::spec::UnboundPartitionSpec::builder().build(),
                iceberg::spec::SortOrder::unsorted_order(),
                tbl_dir.to_string_lossy().to_string(),
                FormatVersion::V2,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
            let snap = Snapshot::builder()
                .with_manifest_list(list_path.to_string_lossy().to_string())
                .with_snapshot_id(1002)
                .with_sequence_number(2)
                .with_timestamp_ms(meta0.last_updated_ms() + 1)
                .with_schema_id(0)
                .with_summary(Summary {
                    operation: Operation::Overwrite,
                    additional_properties: HashMap::new(),
                })
                .build();
            let meta1 = TableMetadataBuilder::new_from_metadata(meta0, None)
                .add_snapshot(snap)
                .unwrap()
                .set_ref(
                    "main",
                    SnapshotReference {
                        snapshot_id: 1002,
                        retention: SnapshotRetention::Branch {
                            min_snapshots_to_keep: None,
                            max_snapshot_age_ms: None,
                            max_ref_age_ms: None,
                        },
                    },
                )
                .unwrap()
                .build()
                .unwrap()
                .metadata;
            let meta_path = meta_dir.join("v1.metadata.json");
            std::fs::write(&meta_path, serde_json::to_vec_pretty(&meta1).unwrap()).unwrap();
            meta_path
        };

        let d_u64 = Delivered::Decimal { p: 20, s: 0 };
        let b_2p63: i128 = (i64::MAX as i128) + 1; // 9223372036854775808
        let b_u64max: i128 = u64::MAX as i128; // 18446744073709551615

        // Table 1: Single BIGINT UNSIGNED PK (`decimal(20,0)`) — INSERT, UPDATE 2^63, DELETE u64::MAX.
        let s1 = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    IceType::Primitive(PrimitiveType::Decimal { precision: 20, scale: 0 }),
                )),
                Arc::new(NestedField::optional(2, "val", IceType::Primitive(PrimitiveType::String))),
            ])
            .build()
            .unwrap();
        let t1_d1 = write_data_pq(
            &["id", "val"],
            &[d_u64.clone(), Delivered::Text],
            &[1, 2],
            &[
                vec!["0", "v0"],
                vec!["9223372036854775807", "v_i64max"],
                vec!["9223372036854775808", "v_2p63_old"],
                vec!["18446744073709551615", "v_u64max_del"],
            ],
        );
        let t1_del2 = write_delete_parquet(
            &["id"],
            &[&d_u64],
            &[1],
            &[DeleteCol::Dec {
                precision: 20,
                vals: vec![b_2p63, b_u64max],
            }],
        )
        .unwrap();
        let t1_d2 = write_data_pq(
            &["id", "val"],
            &[d_u64.clone(), Delivered::Text],
            &[1, 2],
            &[vec!["9223372036854775808", "v_2p63_new"]],
        );
        let meta1_path = write_v2_table(dir.join("single_pk"), s1, vec![1], t1_d1, 4, t1_del2, 2, t1_d2, 1).await;

        // Table 2: Composite (BIGINT UNSIGNED, VARCHAR) PK — UPDATE (2^63, "a"), DELETE (u64::MAX, "x").
        let s2 = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    IceType::Primitive(PrimitiveType::Decimal { precision: 20, scale: 0 }),
                )),
                Arc::new(NestedField::optional(2, "tenant", IceType::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::optional(3, "val", IceType::Primitive(PrimitiveType::String))),
            ])
            .build()
            .unwrap();
        let t2_d1 = write_data_pq(
            &["id", "tenant", "val"],
            &[d_u64.clone(), Delivered::Text, Delivered::Text],
            &[1, 2, 3],
            &[
                vec!["9223372036854775808", "a", "old_a"],
                vec!["9223372036854775808", "b", "keep_b"],
                vec!["18446744073709551615", "x", "del_x"],
                vec!["18446744073709551615", "y", "keep_y"],
            ],
        );
        let t2_del2 = write_delete_parquet(
            &["id", "tenant"],
            &[&d_u64, &Delivered::Text],
            &[1, 2],
            &[
                DeleteCol::Dec {
                    precision: 20,
                    vals: vec![b_2p63, b_u64max],
                },
                DeleteCol::Text(vec!["a".into(), "x".into()]),
            ],
        )
        .unwrap();
        let t2_d2 = write_data_pq(
            &["id", "tenant", "val"],
            &[d_u64.clone(), Delivered::Text, Delivered::Text],
            &[1, 2, 3],
            &[vec!["9223372036854775808", "a", "new_a"]],
        );
        let meta2_path = write_v2_table(dir.join("comp_pk"), s2, vec![1, 2], t2_d1, 4, t2_del2, 2, t2_d2, 1).await;

        // Table 3: Composite (BIGINT UNSIGNED, INT) PK — UPDATE (2^63, 7), DELETE (u64::MAX, 9).
        let d_int = Delivered::Int { bytes: 4, unsigned: false };
        let s3 = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![
                Arc::new(NestedField::optional(
                    1,
                    "id",
                    IceType::Primitive(PrimitiveType::Decimal { precision: 20, scale: 0 }),
                )),
                Arc::new(NestedField::optional(2, "shard", IceType::Primitive(PrimitiveType::Int))),
                Arc::new(NestedField::optional(3, "val", IceType::Primitive(PrimitiveType::String))),
            ])
            .build()
            .unwrap();
        let t3_d1 = write_data_pq(
            &["id", "shard", "val"],
            &[d_u64.clone(), d_int.clone(), Delivered::Text],
            &[1, 2, 3],
            &[
                vec!["9223372036854775808", "7", "old_7"],
                vec!["9223372036854775808", "8", "keep_8"],
                vec!["18446744073709551615", "9", "del_9"],
                vec!["18446744073709551615", "10", "keep_10"],
            ],
        );
        let t3_del2 = write_delete_parquet(
            &["id", "shard"],
            &[&d_u64, &d_int],
            &[1, 2],
            &[
                DeleteCol::Dec {
                    precision: 20,
                    vals: vec![b_2p63, b_u64max],
                },
                DeleteCol::Int(vec![7, 9]),
            ],
        )
        .unwrap();
        let t3_d2 = write_data_pq(
            &["id", "shard", "val"],
            &[d_u64, d_int, Delivered::Text],
            &[1, 2, 3],
            &[vec!["9223372036854775808", "7", "new_7"]],
        );
        let meta3_path = write_v2_table(dir.join("comp_int_pk"), s3, vec![1, 2], t3_d1, 4, t3_del2, 2, t3_d2, 1).await;

        let duckdb_bin = std::env::var("APITAP_DUCKDB_BIN")
            .ok()
            .filter(|s| Path::new(s).is_file())
            .or_else(|| {
                let p = "/home/ubuntu/tbl-lab/bin/duckdb";
                Path::new(p).is_file().then(|| p.to_string())
            });
        if let Some(bin) = duckdb_bin {
            let run_duck = |sql: &str| -> String {
                let out = std::process::Command::new(&bin)
                    .args(["-csv", "-noheader", "-c", sql])
                    .output()
                    .expect("duckdb command");
                assert!(
                    out.status.success(),
                    "duckdb failed: stdout={} stderr={}",
                    String::from_utf8_lossy(&out.stdout),
                    String::from_utf8_lossy(&out.stderr)
                );
                String::from_utf8(out.stdout).unwrap().trim().to_string()
            };
            let q1 = format!(
                "LOAD iceberg; SELECT CAST(id AS VARCHAR), val FROM iceberg_scan('{}') ORDER BY id;",
                meta1_path.display()
            );
            assert_eq!(
                run_duck(&q1),
                "0,v0\n9223372036854775807,v_i64max\n9223372036854775808,v_2p63_new",
                "DuckDB must apply single decimal(20,0) equality deletes for UPDATE 2^63 and DELETE u64::MAX"
            );
            let q2 = format!(
                "LOAD iceberg; SELECT CAST(id AS VARCHAR), tenant, val FROM iceberg_scan('{}') ORDER BY id, tenant;",
                meta2_path.display()
            );
            assert_eq!(
                run_duck(&q2),
                "9223372036854775808,a,new_a\n9223372036854775808,b,keep_b\n18446744073709551615,y,keep_y",
                "DuckDB must apply composite (decimal(20,0), string) equality deletes accurately"
            );
            let q3 = format!(
                "LOAD iceberg; SELECT CAST(id AS VARCHAR), shard, val FROM iceberg_scan('{}') ORDER BY id, shard;",
                meta3_path.display()
            );
            assert_eq!(
                run_duck(&q3),
                "9223372036854775808,7,new_7\n9223372036854775808,8,keep_8\n18446744073709551615,10,keep_10",
                "DuckDB must apply composite (decimal(20,0), int) equality deletes accurately"
            );
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    async fn spawn_simple_ice_mock(
        table_exists: HashMap<String, bool>,
        initial_s3: HashMap<String, Vec<u8>>,
        commit_504_then_reload_500: bool,
    ) -> (
        String,
        Arc<Mutex<HashMap<String, Vec<u8>>>>,
        Arc<Mutex<Vec<String>>>,
        Arc<std::sync::atomic::AtomicBool>,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_port = s3_listener.local_addr().unwrap().port();
        let s3_objs = Arc::new(Mutex::new(initial_s3));
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let s3_objs_srv = s3_objs.clone();
        let s3_events = events.clone();
        let s3_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = s3_listener.accept().await {
                let objs = s3_objs_srv.clone();
                let ev = s3_events.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, query) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    let key = path.trim_start_matches('/');
                    match req.method.as_str() {
                        "GET" if query.contains("uploads") => {
                            let xml = b"<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>";
                            write_http_resp(&mut sock, "200 OK", &[], xml).await;
                        }
                        "GET" if query.contains("list-type=2") => {
                            let prefix = query
                                .split('&')
                                .find_map(|p| p.strip_prefix("prefix="))
                                .and_then(|v| dec(v).ok())
                                .unwrap_or_default();
                            let bkt = key.trim_end_matches('/');
                            let full_prefix = format!("{bkt}/{prefix}");
                            let keys: Vec<String> = objs
                                .lock()
                                .unwrap()
                                .keys()
                                .filter(|k| k.starts_with(&full_prefix))
                                .map(|k| {
                                    k.strip_prefix(&format!("{bkt}/")).unwrap_or(k).to_string()
                                })
                                .collect();
                            let mut xml =
                                String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                            for k in keys {
                                xml.push_str(&format!("<Contents><Key>{k}</Key></Contents>"));
                            }
                            xml.push_str("</ListBucketResult>");
                            write_http_resp(&mut sock, "200 OK", &[], xml.as_bytes()).await;
                        }
                        "GET" => {
                            let found = objs.lock().unwrap().get(key).cloned();
                            match found {
                                Some(body) => {
                                    write_http_resp(
                                        &mut sock,
                                        "200 OK",
                                        &[("ETag", "\"mock-etag\"")],
                                        &body,
                                    )
                                    .await;
                                }
                                None => {
                                    write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                                }
                            }
                        }
                        "PUT" => {
                            ev.lock().unwrap().push(format!("S3 PUT {key}"));
                            objs.lock().unwrap().insert(key.to_string(), req.body);
                            write_http_resp(
                                &mut sock,
                                "200 OK",
                                &[("ETag", "\"mock-etag\"")],
                                b"",
                            )
                            .await;
                        }
                        "DELETE" => {
                            ev.lock().unwrap().push(format!("S3 DELETE {key}"));
                            objs.lock().unwrap().remove(key);
                            write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                        }
                        _ => {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    }
                });
            }
        });

        let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cat_port = cat_listener.local_addr().unwrap().port();
        let tables = Arc::new(Mutex::new(table_exists));
        let saw_commit = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let tables_srv = tables.clone();
        let cat_events = events.clone();
        let saw_srv = saw_commit.clone();
        let cat_task = tokio::spawn(async move {
            let uuid = "11111111-2222-3333-4444-555555555555";
            let s3_ep = format!("http://127.0.0.1:{s3_port}");
            while let Ok((mut sock, _)) = cat_listener.accept().await {
                let tables = tables_srv.clone();
                let ev = cat_events.clone();
                let saw = saw_srv.clone();
                let s3_ep = s3_ep.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, _) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    if req.method == "GET" && path.ends_with("/v1/config") {
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{\"overrides\":{},\"defaults\":{}}",
                        )
                        .await;
                    } else if req.method == "GET" && path.ends_with("/namespaces/analytics") {
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{\"namespace\":[\"analytics\"]}",
                        )
                        .await;
                    } else if req.method == "POST" && path.ends_with("/tables") {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        let tname = v["name"].as_str().unwrap_or("orders").to_string();
                        tables.lock().unwrap().insert(tname.clone(), true);
                        let loc = format!("s3://my-bkt/wh/{tname}");
                        let resp = serde_json::json!({
                            "metadata": make_table_metadata_json(&loc, uuid, &[], None, &HashMap::new()),
                            "config": {
                                "s3.endpoint": s3_ep,
                                "s3.access-key-id": "AK",
                                "s3.secret-access-key": "SK",
                                "client.region": "us-east-1"
                            }
                        })
                        .to_string();
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            resp.as_bytes(),
                        )
                        .await;
                    } else if let Some(tname) = path.rsplit("/tables/").next() {
                        if path.contains("/tables/") {
                            match req.method.as_str() {
                                "GET" => {
                                    if commit_504_then_reload_500 && saw.load(Ordering::SeqCst) {
                                        write_http_resp(&mut sock, "500 Internal Server Error", &[], b"{}").await;
                                        return;
                                    }
                                    let exists = tables.lock().unwrap().get(tname).copied().unwrap_or(false);
                                    if !exists {
                                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                                        return;
                                    }
                                    let loc = format!("s3://my-bkt/wh/{tname}");
                                    let resp = serde_json::json!({
                                        "metadata": make_table_metadata_json(&loc, uuid, &[], None, &HashMap::new()),
                                        "config": {
                                            "s3.endpoint": s3_ep,
                                            "s3.access-key-id": "AK",
                                            "s3.secret-access-key": "SK",
                                            "client.region": "us-east-1"
                                        }
                                    })
                                    .to_string();
                                    write_http_resp(
                                        &mut sock,
                                        "200 OK",
                                        &[("Content-Type", "application/json")],
                                        resp.as_bytes(),
                                    )
                                    .await;
                                }
                                "POST" => {
                                    saw.store(true, Ordering::SeqCst);
                                    if commit_504_then_reload_500 {
                                        write_http_resp(&mut sock, "504 Gateway Timeout", &[], b"{}").await;
                                    } else {
                                        let loc = format!("s3://my-bkt/wh/{tname}");
                                        let resp = serde_json::json!({
                                            "metadata": make_table_metadata_json(&loc, uuid, &[], None, &HashMap::new())
                                        })
                                        .to_string();
                                        write_http_resp(
                                            &mut sock,
                                            "200 OK",
                                            &[("Content-Type", "application/json")],
                                            resp.as_bytes(),
                                        )
                                        .await;
                                    }
                                }
                                "DELETE" => {
                                    ev.lock().unwrap().push(format!("CAT DELETE {path}"));
                                    tables.lock().unwrap().remove(tname);
                                    write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                                }
                                _ => write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await,
                            }
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                        }
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    }
                });
            }
        });

        let url = format!("iceberg://127.0.0.1:{cat_port}/analytics?base=iceberg");
        (url, s3_objs, events, saw_commit, cat_task, s3_task)
    }

    fn simple_ice_plan_and_lane() -> (TablePlan, Lane) {
        use crate::plan::{ColumnPlan, LaneCol};
        let plan = TablePlan {
            engine: "postgres",
            cols: vec![
                ColumnPlan {
                    name: "id".into(),
                    nullable: false,
                    int_pk: true,
                    native_ddl: None,
                    udt: "int8".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
                ColumnPlan {
                    name: "name".into(),
                    nullable: true,
                    int_pk: false,
                    native_ddl: None,
                    udt: "text".into(),
                    precision: None,
                    scale: None,
                    base: None,
                },
            ],
            pk_cols: vec!["id".into()],
            cursor: Some("id".into()),
            cursor_col: None,
            pg_rel: None,
        };
        let lane = Lane {
            format: WireFormat::PgCopyBinary,
            cols: vec![
                LaneCol {
                    delivered: Delivered::Int {
                        bytes: 8,
                        unsigned: false,
                    },
                    select: "\"id\"".into(),
                },
                LaneCol {
                    delivered: Delivered::Text,
                    select: "\"name\"".into(),
                },
            ],
            raw_frames: false,
            push_where: None,
        };
        (plan, lane)
    }

    #[test]
    fn cdc_bootstrap_shutdown_discard_skips_drop_table_and_releases_marker_before_sweep() {
        use crate::sink::{Loader, Sink};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (url, _s3_objs, events, _saw_commit, cat_task, s3_task) =
                spawn_simple_ice_mock(HashMap::new(), HashMap::new(), false).await;
            let conn = IcebergConn::parse(&url).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
            let shape = crate::pipeline::PipeShape {
                chunk: 64 << 10,
                row_group: RowGroup::Mib8,
                pipes: 1,
            };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            sink.is_cdc_bootstrap = true;
            let (plan, lane) = simple_ice_plan_and_lane();
            sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
            assert!(sink.created.is_some(), "prepare must record created table uuid");
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            crate::shutdown::request_process_exit();
            sink.discard().await.unwrap();

            let ev = events.lock().unwrap().clone();
            assert!(
                !ev.iter().any(|e| e.starts_with("CAT DELETE")),
                "shutdown discard must skip drop_table: {ev:?}"
            );
            let marker_del = ev
                .iter()
                .position(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/"))
                .expect("marker delete must run");
            let data_del = ev
                .iter()
                .position(|e| e.starts_with("S3 DELETE ") && e.contains("/data/"))
                .expect("data sweep must run");
            assert!(
                marker_del < data_del,
                "marker release must precede data sweep: {ev:?}"
            );

            cat_task.abort();
            s3_task.abort();
        });
    }

    #[test]
    fn cdc_bootstrap_commit_unknown_skips_sweep_and_drop_table_but_releases_marker() {
        use crate::sink::{Loader, Sink};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (url, s3_objs, events, saw_commit, cat_task, s3_task) =
                spawn_simple_ice_mock(HashMap::new(), HashMap::new(), true).await;
            let conn = IcebergConn::parse(&url).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
            let shape = crate::pipeline::PipeShape {
                chunk: 64 << 10,
                row_group: RowGroup::Mib8,
                pipes: 1,
            };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            sink.is_cdc_bootstrap = true;
            let (plan, lane) = simple_ice_plan_and_lane();
            sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            let err = sink
                .finalize(1, Mode::Replace)
                .await
                .expect_err("ambiguous 504 + failing reload must return Err");
            assert!(!err.to_string().is_empty());
            assert!(saw_commit.load(Ordering::SeqCst));
            sink.discard().await.unwrap();

            let ev = events.lock().unwrap().clone();
            assert!(
                !ev.iter().any(|e| e.starts_with("CAT DELETE")),
                "unknown commit must never drop table: {ev:?}"
            );
            assert!(
                !ev.iter().any(|e| e.starts_with("S3 DELETE ") && e.contains("/data/")),
                "unknown commit must never sweep data files: {ev:?}"
            );
            assert!(
                ev.iter()
                    .any(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/")),
                "unknown commit must always release marker: {ev:?}"
            );
            let objs = s3_objs.lock().unwrap();
            assert!(
                !objs.keys().any(|k| k.contains("metadata/apitap-runs/")),
                "marker must be gone after discard: {:?}",
                objs.keys().collect::<Vec<_>>()
            );
            assert!(objs.keys().any(|k| k.ends_with(".parquet")));

            cat_task.abort();
            s3_task.abort();
        });
    }

    #[test]
    fn bulk_interrupted_commit_sets_commit_unknown_and_skips_s3_sweep() {
        use crate::sink::{Loader, Sink};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let (url, s3_objs, events, saw_commit, cat_task, s3_task) =
                spawn_simple_ice_mock(HashMap::new(), HashMap::new(), false).await;
            let conn = IcebergConn::parse(&url).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
            let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            sink.is_cdc_bootstrap = false;
            let (plan, lane) = simple_ice_plan_and_lane();
            sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            crate::shutdown::request_process_exit();
            crate::shutdown::set_process_exit_at_for_test(
                std::time::Instant::now() - std::time::Duration::from_millis(7100),
            );
            let err = sink.finalize(1, Mode::Replace).await.expect_err("interrupted bulk commit must fail");
            assert_eq!(err.to_string(), format!("transfer: {ICEBERG_COMMIT_UNKNOWN_EXIT_ERR}"));
            assert!(sink.commit_unknown.load(Ordering::Acquire));
            assert!(!saw_commit.load(Ordering::SeqCst));
            sink.discard().await.unwrap();

            let ev = events.lock().unwrap().clone();
            assert!(!ev.iter().any(|e| e.starts_with("CAT DELETE")), "must not drop table: {ev:?}");
            assert!(!ev.iter().any(|e| e.starts_with("S3 DELETE ") && e.contains("/data/")), "must not sweep data files: {ev:?}");
            assert!(ev.iter().any(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/")), "marker must release: {ev:?}");
            let objs = s3_objs.lock().unwrap();
            assert!(!objs.keys().any(|k| k.contains("metadata/apitap-runs/")));
            assert!(objs.keys().any(|k| k.ends_with(".parquet")));

            cat_task.abort();
            s3_task.abort();
        });
    }

    #[test]
    fn bulk_finalize_post_7500ms_releases_marker_via_2s_fallback() {
        use crate::sink::{Loader, Sink};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for elapsed_ms in [7450u64, 9000u64] {
            crate::shutdown::reset_process_exit_for_test();
            rt.block_on(async {
                let (url, s3_objs, events, _saw_commit, cat_task, s3_task) =
                    spawn_simple_ice_mock(HashMap::new(), HashMap::new(), false).await;
                let conn = IcebergConn::parse(&url).await.unwrap();
                let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
                let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
                let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
                sink.is_cdc_bootstrap = false;
                let (plan, lane) = simple_ice_plan_and_lane();
                sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
                let mut loader = sink.loader().await.unwrap();
                loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
                assert_eq!(loader.finish().await.unwrap(), 1);

                crate::shutdown::request_process_exit();
                crate::shutdown::set_process_exit_at_for_test(
                    std::time::Instant::now() - std::time::Duration::from_millis(elapsed_ms),
                );
                let _ = sink.finalize(1, Mode::Replace).await;
                let ev = events.lock().unwrap().clone();
                assert!(
                    ev.iter().any(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/")),
                    "2s floor at t={elapsed_ms}ms must release marker: {ev:?}"
                );
                assert!(
                    !s3_objs.lock().unwrap().keys().any(|k| k.contains("metadata/apitap-runs/")),
                    "marker must be gone at t={elapsed_ms}ms"
                );

                cat_task.abort();
                s3_task.abort();
            });
        }
    }

    #[test]
    fn bootstrap_slot_drop_runs_first_and_releases_marker_on_slot_failure() {
        use crate::sink::{Loader, Sink};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        for with_exit in [true, false] {
            crate::shutdown::reset_process_exit_for_test();
            rt.block_on(async {
                let (url, s3_objs, events, _saw_commit, cat_task, s3_task) =
                    spawn_simple_ice_mock(HashMap::new(), HashMap::new(), false).await;
                let conn = IcebergConn::parse(&url).await.unwrap();
                let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
                let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
                let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
                sink.is_cdc_bootstrap = true;
                let ev_hook = events.clone();
                let ctrl = crate::pipeline::BootstrapCtrl::with_before_release(move || async move {
                    ev_hook.lock().unwrap().push("before_release".into());
                    false
                });
                sink.attach_bootstrap_ctrl(ctrl.clone());
                let (plan, lane) = simple_ice_plan_and_lane();
                sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
                let mut loader = sink.loader().await.unwrap();
                loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
                assert_eq!(loader.finish().await.unwrap(), 1);

                assert!(!ctrl.run_before_release().await);
                if with_exit {
                    crate::shutdown::request_process_exit();
                }
                sink.discard().await.unwrap();

                let ev = events.lock().unwrap().clone();
                let br_idx = ev
                    .iter()
                    .position(|e| e == "before_release")
                    .expect("before_release hook must run");
                let del_idx = ev
                    .iter()
                    .position(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/"))
                    .expect("marker must be released even when slot drop fails");
                assert!(
                    br_idx < del_idx,
                    "slot drop must run strictly before marker release (with_exit={with_exit}): {ev:?}"
                );
                assert!(
                    !s3_objs.lock().unwrap().keys().any(|k| k.contains("metadata/apitap-runs/")),
                    "marker object must be removed (with_exit={with_exit})"
                );

                cat_task.abort();
                s3_task.abort();
            });
        }
    }

    #[test]
    fn bulk_append_conflict_with_moved_watermark_refuses_duplicate_and_cursorless_unknown_keeps_marker() {
        use crate::sink::{Loader, Sink};
        let _guard = crate::shutdown::tests::ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        // Part A: moved apitap.watermark.* on 409 reload refuses duplicate commit.
        rt.block_on(async {
            let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let s3_port = s3_listener.local_addr().unwrap().port();
            let s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
            let s3_objs_srv = s3_objs.clone();
            let s3_task = tokio::spawn(async move {
                while let Ok((mut sock, _)) = s3_listener.accept().await {
                    let objs = s3_objs_srv.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else { return; };
                        let (path, q) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
                        let key = path.trim_start_matches('/');
                        if req.method == "GET" && q.contains("list-type=2") {
                            let body = b"<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>false</IsTruncated></ListBucketResult>";
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/xml")], body).await;
                        } else if req.method == "PUT" {
                            objs.lock().unwrap().insert(key.to_string(), req.body);
                            write_http_resp(&mut sock, "200 OK", &[("ETag", "\"etag\"")], b"").await;
                        } else if req.method == "DELETE" {
                            objs.lock().unwrap().remove(key);
                            write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                        } else if req.method == "GET" {
                            let obj = objs.lock().unwrap().get(key).cloned();
                            match obj {
                                Some(b) => write_http_resp(&mut sock, "200 OK", &[("ETag", "\"etag\"")], &b).await,
                                None => write_http_resp(&mut sock, "404 Not Found", &[], b"").await,
                            }
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    });
                }
            });
            let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let cat_port = cat_listener.local_addr().unwrap().port();
            let commits = Arc::new(AtomicU64::new(0));
            let gets = Arc::new(AtomicU64::new(0));
            let commits_srv = commits.clone();
            let gets_srv = gets.clone();
            let cat_task = tokio::spawn(async move {
                let uuid = "11111111-2222-3333-4444-555555555555";
                let s3_ep = format!("http://127.0.0.1:{s3_port}");
                while let Ok((mut sock, _)) = cat_listener.accept().await {
                    let commits = commits_srv.clone();
                    let gets = gets_srv.clone();
                    let s3_ep = s3_ep.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else { return; };
                        let (path, _) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
                        if req.method == "GET" && path.ends_with("/v1/config") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"overrides\":{},\"defaults\":{}}").await;
                        } else if req.method == "GET" && path.ends_with("/namespaces/analytics") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"namespace\":[\"analytics\"]}").await;
                        } else if req.method == "GET" && path.contains("/tables/") {
                            let n = gets.fetch_add(1, Ordering::SeqCst);
                            let mut props = HashMap::new();
                            props.insert("apitap.watermark.src1".into(), if n <= 1 { "10".into() } else { "20".into() });
                            props.insert("apitap.cursor.src1".into(), "id".into());
                            let resp = serde_json::json!({
                                "metadata": make_table_metadata_json("s3://my-bkt/wh/orders", uuid, &[], None, &props),
                                "config": { "s3.endpoint": s3_ep, "s3.access-key-id": "AK", "s3.secret-access-key": "SK", "client.region": "us-east-1" }
                            }).to_string();
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                        } else if req.method == "POST" && path.contains("/tables/") {
                            commits.fetch_add(1, Ordering::SeqCst);
                            write_http_resp(&mut sock, "409 Conflict", &[("Content-Type", "application/json")], b"{\"error\":{\"message\":\"conflict\",\"type\":\"CommitFailedException\",\"code\":409}}").await;
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    });
                }
            });

            let conn = IcebergConn::parse(&format!("iceberg://127.0.0.1:{cat_port}/analytics?base=iceberg")).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            let (mut plan, lane) = simple_ice_plan_and_lane();
            plan.cursor = Some("id".into());
            sink.dest_state(&mut plan, Mode::Append, "id", "src1").await.unwrap();
            sink.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(15, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            let err = sink.finalize(1, Mode::Append).await.expect_err("moved watermark must abort retry");
            assert!(err.to_string().contains("refusing to duplicate rows"), "unexpected err: {err}");
            assert_eq!(commits.load(Ordering::SeqCst), 1, "must not retry commit after watermark moved");
            assert!(!s3_objs.lock().unwrap().keys().any(|k| k.ends_with(".parquet")), "definite refusal sweeps staged file");

            cat_task.abort();
            s3_task.abort();
        });
        // Part A2: 1st-attempt drift caught at top of attempt loop before any POST.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let s3_port = s3_listener.local_addr().unwrap().port();
            let s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
            let s3_objs_srv = s3_objs.clone();
            let s3_task = tokio::spawn(async move {
                while let Ok((mut sock, _)) = s3_listener.accept().await {
                    let objs = s3_objs_srv.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else { return; };
                        let (path, q) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
                        let key = path.trim_start_matches('/');
                        if req.method == "GET" && q.contains("list-type=2") {
                            let body = b"<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>false</IsTruncated></ListBucketResult>";
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/xml")], body).await;
                        } else if req.method == "PUT" {
                            objs.lock().unwrap().insert(key.to_string(), req.body);
                            write_http_resp(&mut sock, "200 OK", &[("ETag", "\"etag\"")], b"").await;
                        } else if req.method == "DELETE" {
                            objs.lock().unwrap().remove(key);
                            write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                        } else if req.method == "GET" {
                            let obj = objs.lock().unwrap().get(key).cloned();
                            match obj {
                                Some(b) => write_http_resp(&mut sock, "200 OK", &[("ETag", "\"etag\"")], &b).await,
                                None => write_http_resp(&mut sock, "404 Not Found", &[], b"").await,
                            }
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    });
                }
            });
            let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let cat_port = cat_listener.local_addr().unwrap().port();
            let commits = Arc::new(AtomicU64::new(0));
            let commits_srv = commits.clone();
            let cat_task = tokio::spawn(async move {
                let uuid = "11111111-2222-3333-4444-555555555555";
                let s3_ep = format!("http://127.0.0.1:{s3_port}");
                while let Ok((mut sock, _)) = cat_listener.accept().await {
                    let commits = commits_srv.clone();
                    let s3_ep = s3_ep.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else { return; };
                        let (path, _) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
                        if req.method == "GET" && path.ends_with("/v1/config") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"overrides\":{},\"defaults\":{}}").await;
                        } else if req.method == "GET" && path.ends_with("/namespaces/analytics") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"namespace\":[\"analytics\"]}").await;
                        } else if req.method == "GET" && path.contains("/tables/") {
                            let mut props = HashMap::new();
                            props.insert("apitap.watermark.src1".into(), "10".into());
                            props.insert("apitap.cursor.src1".into(), "id".into());
                            let resp = serde_json::json!({
                                "metadata": make_table_metadata_json("s3://my-bkt/wh/orders", uuid, &[], None, &props),
                                "config": { "s3.endpoint": s3_ep, "s3.access-key-id": "AK", "s3.secret-access-key": "SK", "client.region": "us-east-1" }
                            }).to_string();
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                        } else if req.method == "POST" && path.contains("/tables/") {
                            commits.fetch_add(1, Ordering::SeqCst);
                            write_http_resp(&mut sock, "500 Internal Server Error", &[], b"{}").await;
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    });
                }
            });

            let conn = IcebergConn::parse(&format!("iceberg://127.0.0.1:{cat_port}/analytics?base=iceberg")).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            let (mut plan, lane) = simple_ice_plan_and_lane();
            plan.cursor = Some("id".into());
            sink.dest_state(&mut plan, Mode::Append, "id", "src1").await.unwrap();
            sink.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            // Simulate metadata having moved from "5" to "10" before attempt 0.
            sink.initial_wm_prop = Some(Some("5".into()));
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(15, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            let err = sink.finalize(1, Mode::Append).await.expect_err("attempt-0 drift must abort before commit");
            assert!(err.to_string().contains("refusing to duplicate rows"), "unexpected err: {err}");
            assert_eq!(commits.load(Ordering::SeqCst), 0, "must catch drift before first POST");
            assert!(!s3_objs.lock().unwrap().keys().any(|k| k.ends_with(".parquet")), "definite refusal sweeps staged file");

            cat_task.abort();
            s3_task.abort();
        });
        // Part A3: own late-landing 504 snapshot is recognized as Done BEFORE drift check.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let s3_port = s3_listener.local_addr().unwrap().port();
            let s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
            let s3_objs_srv = s3_objs.clone();
            let s3_task = tokio::spawn(async move {
                while let Ok((mut sock, _)) = s3_listener.accept().await {
                    let objs = s3_objs_srv.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else { return; };
                        let (path, q) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
                        let key = path.trim_start_matches('/');
                        if req.method == "GET" && q.contains("list-type=2") {
                            let body = b"<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><IsTruncated>false</IsTruncated></ListBucketResult>";
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/xml")], body).await;
                        } else if req.method == "PUT" {
                            objs.lock().unwrap().insert(key.to_string(), req.body);
                            write_http_resp(&mut sock, "200 OK", &[("ETag", "\"etag\"")], b"").await;
                        } else if req.method == "DELETE" {
                            objs.lock().unwrap().remove(key);
                            write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                        } else if req.method == "GET" {
                            let obj = objs.lock().unwrap().get(key).cloned();
                            match obj {
                                Some(b) => write_http_resp(&mut sock, "200 OK", &[("ETag", "\"etag\"")], &b).await,
                                None => write_http_resp(&mut sock, "404 Not Found", &[], b"").await,
                            }
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    });
                }
            });
            let mut init_props = HashMap::new();
            init_props.insert("apitap.watermark.src1".into(), "10".into());
            init_props.insert("apitap.cursor.src1".into(), "id".into());
            let state = Arc::new(Mutex::new((Vec::<serde_json::Value>::new(), None::<i64>, init_props)));
            let commits = Arc::new(AtomicU64::new(0));
            let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let cat_port = cat_listener.local_addr().unwrap().port();
            let state_srv = state.clone();
            let commits_srv = commits.clone();
            let cat_task = tokio::spawn(async move {
                let uuid = "11111111-2222-3333-4444-555555555555";
                let s3_ep = format!("http://127.0.0.1:{s3_port}");
                while let Ok((mut sock, _)) = cat_listener.accept().await {
                    let state = state_srv.clone();
                    let commits = commits_srv.clone();
                    let s3_ep = s3_ep.clone();
                    tokio::spawn(async move {
                        let Some(req) = read_http_req(&mut sock).await else { return; };
                        let (path, _) = req.target.split_once('?').unwrap_or((req.target.as_str(), ""));
                        if req.method == "GET" && path.ends_with("/v1/config") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"overrides\":{},\"defaults\":{}}").await;
                        } else if req.method == "GET" && path.ends_with("/namespaces/analytics") {
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], b"{\"namespace\":[\"analytics\"]}").await;
                        } else if req.method == "GET" && path.contains("/tables/") {
                            let s = state.lock().unwrap().clone();
                            let resp = serde_json::json!({
                                "metadata": make_table_metadata_json("s3://my-bkt/wh/orders", uuid, &s.0, s.1, &s.2),
                                "config": { "s3.endpoint": s3_ep, "s3.access-key-id": "AK", "s3.secret-access-key": "SK", "client.region": "us-east-1" }
                            }).to_string();
                            write_http_resp(&mut sock, "200 OK", &[("Content-Type", "application/json")], resp.as_bytes()).await;
                        } else if req.method == "POST" && path.contains("/tables/") {
                            commits.fetch_add(1, Ordering::SeqCst);
                            apply_mock_commit(&mut state.lock().unwrap(), &req.body);
                            write_http_resp(&mut sock, "504 Gateway Timeout", &[], b"{}").await;
                        } else {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    });
                }
            });

            let conn = IcebergConn::parse(&format!("iceberg://127.0.0.1:{cat_port}/analytics?base=iceberg")).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            let (mut plan, lane) = simple_ice_plan_and_lane();
            plan.cursor = Some("id".into());
            sink.dest_state(&mut plan, Mode::Append, "id", "src1").await.unwrap();
            sink.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(15, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            sink.finalize(1, Mode::Append).await.expect("own late-landing 504 snapshot must succeed");
            assert_eq!(commits.load(Ordering::SeqCst), 1);

            cat_task.abort();
            s3_task.abort();
        });
        // Part B: cursorless bulk Append with unknown commit on process exit keeps its run marker.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let (url, s3_objs, events, _saw_commit, cat_task, s3_task) =
                spawn_simple_ice_mock(HashMap::new(), HashMap::new(), false).await;
            let conn = IcebergConn::parse(&url).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            sink.is_cdc_bootstrap = false;
            let (mut plan, lane) = simple_ice_plan_and_lane();
            plan.cursor = None;
            sink.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            assert!(sink.cursor.is_none());
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            crate::shutdown::request_process_exit();
            crate::shutdown::set_process_exit_at_for_test(
                std::time::Instant::now() - std::time::Duration::from_millis(7100),
            );
            let err = sink.finalize(1, Mode::Append).await.expect_err("interrupted cursorless append must fail");
            assert_eq!(err.to_string(), format!("transfer: {ICEBERG_COMMIT_UNKNOWN_EXIT_ERR}"));
            assert!(sink.keep_marker_on_unknown.load(Ordering::Acquire));
            sink.discard().await.unwrap();

            let ev = events.lock().unwrap().clone();
            assert!(!ev.iter().any(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/")), "cursorless append unknown must keep marker: {ev:?}");
            assert!(s3_objs.lock().unwrap().keys().any(|k| k.contains("metadata/apitap-runs/")));

            cat_task.abort();
            s3_task.abort();
        });
        // Part C (QA #3): cursorless bulk Append unknown commit WITHOUT process exit releases marker.
        rt.block_on(async {
            crate::shutdown::reset_process_exit_for_test();
            let (url, s3_objs, events, _saw_commit, cat_task, s3_task) =
                spawn_simple_ice_mock(HashMap::new(), HashMap::new(), true).await;
            let conn = IcebergConn::parse(&url).await.unwrap();
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let shape = crate::pipeline::PipeShape { chunk: 64 << 10, row_group: RowGroup::Mib8, pipes: 1 };
            let mut sink = IcebergSink::bind(conn, "orders", shape, &run).unwrap();
            sink.is_cdc_bootstrap = false;
            let (mut plan, lane) = simple_ice_plan_and_lane();
            plan.cursor = None;
            sink.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
            assert!(sink.cursor.is_none());
            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            let _err = sink.finalize(1, Mode::Append).await.expect_err("504+500 unknown commit must fail");
            assert!(sink.commit_unknown.load(Ordering::Acquire));
            assert!(
                !sink.keep_marker_on_unknown.load(Ordering::Acquire),
                "non-exit 5xx on cursorless Append must not keep marker permanently"
            );

            let ev = events.lock().unwrap().clone();
            assert!(
                ev.iter().any(|e| e.starts_with("S3 DELETE ") && e.contains("metadata/apitap-runs/")),
                "non-exit cursorless Append unknown must release marker: {ev:?}"
            );
            let objs = s3_objs.lock().unwrap();
            assert!(!objs.keys().any(|k| k.contains("metadata/apitap-runs/")));
            assert!(objs.keys().any(|k| k.ends_with(".parquet")), "unknown commit must not sweep staged parquet");

            cat_task.abort();
            s3_task.abort();
        });
    }

    #[tokio::test]
    async fn cdc_check_run_markers_refuses_locked_table_and_passes_missing_or_clean() {
        let mut tables = HashMap::new();
        tables.insert("t1".to_string(), true);
        tables.insert("t2".to_string(), false);
        tables.insert("t3".to_string(), true);
        let other = crate::naming::RunId::mint_drain("other-src");
        let blocker = crate::naming::artifact_ident_run(
            "t3",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &other,
        );
        let marker_key = format!("my-bkt/wh/t3/metadata/apitap-runs/{blocker}");
        let mut initial_s3 = HashMap::new();
        initial_s3.insert(marker_key.clone(), b"held".to_vec());

        let (url, s3_objs, _events, _saw_commit, cat_task, s3_task) =
            spawn_simple_ice_mock(tables, initial_s3, false).await;
        let store = crate::logbased::dest_ice::IceStore::connect(&url).await.unwrap();
        let run = crate::naming::RunId::mint_drain("this-src");

        let err = store
            .precheck_bootstrap_locks(&["t1", "t2", "t3"], &run)
            .await
            .expect_err("locked t3 must refuse before any copy");
        assert!(
            matches!(err, Error::Locked(_)),
            "expected Error::Locked, got {err:?}"
        );
        let msg = err.to_string();
        assert!(msg.contains("t3") && msg.contains(&blocker), "{msg}");

        s3_objs.lock().unwrap().remove(&marker_key);
        store
            .precheck_bootstrap_locks(&["t1", "t2", "t3"], &run)
            .await
            .expect("clean/missing tables must pass precheck");

        cat_task.abort();
        s3_task.abort();
    }

    #[tokio::test]
    async fn ice_marker_v2_object_store_if_match_501_fallback_and_deleted_loss() {
        use crate::guard::GuardStore;
        use crate::ice_marker::{
            parse_run_marker_bytes, MarkerRenewer, ParsedRunMarker, RenewOutcome,
            OBJECT_STORE_RENEW_SECS,
        };

        let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_port = s3_listener.local_addr().unwrap().port();
        let objs: Arc<Mutex<HashMap<String, (Vec<u8>, String)>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let puts: Arc<Mutex<Vec<(Option<String>, Vec<u8>)>>> = Arc::new(Mutex::new(Vec::new()));
        let etag_seq = Arc::new(AtomicU64::new(0));
        let objs_srv = Arc::clone(&objs);
        let puts_srv = Arc::clone(&puts);
        let etag_srv = Arc::clone(&etag_seq);
        let s3_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = s3_listener.accept().await {
                let objs = Arc::clone(&objs_srv);
                let puts = Arc::clone(&puts_srv);
                let eseq = Arc::clone(&etag_srv);
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, _q) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    let key = path.trim_start_matches('/');
                    match req.method.as_str() {
                        "PUT" => {
                            let if_match = req.headers.get("if-match").cloned();
                            puts.lock().unwrap().push((if_match.clone(), req.body.clone()));
                            if if_match.as_deref() == Some("\"etag-1\"") {
                                write_http_resp(&mut sock, "501 Not Implemented", &[], b"").await;
                                return;
                            }
                            if let Some(expected) = if_match.as_deref() {
                                let cur = objs
                                    .lock()
                                    .unwrap()
                                    .get(key)
                                    .map(|(_, e)| e.clone());
                                if cur.as_deref() != Some(expected) {
                                    write_http_resp(
                                        &mut sock,
                                        "412 Precondition Failed",
                                        &[],
                                        b"",
                                    )
                                    .await;
                                    return;
                                }
                            }
                            let n = eseq.fetch_add(1, Ordering::SeqCst);
                            let etag = format!("\"etag-{n}\"");
                            objs.lock()
                                .unwrap()
                                .insert(key.to_string(), (req.body, etag.clone()));
                            write_http_resp(&mut sock, "200 OK", &[("ETag", &etag)], b"").await;
                        }
                        "GET" => {
                            let found = objs.lock().unwrap().get(key).cloned();
                            match found {
                                Some((body, etag)) => {
                                    write_http_resp(
                                        &mut sock,
                                        "200 OK",
                                        &[("ETag", &etag)],
                                        &body,
                                    )
                                    .await;
                                }
                                None => {
                                    write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                                }
                            }
                        }
                        _ => {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    }
                });
            }
        });

        let creds = AwsCreds {
            access_key_id: "AK".into(),
            secret_access_key: "SK".into(),
            session_token: None,
        };
        let s3 = IceStorage::S3 {
            conn: S3Conn::from_parts_with_client(
                "my-bkt".into(),
                Some(format!("http://127.0.0.1:{s3_port}")),
                "us-east-1".into(),
                creds,
                crate::http::client(),
            )
            .unwrap(),
            delete_supported: true,
        };
        let guard = IceGuard {
            backend: IceGuardBackend::ObjectStore {
                s3,
                prefix: "wh/orders/metadata/apitap-runs/".into(),
            },
            label: "analytics.orders".into(),
            holder: "holder-1".into(),
            epoch: 0,
            takeover: false,
            catalog_scope: "mock".into(),
            created_etags: Arc::new(Mutex::new(HashMap::new())),
            epoch_conn: None,
        };

        let raw_name = "m1".to_string();
        guard.create_marker(&raw_name).await.unwrap();
        let full_key = "my-bkt/wh/orders/metadata/apitap-runs/m1";
        let initial_bytes = objs.lock().unwrap()[full_key].0.clone();
        match parse_run_marker_bytes(&initial_bytes) {
            ParsedRunMarker::V2(m) => {
                assert_eq!(m.holder, "holder-1");
                assert_eq!(m.epoch, 0);
                assert_eq!(m.seq, 0);
                assert_eq!(m.renew_secs, OBJECT_STORE_RENEW_SECS);
            }
            other => panic!("expected V2 marker, got {other:?}"),
        }

        let renewer = guard.make_renewer(&[raw_name], None).unwrap();
        assert_eq!(renewer.renew(1).await.unwrap(), RenewOutcome::Renewed);
        assert_eq!(renewer.renew(2).await.unwrap(), RenewOutcome::Renewed);
        assert_eq!(renewer.renew(3).await.unwrap(), RenewOutcome::Renewed);

        {
            let recorded = puts.lock().unwrap();
            assert_eq!(recorded.len(), 5, "create + if-match(1) + 501(2) + fallback(2) + uncond(3)");
            assert_eq!(recorded[0].0, None);
            assert_eq!(recorded[1].0.as_deref(), Some("\"etag-0\""));
            assert_eq!(recorded[2].0.as_deref(), Some("\"etag-1\""));
            assert_eq!(recorded[3].0, None);
            assert_eq!(recorded[4].0, None);
            assert_eq!(
                parse_run_marker_bytes(&recorded[4].1).as_v2().map(|m| m.seq),
                Some(3)
            );
        }

        objs.lock().unwrap().remove(full_key);
        let lost = renewer.renew(4).await.unwrap();
        assert!(
            matches!(lost, RenewOutcome::MarkerRemoved(_)),
            "expected MarkerRemoved after delete, got {lost:?}"
        );
        assert_eq!(
            puts.lock().unwrap().len(),
            5,
            "MarkerRemoved must not resurrect marker"
        );
        assert!(!objs.lock().unwrap().contains_key(full_key));

        s3_task.abort();
    }

    #[tokio::test]
    async fn ice_marker_v2_catalog_properties_single_meta_reqs_and_epoch_hook() {
        use crate::guard::GuardStore;
        use crate::ice_marker::{
            parse_run_marker, CatalogEpochHook, MarkerRenewer, ParsedRunMarker, RenewOutcome,
            CATALOG_PROPS_RENEW_SECS,
        };

        let uuid_str = "11111111-2222-3333-4444-555555555555";
        let snap = Snapshot::builder()
            .with_manifest_list("s3://my-bkt/wh/orders/metadata/snap-42.avro".to_string())
            .with_snapshot_id(42)
            .with_sequence_number(1)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .with_timestamp_ms(1_700_000_000_000)
            .build();
        let snap_json = serde_json::to_value(&TableUpdate::AddSnapshot { snapshot: snap })
            .unwrap()["snapshot"]
            .clone();
        let state = Arc::new(Mutex::new((
            vec![snap_json],
            Some(42i64),
            HashMap::<String, String>::new(),
        )));
        let commit_reqs: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));

        let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cat_port = cat_listener.local_addr().unwrap().port();
        let st_srv = Arc::clone(&state);
        let reqs_srv = Arc::clone(&commit_reqs);
        let cat_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = cat_listener.accept().await {
                let st = Arc::clone(&st_srv);
                let reqs_log = Arc::clone(&reqs_srv);
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, _q) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    let loc = "s3://my-bkt/wh/orders";
                    if req.method == "GET" && path.ends_with("/v1/config") {
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{\"defaults\":{},\"overrides\":{}}",
                        )
                        .await;
                    } else if req.method == "GET" && path.ends_with("/tables/orders") {
                        let resp = {
                            let s = st.lock().unwrap();
                            serde_json::json!({
                                "metadata": make_table_metadata_json(loc, uuid_str, &s.0, s.1, &s.2),
                                "config": {}
                            })
                            .to_string()
                        };
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            resp.as_bytes(),
                        )
                        .await;
                    } else if req.method == "POST" && path.ends_with("/tables/orders") {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        reqs_log.lock().unwrap().push(v["requirements"].clone());
                        let resp = {
                            let mut s = st.lock().unwrap();
                            apply_mock_commit(&mut s, &req.body);
                            serde_json::json!({
                                "metadata": make_table_metadata_json(loc, uuid_str, &s.0, s.1, &s.2)
                            })
                            .to_string()
                        };
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            resp.as_bytes(),
                        )
                        .await;
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    }
                });
            }
        });

        let conn = IcebergConn::parse(&format!(
            "iceberg+http://127.0.0.1:{cat_port}/analytics?auth=none"
        ))
        .await
        .unwrap();
        let guard = IceGuard {
            backend: IceGuardBackend::CatalogProperties {
                conn: conn.clone(),
                table: "orders".into(),
                commit_mu: None,
            },
            label: "analytics.orders".into(),
            holder: "holder-cat".into(),
            epoch: 5,
            takeover: false,
            catalog_scope: conn.catalog_scope(),
            created_etags: Arc::new(Mutex::new(HashMap::new())),
            epoch_conn: None,
        };

        let raw_name = "m1".to_string();
        guard.create_marker(&raw_name).await.unwrap();
        {
            let s = state.lock().unwrap();
            let raw_val = s.2.get("apitap.run.m1").unwrap();
            match parse_run_marker(raw_val) {
                ParsedRunMarker::V2(m) => {
                    assert_eq!(m.holder, "holder-cat");
                    assert_eq!(m.epoch, 5);
                    assert_eq!(m.seq, 0);
                    assert_eq!(m.renew_secs, CATALOG_PROPS_RENEW_SECS);
                }
                other => panic!("expected V2 catalog marker, got {other:?}"),
            }
        }

        let renewer = guard.make_renewer(&[raw_name.clone()], None).unwrap();
        assert_eq!(renewer.renew(1).await.unwrap(), RenewOutcome::Renewed);
        {
            let expected_reqs = serde_json::to_value([
                TableRequirement::UuidMatch {
                    uuid: uuid::Uuid::parse_str(uuid_str).unwrap(),
                },
                TableRequirement::RefSnapshotIdMatch {
                    r#ref: MAIN_BRANCH.to_string(),
                    snapshot_id: Some(42),
                },
            ])
            .unwrap();
            let reqs = commit_reqs.lock().unwrap();
            assert_eq!(reqs.len(), 2, "create + renew(1)");
            assert_eq!(reqs[1], expected_reqs);
        }
        assert_eq!(
            parse_run_marker(state.lock().unwrap().2.get("apitap.run.m1").unwrap())
                .as_v2()
                .map(|m| m.seq),
            Some(1)
        );

        let commits_before = commit_reqs.lock().unwrap().len();
        let hook: CatalogEpochHook =
            Arc::new(|_props| Err(Error::Fenced("fenced by epoch 2".into())));
        let fenced_renewer = guard.make_renewer(&[raw_name.clone()], Some(hook)).unwrap();
        let outcome = fenced_renewer.renew(2).await.unwrap();
        assert_eq!(outcome, RenewOutcome::Fenced("fenced by epoch 2".into()));
        assert_eq!(
            commit_reqs.lock().unwrap().len(),
            commits_before,
            "epoch hook failure must abort before POST commit_table"
        );

        // Corrupt apitap.epoch must propagate as a normal Error::Transfer, NOT RenewOutcome::Fenced.
        state
            .lock()
            .unwrap()
            .2
            .insert(crate::ice_marker::EPOCH_PROP_KEY.into(), "not-a-valid-epoch".into());
        let corrupt_lease = crate::ice_marker::EpochLease::new(5, "holder-cat").unwrap();
        let corrupt_hook = crate::ice_marker::epoch_hook_for(&corrupt_lease);
        let corrupt_renewer = guard
            .make_renewer(&[raw_name], Some(corrupt_hook))
            .unwrap();
        let corrupt_err = corrupt_renewer
            .renew(3)
            .await
            .expect_err("corrupt apitap.epoch must return Err, not RenewOutcome::Fenced");
        assert!(
            matches!(corrupt_err, Error::Transfer(_)),
            "expected Error::Transfer for corrupt apitap.epoch, got {corrupt_err:?}"
        );
        assert_eq!(
            commit_reqs.lock().unwrap().len(),
            commits_before,
            "corrupt apitap.epoch must abort before POST commit_table"
        );

        cat_task.abort();
    }

    type MockTblState = (Vec<serde_json::Value>, Option<i64>, HashMap<String, String>);

    #[derive(Clone, Default)]
    struct MockConflictHook {
        /// When set, the next `POST /tables/{t}` returns 409 and runs this state change.
        kind: Arc<Mutex<Option<MockConflictKind>>>,
    }

    #[derive(Clone)]
    enum MockConflictKind {
        AdvanceEpoch(String),
        AdvanceMainSnapshot { new_snap_id: i64 },
        InjectSnapshot(serde_json::Value),
        PlainConflict409,
        Timeout504,
        Timeout504Landed,
    }

    struct Commit2Mock {
        cat_url: String,
        s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        tables: Arc<Mutex<HashMap<String, MockTblState>>>,
        events: Arc<Mutex<Vec<String>>>,
        commit_bodies: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
        commit_conflicts: Arc<AtomicU64>,
        max_concurrent_commits: Arc<std::sync::atomic::AtomicUsize>,
        commit_in_flight: Arc<std::sync::atomic::AtomicUsize>,
        s3_renewals_during_commit: Arc<AtomicU64>,
        conflict_hook: MockConflictHook,
        create_409_props: Arc<Mutex<Option<HashMap<String, String>>>>,
        commit_delay: Arc<Mutex<std::time::Duration>>,
        fail_concurrent_commit_409: Arc<std::sync::atomic::AtomicBool>,
        vanish_key_on_get: Arc<Mutex<Option<String>>>,
        cat_task: tokio::task::JoinHandle<()>,
        s3_task: tokio::task::JoinHandle<()>,
    }

    impl Drop for Commit2Mock {
        fn drop(&mut self) {
            self.cat_task.abort();
            self.s3_task.abort();
        }
    }

    async fn spawn_commit2_mock(bucket: &str) -> Commit2Mock {
        let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s3_port = s3_listener.local_addr().unwrap().port();
        let s3_ep = format!("http://127.0.0.1:{s3_port}");
        let s3_objs: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let commit_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let s3_renewals_during_commit = Arc::new(AtomicU64::new(0));
        let etag_seq = Arc::new(AtomicU64::new(1));
        let vanish_key_on_get: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

        let s3_objs_srv = Arc::clone(&s3_objs);
        let s3_ev = Arc::clone(&events);
        let s3_cif = Arc::clone(&commit_in_flight);
        let s3_rdc = Arc::clone(&s3_renewals_during_commit);
        let s3_etag = Arc::clone(&etag_seq);
        let s3_vanish = Arc::clone(&vanish_key_on_get);
        let s3_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = s3_listener.accept().await {
                let objs = Arc::clone(&s3_objs_srv);
                let ev = Arc::clone(&s3_ev);
                let cif = Arc::clone(&s3_cif);
                let rdc = Arc::clone(&s3_rdc);
                let eseq = Arc::clone(&s3_etag);
                let vanish = Arc::clone(&s3_vanish);
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, query) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    let key = path.trim_start_matches('/');
                    match req.method.as_str() {
                        "GET" if query.contains("uploads") => {
                            write_http_resp(
                                &mut sock,
                                "200 OK",
                                &[],
                                b"<ListMultipartUploadsResult><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>",
                            )
                            .await;
                        }
                        "GET" if query.contains("list-type=2") => {
                            let prefix = query
                                .split('&')
                                .find_map(|p| p.strip_prefix("prefix="))
                                .and_then(|v| dec(v).ok())
                                .unwrap_or_default();
                            let bkt = key.trim_end_matches('/');
                            let full_prefix = format!("{bkt}/{prefix}");
                            let keys: Vec<String> = objs
                                .lock()
                                .unwrap()
                                .keys()
                                .filter(|k| k.starts_with(&full_prefix))
                                .map(|k| {
                                    k.strip_prefix(&format!("{bkt}/")).unwrap_or(k).to_string()
                                })
                                .collect();
                            let mut xml =
                                String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
                            for k in keys {
                                xml.push_str(&format!("<Contents><Key>{k}</Key></Contents>"));
                            }
                            xml.push_str("</ListBucketResult>");
                            write_http_resp(&mut sock, "200 OK", &[], xml.as_bytes()).await;
                        }
                        "GET" => {
                            let vanished = vanish
                                .lock()
                                .unwrap()
                                .as_deref()
                                .is_some_and(|v| v == key);
                            if vanished {
                                write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                                return;
                            }
                            let found = objs.lock().unwrap().get(key).cloned();
                            match found {
                                Some(body) => {
                                    let slice = if let Some(r) = req
                                        .headers
                                        .get("range")
                                        .and_then(|v| v.strip_prefix("bytes="))
                                        .and_then(|v| v.split_once('-'))
                                    {
                                        let start = r.0.parse::<usize>().unwrap_or(0).min(body.len());
                                        let end = r
                                            .1
                                            .parse::<usize>()
                                            .map(|e| (e + 1).min(body.len()))
                                            .unwrap_or(body.len());
                                        if start <= end {
                                            &body[start..end]
                                        } else {
                                            &body[..]
                                        }
                                    } else {
                                        &body[..]
                                    };
                                    write_http_resp(
                                        &mut sock,
                                        "200 OK",
                                        &[("ETag", "\"etag-cur\"")],
                                        slice,
                                    )
                                    .await;
                                }
                                None => {
                                    write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                                }
                            }
                        }
                        "PUT" => {
                            ev.lock().unwrap().push(format!("S3 PUT {key}"));
                            if key.contains("metadata/apitap-runs/")
                                && cif.load(Ordering::SeqCst) > 0
                            {
                                rdc.fetch_add(1, Ordering::SeqCst);
                            }
                            objs.lock().unwrap().insert(key.to_string(), req.body);
                            let n = eseq.fetch_add(1, Ordering::SeqCst);
                            let etag = format!("\"etag-{n}\"");
                            write_http_resp(&mut sock, "200 OK", &[("ETag", &etag)], b"").await;
                        }
                        "DELETE" => {
                            ev.lock().unwrap().push(format!("S3 DELETE {key}"));
                            objs.lock().unwrap().remove(key);
                            write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                        }
                        _ => {
                            write_http_resp(&mut sock, "404 Not Found", &[], b"").await;
                        }
                    }
                });
            }
        });

        let cat_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cat_port = cat_listener.local_addr().unwrap().port();
        let tables: Arc<Mutex<HashMap<String, MockTblState>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let commit_bodies: Arc<Mutex<Vec<(String, serde_json::Value)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let commit_conflicts = Arc::new(AtomicU64::new(0));
        let max_concurrent_commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let conflict_hook = MockConflictHook::default();
        let create_409_props: Arc<Mutex<Option<HashMap<String, String>>>> =
            Arc::new(Mutex::new(None));
        let commit_delay = Arc::new(Mutex::new(std::time::Duration::ZERO));
        let fail_concurrent_commit_409 = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let bucket_s = bucket.to_string();

        let tbl_srv = Arc::clone(&tables);
        let ev_srv = Arc::clone(&events);
        let cb_srv = Arc::clone(&commit_bodies);
        let cc_srv = Arc::clone(&commit_conflicts);
        let max_srv = Arc::clone(&max_concurrent_commits);
        let cif_srv = Arc::clone(&commit_in_flight);
        let ch_srv = conflict_hook.clone();
        let c409_srv = Arc::clone(&create_409_props);
        let delay_srv = Arc::clone(&commit_delay);
        let fc_srv = Arc::clone(&fail_concurrent_commit_409);
        let s3_ep_srv = s3_ep.clone();
        let cat_task = tokio::spawn(async move {
            while let Ok((mut sock, _)) = cat_listener.accept().await {
                let tbls = Arc::clone(&tbl_srv);
                let ev = Arc::clone(&ev_srv);
                let cb = Arc::clone(&cb_srv);
                let cc = Arc::clone(&cc_srv);
                let max_c = Arc::clone(&max_srv);
                let cif = Arc::clone(&cif_srv);
                let ch = ch_srv.clone();
                let c409 = Arc::clone(&c409_srv);
                let delay = Arc::clone(&delay_srv);
                let fc = Arc::clone(&fc_srv);
                let bkt = bucket_s.clone();
                let s3_endpoint = s3_ep_srv.clone();
                tokio::spawn(async move {
                    let Some(req) = read_http_req(&mut sock).await else {
                        return;
                    };
                    let (path, _q) = req
                        .target
                        .split_once('?')
                        .unwrap_or((req.target.as_str(), ""));
                    let uuid_for = |t: &str| {
                        let mut h: u128 = 0x1111_2222_3333_4444_5555_6666_7777_8888;
                        for b in t.bytes() {
                            h = h.wrapping_mul(1099511628211).wrapping_add(b as u128);
                        }
                        uuid::Uuid::from_u128(h).to_string()
                    };
                    let cfg_json = serde_json::json!({
                        "s3.endpoint": s3_endpoint,
                        "s3.access-key-id": "AK",
                        "s3.secret-access-key": "SK",
                        "client.region": "us-east-1"
                    });
                    if req.method == "GET" && path.ends_with("/v1/config") {
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{\"defaults\":{},\"overrides\":{}}",
                        )
                        .await;
                    } else if req.method == "GET" && path.ends_with("/namespaces/analytics") {
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            b"{\"namespace\":[\"analytics\"]}",
                        )
                        .await;
                    } else if req.method == "POST" && path.ends_with("/tables") {
                        let v: serde_json::Value = serde_json::from_slice(&req.body).unwrap();
                        let tname = v["name"].as_str().unwrap_or("orders").to_string();
                        let existing_props = c409.lock().unwrap().take();
                        if let Some(existing_props) = existing_props {
                            ev.lock().unwrap().push(format!("CAT CREATE 409 {tname}"));
                            tbls.lock()
                                .unwrap()
                                .insert(tname, (Vec::new(), None, existing_props));
                            write_http_resp(
                                &mut sock,
                                "409 Conflict",
                                &[("Content-Type", "application/json")],
                                b"{\"error\":{\"code\":409,\"message\":\"already exists\"}}",
                            )
                            .await;
                            return;
                        }
                        let mut props = HashMap::new();
                        if let Some(obj) = v["properties"].as_object() {
                            for (k, val) in obj {
                                if let Some(s) = val.as_str() {
                                    props.insert(k.clone(), s.to_string());
                                }
                            }
                        }
                        let loc = format!("s3://{bkt}/wh/{tname}");
                        let uid = uuid_for(&tname);
                        tbls.lock()
                            .unwrap()
                            .insert(tname.clone(), (Vec::new(), None, props.clone()));
                        ev.lock().unwrap().push(format!("CAT CREATE {tname}"));
                        let resp = serde_json::json!({
                            "metadata": make_table_metadata_json(&loc, &uid, &[], None, &props),
                            "config": cfg_json
                        })
                        .to_string();
                        write_http_resp(
                            &mut sock,
                            "200 OK",
                            &[("Content-Type", "application/json")],
                            resp.as_bytes(),
                        )
                        .await;
                    } else if let Some(idx) = path.find("/tables/") {
                        let tname = &path[idx + "/tables/".len()..];
                        let loc = format!("s3://{bkt}/wh/{tname}");
                        let uid = uuid_for(tname);
                        match req.method.as_str() {
                            "GET" => {
                                let found = tbls.lock().unwrap().get(tname).cloned();
                                match found {
                                    Some(s) => {
                                        let resp = serde_json::json!({
                                            "metadata": make_table_metadata_json(&loc, &uid, &s.0, s.1, &s.2),
                                            "config": cfg_json
                                        })
                                        .to_string();
                                        write_http_resp(
                                            &mut sock,
                                            "200 OK",
                                            &[("Content-Type", "application/json")],
                                            resp.as_bytes(),
                                        )
                                        .await;
                                    }
                                    None => {
                                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}")
                                            .await;
                                    }
                                }
                            }
                            "POST" => {
                                let cur = cif.fetch_add(1, Ordering::SeqCst) + 1;
                                max_c.fetch_max(cur, Ordering::SeqCst);
                                let d = *delay.lock().unwrap();
                                if !d.is_zero() {
                                    tokio::time::sleep(d).await;
                                }
                                let v: serde_json::Value =
                                    serde_json::from_slice(&req.body).unwrap();
                                cb.lock().unwrap().push((tname.to_string(), v.clone()));
                                ev.lock().unwrap().push(format!("CAT POST {tname}"));
                                if fc.load(Ordering::SeqCst) && cur > 1 {
                                    cc.fetch_add(1, Ordering::SeqCst);
                                    cif.fetch_sub(1, Ordering::SeqCst);
                                    write_http_resp(
                                        &mut sock,
                                        "409 Conflict",
                                        &[("Content-Type", "application/json")],
                                        b"{\"error\":{\"code\":409,\"message\":\"concurrent commit\"}}",
                                    )
                                    .await;
                                    return;
                                }
                                let injected = ch.kind.lock().unwrap().take();
                                if let Some(kind) = injected {
                                    match kind {
                                        MockConflictKind::Timeout504 => {
                                            cif.fetch_sub(1, Ordering::SeqCst);
                                            write_http_resp(
                                                &mut sock,
                                                "504 Gateway Timeout",
                                                &[("Content-Type", "application/json")],
                                                b"{\"error\":{\"code\":504,\"message\":\"gateway timeout\"}}",
                                            )
                                            .await;
                                            return;
                                        }
                                        MockConflictKind::Timeout504Landed => {
                                            {
                                                let mut map = tbls.lock().unwrap();
                                                let s = map.entry(tname.to_string()).or_default();
                                                apply_mock_commit(s, &req.body);
                                            }
                                            cif.fetch_sub(1, Ordering::SeqCst);
                                            write_http_resp(
                                                &mut sock,
                                                "504 Gateway Timeout",
                                                &[("Content-Type", "application/json")],
                                                b"{\"error\":{\"code\":504,\"message\":\"gateway timeout\"}}",
                                            )
                                            .await;
                                            return;
                                        }
                                        MockConflictKind::PlainConflict409 => {
                                            cc.fetch_add(1, Ordering::SeqCst);
                                            cif.fetch_sub(1, Ordering::SeqCst);
                                            write_http_resp(
                                                &mut sock,
                                                "409 Conflict",
                                                &[("Content-Type", "application/json")],
                                                b"{\"error\":{\"code\":409,\"message\":\"conflict\"}}",
                                            )
                                            .await;
                                            return;
                                        }
                                        MockConflictKind::AdvanceEpoch(val) => {
                                            let mut map = tbls.lock().unwrap();
                                            if let Some(s) = map.get_mut(tname) {
                                                s.2.insert(
                                                    crate::ice_marker::EPOCH_PROP_KEY.into(),
                                                    val,
                                                );
                                            }
                                            drop(map);
                                        }
                                        MockConflictKind::AdvanceMainSnapshot { new_snap_id } => {
                                            let mut map = tbls.lock().unwrap();
                                            if let Some(s) = map.get_mut(tname) {
                                                let mut snap = s.0.last().cloned().unwrap();
                                                snap["snapshot-id"] =
                                                    serde_json::json!(new_snap_id);
                                                s.0.push(snap);
                                                s.1 = Some(new_snap_id);
                                            }
                                            drop(map);
                                        }
                                        MockConflictKind::InjectSnapshot(snap) => {
                                            let new_id = snap["snapshot-id"].as_i64().unwrap();
                                            let mut map = tbls.lock().unwrap();
                                            if let Some(s) = map.get_mut(tname) {
                                                s.0.push(snap);
                                                s.1 = Some(new_id);
                                            }
                                            drop(map);
                                        }
                                    }
                                    cc.fetch_add(1, Ordering::SeqCst);
                                    cif.fetch_sub(1, Ordering::SeqCst);
                                    write_http_resp(
                                        &mut sock,
                                        "409 Conflict",
                                        &[("Content-Type", "application/json")],
                                        b"{\"error\":{\"code\":409,\"message\":\"conflict\"}}",
                                    )
                                    .await;
                                    return;
                                }
                                let resp = {
                                    let mut map = tbls.lock().unwrap();
                                    let s = map.entry(tname.to_string()).or_default();
                                    apply_mock_commit(s, &req.body);
                                    serde_json::json!({
                                        "metadata": make_table_metadata_json(&loc, &uid, &s.0, s.1, &s.2)
                                    })
                                    .to_string()
                                };
                                cif.fetch_sub(1, Ordering::SeqCst);
                                write_http_resp(
                                    &mut sock,
                                    "200 OK",
                                    &[("Content-Type", "application/json")],
                                    resp.as_bytes(),
                                )
                                .await;
                            }
                            "DELETE" => {
                                ev.lock().unwrap().push(format!("CAT DELETE {tname}"));
                                tbls.lock().unwrap().remove(tname);
                                write_http_resp(&mut sock, "204 No Content", &[], b"").await;
                            }
                            _ => write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await,
                        }
                    } else {
                        write_http_resp(&mut sock, "404 Not Found", &[], b"{}").await;
                    }
                });
            }
        });

        Commit2Mock {
            cat_url: format!("iceberg+http://127.0.0.1:{cat_port}/analytics?auth=none"),
            s3_objs,
            tables,
            events,
            commit_bodies,
            commit_conflicts,
            max_concurrent_commits,
            commit_in_flight,
            s3_renewals_during_commit,
            conflict_hook,
            create_409_props,
            commit_delay,
            fail_concurrent_commit_409,
            vanish_key_on_get,
            cat_task,
            s3_task,
        }
    }

    #[test]
    fn epoch_fence_commit_on_empty_and_populated_table_and_409_semantics() {
        run_iceberg_test_under_pe_guard(epoch_fence_commit_on_empty_and_populated_table_and_409_semantics_inner());
    }
    async fn epoch_fence_commit_on_empty_and_populated_table_and_409_semantics_inner() {
        use crate::ice_marker::{EpochLease, RunMarkerV2, EPOCH_PROP_KEY, OBJECT_STORE_RENEW_SECS};
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();

        // A. Empty 0-snapshot table.
        mock.tables
            .lock()
            .unwrap()
            .insert("t_empty".into(), (Vec::new(), None, HashMap::new()));
        let lease_empty = EpochLease::new(2, "h-new").unwrap();
        let fenced_empty = fence_table_epoch(&conn, "t_empty", &lease_empty)
            .await
            .unwrap();
        assert_eq!(
            fenced_empty.metadata.properties().get(EPOCH_PROP_KEY).map(String::as_str),
            Some("2:h-new")
        );
        {
            let bodies = mock.commit_bodies.lock().unwrap();
            assert_eq!(bodies.len(), 1);
            assert_eq!(bodies[0].0, "t_empty");
            let reqs = bodies[0].1["requirements"].as_array().unwrap();
            assert!(reqs.iter().any(|r| r["type"] == "assert-table-uuid"));
            let ref_req = reqs
                .iter()
                .find(|r| r["type"] == "assert-ref-snapshot-id")
                .expect("RefSnapshotIdMatch required");
            assert_eq!(ref_req["ref"], "main");
            assert!(ref_req.get("snapshot-id").is_none_or(|v| v.is_null()));
            let upds = bodies[0].1["updates"].as_array().unwrap();
            let add_snap = upds
                .iter()
                .find(|u| u["action"] == "add-snapshot")
                .expect("AddSnapshot required");
            assert_eq!(add_snap["snapshot"]["summary"]["operation"], "append");
            assert_eq!(
                add_snap["snapshot"]["summary"]["added-data-files"],
                "0"
            );
            assert_eq!(add_snap["snapshot"]["summary"]["added-records"], "0");
            assert_eq!(add_snap["snapshot"]["summary"]["added-files-size"], "0");
            assert_eq!(
                add_snap["snapshot"]["summary"]["changed-partition-count"],
                "0"
            );
            for k in [
                "total-data-files",
                "total-files-size",
                "total-records",
                "total-delete-files",
                "total-position-deletes",
                "total-equality-deletes",
            ] {
                assert_eq!(
                    add_snap["snapshot"]["summary"][k], "0",
                    "empty 0-snapshot table fence must write {k}=0"
                );
            }
            assert!(upds.iter().any(|u| u["action"] == "set-snapshot-ref"));
            let set_p = upds
                .iter()
                .find(|u| u["action"] == "set-properties")
                .expect("SetProperties required");
            assert_eq!(set_p["updates"][EPOCH_PROP_KEY], "2:h-new");
        }

        // B. Populated table (1 real data snapshot without total-* -> must NOT invent total-* = "0").
        let run1 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink = IcebergSink::bind(conn.clone(), "t_pop", shape, &run1).unwrap();
        sink.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut loader = sink.loader().await.unwrap();
        loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
        assert_eq!(loader.finish().await.unwrap(), 1);
        sink.finalize(1, Mode::Replace).await.unwrap();
        let snap1_id = mock.tables.lock().unwrap()["t_pop"].1.unwrap();

        let bodies_before_pop_fence = mock.commit_bodies.lock().unwrap().len();
        let lease_pop = EpochLease::new(3, "h-pop").unwrap();
        let fenced_pop = fence_table_epoch(&conn, "t_pop", &lease_pop)
            .await
            .unwrap();
        let fence_snap = fenced_pop.metadata.current_snapshot().unwrap();
        assert!(
            !fence_snap.summary().additional_properties.contains_key("total-records"),
            "populated parent without total-records must not invent total-records=0"
        );
        let fence_list_key = uri_key(fence_snap.manifest_list()).unwrap();
        let fence_list_bytes = mock.s3_objs.lock().unwrap()[&format!("my-bkt/{fence_list_key}")].clone();
        let parsed_list =
            ManifestList::parse_with_version(&fence_list_bytes, fenced_pop.metadata.format_version())
                .unwrap();
        assert_eq!(parsed_list.entries().len(), 1, "existing manifest must be carried over");
        {
            let bodies = mock.commit_bodies.lock().unwrap();
            let reqs = bodies[bodies_before_pop_fence].1["requirements"].as_array().unwrap();
            let ref_req = reqs
                .iter()
                .find(|r| r["type"] == "assert-ref-snapshot-id")
                .unwrap();
            assert_eq!(ref_req["snapshot-id"], serde_json::json!(snap1_id));
        }

        // B2. Populated table WITH existing total-* keys -> copied forward verbatim.
        let with_totals_snap = Snapshot::builder()
            .with_manifest_list(fence_snap.manifest_list().to_string())
            .with_snapshot_id(777)
            .with_sequence_number(1)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([
                    ("total-records".into(), "12345".into()),
                    ("total-data-files".into(), "7".into()),
                    ("total-files-size".into(), "99999".into()),
                ]),
            })
            .with_schema_id(0)
            .with_timestamp_ms(1_700_000_000_000)
            .build();
        let with_totals_json =
            serde_json::to_value(&TableUpdate::AddSnapshot { snapshot: with_totals_snap })
                .unwrap()["snapshot"]
                .clone();
        mock.tables.lock().unwrap().insert(
            "t_totals".into(),
            (
                vec![with_totals_json],
                Some(777),
                HashMap::from([(EPOCH_PROP_KEY.into(), "1:old".into())]),
            ),
        );
        let fenced_totals = fence_table_epoch(&conn, "t_totals", &EpochLease::new(2, "h-tot").unwrap())
            .await
            .unwrap();
        let tot_props = &fenced_totals
            .metadata
            .current_snapshot()
            .unwrap()
            .summary()
            .additional_properties;
        assert_eq!(tot_props.get("total-records").map(String::as_str), Some("12345"));
        assert_eq!(tot_props.get("total-data-files").map(String::as_str), Some("7"));
        assert_eq!(tot_props.get("total-files-size").map(String::as_str), Some("99999"));
        assert!(
            !tot_props.contains_key("total-delete-files"),
            "missing total-* key on populated parent must not be invented as 0"
        );

        // B3. Corrupt apitap.epoch must return non-Fenced Error::Transfer.
        mock.tables.lock().unwrap().insert(
            "t_corrupt".into(),
            (
                Vec::new(),
                None,
                HashMap::from([(EPOCH_PROP_KEY.into(), "bad-value".into())]),
            ),
        );
        let corrupt_err = fence_table_epoch(&conn, "t_corrupt", &EpochLease::new(2, "h-ok").unwrap())
            .await
            .err()
            .expect("corrupt apitap.epoch must fail");
        assert!(
            matches!(corrupt_err, Error::Transfer(_)),
            "corrupt apitap.epoch must return Error::Transfer, not Error::Fenced: {corrupt_err:?}"
        );

        // C. 409 Conflict where rival advanced apitap.epoch -> immediate Error::Fenced, NO retry.
        let bodies_before_c = mock.commit_bodies.lock().unwrap().len();
        *mock.conflict_hook.kind.lock().unwrap() =
            Some(MockConflictKind::AdvanceEpoch("99:rival".into()));
        let err = fence_table_epoch(&conn, "t_pop", &EpochLease::new(4, "h-lose").unwrap())
            .await
            .err()
            .expect("must fence");
        assert!(matches!(err, Error::Fenced(_)), "expected Fenced, got {err:?}");
        assert_eq!(
            mock.commit_bodies.lock().unwrap().len(),
            bodies_before_c + 1,
            "fenced 409 must not issue a second commit retry"
        );

        // D. 409 Conflict where main advanced WITHOUT losing apitap.epoch -> reload & retry succeeds.
        mock.tables
            .lock()
            .unwrap()
            .get_mut("t_pop")
            .unwrap()
            .2
            .insert(EPOCH_PROP_KEY.into(), "3:h-pop".into());
        let bodies_before_d = mock.commit_bodies.lock().unwrap().len();
        *mock.conflict_hook.kind.lock().unwrap() =
            Some(MockConflictKind::AdvanceMainSnapshot { new_snap_id: 9999 });
        let fenced_retry = fence_table_epoch(&conn, "t_pop", &EpochLease::new(4, "h-win").unwrap())
            .await
            .unwrap();
        assert_eq!(
            fenced_retry.metadata.properties().get(EPOCH_PROP_KEY).map(String::as_str),
            Some("4:h-win")
        );
        {
            let bodies = mock.commit_bodies.lock().unwrap();
            assert_eq!(bodies.len(), bodies_before_d + 2);
            let retry_reqs = bodies[bodies_before_d + 1].1["requirements"].as_array().unwrap();
            let ref_req = retry_reqs
                .iter()
                .find(|r| r["type"] == "assert-ref-snapshot-id")
                .unwrap();
            assert_eq!(ref_req["snapshot-id"], serde_json::json!(9999));
        }

        // E. compute_group_next_epoch across existing tables, missing table (=0), and v:2 marker.
        let m7 = RunMarkerV2::new("other", 7, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        mock.s3_objs.lock().unwrap().insert(
            "my-bkt/wh/t_empty/metadata/apitap-runs/m1".into(),
            m7.to_json_bytes(),
        );
        let next = compute_group_next_epoch(&conn, &["t_pop", "t_missing", "t_empty"])
            .await
            .unwrap();
        assert_eq!(next, 8);
    }

    #[test]
    fn create_table_409_own_holder_fenced_and_won_paths() {
        run_iceberg_test_under_pe_guard(create_table_409_own_holder_fenced_and_won_paths_inner());
    }
    async fn create_table_409_own_holder_fenced_and_won_paths_inner() {
        use crate::ice_marker::{EpochLease, EPOCH_PROP_KEY};
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();

        // (a) Own (epoch, holder) on 409 -> proceeds without extra fence commit.
        *mock.create_409_props.lock().unwrap() =
            Some(HashMap::from([(EPOCH_PROP_KEY.into(), "5:own-holder".into())]));
        let run_a = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink_a = IcebergSink::bind(conn.clone(), "t_own", shape, &run_a).unwrap();
        sink_a.set_epoch_lease(EpochLease::new(5, "own-holder").unwrap());
        sink_a.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut la = sink_a.loader().await.unwrap();
        la.send(pgcopy_int_text_rows(&[(1, "a")])).await.unwrap();
        assert_eq!(la.finish().await.unwrap(), 1);
        sink_a.finalize(1, Mode::Replace).await.unwrap();
        assert_eq!(
            mock.tables.lock().unwrap()["t_own"].0.len(),
            1,
            "own-holder 409 must not add a redundant fence snapshot"
        );

        // (b) Higher or equal other holder on 409 -> immediate Error::Fenced, zero copy/drop.
        for rival in ["6:rival", "5:rival"] {
            mock.events.lock().unwrap().clear();
            *mock.create_409_props.lock().unwrap() =
                Some(HashMap::from([(EPOCH_PROP_KEY.into(), rival.into())]));
            let run_b = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
            let tbl = if rival.starts_with('6') { "t_hi" } else { "t_eq" };
            let mut sink_b = IcebergSink::bind(conn.clone(), tbl, shape, &run_b).unwrap();
            sink_b.set_epoch_lease(EpochLease::new(5, "me").unwrap());
            let err = sink_b
                .prepare(&plan, &lane, false, Mode::Replace)
                .await
                .err()
                .expect("rival 409 must fence");
            assert!(matches!(err, Error::Fenced(_)), "expected Fenced for {rival}, got {err:?}");
            let ev = mock.events.lock().unwrap().clone();
            assert!(!ev.iter().any(|e| e.starts_with("S3 PUT")), "{ev:?}");
            assert!(!ev.iter().any(|e| e.starts_with("CAT DELETE")), "{ev:?}");
        }

        // (c) Lower/absent epoch on 409 -> fence commit runs BEFORE own marker & copy.
        mock.events.lock().unwrap().clear();
        *mock.create_409_props.lock().unwrap() =
            Some(HashMap::from([(EPOCH_PROP_KEY.into(), "3:old".into())]));
        let run_c = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink_c = IcebergSink::bind(conn.clone(), "t_won", shape, &run_c).unwrap();
        sink_c.set_epoch_lease(EpochLease::new(5, "winner").unwrap());
        sink_c.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut lc = sink_c.loader().await.unwrap();
        lc.send(pgcopy_int_text_rows(&[(2, "b")])).await.unwrap();
        assert_eq!(lc.finish().await.unwrap(), 1);
        sink_c.finalize(1, Mode::Replace).await.unwrap();

        let ev = mock.events.lock().unwrap().clone();
        let fence_pos = ev.iter().position(|e| e == "CAT POST t_won").unwrap();
        let marker_pos = ev
            .iter()
            .position(|e| e.starts_with("S3 PUT ") && e.contains("t_won/metadata/apitap-runs/"))
            .unwrap();
        assert!(
            fence_pos < marker_pos,
            "fence must precede own marker write: {ev:?}"
        );
        let tbls = mock.tables.lock().unwrap();
        let st = &tbls["t_won"];
        assert_eq!(st.0.len(), 2, "fence snapshot + data snapshot");
        assert_eq!(st.2.get(EPOCH_PROP_KEY).map(String::as_str), Some("5:winner"));
    }

    #[test]
    fn keeper_fenced_aborts_inflight_loader_early_while_marker_removed_does_not() {
        run_iceberg_test_under_pe_guard(keeper_fenced_aborts_inflight_loader_early_while_marker_removed_does_not_inner());
    }
    async fn keeper_fenced_aborts_inflight_loader_early_while_marker_removed_does_not_inner() {
        use crate::ice_marker::EPOCH_PROP_KEY;
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("mock--table-s3").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();

        // Part A: apitap.epoch superseded -> keeper trips FenceSignal -> loader aborts early with Fenced.
        let run_a = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink_a = IcebergSink::bind(conn.clone(), "t_fence", shape, &run_a).unwrap();
        sink_a.keeper_interval_override = Some(std::time::Duration::from_millis(12));
        sink_a.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut la = sink_a.loader().await.unwrap();
        mock.tables
            .lock()
            .unwrap()
            .get_mut("t_fence")
            .unwrap()
            .2
            .insert(EPOCH_PROP_KEY.into(), "99:taker".into());
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while !sink_a.fence_signal.is_fenced() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(sink_a.fence_signal.is_fenced(), "keeper must trip fence_signal");
        let err = la
            .send(pgcopy_int_text_rows(&[(1, "late")]))
            .await
            .expect_err("loader must abort early when fenced");
        assert!(matches!(err, Error::Fenced(_)), "expected Fenced, got {err:?}");
        let _ = la.abort(err).await;
        sink_a.discard().await.unwrap();
        assert!(
            !mock
                .events
                .lock()
                .unwrap()
                .iter()
                .any(|e| e == "CAT DELETE t_fence"),
            "fenced discard must never drop table"
        );

        // Part B: marker property removed WITHOUT epoch loss -> copy continues and commits cleanly.
        let run_b = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink_b = IcebergSink::bind(conn, "t_rm", shape, &run_b).unwrap();
        sink_b.keeper_interval_override = Some(std::time::Duration::from_millis(12));
        sink_b.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut lb = sink_b.loader().await.unwrap();
        mock.tables
            .lock()
            .unwrap()
            .get_mut("t_rm")
            .unwrap()
            .2
            .retain(|k, _| !k.starts_with(RUN_CLAIM_PROP_PREFIX));
        let deadline_b = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            let removed = sink_b
                .keeper
                .lock()
                .await
                .as_ref()
                .is_some_and(|k| k.is_marker_removed());
            if removed || tokio::time::Instant::now() >= deadline_b {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(!sink_b.fence_signal.is_fenced(), "MarkerRemoved must not fence copy");
        lb.send(pgcopy_int_text_rows(&[(1, "ok")])).await.unwrap();
        assert_eq!(lb.finish().await.unwrap(), 1);
        sink_b.finalize(1, Mode::Replace).await.unwrap();
        assert_eq!(mock.tables.lock().unwrap()["t_rm"].0.len(), 1);
    }

    #[test]
    fn catalog_properties_renewals_succeed_across_replace_append_and_merge() {
        run_iceberg_test_under_pe_guard(catalog_properties_renewals_succeed_across_replace_append_and_merge_inner());
    }
    async fn catalog_properties_renewals_succeed_across_replace_append_and_merge_inner() {
        use crate::ice_marker::{parse_run_marker, EPOCH_PROP_KEY};
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("mock--table-s3").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (mut plan, lane) = simple_ice_plan_and_lane();
        mock.fail_concurrent_commit_409.store(true, Ordering::SeqCst);

        let wait_renew = |tables: Arc<Mutex<HashMap<String, MockTblState>>>| async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
            loop {
                let renewed = tables
                    .lock()
                    .unwrap()
                    .get("orders")
                    .is_some_and(|s| {
                        s.2.iter().any(|(k, v)| {
                            k.starts_with(RUN_CLAIM_PROP_PREFIX)
                                && parse_run_marker(v).as_v2().is_some_and(|m| m.seq >= 1)
                        })
                    });
                if renewed {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "timed out waiting for CatalogProperties renewal"
                );
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        };

        // Full load (Mode::Replace)
        let r1 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut s1 = IcebergSink::bind(conn.clone(), "orders", shape, &r1).unwrap();
        s1.keeper_interval_override = Some(std::time::Duration::from_millis(12));
        s1.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        wait_renew(Arc::clone(&mock.tables)).await;
        let mut l1 = s1.loader().await.unwrap();
        l1.send(pgcopy_int_text_rows(&[(1, "a"), (2, "b")])).await.unwrap();
        assert_eq!(l1.finish().await.unwrap(), 2);
        s1.finalize(2, Mode::Replace).await.unwrap();
        let saved_epoch = mock.tables.lock().unwrap()["orders"]
            .2
            .get(EPOCH_PROP_KEY)
            .cloned()
            .expect("Replace must persist apitap.epoch");

        // Append (Mode::Append)
        let r2 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
        let mut s2 = IcebergSink::bind(conn.clone(), "orders", shape, &r2).unwrap();
        s2.keeper_interval_override = Some(std::time::Duration::from_millis(12));
        let ds2 = s2.dest_state(&mut plan, Mode::Append, "id", "src1").await.unwrap();
        assert_eq!(ds2.watermark.as_deref(), Some("2"));
        s2.prepare(&plan, &lane, false, Mode::Append).await.unwrap();
        wait_renew(Arc::clone(&mock.tables)).await;
        let mut l2 = s2.loader().await.unwrap();
        l2.send(pgcopy_int_text_rows(&[(3, "c")])).await.unwrap();
        assert_eq!(l2.finish().await.unwrap(), 1);
        s2.finalize(1, Mode::Append).await.unwrap();

        // Merge (Mode::Merge)
        let r3 = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
        let mut s3 = IcebergSink::bind(conn, "orders", shape, &r3).unwrap();
        s3.keeper_interval_override = Some(std::time::Duration::from_millis(12));
        let ds3 = s3.dest_state(&mut plan, Mode::Merge, "id", "src1").await.unwrap();
        assert_eq!(ds3.watermark.as_deref(), Some("3"));
        s3.prepare(&plan, &lane, false, Mode::Merge).await.unwrap();
        wait_renew(Arc::clone(&mock.tables)).await;
        let mut l3 = s3.loader().await.unwrap();
        l3.send(pgcopy_int_text_rows(&[(3, "c2"), (4, "d")])).await.unwrap();
        assert_eq!(l3.finish().await.unwrap(), 2);
        s3.finalize(2, Mode::Merge).await.unwrap();

        let tbls = mock.tables.lock().unwrap();
        let st = &tbls["orders"];
        assert_eq!(st.0.len(), 3);
        assert_eq!(st.2.get(EPOCH_PROP_KEY), Some(&saved_epoch));
        assert!(!st.2.keys().any(|k| k.starts_with(RUN_CLAIM_PROP_PREFIX)));
        assert_eq!(mock.commit_conflicts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn steady_state_cdc_drain_ignores_higher_apitap_epoch() {
        use crate::ice_marker::{EpochLease, EPOCH_PROP_KEY};

        let mock = spawn_commit2_mock("my-bkt").await;
        mock.tables.lock().unwrap().insert(
            "orders".into(),
            (
                Vec::new(),
                None,
                HashMap::from([(EPOCH_PROP_KEY.into(), "99:resync-holder".into())]),
            ),
        );
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();

        // Steady-state CDC (`epoch_lease = None`) MUST succeed despite higher epoch.
        cdc_set_watermarks_with_props(
            &conn,
            "orders",
            None,
            &[("src1".into(), "100".into(), 5)],
            &[],
            None,
        )
        .await
        .unwrap();
        cdc_set_source_rel(&conn, "orders", "src1", 12345, None)
            .await
            .unwrap();

        // Bootstrap finish carrying an older epoch MUST fail immediately with Error::Fenced.
        let old = EpochLease::new(5, "old-boot").unwrap();
        let err = cdc_set_watermarks_with_props(
            &conn,
            "orders",
            None,
            &[("src1".into(), "101".into(), 6)],
            &[],
            Some(&old),
        )
        .await
        .expect_err("old bootstrap lease must be fenced");
        assert!(matches!(err, Error::Fenced(_)), "expected Fenced, got {err:?}");
    }

    #[test]
    fn catalog_props_mutex_serializes_without_409_and_object_store_unblocked_during_slow_commit() {
        run_iceberg_test_under_pe_guard(catalog_props_mutex_serializes_without_409_and_object_store_unblocked_during_slow_commit_inner());
    }
    async fn catalog_props_mutex_serializes_without_409_and_object_store_unblocked_during_slow_commit_inner() {
        use crate::sink::{Loader, Sink};

        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();

        // Part A: CatalogProperties serializes per-attempt commit_table and renewal with zero 409s.
        // Keep keeper interval (60ms) > 2 * commit_delay (15ms) so a renewal waiting on
        // the per-attempt mutex never hits its own per-renewal timeout.
        let mock_cat = spawn_commit2_mock("mock--table-s3").await;
        mock_cat.fail_concurrent_commit_409.store(true, Ordering::SeqCst);
        *mock_cat.commit_delay.lock().unwrap() = std::time::Duration::from_millis(15);
        let conn_cat = IcebergConn::parse(&mock_cat.cat_url).await.unwrap();
        let run_cat = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink_cat = IcebergSink::bind(conn_cat, "orders", shape, &run_cat).unwrap();
        sink_cat.keeper_interval_override = Some(std::time::Duration::from_millis(60));
        sink_cat.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut lc = sink_cat.loader().await.unwrap();
        lc.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
        assert_eq!(lc.finish().await.unwrap(), 1);
        let renew_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
        while mock_cat.commit_bodies.lock().unwrap().len() < 2
            && tokio::time::Instant::now() < renew_deadline
        {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(mock_cat.commit_bodies.lock().unwrap().len() >= 2);
        // Sleep ~45ms so the second renewal tick overlaps with finalize()'s commit_table.
        tokio::time::sleep(std::time::Duration::from_millis(45)).await;
        sink_cat.finalize(1, Mode::Replace).await.unwrap();
        assert_eq!(mock_cat.commit_conflicts.load(Ordering::SeqCst), 0);
        assert_eq!(mock_cat.max_concurrent_commits.load(Ordering::SeqCst), 1);
        assert!(mock_cat.commit_bodies.lock().unwrap().len() >= 3);
        assert!(sink_cat.keeper.lock().await.is_none());
        assert!(
            !mock_cat.tables.lock().unwrap()["orders"]
                .2
                .keys()
                .any(|k| k.starts_with(RUN_CLAIM_PROP_PREFIX))
        );

        // Part B: ObjectStore marker renewals proceed unimpeded during a slow catalog commit.
        let mock_obj = spawn_commit2_mock("my-bkt").await;
        *mock_obj.commit_delay.lock().unwrap() = std::time::Duration::from_millis(150);
        let conn_obj = IcebergConn::parse(&mock_obj.cat_url).await.unwrap();
        let run_obj = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src1");
        let mut sink_obj = IcebergSink::bind(conn_obj, "orders", shape, &run_obj).unwrap();
        sink_obj.keeper_interval_override = Some(std::time::Duration::from_millis(15));
        sink_obj.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        let mut lo = sink_obj.loader().await.unwrap();
        lo.send(pgcopy_int_text_rows(&[(1, "beta")])).await.unwrap();
        assert_eq!(lo.finish().await.unwrap(), 1);
        sink_obj.finalize(1, Mode::Replace).await.unwrap();
        assert!(
            mock_obj.s3_renewals_during_commit.load(Ordering::SeqCst) >= 2,
            "ObjectStore renewals must not be blocked by slow catalog commits (got {})",
            mock_obj.s3_renewals_during_commit.load(Ordering::SeqCst)
        );
        assert!(sink_obj.keeper.lock().await.is_none());
        assert!(
            !mock_obj
                .s3_objs
                .lock()
                .unwrap()
                .keys()
                .any(|k| k.contains("metadata/apitap-runs/"))
        );
    }

    #[tokio::test]
    async fn takeover_6_step_strict_ordering_and_no_old_data_sweep() {
        use crate::ice_marker::{
            parse_run_marker_bytes, ParsedRunMarker, ProofOfDeath, RunMarkerV2, EPOCH_PROP_KEY,
            OBJECT_STORE_RENEW_SECS,
        };

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let old_run = crate::naming::RunId::mint_drain("dead-src");
        let old_marker_name = crate::naming::artifact_ident_run(
            "t1",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &old_run,
        );
        let old_marker_name_t2 = crate::naming::artifact_ident_run(
            "t2",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &old_run,
        );
        let old_data_key = format!("my-bkt/wh/t1/data/{}-00000.parquet", old_run.token());
        let old_mk1 = format!("my-bkt/wh/t1/metadata/apitap-runs/{old_marker_name}");
        let old_mk2 = format!("my-bkt/wh/t2/metadata/apitap-runs/{old_marker_name_t2}");
        let old_v2 = RunMarkerV2::new("dead-holder", 2, 4, OBJECT_STORE_RENEW_SECS).unwrap();
        {
            let mut tbls = mock.tables.lock().unwrap();
            tbls.insert(
                "t2".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:dead-holder".into())]),
                ),
            );
            tbls.insert(
                "t1".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:dead-holder".into())]),
                ),
            );
        }
        {
            let mut objs = mock.s3_objs.lock().unwrap();
            objs.insert(old_mk1.clone(), old_v2.to_json_bytes());
            objs.insert(old_mk2.clone(), old_v2.to_json_bytes());
            objs.insert(old_data_key.clone(), b"parquet-bytes".to_vec());
        }

        let new_run = crate::naming::RunId::mint_drain("winner-src");
        let observer = ProofOfDeath::new();
        let t0 = std::time::Instant::now();
        for step in 0..5 {
            let err = inspect_group_run_markers(
                &conn,
                &["t2", "t1"],
                &new_run,
                &observer,
                t0 + std::time::Duration::from_secs(step * 60),
            )
            .await
            .err()
            .expect("must still be alive before 10 * renew_secs");
            let msg = err.to_string();
            assert!(msg.contains("v2 lease active"), "{msg}");
            assert!(!msg.contains("metadata/apitap-runs/"), "{msg}");
        }
        let scan = inspect_group_run_markers(
            &conn,
            &["t2", "t1"],
            &new_run,
            &observer,
            t0 + std::time::Duration::from_secs(300),
        )
        .await
        .unwrap();
        let (existing_tables, dead_markers, next_epoch) = match scan {
            GroupMarkerScan::NeedsTakeover {
                existing_tables,
                dead_markers,
                next_epoch,
            } => (existing_tables, dead_markers, next_epoch),
            GroupMarkerScan::Clean { .. } => panic!("expected NeedsTakeover"),
        };
        assert_eq!(next_epoch, 3);
        assert_eq!(dead_markers.len(), 2);

        mock.events.lock().unwrap().clear();
        let events_for_slot = Arc::clone(&mock.events);
        let outcome = execute_group_takeover(
            &conn,
            &new_run,
            "winner-holder".into(),
            existing_tables,
            dead_markers,
            next_epoch,
            &observer,
            crate::ice_marker::FenceSignal::new(),
            Some(std::time::Duration::from_secs(60)),
            |_fenced| Ok(false),
            || async move {
                events_for_slot
                    .lock()
                    .unwrap()
                    .push("DROP_OLD_SLOT old_lsn=0/10".into());
                Ok(())
            },
        )
        .await
        .unwrap();
        let gm = match outcome {
            TakeoverOutcome::Ready {
                lease,
                group_markers,
                ..
            } => {
                assert_eq!(lease.epoch, 3);
                assert!(lease.from_takeover);
                group_markers
            }
            TakeoverOutcome::CompleteWatermarksResume { .. } => {
                panic!("expected Ready")
            }
        };

        let trace = mock.events.lock().unwrap().clone();
        let fence_t1 = trace.iter().position(|e| e == "CAT POST t1").unwrap();
        let fence_t2 = trace.iter().position(|e| e == "CAT POST t2").unwrap();
        let own_put_t1 = trace
            .iter()
            .position(|e| {
                e.starts_with("S3 PUT my-bkt/wh/t1/metadata/apitap-runs/")
                    && !e.ends_with(&old_marker_name)
            })
            .unwrap();
        let own_put_t2 = trace
            .iter()
            .position(|e| {
                e.starts_with("S3 PUT my-bkt/wh/t2/metadata/apitap-runs/")
                    && !e.ends_with(&old_marker_name_t2)
            })
            .unwrap();
        let del_old_t1 = trace
            .iter()
            .position(|e| e == &format!("S3 DELETE {old_mk1}"))
            .unwrap();
        let del_old_t2 = trace
            .iter()
            .position(|e| e == &format!("S3 DELETE {old_mk2}"))
            .unwrap();
        let drop_slot = trace
            .iter()
            .position(|e| e == "DROP_OLD_SLOT old_lsn=0/10")
            .unwrap();
        assert!(fence_t1 < fence_t2, "fence order must be sorted: {trace:?}");
        assert!(fence_t2 < own_put_t1.min(own_put_t2), "{trace:?}");
        assert!(own_put_t1.max(own_put_t2) < del_old_t1.min(del_old_t2), "{trace:?}");
        assert!(del_old_t1.max(del_old_t2) < drop_slot, "{trace:?}");

        // Old data file must NEVER be swept during takeover, and new markers stay valid.
        {
            let objs = mock.s3_objs.lock().unwrap();
            assert!(
                objs.contains_key(&old_data_key),
                "takeover must never sweep old data files"
            );
            assert!(!objs.contains_key(&old_mk1));
            assert!(!objs.contains_key(&old_mk2));
            let own_markers = objs
                .iter()
                .filter(|(k, _)| k.contains("metadata/apitap-runs/"))
                .collect::<Vec<_>>();
            assert_eq!(own_markers.len(), 2);
            for (_, bytes) in own_markers {
                match parse_run_marker_bytes(bytes) {
                    ParsedRunMarker::V2(m) => {
                        assert_eq!(m.holder, "winner-holder");
                        assert_eq!(m.epoch, 3);
                    }
                    other => panic!("expected own v2 marker, got {other:?}"),
                }
            }
        }
        gm.release_all(false).await;
    }

    #[tokio::test]
    async fn takeover_step2_race_aborts_on_t1_without_touching_t2_markers_or_slot() {
        use crate::ice_marker::{
            EpochLease, ProofOfDeath, RunMarkerV2, EPOCH_PROP_KEY, OBJECT_STORE_RENEW_SECS,
        };

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let old_run = crate::naming::RunId::mint_drain("dead-src");
        let old_m1 = format!("my-bkt/wh/t1/metadata/apitap-runs/{}", old_run.token());
        let old_v2 = RunMarkerV2::new("dead-holder", 1, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        {
            let mut tbls = mock.tables.lock().unwrap();
            tbls.insert(
                "t1".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:winner".into())]),
                ),
            );
            tbls.insert(
                "t2".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "1:dead-holder".into())]),
                ),
            );
        }
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(old_m1.clone(), old_v2.to_json_bytes());

        let loaded_t1 = conn.load_table("t1").await.unwrap().unwrap();
        let loaded_t2 = conn.load_table("t2").await.unwrap().unwrap();
        let dead = vec![DeadMarker {
            table: "t1".into(),
            raw: old_run.token().to_string(),
            obs_key: "t1::dead".into(),
            marker: old_v2,
        }];
        let slot_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let slot_flag = Arc::clone(&slot_dropped);
        let new_run = crate::naming::RunId::mint_drain("loser-src");
        let err = execute_group_takeover(
            &conn,
            &new_run,
            "loser".into(),
            vec![("t2".into(), loaded_t2), ("t1".into(), loaded_t1)],
            dead,
            2,
            &ProofOfDeath::new(),
            crate::ice_marker::FenceSignal::new(),
            Some(std::time::Duration::from_secs(60)),
            |_fenced| Ok(false),
            || async move {
                slot_flag.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .err()
        .expect("loser must fail with Error::Fenced on t1");
        assert!(matches!(err, Error::Fenced(_)), "expected Fenced, got {err:?}");
        assert!(!slot_dropped.load(Ordering::SeqCst));
        let trace = mock.events.lock().unwrap().clone();
        assert!(!trace.iter().any(|e| e == "CAT POST t2"), "{trace:?}");
        assert!(!trace.iter().any(|e| e.starts_with("S3 PUT ")), "{trace:?}");
        assert!(!trace.iter().any(|e| e.starts_with("S3 DELETE ")), "{trace:?}");
        assert!(mock.s3_objs.lock().unwrap().contains_key(&old_m1));
        assert_eq!(
            mock.tables.lock().unwrap()["t1"].2.get(EPOCH_PROP_KEY).map(String::as_str),
            Some("2:winner")
        );
        let _ = EpochLease::new(2, "loser").unwrap();
    }

    #[tokio::test]
    async fn takeover_step3_complete_watermarks_aborts_without_dropping_slot_or_recopying() {
        use crate::ice_marker::{
            ProofOfDeath, RunMarkerV2, EPOCH_PROP_KEY, OBJECT_STORE_RENEW_SECS,
        };

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let old_run = crate::naming::RunId::mint_drain("dead-src");
        let old_v2 = RunMarkerV2::new("dead-holder", 1, 2, OBJECT_STORE_RENEW_SECS).unwrap();
        let old_m1 = format!("my-bkt/wh/t1/metadata/apitap-runs/{}", old_run.token());
        let other_run = crate::naming::RunId::mint_drain("other-src");
        let other_m1 = format!("my-bkt/wh/t1/metadata/apitap-runs/{}", other_run.token());
        let other_v2 = RunMarkerV2::new("other-holder", 9, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        {
            let mut tbls = mock.tables.lock().unwrap();
            for t in ["t1", "t2"] {
                tbls.insert(
                    t.into(),
                    (
                        Vec::new(),
                        None,
                        HashMap::from([
                            (EPOCH_PROP_KEY.into(), "1:dead-holder".into()),
                            (wm_prop_for("s1"), "500".into()),
                            (cur_prop_for("s1"), CDC_CURSOR.into()),
                        ]),
                    ),
                );
            }
        }
        {
            let mut objs = mock.s3_objs.lock().unwrap();
            objs.insert(old_m1.clone(), old_v2.to_json_bytes());
            objs.insert(other_m1.clone(), other_v2.to_json_bytes());
        }

        let loaded_t1 = conn.load_table("t1").await.unwrap().unwrap();
        let loaded_t2 = conn.load_table("t2").await.unwrap().unwrap();
        let slot_dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let slot_flag = Arc::clone(&slot_dropped);
        let outcome = execute_group_takeover(
            &conn,
            &crate::naming::RunId::mint_drain("resume-src"),
            "resume-holder".into(),
            vec![("t1".into(), loaded_t1), ("t2".into(), loaded_t2)],
            vec![DeadMarker {
                table: "t1".into(),
                raw: old_run.token().to_string(),
                obs_key: "t1::dead".into(),
                marker: old_v2,
            }],
            2,
            &ProofOfDeath::new(),
            crate::ice_marker::FenceSignal::new(),
            Some(std::time::Duration::from_secs(60)),
            |fenced| {
                let ok = ["t1", "t2"].iter().all(|t| {
                    fenced
                        .get(*t)
                        .and_then(|l| cdc_state_from_meta(&l.metadata, "s1"))
                        .is_some()
                });
                Ok(ok)
            },
            || async move {
                slot_flag.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .unwrap();
        match outcome {
            TakeoverOutcome::CompleteWatermarksResume { fenced_tables } => {
                assert_eq!(fenced_tables.len(), 2);
                assert_eq!(
                    fenced_tables["t1"].metadata.properties().get(EPOCH_PROP_KEY).map(String::as_str),
                    Some("2:resume-holder")
                );
            }
            TakeoverOutcome::Ready { .. } => panic!("expected CompleteWatermarksResume"),
        }
        assert!(
            !slot_dropped.load(Ordering::SeqCst),
            "Step 3 abort must never drop the PG replication slot"
        );
        {
            let events = mock.events.lock().unwrap();
            let s3_puts: Vec<&String> = events
                .iter()
                .filter(|e| e.starts_with("S3 PUT "))
                .collect();
            let unexpected: Vec<&String> = s3_puts
                .iter()
                .copied()
                .filter(|e| {
                    !(e.contains("/metadata/snap-")
                        && e.contains("-fence-a")
                        && e.ends_with(".avro"))
                })
                .collect();
            assert!(
                unexpected.is_empty(),
                "Step 3 abort must only write fence manifest-list files (no takeover markers, \
                 manifests, or re-copy parquet): unexpected={unexpected:?}, s3_puts={s3_puts:?}, \
                 events={events:?}"
            );
        }
        {
            let objs = mock.s3_objs.lock().unwrap();
            assert!(
                !objs.contains_key(&old_m1),
                "Step 3 CompleteWatermarksResume must delete proven-dead matching marker"
            );
            assert!(
                objs.contains_key(&other_m1),
                "Step 3 CompleteWatermarksResume must preserve non-matching marker"
            );
        }
    }

    #[tokio::test]
    async fn takeover_legacy_and_epoch_zero_markers_never_auto_recover_and_v2_active_lock_has_no_path() {
        use crate::ice_marker::{ProofOfDeath, RunMarkerV2, OBJECT_STORE_RENEW_SECS};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let run = crate::naming::RunId::mint_drain("this-src");
        let other = crate::naming::RunId::mint_drain("other-src");
        let other_name = crate::naming::artifact_ident_run(
            "t1",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &other,
        );
        let mk_key = format!("my-bkt/wh/t1/metadata/apitap-runs/{other_name}");
        mock.tables
            .lock()
            .unwrap()
            .insert("t1".into(), (Vec::new(), None, HashMap::new()));

        // A. Legacy ASCII marker -> never auto-recovers even after 1000s.
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(mk_key.clone(), b"held".to_vec());
        let obs_leg = ProofOfDeath::new();
        let t0 = std::time::Instant::now();
        for dt in [0u64, 60, 120, 180, 240, 300, 1000] {
            let err = inspect_group_run_markers(&conn, &["t1"], &run, &obs_leg, t0 + std::time::Duration::from_secs(dt))
                .await
                .err()
                .expect("legacy marker must always refuse");
            assert!(matches!(err, Error::Locked(_)), "got {err:?}");
            let msg = err.to_string();
            assert!(!msg.contains("v2 lease active"), "{msg}");
            assert!(msg.contains("metadata/apitap-runs/"), "{msg}");
        }

        // B. v:2 marker with epoch == 0 (Append/Merge) -> never auto-recovers even after >= 10 * renew_secs.
        let epoch_zero = RunMarkerV2::new("append-holder", 0, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(mk_key.clone(), epoch_zero.to_json_bytes());
        let obs_z = ProofOfDeath::new();
        for dt in [0u64, 60, 120, 180, 240, 300] {
            let err = inspect_group_run_markers(&conn, &["t1"], &run, &obs_z, t0 + std::time::Duration::from_secs(dt))
                .await
                .err()
                .expect("epoch == 0 v2 marker must never auto-recover");
            assert!(matches!(err, Error::Locked(_)), "got {err:?}");
            let msg = err.to_string();
            assert!(!msg.contains("v2 lease active"), "{msg}");
            assert!(msg.contains("metadata/apitap-runs/"), "{msg}");
        }

        // C. Active v:2 marker with epoch >= 1 -> clean waiting message without path/delete CTA.
        let epoch_pos = RunMarkerV2::new("copy-holder", 3, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(mk_key, epoch_pos.to_json_bytes());
        let obs_p = ProofOfDeath::new();
        let err = inspect_group_run_markers(&conn, &["t1"], &run, &obs_p, t0)
            .await
            .err()
            .expect("active v2 marker must lock");
        assert!(matches!(err, Error::Locked(_)), "got {err:?}");
        let msg = err.to_string();
        assert!(msg.contains("v2 lease active"), "{msg}");
        assert!(msg.contains("renew_secs=30"), "{msg}");
        assert!(msg.contains("dead_after=300s"), "{msg}");
        assert!(!msg.contains("metadata/apitap-runs/"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("delete"), "{msg}");
        assert!(!msg.to_ascii_lowercase().contains("remove"), "{msg}");
    }

    #[test]
    fn takeover_fenced_agent_cleanup_skips_drop_table_across_group_and_preserves_winner_marker() {
        run_iceberg_test_under_pe_guard(takeover_fenced_agent_cleanup_skips_drop_table_across_group_and_preserves_winner_marker_inner());
    }
    async fn takeover_fenced_agent_cleanup_skips_drop_table_across_group_and_preserves_winner_marker_inner() {
        use crate::ice_marker::{
            parse_run_marker_bytes, EpochLease, FenceSignal, ParsedRunMarker, RunMarkerV2,
            OBJECT_STORE_RENEW_SECS,
        };
        use crate::sink::Sink;

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();
        let run = crate::naming::RunId::mint_drain("loser-src");
        let lease = EpochLease::new(5, "loser-holder").unwrap();
        let fence_sig = FenceSignal::new();
        let gm = GroupMarkerHandle::with_interval_override(
            conn.clone(),
            run.clone(),
            lease.clone(),
            fence_sig.clone(),
            Some(std::time::Duration::from_secs(60)),
        );
        let ctrl = crate::pipeline::BootstrapCtrl::new();
        let ctrl_f = ctrl.clone();
        fence_sig.set_callback(Arc::new(move |r| ctrl_f.mark_fenced(r)));

        mock.tables
            .lock()
            .unwrap()
            .insert("t1".into(), (Vec::new(), None, HashMap::new()));
        let t1_loaded = conn.load_table("t1").await.unwrap().unwrap();
        gm.mark_table_loaded("t1", &t1_loaded).await.unwrap();

        let mut sink_t2 = IcebergSink::bind(conn.clone(), "t2", shape, &run).unwrap();
        sink_t2.attach_bootstrap_ctrl(ctrl.clone());
        sink_t2.set_group_markers(Arc::clone(&gm));
        sink_t2.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        assert!(sink_t2.created.is_some(), "t2 should be marked newly created");

        // Replace t1's marker with a winning holder's v:2 marker.
        let t1_mk_key = mock
            .s3_objs
            .lock()
            .unwrap()
            .keys()
            .find(|k| k.contains("/wh/t1/metadata/apitap-runs/"))
            .unwrap()
            .clone();
        let winner_mk = RunMarkerV2::new("winner-holder", 9, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(t1_mk_key.clone(), winner_mk.to_json_bytes());

        // Fencing t1 trips the shared group signal -> t2.discard() MUST NOT drop t2!
        fence_sig.trip("t1 fenced by epoch 9");
        assert!(ctrl.is_fenced());
        sink_t2.discard().await.unwrap();
        assert!(
            mock.tables.lock().unwrap().contains_key("t2"),
            "fenced sibling discard() must NEVER drop t2"
        );
        assert!(
            !mock.events.lock().unwrap().iter().any(|e| e == "CAT DELETE t2"),
            "fenced sibling discard() must not send DELETE /tables/t2"
        );

        // Owned-only cleanup deletes t2's own marker and preserves t1's winner marker.
        gm.release_all(true).await;
        let objs = mock.s3_objs.lock().unwrap();
        let winner_bytes = objs
            .get(&t1_mk_key)
            .expect("winner marker on t1 must NOT be deleted");
        match parse_run_marker_bytes(winner_bytes) {
            ParsedRunMarker::V2(m) => assert_eq!(m.holder, "winner-holder"),
            other => panic!("unexpected marker {other:?}"),
        }
        assert!(
            !objs
                .keys()
                .any(|k| k.contains("/wh/t2/metadata/apitap-runs/")),
            "loser's own marker on t2 must be released"
        );
    }

    #[test]
    fn normal_non_takeover_prepare_skips_fence_while_takeover_prepare_fences_newly_appeared_table() {
        run_iceberg_test_under_pe_guard(normal_non_takeover_prepare_skips_fence_while_takeover_prepare_fences_newly_appeared_table_inner());
    }
    async fn normal_non_takeover_prepare_skips_fence_while_takeover_prepare_fences_newly_appeared_table_inner() {
        use crate::ice_marker::{EpochLease, EPOCH_PROP_KEY};
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();

        // Normal healthy non-takeover Replace: ZERO fence commit during prepare().
        mock.tables.lock().unwrap().insert(
            "t_normal".into(),
            (
                Vec::new(),
                None,
                HashMap::from([(EPOCH_PROP_KEY.into(), "1:old".into())]),
            ),
        );
        let run_n = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src-n");
        let mut sink_n = IcebergSink::bind(conn.clone(), "t_normal", shape, &run_n).unwrap();
        sink_n.set_epoch_lease(EpochLease::new(2, "norm-holder").unwrap());
        sink_n.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        assert_eq!(
            mock.commit_bodies.lock().unwrap().len(),
            0,
            "normal non-takeover prepare() must NOT perform a 0-file fence commit"
        );
        let mut ln = sink_n.loader().await.unwrap();
        ln.send(pgcopy_int_text_rows(&[(1, "ok")])).await.unwrap();
        assert_eq!(ln.finish().await.unwrap(), 1);
        sink_n.finalize(1, Mode::Replace).await.unwrap();
        assert_eq!(
            mock.tables.lock().unwrap()["t_normal"].2.get(EPOCH_PROP_KEY).map(String::as_str),
            Some("2:norm-holder")
        );

        // Takeover lease on a newly-appeared table carrying an older epoch: prepare() MUST fence it.
        mock.tables.lock().unwrap().insert(
            "t_late".into(),
            (
                Vec::new(),
                None,
                HashMap::from([(EPOCH_PROP_KEY.into(), "1:stale".into())]),
            ),
        );
        let bodies_before = mock.commit_bodies.lock().unwrap().len();
        let run_t = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "src-t");
        let mut sink_t = IcebergSink::bind(conn.clone(), "t_late", shape, &run_t).unwrap();
        sink_t.set_epoch_lease(EpochLease::for_takeover(3, "takeover-holder").unwrap());
        sink_t.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        assert_eq!(
            mock.commit_bodies.lock().unwrap().len(),
            bodies_before + 1,
            "takeover prepare() must fence a newly-appeared table carrying an older epoch"
        );
        assert_eq!(
            mock.tables.lock().unwrap()["t_late"].2.get(EPOCH_PROP_KEY).map(String::as_str),
            Some("3:takeover-holder")
        );
        sink_t.release().await;
    }

    #[tokio::test]
    async fn watermark_write_stamps_epoch_and_recovery_clear_fenced_aborts_on_epoch_loss() {
        use crate::ice_marker::{EpochLease, EPOCH_PROP_KEY};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        mock.tables
            .lock()
            .unwrap()
            .insert("t_wm".into(), (Vec::new(), None, HashMap::new()));

        let lease_a = EpochLease::new(4, "holder-a").unwrap();
        let marks = vec![("s1".to_string(), "100".to_string(), 0u64)];
        cdc_set_watermarks_with_props(&conn, "t_wm", None, &marks, &[], Some(&lease_a))
            .await
            .unwrap();
        assert_eq!(
            mock.tables.lock().unwrap()["t_wm"].2.get(EPOCH_PROP_KEY).map(String::as_str),
            Some("4:holder-a"),
            "empty-table watermark write must stamp apitap.epoch"
        );

        // Competing same-epoch holder trying to write watermark must immediately get Error::Fenced.
        let lease_b = EpochLease::new(4, "holder-b").unwrap();
        let err = cdc_set_watermarks_with_props(&conn, "t_wm", None, &marks, &[], Some(&lease_b))
            .await
            .err()
            .expect("competing same-epoch holder must be fenced");
        assert!(matches!(err, Error::Fenced(_)), "expected Fenced, got {err:?}");

        // Recovery clear carrying the losing epoch must abort with Error::Fenced without removing watermark.
        let clear_err = cdc_clear_bootstrap_recovery_with_epoch(&conn, "t_wm", "s1", &[], Some(&lease_b))
            .await
            .err()
            .expect("fenced recovery clear must abort");
        assert!(
            matches!(clear_err, Error::Fenced(_)),
            "expected Fenced, got {clear_err:?}"
        );
        assert_eq!(
            mock.tables.lock().unwrap()["t_wm"].2.get(&wm_prop_for("s1")).map(String::as_str),
            Some("100"),
            "fenced recovery clear must preserve existing watermark"
        );
    }

    #[test]
    fn append_and_merge_takeover_dead_epoch_one_keeps_own_marker_epoch_zero_and_refuses_epoch_zero() {
        run_iceberg_test_under_pe_guard(append_and_merge_takeover_dead_epoch_one_keeps_own_marker_epoch_zero_and_refuses_epoch_zero_inner());
    }
    async fn append_and_merge_takeover_dead_epoch_one_keeps_own_marker_epoch_zero_and_refuses_epoch_zero_inner() {
        use crate::ice_marker::{
            parse_run_marker_bytes, ParsedRunMarker, ProofOfDeath, RunMarkerV2, EPOCH_PROP_KEY,
            OBJECT_STORE_RENEW_SECS,
        };
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();
        let t0 = std::time::Instant::now();

        for (tbl, mode) in [("t_app", Mode::Append), ("t_mrg", Mode::Merge)] {
            let dead_run = crate::naming::RunId::mint_drain("dead-src");
            let dead_name = crate::naming::artifact_ident_run(
                tbl,
                crate::naming::Artifact::Staging,
                crate::naming::ROOMY,
                &dead_run,
            );
            let dead_key = format!("my-bkt/wh/{tbl}/metadata/apitap-runs/{dead_name}");
            let dead_v2 = RunMarkerV2::new("dead-h", 1, 1, OBJECT_STORE_RENEW_SECS).unwrap();
            mock.tables.lock().unwrap().insert(
                tbl.into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "1:dead-h".into())]),
                ),
            );
            mock.s3_objs
                .lock()
                .unwrap()
                .insert(dead_key.clone(), dead_v2.to_json_bytes());

            let obs = Arc::new(ProofOfDeath::new());
            let my_run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            for step in 0..5 {
                let err = inspect_group_run_markers(
                    &conn,
                    &[tbl],
                    &my_run,
                    &obs,
                    t0 + std::time::Duration::from_secs(step * 60),
                )
                .await
                .err()
                .expect("must wait until dead_after");
                assert!(matches!(err, Error::Locked(_)));
            }

            let mut sink = IcebergSink::bind(conn.clone(), tbl, shape, &my_run).unwrap();
            sink.proof_observer_override = Some(Arc::clone(&obs));
            sink.proof_now_override = Some(t0 + std::time::Duration::from_secs(300));
            sink.prepare(&plan, &lane, false, mode).await.unwrap();

            // Dead marker removed, table fenced to epoch 2, own marker keeps epoch == 0 and takeover == true.
            {
                let objs = mock.s3_objs.lock().unwrap();
                assert!(!objs.contains_key(&dead_key));
                let prefix = format!("my-bkt/wh/{tbl}/metadata/apitap-runs/");
                let own_vals: Vec<&Vec<u8>> = objs
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .map(|(_, v)| v)
                    .collect();
                assert_eq!(own_vals.len(), 1);
                match parse_run_marker_bytes(own_vals[0]) {
                    ParsedRunMarker::V2(m) => {
                        assert_eq!(m.epoch, 0, "{mode:?} own marker must stay epoch 0");
                        assert!(m.takeover, "{mode:?} takeover marker must set takeover=true");
                    }
                    other => panic!("expected V2 marker, got {other:?}"),
                }
            }
            let expected_epoch = format!("2:{}", sink.marker_holder);
            assert_eq!(
                mock.tables.lock().unwrap()[tbl]
                    .2
                    .get(EPOCH_PROP_KEY)
                    .map(String::as_str),
                Some(expected_epoch.as_str())
            );

            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "ok")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);
            sink.finalize(1, mode).await.unwrap();
            assert_eq!(
                mock.tables.lock().unwrap()[tbl]
                    .2
                    .get(EPOCH_PROP_KEY)
                    .map(String::as_str),
                Some(expected_epoch.as_str())
            );
        }

        // Dead epoch == 0 marker in Mode::Append MUST still refuse even after >= 10 * renew_secs.
        let dead_run_z = crate::naming::RunId::mint_drain("dead-z");
        let dead_name_z = crate::naming::artifact_ident_run(
            "t_z",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &dead_run_z,
        );
        let dead_key_z = format!("my-bkt/wh/t_z/metadata/apitap-runs/{dead_name_z}");
        let dead_z = RunMarkerV2::new("append-z", 0, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        mock.tables
            .lock()
            .unwrap()
            .insert("t_z".into(), (Vec::new(), None, HashMap::new()));
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(dead_key_z.clone(), dead_z.to_json_bytes());
        let obs_z = Arc::new(ProofOfDeath::new());
        let my_run_z = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src-z");
        for step in 0..5 {
            let _ = inspect_group_run_markers(
                &conn,
                &["t_z"],
                &my_run_z,
                &obs_z,
                t0 + std::time::Duration::from_secs(step * 60),
            )
            .await;
        }
        let mut sink_z = IcebergSink::bind(conn, "t_z", shape, &my_run_z).unwrap();
        sink_z.proof_observer_override = Some(obs_z);
        sink_z.proof_now_override = Some(t0 + std::time::Duration::from_secs(300));
        let err_z = sink_z
            .prepare(&plan, &lane, false, Mode::Append)
            .await
            .err()
            .expect("dead epoch=0 marker must refuse in Append");
        assert!(matches!(err_z, Error::Locked(_)), "got {err_z:?}");
        assert!(mock.s3_objs.lock().unwrap().contains_key(&dead_key_z));
    }

    #[tokio::test]
    async fn check_iceberg_peers_v2_aware_checks_remaining_peer_when_first_vanishes() {
        use crate::ice_marker::{RunMarkerV2, OBJECT_STORE_RENEW_SECS};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        mock.tables
            .lock()
            .unwrap()
            .insert("t_two".into(), (Vec::new(), None, HashMap::new()));
        let r1 = crate::naming::RunId::mint_drain("peer-a");
        let r2 = crate::naming::RunId::mint_drain("peer-b");
        let n1 = crate::naming::artifact_ident_run(
            "t_two",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &r1,
        );
        let n2 = crate::naming::artifact_ident_run(
            "t_two",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &r2,
        );
        let (first_n, second_n) = if n1 <= n2 { (n1, n2) } else { (n2, n1) };
        let k1 = format!("my-bkt/wh/t_two/metadata/apitap-runs/{first_n}");
        let k2 = format!("my-bkt/wh/t_two/metadata/apitap-runs/{second_n}");
        let mk = RunMarkerV2::new("other", 2, 1, OBJECT_STORE_RENEW_SECS).unwrap();
        {
            let mut objs = mock.s3_objs.lock().unwrap();
            objs.insert(k1.clone(), mk.to_json_bytes());
            objs.insert(k2, mk.to_json_bytes());
        }
        *mock.vanish_key_on_get.lock().unwrap() = Some(k1);

        let loaded = conn.load_table("t_two").await.unwrap().unwrap();
        let my_run = crate::naming::RunId::mint_drain("me");
        let (guard, _) =
            build_ice_guard_for_loaded(&conn, "t_two", &loaded, "me-h", 0, false, None).unwrap();
        let err = check_iceberg_peers_v2_aware(&guard, "t_two", &my_run)
            .await
            .expect_err("must still detect second peer after first vanished mid-read");
        assert!(matches!(err, Error::Locked(_)), "got {err:?}");
        assert!(err.to_string().contains("v2 lease active"));
    }

    #[tokio::test]
    async fn group_markers_dual_announce_recheck_releases_own_markers_and_returns_locked() {
        use crate::ice_marker::{EpochLease, FenceSignal, RunMarkerV2, OBJECT_STORE_RENEW_SECS};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        {
            let mut tbls = mock.tables.lock().unwrap();
            tbls.insert("t1".into(), (Vec::new(), None, HashMap::new()));
            tbls.insert("t2".into(), (Vec::new(), None, HashMap::new()));
        }
        let winner_run = crate::naming::RunId::mint_drain("winner-src");
        let winner_name = crate::naming::artifact_ident_run(
            "t2",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &winner_run,
        );
        let winner_key = format!("my-bkt/wh/t2/metadata/apitap-runs/{winner_name}");
        let winner_mk = RunMarkerV2::new("winner-h", 1, 0, OBJECT_STORE_RENEW_SECS).unwrap();
        mock.s3_objs
            .lock()
            .unwrap()
            .insert(winner_key.clone(), winner_mk.to_json_bytes());

        let existing = vec![
            ("t1".to_string(), conn.load_table("t1").await.unwrap().unwrap()),
            ("t2".to_string(), conn.load_table("t2").await.unwrap().unwrap()),
        ];
        let loser_run = crate::naming::RunId::mint_drain("loser-src");
        let loser_lease = EpochLease::new(1, "loser-h").unwrap();
        let err = GroupMarkerHandle::start_and_verify(
            conn,
            loser_run,
            loser_lease,
            FenceSignal::new(),
            &existing,
            Some(std::time::Duration::from_secs(60)),
        )
        .await
        .err()
        .expect("post-announce re-check must catch concurrent peer");
        assert!(matches!(err, Error::Locked(_)), "got {err:?}");

        let objs = mock.s3_objs.lock().unwrap();
        assert!(
            objs.contains_key(&winner_key),
            "winner marker must stay intact"
        );
        assert_eq!(
            objs.keys()
                .filter(|k| k.contains("metadata/apitap-runs/"))
                .count(),
            1,
            "loser must have released all of its own markers across t1 and t2"
        );
    }

    #[tokio::test]
    async fn resume_pending_fast_cleanup_respects_takeover_flag_and_epoch_match_with_zero_fence_commits() {
        use crate::ice_marker::{ProofOfDeath, RunMarkerV2, EPOCH_PROP_KEY, OBJECT_STORE_RENEW_SECS};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let run = crate::naming::RunId::mint_drain("resume-src");

        let cdc_snap = Snapshot::builder()
            .with_manifest_list("s3://my-bkt/wh/t_takeover_true/metadata/snap-10-cdc.avro")
            .with_snapshot_id(10)
            .with_sequence_number(2)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::new(),
            })
            .with_schema_id(0)
            .with_timestamp_ms(1_700_000_000_000)
            .build();
        let cdc_snap_json =
            serde_json::to_value(&TableUpdate::AddSnapshot { snapshot: cdc_snap })
                .unwrap()["snapshot"]
                .clone();

        {
            let mut tbls = mock.tables.lock().unwrap();
            tbls.insert(
                "t_match_false".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:boot-h".into())]),
                ),
            );
            tbls.insert(
                "t_higher".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:boot-h".into())]),
                ),
            );
            tbls.insert(
                "t_takeover_true".into(),
                (
                    vec![cdc_snap_json],
                    Some(10),
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:resync-h".into())]),
                ),
            );
            tbls.insert(
                "t_missing_takeover".into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([(EPOCH_PROP_KEY.into(), "2:old-v2".into())]),
                ),
            );
        }

        let mk_key = |tbl: &str, tag: &str| {
            let r = crate::naming::RunId::mint_drain(tag);
            let n = crate::naming::artifact_ident_run(
                tbl,
                crate::naming::Artifact::Staging,
                crate::naming::ROOMY,
                &r,
            );
            format!("my-bkt/wh/{tbl}/metadata/apitap-runs/{n}")
        };
        let k_match = mk_key("t_match_false", "m1");
        let k_higher = mk_key("t_higher", "m2");
        let k_to = mk_key("t_takeover_true", "m3");
        let k_missing = mk_key("t_missing_takeover", "m4");
        {
            let mut objs = mock.s3_objs.lock().unwrap();
            objs.insert(
                k_match.clone(),
                RunMarkerV2::new("boot-h", 2, 1, OBJECT_STORE_RENEW_SECS)
                    .unwrap()
                    .to_json_bytes(),
            );
            objs.insert(
                k_higher.clone(),
                RunMarkerV2::new("resync-h", 3, 1, OBJECT_STORE_RENEW_SECS)
                    .unwrap()
                    .to_json_bytes(),
            );
            objs.insert(
                k_to.clone(),
                RunMarkerV2::new("resync-h", 2, 1, OBJECT_STORE_RENEW_SECS)
                    .unwrap()
                    .with_takeover(true)
                    .to_json_bytes(),
            );
            objs.insert(
                k_missing.clone(),
                br#"{"v":2,"holder":"old-v2","epoch":2,"seq":1,"renew_secs":30}"#.to_vec(),
            );
        }

        let obs = ProofOfDeath::new();
        cleanup_stale_markers_on_resume_pending(
            &conn,
            &["t_match_false", "t_higher", "t_takeover_true", "t_missing_takeover"],
            &run,
            &obs,
        )
        .await;

        assert!(
            mock.commit_bodies.lock().unwrap().is_empty(),
            "fast-path stale marker cleanup must perform ZERO fence commits"
        );
        let objs = mock.s3_objs.lock().unwrap();
        assert!(
            !objs.contains_key(&k_match),
            "matching (epoch, holder) with takeover=false must be deleted"
        );
        assert!(
            objs.contains_key(&k_higher),
            "higher-epoch marker must never be deleted"
        );
        assert!(
            objs.contains_key(&k_to),
            "takeover=true marker must never be deleted even after CDC advanced current snapshot"
        );
        assert!(
            objs.contains_key(&k_missing),
            "older JSON missing takeover defaults to true and must never be deleted"
        );
    }

    #[test]
    fn standalone_compact_and_append_fast_cleanup_and_active_resync_guard() {
        run_iceberg_test_under_pe_guard(standalone_compact_and_append_fast_cleanup_and_active_resync_guard_inner());
    }
    async fn standalone_compact_and_append_fast_cleanup_and_active_resync_guard_inner() {
        use crate::ice_marker::{RunMarkerV2, EPOCH_PROP_KEY, OBJECT_STORE_RENEW_SECS};
        use crate::sink::Sink;

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();
        let mk_key = |tbl: &str, tag: &str| {
            let r = crate::naming::RunId::mint_drain(tag);
            let n = crate::naming::artifact_ident_run(
                tbl,
                crate::naming::Artifact::Staging,
                crate::naming::ROOMY,
                &r,
            );
            format!("my-bkt/wh/{tbl}/metadata/apitap-runs/{n}")
        };

        // Case A: completed bootstrap stale marker (takeover=false, matches table epoch, watermark exists)
        // -> standalone Mode::Replace cleans it with ZERO fence commits.
        let k_done = mk_key("t_done", "boot-done");
        mock.tables.lock().unwrap().insert(
            "t_done".into(),
            (
                Vec::new(),
                None,
                HashMap::from([
                    (EPOCH_PROP_KEY.into(), "2:boot-h".into()),
                    (wm_prop_for("s1"), "100".into()),
                    (cur_prop_for("s1"), CDC_CURSOR.into()),
                ]),
            ),
        );
        mock.s3_objs.lock().unwrap().insert(
            k_done.clone(),
            RunMarkerV2::new("boot-h", 2, 1, OBJECT_STORE_RENEW_SECS)
                .unwrap()
                .to_json_bytes(),
        );
        let run_c = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "compact-src");
        let mut sink_c = IcebergSink::bind(conn.clone(), "t_done", shape, &run_c).unwrap();
        sink_c.prepare(&plan, &lane, false, Mode::Replace).await.unwrap();
        assert_eq!(mock.commit_bodies.lock().unwrap().len(), 0);
        assert!(!mock.s3_objs.lock().unwrap().contains_key(&k_done));
        sink_c.release().await;

        // Case B: active Resync (takeover=true OR higher epoch) -> Mode::Append refuses with Locked.
        for (tbl, ep, h, to) in [
            ("t_resync_to", 2u64, "boot-h", true),
            ("t_resync_hi", 3u64, "resync-h", false),
        ] {
            let k = mk_key(tbl, "resync-act");
            mock.tables.lock().unwrap().insert(
                tbl.into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([
                        (EPOCH_PROP_KEY.into(), "2:boot-h".into()),
                        (wm_prop_for("s1"), "100".into()),
                        (cur_prop_for("s1"), CDC_CURSOR.into()),
                    ]),
                ),
            );
            mock.s3_objs.lock().unwrap().insert(
                k.clone(),
                RunMarkerV2::new(h, ep, 1, OBJECT_STORE_RENEW_SECS)
                    .unwrap()
                    .with_takeover(to)
                    .to_json_bytes(),
            );
            let run_a =
                crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "app-src");
            let mut sink_a = IcebergSink::bind(conn.clone(), tbl, shape, &run_a).unwrap();
            let err = sink_a
                .prepare(&plan, &lane, false, Mode::Append)
                .await
                .err()
                .expect("active resync marker must refuse fast cleanup");
            assert!(matches!(err, Error::Locked(_)), "got {err:?}");
            assert!(mock.s3_objs.lock().unwrap().contains_key(&k));
        }

        // Case C: open apitap.bootstrap-pending.* blocks fast-path cleanup in standalone prepare(),
        // even when watermark exists, takeover=false, and (epoch, holder) matches table.apitap.epoch.
        for mode in [Mode::Replace, Mode::Append] {
            let tbl = if mode == Mode::Replace {
                "t_open_bp_rep"
            } else {
                "t_open_bp_app"
            };
            let k = mk_key(tbl, "live-boot");
            mock.tables.lock().unwrap().insert(
                tbl.into(),
                (
                    Vec::new(),
                    None,
                    HashMap::from([
                        (EPOCH_PROP_KEY.into(), "2:boot-h".into()),
                        (wm_prop_for("s1"), "100".into()),
                        (cur_prop_for("s1"), CDC_CURSOR.into()),
                        (
                            bootstrap_pending_prop_for("s1"),
                            r#"{"group_sig":"g1","lsn":100}"#.into(),
                        ),
                    ]),
                ),
            );
            mock.s3_objs.lock().unwrap().insert(
                k.clone(),
                RunMarkerV2::new("boot-h", 2, 1, OBJECT_STORE_RENEW_SECS)
                    .unwrap()
                    .to_json_bytes(),
            );
            let run_x = crate::naming::RunId::mint_bulk(
                if mode == Mode::Replace {
                    crate::naming::BulkKind::Swap
                } else {
                    crate::naming::BulkKind::Incremental
                },
                "caller-src",
            );
            let mut sink_x = IcebergSink::bind(conn.clone(), tbl, shape, &run_x).unwrap();
            let err = sink_x
                .prepare(&plan, &lane, false, mode)
                .await
                .err()
                .expect("open bootstrap-pending must block fast-path cleanup");
            assert!(matches!(err, Error::Locked(_)), "got {err:?}");
            assert!(mock.s3_objs.lock().unwrap().contains_key(&k));
        }

        // Closed tombstone allows fast-path cleanup cleanly.
        let k_closed = mk_key("t_closed_bp", "boot-done-bp");
        mock.tables.lock().unwrap().insert(
            "t_closed_bp".into(),
            (
                Vec::new(),
                None,
                HashMap::from([
                    (EPOCH_PROP_KEY.into(), "2:boot-h".into()),
                    (wm_prop_for("s1"), "100".into()),
                    (cur_prop_for("s1"), CDC_CURSOR.into()),
                    (
                        bootstrap_pending_prop_for("s1"),
                        BOOTSTRAP_PENDING_CLOSED.into(),
                    ),
                ]),
            ),
        );
        mock.s3_objs.lock().unwrap().insert(
            k_closed.clone(),
            RunMarkerV2::new("boot-h", 2, 1, OBJECT_STORE_RENEW_SECS)
                .unwrap()
                .to_json_bytes(),
        );
        let run_cl = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "compact-cl");
        let mut sink_cl = IcebergSink::bind(conn, "t_closed_bp", shape, &run_cl).unwrap();
        sink_cl
            .prepare(&plan, &lane, false, Mode::Replace)
            .await
            .unwrap();
        assert!(!mock.s3_objs.lock().unwrap().contains_key(&k_closed));
        sink_cl.release().await;
    }

    #[test]
    fn fenced_zero_snapshot_table_504_and_409_retry_commits_actual_data() {
        run_iceberg_test_under_pe_guard(fenced_zero_snapshot_table_504_and_409_retry_commits_actual_data_inner());
    }
    async fn fenced_zero_snapshot_table_504_and_409_retry_commits_actual_data_inner() {
        use crate::ice_marker::{EpochLease, EPOCH_PROP_KEY};
        use crate::sink::{Loader, Sink};

        let mock = spawn_commit2_mock("my-bkt").await;
        let conn = IcebergConn::parse(&mock.cat_url).await.unwrap();
        let shape = crate::pipeline::PipeShape {
            chunk: 64 << 10,
            row_group: RowGroup::Mib8,
            pipes: 1,
        };
        let (plan, lane) = simple_ice_plan_and_lane();

        for (tbl, kind, expected_posts) in [
            ("t_504_landed", MockConflictKind::Timeout504Landed, 2usize),
            ("t_504", MockConflictKind::Timeout504, 3usize),
            ("t_409", MockConflictKind::PlainConflict409, 3usize),
        ] {
            *mock.create_409_props.lock().unwrap() =
                Some(HashMap::from([(EPOCH_PROP_KEY.into(), "1:old".into())]));
            let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
            let mut sink = IcebergSink::bind(conn.clone(), tbl, shape, &run).unwrap();
            sink.set_epoch_lease(EpochLease::new(2, "winner").unwrap());
            sink.prepare(&plan, &lane, false, Mode::Replace)
                .await
                .unwrap();
            let fence_snap_id = sink
                .fenced_snapshot_id
                .expect("0-snapshot table fence must record fenced_snapshot_id");

            let mut loader = sink.loader().await.unwrap();
            loader.send(pgcopy_int_text_rows(&[(1, "alpha")])).await.unwrap();
            assert_eq!(loader.finish().await.unwrap(), 1);

            *mock.conflict_hook.kind.lock().unwrap() = Some(kind);
            sink.finalize(1, Mode::Replace)
                .await
                .expect("504/409 handling must settle with actual data committed once");

            let tbls = mock.tables.lock().unwrap();
            let st = &tbls[tbl];
            assert_eq!(
                st.0.len(),
                2,
                "{tbl}: must have 0-file fence snapshot + real data snapshot"
            );
            let cur_snap_id = st.1.expect("current snapshot must exist");
            assert_ne!(
                cur_snap_id, fence_snap_id,
                "{tbl}: must not report Done on the 0-file fence snapshot"
            );
            assert_eq!(
                st.0.last().unwrap()["summary"]["added-records"],
                "1",
                "{tbl}: real data snapshot must carry added-records=1"
            );
            drop(tbls);
            let post_count = mock
                .commit_bodies
                .lock()
                .unwrap()
                .iter()
                .filter(|(t, _)| t == tbl)
                .count();
            assert_eq!(
                post_count, expected_posts,
                "{tbl}: unexpected catalog POST count"
            );
            sink.release().await;
        }

        // Case (d): 409 during fence because an old writer landed data first.
        // The retried fence snapshot sits on top of snapshot 7777
        // (`parent_snapshot_id == Some(7777)`), so `fenced_snapshot_id` MUST
        // stay `None` and the flipped bootstrap guard must refuse to overwrite.
        let ml_buf = Arc::new(Mutex::new(Vec::new()));
        {
            let mut lw = ManifestListWriter::v2(
                Box::new(SharedWrite(ml_buf.clone())),
                7777,
                None,
                1,
            );
            lw.close().await.unwrap();
        }
        let old_ml_bytes = std::mem::take(&mut *ml_buf.lock().unwrap());
        mock.s3_objs.lock().unwrap().insert(
            "my-bkt/wh/t_fence_race/metadata/snap-7777-old.avro".into(),
            old_ml_bytes,
        );
        let old_snap = Snapshot::builder()
            .with_manifest_list("s3://my-bkt/wh/t_fence_race/metadata/snap-7777-old.avro")
            .with_snapshot_id(7777)
            .with_sequence_number(1)
            .with_summary(Summary {
                operation: Operation::Append,
                additional_properties: HashMap::from([("added-records".into(), "42".into())]),
            })
            .with_schema_id(0)
            .with_timestamp_ms(1_700_000_000_000)
            .build();
        let old_snap_json =
            serde_json::to_value(&TableUpdate::AddSnapshot { snapshot: old_snap }).unwrap()
                ["snapshot"]
                .clone();
        *mock.create_409_props.lock().unwrap() =
            Some(HashMap::from([(EPOCH_PROP_KEY.into(), "1:old".into())]));
        *mock.conflict_hook.kind.lock().unwrap() =
            Some(MockConflictKind::InjectSnapshot(old_snap_json));
        let run_race =
            crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Incremental, "src1");
        let mut sink_race = IcebergSink::bind(conn.clone(), "t_fence_race", shape, &run_race)
            .unwrap();
        sink_race.set_epoch_lease(EpochLease::new(2, "winner").unwrap());
        sink_race
            .prepare(&plan, &lane, false, Mode::Replace)
            .await
            .unwrap();
        assert_eq!(
            sink_race.fenced_snapshot_id, None,
            "fence retried on top of existing snapshot must not set fenced_snapshot_id"
        );
        {
            let tbls = mock.tables.lock().unwrap();
            let st = &tbls["t_fence_race"];
            assert_eq!(st.0.len(), 2, "must have old data snap 7777 + fence snap");
            assert_eq!(
                st.0.last().unwrap()["parent-snapshot-id"],
                serde_json::json!(7777),
                "retried fence snapshot must point at old data snapshot 7777"
            );
        }
        let mut loader_race = sink_race.loader().await.unwrap();
        loader_race
            .send(pgcopy_int_text_rows(&[(1, "overwrite")]))
            .await
            .unwrap();
        assert_eq!(loader_race.finish().await.unwrap(), 1);
        let race_err = sink_race
            .finalize(1, Mode::Replace)
            .await
            .expect_err("flipped bootstrap must refuse to overwrite snapshot 7777");
        assert!(
            matches!(race_err, Error::InvalidInput(ref m) if m.contains("another run published")),
            "expected flipped bootstrap InvalidInput, got {race_err:?}"
        );
        sink_race.release().await;
    }

    #[tokio::test]
    async fn b350_s3_tables_locked_error_names_table_property_and_preserves_object_store() {
        use crate::guard::GuardStore as _;

        let other = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "other-src");
        let blocker = crate::naming::artifact_ident_run(
            "orders",
            crate::naming::Artifact::Staging,
            crate::naming::ROOMY,
            &other,
        );
        let full_prop = format!("{RUN_CLAIM_PROP_PREFIX}{blocker}");
        let run = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "this-src");

        // Part A: S3 Tables (CatalogProperties) — live tokenized blocker + legacy blocker.
        let mock_cat = spawn_commit2_mock("mock--table-s3").await;
        mock_cat.tables.lock().unwrap().insert(
            "orders".into(),
            (
                Vec::new(),
                None,
                HashMap::from([(full_prop.clone(), "held".into())]),
            ),
        );
        let conn_cat = IcebergConn::parse(&mock_cat.cat_url).await.unwrap();
        let loaded_cat = conn_cat.load_table("orders").await.unwrap().unwrap();
        let (guard_cat, is_s3_tables) =
            build_ice_guard_for_loaded(&conn_cat, "orders", &loaded_cat, run.token(), 0, false, None)
                .unwrap();
        assert!(is_s3_tables, "mock--table-s3 must select CatalogProperties");
        assert_eq!(guard_cat.format_blocker_name(&blocker), full_prop);
        assert_eq!(
            guard_cat.format_blocker_name(&full_prop),
            full_prop,
            "format_blocker_name must not double-prefix apitap.run."
        );

        let err_cat = crate::guard::check_peers(
            &guard_cat,
            "orders",
            &run,
            crate::guard::Mine::DeleteLeftovers,
        )
        .await
        .expect_err("S3 Tables claim property must refuse with Error::Locked");
        assert!(matches!(err_cat, Error::Locked(_)), "got {err_cat:?}");
        let msg_cat = err_cat.to_string();
        assert!(
            msg_cat.contains(&format!("remove {full_prop}")),
            "must instruct removing full apitap.run.* property key: {msg_cat}"
        );
        assert!(
            !msg_cat.contains(&format!("{RUN_CLAIM_PROP_PREFIX}{RUN_CLAIM_PROP_PREFIX}")),
            "must never double-prefix apitap.run.: {msg_cat}"
        );
        assert!(
            msg_cat.contains("analytics.orders"),
            "must name Iceberg table label: {msg_cat}"
        );
        assert!(
            msg_cat.contains("table property") && msg_cat.contains("not a table or S3 object"),
            "must clarify Iceberg table property (not table/S3 object): {msg_cat}"
        );

        // Legacy un-tokenized claim property on S3 Tables also carries full key + table property note.
        let legacy_prop = format!("{RUN_CLAIM_PROP_PREFIX}orders__apitap_staging");
        mock_cat.tables.lock().unwrap().insert(
            "orders".into(),
            (
                Vec::new(),
                None,
                HashMap::from([(legacy_prop.clone(), "held".into())]),
            ),
        );
        let err_legacy = crate::guard::check_peers(
            &guard_cat,
            "orders",
            &run,
            crate::guard::Mine::DeleteLeftovers,
        )
        .await
        .expect_err("legacy S3 Tables claim property must refuse with Error::Locked");
        assert!(matches!(err_legacy, Error::Locked(_)), "got {err_legacy:?}");
        let msg_legacy = err_legacy.to_string();
        assert!(
            msg_legacy.contains(&legacy_prop),
            "legacy refusal must include full property key: {msg_legacy}"
        );
        assert!(
            msg_legacy.contains("analytics.orders") && msg_legacy.contains("table property"),
            "legacy refusal must name table and table property: {msg_legacy}"
        );

        // Part B: Standard REST/S3 catalog (ObjectStore) keeps existing object-path wording intact.
        let mock_obj = spawn_commit2_mock("my-bkt").await;
        mock_obj
            .tables
            .lock()
            .unwrap()
            .insert("orders".into(), (Vec::new(), None, HashMap::new()));
        let obj_rel = format!("wh/orders/metadata/apitap-runs/{blocker}");
        mock_obj
            .s3_objs
            .lock()
            .unwrap()
            .insert(format!("my-bkt/{obj_rel}"), b"held".to_vec());
        let conn_obj = IcebergConn::parse(&mock_obj.cat_url).await.unwrap();
        let loaded_obj = conn_obj.load_table("orders").await.unwrap().unwrap();
        let (guard_obj, is_s3_tables_obj) =
            build_ice_guard_for_loaded(&conn_obj, "orders", &loaded_obj, run.token(), 0, false, None)
                .unwrap();
        assert!(!is_s3_tables_obj, "my-bkt must select ObjectStore");
        assert_eq!(guard_obj.format_blocker_name(&obj_rel), obj_rel);
        assert!(guard_obj.locked_cleanup_warning().is_none());

        let err_obj = crate::guard::check_peers(
            &guard_obj,
            "orders",
            &run,
            crate::guard::Mine::DeleteLeftovers,
        )
        .await
        .expect_err("ObjectStore claim marker must refuse with Error::Locked");
        assert!(matches!(err_obj, Error::Locked(_)), "got {err_obj:?}");
        let msg_obj = err_obj.to_string();
        assert!(
            msg_obj.contains(&format!("remove {obj_rel}")),
            "ObjectStore refusal must keep object key path: {msg_obj}"
        );
        assert!(
            !msg_obj.contains(RUN_CLAIM_PROP_PREFIX) && !msg_obj.contains("table property"),
            "ObjectStore refusal must not emit S3 Tables property note: {msg_obj}"
        );
    }
}
