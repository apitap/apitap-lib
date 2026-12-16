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

use crate::aws::read_credentials;
use crate::error::{Error, Result};
use crate::plan::{
    resolve_watermark, wm_max, Delivered, DestState, Lane, TablePlan, WireFormat, WmArbitration,
};
use crate::sink::s3::{Multipart, S3Conn};
use crate::wire::bqparquet::{
    merge_key_ok, parquet_col_ok, parquet_field, ParquetEncoder, RowGroup,
};
use crate::Mode;
use iceberg::io::{FileIO, FileWrite};
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, ManifestFile,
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
}

// ============================================================================
// Connection: URL parse + hand-rolled REST catalog client
// ============================================================================

#[derive(Clone)]
pub(crate) struct IcebergConn {
    http: reqwest::Client,
    /// `scheme://host[:port][/base]` — no trailing slash.
    base: String,
    /// Catalog-assigned path prefix from `GET /v1/config` ("" when absent).
    prefix: String,
    warehouse: Option<String>,
    token: Option<String>,
    pub(crate) namespace: String,
    s3_endpoint: Option<String>,
    region: String,
    creds: crate::aws::AwsCreds,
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

impl IcebergConn {
    pub(crate) async fn parse(url: &str) -> Result<Self> {
        let u =
            reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("iceberg url", url, e))?;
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
        let namespace = dec(u.path().trim_matches('/'))?;
        if namespace.is_empty() {
            return Err(Error::InvalidInput(
                "iceberg url needs a namespace: iceberg://host:port/<namespace>".into(),
            ));
        }
        if namespace.contains('.') || namespace.contains('/') {
            return Err(Error::InvalidInput(format!(
                "iceberg: multi-level namespace '{namespace}' isn't supported yet — \
                 use a single-level namespace"
            )));
        }
        let (mut warehouse, mut base, mut token, mut tls) = (None, None, None, None);
        let (mut endpoint, mut region) = (None, None);
        let (mut key_id, mut secret, mut session) = (None, None, None);
        let mut int_delta = false;
        for pair in u.query().unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let (k, v) = (dec(k)?, dec(v)?);
            match k.as_str() {
                "warehouse" => warehouse = Some(v),
                "base" => base = Some(v.trim_matches('/').to_string()),
                "token" => token = Some(v),
                "tls" => tls = Some(v == "1" || v == "true"),
                "endpoint" => endpoint = Some(v),
                "region" => region = Some(v),
                "access_key_id" => key_id = Some(v),
                "secret_access_key" => secret = Some(v),
                "session_token" => session = Some(v),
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
                         token, tls, endpoint, region, access_key_id, secret_access_key, \
                         session_token, int_encoding)"
                    )))
                }
            }
        }
        // Loopback catalogs default to http (dev: Lakekeeper/MinIO on one box);
        // anything remote defaults to https. `tls=0/1` overrides either way.
        let local = host == "localhost"
            || host.starts_with("127.")
            || host == "[::1]"
            || host.starts_with("host.docker.internal");
        let scheme = match tls {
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
        let region = region
            .or_else(|| std::env::var("AWS_REGION").ok())
            .unwrap_or_else(|| "us-east-1".into());
        let creds = read_credentials(key_id, secret, session)?;
        let mut conn = Self {
            http: crate::http::client(),
            base,
            prefix: String::new(),
            warehouse,
            token,
            namespace,
            s3_endpoint: endpoint,
            region,
            creds,
            int_delta,
        };
        conn.fetch_config().await?;
        Ok(conn)
    }

    fn req(&self, method: reqwest::Method, url: String) -> reqwest::RequestBuilder {
        let mut r = self.http.request(method, url);
        if let Some(t) = &self.token {
            r = r.bearer_auth(t);
        }
        r
    }

    fn v1(&self, rest: &str) -> String {
        if self.prefix.is_empty() {
            format!("{}/v1/{rest}", self.base)
        } else {
            format!("{}/v1/{}/{rest}", self.base, self.prefix)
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

    /// `GET /v1/config` — resolves the path prefix some catalogs (Lakekeeper)
    /// put in front of every route.
    async fn fetch_config(&mut self) -> Result<()> {
        let mut url = format!("{}/v1/config", self.base);
        if let Some(w) = &self.warehouse {
            url.push_str(&format!("?warehouse={}", enc_q(w)));
        }
        let r = self
            .req(reqwest::Method::GET, url)
            .send()
            .await
            .map_err(|e| {
                Error::Transfer(format!("iceberg catalog config: {}", crate::http::why(e)))
            })?;
        let v = Self::body_ok(r, "config").await?;
        self.prefix = v["overrides"]["prefix"]
            .as_str()
            .or_else(|| v["defaults"]["prefix"].as_str())
            .unwrap_or("")
            .trim_matches('/')
            .to_string();
        Ok(())
    }

    async fn ensure_namespace(&self) -> Result<()> {
        let get = self
            .req(
                reqwest::Method::GET,
                self.v1(&format!("namespaces/{}", enc_q(&self.namespace))),
            )
            .send()
            .await
            .map_err(|e| Error::Transfer(format!("iceberg catalog: {}", crate::http::why(e))))?;
        if get.status().is_success() {
            return Ok(());
        }
        let r = self
            .req(reqwest::Method::POST, self.v1("namespaces"))
            .json(&serde_json::json!({"namespace": [self.namespace], "properties": {}}))
            .send()
            .await
            .map_err(|e| Error::Transfer(format!("iceberg catalog: {}", crate::http::why(e))))?;
        // 409 = raced another creator; that is success for "ensure".
        if r.status().is_success() || r.status().as_u16() == 409 {
            Ok(())
        } else {
            Self::body_ok(r, "create namespace").await.map(|_| ())
        }
    }

    /// `None` when the table doesn't exist.
    async fn load_table(&self, table: &str) -> Result<Option<TableMetadata>> {
        let r = self
            .req(
                reqwest::Method::GET,
                self.v1(&format!(
                    "namespaces/{}/tables/{}",
                    enc_q(&self.namespace),
                    enc_q(table)
                )),
            )
            .send()
            .await
            .map_err(|e| Error::Transfer(format!("iceberg catalog: {}", crate::http::why(e))))?;
        if r.status().as_u16() == 404 {
            return Ok(None);
        }
        if r.status().is_success() {
            #[derive(serde::Deserialize)]
            struct LoadTableResp {
                metadata: TableMetadata,
            }
            let bytes = r.bytes().await.map_err(|e| {
                Error::Transfer(format!("iceberg catalog load table: {}", crate::http::why(e)))
            })?;
            let parsed: LoadTableResp = serde_json::from_slice(&bytes).map_err(|e| {
                Error::Transfer(format!("iceberg: table metadata didn't parse: {e}"))
            })?;
            return Ok(Some(parsed.metadata));
        }
        let v = Self::body_ok(r, "load table").await?;
        let meta: TableMetadata = serde_json::from_value(v["metadata"].clone())
            .map_err(|e| Error::Transfer(format!("iceberg: table metadata didn't parse: {e}")))?;
        Ok(Some(meta))
    }

    /// `DELETE …/tables/{t}` (no purge: the caller only drops a table that
    /// never had a snapshot, so it references no data).
    async fn drop_table(&self, table: &str) -> Result<()> {
        let r = self
            .req(
                reqwest::Method::DELETE,
                self.v1(&format!(
                    "namespaces/{}/tables/{}",
                    enc_q(&self.namespace),
                    enc_q(table)
                )),
            )
            .send()
            .await
            .map_err(|e| Error::Transfer(format!("iceberg catalog: {}", crate::http::why(e))))?;
        if r.status().is_success() || r.status().as_u16() == 404 {
            Ok(())
        } else {
            Self::body_ok(r, "drop table").await.map(|_| ())
        }
    }

    async fn create_table(&self, table: &str, schema: &Schema) -> Result<TableMetadata> {
        let body = serde_json::json!({
            "name": table,
            "schema": serde_json::to_value(schema)
                .map_err(|e| Error::Transfer(format!("iceberg: schema serialize: {e}")))?,
            "stage-create": false,
            "properties": {
                "write.parquet.compression-codec": "snappy",
                "created-by": "apitap",
                // Never the catalog's default: apitap writes v2 manifests and
                // snapshots, which a v3 table would reject or mis-take (P2).
                "format-version": "2",
            },
        });
        let r = self
            .req(
                reqwest::Method::POST,
                self.v1(&format!("namespaces/{}/tables", enc_q(&self.namespace))),
            )
            .json(&body)
            .send()
            .await
            .map_err(|e| Error::Transfer(format!("iceberg catalog: {}", crate::http::why(e))))?;
        if r.status().as_u16() == 409 {
            // Raced another creator — load what won.
            return self.load_table(table).await?.ok_or_else(|| {
                Error::Transfer("iceberg: create raced but table then vanished".into())
            });
        }
        let v = Self::body_ok(r, "create table").await?;
        serde_json::from_value(v["metadata"].clone())
            .map_err(|e| Error::Transfer(format!("iceberg: created metadata didn't parse: {e}")))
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
        #[derive(serde::Serialize)]
        struct CommitIdent<'a> {
            namespace: [&'a str; 1],
            name: &'a str,
        }
        #[derive(serde::Serialize)]
        struct CommitTableReq<'a> {
            identifier: CommitIdent<'a>,
            requirements: &'a [TableRequirement],
            updates: &'a [TableUpdate],
        }
        let body = CommitTableReq {
            identifier: CommitIdent {
                namespace: [&self.namespace],
                name: table,
            },
            requirements,
            updates,
        };
        let r = match self
            .req(
                reqwest::Method::POST,
                self.v1(&format!(
                    "namespaces/{}/tables/{}",
                    enc_q(&self.namespace),
                    enc_q(table)
                )),
            )
            .json(&body)
            .send()
            .await
        {
            Ok(r) => r,
            // A transport error after the POST was sent is the ambiguous
            // case: the request may have been applied. The caller settles it
            // against the table's own metadata, never by assuming failure.
            Err(e) => {
                return Ok(CommitTry::Unknown(Error::Transfer(format!(
                    "iceberg commit: {e}"
                ))))
            }
        };
        match commit_status_class(r.status().as_u16()) {
            // A 2xx IS done: the body is informational, and a proxy's
            // truncated/empty 200 must not turn a landed commit into a
            // failure the sweep then acts on (review P0-5).
            CommitClass::Done => Ok(CommitTry::Done),
            CommitClass::Conflict => Ok(CommitTry::Conflict),
            CommitClass::Unknown => Ok(CommitTry::Unknown(
                Self::body_ok(r, "commit").await.unwrap_err(),
            )),
            CommitClass::Failed => {
                Self::body_ok(r, "commit").await?;
                Ok(CommitTry::Done)
            }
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

/// What one commit attempt told us.
enum CommitTry {
    Done,
    Conflict,
    /// The request may or may not have landed; the client-chosen snapshot id
    /// decides (see `snapshot_landed`).
    Unknown(Error),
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

/// `s3://bucket/key…` (or s3a) → (bucket, key-without-leading-slash).
fn split_s3_uri(uri: &str) -> Result<(String, String)> {
    let rest = uri
        .strip_prefix("s3://")
        .or_else(|| uri.strip_prefix("s3a://"))
        .ok_or_else(|| {
            Error::InvalidInput(format!(
                "iceberg: table location '{uri}' isn't s3:// — only S3-compatible \
                 storage is supported for now"
            ))
        })?;
    let (bucket, key) = rest.split_once('/').unwrap_or((rest, ""));
    Ok((bucket.to_string(), key.trim_matches('/').to_string()))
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
pub(crate) struct IceGuard {
    s3: S3Conn,
    /// `<table location>/metadata/apitap-runs/` — its own prefix, not
    /// `metadata/` itself, which holds every manifest the table ever had.
    prefix: String,
    label: String,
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

    async fn list(
        &self,
        _bare: &str,
        _kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        Ok(self
            .s3
            .list(&self.prefix)
            .await?
            .into_iter()
            .map(|key| crate::guard::Listed {
                canonical: key.rsplit('/').next().unwrap_or(&key).to_string(),
                raw: key,
            })
            .collect())
    }

    /// A one-line object whose NAME is the claim; the body only tells a human
    /// who finds one what it is.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        self.s3
            .put_object(
                &format!("{}{raw}", self.prefix),
                format!(
                    "apitap run claim for {} — safe to delete once no run is loading this table\n",
                    self.label
                )
                .into_bytes(),
            )
            .await
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        let key = if raw.starts_with(&self.prefix) {
            raw.to_string()
        } else {
            format!("{}{raw}", self.prefix)
        };
        self.s3.delete(&key).await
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
    s3: Option<S3Conn>,
    /// Table location, no trailing slash (`s3://bucket/…/table`).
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
    /// Merge only: (column index, table field id).
    merge_key: Option<(usize, i32)>,
    source_id: Option<String>,
    done: Arc<Mutex<Vec<FileDone>>>,
    next_file: AtomicU64,
    // -- request diet (round I F3): a stateful idle run paid 3 namespace +
    // 3 table GETs (dest_state, prepare, dest_state again after the claim).
    /// The namespace is known to exist (checked once per run).
    ns_ok: bool,
    /// The table `dest_state` loaded, handed to `prepare` (the commit's
    /// requirements catch a table that moved in between).
    loaded: Option<TableMetadata>,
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
}

impl IcebergSink {
    pub(crate) fn bind(
        conn: IcebergConn,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        let bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t);
        Ok(Self {
            conn,
            table: bare.to_string(),
            run_id: uuid::Uuid::new_v4().simple().to_string(),
            run: run.clone(),
            announced: std::sync::Mutex::new(None),
            meta: None,
            s3: None,
            location: String::new(),
            key_prefix: String::new(),
            names: Arc::new(Vec::new()),
            delivered: Arc::new(Vec::new()),
            row_group: shape.row_group,
            max_writers: shape.pipes.max(1),
            writers: Mutex::new(Vec::new()),
            next_loader: std::sync::atomic::AtomicUsize::new(0),
            field_ids: Arc::new(Vec::new()),
            field_required: Arc::new(Vec::new()),
            cursor: None,
            merge_key: None,
            source_id: None,
            done: Arc::new(Mutex::new(Vec::new())),
            next_file: AtomicU64::new(0),
            ns_ok: false,
            loaded: None,
            boot: None,
            seeded: None,
            stored_tie: None,
            created: None,
        })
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

    /// This destination as the guard sees it: the claim prefix under the
    /// table's own location, which only the catalog knows — so it exists only
    /// once `bind_storage` has run.
    fn guard(&self) -> IceGuard {
        IceGuard {
            s3: self.s3.clone().expect("storage bound before the claim"),
            prefix: self.claim_prefix(),
            label: format!("{}.{}", self.conn.namespace, self.table),
        }
    }

    /// Drop this run's claim. Best effort on purpose: the transfer is already
    /// decided by the time this runs, and a marker left behind is named by the
    /// next run's refusal rather than turned into a failure of this one.
    async fn release(&self) {
        let a = self.announced.lock().expect("announcement").take();
        if let (Some(a), true) = (a, self.s3.is_some()) {
            if let Err(a) = crate::guard::release(&self.guard(), a).await {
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

    /// Bind the S3 side from the catalog-assigned table location.
    fn bind_storage(&mut self, meta: &TableMetadata) -> Result<()> {
        let (s3, location, key_prefix) = storage_for(&self.conn, meta)?;
        self.key_prefix = key_prefix;
        self.s3 = Some(s3);
        self.location = location;
        self.meta = Some(meta.clone());
        Ok(())
    }

    fn uri_to_key(&self, uri: &str) -> Result<String> {
        uri_key(uri)
    }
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

/// (S3 client, table location, '/'-terminated key prefix) from catalog metadata.
fn storage_for(conn: &IcebergConn, meta: &TableMetadata) -> Result<(S3Conn, String, String)> {
    // v2 only: a v3 table passed the old v1-only check and got v2 manifest
    // lists and snapshots without row lineage — a rejected commit or a
    // spec-violating table, depending on the catalog (P2, R2-25).
    if meta.format_version() != FormatVersion::V2 {
        return Err(Error::InvalidInput(format!(
            "iceberg: this is a format-version {} table — apitap writes v2 tables \
             only (recreate the table as v2)",
            meta.format_version() as u8
        )));
    }
    let location = meta.location().trim_end_matches('/').to_string();
    let (bucket, key) = split_s3_uri(&location)?;
    let key_prefix = if key.is_empty() {
        String::new()
    } else {
        format!("{key}/")
    };
    let s3 = S3Conn::from_parts_with_client(
        bucket,
        conn.s3_endpoint.clone(),
        conn.region.clone(),
        conn.creds.clone(),
        conn.http.clone(),
    )?;
    Ok((s3, location, key_prefix))
}

fn uri_key(uri: &str) -> Result<String> {
    split_s3_uri(uri).map(|(_, k)| k)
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
        s3: &S3Conn,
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
        if mode == Mode::Merge {
            match plan.pk_cols.as_slice() {
                [_single] => {}
                [] => {
                    return Err(Error::InvalidInput(
                        "iceberg merge needs a primary key on the source table".into(),
                    ))
                }
                many => {
                    return Err(Error::InvalidInput(format!(
                        "iceberg merge supports a single-column merge key for now — \
                         the source PK is composite ({})",
                        many.join(", ")
                    )))
                }
            }
        }
        self.ensure_namespace_once().await?;
        let Some(meta) = self.conn.load_table(&self.table).await? else {
            self.loaded = None;
            return Ok(DestState {
                exists: false,
                watermark: None,
            });
        };
        // Name-level drift check now (types conform in prepare, where the
        // lane's delivered types exist): a mis-append must fail before bytes move.
        let theirs = meta.current_schema().as_struct().fields().to_vec();
        for c in &plan.cols {
            if !theirs.iter().any(|f| f.name == c.name) {
                return Err(Error::InvalidInput(format!(
                    "iceberg: destination table has no column '{}' — schema drift; \
                     drop the table or align it",
                    c.name
                )));
            }
        }
        if theirs.len() != plan.cols.len() {
            return Err(Error::InvalidInput(format!(
                "iceberg: destination table has {} columns, the source delivers {} — \
                 schema drift; drop the table or align it",
                theirs.len(),
                plan.cols.len()
            )));
        }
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
                    self.bind_storage(&meta)?;
                    let max = self.dest_data_max(&meta, cursor).await?;
                    self.boot = Some((snap, cursor.to_string(), max.clone()));
                    max
                }
            }
        } else {
            None
        };
        self.loaded = Some(meta.clone());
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
        let mut names = Vec::new();
        let mut delivered = Vec::new();
        for (c, lc) in plan.cols.iter().zip(lane.cols.iter()) {
            if !parquet_col_ok(plan.engine, &c.udt, c.precision) {
                return Err(Error::InvalidInput(format!(
                    "column {} has type {} — the parquet lane can't encode it; \
                     cast it in a source view (e.g. {}::text)",
                    c.name, c.udt, c.name
                )));
            }
            names.push(c.name.clone());
            delivered.push(lc.delivered.clone());
        }
        self.ensure_namespace_once().await?;
        let found = match self.loaded.take() {
            Some(m) => Some(m),
            None => self.conn.load_table(&self.table).await?,
        };
        let meta = match found {
            Some(m) => {
                // The bulk commit writes `partition(Struct::empty())`; an
                // EXISTING partitioned table would instead fail inside
                // iceberg-rust's construct_partition_summaries (a zip_eq
                // panic) AFTER the whole load, leaving the claim behind and
                // every later run refused (review round 2 R2-5). Same rule
                // cdc_bind applies, moved up front where it costs nothing.
                if !m.default_partition_spec().is_unpartitioned() {
                    return Err(Error::InvalidInput(format!(
                        "iceberg table '{}' is partitioned — apitap writes unpartitioned tables only; land into an unpartitioned table, or export and partition it on the warehouse side",
                        self.table
                    )));
                }
                m
            }
            None => {
                let schema = build_schema(&names, &delivered)?;
                let m = self.conn.create_table(&self.table, &schema).await?;
                self.created = Some(m.uuid());
                m
            }
        };
        let (ids, required) = conform_ids(&meta, &names, &delivered)?;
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
        if mode == Mode::Merge {
            let key =
                plan.pk_cols.first().cloned().ok_or_else(|| {
                    Error::InvalidInput("iceberg merge needs a primary key".into())
                })?;
            let idx = names.iter().position(|n| n == &key).ok_or_else(|| {
                Error::InvalidInput(format!("iceberg merge: key column '{key}' not delivered"))
            })?;
            self.merge_key = Some((idx, ids[idx]));
        }
        self.bind_storage(&meta)?;
        // Before a single byte moves, and after storage is bound (the marker
        // lives under the table's own location, which only the catalog knows).
        let a = crate::guard::announce(&self.guard(), &self.table, &self.run).await?;
        *self.announced.lock().expect("announcement") = Some(a);
        crate::guard::check_peers(
            &self.guard(),
            &self.table,
            &self.run,
            crate::guard::Mine::Keep,
        )
        .await?;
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
            let data = Multipart::lazy(key);
            // Merge only: a second multipart streams the equality-delete keys in
            // lockstep with the data file (one delete file per data file, I6).
            let del = if self.merge_key.is_some() {
                let dkey = format!(
                    "{}data/{}-{n:05}-deletes.parquet",
                    self.key_prefix, self.run_id
                );
                let dpath = format!(
                    "{}/data/{}-{n:05}-deletes.parquet",
                    self.location, self.run_id
                );
                Some((Multipart::lazy(dkey), dpath))
            } else {
                None
            };
            let mut pq = ParquetEncoder::new_ext(
                self.names.as_ref().clone(),
                self.delivered.as_ref().clone(),
                self.cursor,
                Some(self.field_ids.as_ref().clone()),
                self.merge_key.map(|(i, _)| i),
                self.row_group,
                crate::wire::bqparquet::ParquetLane::Iceberg,
            )?;
            pq.require(&self.field_required);
            pq.int_delta(self.conn.int_delta);
            let tie_on = self.merge_key.is_some();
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
        self.release().await;
    }

    async fn discard(&self) -> Result<()> {
        let Some(s3) = self.s3.clone() else {
            return Ok(()); // prepare never got as far as binding storage
        };
        // Belt for `abort_multipart_noted` failing (as `S3Sink::discard`): this
        // run's data/delete-file uploads all carry its run id under data/, and
        // an incomplete one has no completed object for `sweep` to reach.
        let prefix = format!("{}data/{}-", self.key_prefix, self.run_id);
        if let Ok(ups) = s3.list_multipart_uploads(&prefix).await {
            for (k, id) in ups {
                let _ = s3.abort_multipart(&k, &id).await;
            }
        }
        let files = std::mem::take(&mut *self.done.lock().expect("done list"));
        sweep(&s3, &files).await;
        if let Some(uuid) = self.created {
            // Still ours (same uuid) and zero snapshots (ruling 6): this
            // run's claim is held until the release below, so no peer can
            // have committed into it. Best-effort, like the sweep.
            if let Ok(Some(m)) = self.conn.load_table(&self.table).await {
                if m.uuid() == uuid && m.snapshots().next().is_none() {
                    let _ = self.conn.drop_table(&self.table).await;
                }
            }
        }
        self.release().await;
        Ok(())
    }

    async fn finalize(&self, rows: u64, mode: Mode) -> Result<()> {
        let s3 = self.s3.clone().expect("prepare ran");
        let files = std::mem::take(&mut *self.done.lock().expect("done list"));
        if rows == 0 {
            sweep(&s3, &files).await;
            if matches!(mode, Mode::Append | Mode::Merge) {
                self.store_seeded_watermark().await;
            }
            self.release().await;
            return Ok(());
        }
        let out = match self.commit(&s3, &files, mode).await {
            Ok(CommitEnd::Done) => Ok(()),
            Ok(CommitEnd::Unknown(e)) => {
                // The catalog might have landed the snapshot: sweeping its
                // files would corrupt a live table. Orphans are the cheaper
                // risk; a re-run settles it (review P0-5).
                Err(e)
            }
            Err(e) => {
                // The commit never happened — no snapshot references these
                // objects; sweep them so a failed run leaves no stray bytes.
                // (0.56.0 never swept the one merge delete object here.)
                sweep(&s3, &files).await;
                Err(e)
            }
        };
        // Released on both arms: a run that failed at the commit is just as
        // finished as one that succeeded, and leaving its marker would make the
        // next run wait out the reap horizon for nothing.
        self.release().await;
        out
    }
}

impl IcebergSink {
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
        match self.conn.commit_table(&self.table, &requirements, &updates).await {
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
async fn sweep(s3: &S3Conn, files: &[FileDone]) {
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
    async fn commit(&self, s3: &S3Conn, files: &[FileDone], mode: Mode) -> Result<CommitEnd> {
        let mut ambiguous = false;
        match self.commit_inner(s3, files, mode, &mut ambiguous).await {
            Err(e) if ambiguous => Ok(CommitEnd::Unknown(e)),
            other => other,
        }
    }

    async fn commit_inner(
        &self,
        s3: &S3Conn,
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
                DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(f.path.clone())
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition_value(&pspec))
                    .record_count(f.rows)
                    .file_size_in_bytes(f.bytes)
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))
            })
            .collect::<Result<_>>()?;

        // -- merge: one equality-delete file per data file, streamed by the
        // loaders (the delta's keys never gather in memory; I4/I6)
        let delete_files = delete_data_files(
            files,
            mode,
            self.merge_key.map(|(_, fid)| fid),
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
            if flipped && parent.is_some_and(|p| !tried.contains(&p)) {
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
            if mode == Mode::Replace {
                let stale: Vec<String> = meta
                    .properties()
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
                    .cloned()
                    .collect();
                if !stale.is_empty() {
                    updates.push(TableUpdate::RemoveProperties { removals: stale });
                }
            }
            // A flipped bootstrap is a first incremental run: it seeds its own
            // state like any append, or run 2 must rebuild the watermark from
            // footer statistics — which a decimal cursor could not (M-34).
            if mode != Mode::Replace || flipped {
                if let Some(wm) = &new_wm {
                    let cursor_name = self
                        .cursor
                        .map(|(i, _)| self.names[i].clone())
                        .unwrap_or_default();
                    let mut set = HashMap::from([
                        (self.wm_prop(), wm.clone()),
                        (self.cur_prop(), cursor_name),
                    ]);
                    if mode == Mode::Merge {
                        set.insert(self.tie_prop(), tie_render(merged_tie(files, numeric).1));
                    }
                    updates.push(TableUpdate::SetProperties { updates: set });
                }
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

            let commit_try = match self
                .conn
                .commit_table(&self.table, &requirements, &updates)
                .await
            {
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
                        Ok(Some(t)) => t,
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
                Ok(Some(t)) => t,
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
    fid: Option<i32>,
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
    let fid = fid.ok_or_else(|| {
        Error::Transfer("iceberg merge: no merge-key field id resolved in prepare".into())
    })?;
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
                .equality_ids(Some(vec![fid]))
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
        w.add_file(df.clone(), UNASSIGNED_SEQUENCE_NUMBER)
            .map_err(|e| Error::Transfer(format!("iceberg manifest: {e}")))?;
    }
    let mf = w
        .write_manifest_file()
        .await
        .map_err(|e| Error::Transfer(format!("iceberg manifest: {e}")))?;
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

/// A one-column parquet file holding the merge keys (the equality-delete
/// file). Field id must be the TABLE's id for that column.
fn write_delete_parquet(
    name: &str,
    d: &Delivered,
    field_id: i32,
    ints: &[i64],
    texts: &[String],
) -> Result<Vec<u8>> {
    // The same gate the bulk encoder's key companion asks (I7/I5): one
    // spelling for what a merge key may be.
    merge_key_ok(d)?;
    use parquet::basic::Compression;
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type;

    // The schema is spelled once for both lanes: the companion's field comes
    // from the same `parquet_field`, so field id, physical type and logical
    // type cannot drift.
    let field = parquet_field(name, d, field_id, crate::wire::bqparquet::ParquetLane::Iceberg)?;
    let schema = Arc::new(
        Type::group_type_builder("schema")
            .with_fields(vec![field])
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
        let mut col = rg
            .next_column()
            .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?
            .expect("one column");
        let defs: Vec<i16>;
        match d {
            Delivered::Int { .. } => {
                defs = vec![1; ints.len()];
                col.typed::<Int64Type>()
                    .write_batch(ints, Some(&defs), None)
                    .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
            }
            _ => {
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
                defs = vec![1; vals.len()];
                col.typed::<ByteArrayType>()
                    .write_batch(&vals, Some(&defs), None)
                    .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
            }
        }
        col.close()
            .map_err(|e| Error::Transfer(format!("delete parquet: {e}")))?;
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
) -> Result<Option<TableMetadata>> {
    conn.load_table(table).await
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
    let Some(meta) = conn.load_table(table).await? else {
        return Ok(None);
    };
    Ok(state_row_of(meta.properties(), source_id))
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
    let Some(meta) = conn.load_table(table).await? else {
        return Ok(());
    };
    let removals: Vec<String> = [
        wm_prop_for(source_id),
        cur_prop_for(source_id),
        rows_prop_for(source_id),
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

/// Batched props-only watermark commit for one Iceberg table — collapses
/// bootstrap's `(main, mysnap-meta)` or multi-source marks into ONE catalog POST.
pub(crate) async fn cdc_set_watermarks(
    conn: &IcebergConn,
    table: &str,
    cached: Option<TableMetadata>,
    marks: &[(String, u64, u64)],
) -> Result<()> {
    if marks.is_empty() {
        return Ok(());
    }
    let meta = match cached {
        Some(m) => m,
        None => conn.load_table(table).await?.ok_or_else(|| {
            Error::Transfer(format!(
                "log_based: iceberg table '{table}' is GONE — dropped mid-run? \
                 The next run re-bootstraps with a full load"
            ))
        })?,
    };
    let mut prop_updates = HashMap::with_capacity(marks.len() * 3);
    for (source_id, lsn, rows) in marks {
        prop_updates.insert(wm_prop_for(source_id), lsn.to_string());
        prop_updates.insert(cur_prop_for(source_id), CDC_CURSOR.to_string());
        prop_updates.insert(rows_prop_for(source_id), rows.to_string());
    }
    let updates = vec![TableUpdate::SetProperties {
        updates: prop_updates,
    }];
    let requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
    match conn.commit_table(table, &requirements, &updates).await? {
        CommitTry::Done => Ok(()),
        CommitTry::Conflict => {
            // UuidMatch only fails when the table was dropped and recreated —
            // stamping an LSN onto a stranger's table would corrupt it.
            Err(Error::Transfer(format!(
                "log_based: iceberg watermark commit for '{table}' conflicted — \
                 was the table replaced by another writer?"
            )))
        }
        // Props-only commit: no snapshot id exists to settle an ambiguous
        // answer. Fail loudly; the caller's next run retries the stamp.
        CommitTry::Unknown(e) => Err(e),
    }
}

#[allow(dead_code)]
pub(crate) async fn cdc_set_watermark(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    lsn: u64,
) -> Result<()> {
    cdc_set_watermarks(conn, table, None, &[(source_id.to_string(), lsn, 0)]).await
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
    let Some(meta) = conn.load_table(table).await? else {
        return Ok(None);
    };
    Ok(meta
        .properties()
        .get(&relid_prop_for(source_id))
        .and_then(|v| v.parse().ok()))
}

pub(crate) async fn cdc_set_source_rel(
    conn: &IcebergConn,
    table: &str,
    source_id: &str,
    relid: u32,
) -> Result<()> {
    let meta = conn.load_table(table).await?.ok_or_else(|| {
        Error::Transfer(format!(
            "log_based: iceberg table '{table}' is GONE — dropped mid-run?"
        ))
    })?;
    let updates = vec![TableUpdate::SetProperties {
        updates: HashMap::from([(relid_prop_for(source_id), relid.to_string())]),
    }];
    let requirements = vec![TableRequirement::UuidMatch { uuid: meta.uuid() }];
    match conn.commit_table(table, &requirements, &updates).await? {
        CommitTry::Done => Ok(()),
        CommitTry::Conflict => Err(Error::Transfer(format!(
            "log_based: iceberg source-relid commit for '{table}' conflicted — \
             was the table replaced by another writer?"
        ))),
        CommitTry::Unknown(e) => Err(e),
    }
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
    s3: S3Conn,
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

/// Bind an already-loaded [`TableMetadata`] to the stream's column layout without
/// an extra catalog GET. `wal_oids[i] == 0` derives [`Delivered`] from the
/// table's Iceberg schema (MySQL/MariaDB binlog lane).
pub(crate) fn cdc_bind_from_meta(
    conn: &IcebergConn,
    table: &str,
    meta: TableMetadata,
    wal_cols: &[String],
    wal_oids: &[u32],
) -> Result<CdcBound> {
    if !meta.default_partition_spec().is_unpartitioned() {
        return Err(Error::InvalidInput(format!(
            "log_based: iceberg table '{table}' is partitioned — the log_based \
             apply writes unpartitioned tables only (same as merge)"
        )));
    }
    let schema = meta.current_schema();
    let delivered: Vec<Delivered> = wal_cols
        .iter()
        .zip(wal_oids.iter())
        .map(|(n, &oid)| {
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
        .collect::<Result<_>>()?;
    let (field_ids, field_required) = conform_ids(&meta, wal_cols, &delivered)?;
    let (s3, location, key_prefix) = storage_for(conn, &meta)?;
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

/// Bind an already-loaded [`TableMetadata`] against an explicit `delivered`
/// vector (used by `mysnap` to verify exact 1-to-1 MySQL→Iceberg schema match).
pub(crate) fn cdc_bind_delivered_from_meta(
    conn: &IcebergConn,
    table: &str,
    meta: TableMetadata,
    cols: &[String],
    delivered: Vec<Delivered>,
) -> Result<CdcBound> {
    if !meta.default_partition_spec().is_unpartitioned() {
        return Err(Error::InvalidInput(format!(
            "log_based: iceberg table '{table}' is partitioned — the log_based \
             apply writes unpartitioned tables only (same as merge)"
        )));
    }
    let (field_ids, field_required) = conform_ids(&meta, cols, &delivered)?;
    let (s3, location, key_prefix) = storage_for(conn, &meta)?;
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
    let meta = conn.load_table(table).await?.ok_or_else(|| {
        Error::Transfer(format!(
            "log_based: iceberg table '{table}' has a watermark but is GONE — \
             dropped? The state went with it; the next run re-bootstraps"
        ))
    })?;
    cdc_bind_from_meta(conn, table, meta, wal_cols, wal_oids)
}

/// One collapsed window, rendered: the data-file bytes plus the delete-key
/// set (exactly one of `delete_ints`/`delete_texts` is populated — the PK's
/// type picks the arm, like the merge path's streamed key companion).
pub(crate) struct CdcWindow {
    /// Finished parquet bytes + row count (`None`: delete-only/truncate window).
    pub(crate) data: Option<(Vec<u8>, u64)>,
    pub(crate) delete_ints: Vec<i64>,
    pub(crate) delete_texts: Vec<String>,
    pub(crate) truncate: bool,
    pub(crate) end_lsn: u64,
}

impl CdcBound {
    pub(crate) fn s3(&self) -> &S3Conn {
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

    /// ONE snapshot carries the window's data file, its equality-delete file
    /// and the LSN watermark(s) — the same all-or-nothing story as the Postgres
    /// dest's single transaction. Same-snapshot data is exempt from its own
    /// deletes (sequence inheritance), which is exactly the upsert we need.
    /// A WAL TRUNCATE starts the manifest list fresh (no carry-over).
    pub(crate) async fn cdc_commit(
        &self,
        source_id: &str,
        pk_idx: usize,
        w: CdcWindow,
        rows: u64,
        extra_marks: &[(String, u64, u64)],
    ) -> Result<()> {
        let run_id = uuid::Uuid::new_v4().simple().to_string();
        let mut uploaded: Vec<String> = Vec::new();
        // Same rule as `commit` (M-14): a failure after an ambiguous attempt
        // is Unknown, never a reason to delete what that attempt references.
        let mut ambiguous = false;
        let r = match self
            .cdc_commit_inner(
                source_id,
                pk_idx,
                w,
                rows,
                extra_marks,
                &run_id,
                &mut uploaded,
                &mut ambiguous,
            )
            .await
        {
            Err(e) if ambiguous => Ok(CommitEnd::Unknown(e)),
            other => other,
        };
        match r {
            Ok(CommitEnd::Done) => Ok(()),
            Ok(CommitEnd::Unknown(e)) => {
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
        data_specs: Vec<(String, u64, u64)>,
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
        data_specs: Vec<(String, u64, u64)>,
        marks: &[(String, u64, u64)],
        ambiguous: &mut bool,
    ) -> Result<CommitEnd> {
        let mut data_files = Vec::with_capacity(data_specs.len());
        let mut added_rows = 0u64;
        let mut added_bytes = 0u64;
        let pval = partition_value(self.meta.default_partition_spec());
        for (dpath, drows, dsize) in data_specs {
            let df = DataFileBuilder::default()
                .content(DataContentType::Data)
                .file_path(dpath)
                .file_format(DataFileFormat::Parquet)
                .partition(pval.clone())
                .record_count(drows)
                .file_size_in_bytes(dsize)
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
                        Ok(Some(t)) => t,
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
                Ok(Some(t)) => t,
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
        pk_idx: usize,
        w: CdcWindow,
        rows: u64,
        extra_marks: &[(String, u64, u64)],
        run_id: &str,
        uploaded: &mut Vec<String>,
        ambiguous: &mut bool,
    ) -> Result<CommitEnd> {
        let CdcWindow {
            data,
            delete_ints,
            delete_texts,
            truncate,
            end_lsn,
        } = w;
        let data_prep = data.map(|(bytes, rows)| {
            let key = format!("{}data/{run_id}-cdc.parquet", self.key_prefix);
            let path = format!("{}/data/{run_id}-cdc.parquet", self.location);
            let size = bytes.len() as u64;
            (key, path, bytes, rows, size)
        });
        let n_del = delete_ints.len() + delete_texts.len();
        let del_prep = if n_del > 0 {
            let fid = self.field_ids[pk_idx];
            let bytes = write_delete_parquet(
                &self.names[pk_idx],
                &self.delivered[pk_idx],
                fid,
                &delete_ints,
                &delete_texts,
            )?;
            let key = format!("{}data/{run_id}-deletes.parquet", self.key_prefix);
            let path = format!("{}/data/{run_id}-deletes.parquet", self.location);
            let size = bytes.len() as u64;
            Some((key, path, bytes, n_del as u64, size, fid))
        } else {
            None
        };

        // Record both keys before uploading so a partial failure during
        // concurrent PUT still sweeps both objects (`s3.delete` ignores 404).
        if let Some((key, ..)) = &data_prep {
            uploaded.push(key.clone());
        }
        if let Some((key, ..)) = &del_prep {
            uploaded.push(key.clone());
        }

        let (data_file, added_rows, added_bytes, delete_file) = match (data_prep, del_prep) {
            (
                Some((dkey, dpath, dbytes, drows, dsize)),
                Some((lkey, lpath, lbytes, lrows, lsize, fid)),
            ) => {
                tokio::try_join!(
                    self.s3.put_object_unsigned(&dkey, dbytes),
                    self.s3.put_object_unsigned(&lkey, lbytes),
                )?;
                let df = DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(dpath)
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition_value(self.meta.default_partition_spec()))
                    .record_count(drows)
                    .file_size_in_bytes(dsize)
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))?;
                let lf = DataFileBuilder::default()
                    .content(DataContentType::EqualityDeletes)
                    .file_path(lpath)
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition_value(self.meta.default_partition_spec()))
                    .record_count(lrows)
                    .file_size_in_bytes(lsize)
                    .equality_ids(Some(vec![fid]))
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg delete file: {e}")))?;
                (Some(df), drows, dsize, Some(lf))
            }
            (Some((dkey, dpath, dbytes, drows, dsize)), None) => {
                self.s3.put_object_unsigned(&dkey, dbytes).await?;
                let df = DataFileBuilder::default()
                    .content(DataContentType::Data)
                    .file_path(dpath)
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition_value(self.meta.default_partition_spec()))
                    .record_count(drows)
                    .file_size_in_bytes(dsize)
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg data file: {e}")))?;
                (Some(df), drows, dsize, None)
            }
            (None, Some((lkey, lpath, lbytes, lrows, lsize, fid))) => {
                self.s3.put_object_unsigned(&lkey, lbytes).await?;
                let lf = DataFileBuilder::default()
                    .content(DataContentType::EqualityDeletes)
                    .file_path(lpath)
                    .file_format(DataFileFormat::Parquet)
                    .partition(partition_value(self.meta.default_partition_spec()))
                    .record_count(lrows)
                    .file_size_in_bytes(lsize)
                    .equality_ids(Some(vec![fid]))
                    .build()
                    .map_err(|e| Error::Transfer(format!("iceberg delete file: {e}")))?;
                (None, 0, 0, Some(lf))
            }
            (None, None) => (None, 0, 0, None),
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
                    return Ok(CommitEnd::Unknown(e));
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

            let mut manifests: Vec<ManifestFile> = Vec::new();
            if !truncate {
                if let Some(snap) = meta.current_snapshot() {
                    let bytes = self.s3.get_object(&uri_key(snap.manifest_list())?).await?;
                    let list = ManifestList::parse_with_version(&bytes, meta.format_version())
                        .map_err(|e| {
                            Error::Transfer(format!("iceberg: manifest list didn't parse: {e}"))
                        })?;
                    manifests.extend(list.consume_entries());
                }
            }
            for (df, deletes, tag) in [(&data_file, false, "m0"), (&delete_file, true, "m1")] {
                let Some(df) = df else { continue };
                let (mut mf, bytes) = write_manifest_avro(
                    &io,
                    schema.clone(),
                    pspec.clone(),
                    snapshot_id,
                    deletes,
                    std::slice::from_ref(df),
                    &format!("memory://{run_id}-{tag}-a{attempt}.avro"),
                )
                .await?;
                let key = format!("{}metadata/{run_id}-a{attempt}-{tag}.avro", self.key_prefix);
                self.s3.put_object(&key, bytes).await?;
                written.push(key);
                mf.manifest_path =
                    format!("{}/metadata/{run_id}-a{attempt}-{tag}.avro", self.location);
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
            self.s3.put_object(&list_key, list_bytes).await?;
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
            for (sid, lsn, r) in extra_marks {
                prop_updates.insert(wm_prop_for(sid), lsn.to_string());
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
                    // The snapshot id is OURS: the table's metadata decides
                    // whether the ambiguous answer was a landed commit, and a
                    // landed one must never be reported as a failure — the
                    // caller would re-apply the window or sweep files the
                    // snapshot references (system review 2026-10-07, H1). A
                    // failing reload is unknown, not failed (review P0-5b).
                    let fresh = match self.conn.load_table(&self.table).await {
                        Ok(Some(t)) => t,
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
                Ok(Some(t)) => t,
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

// ============================================================================
// Loader — M lightweight readers fanning into K shared parquet data files
// ============================================================================

struct IceUploads {
    data: Multipart,
    del: Option<(Multipart, String)>,
}

pub(crate) struct SharedIceWriter {
    s3: S3Conn,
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
}

impl SharedIceWriter {
    async fn drain_parts(&self) -> Result<()> {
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
            self.uploads.lock().await
        } else {
            match self.uploads.try_lock() {
                Ok(g) => g,
                Err(_) => return Ok(()),
            }
        };
        while let Some((b, crc)) = self.data_out.take_ready_with_crc32() {
            up.data
                .put_recycled_with_crc32(&self.s3, b, crc, &self.data_out)
                .await?;
        }
        if let (Some((d, _)), Some(kout)) = (&mut up.del, &self.key_out) {
            while let Some((b, crc)) = kout.take_ready_with_crc32() {
                d.put_recycled_with_crc32(&self.s3, b, crc, kout).await?;
            }
        }
        Ok(())
    }

    async fn abort_uploads(&self) {
        let up = self.uploads.lock().await;
        up.data.abort(&self.s3).await;
        if let Some((d, _)) = &up.del {
            d.abort(&self.s3).await;
        }
    }

    async fn finish_last(&self) -> Result<()> {
        if self.aborted.load(Ordering::Acquire) {
            self.abort_uploads().await;
            return Err(crate::pipe::cancelled());
        }
        let mut up = self.uploads.lock().await;
        {
            let IceUploads { data, del } = &mut *up;
            while let Some((b, crc)) = self.data_out.take_ready_with_crc32() {
                if let Err(e) = data
                    .put_recycled_with_crc32(&self.s3, b, crc, &self.data_out)
                    .await
                {
                    data.abort(&self.s3).await;
                    if let Some((d, _)) = del.as_ref() {
                        d.abort(&self.s3).await;
                    }
                    return Err(e);
                }
            }
            if let (Some((d, _)), Some(kout)) = (del.as_mut(), &self.key_out) {
                while let Some((b, crc)) = kout.take_ready_with_crc32() {
                    if let Err(e) = d.put_recycled_with_crc32(&self.s3, b, crc, kout).await {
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
                (key_rows, data_tail, key_tail, tie, wm)
            })
        };
        let (key_rows, data_tail, key_tail, tie, wm) = match finish_res {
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

        let data_mp = std::mem::replace(&mut up.data, Multipart::lazy(String::new()));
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
            let d = match match key_tail {
                Some((kt, kcrc)) => d.complete_with_crc32(&self.s3, kt, kcrc).await,
                None => d.complete(&self.s3, Vec::new()).await,
            } {
                Ok(d) => d,
                Err(e) => {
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
        let data = match data_mp
            .complete_with_crc32(&self.s3, data_tail_bytes, data_tail_crc)
            .await
        {
            Ok(d) => d,
            Err(e) => {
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
        let mut pq = self.slot.enc.lock().expect("iceberg parquet enc");
        let (rows, out) = f(&mut pq)?;
        drop(pq);
        self.own_rows += rows;
        Ok(out)
    }

    async fn flush_parquet_parts(&mut self) -> Result<()> {
        self.slot.drain_parts().await
    }

    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        let rows = {
            let mut pq = self.slot.enc.lock().expect("iceberg parquet enc");
            pq.push_via_cursor(&mut self.cursor, &buf)?
        };
        self.own_rows += rows;
        self.slot.drain_parts().await
    }

    async fn finish(self) -> Result<u64> {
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
    fn s3_uri_split_handles_shapes() {
        assert_eq!(
            split_s3_uri("s3://lake/wh/ns/t").unwrap(),
            ("lake".into(), "wh/ns/t".into())
        );
        assert_eq!(
            split_s3_uri("s3a://lake").unwrap(),
            ("lake".into(), "".into())
        );
        assert!(split_s3_uri("gs://nope").is_err());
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
        let bytes = write_delete_parquet(
            "id",
            &Delivered::Int {
                bytes: 8,
                unsigned: false,
            },
            1,
            &[1, 2, 3],
            &[],
        )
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
        let bytes = write_delete_parquet("id", &Delivered::Uuid, 7, &[], &[uuid]).unwrap();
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
            Some(0),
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
        let dfs = delete_data_files(&files, Mode::Merge, Some(7), &Struct::empty()).unwrap();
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
        assert!(delete_data_files(&missing, Mode::Merge, Some(7), &Struct::empty()).is_err());
        // ...and neither can a record-count mismatch.
        let mut bad = vec![done("d0", 3, true)];
        bad[0].delete.as_mut().unwrap().rows = 2;
        assert!(delete_data_files(&bad, Mode::Merge, Some(7), &Struct::empty()).is_err());
        // Merge without a key id is a prepare bug, not an empty commit.
        assert!(delete_data_files(&files, Mode::Merge, None, &Struct::empty()).is_err());
        // Replace/append carry no delete files.
        let replaced = vec![done("d0", 3, false)];
        assert!(
            delete_data_files(&replaced, Mode::Replace, None, &Struct::empty())
                .unwrap()
                .is_empty()
        );
        assert!(delete_data_files(&files, Mode::Replace, None, &Struct::empty()).is_err());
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
}
