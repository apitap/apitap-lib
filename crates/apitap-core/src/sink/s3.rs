//! S3-compatible object-store sink: `s3://<bucket>[/prefix]?format=parquet`
//! against AWS S3, MinIO, R2, and the S3-compatible object storage most
//! European clouds ship. Modeled on the GCS sink, with three deliberate
//! differences: SigV4 signing instead of a bearer token, S3 multipart upload
//! instead of resumable sessions (5 MiB minimum non-final part, XML
//! responses), and — v1 scope — the Parquet lane only: the CSV lane's
//! single-object guarantee rode on GCS `compose`, which S3 lacks; it returns
//! once an UploadPartCopy-based concat is built.
//!
//! Incremental modes are refused (objects have no upsert) — mode="replace".
//! Append lands with the Iceberg catalog destination, where append is a
//! snapshot commit rather than object mutation.

use crate::aws::{
    payload_hash, resolve_credentials, sigv4_headers, AwsCredProvider, UNSIGNED_PAYLOAD,
};
use crate::error::{Error, Result};
use crate::plan::{Delivered, Lane, TablePlan, WireFormat};
use crate::wire::bqparquet::{ParquetEncoder, RowGroup, SharedBuf, SEND_THRESHOLD};
use crate::Mode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// S3 requires every non-final multipart part to be ≥ 5 MiB.
const MIN_PART: usize = 5 * 1024 * 1024;
const _: () = assert!(SEND_THRESHOLD >= MIN_PART);

#[derive(Clone)]
pub(crate) struct S3Conn {
    client: reqwest::Client,
    creds: AwsCredProvider,
    bucket: String,
    /// Normalized to end with '/' when non-empty.
    prefix: String,
    region: String,
    /// Scheme+host[:port] the requests go to, no trailing slash.
    endpoint: String,
    /// Host header value (must match what's signed).
    host: String,
    /// Path-style (`/{bucket}/{key}`, MinIO et al.) vs virtual-host style.
    path_style: bool,
}

/// RFC 3986 percent-encode one path SEGMENT (no '/' — segments are joined by
/// the caller so the canonical URI keeps its separators).
pub(crate) fn enc_seg(s: &str) -> String {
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

/// Decode one percent-encoded component from the user's URL (same contract as
/// the GCS sink's decoder: '+' stays literal).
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
                    // The component is NOT echoed: this decoder runs on query
                    // values too, and for this sink that includes
                    // secret_access_key — the component may BE the secret.
                    Error::InvalidInput(
                        "s3 url: invalid percent-escape in a url component — \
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
        .map_err(|e| Error::InvalidInput(format!("s3 url path is not UTF-8: {e}")))
}

fn header_etag(r: &reqwest::Response) -> Option<String> {
    r.headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// Minimal XML tag extraction — S3's response surface here is flat elements
/// with no attributes or nesting ambiguity, and the tree has no XML crate.
/// Element text is entity-decoded: AWS escapes `& < >` in a `<Key>` and MinIO
/// also `' "` and control characters, so a key under a prefix holding `&` came
/// back as `&amp;`, and every copy, delete and peer check on it missed (P2).
fn xml_tag(body: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = body.find(&open)? + open.len();
    let end = body[start..].find(&close)? + start;
    Some(xml_unescape(&body[start..end]))
}

/// Whether a listing has another page. A server that says
/// `<IsTruncated>false</IsTruncated>` is done even if it also sends a marker
/// (one wasted request per listing before); a server that omits the flag is
/// paged on its marker alone. And a listing has an end: 10 000 pages (10 M
/// keys) is an answer that never stops, refused rather than followed (P2).
fn more_pages(body: &str, marker: bool, pages: u32, prefix: &str) -> Result<bool> {
    if !marker || xml_tag(body, "IsTruncated").as_deref() == Some("false") {
        return Ok(false);
    }
    if pages >= 10_000 {
        return Err(Error::Transfer(format!(
            "s3 listing of '{prefix}' still truncated after {pages} pages; refusing to page on"
        )));
    }
    Ok(true)
}

/// A part upload's integrity header. The body is sent UNSIGNED_PAYLOAD, so on
/// a plain-http endpoint nothing caught a part corrupted in flight; with
/// Content-MD5 the server refuses a mismatch (400 BadDigest) (P2).
pub(crate) fn part_headers(body: &[u8]) -> [(&'static str, String); 1] {
    use base64::Engine as _;
    use md5::Digest as _;
    let digest = md5::Md5::digest(body);
    [(
        "content-md5",
        base64::engine::general_purpose::STANDARD.encode(digest),
    )]
}

/// Base64-encoded big-endian CRC-32 checksum for S3 `x-amz-checksum-crc32`
/// and `<ChecksumCRC32>` multipart completion tags.
pub(crate) fn crc32_b64(crc: u32) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::STANDARD.encode(crc.to_be_bytes())
}

pub(crate) fn complete_multipart_xml(parts: &[(u32, String, Option<String>)]) -> String {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for (n, etag, crc) in parts {
        match crc {
            Some(c) => xml.push_str(&format!(
                "<Part><PartNumber>{n}</PartNumber><ETag>\"{etag}\"</ETag><ChecksumCRC32>{c}</ChecksumCRC32></Part>"
            )),
            None => xml.push_str(&format!(
                "<Part><PartNumber>{n}</PartNumber><ETag>\"{etag}\"</ETag></Part>"
            )),
        }
    }
    xml.push_str("</CompleteMultipartUpload>");
    xml
}

/// The five named entities and decimal/hex character references. An
/// unknown or malformed reference is kept as written.
fn xml_unescape(s: &str) -> String {
    if !s.contains('&') {
        return s.to_string();
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('&') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        let decoded = rest.find(';').and_then(|j| {
            let ent = &rest[1..j];
            let ch = match ent {
                "amp" => Some('&'),
                "lt" => Some('<'),
                "gt" => Some('>'),
                "quot" => Some('"'),
                "apos" => Some('\''),
                _ => ent
                    .strip_prefix("#x")
                    .or_else(|| ent.strip_prefix("#X"))
                    .map(|h| u32::from_str_radix(h, 16))
                    .or_else(|| ent.strip_prefix('#').map(|d| d.parse::<u32>()))
                    .and_then(|r| r.ok())
                    .and_then(char::from_u32),
            }?;
            Some((ch, j + 1))
        });
        match decoded {
            Some((ch, n)) => {
                out.push(ch);
                rest = &rest[n..];
            }
            None => {
                out.push('&');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

fn xml_tags(body: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = body;
    while let Some(i) = rest.find(&open) {
        let start = i + open.len();
        let Some(j) = rest[start..].find(&close) else {
            break;
        };
        out.push(xml_unescape(&rest[start..start + j]));
        rest = &rest[start + j + close.len()..];
    }
    out
}

impl S3Conn {
    pub(crate) async fn parse(url: &str) -> Result<Self> {
        let u = reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("s3 url", url, e))?;
        let bucket = u
            .host_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidInput(
                    "s3 url needs a bucket: s3://<bucket>[/prefix]?format=parquet\
                     [&endpoint=…][&region=…][&access_key_id=…&secret_access_key=…]"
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
        let (mut region, mut endpoint) = (None, None);
        let (mut key_id, mut secret, mut token) = (None, None, None);
        let mut format_seen = None;
        for pair in u.query().unwrap_or("").split('&').filter(|p| !p.is_empty()) {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            let (k, v) = (decode_component(k)?, decode_component(v)?);
            match k.as_str() {
                "format" => format_seen = Some(v),
                "region" => region = Some(v),
                "endpoint" => endpoint = Some(v),
                "access_key_id" => key_id = Some(v),
                "secret_access_key" => secret = Some(v),
                "session_token" => token = Some(v),
                other => {
                    return Err(Error::InvalidInput(format!(
                        "unknown s3 url parameter '{other}' (supported: format, region, \
                         endpoint, access_key_id, secret_access_key, session_token)"
                    )))
                }
            }
        }
        match format_seen.as_deref() {
            None | Some("parquet") => {}
            Some("csv") => {
                return Err(Error::InvalidInput(
                    "s3: format=csv is not supported yet (the single-object CSV \
                     guarantee needs an S3-side concat that is still on the \
                     roadmap) — use format=parquet"
                        .into(),
                ))
            }
            Some(other) => {
                return Err(Error::InvalidInput(format!(
                    "s3 url: unknown format '{other}' (supported: parquet)"
                )))
            }
        }
        let region = region
            .or_else(|| std::env::var("AWS_REGION").ok())
            .unwrap_or_else(|| "us-east-1".into());
        let client = crate::http::client();
        let creds = resolve_credentials(&client, key_id, secret, token).await?;
        // An explicit endpoint (MinIO/R2/…) means path-style addressing; bare
        // AWS gets virtual-host style, the only style S3 still promises.
        let (endpoint, host, path_style) = match endpoint {
            Some(e) => {
                let e = e.trim_end_matches('/').to_string();
                let host = e
                    .split_once("://")
                    .map(|(_, h)| h.to_string())
                    .ok_or_else(|| {
                        // sanitized: an endpoint can carry userinfo, and
                        // userinfo can carry a secret.
                        Error::InvalidInput(format!(
                            "s3 endpoint must include a scheme, e.g. http://127.0.0.1:9000 — got '{}'",
                            crate::urlerr::sanitized(&e)
                        ))
                    })?;
                (e, host, true)
            }
            None => {
                let host = format!("{bucket}.s3.{region}.amazonaws.com");
                (format!("https://{host}"), host, false)
            }
        };
        Ok(Self {
            client,
            creds,
            bucket,
            prefix,
            region,
            endpoint,
            host,
            path_style,
        })
    }

    /// Build a connection from resolved parts — the Iceberg sink lands data
    /// under a table LOCATION owned by the catalog (`s3://bucket/…`), so the
    /// bucket comes from that location, not from the user's URL.
    pub(crate) fn from_parts(
        bucket: String,
        endpoint: Option<String>,
        region: String,
        creds: impl Into<AwsCredProvider>,
    ) -> Result<Self> {
        Self::from_parts_with_client(bucket, endpoint, region, creds, crate::http::client())
    }

    /// Variant of [`Self::from_parts`] reusing an existing `reqwest::Client` on
    /// the active Tokio runtime (avoiding duplicate TLS root-cert / pool init).
    pub(crate) fn from_parts_with_client(
        bucket: String,
        endpoint: Option<String>,
        region: String,
        creds: impl Into<AwsCredProvider>,
        client: reqwest::Client,
    ) -> Result<Self> {
        let creds = creds.into();
        let (endpoint, host, path_style) = match endpoint {
            Some(e) => {
                let e = e.trim_end_matches('/').to_string();
                let host = e
                    .split_once("://")
                    .map(|(_, h)| h.to_string())
                    .ok_or_else(|| {
                        // sanitized: an endpoint can carry userinfo, and
                        // userinfo can carry a secret.
                        Error::InvalidInput(format!(
                            "s3 endpoint must include a scheme, e.g. http://127.0.0.1:9000 — got '{}'",
                            crate::urlerr::sanitized(&e)
                        ))
                    })?;
                (e, host, true)
            }
            None => {
                let host = format!("{bucket}.s3.{region}.amazonaws.com");
                (format!("https://{host}"), host, false)
            }
        };
        Ok(Self {
            client,
            creds,
            bucket,
            prefix: String::new(),
            region,
            endpoint,
            host,
            path_style,
        })
    }

    /// Single-request PUT for small objects (manifests, delete files).
    pub(crate) async fn put_object(&self, object: &str, body: Vec<u8>) -> Result<()> {
        let uri = self.uri_for(object);
        let hash = payload_hash(&body);
        let r = self
            .request(reqwest::Method::PUT, &uri, &[], body, &hash, &[])
            .await?;
        Self::check(r, "put object").await.map(|_| ())
    }

    /// Single-request PUT that returns the response `ETag` header when present.
    pub(crate) async fn put_object_etag(
        &self,
        object: &str,
        body: Vec<u8>,
    ) -> Result<Option<String>> {
        let uri = self.uri_for(object);
        let hash = payload_hash(&body);
        let r = self
            .request(reqwest::Method::PUT, &uri, &[], body, &hash, &[])
            .await?;
        let etag = header_etag(&r);
        Self::check(r, "put object").await?;
        Ok(etag)
    }

    /// Conditional PUT guarded by `If-Match: <if_match>`. Uses lowercase
    /// `"if-match"` because `sigv4_headers` sorts extra headers as given.
    pub(crate) async fn put_object_if_match(
        &self,
        object: &str,
        body: Vec<u8>,
        if_match: &str,
    ) -> Result<crate::ice_marker::ConditionalPut> {
        let uri = self.uri_for(object);
        let hash = payload_hash(&body);
        let extra = [("if-match", if_match.to_string())];
        let r = self
            .request(reqwest::Method::PUT, &uri, &[], body, &hash, &extra)
            .await?;
        let status = r.status();
        if status.is_success() {
            let etag = header_etag(&r);
            Self::check(r, "put object if-match").await?;
            return Ok(crate::ice_marker::ConditionalPut::Written { etag });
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
        let text = r.text().await.unwrap_or_default();
        if status == reqwest::StatusCode::BAD_REQUEST
            && text.contains("<Code>NotImplemented</Code>")
        {
            return Ok(crate::ice_marker::ConditionalPut::Unsupported);
        }
        let excerpt = super::char_excerpt(&text, 400);
        Err(Error::Transfer(format!(
            "s3 put object if-match: {status} {excerpt}"
        )))
    }

    /// Whole-object GET returning `Ok(None)` on 404, else `(bytes, etag)`.
    pub(crate) async fn get_object_with_etag(
        &self,
        object: &str,
    ) -> Result<Option<(Vec<u8>, Option<String>)>> {
        let uri = self.uri_for(object);
        let r = self
            .request(
                reqwest::Method::GET,
                &uri,
                &[],
                Vec::new(),
                &payload_hash(b""),
                &[],
            )
            .await?;
        let status = r.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            let body = r.text().await.unwrap_or_default();
            let excerpt = super::char_excerpt(&body, 200);
            return Err(Error::Transfer(format!(
                "s3 get {object}: {status} {excerpt}"
            )));
        }
        let etag = header_etag(&r);
        let bytes = r
            .bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| Error::Transfer(format!("s3 get {object}: {}", crate::http::why(e))))?;
        Ok(Some((bytes, etag)))
    }

    /// Single-request PUT using `UNSIGNED-PAYLOAD` (matching multipart part
    /// uploads) so large CDC Parquet data/delete files avoid paying a full
    /// client-side SHA-256 pass on the hot path.
    pub(crate) async fn put_object_unsigned(&self, object: &str, body: Vec<u8>) -> Result<()> {
        let uri = self.uri_for(object);
        let r = self
            .request(reqwest::Method::PUT, &uri, &[], body, UNSIGNED_PAYLOAD, &[])
            .await?;
        Self::check(r, "put object").await.map(|_| ())
    }

    /// Variant of [`Self::put_object_unsigned`] that recycles the underlying `Vec<u8>`
    /// allocation once the HTTP PUT completes so consecutive Parquet file rollovers
    /// reuse warm, already-faulted pages in 100% safe Rust.
    pub(crate) async fn put_object_unsigned_recycle(
        &self,
        object: &str,
        body: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let uri = self.uri_for(object);
        let b = bytes::Bytes::from(body);
        let r = self
            .request_bytes(reqwest::Method::PUT, &uri, &[], &b, UNSIGNED_PAYLOAD, &[])
            .await?;
        Self::check(r, "put object").await?;
        Ok(try_recycle_bytes_vec(b))
    }

    /// Whole-object GET (manifest lists are KBs; never used for data files).
    pub(crate) async fn get_object(&self, object: &str) -> Result<Vec<u8>> {
        let uri = self.uri_for(object);
        let r = self
            .request(
                reqwest::Method::GET,
                &uri,
                &[],
                Vec::new(),
                &payload_hash(b""),
                &[],
            )
            .await?;
        let status = r.status();
        if !status.is_success() {
            let body = r.text().await.unwrap_or_default();
            return Err(Error::Transfer(format!(
                "s3 get {object}: {status} {body:.200}"
            )));
        }
        r.bytes()
            .await
            .map(|b| b.to_vec())
            .map_err(|e| Error::Transfer(format!("s3 get {object}: {}", crate::http::why(e))))
    }

    /// Ranged GET — the Iceberg sink reads parquet FOOTERS of committed data
    /// files to derive a bootstrap watermark from their column statistics.
    pub(crate) async fn get_range(&self, object: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        Ok(self.get_range_bytes(object, start, len).await?.to_vec())
    }

    /// Streaming ranged GET directly into a warm reusable `Vec<u8>` via `S3FastRangePool`
    /// (falls back seamlessly to `reqwest` on proxy/redirect/non-206).
    pub(crate) async fn get_range_into_vec(
        &self,
        object: &str,
        start: u64,
        len: u64,
        buf: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let mut got = self
            .get_ranges_into_vecs(&[(object, start, len)], vec![buf])
            .await?;
        let (mut v, n) = got.pop().unwrap();
        v.truncate(n);
        Ok(v)
    }

    async fn get_range_into_vec_reqwest(
        &self,
        object: &str,
        start: u64,
        len: u64,
        mut buf: Vec<u8>,
    ) -> Result<Vec<u8>> {
        const EMPTY_SHA256: &str =
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let uri = self.uri_for(object);
        let range = format!("bytes={start}-{}", start + len - 1);
        let url = format!("{}{}", self.endpoint, uri);
        let mut last = None;
        for attempt in 1..=crate::http::STORE_ATTEMPTS {
            let amz_date = crate::aws::amz_date_now_cached();
            let creds = self.creds.get_arc().await?;
            let auth = crate::aws::sigv4_s3_range_get_auth(
                &creds,
                &self.host,
                &uri,
                &self.region,
                &amz_date,
                &range,
            );
            let mut req = self
                .client
                .get(&url)
                .header("authorization", auth)
                .header("x-amz-date", amz_date.as_str())
                .header("x-amz-content-sha256", EMPTY_SHA256)
                .header("range", range.as_str());
            if let Some(tok) = creds.session_token.as_deref() {
                req = req.header("x-amz-security-token", tok);
            }
            match req.send().await {
                Ok(mut r) if r.status().is_success() => {
                    buf.clear();
                    let want = len as usize;
                    if buf.capacity() < want {
                        buf.reserve_exact(want - buf.len());
                    }
                    let mut chunk_err = None;
                    loop {
                        match r.chunk().await {
                            Ok(Some(ch)) => buf.extend_from_slice(&ch),
                            Ok(None) => break,
                            Err(e) => {
                                chunk_err = Some(e);
                                break;
                            }
                        }
                    }
                    if let Some(e) = chunk_err {
                        if attempt < crate::http::STORE_ATTEMPTS {
                            last = Some(Error::Transfer(format!("s3 range get: {}", crate::http::why(e))));
                            tokio::time::sleep(crate::http::store_backoff(attempt, None)).await;
                            continue;
                        }
                        return Err(Error::Transfer(format!("s3 range get: {}", crate::http::why(e))));
                    }
                    return Ok(buf);
                }
                Ok(r)
                    if crate::http::store_retryable(r.status())
                        && attempt < crate::http::STORE_ATTEMPTS =>
                {
                    last = Some(Error::Transfer(format!("s3 range get: {}", r.status())));
                    tokio::time::sleep(crate::http::store_backoff(
                        attempt,
                        r.headers().get(reqwest::header::RETRY_AFTER),
                    ))
                    .await;
                }
                Ok(r) => {
                    return Err(Error::Transfer(format!(
                        "s3 range get {object}: {}",
                        r.status()
                    )))
                }
                Err(e) if attempt < crate::http::STORE_ATTEMPTS => {
                    last = Some(Error::Transfer(format!(
                        "s3 range get: {}",
                        crate::http::why(e)
                    )));
                    tokio::time::sleep(crate::http::store_backoff(attempt, None)).await;
                }
                Err(e) => {
                    return Err(Error::Transfer(format!(
                        "s3 range get: {}",
                        crate::http::why(e)
                    )))
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Transfer("s3 range get: retries exhausted".into())))
    }

    /// Direct buffered-socket single-range GET into a warm `Vec<u8>` via `S3FastRangePool`
    /// with proactive keep-alive rollover (`< 85` requests per connection, before S3 MaxKeepAliveRequests=100),
    /// per-op 20s timeouts, and transparent fallback to `reqwest`.
    async fn get_one_range_fast(
        &self,
        object: &str,
        start: u64,
        len: u64,
        mut buf: Vec<u8>,
    ) -> Result<(Vec<u8>, usize)> {
        if let Some(target) = parse_fast_s3_target(&self.endpoint) {
            let amz_date = crate::aws::amz_date_now_cached();
            let creds = self.creds.get_arc().await?;
            for try_idx in 0..2 {
                let (mut conn, reused) = if try_idx == 0 {
                    match checkout_fast_s3_conn(&target) {
                        Some(c) => (c, true),
                        None => match connect_fast_s3_conn(&target).await {
                            Ok(c) => (c, false),
                            Err(_) => break,
                        },
                    }
                } else {
                    match connect_fast_s3_conn(&target).await {
                        Ok(c) => (c, false),
                        Err(_) => break,
                    }
                };
                match tokio::time::timeout(
                    FAST_S3_IO_TIMEOUT,
                    exec_single_s3_range(
                        &mut conn,
                        self,
                        &creds,
                        &amz_date,
                        object,
                        start,
                        len,
                        &mut buf,
                    ),
                )
                .await
                {
                    Ok(Ok(should_close)) => {
                        conn.reqs_served += 1;
                        if !should_close && conn.reqs_served < FAST_S3_MAX_REQS_PER_CONN {
                            checkin_fast_s3_conn(&target, conn);
                        }
                        return Ok((buf, len as usize));
                    }
                    _ => {
                        drop(conn);
                        if reused && try_idx == 0 {
                            continue;
                        }
                        break;
                    }
                }
            }
        }
        let filled = self
            .get_range_into_vec_reqwest(object, start, len, buf)
            .await?;
        let n = filled.len();
        Ok((filled, n))
    }

    /// Parallel HTTP/1.1 direct buffered-socket ranged GETs into warm `Vec<u8>`s.
    /// Single-range calls run directly with zero futures overhead; multi-range calls
    /// dispatch concurrently across separate warm `S3FastRangePool` sockets (`try_join_all`)
    /// so S3 per-GET TTFB is paid in parallel while avoiding S3 keep-alive pipeline drops.
    pub(crate) async fn get_ranges_into_vecs(
        &self,
        reqs: &[(&str, u64, u64)],
        mut bufs: Vec<Vec<u8>>,
    ) -> Result<Vec<(Vec<u8>, usize)>> {
        if reqs.is_empty() {
            return Ok(Vec::new());
        }
        debug_assert_eq!(reqs.len(), bufs.len());
        if reqs.len() == 1 {
            let buf = bufs.pop().unwrap();
            let (object, start, len) = reqs[0];
            return Ok(vec![self.get_one_range_fast(object, start, len, buf).await?]);
        }
        futures::future::try_join_all(
            reqs.iter()
                .zip(bufs.into_iter())
                .map(|(&(object, start, len), buf)| self.get_one_range_fast(object, start, len, buf)),
        )
        .await
    }

    /// Zero-copy ranged GET returning `bytes::Bytes` directly from `reqwest`.
    pub(crate) async fn get_range_bytes(
        &self,
        object: &str,
        start: u64,
        len: u64,
    ) -> Result<bytes::Bytes> {
        const EMPTY_SHA256: &str =
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let uri = self.uri_for(object);
        let range = format!("bytes={start}-{}", start + len - 1);
        let mut last = None;
        for attempt in 1..=crate::http::STORE_ATTEMPTS {
            let amz_date = crate::aws::amz_date_now_cached();
            let creds = self.creds.get().await?;
            // `range` is a signed header here — it changes the response bytes.
            let headers = sigv4_headers(
                &creds,
                "GET",
                &self.host,
                &uri,
                &[],
                &self.region,
                &amz_date,
                EMPTY_SHA256,
                &[("range", range.clone())],
            );
            let url = format!("{}{}", self.endpoint, uri);
            let mut req = self.client.get(&url);
            for (k, v) in &headers {
                req = req.header(k.as_str(), v);
            }
            match req.send().await {
                Ok(r) if r.status().is_success() => {
                    return r.bytes().await.map_err(|e| {
                        Error::Transfer(format!("s3 range get: {}", crate::http::why(e)))
                    });
                }
                Ok(r)
                    if crate::http::store_retryable(r.status())
                        && attempt < crate::http::STORE_ATTEMPTS =>
                {
                    last = Some(Error::Transfer(format!("s3 range get: {}", r.status())));
                    tokio::time::sleep(crate::http::store_backoff(
                        attempt,
                        r.headers().get(reqwest::header::RETRY_AFTER),
                    ))
                    .await;
                }
                Ok(r) => {
                    return Err(Error::Transfer(format!(
                        "s3 range get {object}: {}",
                        r.status()
                    )))
                }
                Err(e) if attempt < crate::http::STORE_ATTEMPTS => {
                    last = Some(Error::Transfer(format!(
                        "s3 range get: {}",
                        crate::http::why(e)
                    )));
                    tokio::time::sleep(crate::http::store_backoff(attempt, None)).await;
                }
                Err(e) => {
                    return Err(Error::Transfer(format!(
                        "s3 range get: {}",
                        crate::http::why(e)
                    )))
                }
            }
        }
        Err(last.unwrap_or_else(|| Error::Transfer("s3 range get: retries exhausted".into())))
    }

    /// Canonical (signed) URI path for an object — encoded segments, kept '/'.
    fn uri_for(&self, object: &str) -> String {
        let key = object.split('/').map(enc_seg).collect::<Vec<_>>().join("/");
        if self.path_style {
            format!("/{}/{key}", enc_seg(&self.bucket))
        } else {
            format!("/{key}")
        }
    }

    /// Sign + send with retries. The signature binds the timestamp, so it is
    /// recomputed per attempt.
    async fn request(
        &self,
        method: reqwest::Method,
        object_uri: &str,
        query: &[(String, String)],
        body: Vec<u8>,
        content_sha256: &str,
        extra_amz: &[(&str, String)],
    ) -> Result<reqwest::Response> {
        let b = bytes::Bytes::from(body);
        self.request_bytes(
            method,
            object_uri,
            query,
            &b,
            content_sha256,
            extra_amz,
        )
        .await
    }

    async fn request_bytes(
        &self,
        method: reqwest::Method,
        object_uri: &str,
        query: &[(String, String)],
        body: &bytes::Bytes,
        content_sha256: &str,
        extra_amz: &[(&str, String)],
    ) -> Result<reqwest::Response> {
        let mut last = None;
        for attempt in 1..=crate::http::STORE_ATTEMPTS {
            let amz_date = crate::aws::amz_date_now_cached();
            let creds = self.creds.get().await?;
            let headers = sigv4_headers(
                &creds,
                method.as_str(),
                &self.host,
                object_uri,
                query,
                &self.region,
                &amz_date,
                content_sha256,
                extra_amz,
            );
            let qs = if query.is_empty() {
                String::new()
            } else {
                // `k=v` even for an empty v: `sigv4_headers` canonicalizes an
                // empty value as `k=`, so the request must spell it the same
                // way (a bare `uploads` signs differently than it is sent).
                let parts: Vec<String> = query
                    .iter()
                    .map(|(k, v)| format!("{}={}", enc_seg(k), enc_seg(v)))
                    .collect();
                format!("?{}", parts.join("&"))
            };
            let url = format!("{}{}{qs}", self.endpoint, object_uri);
            let mut req = self.client.request(method.clone(), &url);
            for (k, v) in &headers {
                req = req.header(k.as_str(), v);
            }
            let wait = match req.body(body.clone()).send().await {
                Ok(r)
                    if crate::http::store_retryable(r.status())
                        && r.status() != reqwest::StatusCode::NOT_IMPLEMENTED
                        && attempt < crate::http::STORE_ATTEMPTS =>
                {
                    last = Some(Error::Transfer(format!(
                        "s3 {method} {object_uri}: {}",
                        r.status()
                    )));
                    crate::http::store_backoff(
                        attempt,
                        r.headers().get(reqwest::header::RETRY_AFTER),
                    )
                }
                Ok(r) => return Ok(r),
                Err(e) if attempt < crate::http::STORE_ATTEMPTS => {
                    last = Some(Error::Transfer(format!("s3 send: {}", crate::http::why(e))));
                    crate::http::store_backoff(attempt, None)
                }
                Err(e) => return Err(Error::Transfer(format!("s3 send: {}", crate::http::why(e)))),
            };
            tokio::time::sleep(wait).await;
        }
        Err(last.unwrap_or_else(|| Error::Transfer("s3: retries exhausted".into())))
    }

    async fn check(r: reqwest::Response, what: &str) -> Result<String> {
        let status = r.status();
        // An unreadable body is not an empty one: a Complete/Copy answers 200
        // with its <Error> IN the body, and "" passed every <Error> check
        // (MASTER M-31).
        let body = r.text().await.map_err(|e| {
            Error::Transfer(format!(
                "s3 {what}: {status}, the response body could not be read: {}",
                crate::http::why(e)
            ))
        })?;
        if !status.is_success() {
            let excerpt = super::char_excerpt(&body, 400);
            return Err(Error::Transfer(format!("s3 {what}: {status} {excerpt}")));
        }
        Ok(body)
    }

    pub(crate) async fn create_multipart(&self, object: &str) -> Result<String> {
        let uri = self.uri_for(object);
        let q = vec![("uploads".to_string(), String::new())];
        let r = self
            .request(
                reqwest::Method::POST,
                &uri,
                &q,
                Vec::new(),
                &payload_hash(b""),
                &[],
            )
            .await?;
        let body = Self::check(r, "create multipart").await?;
        xml_tag(&body, "UploadId").ok_or_else(|| {
            Error::Transfer(format!("s3 create multipart: no UploadId in {body:.200}"))
        })
    }

    /// Initiate a multipart upload requesting hardware-friendly `CRC32` part
    /// checksums (`x-amz-checksum-algorithm: CRC32`). Returns `(upload_id,
    /// crc32_enabled)`: servers that echo `x-amz-checksum-algorithm: CRC32`
    /// (AWS S3, MinIO, R2) validate `x-amz-checksum-crc32` per part; older
    /// S3 clones that ignore or reject (`400`/`501`) the header fall back
    /// seamlessly to `Content-MD5`.
    pub(crate) async fn create_multipart_crc32(&self, object: &str) -> Result<(String, bool)> {
        let uri = self.uri_for(object);
        let q = vec![("uploads".to_string(), String::new())];
        let hdr = [("x-amz-checksum-algorithm", "CRC32".to_string())];
        let r = self
            .request(
                reqwest::Method::POST,
                &uri,
                &q,
                Vec::new(),
                &payload_hash(b""),
                &hdr,
            )
            .await?;
        let code = r.status().as_u16();
        if code == 400 || code == 501 {
            return self.create_multipart(object).await.map(|id| (id, false));
        }
        let crc_ok = r
            .headers()
            .get("x-amz-checksum-algorithm")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| s.eq_ignore_ascii_case("CRC32"));
        let body = Self::check(r, "create multipart").await?;
        let id = xml_tag(&body, "UploadId").ok_or_else(|| {
            Error::Transfer(format!("s3 create multipart: no UploadId in {body:.200}"))
        })?;
        Ok((id, crc_ok))
    }

    /// Upload one part; returns its ETag for the completion manifest.
    pub(crate) async fn upload_part(
        &self,
        object: &str,
        upload_id: &str,
        part_number: u32,
        bytes: Vec<u8>,
    ) -> Result<String> {
        self.upload_part_bytes(object, upload_id, part_number, bytes::Bytes::from(bytes))
            .await
    }

    pub(crate) async fn upload_part_bytes(
        &self,
        object: &str,
        upload_id: &str,
        part_number: u32,
        bytes: bytes::Bytes,
    ) -> Result<String> {
        let md5 = part_headers(&bytes);
        self.upload_part_bytes_with_headers(object, upload_id, part_number, bytes, &md5)
            .await
    }

    pub(crate) async fn upload_part_bytes_with_headers(
        &self,
        object: &str,
        upload_id: &str,
        part_number: u32,
        bytes: bytes::Bytes,
        extra_amz: &[(&str, String)],
    ) -> Result<String> {
        let uri = self.uri_for(object);
        let q = vec![
            ("partNumber".to_string(), part_number.to_string()),
            ("uploadId".to_string(), upload_id.to_string()),
        ];
        let r = self
            .request_bytes(
                reqwest::Method::PUT,
                &uri,
                &q,
                &bytes,
                UNSIGNED_PAYLOAD,
                extra_amz,
            )
            .await?;
        let etag = r
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.trim_matches('"').to_string());
        Self::check(r, "upload part").await?;
        etag.ok_or_else(|| Error::Transfer("s3 upload part: response had no ETag".into()))
    }

    pub(crate) async fn complete_multipart(
        &self,
        object: &str,
        upload_id: &str,
        parts: &[(u32, String)],
    ) -> Result<()> {
        let wrapped: Vec<(u32, String, Option<String>)> =
            parts.iter().map(|(n, e)| (*n, e.clone(), None)).collect();
        self.complete_multipart_parts(object, upload_id, &wrapped)
            .await
    }

    pub(crate) async fn complete_multipart_parts(
        &self,
        object: &str,
        upload_id: &str,
        parts: &[(u32, String, Option<String>)],
    ) -> Result<()> {
        let body = complete_multipart_xml(parts).into_bytes();
        let hash = payload_hash(&body);
        let uri = self.uri_for(object);
        let q = vec![("uploadId".to_string(), upload_id.to_string())];
        let r = self
            .request(reqwest::Method::POST, &uri, &q, body, &hash, &[])
            .await?;
        let text = Self::check(r, "complete multipart").await?;
        // S3 can return 200 with an <Error> body for late failures.
        if text.contains("<Error>") {
            return Err(Error::Transfer(format!(
                "s3 complete multipart: {text:.400}"
            )));
        }
        Ok(())
    }

    /// Abort one multipart upload so its parts stop being stored (and
    /// billed). The caller decides what a failure means: prepare's sweep
    /// stays silent best-effort, live error paths go through
    /// [`Self::abort_multipart_noted`] so an operator hears about the orphan.
    pub(crate) async fn abort_multipart(&self, object: &str, upload_id: &str) -> Result<()> {
        let uri = self.uri_for(object);
        let q = vec![("uploadId".to_string(), upload_id.to_string())];
        let r = self
            .request(
                reqwest::Method::DELETE,
                &uri,
                &q,
                Vec::new(),
                &payload_hash(b""),
                &[],
            )
            .await?;
        // 404 = NoSuchUpload: already aborted or completed — the end state
        // this call exists to reach.
        if r.status().as_u16() == 404 {
            return Ok(());
        }
        Self::check(r, "abort multipart").await.map(|_| ())
    }

    /// Abort with the failure NOTED — for live error paths, where the caller
    /// is about to surface a more important error and must not mask it, but
    /// where a silently leaked upload would bill invisibly forever.
    pub(crate) async fn abort_multipart_noted(&self, object: &str, upload_id: &str) {
        if let Err(e) = self.abort_multipart(object, upload_id).await {
            crate::progress::note(&format!(
                "s3: aborting the incomplete multipart upload for {object} \
                 failed ({e}) — its parts keep billing until the upload is \
                 removed (a later run's staging sweep, `aws s3api \
                 abort-multipart-upload`, or a bucket lifecycle rule)"
            ));
        }
    }

    pub(crate) async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let uri = if self.path_style {
            format!("/{}", enc_seg(&self.bucket))
        } else {
            "/".to_string()
        };
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        let mut pages = 0u32;
        loop {
            let mut q = vec![
                ("list-type".to_string(), "2".to_string()),
                ("prefix".to_string(), prefix.to_string()),
            ];
            if let Some(t) = &token {
                q.push(("continuation-token".to_string(), t.clone()));
            }
            let r = self
                .request(
                    reqwest::Method::GET,
                    &uri,
                    &q,
                    Vec::new(),
                    &payload_hash(b""),
                    &[],
                )
                .await?;
            let body = Self::check(r, "list").await?;
            out.extend(xml_tags(&body, "Key"));
            // MinIO answers a complete listing with an EMPTY
            // `<NextContinuationToken></NextContinuationToken>` rather than
            // omitting it; `Some("")` means "no more pages", not "page again".
            token = xml_tag(&body, "NextContinuationToken").filter(|t| !t.is_empty());
            pages += 1;
            if !more_pages(&body, token.is_some(), pages, prefix)? {
                break;
            }
        }
        Ok(out)
    }

    /// Every incomplete multipart upload under `prefix`, as `(key, upload_id)`.
    /// The `discard` belt uses it to abort uploads whose owner no longer has a
    /// `Multipart` handle (a loader dropped after `abort_multipart_noted`
    /// failed) — parts left behind would bill invisibly.
    pub(crate) async fn list_multipart_uploads(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, String)>> {
        let uri = if self.path_style {
            format!("/{}", enc_seg(&self.bucket))
        } else {
            "/".to_string()
        };
        let mut out = Vec::new();
        let mut key_marker: Option<String> = None;
        let mut id_marker: Option<String> = None;
        let mut pages = 0u32;
        loop {
            let mut q = vec![
                ("uploads".to_string(), String::new()),
                ("prefix".to_string(), prefix.to_string()),
            ];
            if let Some(k) = &key_marker {
                q.push(("key-marker".to_string(), k.clone()));
            }
            if let Some(i) = &id_marker {
                q.push(("upload-id-marker".to_string(), i.clone()));
            }
            let r = self
                .request(
                    reqwest::Method::GET,
                    &uri,
                    &q,
                    Vec::new(),
                    &payload_hash(b""),
                    &[],
                )
                .await?;
            let body = Self::check(r, "list multipart uploads").await?;
            let keys = xml_tags(&body, "Key");
            let ids = xml_tags(&body, "UploadId");
            out.extend(keys.into_iter().zip(ids));
            // Same MinIO shape as `list`: an empty marker means the listing is
            // complete. Without the filter an empty marker was `Some("")`, so
            // `discard` re-asked forever — the exact hang this belt exists to
            // prevent (measured: a failed pg→s3 run never returned).
            key_marker = xml_tag(&body, "NextKeyMarker").filter(|m| !m.is_empty());
            id_marker = xml_tag(&body, "NextUploadIdMarker").filter(|m| !m.is_empty());
            pages += 1;
            if !more_pages(&body, key_marker.is_some(), pages, prefix)? {
                break;
            }
        }
        Ok(out)
    }

    pub(crate) async fn delete(&self, object: &str) -> Result<()> {
        let uri = self.uri_for(object);
        let r = self
            .request(
                reqwest::Method::DELETE,
                &uri,
                &[],
                Vec::new(),
                &payload_hash(b""),
                &[],
            )
            .await?;
        // 204 for present AND absent keys; other failures still surface.
        Self::check(r, "delete").await.map(|_| ())
    }

    /// Server-side copy. CopyObject takes ≤ 5 GiB; a bigger per-pipe part
    /// (a large table on few pipes) failed at finalize after the whole load
    /// (MASTER review M-32), so above the limit the copy is a multipart
    /// UploadPartCopy in ranges of at most the limit.
    pub(crate) async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let limit = copy_part_bytes();
        let size = self.head_size(src).await?;
        if size <= limit {
            return self.copy_one(src, dst).await;
        }
        let id = self.create_multipart(dst).await?;
        let r = async {
            let mut etags = Vec::new();
            let (mut at, mut n) = (0u64, 1u32);
            while at < size {
                let end = (at + limit).min(size) - 1;
                etags.push((n, self.upload_part_copy(src, dst, &id, n, at, end).await?));
                at = end + 1;
                n += 1;
            }
            self.complete_multipart(dst, &id, &etags).await
        }
        .await;
        if r.is_err() {
            let _ = self.abort_multipart(dst, &id).await;
        }
        r
    }

    /// One `UploadPartCopy` of `src[first..=last]`; returns the part's ETag.
    async fn upload_part_copy(
        &self,
        src: &str,
        dst: &str,
        upload_id: &str,
        part_number: u32,
        first: u64,
        last: u64,
    ) -> Result<String> {
        let uri = self.uri_for(dst);
        let q = vec![
            ("partNumber".to_string(), part_number.to_string()),
            ("uploadId".to_string(), upload_id.to_string()),
        ];
        let r = self
            .request(
                reqwest::Method::PUT,
                &uri,
                &q,
                Vec::new(),
                &payload_hash(b""),
                &[
                    ("x-amz-copy-source", self.copy_source(src)),
                    ("x-amz-copy-source-range", format!("bytes={first}-{last}")),
                ],
            )
            .await?;
        let body = Self::check(r, "upload part copy").await?;
        if body.contains("<Error>") {
            return Err(Error::Transfer(format!("s3 upload part copy: {body:.400}")));
        }
        xml_tag(&body, "ETag")
            .map(|e| e.replace("&quot;", "").trim_matches('"').to_string())
            .ok_or_else(|| Error::Transfer(format!("s3 upload part copy: no ETag in {body:.200}")))
    }

    /// An object's size, from HEAD.
    async fn head_size(&self, object: &str) -> Result<u64> {
        let uri = self.uri_for(object);
        let r = self
            .request(
                reqwest::Method::HEAD,
                &uri,
                &[],
                Vec::new(),
                &payload_hash(b""),
                &[],
            )
            .await?;
        if !r.status().is_success() {
            return Err(Error::Transfer(format!("s3 head {object}: {}", r.status())));
        }
        r.headers()
            .get("content-length")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or_else(|| Error::Transfer(format!("s3 head {object}: no Content-Length")))
    }

    fn copy_source(&self, src: &str) -> String {
        format!(
            "/{}/{}",
            self.bucket,
            src.split('/').map(enc_seg).collect::<Vec<_>>().join("/")
        )
    }

    /// CopyObject, for objects within the single-copy limit.
    async fn copy_one(&self, src: &str, dst: &str) -> Result<()> {
        let uri = self.uri_for(dst);
        let source = self.copy_source(src);
        let r = self
            .request(
                reqwest::Method::PUT,
                &uri,
                &[],
                Vec::new(),
                &payload_hash(b""),
                &[("x-amz-copy-source", source)],
            )
            .await?;
        let body = Self::check(r, "copy").await?;
        if body.contains("<Error>") {
            return Err(Error::Transfer(format!("s3 copy: {body:.400}")));
        }
        Ok(())
    }
}

pub(crate) struct S3Sink {
    conn: S3Conn,
    bare: String,
    /// The staging prefix shared by every run of this table — where a peer
    /// scan looks. Nothing is ever written directly here any more.
    staging_root: String,
    /// THIS run's staging directory: `staging_root` + the run token + `/`.
    /// Every part this run writes, lists, copies and deletes is under it, and
    /// so is every multipart upload it may have to abort.
    staging: String,
    /// This run's identity — the segment name above, and what the peer scan
    /// compares a live peer's segment against.
    run: crate::naming::RunId,
    names: Arc<Vec<String>>,
    delivered: Arc<Vec<Delivered>>,
    /// The planner's rung for this run's parquet row groups.
    row_group: RowGroup,
    next_part: Arc<AtomicU64>,
    /// This run's announcement, held for the whole run: a run's segment comes
    /// into existence only with its first part, so a lock dropped early would
    /// leave the run invisible to a peer's scan until the first bytes land.
    announced: std::sync::Mutex<Option<crate::guard::Announced>>,
}

/// What one key found under the staging prefix is, to this run.
pub(crate) enum Staged {
    /// Directly under the staging prefix, with no run segment — the layout
    /// apitap used before run tokens existed. That prefix is apitap's own
    /// name for this table and nothing else writes there, so it is reapable
    /// for the same reason the SQL sinks reap the one exact legacy identifier.
    Legacy,
    /// Under some run's token segment (or, for a lock, named by that token).
    Run { seg: String },
    /// A segment no apitap minted. Not ours; never touched.
    Foreign,
}

/// Read the run identity out of a key found under `root`.
///
/// Note the token sits in a path SEGMENT here, not inside an identifier the
/// way the SQL sinks carry it — an object store has a path and no identifier
/// length limit, and a segment is what confines `finalize`'s list-and-copy,
/// and the multipart abort sweep, to one run's own uploads. So `parse_peer` —
/// which reads a token sitting immediately before an artifact suffix — is
/// handed the name that segment stands for.
pub(crate) fn classify(root: &str, key: &str) -> Staged {
    let Some(rest) = key.strip_prefix(root) else {
        return Staged::Foreign;
    };
    let Some((seg, tail)) = rest.split_once('/') else {
        return Staged::Legacy;
    };
    // The lock directory is a SIBLING of the run segments, not one of them:
    // `finalize` copies every object under this run's own segment into the
    // published directory, so an announcement written in there would end up
    // among the data files. Its entries are bare run tokens.
    if seg == crate::naming::Artifact::Lock.suffix() {
        return match crate::naming::parse_peer(
            &format!("{tail}{}", crate::naming::Artifact::Staging.suffix()),
            crate::naming::Artifact::Staging,
        ) {
            Some(_) => Staged::Run {
                seg: tail.to_string(),
            },
            None => Staged::Foreign,
        };
    }
    match crate::naming::parse_peer(
        &format!("{seg}{}", crate::naming::Artifact::Staging.suffix()),
        crate::naming::Artifact::Staging,
    ) {
        Some(_) => Staged::Run {
            seg: seg.to_string(),
        },
        None => Staged::Foreign,
    }
}

/// The object stores' spelling of a guard listing, shared by S3 and GCS.
///
/// A run lives in a path SEGMENT under the staging root, and its lock in the
/// `__apitap_lock/` sibling of the segments, so each key becomes the canonical
/// name the run would have minted for a table (which `naming` classifies) and
/// a raw spelling for the refusal: the lock's own key, or, for a segment, the
/// sentence an operator needs to clear it. One entry per canonical name — a
/// segment holds many parts. `run_raw(seg)` spells a segment's remedy.
pub(crate) fn segment_listed(
    root: &str,
    bare: &str,
    keys: &[String],
    legacy_raw: &str,
    run_raw: &dyn Fn(&str) -> String,
) -> Vec<crate::guard::Listed> {
    use crate::naming::{artifact_ident, artifact_ident_tok, Artifact, ROOMY};
    let lock_dir = format!("{}/", Artifact::Lock.suffix());
    let mut out: Vec<crate::guard::Listed> = Vec::new();
    for key in keys {
        let l = match classify(root, key) {
            Staged::Foreign => continue,
            Staged::Legacy => crate::guard::Listed {
                canonical: artifact_ident(bare, Artifact::Staging, ROOMY),
                raw: legacy_raw.to_string(),
            },
            Staged::Run { seg, .. } if key[root.len()..].starts_with(&lock_dir) => {
                crate::guard::Listed {
                    canonical: artifact_ident_tok(bare, Artifact::Lock, ROOMY, &seg),
                    raw: key.clone(),
                }
            }
            Staged::Run { seg, .. } => crate::guard::Listed {
                canonical: artifact_ident_tok(bare, Artifact::Staging, ROOMY, &seg),
                raw: run_raw(&seg),
            },
        };
        if !out.iter().any(|o| o.canonical == l.canonical) {
            out.push(l);
        }
    }
    out
}

/// The key a lock NAME stands for: `<root>__apitap_lock/<token>`. The guard
/// speaks in names (`<head><token>__apitap_lock`); an object store keeps the
/// lock beside the run segments, never inside one — `finalize` copies
/// everything under the run's own segment into the published directory.
pub(crate) fn lock_key_of(root: &str, name: &str) -> Option<String> {
    let suffix = crate::naming::Artifact::Lock.suffix();
    let head = name.strip_suffix(suffix)?;
    let tok = head.get(head.len().checked_sub(crate::naming::RUN_TOKEN_LEN)?..)?;
    Some(format!("{root}{suffix}/{tok}"))
}

/// The guard's view of an S3 destination: one staging root, spelled.
///
/// No lease store: a dead run's lock here says "nothing collects it", exactly
/// as before. The object stores keep their own leftovers (`Mine::Keep`).
pub(crate) struct S3Guard {
    conn: S3Conn,
    root: String,
}

impl S3Guard {
    pub(crate) fn new(conn: S3Conn, root: String) -> Self {
        S3Guard { conn, root }
    }
}

#[async_trait::async_trait]
impl crate::guard::GuardStore for S3Guard {
    fn limit(&self) -> usize {
        crate::naming::ROOMY
    }

    fn dest_label(&self, bare: &str) -> String {
        format!("s3://{}/{}{bare}", self.conn.bucket, self.conn.prefix)
    }

    async fn list(
        &self,
        bare: &str,
        _kinds: &[crate::naming::Artifact],
    ) -> Result<Vec<crate::guard::Listed>> {
        let keys = self.conn.list(&self.root).await?;
        let url = format!("s3://{}/{}", self.conn.bucket, self.root);
        Ok(segment_listed(
            &self.root,
            bare,
            &keys,
            &format!(
                "the objects under s3://{}/{}",
                self.conn.bucket, self.conn.prefix
            ),
            &|seg| {
                format!(
                    "the objects and multipart uploads under {url}{seg}/ \
                 (`aws s3 rm --recursive`, `aws s3api abort-multipart-upload`)"
                )
            },
        ))
    }

    /// Zero bytes: the key is the whole message.
    async fn create_marker(&self, raw: &str) -> Result<()> {
        let key = lock_key_of(&self.root, raw)
            .ok_or_else(|| Error::Transfer(format!("s3: {raw} is not a lock name")))?;
        self.conn.put_object(&key, Vec::new()).await
    }

    async fn drop_object(&self, raw: &str) -> Result<()> {
        match lock_key_of(&self.root, raw) {
            Some(key) => self.conn.delete(&key).await,
            None if raw.starts_with(&self.root) => self.conn.delete(raw).await,
            None => Err(Error::Transfer(format!("s3: cannot drop {raw}"))),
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

impl S3Sink {
    pub(crate) fn bind(
        conn: S3Conn,
        dest_table: &str,
        shape: crate::pipeline::PipeShape,
        run: &crate::naming::RunId,
    ) -> Result<Self> {
        let bare = dest_table.rsplit_once('.').map_or(dest_table, |(_, t)| t);
        // Every run of a table used to stage into ONE directory, and prepare
        // began by emptying it: run A uploaded its parts, run B's prepare
        // deleted them, and A's finalize then copied whatever was left over
        // the destination while reporting A's row count. The token makes each
        // run's parts its own, so a finalize can only ever see what this run
        // wrote — and the abort sweep can only ever reach uploads this run or
        // a dead one started.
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
    fn guard(&self) -> S3Guard {
        S3Guard::new(self.conn.clone(), self.staging_root.clone())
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
}

impl crate::sink::Sink for S3Sink {
    type Loader = S3Loader;

    fn accepts(&self) -> &[WireFormat] {
        &[WireFormat::PgCopyBinary]
    }

    /// benchmarks/README.md:631 (pg→s3 at 4 MiB / rg24).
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
        crate::wire::bqparquet::validate_parquet_cols("S3", plan, "")?;
        let mut delivered = Vec::with_capacity(plan.cols.len());
        let mut names = Vec::with_capacity(plan.cols.len());
        for (c, lc) in plan.cols.iter().zip(lane.cols.iter()) {
            names.push(c.name.clone());
            delivered.push(lc.delivered.clone());
        }
        self.names = Arc::new(names);
        self.delivered = Arc::new(delivered);
        // Reap crashed runs' parts and uploads, refuse a live peer — and then
        // write only under THIS run's segment, which no other run can name.
        // There is nothing to delete first: a colliding key would mean a
        // colliding token, which is loud rather than destructive.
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
        Ok(())
    }

    async fn loader(&self) -> Result<S3Loader> {
        let ncols = self.names.len();
        let n = self.next_part.fetch_add(1, Ordering::Relaxed);
        let object = format!("{}part-{n:05}.parquet", self.staging);
        let mp = Multipart::open(&self.conn, object).await?;
        Ok(S3Loader {
            conn: self.conn.clone(),
            mp,
            pq: ParquetEncoder::new(
                self.names.as_ref().clone(),
                self.delivered.as_ref().clone(),
                None,
                self.row_group,
            )?,
            framer: crate::wire::bqparquet::PgParquetFramer::new(ncols),
            rows: 0,
        })
    }

    async fn rows_staged(&self, loaded: u64) -> Result<u64> {
        Ok(loaded)
    }

    /// Delete this run's staging objects. See [`crate::sink::Sink::discard`].
    ///
    /// `self.staging` is this run's own key prefix — it carries the run
    /// segment — so the listing can only return objects this run wrote. The
    /// published directory (`prefix/<table>/`) is never touched: a failed run
    /// must leave the last good version of the table exactly as it was.
    async fn release_lock(&self) {
        self.release().await;
    }

    async fn discard(&self) -> Result<()> {
        let mut first_err = None;
        // A failed list must not skip the abort and the release below: the
        // lock would outlive the run and refuse every later one (M-32).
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
                        .delete(&format!("{}part-{n:05}.parquet", self.staging))
                        .await;
                }
                first_err.get_or_insert(e);
            }
        }
        // Belt for `abort_multipart_noted` failing (its parts have no completed
        // object for the listing above to reach). `self.staging` is this run's
        // own prefix, so the sweep cannot touch a peer's uploads. Best-effort:
        // the original error, if any, is what the operator needs.
        if let Ok(ups) = self.conn.list_multipart_uploads(&self.staging).await {
            for (k, id) in ups {
                let _ = self.conn.abort_multipart(&k, &id).await;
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

impl S3Sink {
    async fn finalize_inner(&self, rows: u64, _mode: Mode) -> Result<()> {
        let mut parts = self.conn.list(&self.staging).await?;
        parts.sort();
        if rows == 0 {
            for p in &parts {
                self.conn.delete(p).await?;
            }
            return Ok(());
        }
        let dir = format!("{}{}/", self.conn.prefix, self.bare);
        let stale: Vec<String> = self.conn.list(&dir).await?;
        // A NEW generation of names (MASTER review M-32): copying over the
        // live `part-NNNNN` names one by one left a mixed directory when a
        // copy failed midway. Now a failed copy removes what it added and the
        // previous generation stays whole.
        let gen = part_generation();
        let mut fresh: Vec<String> = Vec::with_capacity(parts.len());
        for (i, p) in parts.iter().enumerate() {
            let dst = format!("{dir}part-{gen}-{i:05}.parquet");
            if let Err(e) = self.conn.copy(p, &dst).await {
                for f in &fresh {
                    let _ = self.conn.delete(f).await;
                }
                return Err(e);
            }
            fresh.push(dst);
        }
        // The previous generation goes now. Readers see both for the length
        // of these deletes (a directory is not a transaction); a delete that
        // FAILS leaves duplicate rows for every reader, so it fails the run,
        // naming them — the next successful run sweeps them too. Only OUR
        // part files are ever deleted.
        let mut left = Vec::new();
        for s in stale {
            if !fresh.contains(&s) && is_own_part(&dir, &s) && self.conn.delete(&s).await.is_err() {
                left.push(s);
            }
        }
        for p in &parts {
            let _ = self.conn.delete(p).await;
        }
        if !left.is_empty() {
            return Err(stale_parts_left(&dir, &left));
        }
        Ok(())
    }
}

/// A part file of THIS table: a direct child of its directory `dir` (which
/// ends in `/`) with apitap's part-file name. The listing is recursive, and a
/// key deeper down belongs to someone else: another destination written
/// under this table's directory (`<prefix>/events` + table `clicks` lands in
/// `events/clicks/`), or another run's staging. A sweep that judged the
/// basename alone deleted their published parts (deep review D25).
pub(crate) fn is_own_part(dir: &str, key: &str) -> bool {
    key.strip_prefix(dir)
        .is_some_and(|rest| !rest.contains('/') && is_part_object(rest))
}

/// apitap's own part-file names — the ONLY things a stale-sweep may delete.
pub(crate) fn is_part_object(name: &str) -> bool {
    let base = name.rsplit_once('/').map_or(name, |(_, b)| b);
    let Some(r) = base
        .strip_prefix("part-")
        .and_then(|r| r.strip_suffix(".parquet"))
    else {
        return false;
    };
    // `part-NNNNN` (before 0.62) or `part-<generation>-NNNNN`.
    let (gen, digits) = r.rsplit_once('-').unwrap_or(("", r));
    digits.len() == 5
        && digits.bytes().all(|b| b.is_ascii_digit())
        && gen.len() <= 32
        && gen
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

/// A new, sortable generation id for one publish's part names: milliseconds
/// in base 36 plus random bits, so two publishes never share a name.
pub(crate) fn part_generation() -> String {
    let ms = chrono::Utc::now().timestamp_millis().max(0) as u64;
    let rnd = uuid::Uuid::new_v4().as_u128() as u32;
    format!("{}{}", base36(ms), base36(u64::from(rnd)))
}

fn base36(mut n: u64) -> String {
    const D: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut out = Vec::new();
    loop {
        out.push(D[(n % 36) as usize]);
        n /= 36;
        if n == 0 {
            break;
        }
    }
    out.reverse();
    String::from_utf8(out).expect("ascii")
}

/// The publish landed but some previous parts would not delete: readers see
/// them beside the new ones, so the run reports it.
pub(crate) fn stale_parts_left(dir: &str, left: &[String]) -> Error {
    Error::Transfer(format!(
        "the new parts are published in {dir}, but {} previous part file(s) could not be \
         deleted and readers see their rows beside the new ones: {} — delete them by hand; \
         the next successful run of this table also sweeps them",
        left.len(),
        left.join(", ")
    ))
}

/// `APITAP_S3_COPY_PART_BYTES`: the single-copy limit (default 5 GiB, the S3
/// maximum; min 5 MiB, the multipart minimum). Lower only to test the
/// multipart copy path.
fn copy_part_bytes() -> u64 {
    std::env::var("APITAP_S3_COPY_PART_BYTES")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(5 << 30, |n| n.clamp(5 << 20, 5 << 30))
}

/// One multipart upload, from create to complete/abort. S3Loader uses one;
/// IcebergLoader uses two per pipe (data + the merge key companion), which is
/// why the state machine lives here instead of being duplicated per loader.
pub(crate) struct Multipart {
    pub(crate) key: String,
    /// `None` until the first part ships ([`Self::lazy`]): a writer that
    /// never fills a part opens nothing, and a file smaller than one part
    /// lands as one PUT instead of create + part + complete (round I F3:
    /// 0.68.0 created and aborted 2 uploads on every idle iceberg run).
    upload_id: Option<String>,
    crc32_mode: bool,
    parts: Vec<(u32, String, Option<String>)>,
    part_no: u32,
    /// Total bytes PUT, tail included once `complete` has run.
    pub(crate) bytes: u64,
}

/// Owned S3 multipart part buffer handed zero-copy to hyper via [`bytes::Bytes::from_owner`].
/// Guarantees the `12 MiB` `Vec<u8>` returns to [`SharedBuf::give_back`] the instant hyper
/// drops the last `Bytes` clone (even asynchronously after `send().await` returns).
struct RecyclePartBuf {
    buf: Vec<u8>,
    recycle: SharedBuf,
}

impl AsRef<[u8]> for RecyclePartBuf {
    fn as_ref(&self) -> &[u8] {
        &self.buf
    }
}

impl Drop for RecyclePartBuf {
    fn drop(&mut self) {
        let v = std::mem::take(&mut self.buf);
        self.recycle.give_back(v);
    }
}

impl Multipart {
    pub(crate) async fn open(conn: &S3Conn, key: String) -> Result<Self> {
        let (id, crc32_mode) = conn.create_multipart_crc32(&key).await?;
        Ok(Self {
            key,
            upload_id: Some(id),
            crc32_mode,
            parts: Vec::new(),
            part_no: 0,
            bytes: 0,
        })
    }

    /// No request until the first full part (see `upload_id`).
    pub(crate) fn lazy(key: String) -> Self {
        Self {
            key,
            upload_id: None,
            crc32_mode: false,
            parts: Vec::new(),
            part_no: 0,
            bytes: 0,
        }
    }

    async fn ensure_opened(&mut self, conn: &S3Conn) -> Result<()> {
        if self.upload_id.is_none() {
            let (id, crc32_mode) = conn.create_multipart_crc32(&self.key).await?;
            self.upload_id = Some(id);
            self.crc32_mode = crc32_mode;
        }
        Ok(())
    }

    /// Upload one part. Parts need no alignment — only the ≥5 MiB floor for
    /// non-final parts, guaranteed by the send threshold; `complete`'s tail
    /// lifts the floor.
    pub(crate) async fn put(&mut self, conn: &S3Conn, b: Vec<u8>) -> Result<()> {
        if b.is_empty() {
            return Ok(());
        }
        self.ensure_opened(conn).await?;
        self.part_no += 1;
        self.bytes += b.len() as u64;
        let id = self.upload_id.as_deref().expect("just opened");
        let (hdr, crc_opt) = if self.crc32_mode {
            let crc = crc32_b64(crc32fast::hash(&b));
            ([("x-amz-checksum-crc32", crc.clone())], Some(crc))
        } else {
            (part_headers(&b), None)
        };
        let etag = conn
            .upload_part_bytes_with_headers(&self.key, id, self.part_no, bytes::Bytes::from(b), &hdr)
            .await?;
        self.parts.push((self.part_no, etag, crc_opt));
        Ok(())
    }

    /// Upload one part and return its `Vec<u8>` capacity to `recycle` once
    /// hyper drops the uploaded request body.
    pub(crate) async fn put_recycled(
        &mut self,
        conn: &S3Conn,
        b: Vec<u8>,
        recycle: &SharedBuf,
    ) -> Result<()> {
        if b.is_empty() {
            return Ok(());
        }
        self.ensure_opened(conn).await?;
        self.part_no += 1;
        self.bytes += b.len() as u64;
        let id = self.upload_id.as_deref().expect("just opened");
        let (hdr, crc_opt) = if self.crc32_mode {
            let crc = crc32_b64(crc32fast::hash(&b));
            ([("x-amz-checksum-crc32", crc.clone())], Some(crc))
        } else {
            (part_headers(&b), None)
        };
        let body = bytes::Bytes::from_owner(RecyclePartBuf {
            buf: b,
            recycle: recycle.clone(),
        });
        let etag = conn
            .upload_part_bytes_with_headers(&self.key, id, self.part_no, body, &hdr)
            .await?;
        self.parts.push((self.part_no, etag, crc_opt));
        Ok(())
    }

    /// Upload one part using a pre-computed `CRC32` checksum (falling back to
    /// `Content-MD5` if the server did not negotiate CRC32) and return its
    /// `Vec<u8>` capacity to `recycle` once hyper drops the uploaded request body.
    pub(crate) async fn put_recycled_with_crc32(
        &mut self,
        conn: &S3Conn,
        b: Vec<u8>,
        crc_b64: String,
        recycle: &SharedBuf,
    ) -> Result<()> {
        if b.is_empty() {
            return Ok(());
        }
        self.ensure_opened(conn).await?;
        self.part_no += 1;
        self.bytes += b.len() as u64;
        let id = self.upload_id.as_deref().expect("just opened");
        let (hdr, crc_opt) = if self.crc32_mode {
            ([("x-amz-checksum-crc32", crc_b64.clone())], Some(crc_b64))
        } else {
            (part_headers(&b), None)
        };
        let body = bytes::Bytes::from_owner(RecyclePartBuf {
            buf: b,
            recycle: recycle.clone(),
        });
        let etag = conn
            .upload_part_bytes_with_headers(&self.key, id, self.part_no, body, &hdr)
            .await?;
        self.parts.push((self.part_no, etag, crc_opt));
        Ok(())
    }

    /// Ship whatever `out` holds once it is a full part's worth.
    pub(crate) async fn drain(&mut self, conn: &S3Conn, out: &SharedBuf) -> Result<()> {
        while let Some((b, crc)) = out.take_ready_with_crc32() {
            self.put_recycled_with_crc32(conn, b, crc, out).await?;
        }
        Ok(())
    }

    async fn put_with_crc32(
        &mut self,
        conn: &S3Conn,
        b: Vec<u8>,
        crc_b64: String,
    ) -> Result<()> {
        if b.is_empty() {
            return Ok(());
        }
        self.ensure_opened(conn).await?;
        self.part_no += 1;
        self.bytes += b.len() as u64;
        let id = self.upload_id.as_deref().expect("just opened");
        let (hdr, crc_opt) = if self.crc32_mode {
            ([("x-amz-checksum-crc32", crc_b64.clone())], Some(crc_b64))
        } else {
            (part_headers(&b), None)
        };
        let etag = conn
            .upload_part_bytes_with_headers(&self.key, id, self.part_no, bytes::Bytes::from(b), &hdr)
            .await?;
        self.parts.push((self.part_no, etag, crc_opt));
        Ok(())
    }

    /// PUT the tail and complete; on any failure abort so the parts stop
    /// billing, and surface the ORIGINAL error (a failed abort is noted, never
    /// allowed to mask it). Consumes `self`, hands it back so the caller can
    /// read `key`/`bytes`.
    pub(crate) async fn complete(mut self, conn: &S3Conn, tail: Vec<u8>) -> Result<Multipart> {
        if self.upload_id.is_none() {
            // Never reached a part: the whole object is `tail`, one PUT.
            self.bytes = tail.len() as u64;
            conn.put_object(&self.key, tail).await?;
            return Ok(self);
        }
        let done = match self.put(conn, tail).await {
            Ok(()) => {
                let id = self.upload_id.as_deref().expect("opened");
                conn.complete_multipart_parts(&self.key, id, &self.parts).await
            }
            Err(e) => Err(e),
        };
        match done {
            Ok(()) => Ok(self),
            Err(e) => {
                self.abort(conn).await;
                Err(e)
            }
        }
    }

    /// Like [`complete`], reusing a pre-computed `CRC32` checksum (or falling
    /// back to `Content-MD5`) for the final multipart tail part.
    pub(crate) async fn complete_with_crc32(
        mut self,
        conn: &S3Conn,
        tail: Vec<u8>,
        crc_b64: String,
    ) -> Result<Multipart> {
        if self.upload_id.is_none() {
            self.bytes = tail.len() as u64;
            conn.put_object(&self.key, tail).await?;
            return Ok(self);
        }
        let done = match self.put_with_crc32(conn, tail, crc_b64).await {
            Ok(()) => {
                let id = self.upload_id.as_deref().expect("opened");
                conn.complete_multipart_parts(&self.key, id, &self.parts).await
            }
            Err(e) => Err(e),
        };
        match done {
            Ok(()) => Ok(self),
            Err(e) => {
                self.abort(conn).await;
                Err(e)
            }
        }
    }

    pub(crate) async fn abort(&self, conn: &S3Conn) {
        if let Some(id) = &self.upload_id {
            conn.abort_multipart_noted(&self.key, id).await;
        }
    }
}

pub(crate) struct S3Loader {
    conn: S3Conn,
    mp: Multipart,
    pq: ParquetEncoder,
    framer: crate::wire::bqparquet::PgParquetFramer,
    rows: u64,
}

impl crate::sink::Loader for S3Loader {
    fn framed_capable(&self) -> bool {
        true
    }

    async fn send_framed(
        &mut self,
        win: &[u8],
    ) -> Result<(usize, crate::wire::arrowcol::FramedPush)> {
        let (consumed, state, rows) = self.pq.push_pg_framed(&mut self.framer, win)?;
        self.rows += rows;
        if rows > 0 {
            crate::progress::add_rows(rows);
        }
        self.mp.drain(&self.conn, &self.pq.out).await?;
        Ok((consumed, state))
    }

    fn parquet_direct_capable(&self) -> bool {
        true
    }

    fn with_parquet_encoder<R>(
        &mut self,
        f: impl FnOnce(&mut ParquetEncoder) -> Result<(u64, R)>,
    ) -> Result<R> {
        let (rows, out) = f(&mut self.pq)?;
        self.rows += rows;
        Ok(out)
    }

    async fn flush_parquet_parts(&mut self) -> Result<()> {
        self.mp.drain(&self.conn, &self.pq.out).await
    }

    async fn send(&mut self, buf: Vec<u8>) -> Result<()> {
        self.rows += self.pq.push(&buf)?;
        self.mp.drain(&self.conn, &self.pq.out).await
    }

    async fn finish(mut self) -> Result<u64> {
        // finish consumes the loader, so the pipe cannot abort it after a
        // failed footer: the open multipart upload's parts were billed until
        // discard's belt found them (P2). Abort here.
        if let Err(e) = self.pq.finish_file() {
            self.mp.abort(&self.conn).await;
            return Err(e);
        }
        let (pending, crc) = self.pq.out.take_all_with_crc32();
        if self.mp.part_no == 0 && pending.is_empty() {
            // Nothing was ever produced (0-row worker): abort the upload so no
            // empty object lands; finalize's 0-row guard handles the rest.
            self.mp.abort(&self.conn).await;
            return Ok(0);
        }
        self.mp.complete_with_crc32(&self.conn, pending, crc).await?;
        Ok(self.rows)
    }

    async fn abort(self, cause: Error) -> Error {
        self.mp.abort(&self.conn).await;
        cause
    }
}

/// Safe-Rust zero-copy recycling of a uniquely owned `bytes::Bytes` back into its
/// original `Vec<u8>` capacity so repeated S3 PUT rollovers reuse already-faulted pages.
#[inline]
pub(crate) fn try_recycle_bytes_vec(b: bytes::Bytes) -> Vec<u8> {
    match b.try_into_mut() {
        Ok(bm) => {
            let mut v = Vec::<u8>::from(bm);
            v.clear();
            v
        }
        Err(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn xml_extraction_handles_s3_shapes() {
        let body = "<InitiateMultipartUploadResult><Bucket>b</Bucket><Key>k</Key>\
                    <UploadId>abc+/=xyz</UploadId></InitiateMultipartUploadResult>";
        assert_eq!(xml_tag(body, "UploadId").as_deref(), Some("abc+/=xyz"));
        let listing = "<ListBucketResult><Contents><Key>a/part-00000.parquet</Key></Contents>\
                       <Contents><Key>a/part-00001.parquet</Key></Contents></ListBucketResult>";
        assert_eq!(
            xml_tags(listing, "Key"),
            vec!["a/part-00000.parquet", "a/part-00001.parquet"]
        );
        assert!(xml_tag(listing, "NextContinuationToken").is_none());
        // P2: a listing stops on IsTruncated=false even with a marker, pages
        // on the marker when the flag is absent, and has a page cap.
        let done = "<IsTruncated>false</IsTruncated><NextKeyMarker>k</NextKeyMarker>";
        assert!(!more_pages(done, true, 1, "p").unwrap());
        assert!(more_pages("<NextKeyMarker>k</NextKeyMarker>", true, 1, "p").unwrap());
        assert!(more_pages("<IsTruncated>true</IsTruncated>", true, 1, "p").unwrap());
        assert!(!more_pages("<IsTruncated>true</IsTruncated>", false, 1, "p").unwrap());
        assert!(more_pages("<IsTruncated>true</IsTruncated>", true, 10_000, "p").is_err());
        // P2: a part carries its Content-MD5 (RFC 1864 vectors).
        assert_eq!(part_headers(b"")[0].1, "1B2M2Y8AsgTpgAmY7PhCfg==");
        assert_eq!(
            part_headers(b"abc")[0],
            ("content-md5", "kAFQmDzST7DWlj99KOF/cg==".to_string())
        );
        // Hardware-accelerated CRC32 S3 multipart vector & XML format
        assert_eq!(
            crc32_b64(crc32fast::hash(b"hello-crc32-multipart-probe")),
            "4u4+3Q=="
        );
        assert_eq!(
            complete_multipart_xml(&[
                (1, "etag1".into(), Some("4u4+3Q==".into())),
                (2, "etag2".into(), None),
            ]),
            "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"etag1\"</ETag><ChecksumCRC32>4u4+3Q==</ChecksumCRC32></Part><Part><PartNumber>2</PartNumber><ETag>\"etag2\"</ETag></Part></CompleteMultipartUpload>"
        );
        // P2: entity-decoded, as AWS and MinIO escape keys.
        assert_eq!(
            xml_tags("<Key>a&amp;b&#39;c&#x9;&lt;d&gt;</Key>", "Key"),
            vec!["a&b'c\t<d>"]
        );
        assert_eq!(
            xml_tag("<ETag>&quot;e1&quot;</ETag>", "ETag").as_deref(),
            Some("\"e1\"")
        );
        assert_eq!(xml_unescape("a & b &bogus; &#xZZ;"), "a & b &bogus; &#xZZ;");
    }

    #[test]
    fn stale_sweep_only_touches_our_part_files() {
        assert!(is_part_object("lake/events/part-00003.parquet"));
        // M-32: a publish writes a new generation of names.
        let g = part_generation();
        assert!(
            is_part_object(&format!("lake/events/part-{g}-00003.parquet")),
            "{g}"
        );
        assert_ne!(g, part_generation());
        assert!(!is_part_object("lake/events/part-Upper-00003.parquet"));
        assert!(!is_part_object("lake/events/part-3.parquet"));
        assert!(!is_part_object("lake/events/users-notes.parquet"));
        assert!(!is_part_object("lake/events/README.md"));
        // D25: only a direct child of the table's own directory.
        let g = part_generation();
        let own = format!("lake/events/part-{g}-00003.parquet");
        assert!(is_own_part("lake/events/", &own));
        assert!(!is_own_part(
            "lake/events/",
            &format!("lake/events/clicks/part-{g}-00000.parquet")
        ));
        assert!(!is_own_part(
            "lake/events/",
            "lake/events/clicks__apitap_staging/tok/part-00000.parquet"
        ));
        assert!(!is_own_part(
            "lake/events/",
            "lake/other/part-00000.parquet"
        ));
        assert!(!is_own_part("lake/events/", "lake/events/README.md"));
    }

    #[test]
    fn enc_seg_and_decode_component_roundtrip() {
        assert_eq!(enc_seg("año 1.parquet"), "a%C3%B1o%201.parquet");
        assert_eq!(decode_component("a%C3%B1o%201").unwrap(), "año 1");
        assert_eq!(decode_component("k+ey").unwrap(), "k+ey");
        assert!(decode_component("bad%zz").is_err());
    }

    /// The decoder runs on query VALUES, and one of those is
    /// secret_access_key — a decode failure must not quote it back.
    #[test]
    fn a_bad_percent_escape_never_echoes_the_component() {
        let e = decode_component("S3CRET%ZZ").unwrap_err();
        assert!(!e.to_string().contains("S3CRET"), "leaked: {e}");
    }

    /// The object stores' guard listing: a peer's segment is ONE blocker named
    /// by the sentence that clears it, a peer's lock is refused by its key, and
    /// this run's own lock and segment are its own. And a lock name maps to the
    /// lock directory, never into a run segment (`finalize` copies those).
    #[test]
    fn an_object_store_listing_is_spelled_for_the_guard() {
        use crate::naming::{blockers, BulkKind, RunId, GUARDED, ROOMY};
        let root = "lake/orders__apitap_staging/";
        let run = RunId::mint_bulk(BulkKind::Swap, "s3://b/lake");
        let peer = RunId::mint_bulk(BulkKind::Swap, "s3://b/lake");
        let keys: Vec<String> = vec![
            format!("{root}{}/part-00000.parquet", peer.token()),
            format!("{root}{}/part-00001.parquet", peer.token()),
            format!("{root}__apitap_lock/{}", run.token()),
            format!("{root}{}/part-00000.parquet", run.token()),
            format!("{root}notes/keep.txt"),
        ];
        let listed = segment_listed(root, "orders", &keys, "legacy", &|seg| {
            format!("under {seg}/")
        });
        assert_eq!(
            listed.len(),
            3,
            "one entry per segment, the foreign key skipped: {listed:?}"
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
        assert_eq!(scan.blockers[0].name(), format!("under {}/", peer.token()));
        let name =
            crate::naming::artifact_ident_run("orders", crate::naming::Artifact::Lock, ROOMY, &run);
        assert_eq!(
            lock_key_of(root, &name).unwrap(),
            format!("{root}__apitap_lock/{}", run.token())
        );
        assert!(lock_key_of(root, "orders__apitap_staging").is_none());
    }

    /// The classifier decides what the guard sees, so each misreading has a
    /// price: a run segment read as legacy refuses every later run over a
    /// healthy peer, a legacy key read as foreign lets a run proceed beside an
    /// old apitap still loading there, and a foreign key read as either blames
    /// something a user put there.
    #[test]
    fn a_staging_key_is_classified_by_its_run_segment() {
        let root = "lake/events__apitap_staging/";
        let id = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "s3://b/lake");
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
        // ours to delete or abort.
        assert!(matches!(
            classify(root, &format!("{root}notes/keep.txt")),
            Staged::Foreign
        ));
        assert!(matches!(
            classify(root, "lake/events/part-00000.parquet"),
            Staged::Foreign
        ));
    }

    /// Two runs of one table must land in DIFFERENT directories — that is the
    /// whole fix, and a shared prefix would put it straight back.
    #[test]
    fn two_runs_never_share_a_staging_directory() {
        let root = "lake/events__apitap_staging/";
        let a = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "s3://b/lake");
        let b = crate::naming::RunId::mint_bulk(crate::naming::BulkKind::Swap, "s3://b/lake");
        assert_ne!(
            format!("{root}{}/", a.token()),
            format!("{root}{}/", b.token())
        );
    }

    #[test]
    fn try_recycle_bytes_vec_recovers_exact_allocation_after_clones_drop() {
        let mut orig = Vec::with_capacity(6 << 20);
        orig.extend_from_slice(&[0x5Au8; 4096]);
        let ptr = orig.as_ptr();
        let cap = orig.capacity();
        let b = bytes::Bytes::from(orig);
        let cloned = b.clone();
        drop(cloned);
        let recycled = try_recycle_bytes_vec(b);
        assert!(recycled.is_empty());
        assert_eq!(recycled.capacity(), cap);
        assert_eq!(recycled.as_ptr(), ptr);
    }
}


// =============================================================================
// Direct buffered-socket HTTP/1.1 pipelined TLS/TCP S3 range pool (Round 12)
// =============================================================================

#[derive(Clone, Hash, PartialEq, Eq)]
struct FastS3Target {
    is_tls: bool,
    connect_addr: String,
    tls_name: String,
}

enum FastS3Io {
    Tls(Box<tokio_rustls::client::TlsStream<tokio::io::BufStream<tokio::net::TcpStream>>>),
    Plain(tokio::io::BufStream<tokio::net::TcpStream>),
}

impl FastS3Io {
    async fn write_all_flush(&mut self, data: &[u8]) -> std::io::Result<()> {
        use tokio::io::AsyncWriteExt;
        match self {
            FastS3Io::Tls(s) => {
                s.write_all(data).await?;
                s.flush().await
            }
            FastS3Io::Plain(s) => {
                s.write_all(data).await?;
                s.flush().await
            }
        }
    }

    async fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        use tokio::io::AsyncReadExt;
        match self {
            FastS3Io::Tls(s) => s.read(buf).await,
            FastS3Io::Plain(s) => s.read(buf).await,
        }
    }

    async fn read_exact(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        use tokio::io::AsyncReadExt;
        match self {
            FastS3Io::Tls(s) => s.read_exact(buf).await,
            FastS3Io::Plain(s) => s.read_exact(buf).await,
        }
    }

    /// Non-blocking 0.2us liveness check on an idle HTTP/1.1 keep-alive socket.
    /// Between requests no server bytes may arrive; `WouldBlock` confirms the socket is
    /// still open and quiet, whereas `Ok(0)` (FIN), `Ok(1)` (TLS close_notify / 408),
    /// or `Err(_)` (RST) immediately evicts the closed socket before sending a GET.
    fn is_alive_idle(&self) -> bool {
        let bs = match self {
            FastS3Io::Tls(s) => s.get_ref().0,
            FastS3Io::Plain(s) => s,
        };
        let mut probe = [0u8; 1];
        matches!(
            bs.get_ref().try_read(&mut probe),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
        )
    }
}

/// Proactively roll over S3 keep-alive sockets before AWS S3 MaxKeepAliveRequests = 100.
const FAST_S3_MAX_REQS_PER_CONN: u32 = 96;
const FAST_S3_MAX_IDLE_AGE: std::time::Duration = std::time::Duration::from_secs(12);
const FAST_S3_IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);

struct FastS3Conn {
    io: FastS3Io,
    tx_buf: Vec<u8>,
    rx_hdr: Vec<u8>,
    rx_pos: usize,
    reqs_served: u32,
    last_used: std::time::Instant,
}

fn s3_fast_tls_config() -> &'static Arc<tokio_rustls::rustls::ClientConfig> {
    use tokio_rustls::rustls;
    static CFG: std::sync::OnceLock<Arc<rustls::ClientConfig>> = std::sync::OnceLock::new();
    CFG.get_or_init(|| {
        let mut raw_provider = rustls::crypto::ring::default_provider();
        // Prefer 10-round AES-128-GCM over 14-round AES-256-GCM (~28% fewer AES-NI cycles per GiB).
        raw_provider.cipher_suites.sort_by_key(|cs| match cs.suite() {
            rustls::CipherSuite::TLS13_AES_128_GCM_SHA256 => 0u8,
            rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 => 1,
            rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => 2,
            _ => 3,
        });
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(raw_provider))
            .with_safe_default_protocol_versions()
            .expect("rustls default protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
        Arc::new(cfg)
    })
}

fn s3_fast_pool() -> &'static std::sync::Mutex<std::collections::HashMap<(u64, FastS3Target), std::collections::VecDeque<FastS3Conn>>> {
    static POOL: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<(u64, FastS3Target), std::collections::VecDeque<FastS3Conn>>>,
    > = std::sync::OnceLock::new();
    POOL.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

fn parse_fast_s3_target(endpoint: &str) -> Option<FastS3Target> {
    let (is_tls, rest, def_port) = if let Some(r) = endpoint.strip_prefix("https://") {
        (true, r, 443u16)
    } else if let Some(r) = endpoint.strip_prefix("http://") {
        (false, r, 80u16)
    } else {
        return None;
    };
    let authority = rest.split('/').next()?;
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    let (host_only, port) = if authority.starts_with('[') {
        let close = authority.find(']')?;
        let h = &authority[1..close];
        let after = &authority[close + 1..];
        let p = if let Some(ps) = after.strip_prefix(':') {
            ps.parse::<u16>().ok()?
        } else {
            def_port
        };
        (h, p)
    } else if let Some((h, ps)) = authority.rsplit_once(':') {
        let p = ps.parse::<u16>().ok()?;
        (h, p)
    } else {
        (authority, def_port)
    };
    let is_loopback = host_only == "127.0.0.1" || host_only == "localhost" || host_only == "::1";
    if !is_loopback {
        for var in ["HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy"] {
            if std::env::var(var).is_ok_and(|v| !v.trim().is_empty()) {
                return None;
            }
        }
    }
    let connect_addr = if host_only.contains(':') {
        format!("[{host_only}]:{port}")
    } else {
        format!("{host_only}:{port}")
    };
    Some(FastS3Target {
        is_tls,
        connect_addr,
        tls_name: host_only.to_string(),
    })
}

fn checkout_fast_s3_conn(target: &FastS3Target) -> Option<FastS3Conn> {
    let key = (crate::pool_scope::current_runtime_pool_scope(), target.clone());
    let mut pool = s3_fast_pool().lock().unwrap_or_else(|e| e.into_inner());
    let list = pool.get_mut(&key)?;
    while let Some(c) = list.pop_front() {
        if c.reqs_served < FAST_S3_MAX_REQS_PER_CONN
            && c.last_used.elapsed() <= FAST_S3_MAX_IDLE_AGE
            && c.rx_pos == c.rx_hdr.len()
            && c.io.is_alive_idle()
        {
            return Some(c);
        }
    }
    None
}

fn checkin_fast_s3_conn(target: &FastS3Target, mut conn: FastS3Conn) {
    if conn.reqs_served >= FAST_S3_MAX_REQS_PER_CONN {
        return;
    }
    conn.last_used = std::time::Instant::now();
    let low_mem = crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20));
    let max_idle = if low_mem { 16 } else { 32 };
    let key = (crate::pool_scope::current_runtime_pool_scope(), target.clone());
    let mut pool = s3_fast_pool().lock().unwrap_or_else(|e| e.into_inner());
    let list = pool.entry(key).or_default();
    while list.len() >= max_idle {
        list.pop_front();
    }
    list.push_back(conn);
}

pub(crate) fn trim_s3_fast_pool(keep_per_host: usize) {
    let scope = crate::pool_scope::current_runtime_pool_scope();
    let mut evicted: Vec<FastS3Conn> = Vec::new();
    {
        let mut pool = s3_fast_pool().lock().unwrap_or_else(|e| e.into_inner());
        for ((s, _), list) in pool.iter_mut() {
            if *s == scope {
                while list.len() > keep_per_host {
                    if let Some(c) = list.pop_front() {
                        evicted.push(c);
                    }
                }
            }
        }
    }
    drop(evicted);
}

/// Remove and drop all fast-S3 pooled sockets belonging to `scope_id`
/// outside the mutex (B393 pre-shutdown teardown).
pub(crate) fn evict_s3_fast_pool_scope(scope_id: u64) -> usize {
    let mut evicted: Vec<FastS3Conn> = Vec::new();
    {
        let mut pool = s3_fast_pool().lock().unwrap_or_else(|e| e.into_inner());
        pool.retain(|(s, _), list| {
            if *s == scope_id {
                evicted.extend(list.drain(..));
                false
            } else {
                true
            }
        });
    }
    let n = evicted.len();
    drop(evicted);
    n
}

#[cfg(test)]
pub(crate) async fn checkin_loopback_fast_s3_for_test(addr: std::net::SocketAddr) {
    let target = FastS3Target {
        is_tls: false,
        connect_addr: addr.to_string(),
        tls_name: "127.0.0.1".into(),
    };
    let conn = connect_fast_s3_conn(&target)
        .await
        .expect("connect loopback fast s3");
    checkin_fast_s3_conn(&target, conn);
}

#[cfg(test)]
pub(crate) fn s3_fast_pool_len_for_scope_for_test(scope_id: u64) -> usize {
    let pool = s3_fast_pool().lock().unwrap_or_else(|e| e.into_inner());
    pool.iter()
        .filter(|((s, _), _)| *s == scope_id)
        .map(|(_, q)| q.len())
        .sum()
}

fn s3_dns_cache() -> &'static std::sync::Mutex<
    std::collections::HashMap<String, (std::time::Instant, Vec<std::net::SocketAddr>)>,
> {
    static CACHE: std::sync::OnceLock<
        std::sync::Mutex<
            std::collections::HashMap<String, (std::time::Instant, Vec<std::net::SocketAddr>)>,
        >,
    > = std::sync::OnceLock::new();
    CACHE.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
}

static S3_DNS_RR: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

async fn resolve_fast_s3_addr(connect_addr: &str) -> Option<std::net::SocketAddr> {
    if let Ok(sa) = connect_addr.parse::<std::net::SocketAddr>() {
        return Some(sa);
    }
    {
        let cache = s3_dns_cache().lock().unwrap_or_else(|e| e.into_inner());
        if let Some((ts, addrs)) = cache.get(connect_addr) {
            if ts.elapsed() <= std::time::Duration::from_secs(5) && !addrs.is_empty() {
                let idx = S3_DNS_RR.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Some(addrs[idx % addrs.len()]);
            }
        }
    }
    let resolved = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        tokio::net::lookup_host(connect_addr),
    )
    .await
    .ok()?
    .ok()?;
    let mut v4: Vec<std::net::SocketAddr> = Vec::new();
    let mut all: Vec<std::net::SocketAddr> = Vec::new();
    for sa in resolved {
        if !all.contains(&sa) {
            all.push(sa);
            if sa.is_ipv4() {
                v4.push(sa);
            }
        }
    }
    let addrs = if !v4.is_empty() { v4 } else { all };
    if addrs.is_empty() {
        return None;
    }
    let idx = S3_DNS_RR.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let chosen = addrs[idx % addrs.len()];
    let mut cache = s3_dns_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.insert(connect_addr.to_string(), (std::time::Instant::now(), addrs));
    Some(chosen)
}

async fn connect_fast_s3_conn(target: &FastS3Target) -> Result<FastS3Conn> {
    let tcp = if let Some(sa) = resolve_fast_s3_addr(&target.connect_addr).await {
        match tokio::time::timeout(
            std::time::Duration::from_secs(15),
            tokio::net::TcpStream::connect(sa),
        )
        .await
        {
            Ok(Ok(stream)) => stream,
            _ => {
                if let Ok(mut cache) = s3_dns_cache().lock() {
                    cache.remove(&target.connect_addr);
                }
                tokio::time::timeout(
                    std::time::Duration::from_secs(15),
                    tokio::net::TcpStream::connect(&target.connect_addr),
                )
                .await
                .map_err(|_| Error::Transfer("s3 fast connect timeout".into()))?
                .map_err(|e| Error::Transfer(format!("s3 fast connect: {e}")))?
            }
        }
    } else {
        tokio::time::timeout(
            std::time::Duration::from_secs(15),
            tokio::net::TcpStream::connect(&target.connect_addr),
        )
        .await
        .map_err(|_| Error::Transfer("s3 fast connect timeout".into()))?
        .map_err(|e| Error::Transfer(format!("s3 fast connect: {e}")))?
    };
    let _ = tcp.set_nodelay(true);
    // 256 KiB read buffer cuts `tokio_rustls` ciphertext `recvfrom` syscalls and kernel copies.
    let buf_tcp = tokio::io::BufStream::with_capacity(192 << 10, 8 << 10, tcp);
    let io = if target.is_tls {
        let name = tokio_rustls::rustls::pki_types::ServerName::try_from(target.tls_name.clone())
            .map_err(|e| Error::Transfer(format!("s3 fast tls name: {e}")))?;
        let tls = tokio::time::timeout(
            std::time::Duration::from_secs(15),
            tokio_rustls::TlsConnector::from(Arc::clone(s3_fast_tls_config())).connect(name, buf_tcp),
        )
        .await
        .map_err(|_| Error::Transfer("s3 fast tls timeout".into()))?
        .map_err(|e| Error::Transfer(format!("s3 fast tls handshake: {e}")))?;
        FastS3Io::Tls(Box::new(tls))
    } else {
        FastS3Io::Plain(buf_tcp)
    };
    Ok(FastS3Conn {
        io,
        tx_buf: Vec::with_capacity(1024),
        rx_hdr: Vec::with_capacity(4096),
        rx_pos: 0,
        reqs_served: 0,
        last_used: std::time::Instant::now(),
    })
}

async fn exec_single_s3_range(
    conn: &mut FastS3Conn,
    s3: &S3Conn,
    creds: &crate::aws::AwsCreds,
    amz_date: &str,
    object: &str,
    start: u64,
    len: u64,
    dst: &mut Vec<u8>,
) -> Result<bool> {
    use std::fmt::Write as _;
    use std::io::Write as _;
    const EMPTY_SHA256: &str =
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

    let uri = s3.uri_for(object);
    let mut range_buf = String::with_capacity(48);
    let _ = write!(&mut range_buf, "bytes={start}-{}", start + len - 1);
    let auth = crate::aws::sigv4_s3_range_get_auth(
        creds,
        &s3.host,
        &uri,
        &s3.region,
        amz_date,
        &range_buf,
    );
    let closing_self = conn.reqs_served + 1 >= FAST_S3_MAX_REQS_PER_CONN;
    let conn_hdr = if closing_self { "close" } else { "keep-alive" };

    conn.tx_buf.clear();
    let _ = write!(
        &mut conn.tx_buf,
        "GET {uri} HTTP/1.1\r\nHost: {}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {EMPTY_SHA256}\r\nRange: {range_buf}\r\n",
        s3.host
    );
    if let Some(tok) = creds.session_token.as_deref() {
        let _ = write!(&mut conn.tx_buf, "x-amz-security-token: {tok}\r\n");
    }
    let _ = write!(&mut conn.tx_buf, "Connection: {conn_hdr}\r\n\r\n");

    conn.io
        .write_all_flush(&conn.tx_buf)
        .await
        .map_err(|e| Error::Transfer(format!("s3 fast write: {e}")))?;

    let want = len as usize;
    let mut should_close = closing_self;
    let mut tmp = [0u8; 4096];

    // 1. Read response headers up to \r\n\r\n
    let hdr_end = loop {
        let avail_slice = &conn.rx_hdr[conn.rx_pos..];
        if let Some(rel) = avail_slice.windows(4).position(|w| w == b"\r\n\r\n") {
            break conn.rx_pos + rel;
        }
        if conn.rx_pos > 0 {
            conn.rx_hdr.drain(..conn.rx_pos);
            conn.rx_pos = 0;
        }
        if conn.rx_hdr.len() > 32 * 1024 {
            return Err(Error::Transfer("s3 fast header > 32 KiB".into()));
        }
        let n = conn
            .io
            .read(&mut tmp)
            .await
            .map_err(|e| Error::Transfer(format!("s3 fast hdr read: {e}")))?;
        if n == 0 {
            return Err(Error::Transfer("s3 fast hdr eof".into()));
        }
        conn.rx_hdr.extend_from_slice(&tmp[..n]);
    };

    let hdr_str = std::str::from_utf8(&conn.rx_hdr[conn.rx_pos..hdr_end])
        .map_err(|_| Error::Transfer("s3 fast non-utf8 header".into()))?;
    let mut lines = hdr_str.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status_ok = status_line.starts_with("HTTP/1.1 206")
        || status_line.starts_with("HTTP/1.0 206")
        || status_line.starts_with("HTTP/1.1 200");
    if !status_ok {
        return Err(Error::Transfer(format!("s3 fast unexpected status: {status_line}")));
    }
    let mut content_len: Option<usize> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(":") {
            let k = k.trim();
            let v = v.trim();
            if k.eq_ignore_ascii_case("content-length") {
                content_len = v.parse::<usize>().ok();
            } else if k.eq_ignore_ascii_case("transfer-encoding")
                && v.to_ascii_lowercase().contains("chunked")
            {
                return Err(Error::Transfer("s3 fast chunked unsupported".into()));
            } else if k.eq_ignore_ascii_case("connection")
                && v.eq_ignore_ascii_case("close")
            {
                should_close = true;
            }
        }
    }
    let Some(cl) = content_len else {
        return Err(Error::Transfer("s3 fast missing content-length".into()));
    };
    if cl != want {
        return Err(Error::Transfer(format!(
            "s3 fast content-length mismatch ({cl} != {want})"
        )));
    }

    // 2. Drain body straight into pre-initialized pooled `dst` (zero `memset`, zero `BytesMut`!)
    conn.rx_pos = hdr_end + 4;
    if dst.len() < want {
        let cap = dst.capacity();
        let target = want.max(cap.min(want + (64 << 10)));
        dst.resize(target, 0);
    }
    let buffered_avail = (conn.rx_hdr.len() - conn.rx_pos).min(want);
    if buffered_avail > 0 {
        dst[..buffered_avail]
            .copy_from_slice(&conn.rx_hdr[conn.rx_pos..conn.rx_pos + buffered_avail]);
        conn.rx_pos += buffered_avail;
    }
    if buffered_avail < want {
        conn.io
            .read_exact(&mut dst[buffered_avail..want])
            .await
            .map_err(|e| Error::Transfer(format!("s3 fast body read: {e}")))?;
    }
    if conn.rx_pos == conn.rx_hdr.len() {
        conn.rx_hdr.clear();
        conn.rx_pos = 0;
    }
    Ok(should_close)
}

#[cfg(test)]
pub(crate) fn seed_s3_dns_cache_for_test(connect_addr: &str, addrs: Vec<std::net::SocketAddr>) {
    let mut cache = s3_dns_cache().lock().unwrap_or_else(|e| e.into_inner());
    cache.insert(connect_addr.to_string(), (std::time::Instant::now(), addrs));
}

#[cfg(test)]
mod r14_fast_s3_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use crate::aws::{AwsCredProvider, AwsCreds};

    #[test]
    fn round14_fast_s3_multi_vip_round_robin_and_keepalive_96() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            trim_s3_fast_pool(0);
            let payload: Arc<Vec<u8>> = Arc::new(
                (0..32768usize).map(|i| ((i.wrapping_mul(19) + 7) & 0xFF) as u8).collect(),
            );
            let mut addrs = Vec::new();
            let mut hit_counts: Vec<Arc<AtomicUsize>> = Vec::new();
            let mut tasks = Vec::new();

            for _ in 0..4 {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                addrs.push(addr);
                let hits = Arc::new(AtomicUsize::new(0));
                hit_counts.push(Arc::clone(&hits));
                let p_srv = Arc::clone(&payload);
                let h = tokio::spawn(async move {
                    while let Ok((mut sock, _)) = listener.accept().await {
                        hits.fetch_add(1, Ordering::Relaxed);
                        let data = Arc::clone(&p_srv);
                        tokio::spawn(async move {
                            let mut rx = Vec::new();
                            let mut tmp = [0u8; 4096];
                            let mut served = 0usize;
                            loop {
                                let n = match sock.read(&mut tmp).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => n,
                                };
                                rx.extend_from_slice(&tmp[..n]);
                                while let Some(pos) = rx.windows(4).position(|w| w == b"\r\n\r\n") {
                                    let hdr_s = std::str::from_utf8(&rx[..pos]).unwrap().to_string();
                                    rx.drain(..pos + 4);
                                    let mut rng: Option<(usize, usize)> = None;
                                    for l in hdr_s.lines() {
                                        if let Some(v) = l.to_ascii_lowercase().strip_prefix("range: bytes=") {
                                            if let Some((a, b)) = v.trim().split_once('-') {
                                                rng = Some((a.parse().unwrap(), b.parse().unwrap()));
                                            }
                                        }
                                    }
                                    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                                    served += 1;
                                    let closing = served >= 100;
                                    let conn_hdr = if closing { "close" } else { "keep-alive" };
                                    let (s, e) = rng.unwrap();
                                    let slice = &data[s..=e];
                                    let mut resp = format!(
                                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\n\r\n",
                                        slice.len()
                                    )
                                    .into_bytes();
                                    resp.extend_from_slice(slice);
                                    if sock.write_all(&resp).await.is_err() {
                                        return;
                                    }
                                    if closing {
                                        return;
                                    }
                                }
                            }
                        });
                    }
                });
                tasks.push(h);
            }

            let port0 = addrs[0].port();
            let connect_key = format!("localhost:{port0}");
            seed_s3_dns_cache_for_test(&connect_key, addrs.clone());

            let s3 = S3Conn::from_parts(
                "r14bkt".into(),
                Some(format!("http://localhost:{port0}")),
                "us-east-1".into(),
                AwsCredProvider::Static(Arc::new(AwsCreds {
                    access_key_id: "AKIA".into(),
                    secret_access_key: "SECRET".into(),
                    session_token: None,
                })),
            )
            .unwrap();

            let reqs: Vec<(&str, u64, u64)> = (0..8u64)
                .map(|i| ("obj.parquet", i * 2048, 1024u64))
                .collect();
            let bufs: Vec<Vec<u8>> = reqs
                .iter()
                .map(|&(_, _, l)| vec![0xAAu8; (l as usize) + 16])
                .collect();
            let got = s3.get_ranges_into_vecs(&reqs, bufs).await.unwrap();
            assert_eq!(got.len(), 8);
            for (i, ((_, s, l), (buf, n))) in reqs.iter().zip(got.iter()).enumerate() {
                assert_eq!(*n, *l as usize, "range {i} len");
                assert_eq!(&buf[..*n], &payload[*s as usize..(*s + *l) as usize], "range {i} bytes");
            }

            let counts: Vec<usize> = hit_counts.iter().map(|c| c.load(Ordering::Relaxed)).collect();
            for h in tasks {
                h.abort();
            }
            trim_s3_fast_pool(0);

            assert!(
                counts.iter().all(|&h| h >= 1),
                "expected multi-VIP round-robin across all 4 listeners, got hits={counts:?}"
            );
            assert_eq!(FAST_S3_MAX_REQS_PER_CONN, 96, "expected keep-alive rollover at 96");
        });
    }

    #[test]
    fn round15b_fast_s3_fifo_idle_expiry_and_reused_ttfb_failover() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            trim_s3_fast_pool(0);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let conn_num = Arc::new(AtomicUsize::new(0));
            let conn_num_srv = Arc::clone(&conn_num);
            let srv = tokio::spawn(async move {
                while let Ok((mut sock, _)) = listener.accept().await {
                    let cidx = conn_num_srv.fetch_add(1, Ordering::SeqCst);
                    tokio::spawn(async move {
                        let mut buf = Vec::new();
                        let mut tmp = [0u8; 4096];
                        let mut reqs = 0usize;
                        loop {
                            let n = match sock.read(&mut tmp).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => n,
                            };
                            buf.extend_from_slice(&tmp[..n]);
                            while let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                buf.drain(..pos + 4);
                                reqs += 1;
                                let body = if cidx == 0 { b"ABCD" } else { b"WXYZ" };
                                let mut resp = b"HTTP/1.1 206 Partial Content\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\n".to_vec();
                                resp.extend_from_slice(body);
                                if sock.write_all(&resp).await.is_err() {
                                    return;
                                }
                                if cidx == 0 && reqs == 1 {
                                    // Simulate S3 LB closing idle keep-alive socket while parked in pool.
                                    drop(sock);
                                    return;
                                }
                            }
                        }
                    });
                }
            });

            let s3 = S3Conn::from_parts(
                "r15bbkt".into(),
                Some(format!("http://127.0.0.1:{}", addr.port())),
                "us-east-1".into(),
                AwsCredProvider::Static(Arc::new(AwsCreds {
                    access_key_id: "AKIA".into(),
                    secret_access_key: "SECRET".into(),
                    session_token: None,
                })),
            )
            .unwrap();

            // Request 1 warms conn #0 into s3_fast_pool.
            let (b1, n1) = s3
                .get_one_range_fast("obj.parquet", 0, 4, Vec::with_capacity(16))
                .await
                .unwrap();
            assert_eq!(&b1[..n1], b"ABCD");

            // Wait 30ms for server FIN to arrive, then Request 2 must evict dead conn #0 via is_alive_idle() and use conn #1 in < 500ms.
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            let t0 = std::time::Instant::now();
            let (b2, n2) = s3
                .get_one_range_fast("obj.parquet", 0, 4, Vec::with_capacity(16))
                .await
                .unwrap();
            let dt = t0.elapsed();
            srv.abort();
            trim_s3_fast_pool(0);
            assert_eq!(&b2[..n2], b"WXYZ");
            assert!(
                dt < std::time::Duration::from_millis(500),
                "expected idle-FIN socket to evict immediately and succeed on conn #1 in < 500ms, took {dt:?}"
            );

            // Verify trim_s3_fast_pool(1) keeps the freshest socket (FIFO pop_front eviction of oldest).
            let trim_srv = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let trim_addr = trim_srv.local_addr().unwrap();
            let trim_accept = tokio::spawn(async move {
                let mut kept = Vec::new();
                while let Ok((s, _)) = trim_srv.accept().await {
                    kept.push(s);
                }
            });
            let target = FastS3Target {
                is_tls: false,
                connect_addr: trim_addr.to_string(),
                tls_name: "127.0.0.1".into(),
            };
            let mut older = connect_fast_s3_conn(&target).await.unwrap();
            older.reqs_served = 11;
            checkin_fast_s3_conn(&target, older);
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            let mut newer = connect_fast_s3_conn(&target).await.unwrap();
            newer.reqs_served = 22;
            checkin_fast_s3_conn(&target, newer);
            trim_s3_fast_pool(1);
            let kept_conn = checkout_fast_s3_conn(&target).expect("expected 1 surviving conn");
            assert_eq!(kept_conn.reqs_served, 22, "trim_s3_fast_pool must keep freshest socket, not oldest");
            assert!(checkout_fast_s3_conn(&target).is_none());
            trim_accept.abort();
            trim_s3_fast_pool(0);
        });
    }
}
