//! Google Cloud service-account auth (JWT-bearer → OAuth2 access token) shared
//! by every Google API apitap talks to — the BigQuery sink and the Google Sheets
//! source use the SAME flow with different scopes. Keys are read once and never
//! logged.

use crate::error::{Error, Result};
use serde_json::Value;

/// Full Google Cloud platform scope — required by BigLake Iceberg REST
/// (`biglake.googleapis.com`) and also grants GCS object access.
pub(crate) const CLOUD_PLATFORM_SCOPE: &str = "https://www.googleapis.com/auth/cloud-platform";

#[derive(serde::Deserialize)]
pub(crate) struct ServiceAccountKey {
    pub client_email: String,
    pub private_key: String,
    #[serde(default)]
    pub project_id: Option<String>,
    #[serde(default = "default_token_uri")]
    pub token_uri: String,
}

/// Extract `project_id` from a Google service-account JSON key, if present.
pub(crate) fn project_id_from_credentials(credentials_json: &str) -> Option<String> {
    serde_json::from_str::<ServiceAccountKey>(credentials_json)
        .ok()
        .and_then(|k| k.project_id)
        .filter(|p| !p.is_empty())
}

fn default_token_uri() -> String {
    "https://oauth2.googleapis.com/token".to_string()
}

#[derive(serde::Serialize)]
struct JwtClaims {
    iss: String,
    scope: &'static str,
    aud: String,
    iat: u64,
    exp: u64,
}

/// The JWT's `iat`, a minute in the past: a client clock a few seconds ahead
/// of Google's minted a token "in the future" and got invalid_grant (P2).
fn issued_at(now: u64) -> u64 {
    now.saturating_sub(60)
}

/// POST the signed assertion, retrying a transport error, a 5xx or a 429
/// (0.5, 1, 2 s). One attempt was all there was, and the token is re-minted
/// about hourly, so one blip at refresh time aborted an hour-long load or a
/// CDC follow (P2). Other statuses are the answer.
async fn exchange(client: &reqwest::Client, uri: &str, assertion: &str) -> Result<String> {
    let mut last = String::new();
    for attempt in 0..4u32 {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(500 << (attempt - 1))).await;
        }
        let sent = client
            .post(uri)
            .timeout(crate::http::control_timeout())
            .form(&[
                ("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer"),
                ("assertion", assertion),
            ])
            .send()
            .await;
        let resp = match sent {
            Ok(r) => r,
            Err(e) => {
                last = format!("google token exchange: {}", crate::http::why(e));
                continue;
            }
        };
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            Error::Transfer(format!(
                "google token exchange: body read: {}",
                crate::http::why(e)
            ))
        })?;
        if status.is_success() {
            return Ok(body);
        }
        last = format!("google token exchange failed ({status}): {}", body.trim());
        if !(status.is_server_error() || status.as_u16() == 429) {
            break;
        }
    }
    Err(Error::Transfer(last))
}

/// Sign a service-account JWT for `scope` and exchange it for a bearer token.
pub(crate) async fn fetch_access_token(
    client: &reqwest::Client,
    credentials_json: &str,
    scope: &'static str,
) -> Result<String> {
    let key: ServiceAccountKey = serde_json::from_str(credentials_json)
        .map_err(|e| Error::InvalidInput(format!("invalid Google service-account JSON: {e}")))?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|e| Error::Transfer(format!("system clock: {e}")))?
        .as_secs();
    let claims = JwtClaims {
        iss: key.client_email,
        scope,
        aud: key.token_uri.clone(),
        iat: issued_at(now),
        exp: issued_at(now) + 3600,
    };
    let encoding_key = jsonwebtoken::EncodingKey::from_rsa_pem(key.private_key.as_bytes())
        .map_err(|e| {
            Error::InvalidInput(format!("invalid Google service-account private_key: {e}"))
        })?;
    let assertion = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256),
        &claims,
        &encoding_key,
    )
    .map_err(|e| Error::Transfer(format!("failed to sign Google JWT: {e}")))?;
    let body = exchange(client, &key.token_uri, &assertion).await?;
    let v: Value = serde_json::from_str(&body)
        .map_err(|e| Error::Transfer(format!("google token response: {e}")))?;
    v["access_token"]
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| Error::Transfer("google token response missing access_token".into()))
}

/// Resolve the key file or inline JSON payload: explicit `?credentials=` beats
/// `GOOGLE_APPLICATION_CREDENTIALS`; a clear error names `what` (the URL
/// scheme) when neither is present.
pub(crate) fn read_credentials(path: Option<String>, what: &str) -> Result<String> {
    let raw = path
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::var("GOOGLE_APPLICATION_CREDENTIALS")
                .ok()
                .filter(|s| !s.is_empty())
        })
        .ok_or_else(|| {
            Error::InvalidInput(format!(
                "{what} needs a service-account key: add ?credentials=/path/key.json \
                 to the url or set GOOGLE_APPLICATION_CREDENTIALS"
            ))
        })?;
    if raw.trim_start().starts_with('{') {
        return Ok(raw);
    }
    std::fs::read_to_string(&raw)
        .map_err(|e| Error::InvalidInput(format!("can't read {what} credentials {raw}: {e}")))
}

/// Default GCP Metadata Server base URL (`http://metadata.google.internal`),
/// overridable via standard `GCE_METADATA_HOST` / `GCE_METADATA_ROOT`.
pub(crate) fn metadata_base_url() -> String {
    let raw = std::env::var("GCE_METADATA_HOST")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("GCE_METADATA_ROOT")
                .ok()
                .filter(|s| !s.trim().is_empty())
        });
    match raw {
        Some(h) => {
            let trimmed = h.trim().trim_end_matches('/');
            if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                trimmed.to_string()
            } else {
                format!("http://{trimmed}")
            }
        }
        None => "http://metadata.google.internal".to_string(),
    }
}

fn refresh_after_for(expires_in: u64) -> std::time::Duration {
    if expires_in > 300 {
        std::time::Duration::from_secs(expires_in - 300)
    } else {
        std::time::Duration::ZERO
    }
}

async fn fetch_metadata_token(
    client: &reqwest::Client,
    base_url: &str,
    initial_probe: bool,
) -> Result<(String, std::time::Duration)> {
    let url = format!(
        "{}/computeMetadata/v1/instance/service-accounts/default/token",
        base_url.trim_end_matches('/')
    );
    let attempts = if initial_probe { 1u32 } else { 3u32 };
    let timeout = if initial_probe {
        std::time::Duration::from_secs(2)
    } else {
        crate::http::control_timeout().min(std::time::Duration::from_secs(5))
    };
    let mut last = String::new();
    for attempt in 0..attempts {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(500 << (attempt - 1))).await;
        }
        let sent = client
            .get(&url)
            .header("Metadata-Flavor", "Google")
            .timeout(timeout)
            .send()
            .await;
        let resp = match sent {
            Ok(r) => r,
            Err(e) => {
                last = format!("gcp metadata token: {}", crate::http::why(e));
                continue;
            }
        };
        let status = resp.status();
        let body = resp.text().await.map_err(|e| {
            Error::Transfer(format!(
                "gcp metadata token body read: {}",
                crate::http::why(e)
            ))
        })?;
        if status.is_success() {
            let v: Value = serde_json::from_str(&body).map_err(|e| {
                Error::Transfer(format!("gcp metadata token invalid JSON: {e}"))
            })?;
            let tok = v["access_token"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .ok_or_else(|| {
                    Error::Transfer("gcp metadata token response missing access_token".into())
                })?;
            let expires_in = v["expires_in"].as_u64().unwrap_or(3600);
            return Ok((tok, refresh_after_for(expires_in)));
        }
        last = format!("gcp metadata token failed ({status}): {}", body.trim());
        if !(status.is_server_error() || status.as_u16() == 429) {
            break;
        }
    }
    Err(Error::Transfer(last))
}

async fn fetch_metadata_project_id(client: &reqwest::Client, base_url: &str) -> Option<String> {
    let url = format!(
        "{}/computeMetadata/v1/project/project-id",
        base_url.trim_end_matches('/')
    );
    let resp = client
        .get(&url)
        .header("Metadata-Flavor", "Google")
        .timeout(std::time::Duration::from_secs(2))
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body = resp.text().await.ok()?;
    let trimmed = body.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

#[derive(Clone)]
enum GcpCredSource {
    ServiceAccount {
        credentials_json: std::sync::Arc<String>,
        scope: &'static str,
    },
    MetadataServer {
        base_url: String,
    },
}

struct CachedGcpToken {
    access_token: String,
    fetched_at: std::time::Instant,
    refresh_after: std::time::Duration,
}

/// Auto-refreshing Google Cloud OAuth2 bearer token provider shared across
/// BigQuery, GCS, BigLake Iceberg REST, and Google Sheets. Supports explicit
/// `?credentials=` (file path or inline JSON), `GOOGLE_APPLICATION_CREDENTIALS`,
/// and zero-key Cloud Run / GCE / GKE Metadata Server ADC.
#[derive(Clone)]
pub(crate) struct GcpAuth {
    client: reqwest::Client,
    source: GcpCredSource,
    project_id: Option<String>,
    cached: std::sync::Arc<tokio::sync::Mutex<CachedGcpToken>>,
}

impl GcpAuth {
    pub(crate) async fn resolve(
        client: reqwest::Client,
        credentials_arg: Option<String>,
        scope: &'static str,
        what: &str,
    ) -> Result<Self> {
        Self::resolve_with_metadata_base(client, credentials_arg, scope, what, None).await
    }

    pub(crate) async fn resolve_with_metadata_base(
        client: reqwest::Client,
        credentials_arg: Option<String>,
        scope: &'static str,
        what: &str,
        metadata_base_opt: Option<&str>,
    ) -> Result<Self> {
        let explicit = credentials_arg
            .filter(|s| !s.is_empty())
            .or_else(|| {
                std::env::var("GOOGLE_APPLICATION_CREDENTIALS")
                    .ok()
                    .filter(|s| !s.is_empty())
            });
        if let Some(raw_or_path) = explicit {
            let credentials_json = if raw_or_path.trim_start().starts_with('{') {
                raw_or_path
            } else {
                std::fs::read_to_string(&raw_or_path).map_err(|e| {
                    Error::InvalidInput(format!(
                        "can't read {what} credentials {raw_or_path}: {e}"
                    ))
                })?
            };
            let project_id = project_id_from_credentials(&credentials_json);
            let tok = fetch_access_token(&client, &credentials_json, scope).await?;
            return Ok(Self {
                client,
                source: GcpCredSource::ServiceAccount {
                    credentials_json: std::sync::Arc::new(credentials_json),
                    scope,
                },
                project_id,
                cached: std::sync::Arc::new(tokio::sync::Mutex::new(CachedGcpToken {
                    access_token: tok,
                    fetched_at: std::time::Instant::now(),
                    refresh_after: std::time::Duration::from_secs(55 * 60),
                })),
            });
        }

        let base_url = metadata_base_opt
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .unwrap_or_else(metadata_base_url);
        let (tok, refresh_after) = fetch_metadata_token(&client, &base_url, true)
            .await
            .map_err(|e| {
                Error::InvalidInput(format!(
                    "{what} needs Google Cloud credentials: add ?credentials=/path/key.json \
                     to the url, set GOOGLE_APPLICATION_CREDENTIALS, or run with an attached \
                     service account on Cloud Run / GCE ({e})"
                ))
            })?;
        let env_proj = ["GOOGLE_CLOUD_PROJECT", "GCLOUD_PROJECT", "GCP_PROJECT"]
            .into_iter()
            .find_map(|k| std::env::var(k).ok().filter(|s| !s.trim().is_empty()));
        let project_id = match env_proj {
            Some(p) => Some(p),
            None => fetch_metadata_project_id(&client, &base_url).await,
        };
        Ok(Self {
            client,
            source: GcpCredSource::MetadataServer { base_url },
            project_id,
            cached: std::sync::Arc::new(tokio::sync::Mutex::new(CachedGcpToken {
                access_token: tok,
                fetched_at: std::time::Instant::now(),
                refresh_after,
            })),
        })
    }

    pub(crate) fn project_id(&self) -> Option<&str> {
        self.project_id.as_deref()
    }

    pub(crate) async fn bearer(&self) -> Result<String> {
        let mut guard = self.cached.lock().await;
        if guard.fetched_at.elapsed() < guard.refresh_after {
            return Ok(guard.access_token.clone());
        }
        let (tok, refresh_after) = match &self.source {
            GcpCredSource::ServiceAccount {
                credentials_json,
                scope,
            } => (
                fetch_access_token(&self.client, credentials_json, scope).await?,
                std::time::Duration::from_secs(55 * 60),
            ),
            GcpCredSource::MetadataServer { base_url } => {
                fetch_metadata_token(&self.client, base_url, false).await?
            }
        };
        guard.access_token = tok.clone();
        guard.fetched_at = std::time::Instant::now();
        guard.refresh_after = refresh_after;
        Ok(tok)
    }

    #[cfg(test)]
    pub(crate) fn for_test(token: &str) -> Self {
        Self {
            client: reqwest::Client::new(),
            source: GcpCredSource::MetadataServer {
                base_url: "http://127.0.0.1:0".to_string(),
            },
            project_id: None,
            cached: std::sync::Arc::new(tokio::sync::Mutex::new(CachedGcpToken {
                access_token: token.to_string(),
                fetched_at: std::time::Instant::now(),
                refresh_after: std::time::Duration::from_secs(3600),
            })),
        }
    }
}

#[cfg(test)]
mod exchange_tests {
    /// P2: a server that accepts and never answers is a timeout, not a hang.
    #[test]
    fn a_silent_token_server_times_out() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = l.local_addr().unwrap().port();
            tokio::spawn(async move {
                let mut held = Vec::new();
                while let Ok((c, _)) = l.accept().await {
                    held.push(c);
                }
            });
            std::env::set_var("APITAP_HTTP_REQUEST_TIMEOUT", "1");
            let c = reqwest::Client::new();
            let r = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                super::exchange(&c, &format!("http://127.0.0.1:{port}/token"), "a"),
            )
            .await;
            std::env::remove_var("APITAP_HTTP_REQUEST_TIMEOUT");
            assert!(r.expect("the exchange must give up by itself").is_err());
        });
    }

    /// P2: the token is back-dated, and a 503 is retried; a 400 is not.
    #[test]
    fn the_token_exchange_retries_a_transient_failure() {
        assert_eq!(super::issued_at(1_000), 940);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let serve = |answers: Vec<&'static str>| async move {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = l.local_addr().unwrap().port();
                let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let h = hits.clone();
                tokio::spawn(async move {
                    for a in answers {
                        let (mut c, _) = l.accept().await.unwrap();
                        let mut b = [0u8; 4096];
                        let _ = c.read(&mut b).await;
                        h.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        let _ = c.write_all(a.as_bytes()).await;
                    }
                });
                (format!("http://127.0.0.1:{port}/token"), hits)
            };
            let ok = "HTTP/1.1 200 OK\r\nContent-Length: 20\r\nConnection: close\r\n\r\n{\"access_token\":\"t\"}";
            let busy = "HTTP/1.1 503 Busy\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let bad = "HTTP/1.1 400 Bad\r\nContent-Length: 13\r\nConnection: close\r\n\r\ninvalid_grant";
            let c = reqwest::Client::new();
            let (uri, hits) = serve(vec![busy, ok]).await;
            assert!(super::exchange(&c, &uri, "a").await.unwrap().contains("access_token"));
            assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
            let (uri, hits) = serve(vec![bad, ok]).await;
            assert!(super::exchange(&c, &uri, "a").await.unwrap_err().to_string().contains("invalid_grant"));
            assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 1, "a 400 is the answer");
        });
    }

    #[tokio::test]
    async fn metadata_server_adc_fetches_token_project_id_and_auto_refreshes_near_expiry() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let token_hits = Arc::new(AtomicUsize::new(0));
        let proj_hits = Arc::new(AtomicUsize::new(0));
        let token_hits_srv = token_hits.clone();
        let proj_hits_srv = proj_hits.clone();

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let th = token_hits_srv.clone();
                let ph = proj_hits_srv.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req_txt = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_txt.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("");
                    let has_flavor = req_txt.lines().any(|l| {
                        l.split_once(':').is_some_and(|(k, v)| {
                            k.eq_ignore_ascii_case("metadata-flavor") && v.trim() == "Google"
                        })
                    });
                    if !has_flavor {
                        let resp = "HTTP/1.1 403 Forbidden\r\nContent-Length: 14\r\nConnection: close\r\n\r\nmissing flavor";
                        let _ = sock.write_all(resp.as_bytes()).await;
                        return;
                    }
                    if path == "/computeMetadata/v1/instance/service-accounts/default/token" {
                        let c = th.fetch_add(1, Ordering::SeqCst) + 1;
                        let body = if c == 1 {
                            r#"{"access_token":"meta-tok-1","expires_in":120,"token_type":"Bearer"}"#
                        } else {
                            r#"{"access_token":"meta-tok-2","expires_in":3600,"token_type":"Bearer"}"#
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if path == "/computeMetadata/v1/project/project-id" {
                        ph.fetch_add(1, Ordering::SeqCst);
                        let body = "meta-gcp-proj";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nMetadata-Flavor: Google\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else {
                        let resp = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let base = format!("http://127.0.0.1:{port}");
        let client = reqwest::Client::new();
        let auth = super::GcpAuth::resolve_with_metadata_base(
            client,
            None,
            super::CLOUD_PLATFORM_SCOPE,
            "bigquery",
            Some(&base),
        )
        .await
        .unwrap();

        if std::env::var("GOOGLE_CLOUD_PROJECT").is_err()
            && std::env::var("GCLOUD_PROJECT").is_err()
            && std::env::var("GCP_PROJECT").is_err()
        {
            assert_eq!(auth.project_id(), Some("meta-gcp-proj"));
            assert_eq!(proj_hits.load(Ordering::SeqCst), 1);
        }

        // First token had expires_in=120 (<300s), so bearer() immediately refreshes to meta-tok-2.
        assert_eq!(auth.bearer().await.unwrap(), "meta-tok-2");
        // Second token has expires_in=3600 -> stays cached (0 extra HTTP calls).
        assert_eq!(auth.bearer().await.unwrap(), "meta-tok-2");
        assert_eq!(token_hits.load(Ordering::SeqCst), 2);

        // Inline JSON payload is accepted directly by read_credentials without a disk path.
        let inline = r#"{"client_email":"a@b.iam.gserviceaccount.com","private_key":"k","project_id":"p1"}"#;
        let got = super::read_credentials(Some(inline.to_string()), "bigquery").unwrap();
        assert_eq!(super::project_id_from_credentials(&got).as_deref(), Some("p1"));

        srv.abort();
    }
}
