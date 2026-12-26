//! GitHub PROJECT-DATA source: `github+api://owner/repo`.
//!
//! Where `github://` reads a repo's FILES, this source reads the project
//! itself — issues, pull requests, commits, stars, releases … — as TYPED
//! tables. Every entity ships a curated column set (the fields analysts
//! actually query: numbers as int8, flags as bool, times as timestamptz)
//! plus one `raw` jsonb column carrying the WHOLE API object, so nothing the
//! API returned is ever lost. Deterministic, declared schemas — no inference.
//!
//! Incremental: entities whose API supports `?since=` (issues, issue_comments,
//! commits) work with `mode="append"`/`"merge"` on their update cursor — the
//! watermark lives in `_apitap_state` at the destination like every other
//! route. Entities without a server-side filter refuse incremental loudly.
//!
//! Paging is the REST list protocol (100/page, Link header). `GITHUB_TOKEN`
//! (or `GH_TOKEN`) lifts the API rate limit 60/h → 5,000/h and serves private
//! repos; the token rides only in the Authorization header.

use crate::error::{Error, Result};
use crate::pipe::{Pipe, PipeBody, Pipes, Rows, Spans};
use crate::plan::{ColumnPlan, Delivered, Delta, Lane, LaneCol, TablePlan, WireFormat};
use crate::sink::Loader;
use crate::source::Source;
use crate::wire::mytsv::tsv_escape;
use crate::wire::pgcopy as pgc;
use crate::wire::rowbinary::{rb_type, Transcoder};
use serde_json::Value;

const API: &str = "https://api.github.com";

/// The API root: `APITAP_GITHUB_API` (GitHub Enterprise Server's
/// `https://<host>/api/v3`, or a test server), else api.github.com. Link
/// headers are followed only on this root's host and scheme.
fn api_base() -> String {
    std::env::var("APITAP_GITHUB_API")
        .ok()
        .map(|v| v.trim().trim_end_matches('/').to_string())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| API.to_string())
}
const PER_PAGE: u32 = 100;

/* ------------------------------------------------------------------ entity spec */

/// How one column's value is pulled out of the API object.
#[derive(Clone, Copy)]
enum Ex {
    /// Integer at this JSON path.
    I64(&'static [&'static str]),
    /// String at this JSON path.
    Txt(&'static [&'static str]),
    /// RFC-3339 timestamp at this JSON path.
    Ts(&'static [&'static str]),
    /// Boolean at this JSON path.
    Bool(&'static [&'static str]),
    /// A JSON subtree (arrays like labels) — lands as jsonb text.
    Json(&'static [&'static str]),
    /// The whole API object, verbatim.
    Raw,
    /// Trailing integer of a URL string (issue_comments → issue number).
    TailNum(&'static [&'static str]),
}

struct Col {
    name: &'static str,
    udt: &'static str,
    ex: Ex,
    pk: bool,
    /// Bounded DDL spelling (PG `format_type` vocabulary, e.g. `character
    /// varying(64)`) for text columns whose values have a known cap. The MySQL
    /// sink derives an indexable VARCHAR(n) from it — without a bound a text
    /// PK maps to LONGTEXT, which MySQL refuses to index. Same-engine sinks
    /// never mirror it (the plan's engine is `github+api`).
    native: Option<&'static str>,
}

const fn c(name: &'static str, udt: &'static str, ex: Ex) -> Col {
    Col {
        name,
        udt,
        ex,
        pk: false,
        native: None,
    }
}
const fn pk(name: &'static str, udt: &'static str, ex: Ex) -> Col {
    Col {
        name,
        udt,
        ex,
        pk: true,
        native: None,
    }
}
const fn pk_bounded(name: &'static str, udt: &'static str, ex: Ex, native: &'static str) -> Col {
    Col {
        name,
        udt,
        ex,
        pk: true,
        native: Some(native),
    }
}

struct Entity {
    name: &'static str,
    /// Path under /repos/{owner}/{repo}/.
    path: &'static str,
    /// Extra fixed query params.
    query: &'static [(&'static str, &'static str)],
    /// Response is `{ wrap: [...] }` instead of a bare array (workflow_runs).
    wrap: Option<&'static str>,
    /// Non-default Accept header (stargazers need star+json for starred_at).
    accept: Option<&'static str>,
    /// The API supports `?since=` server-side → incremental works.
    since: bool,
    /// Cursor column for incremental (documented; passed via cursor=).
    cursor: Option<&'static str>,
    /// The /issues endpoint interleaves PRs — drop objects carrying this key.
    drop_if_key: Option<&'static str>,
    cols: &'static [Col],
}

const ENTITIES: &[Entity] = &[
    Entity {
        name: "issues",
        path: "issues",
        query: &[("state", "all"), ("sort", "updated"), ("direction", "asc")],
        wrap: None,
        accept: None,
        since: true,
        cursor: Some("updated_at"),
        drop_if_key: Some("pull_request"),
        cols: &[
            pk("id", "int8", Ex::I64(&["id"])),
            c("number", "int8", Ex::I64(&["number"])),
            c("title", "text", Ex::Txt(&["title"])),
            c("state", "text", Ex::Txt(&["state"])),
            c("author", "text", Ex::Txt(&["user", "login"])),
            c("labels", "jsonb", Ex::Json(&["labels"])),
            c("comments", "int8", Ex::I64(&["comments"])),
            c("created_at", "timestamptz", Ex::Ts(&["created_at"])),
            c("updated_at", "timestamptz", Ex::Ts(&["updated_at"])),
            c("closed_at", "timestamptz", Ex::Ts(&["closed_at"])),
            c("body", "text", Ex::Txt(&["body"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "pull_requests",
        path: "pulls",
        query: &[("state", "all"), ("sort", "updated"), ("direction", "asc")],
        wrap: None,
        accept: None,
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk("id", "int8", Ex::I64(&["id"])),
            c("number", "int8", Ex::I64(&["number"])),
            c("title", "text", Ex::Txt(&["title"])),
            c("state", "text", Ex::Txt(&["state"])),
            c("author", "text", Ex::Txt(&["user", "login"])),
            c("base_ref", "text", Ex::Txt(&["base", "ref"])),
            c("head_ref", "text", Ex::Txt(&["head", "ref"])),
            c("draft", "bool", Ex::Bool(&["draft"])),
            c("created_at", "timestamptz", Ex::Ts(&["created_at"])),
            c("updated_at", "timestamptz", Ex::Ts(&["updated_at"])),
            c("merged_at", "timestamptz", Ex::Ts(&["merged_at"])),
            c("closed_at", "timestamptz", Ex::Ts(&["closed_at"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "commits",
        path: "commits",
        query: &[],
        wrap: None,
        accept: None,
        since: true,
        // NO cursor: committer dates are client-set and non-monotonic, so an
        // incremental watermark over them never loads a merged branch whose
        // commits predate it and a single commit dated 2099 freezes the table
        // (0 rows forever, no error). Replace-only until the lookback-and-
        // merge-on-sha crawl exists (review round 2 R2-11).
        cursor: None,
        drop_if_key: None,
        cols: &[
            // 40 hex today; 64 covers SHA-256 object format.
            pk_bounded("sha", "text", Ex::Txt(&["sha"]), "character varying(64)"),
            c(
                "author_name",
                "text",
                Ex::Txt(&["commit", "author", "name"]),
            ),
            c("author_login", "text", Ex::Txt(&["author", "login"])),
            c("message", "text", Ex::Txt(&["commit", "message"])),
            c(
                "authored_at",
                "timestamptz",
                Ex::Ts(&["commit", "author", "date"]),
            ),
            c(
                "committed_at",
                "timestamptz",
                Ex::Ts(&["commit", "committer", "date"]),
            ),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "stargazers",
        path: "stargazers",
        query: &[],
        wrap: None,
        accept: Some("application/vnd.github.star+json"),
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk("user_id", "int8", Ex::I64(&["user", "id"])),
            c("user_login", "text", Ex::Txt(&["user", "login"])),
            c("starred_at", "timestamptz", Ex::Ts(&["starred_at"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "releases",
        path: "releases",
        query: &[],
        wrap: None,
        accept: None,
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk("id", "int8", Ex::I64(&["id"])),
            c("tag_name", "text", Ex::Txt(&["tag_name"])),
            c("name", "text", Ex::Txt(&["name"])),
            c("author", "text", Ex::Txt(&["author", "login"])),
            c("draft", "bool", Ex::Bool(&["draft"])),
            c("prerelease", "bool", Ex::Bool(&["prerelease"])),
            c("created_at", "timestamptz", Ex::Ts(&["created_at"])),
            c("published_at", "timestamptz", Ex::Ts(&["published_at"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "issue_comments",
        path: "issues/comments",
        query: &[("sort", "updated"), ("direction", "asc")],
        wrap: None,
        accept: None,
        since: true,
        cursor: Some("updated_at"),
        drop_if_key: None,
        cols: &[
            pk("id", "int8", Ex::I64(&["id"])),
            c("issue_number", "int8", Ex::TailNum(&["issue_url"])),
            c("issue_url", "text", Ex::Txt(&["issue_url"])),
            c("author", "text", Ex::Txt(&["user", "login"])),
            c("created_at", "timestamptz", Ex::Ts(&["created_at"])),
            c("updated_at", "timestamptz", Ex::Ts(&["updated_at"])),
            c("body", "text", Ex::Txt(&["body"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "workflow_runs",
        path: "actions/runs",
        query: &[],
        wrap: Some("workflow_runs"),
        accept: None,
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk("id", "int8", Ex::I64(&["id"])),
            c("name", "text", Ex::Txt(&["name"])),
            c("event", "text", Ex::Txt(&["event"])),
            c("status", "text", Ex::Txt(&["status"])),
            c("conclusion", "text", Ex::Txt(&["conclusion"])),
            c("branch", "text", Ex::Txt(&["head_branch"])),
            c("sha", "text", Ex::Txt(&["head_sha"])),
            c("created_at", "timestamptz", Ex::Ts(&["created_at"])),
            c("updated_at", "timestamptz", Ex::Ts(&["updated_at"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "branches",
        path: "branches",
        query: &[],
        wrap: None,
        accept: None,
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk_bounded("name", "text", Ex::Txt(&["name"]), "character varying(255)"),
            c("sha", "text", Ex::Txt(&["commit", "sha"])),
            c("protected", "bool", Ex::Bool(&["protected"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "tags",
        path: "tags",
        query: &[],
        wrap: None,
        accept: None,
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk_bounded("name", "text", Ex::Txt(&["name"]), "character varying(255)"),
            c("sha", "text", Ex::Txt(&["commit", "sha"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
    Entity {
        name: "labels",
        path: "labels",
        query: &[],
        wrap: None,
        accept: None,
        since: false,
        cursor: None,
        drop_if_key: None,
        cols: &[
            pk("id", "int8", Ex::I64(&["id"])),
            c("name", "text", Ex::Txt(&["name"])),
            c("color", "text", Ex::Txt(&["color"])),
            c("description", "text", Ex::Txt(&["description"])),
            c("is_default", "bool", Ex::Bool(&["default"])),
            c("raw", "jsonb", Ex::Raw),
        ],
    },
];

fn entity(name: &str) -> Result<&'static Entity> {
    ENTITIES.iter().find(|e| e.name == name).ok_or_else(|| {
        Error::InvalidInput(format!(
            "unknown github+api table '{name}' (tables: {})",
            ENTITIES
                .iter()
                .map(|e| e.name)
                .collect::<Vec<_>>()
                .join(", ")
        ))
    })
}

/* ------------------------------------------------------------------ values */

fn walk<'a>(v: &'a Value, path: &[&str]) -> &'a Value {
    let mut cur = v;
    for p in path {
        cur = &cur[*p];
    }
    cur
}

/// RFC-3339 → microseconds since the Unix epoch.
fn ts_micros(s: &str) -> Result<i64> {
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|t| t.timestamp_micros())
        .map_err(|e| Error::Transfer(format!("github+api timestamp '{s}': {e}")))
}

/// The destination's watermark (a SQL literal — possibly quoted, PG
/// `2026-01-01 00:00:00+00` or CH `2026-01-01 00:00:00` flavored) → RFC-3339
/// for the `?since=` parameter, plus microseconds for boundary filtering.
fn watermark_parts(literal: &str) -> Result<(String, i64)> {
    let s = literal.trim().trim_matches('\'').trim();
    let mut iso = s.replace(' ', "T");
    if iso.ends_with("+00") {
        iso = format!("{}Z", &iso[..iso.len() - 3]);
    } else if !(iso.ends_with('Z') || iso.contains('+')) {
        // No offset at all (ClickHouse DateTime text) — the engine stores UTC.
        iso.push('Z');
    }
    let micros = ts_micros(&iso)?;
    // Re-render CANONICAL UTC for the query string: an offset like +07:00
    // would leak a literal '+' into the URL (decoded as a space server-side).
    let canonical = chrono::DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| Error::Transfer(format!("watermark out of range: {literal}")))?
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string();
    Ok((canonical, micros))
}

/* ------------------------------------------------------------------ source */

pub(crate) struct GithubApiSource {
    client: reqwest::Client,
    owner: String,
    repo: String,
    token: Option<String>,
    /// Repo metadata (star/issue counts) — one fetch per run, for LPT estimates.
    meta: tokio::sync::OnceCell<Value>,
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

impl GithubApiSource {
    pub(crate) async fn connect(url: &str) -> Result<Self> {
        let u =
            reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("github url", url, e))?;
        let owner = u
            .host_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::InvalidInput(
                    "github+api url needs owner and repo: github+api://<owner>/<repo>".into(),
                )
            })?
            .to_string();
        let repo = u.path().trim_matches('/').to_string();
        if repo.is_empty() || repo.contains('/') {
            return Err(Error::InvalidInput(
                "github+api url needs exactly owner/repo: github+api://<owner>/<repo>".into(),
            ));
        }
        // The same GitHub-name check `github://` applies: an encoded `/` or a
        // `..` reached other api.github.com paths with the user's token (P2).
        crate::source::github::check_name("owner", &owner)?;
        crate::source::github::check_name("repo", &repo)?;
        if let Some((k, _)) = u.query_pairs().next() {
            return Err(Error::InvalidInput(format!(
                "unknown github+api url parameter '{k}' (auth goes in the GITHUB_TOKEN \
                 env var, never the url)"
            )));
        }
        Ok(Self {
            client: crate::http::client_follow(),
            owner,
            repo,
            token: env_nonempty("GITHUB_TOKEN").or_else(|| env_nonempty("GH_TOKEN")),
            meta: tokio::sync::OnceCell::new(),
        })
    }

    async fn send(
        &self,
        url: String,
        accept: Option<&str>,
        what: &str,
    ) -> Result<reqwest::Response> {
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let mut r = self
                .client
                .get(&url)
                .header("user-agent", "apitap")
                .header("accept", accept.unwrap_or("application/vnd.github+json"))
                .timeout(crate::http::control_timeout());
            if let Some(t) = &self.token {
                r = r.bearer_auth(t);
            }
            match r.send().await {
                Ok(resp) if resp.status().is_server_error() && attempt < 3 => {
                    tokio::time::sleep(std::time::Duration::from_millis(500 * attempt as u64))
                        .await;
                }
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(resp);
                    }
                    // Secondary rate limits clear in well under a minute and
                    // GitHub says clients MUST honor Retry-After — wait when the
                    // wait is short instead of aborting a half-streamed table.
                    if matches!(status.as_u16(), 403 | 429) && attempt < 3 {
                        let wait = resp
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<u64>().ok())
                            .or_else(|| {
                                resp.headers()
                                    .get("x-ratelimit-reset")
                                    .and_then(|v| v.to_str().ok())
                                    .and_then(|v| v.parse::<u64>().ok())
                                    .map(|reset| {
                                        reset.saturating_sub(
                                            std::time::SystemTime::now()
                                                .duration_since(std::time::UNIX_EPOCH)
                                                .map(|d| d.as_secs())
                                                .unwrap_or(0),
                                        )
                                    })
                            });
                        if let Some(w) = wait {
                            if w <= 120 {
                                tokio::time::sleep(std::time::Duration::from_secs(w.max(1))).await;
                                continue;
                            }
                        }
                    }
                    let hint = match (status.as_u16(), self.token.is_some()) {
                        (401, false) => {
                            " (this endpoint requires auth — set GITHUB_TOKEN; \
                             stargazers' starred_at media type is auth-only)"
                        }
                        (404, false) => " (a private repo needs GITHUB_TOKEN)",
                        (403 | 429, false) => {
                            " (rate limited? set GITHUB_TOKEN to lift 60/h → 5,000/h)"
                        }
                        (403 | 429, true) => " (rate limited — authenticated limits reset hourly)",
                        _ => "",
                    };
                    let body = resp.text().await.unwrap_or_default();
                    return Err(Error::Transfer(format!(
                        "github+api {what} ({status}){hint}: {}",
                        body.chars().take(300).collect::<String>().trim()
                    )));
                }
                Err(_) if attempt < 3 => {
                    tokio::time::sleep(std::time::Duration::from_millis(500 * attempt as u64))
                        .await;
                }
                Err(e) => {
                    return Err(Error::Transfer(format!(
                        "github+api {what}: {}",
                        crate::http::why(e)
                    )))
                }
            }
        }
    }

    async fn meta(&self) -> Result<&Value> {
        self.meta
            .get_or_try_init(|| async {
                self.send(
                    format!("{}/repos/{}/{}", api_base(), self.owner, self.repo),
                    None,
                    "repo lookup",
                )
                .await?
                .json()
                .await
                .map_err(|e| Error::Transfer(format!("github+api repo response: {e}")))
            })
            .await
    }

    /// `stable`: page by creation instead of by update (D28). An item updated
    /// mid-crawl moves to the end of the updated order, and page-number
    /// paging then skips the row it displaced and reads the moved one twice;
    /// the created order does not move.
    fn first_page_url(&self, e: &Entity, since: Option<&str>, stable: bool) -> String {
        let mut url = format!(
            "{}/repos/{}/{}/{}?per_page={PER_PAGE}",
            api_base(),
            self.owner,
            self.repo,
            e.path
        );
        for (k, v) in e.query {
            let v = if stable && *k == "sort" && *v == "updated" {
                "created"
            } else {
                v
            };
            url.push_str(&format!("&{k}={v}"));
        }
        if let Some(s) = since {
            url.push_str(&format!("&since={s}"));
        }
        url
    }
}

/// The `rel="next"` URL out of a Link header. GitHub's large datasets REQUIRE
/// this (the URL carries an `after=` cursor; a manufactured `page=11` answers
/// HTTP 422) — and cursor pagination also anchors the crawl position, so items
/// updated mid-crawl can't shift rows across page boundaries.
/// Pages one entity may take: `APITAP_GITHUB_MAX_PAGES`, default 100 000
/// (10 M items at 100 a page).
fn max_pages() -> u64 {
    std::env::var("APITAP_GITHUB_MAX_PAGES")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(100_000)
}

/// The URL to fetch after page `pages`, or `None` at the end. The loop
/// followed rel="next" without bound: a proxy or API that kept minting a
/// next link (or the same one) looped and accumulated forever (P2).
fn next_page(
    entity: &str,
    cur: &str,
    next: Option<String>,
    empty: bool,
    pages: u64,
    cap: u64,
) -> Result<Option<String>> {
    let Some(n) = next.filter(|_| !empty) else {
        return Ok(None);
    };
    if n == cur {
        return Err(Error::Transfer(format!(
            "github+api {entity}: the next page link points at the page just read ({cur})"
        )));
    }
    if pages >= cap {
        return Err(Error::Transfer(format!(
            "github+api {entity}: still paging after {pages} pages (APITAP_GITHUB_MAX_PAGES); \
             refusing to follow the API without end"
        )));
    }
    Ok(Some(n))
}

fn link_next(link: &str) -> Option<String> {
    link.split(',').find_map(|part| {
        let (url, rest) = part.split_once(';')?;
        if !rest.contains("rel=\"next\"") {
            return None;
        }
        let url = url.trim().trim_start_matches('<').trim_end_matches('>');
        // This URL comes out of a RESPONSE HEADER, and the next request to it
        // carries the user's GitHub token. A Link header naming another host
        // — a compromised or self-hosted endpoint, a proxy rewriting
        // responses — would hand that token to whoever answers there. The
        // header is followed only while it stays on the API host it was
        // addressed to.
        let next = reqwest::Url::parse(url).ok()?;
        let api = reqwest::Url::parse(&api_base()).ok()?;
        if next.host_str()? != api.host_str()? {
            return None;
        }
        // …and the SCHEME, which the host check alone does not cover. A
        // rewriting proxy answering with `http://api.github.com/...` passes on
        // hostname and would put `Authorization: Bearer <token>` on the wire
        // in cleartext before GitHub's redirect to https could save it.
        if next.scheme() != api.scheme() {
            return None;
        }
        Some(url.to_string())
    })
}

/// Postgres can't store U+0000 in text/jsonb (binary COPY aborts the whole
/// load) — strip it; GitHub bodies are user-controlled bytes.
fn strip_nul(s: &str) -> std::borrow::Cow<'_, str> {
    if s.contains('\u{0}') {
        std::borrow::Cow::Owned(s.replace('\u{0}', ""))
    } else {
        std::borrow::Cow::Borrowed(s)
    }
}

fn strip_json_nul(s: String) -> String {
    // serde_json renders U+0000 as the escape \u0000 — remove it before the
    // jsonb field for the same Postgres reason. Escape by escape, not by
    // substring: a body holding the TEXT `\u0000` serializes as `\\u0000`,
    // and a plain replace matched from its second backslash, leaving `\`
    // to escape the closing quote — invalid JSON, or the wrong text (D27).
    if !s.contains("\\u0000") {
        return s;
    }
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'\\' && i + 1 < b.len() {
            if b[i + 1..].starts_with(b"u0000") {
                i += 6;
            } else {
                out.extend_from_slice(&b[i..i + 2]);
                i += 2;
            }
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    // Only ASCII escapes were removed, so the bytes are still UTF-8.
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

/// True when this column's extraction would come up NULL for the object.
fn extract_is_null(item: &Value, col: &Col) -> bool {
    match col.ex {
        Ex::Raw => false,
        Ex::I64(p) => walk(item, p).as_i64().is_none(),
        Ex::Txt(p) => walk(item, p).as_str().is_none(),
        Ex::Bool(p) => walk(item, p).as_bool().is_none(),
        Ex::Ts(p) => walk(item, p).as_str().is_none(),
        Ex::Json(p) => walk(item, p).is_null(),
        Ex::TailNum(p) => walk(item, p)
            .as_str()
            .and_then(|u| u.rsplit('/').next())
            .and_then(|t| t.parse::<i64>().ok())
            .is_none(),
    }
}

/// Render micros-since-Unix-epoch as MySQL DATETIME(6) text (sessions run UTC).
fn mysql_datetime(micros: i64) -> Result<String> {
    chrono::DateTime::from_timestamp_micros(micros)
        .map(|t| t.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
        .ok_or_else(|| Error::Transfer(format!("timestamp out of range: {micros}")))
}

/// Encode one API object as a MySQL LOAD DATA text row (\t fields, \N NULLs,
/// [`crate::wire::mytsv`] escapes). An empty string stays '' — distinct from
/// NULL, unlike the all-text sources.
fn encode_row_tsv(e: &Entity, proj: &[usize], item: &Value, out: &mut Vec<u8>) -> Result<()> {
    let mut itoa = itoa::Buffer::new();
    for (i, col) in proj.iter().map(|&c| &e.cols[c]).enumerate() {
        if i > 0 {
            out.push(b'\t');
        }
        // A missing KEY value must never reach the sink: the MySQL loader runs
        // non-strict, where \N into the NOT NULL pk coerces to 0/'' with only
        // a warning — a silently wrong key row.
        if col.pk && extract_is_null(item, col) {
            return Err(Error::Transfer(format!(
                "github+api {}: object missing its key field '{}' — refusing to \
                 load a coerced key",
                e.name, col.name
            )));
        }
        match col.ex {
            Ex::Raw => tsv_escape(strip_json_nul(item.to_string()).as_bytes(), out),
            Ex::I64(p) => match walk(item, p).as_i64() {
                Some(v) => out.extend_from_slice(itoa.format(v).as_bytes()),
                None => out.extend_from_slice(b"\\N"),
            },
            Ex::Txt(p) => match walk(item, p).as_str() {
                Some(v) => tsv_escape(v.as_bytes(), out),
                None => out.extend_from_slice(b"\\N"),
            },
            Ex::Bool(p) => match walk(item, p).as_bool() {
                Some(v) => out.push(if v { b'1' } else { b'0' }),
                None => out.extend_from_slice(b"\\N"),
            },
            Ex::Ts(p) => match walk(item, p).as_str() {
                Some(v) => out.extend_from_slice(mysql_datetime(ts_micros(v)?)?.as_bytes()),
                None => out.extend_from_slice(b"\\N"),
            },
            Ex::Json(p) => {
                let v = walk(item, p);
                if v.is_null() {
                    out.extend_from_slice(b"\\N");
                } else {
                    tsv_escape(strip_json_nul(v.to_string()).as_bytes(), out);
                }
            }
            Ex::TailNum(p) => {
                match walk(item, p)
                    .as_str()
                    .and_then(|u| u.rsplit('/').next())
                    .and_then(|t| t.parse::<i64>().ok())
                {
                    Some(v) => out.extend_from_slice(itoa.format(v).as_bytes()),
                    None => out.extend_from_slice(b"\\N"),
                }
            }
        }
    }
    out.push(b'\n');
    Ok(())
}

/// Encode one API object as a PgCopyBinary tuple.
fn encode_row(e: &Entity, proj: &[usize], item: &Value, out: &mut Vec<u8>) -> Result<()> {
    pgc::tuple_start(proj.len(), out);
    for col in proj.iter().map(|&c| &e.cols[c]) {
        match col.ex {
            Ex::Raw => pgc::jsonb_field(strip_json_nul(item.to_string()).as_bytes(), out),
            Ex::I64(p) => match walk(item, p).as_i64() {
                Some(v) => pgc::field(&v.to_be_bytes(), out),
                None => pgc::null_field(out),
            },
            Ex::Txt(p) => match walk(item, p).as_str() {
                Some(v) => pgc::field(strip_nul(v).as_bytes(), out),
                None => pgc::null_field(out),
            },
            Ex::Bool(p) => match walk(item, p).as_bool() {
                Some(v) => pgc::field(&[v as u8], out),
                None => pgc::null_field(out),
            },
            Ex::Ts(p) => match walk(item, p).as_str() {
                Some(v) => pgc::field(&(ts_micros(v)? - pgc::PG_EPOCH_MICROS).to_be_bytes(), out),
                None => pgc::null_field(out),
            },
            Ex::TailNum(p) => {
                let n = walk(item, p)
                    .as_str()
                    .and_then(|u| u.rsplit('/').next())
                    .and_then(|t| t.parse::<i64>().ok());
                match n {
                    Some(v) => pgc::field(&v.to_be_bytes(), out),
                    None => pgc::null_field(out),
                }
            }
            Ex::Json(p) => {
                let v = walk(item, p);
                if v.is_null() {
                    pgc::null_field(out);
                } else {
                    pgc::jsonb_field(strip_json_nul(v.to_string()).as_bytes(), out);
                }
            }
        }
    }
    Ok(())
}

impl Source for GithubApiSource {
    fn cursor_quoted(&self, udt: &str) -> Result<bool> {
        match udt {
            "timestamptz" => Ok(true),
            "int8" => Ok(false),
            other => Err(Error::InvalidInput(format!(
                "github+api: '{other}' can't be an incremental cursor — use the \
                 entity's update timestamp (issues/issue_comments: updated_at, \
                 commits: committed_at)"
            ))),
        }
    }

    async fn probe(&self, table: &str) -> Result<TablePlan> {
        let e = entity(table)?;
        Ok(TablePlan {
            engine: "github+api",
            cols: e
                .cols
                .iter()
                .map(|col| ColumnPlan {
                    name: col.name.to_string(),
                    nullable: true,
                    int_pk: false,
                    native_ddl: col.native.map(str::to_string),
                    udt: col.udt.into(),
                    precision: None,
                    scale: None,
                    base: None,
                })
                .collect(),
            cursor: None,
            pk_cols: e
                .cols
                .iter()
                .filter(|c| c.pk)
                .map(|c| c.name.to_string())
                .collect(),
            cursor_col: None,
            pg_rel: None,
        })
    }

    async fn catalog(
        &self,
        _schema: Option<&str>,
        tables: Option<&[String]>,
    ) -> Result<Vec<(String, i64)>> {
        let meta = self.meta().await?;
        let est = |name: &str| -> i64 {
            match name {
                "issues" => meta["open_issues_count"].as_i64().unwrap_or(-1),
                "stargazers" => meta["stargazers_count"].as_i64().unwrap_or(-1),
                _ => -1,
            }
        };
        match tables {
            Some(ts) => ts
                .iter()
                .map(|t| entity(t).map(|e| (e.name.to_string(), est(e.name))))
                .collect(),
            None => Ok(ENTITIES
                .iter()
                .map(|e| (e.name.to_string(), est(e.name)))
                .collect()),
        }
    }

    fn can_produce(&self, _plan: &TablePlan, format: WireFormat) -> bool {
        // Typed delivery: native PgCopyBinary, RowBinary via the same
        // transcoder the Postgres source uses, and the MySQL text dialect for
        // LOAD DATA (values rendered as text; the Postgres text dialect is
        // never produced).
        matches!(
            format,
            WireFormat::PgCopyBinary | WireFormat::RowBinary | WireFormat::MyTsv
        )
    }

    fn plan_lane(&self, plan: &TablePlan, format: WireFormat) -> Lane {
        Lane {
            format,
            raw_frames: false,
            push_where: None,
            cols: plan
                .cols
                .iter()
                .map(|c| LaneCol {
                    delivered: match c.udt.as_str() {
                        "int8" => Delivered::Int {
                            bytes: 8,
                            unsigned: false,
                        },
                        "bool" => Delivered::Bool,
                        "timestamptz" => Delivered::DateTime { utc: true },
                        "jsonb" => Delivered::Json,
                        _ => Delivered::Text,
                    },
                    select: c.name.clone(),
                })
                .collect(),
        }
    }

    async fn span_stmts(
        &self,
        table: &str,
        _plan: &TablePlan,
        _lane: &Lane,
        _want: usize,
        delta: Option<&Delta>,
    ) -> Result<Vec<String>> {
        let e = entity(table)?;
        let stmt = match delta {
            None => serde_json::json!({ "entity": e.name }),
            Some(d) => {
                if !e.since {
                    return Err(Error::InvalidInput(format!(
                        "github+api '{}' can't sync incrementally — its API has no \
                         server-side since filter; use mode='replace' (incremental \
                         entities: issues, issue_comments, commits)",
                        e.name
                    )));
                }
                // The API's since= filters on the ENTITY'S update clock — a
                // different cursor would filter one column and watermark
                // another, silently wrong. Enforce the pairing.
                if e.cursor != Some(d.col.as_str()) {
                    return Err(Error::InvalidInput(format!(
                        "github+api '{}' syncs incrementally on {} — pass cursor=\"{}\"",
                        e.name,
                        e.cursor.unwrap_or("?"),
                        e.cursor.unwrap_or("?"),
                    )));
                }
                let (iso, micros) = watermark_parts(&d.literal)?;
                serde_json::json!({
                    "entity": e.name,
                    "since": iso,
                    "wm_micros": micros,
                    "cursor": d.col,
                    "strict": d.op == ">",
                })
            }
        };
        Ok(vec![stmt.to_string()])
    }

    async fn run_workers<L: Loader>(
        &self,
        plan: &TablePlan,
        lane: &Lane,
        stmts: Vec<String>,
        pipes: Pipes<L>,
        chunk: usize,
    ) -> Result<u64> {
        pipes
            .run_inline(
                stmts,
                GhApiBody {
                    src: self,
                    plan,
                    lane,
                    chunk,
                },
            )
            .await
    }
}

/// One single-stream worker: the REST lists are cursor-paged, not splittable.
/// The pipe is borrowed, never owned — the engine finishes or aborts it.
struct GhApiBody<'a> {
    src: &'a GithubApiSource,
    plan: &'a TablePlan,
    lane: &'a Lane,
    chunk: usize,
}

impl<L: Loader> PipeBody<L> for GhApiBody<'_> {
    async fn run(self, pipe: &mut Pipe<L>, spans: Spans) -> Result<Rows> {
        let stmt: Value = serde_json::from_str(&spans.next()?.expect("one span statement"))
            .map_err(|e| Error::Transfer(format!("github+api span stmt: {e}")))?;
        let e = entity(stmt["entity"].as_str().unwrap_or_default())?;
        let since = stmt["since"].as_str().map(str::to_string);
        let wm_micros = stmt["wm_micros"].as_i64();
        let strict = stmt["strict"].as_bool().unwrap_or(true);
        let cursor_col = stmt["cursor"].as_str().map(str::to_string);
        let cursor_path: Option<&'static [&'static str]> = cursor_col.as_deref().and_then(|cc| {
            e.cols
                .iter()
                .find(|c| c.name == cc)
                .and_then(|c| match c.ex {
                    Ex::Ts(p) => Some(p),
                    _ => None,
                })
        });

        // RowBinary lane: run the pgcopy stream through the same transcoder the
        // Postgres source uses — one encoder, every destination.
        let tsv_lane = self.lane.format == WireFormat::MyTsv;
        // The lane's columns, in its order: a read() that projects (apitap.sql
        // reads three of twelve) gets exactly those, where every row used to
        // carry the whole entity and the reader refused the tuple.
        let proj: Vec<usize> = self
            .lane
            .cols
            .iter()
            .map(|lc| {
                e.cols.iter().position(|c| c.name == lc.select).ok_or_else(|| {
                    Error::InvalidInput(format!("github+api {}: no column {}", e.name, lc.select))
                })
            })
            .collect::<Result<_>>()?;
        let mut xcode = match self.lane.format {
            WireFormat::PgCopyBinary | WireFormat::MyTsv => None,
            WireFormat::RowBinary => {
                // Nullability comes from the ADJUSTED plan — the ClickHouse
                // sink flips the cursor/order-by column non-Nullable and its
                // DDL and this wire framing must agree (the flag byte would
                // frame-shift a non-Nullable column). Same contract as the
                // Postgres source.
                let cols = self
                    .plan
                    .cols
                    .iter()
                    .map(|c| {
                        rb_type(&c.udt, None, None)
                            .map(|t| (t, c.nullable))
                            .ok_or_else(|| {
                                Error::Transfer(format!(
                                    "github+api: no RowBinary type for {}",
                                    c.udt
                                ))
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                Some(Transcoder::new(cols))
            }
            WireFormat::TabSeparated => {
                return Err(Error::Transfer(
                    "github+api never negotiates the PG text dialect".into(),
                ))
            }
        };

        let mut pg: Vec<u8> = Vec::with_capacity(self.chunk + 64 * 1024);
        if !tsv_lane {
            pgc::header(&mut pg);
        }
        let mut out: Vec<u8> = Vec::with_capacity(self.chunk + 64 * 1024);
        let mut rows: u64 = 0;
        // An incremental crawl (a cursor is tracked) pages by keyset (D28):
        // each request asks `since=` the newest `updated_at` read so far, so
        // an item updated mid-crawl leaves the part still to be read instead
        // of shifting it. Items updated after the crawl began are left to the
        // next run: the watermark then never passes a change this run did not
        // read. A full crawl pages in creation order, which does not move.
        let keyset = e.since && cursor_path.is_some() && e.query.contains(&("sort", "updated"));
        let mut url = match (&since, keyset) {
            (Some(s), true) => self.src.first_page_url(e, Some(s), false),
            (None, true) => self
                .src
                .first_page_url(e, Some("1970-01-01T00:00:00Z"), false),
            (s, false) => self.src.first_page_url(e, s.as_deref(), true),
        };
        let mut pages = 0u64;
        // Keyset state: the newest `updated_at` read, the ids read AT it (the
        // next `since=` is inclusive and returns them again), and the crawl's
        // start by the server's clock.
        let mut ks_ts: Option<i64> = None;
        let mut ks_ts_str = String::new();
        let mut ks_ids: std::collections::HashSet<i64> = Default::default();
        let mut t0: Option<i64> = None;
        loop {
            pages += 1;
            let resp = self.src.send(url.clone(), e.accept, e.name).await?;
            if keyset && t0.is_none() {
                t0 = resp
                    .headers()
                    .get("date")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| chrono::DateTime::parse_from_rfc2822(v).ok())
                    .map(|d| d.timestamp_micros());
            }
            let next = resp
                .headers()
                .get("link")
                .and_then(|v| v.to_str().ok())
                .and_then(link_next);
            let body: Value = resp
                .json()
                .await
                .map_err(|err| Error::Transfer(format!("github+api {}: {err}", e.name)))?;
            let items = match e.wrap {
                Some(k) => body[k].as_array().cloned().unwrap_or_default(),
                None => body.as_array().cloned().unwrap_or_default(),
            };
            let page_from = ks_ts;
            let mut past_t0 = false;
            for item in &items {
                if keyset {
                    let ts_str = item["updated_at"].as_str().unwrap_or_default();
                    let ts = ts_micros(ts_str)?;
                    // `Date` is whole seconds: an update in the crawl's first
                    // second may follow its start, so that second is deferred.
                    if t0.is_some_and(|t| ts >= t) {
                        past_t0 = true;
                        break;
                    }
                    let id = item["id"].as_i64().unwrap_or(i64::MIN);
                    if Some(ts) == ks_ts {
                        if !ks_ids.insert(id) {
                            continue;
                        }
                    } else if ks_ts.map_or(true, |k| ts > k) {
                        ks_ts = Some(ts);
                        ks_ts_str = ts_str.to_string();
                        ks_ids.clear();
                        ks_ids.insert(id);
                    }
                }
                if let Some(k) = e.drop_if_key {
                    if !item[k].is_null() {
                        continue;
                    }
                }
                // Boundary discipline: `since=` is inclusive server-side; append
                // (op `>`) must not re-land the watermark row.
                if let (Some(wm), Some(p)) = (wm_micros, cursor_path) {
                    if let Some(v) = walk(item, p).as_str() {
                        let m = ts_micros(v)?;
                        if m < wm || (strict && m == wm) {
                            continue;
                        }
                    }
                }
                if tsv_lane {
                    encode_row_tsv(e, &proj, item, &mut pg)?;
                } else {
                    encode_row(e, &proj, item, &mut pg)?;
                }
                rows += 1;
                if pg.len() >= self.chunk {
                    let buf =
                        std::mem::replace(&mut pg, Vec::with_capacity(self.chunk + 64 * 1024));
                    match &mut xcode {
                        None => pipe.send(buf).await?,
                        Some(t) => {
                            t.push(&buf, &mut out)?;
                            let ready = std::mem::replace(
                                &mut out,
                                Vec::with_capacity(self.chunk + 64 * 1024),
                            );
                            if !ready.is_empty() {
                                pipe.send(ready).await?;
                            }
                        }
                    }
                }
            }
            if keyset {
                if past_t0 || items.is_empty() {
                    break;
                }
                // The page moved the keyset on: ask again from there. A page
                // all at one timestamp did not (more than a page of items
                // share it): its own next link reads the rest of that tie.
                let n = if ks_ts != page_from {
                    Some(self.src.first_page_url(e, Some(&ks_ts_str), false))
                } else {
                    next
                };
                match next_page(e.name, &url, n, false, pages, max_pages())? {
                    Some(n) => url = n,
                    None => break,
                }
                continue;
            }
            match next_page(e.name, &url, next, items.is_empty(), pages, max_pages())? {
                Some(n) => url = n,
                None => break,
            }
        }
        if !tsv_lane {
            pgc::trailer(&mut pg);
        }
        match &mut xcode {
            None => {
                if !pg.is_empty() {
                    pipe.send(pg).await?;
                }
            }
            Some(t) => {
                t.push(&pg, &mut out)?;
                if !out.is_empty() {
                    pipe.send(out).await?;
                }
            }
        }
        Ok(Rows::LoaderElseOwn(rows))
    }
}

#[cfg(test)]
mod tests {
    /// P2: owner and repo are GitHub names here as in `github://` — an
    /// encoded `/` or a `..` must not walk to another API path with the
    /// user's token.
    #[tokio::test]
    async fn owner_and_repo_must_be_github_names() {
        for bad in [
            "github+api://o/x%2F..%2F..%2Fuser",
            "github+api://o/a%20b",
            "github+api://o/x%2e%2e",
        ] {
            let e = GithubApiSource::connect(bad)
                .await
                .err()
                .unwrap_or_else(|| panic!("{bad} was accepted"))
                .to_string();
            assert!(e.contains("not a GitHub name"), "{bad}: {e}");
        }
        assert!(
            GithubApiSource::connect("github+api://apitap/apitap-lib.x_y")
                .await
                .is_ok()
        );
    }

    /// P2: paging stops at the cap and at a link back to the same page.
    #[test]
    fn paging_has_an_end() {
        let n = |u: &str| Some(u.to_string());
        assert_eq!(
            super::next_page("issues", "a", n("b"), false, 1, 5).unwrap(),
            n("b")
        );
        assert_eq!(
            super::next_page("issues", "a", n("b"), true, 1, 5).unwrap(),
            None
        );
        assert_eq!(
            super::next_page("issues", "a", None, false, 1, 5).unwrap(),
            None
        );
        assert!(super::next_page("issues", "a", n("a"), false, 1, 5).is_err());
        let e = super::next_page("issues", "a", n("b"), false, 5, 5)
            .unwrap_err()
            .to_string();
        assert!(e.contains("APITAP_GITHUB_MAX_PAGES"), "{e}");
    }

    /// D27: only a REAL NUL escape goes. A body holding the literal text
    /// `\u0000` serializes as `\\u0000`; the escaped backslash stays, and
    /// so does the JSON around it.
    #[test]
    fn strip_json_nul_keeps_an_escaped_backslash() {
        let lit = serde_json::json!({ "b": "seq \\u0000" }).to_string();
        assert_eq!(super::strip_json_nul(lit.clone()), lit);
        let lit_b = serde_json::json!({ "b": "x \\u0000b" }).to_string();
        assert_eq!(super::strip_json_nul(lit_b.clone()), lit_b);
        let nul = serde_json::json!({ "b": "a\u{0}b" }).to_string();
        assert_eq!(super::strip_json_nul(nul), r#"{"b":"ab"}"#);
        let both = serde_json::json!({ "b": "\\\u{0}" }).to_string();
        assert_eq!(super::strip_json_nul(both), r#"{"b":"\\"}"#);
    }

    /// R2-11: the commits entity must stay replace-only — a cursor over
    /// client-set committer dates silently freezes or skips.
    #[test]
    fn the_commits_entity_is_replace_only() {
        let e = super::ENTITIES
            .iter()
            .find(|e| e.name == "commits")
            .unwrap();
        assert!(
            e.cursor.is_none(),
            "committer dates are client-set and non-monotonic; an incremental \
             cursor freezes the table or skips merged branches (review R2-11)"
        );
    }
    use super::*;

    #[test]
    fn timestamps_parse_and_watermarks_convert() {
        assert_eq!(ts_micros("1970-01-01T00:00:01Z").unwrap(), 1_000_000);
        // PG literal (quoted, space, +00) and CH literal (bare) both convert.
        let (iso, m) = watermark_parts("'2026-07-18 10:00:00+00'").unwrap();
        assert_eq!(iso, "2026-07-18T10:00:00Z");
        let (iso2, m2) = watermark_parts("2026-07-18 10:00:00").unwrap();
        assert_eq!(iso2, "2026-07-18T10:00:00Z");
        assert_eq!(m, m2);
    }

    #[test]
    fn issues_row_encodes_and_prs_are_dropped() {
        let e = entity("issues").unwrap();
        let item: Value = serde_json::from_str(
            r#"{"id": 7, "number": 1, "title": "t", "state": "open",
                "user": {"login": "abdul"}, "labels": [{"name": "bug"}],
                "comments": 2, "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-02T00:00:00Z", "closed_at": null,
                "body": "hi"}"#,
        )
        .unwrap();
        let mut out = Vec::new();
        encode_row(e, &(0..e.cols.len()).collect::<Vec<_>>(), &item, &mut out).unwrap();
        // 12 columns: 2-byte count then per-field frames; spot the count.
        assert_eq!(&out[..2], &(12i16).to_be_bytes());
        // A PR-flavored object carries "pull_request" — the caller drops it.
        assert_eq!(e.drop_if_key, Some("pull_request"));
    }

    #[test]
    fn link_header_next_is_followed_verbatim() {
        let l = "<https://api.github.com/repositories/1/issues?after=Y3Vyc29y&per_page=100>; rel=\"next\", <https://x>; rel=\"last\"";
        assert_eq!(
            link_next(l).as_deref(),
            Some("https://api.github.com/repositories/1/issues?after=Y3Vyc29y&per_page=100")
        );
        assert_eq!(link_next("<https://x>; rel=\"prev\""), None);
        // A next link that walks off the API host would take the token with
        // it, so it is not followed at all.
        assert_eq!(
            link_next("<https://evil.example/repositories/1/issues>; rel=\"next\""),
            None
        );
        assert_eq!(link_next("<not a url>; rel=\"next\""), None);
        // Right host, wrong scheme: the token would ride in cleartext.
        assert_eq!(
            link_next("<http://api.github.com/repositories/1/issues>; rel=\"next\""),
            None
        );
    }

    #[test]
    fn nul_bytes_never_reach_postgres() {
        assert_eq!(strip_nul("a\u{0}b"), "ab");
        assert_eq!(strip_nul("clean"), "clean");
        let v: Value = serde_json::json!({"t": "a\u{0}b"});
        assert!(!strip_json_nul(v.to_string()).contains("\\u0000"));
    }

    #[test]
    fn watermark_since_is_always_utc_z() {
        // A +07:00 literal must not leak '+' into the query string.
        let (iso, _) = watermark_parts("'2026-07-18 10:00:00+07:00'").unwrap();
        assert_eq!(iso, "2026-07-18T03:00:00Z");
    }

    #[test]
    fn every_entity_has_raw_and_unique_names() {
        let mut names = std::collections::HashSet::new();
        for e in ENTITIES {
            assert!(names.insert(e.name), "duplicate entity {}", e.name);
            assert!(
                e.cols.iter().any(|c| matches!(c.ex, Ex::Raw)),
                "{} missing raw column",
                e.name
            );
            assert!(
                e.cols.iter().any(|c| c.pk),
                "{} missing a primary key column",
                e.name
            );
            // A text PK without a bound maps to LONGTEXT on MySQL, which
            // cannot be indexed — the route would refuse at prepare().
            for col in e.cols.iter().filter(|c| c.pk && c.udt == "text") {
                assert!(
                    col.native
                        .is_some_and(|n| n.starts_with("character varying(")),
                    "{}.{} is a text PK without a bounded native type",
                    e.name,
                    col.name
                );
            }
            // Incremental REQUIRES the API's ?since=; the converse is fine:
            // an entity may support since and still stay replace-only (the
            // commits cursor is gone on purpose — review round 2 R2-11).
            if e.cursor.is_some() {
                assert!(e.since, "{} cursor without since", e.name);
            }
        }
        assert_eq!(ENTITIES.len(), 10);
    }
}
