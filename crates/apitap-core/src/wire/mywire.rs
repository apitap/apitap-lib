//! Minimal MySQL client for the READ hot path — hand-rolled like the
//! walsender. sqlx's per-row machinery (BinaryRow allocation, async-stream
//! yields, tracing spans, BytesMut refcounts) profiled ~25% of a 0.5-core
//! read; this speaks the binary protocol straight off a buffered socket and
//! hands each row's payload to the direct-Arrow decoders in place.
//!
//! Production coverage: plain TCP and TLS (`ssl-mode=preferred/required`,
//! MySQL semantics — encrypt without certificate verification;
//! `verify_identity` verifies the chain and the name; `verify_ca` is
//! refused, since rustls checks no chain without the name). Auth =
//! caching_sha2_password (fast path everywhere; FULL auth over TLS sends
//! the password on the encrypted channel) and mysql_native_password, with
//! AuthSwitch both ways. Anything else fails the canary connect and the
//! read rides the sqlx lane instead — never a hard failure.
//!
//! Regular SQL (probe, control queries) stays on sqlx; this type carries
//! the span-SELECT drains — the Arrow read workers and the transfer lanes'
//! raw row pump — plus the binlog replication stream.

use crate::error::{Error, Result};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::rustls;

/// Ceiling on one logical MySQL payload, matching the server's own maximum
/// `max_allowed_packet` (1 GB). A single packet is capped by the protocol at
/// 16 MB, but a payload larger than that is sent as a CHAIN of full packets
/// with no count in front of it, so the assembly loop below has no bound of
/// its own: a peer that keeps sending 16 MB continuations grows the buffer
/// until the process dies. This is the bound.
const MAX_PAYLOAD: usize = 1 << 30;

// Capability flags (the subset we speak).
const CLIENT_LONG_PASSWORD: u32 = 0x1;
const CLIENT_CONNECT_WITH_DB: u32 = 0x8;
const CLIENT_PROTOCOL_41: u32 = 0x200;
const CLIENT_SSL: u32 = 0x800;
const CLIENT_SECURE_CONNECTION: u32 = 0x8000;
const CLIENT_PLUGIN_AUTH: u32 = 1 << 19;
const CLIENT_PLUGIN_AUTH_LENENC: u32 = 1 << 21;
const CLIENT_DEPRECATE_EOF: u32 = 1 << 24;

/// utf8mb4_general_ci — every 8.x and 5.7 server accepts it.
const CHARSET_UTF8MB4: u8 = 45;

/// Everything the wire rides on — TCP or TLS, behind one vtable (reads are
/// 1 MiB-buffered, so the dynamic dispatch is per syscall, not per row).
trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}
type IoBox = Box<dyn Io>;

/// MySQL's own `ssl-mode` vocabulary, and its own meanings — a URL that works
/// in the `mysql` client should mean the same thing here.
///
/// `REQUIRED` encrypts WITHOUT verifying, which is what MySQL means by it and
/// why every default install (self-signed, auto-generated certificate) works
/// with it. `VERIFY_CA` checks the chain; `VERIFY_IDENTITY` checks the chain
/// AND that the hostname matches the certificate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SslPref {
    Disabled,
    /// The bool records whether the URL SAID so, which decides whether a
    /// cleartext fallback is worth telling the operator about — see the
    /// walsender's note for the same reasoning.
    Preferred {
        explicit: bool,
    },
    Required,
    VerifyIdentity,
}

impl SslPref {
    /// Does this mode check the certificate at all?
    fn verifies(self) -> bool {
        matches!(self, SslPref::VerifyIdentity)
    }
}

/// View passed to [`MyWire::raw_frames_until`]: either the contiguous buffered
/// frame window (`Batch`) or an assembled `>= 16 MiB` continuation row (`Giant`).
pub(crate) enum FrameView<'a> {
    Batch {
        buf: &'a [u8],
        deprecate_eof: bool,
        seq: u8,
    },
    Giant(&'a [u8]),
}

///Result of one [`MyWire::raw_frames_until`] callback invocation.
pub(crate) struct FrameStep {
    pub consumed: usize,
    pub seq: u8,
    pub end: bool,
    pub paused: bool,
}

/// Outcome of synchronously draining already-buffered binary MySQL frames in [`MyWire`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RawDrain {
    /// Resultset terminator (`EOF` / `OK`) reached.
    End,
    /// Complete packets consumed; call [`MyWire::fill_raw_once`] to read more socket bytes.
    NeedMore,
    /// Next packet header has payload length `0xFF_FFFF` (>= 16 MiB); call [`MyWire::next_row`].
    Giant,
    /// Handler returned `paused: true` (e.g. shutdown or rollover boundary).
    Paused,
}

/// Result of one buffered binlog read on [`MyWire::next_binlog_event_in`].
pub(crate) enum BinlogRead {
    Event(bytes::Bytes),
    Eof,
    TimedOut,
}

pub(crate) struct MyWire {
    /// Underlying TCP or TLS stream — `MyWire` is strictly half-duplex
    /// (`&mut self`), so owning `IoBox` directly avoids `tokio::io::split`
    /// (`BiLock` mutex on every read/write).
    io: IoBox,
    /// Unzeroed 1 MiB compacting read window (`AsyncReadExt::read_buf` fills
    /// spare capacity directly without zero-initializing, and `BytesMut::reserve`
    /// compacts short straddling packet tails in-place without falling back to
    /// `next_row().await`).
    rd_buf: bytes::BytesMut,
    /// True when the last bulk socket `read_buf` returned `< 32 KiB` (e.g. a
    /// single MySQL `net_buffer_length = 16 KiB` flush), triggering a single
    /// `yield_now()` before the next refill so sibling pipes run while kernel
    /// `SO_RCVBUF` coalesces incoming frames.
    bulk_short_read: bool,
    /// True when `io` is a TLS stream (whose `poll_read` decrypts at most one
    /// 16 KiB TLS record per call even when `BufStream` holds 256 KiB).
    is_tls: bool,
    /// Pre-initialized `320 KiB` bulk window used when `is_tls` is true so
    /// `tokio_rustls::TlsStream::poll_read` decrypts records directly in-place
    /// without `ReadBuf::initialize_unfilled` zeroing uninitialized `BytesMut`
    /// capacity AND without an intermediate `tls_scratch -> rd_buf` `memcpy`.
    tls_buf: Vec<u8>,
    tls_pos: usize,
    tls_len: usize,
    seq: u8,
    /// Reused payload buffer — one packet at a time, continuations appended.
    buf: Vec<u8>,
    /// Negotiated: server honors DEPRECATE_EOF (OK-terminated resultsets).
    deprecate_eof: bool,
    /// The socket's descriptor (-1 off Unix, or no socket): a read-lane
    /// worker sizes its receive buffer by [`crate::rcvbuf::apply`].
    fd: i32,
    /// Server version string advertised in the initial handshake packet
    /// (e.g. `"8.4.3"` or `"11.4.2-MariaDB"`), used to distinguish MySQL
    /// (`max_execution_time`) from MariaDB (`max_statement_time`) with 0 RTT.
    server_version: String,
    connection_id: u32,
    /// Zero-copy framing window for the binlog stream (empty/unallocated on
    /// bulk query connections; initialized at `binlog_dump`).
    binlog_buf: bytes::BytesMut,
    /// Cached per-event byte cap for the binlog stream (avoids locking
    /// `std::env::var("APITAP_TX_BUF_BYTES")` on every binlog event).
    binlog_cap: usize,
    /// True when the last binlog socket refill returned a short read (< 64 KiB),
    /// signalling steady-state pacing rather than a full-speed catch-up backlog.
    binlog_short_read: bool,
    /// True while the binlog drain is actively catching up behind `stop_line`;
    /// suppresses the 5 ms steady-state coalescing sleep on short reads.
    binlog_catching_up: bool,
}

pub(crate) struct MyConnInfo {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
    pub db: String,
    ssl: SslPref,
    /// `ssl-ca=` (alias `sslrootcert=`): the private CA to verify against,
    /// INSTEAD of the bundled public roots. Ignored here before, while sqlx
    /// (the control pool) honoured it on the same URL: on RDS, Cloud SQL or
    /// any private CA the raw plane failed UnknownIssuer under the
    /// verify_identity default, and `required` (no verification) was the
    /// only way through (P2-9).
    ssl_ca: Option<String>,
}

/// Reject an ssl mode this client cannot honour, before any socket is opened.
///
/// Every MySQL entry point calls this — the bulk source pool and the CDC
/// control pool as well as the raw plane — because sqlx accepts a mode the
/// raw plane does not, and a URL that works for `mode="replace"` and fails
/// for `mode="log_based"` is a trap laid for whoever reads the URL later.
/// One answer for one string.
pub(crate) fn check_ssl_mode(url: &str) -> Result<()> {
    parse_my_url(url).map(|_| ())
}

/// The host as a CONNECTABLE string.
///
/// `url::Url::host_str()` returns an IPv6 literal in its bracketed URL form —
/// `[2001:db8::1]` — which is right for a URL and wrong for everything else:
/// `TcpStream::connect(("[2001:db8::1]", 5432))` is a DNS lookup of that
/// literal string, and it fails. It also fails as a rustls `ServerName`.
///
/// The brackets come off here, once, so the address that is dialled and the
/// name that TLS verifies are the same thing.
///
/// Note for `verify-full`/`verify_identity` against an IP: rustls turns a bare
/// address into `ServerName::IpAddress`, which requires an iPAddress SAN in
/// the certificate. Most server certificates only carry DNS names, so that
/// combination fails on purpose — connect by hostname, or use a mode that
/// does not verify.
fn connectable_host(h: &str) -> &str {
    h.strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .unwrap_or(h)
}
pub(crate) fn parse_my_url(url: &str) -> Result<MyConnInfo> {
    let u = reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("mysql url", url, e))?;
    let host = u
        .host_str()
        .map(connectable_host)
        .ok_or_else(|| Error::InvalidInput("mysql url needs a host".into()))?
        .to_string();
    let mut ssl = SslPref::Preferred { explicit: false };
    let mut ssl_ca = None;
    for (k, v) in u.query_pairs() {
        if k == "ssl-ca" || k == "ssl_ca" || k == "sslrootcert" {
            ssl_ca = Some(v.to_string());
        }
        if k == "ssl-mode" || k == "sslmode" {
            ssl = match v.to_lowercase().replace('-', "_").as_str() {
                "disabled" => SslPref::Disabled,
                "preferred" => SslPref::Preferred { explicit: true },
                "required" => SslPref::Required,
                // rustls's standard verifier checks chain AND hostname
                // together; a chain-only verifier is a custom implementation
                // with its own failure modes. Refused by name rather than
                // silently upgraded to verify_identity (stricter than asked)
                // or downgraded to required (weaker than asked).
                "verify_ca" => {
                    return Err(Error::InvalidInput(
                        "ssl-mode=verify_ca is not implemented on the fast MySQL \
                         plane — it checks the certificate chain while skipping the \
                         hostname, which this client cannot express. Use \
                         verify_identity (chain AND hostname) or required (encrypt \
                         without verifying)."
                            .into(),
                    ))
                }
                "verify_identity" => SslPref::VerifyIdentity,
                other => {
                    return Err(Error::InvalidInput(format!(
                        "ssl-mode={other} is not a MySQL ssl mode — use disabled, \
                         preferred, required or verify_identity (verify_ca is refused)"
                    )))
                }
            };
        }
    }
    Ok(MyConnInfo {
        host,
        port: u.port().unwrap_or(3306),
        user: pct(u.username())?,
        password: pct(u.password().unwrap_or(""))?,
        db: u.path().trim_matches('/').to_string(),
        ssl,
        ssl_ca,
    })
}

fn pct(s: &str) -> Result<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let h = std::str::from_utf8(&b[i + 1..i + 3])
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok())
                .ok_or_else(|| Error::InvalidInput("bad percent-escape in url".into()))?;
            out.push(h);
            i += 3;
        } else {
            out.push(b[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|e| Error::InvalidInput(format!("url not utf-8: {e}")))
}

fn io_err(e: std::io::Error) -> Error {
    Error::Transfer(format!("mysql wire: {e}"))
}

fn desync(what: &str) -> Error {
    Error::Transfer(format!("mysql wire: unexpected {what}"))
}

/// ERR packet body (after the 0xFF tag): 2B code, '#' + 5B sqlstate, message.
fn parse_err(body: &[u8]) -> Error {
    if body.len() < 2 {
        return desync("truncated ERR packet");
    }
    let code = u16::from_le_bytes([body[0], body[1]]);
    let mut msg = &body[2..];
    if msg.first() == Some(&b'#') && msg.len() >= 6 {
        msg = &msg[6..];
    }
    Error::Transfer(format!("mysql [{code}]: {}", String::from_utf8_lossy(msg)))
}

/// Length-encoded integer; returns (value, bytes consumed).
pub(crate) fn lenenc(b: &[u8]) -> Result<(u64, usize)> {
    let first = *b.first().ok_or_else(|| desync("empty lenenc"))?;
    Ok(match first {
        0xFB => return Err(desync("NULL lenenc in binary row")),
        0xFC => {
            if b.len() < 3 {
                return Err(desync("short lenenc2"));
            }
            (u16::from_le_bytes([b[1], b[2]]) as u64, 3)
        }
        0xFD => {
            if b.len() < 4 {
                return Err(desync("short lenenc3"));
            }
            (u32::from_le_bytes([b[1], b[2], b[3], 0]) as u64, 4)
        }
        0xFE => {
            if b.len() < 9 {
                return Err(desync("short lenenc8"));
            }
            (u64::from_le_bytes(b[1..9].try_into().unwrap()), 9)
        }
        v => (v as u64, 1),
    })
}

/// caching_sha2_password fast-path scramble:
/// XOR(SHA256(pw), SHA256(SHA256(SHA256(pw)) || nonce)).
fn scramble_sha2(password: &str, nonce: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let h1 = Sha256::digest(password.as_bytes());
    let h2 = Sha256::digest(h1);
    let mut h3 = Sha256::new();
    h3.update(h2);
    h3.update(nonce);
    let h3 = h3.finalize();
    h1.iter().zip(h3.iter()).map(|(a, b)| a ^ b).collect()
}

/// mysql_native_password scramble:
/// XOR(SHA1(pw), SHA1(nonce || SHA1(SHA1(pw)))).
fn scramble_native(password: &str, nonce: &[u8]) -> Vec<u8> {
    if password.is_empty() {
        return Vec::new();
    }
    let h1 = Sha1::digest(password.as_bytes());
    let h2 = Sha1::digest(h1);
    let mut h3 = Sha1::new();
    h3.update(nonce);
    h3.update(h2);
    let h3 = h3.finalize();
    h1.iter().zip(h3.iter()).map(|(a, b)| a ^ b).collect()
}

fn scramble(plugin: &str, password: &str, nonce: &[u8]) -> Result<Vec<u8>> {
    match plugin {
        "caching_sha2_password" => Ok(scramble_sha2(password, nonce)),
        "mysql_native_password" => Ok(scramble_native(password, nonce)),
        other => Err(Error::Transfer(format!(
            "raw mysql plane: auth plugin '{other}' not spoken — riding the \
             sqlx lane instead"
        ))),
    }
}

/// The server's initial handshake, parsed.
struct Handshake {
    server_version: String,
    connection_id: u32,
    caps: u32,
    nonce: Vec<u8>,
    plugin: String,
}

fn parse_handshake(p: &[u8]) -> Result<Handshake> {
    if p.first() == Some(&0xFF) {
        return Err(parse_err(&p[1..]));
    }
    if p.first() != Some(&10) {
        return Err(desync("handshake protocol version"));
    }
    let ver_end = p[1..]
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| desync("handshake server version"))?;
    let server_version = String::from_utf8_lossy(&p[1..1 + ver_end]).into_owned();
    let cid_off = 1 + ver_end + 1;
    let mut pos = cid_off + 4;
    if p.len() < pos + 8 + 1 + 2 {
        return Err(desync("short handshake"));
    }
    let connection_id =
        u32::from_le_bytes([p[cid_off], p[cid_off + 1], p[cid_off + 2], p[cid_off + 3]]);
    let mut nonce = Vec::with_capacity(20);
    nonce.extend_from_slice(&p[pos..pos + 8]);
    pos += 8 + 1; // auth-data-1 + filler
    let cap_low = u16::from_le_bytes([p[pos], p[pos + 1]]) as u32;
    pos += 2;
    let mut caps = cap_low;
    let mut plugin = String::new();
    // The extended block (charset, status, caps-high, auth length) needs
    // four more bytes than the old `pos + 3` guard checked — a truncated
    // handshake read past the buffer (review P1-9). Below the minimum the
    // block is simply absent and the plugin defaults.
    if p.len() >= pos + 6 {
        pos += 1 + 2; // charset + status
        let cap_high = u16::from_le_bytes([p[pos], p[pos + 1]]) as u32;
        caps |= cap_high << 16;
        pos += 2;
        let auth_len = p[pos] as usize;
        pos += 1 + 10; // auth-data length + reserved
        if caps & CLIENT_SECURE_CONNECTION != 0 {
            let n = auth_len.saturating_sub(8).max(13) - 1; // drop trailing NUL
            if p.len() < pos + n {
                return Err(desync("short handshake auth data"));
            }
            nonce.extend_from_slice(&p[pos..pos + n]);
            pos += n + 1;
        }
        if caps & CLIENT_PLUGIN_AUTH != 0 {
            // `pos` can sit at or past the end when the fixed block is
            // present but the plugin bytes are not — a slice start past the
            // end panics (review P1-9).
            let tail = p.get(pos..).unwrap_or(&[]);
            let end = tail.iter().position(|&b| b == 0).unwrap_or(tail.len());
            plugin = String::from_utf8_lossy(&tail[..end]).into_owned();
        }
    }
    if plugin.is_empty() {
        plugin = "mysql_native_password".into();
    }
    Ok(Handshake {
        server_version,
        connection_id,
        caps,
        nonce,
        plugin,
    })
}

/// Accept-anything verifier: MySQL `ssl-mode=required` semantics — the
/// channel is encrypted, the certificate is NOT verified (server certs are
/// auto-generated self-signed in the default install). Users who want
/// verification say `verify_identity`.
#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &[rustls::pki_types::CertificateDer<'_>],
        _: &rustls::pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &rustls::pki_types::CertificateDer<'_>,
        _: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

fn cached_tls_config(ssl: SslPref, ssl_ca: Option<&str>) -> Result<Arc<rustls::ClientConfig>> {
    use std::collections::HashMap;
    use std::sync::{Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<HashMap<(bool, Option<String>), Arc<rustls::ClientConfig>>>> =
        OnceLock::new();
    let key = (ssl.verifies(), ssl_ca.map(str::to_string));
    let map = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = map.lock() {
        if let Some(cfg) = guard.get(&key) {
            return Ok(Arc::clone(cfg));
        }
    }
    let mut raw_provider = rustls::crypto::ring::default_provider();
    // Prefer 10-round AES-128-GCM over 14-round AES-256-GCM on TLS 1.3/1.2 bulk
    // transfers (~28% fewer AES-NI cycles per GiB) while keeping every default suite enabled.
    raw_provider.cipher_suites.sort_by_key(|cs| match cs.suite() {
        rustls::CipherSuite::TLS13_AES_128_GCM_SHA256 => 0u8,
        rustls::CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256 => 1,
        rustls::CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256 => 2,
        _ => 3,
    });
    let provider = Arc::new(raw_provider);
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Transfer(format!("mysql tls: {e}")))?;
    let cfg = if ssl.verifies() {
        let mut roots = rustls::RootCertStore::empty();
        match ssl_ca {
            Some(path) => {
                let pem = std::fs::read_to_string(path)
                    .map_err(|e| Error::InvalidInput(format!("mysql ssl-ca {path}: {e}")))?;
                let certs = crate::wire::walsender::pem_certs(&pem);
                if certs.is_empty() {
                    return Err(Error::InvalidInput(format!(
                        "mysql ssl-ca {path} holds no CERTIFICATE block — an empty trust \
                         store would verify nothing, so this is refused"
                    )));
                }
                for c in certs {
                    roots
                        .add(c)
                        .map_err(|e| Error::InvalidInput(format!("mysql ssl-ca {path}: {e}")))?;
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
        // MySQL's `required` means encrypt, do not verify — the same as
        // libpq's, and the reason a default install with its auto-generated
        // self-signed certificate connects at all.
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify(provider)))
            .with_no_client_auth()
    };
    let arc = Arc::new(cfg);
    if let Ok(mut guard) = map.lock() {
        guard.insert(key, Arc::clone(&arc));
    }
    Ok(arc)
}

async fn tls_upgrade(
    tcp: TcpStream,
    host: &str,
    ssl: SslPref,
    ssl_ca: Option<&str>,
) -> Result<IoBox> {
    let cfg = cached_tls_config(ssl, ssl_ca)?;
    let name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| Error::Transfer(format!("mysql tls servername: {e}")))?;
    // Buffer 512 KiB of TLS ciphertext per syscall (matching the 512 KiB tls_buf
    // drain window) so 4.5 GB encrypted bulk transfers cut recvfrom syscalls 2x vs 256 KiB.
    let tcp = tokio::io::BufStream::with_capacity(512 << 10, 16 << 10, tcp);
    let tls = tokio_rustls::TlsConnector::from(cfg)
        .connect(name, tcp)
        .await
        .map_err(io_err)?;
    Ok(Box::new(tls))
}

/// One packet read straight off the raw TCP socket (pre-TLS phase only).
/// Same door as the walsender's, for the same reason.
#[cfg(test)]
pub(super) async fn read_packet_raw_for_test(tcp: &mut TcpStream, seq: &mut u8) -> Result<Vec<u8>> {
    read_packet_raw(tcp, seq).await
}

async fn read_packet_raw(tcp: &mut TcpStream, seq: &mut u8) -> Result<Vec<u8>> {
    let mut head = [0u8; 4];
    tcp.read_exact(&mut head).await.map_err(io_err)?;
    let len = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
    if head[3] != *seq {
        return Err(desync("packet sequence"));
    }
    *seq = seq.wrapping_add(1);
    let mut body = vec![0u8; len];
    tcp.read_exact(&mut body).await.map_err(io_err)?;
    Ok(body)
}

/// Turn on TCP keepalive for a replication socket.
///
/// A binlog stream can sit idle for minutes by design, which is exactly the
/// shape a NAT or a stateful firewall reaps: it drops the flow's entry without
/// telling either end, and both sides keep a socket that will never produce
/// another byte and will never report an error. `read` on such a socket does
/// not return — not EOF, not ECONNRESET, nothing — so a drain parks forever
/// with its wall-clock deadline and its SIGTERM flag both unreachable, because
/// both are checked BETWEEN events.
///
/// Keepalive is the layer that can tell "idle" from "gone": the kernel probes
/// the peer, and when nobody answers the socket errors and the read returns.
/// Set through libc rather than adding a dependency for four setsockopt calls;
/// libc is already here for the signal handling.
///
/// Best-effort by design. A kernel that refuses one of these options leaves the
/// socket exactly as good as it was before this function existed, and failing a
/// transfer over a tuning knob would be worse than the hang it prevents — the
/// event-level deadline in `mysource` is the backstop that does not depend on
/// the kernel cooperating.
fn set_keepalive(tcp: &TcpStream) {
    use std::os::fd::AsRawFd;
    let fd = tcp.as_raw_fd();
    // SAFETY: every call passes a live fd owned by `tcp` and a correctly sized
    // pointer to a local i32; setsockopt writes nothing back.
    unsafe {
        let on: libc::c_int = 1;
        let sz = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        let set = |level, name, val: &libc::c_int| {
            libc::setsockopt(fd, level, name, val as *const _ as *const libc::c_void, sz);
        };
        set(libc::SOL_SOCKET, libc::SO_KEEPALIVE, &on);
        // Probe after 30s idle, every 10s, give up after 3 — roughly a minute
        // to notice, which is far below any scheduler's patience and far above
        // any real network hiccup.
        let idle: libc::c_int = 30;
        let intvl: libc::c_int = 10;
        let cnt: libc::c_int = 3;
        // macOS names the idle option TCP_KEEPALIVE; TCP_KEEPIDLE does not
        // exist there and the crate did not compile on a Mac (P2).
        #[cfg(any(target_os = "macos", target_os = "ios"))]
        const KEEPIDLE: libc::c_int = libc::TCP_KEEPALIVE;
        #[cfg(not(any(target_os = "macos", target_os = "ios")))]
        const KEEPIDLE: libc::c_int = libc::TCP_KEEPIDLE;
        set(libc::IPPROTO_TCP, KEEPIDLE, &idle);
        set(libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, &intvl);
        set(libc::IPPROTO_TCP, libc::TCP_KEEPCNT, &cnt);
    }
}

pub(crate) fn spawn_mysql_kill_query(pool: sqlx::MySqlPool, conn_id: u64) {
    if conn_id == 0 {
        return;
    }
    tokio::spawn(async move {
        let sql = format!("KILL QUERY {conn_id}");
        let _ = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            sqlx::query(&sql).execute(&pool),
        )
        .await;
    });
}

impl MyWire {
    /// The socket's descriptor (-1 where there is none to give).
    pub(crate) fn raw_fd(&self) -> i32 {
        self.fd
    }

    pub(crate) fn connection_id(&self) -> u32 {
        self.connection_id
    }

    /// True when the server's handshake version string identifies MariaDB.
    pub(crate) fn is_mariadb(&self) -> bool {
        self.server_version.to_ascii_lowercase().contains("mariadb")
    }

    pub(crate) async fn connect(url: &str) -> Result<Self> {
        let info = parse_my_url(url)?;
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            Self::connect_inner(&info),
        )
        .await
        .map_err(|_| Error::Connect("mysql wire: connect timed out (10s)".into()))?
    }

    async fn connect_inner(info: &MyConnInfo) -> Result<Self> {
        let mut tcp = TcpStream::connect((info.host.as_str(), info.port))
            .await
            .map_err(io_err)?;
        tcp.set_nodelay(true).map_err(io_err)?;
        // Honor explicit `APITAP_RECV_BUF_BYTES`; otherwise set 2 MiB only when
        // `net.core.rmem_max` honors >= 2 MiB (leaving TCP autotuning active on
        // kernels with a small 208 KiB `rmem_max`).
        match crate::rcvbuf::env_buf() {
            crate::rcvbuf::EnvBuf::Bytes(sz) => {
                let _ = socket2::SockRef::from(&tcp).set_recv_buffer_size(sz);
            }
            crate::rcvbuf::EnvBuf::Autotune => {}
            crate::rcvbuf::EnvBuf::Unset => {
                static RMEM_2M_OK: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
                if *RMEM_2M_OK.get_or_init(|| {
                    std::fs::read_to_string("/proc/sys/net/core/rmem_max")
                        .ok()
                        .and_then(|s| s.trim().parse::<usize>().ok())
                        .is_some_and(|m| m >= (2 << 20))
                }) {
                    let _ = socket2::SockRef::from(&tcp).set_recv_buffer_size(2 << 20);
                }
            }
        }
        set_keepalive(&tcp);
        #[cfg(unix)]
        let fd = {
            use std::os::fd::AsRawFd as _;
            tcp.as_raw_fd()
        };
        #[cfg(not(unix))]
        let fd = -1;

        let mut seq = 0u8;
        let hs = parse_handshake(&read_packet_raw(&mut tcp, &mut seq).await?)?;

        let use_tls = match info.ssl {
            SslPref::Disabled => false,
            SslPref::Preferred { explicit } => {
                let up = hs.caps & CLIENT_SSL != 0;
                if !up && explicit {
                    // Said once per process: a URL that asked for TLS and did
                    // not get it is worth one line; a URL that never mentioned
                    // ssl has no belief to correct, and a security note on
                    // every run teaches people to skip security notes.
                    static SAID: std::sync::Once = std::sync::Once::new();
                    let (h, p) = (info.host.clone(), info.port);
                    SAID.call_once(|| {
                        crate::progress::warn(&format!(
                            "mysql {h}:{p} offers no TLS and ssl-mode=preferred permits \
                             cleartext — this connection is NOT encrypted. \
                             ssl-mode=required makes that a failure instead."
                        ));
                    });
                }
                up
            }
            SslPref::Required | SslPref::VerifyIdentity => {
                if hs.caps & CLIENT_SSL == 0 {
                    return Err(Error::Connect(
                        "mysql wire: ssl-mode requires TLS but the server offers none \
                         — check have_ssl/require_secure_transport on the server"
                            .into(),
                    ));
                }
                true
            }
        };

        let want = CLIENT_LONG_PASSWORD
            | CLIENT_CONNECT_WITH_DB
            | CLIENT_PROTOCOL_41
            | CLIENT_SECURE_CONNECTION
            | CLIENT_PLUGIN_AUTH
            | CLIENT_PLUGIN_AUTH_LENENC
            | CLIENT_DEPRECATE_EOF;
        let mut use_caps = want & (hs.caps | CLIENT_LONG_PASSWORD);
        if use_caps & CLIENT_PROTOCOL_41 == 0 {
            return Err(desync("server without PROTOCOL_41"));
        }

        let io: IoBox = if use_tls {
            use_caps |= CLIENT_SSL;
            // SSLRequest: the 32-byte HandshakeResponse prefix, then the
            // socket upgrades and the real response continues INSIDE TLS.
            let mut req = vec![32, 0, 0, seq];
            seq = seq.wrapping_add(1);
            req.extend_from_slice(&use_caps.to_le_bytes());
            req.extend_from_slice(&(1u32 << 24).to_le_bytes());
            req.push(CHARSET_UTF8MB4);
            req.extend_from_slice(&[0u8; 23]);
            tcp.write_all(&req).await.map_err(io_err)?;
            tls_upgrade(tcp, &info.host, info.ssl, info.ssl_ca.as_deref()).await?
        } else {
            Box::new(tcp)
        };

        let mut me = Self {
            io,
            rd_buf: bytes::BytesMut::with_capacity(if use_tls {
                64 << 10
            } else {
                (384 + 64) << 10
            }),
            bulk_short_read: false,
            is_tls: use_tls,
            tls_buf: if use_tls {
                vec![0u8; 512 << 10]
            } else {
                Vec::new()
            },
            tls_pos: 0,
            tls_len: 0,
            seq,
            buf: Vec::with_capacity(64 << 10),
            deprecate_eof: use_caps & CLIENT_DEPRECATE_EOF != 0,
            fd,
            server_version: hs.server_version.clone(),
            connection_id: hs.connection_id,
            binlog_buf: bytes::BytesMut::new(),
            binlog_cap: 0,
            binlog_short_read: false,
            binlog_catching_up: false,
        };
        me.authenticate(info, &hs, use_caps, use_tls).await?;
        // TIMESTAMP columns then arrive as UTC wall time — the same session
        // pin the sqlx pool applies (delivery says utc:true; keep it true).
        me.exec("SET time_zone = '+00:00'").await?;
        Ok(me)
    }

    /// Checkout a warm idle `MyWire` socket for `url` (TTL 30 s, max 12/URL),
    /// returning `(wire, from_pool)` or dialing a fresh one.
    pub(crate) async fn connect_pooled(url: &str) -> Result<(Self, bool)> {
        if let Some(w) = Self::pop_idle(url) {
            return Ok((w, true));
        }
        Ok((Self::connect(url).await?, false))
    }

    fn idle_pool() -> &'static std::sync::Mutex<std::collections::HashMap<String, Vec<(std::time::Instant, Self)>>> {
        static POOL: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<String, Vec<(std::time::Instant, MyWire)>>>,
        > = std::sync::OnceLock::new();
        POOL.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    fn pop_idle(url: &str) -> Option<Self> {
        let mut guard = Self::idle_pool().lock().ok()?;
        let list = guard.get_mut(url)?;
        let now = std::time::Instant::now();
        while let Some((ts, w)) = list.pop() {
            if now.duration_since(ts).as_secs() < 30 {
                return Some(w);
            }
        }
        None
    }

    /// Return a cleanly-finished `MyWire` socket to the warm pool for reuse.
    pub(crate) fn return_pooled(self, url: &str) {
        if !self.rd_buf.is_empty() || self.tls_pos != self.tls_len || !self.binlog_buf.is_empty() {
            return;
        }
        if let Ok(mut guard) = Self::idle_pool().lock() {
            let list = guard.entry(url.to_string()).or_default();
            let now = std::time::Instant::now();
            list.retain(|(ts, _)| now.duration_since(*ts).as_secs() < 30);
            if list.len() < 12 {
                list.push((now, self));
            }
        }
    }

    /// Drop any warm idle sockets for `url` (used under tight role connection caps).
    pub(crate) fn evict_pooled(url: &str) {
        if let Ok(mut guard) = Self::idle_pool().lock() {
            guard.remove(url);
        }
    }

    async fn authenticate(
        &mut self,
        info: &MyConnInfo,
        hs: &Handshake,
        use_caps: u32,
        use_tls: bool,
    ) -> Result<()> {
        let auth = scramble(&hs.plugin, &info.password, &hs.nonce)?;
        let mut hr = Vec::with_capacity(128);
        hr.extend_from_slice(&use_caps.to_le_bytes());
        hr.extend_from_slice(&(1u32 << 24).to_le_bytes()); // max packet
        hr.push(CHARSET_UTF8MB4);
        hr.extend_from_slice(&[0u8; 23]);
        hr.extend_from_slice(info.user.as_bytes());
        hr.push(0);
        hr.push(auth.len() as u8); // lenenc: our scrambles are ≤ 32 bytes
        hr.extend_from_slice(&auth);
        hr.extend_from_slice(info.db.as_bytes());
        hr.push(0);
        hr.extend_from_slice(hs.plugin.as_bytes());
        hr.push(0);
        self.write_packet(&hr).await?;

        // Post-handshake: OK / ERR / AuthSwitch (0xFE) / AuthMoreData (0x01).
        loop {
            let p = self.read_packet().await?.to_vec();
            match p.first() {
                Some(0x00) => return Ok(()),
                Some(0xFF) => return Err(parse_err(&p[1..])),
                Some(0xFE) => {
                    // AuthSwitchRequest: plugin NUL + fresh nonce.
                    let body = &p[1..];
                    let z = body
                        .iter()
                        .position(|&b| b == 0)
                        .ok_or_else(|| desync("auth switch packet"))?;
                    let plugin = String::from_utf8_lossy(&body[..z]).into_owned();
                    let mut nonce = &body[z + 1..];
                    if nonce.last() == Some(&0) {
                        nonce = &nonce[..nonce.len() - 1];
                    }
                    let auth = scramble(&plugin, &info.password, nonce)?;
                    self.write_packet(&auth).await?;
                }
                Some(0x01) => match p.get(1) {
                    // caching_sha2 fast-auth success — OK packet follows.
                    Some(0x03) => continue,
                    // Full auth: over TLS the password rides the encrypted
                    // channel (what mainline clients do). Over plaintext the
                    // RSA exchange is out of scope — sqlx lane.
                    Some(0x04) => {
                        // caching_sha2 FULL auth sends the password itself. On
                        // an UNVERIFIED channel that is a password handed to
                        // whoever answered — encryption without verification
                        // stops a passive listener, not an active one. So the
                        // channel has to have been checked, not merely
                        // encrypted.
                        if use_tls && info.ssl.verifies() {
                            let mut pw = info.password.as_bytes().to_vec();
                            pw.push(0);
                            self.write_packet(&pw).await?;
                        } else if use_tls {
                            return Err(Error::Transfer(
                                "raw mysql plane: this server wants FULL \
                                 caching_sha2 authentication, which sends the \
                                 password itself, and ssl-mode=required encrypts \
                                 WITHOUT verifying the certificate — so there is no \
                                 evidence the peer is the server. Use \
                                 ssl-mode=verify_identity, or let the connection \
                                 ride the sqlx lane (its RSA exchange does not send \
                                 the password in the clear)."
                                    .into(),
                            ));
                        } else {
                            return Err(Error::Transfer(
                                "raw mysql plane: full sha2 auth needs TLS \
                                 (cold auth cache on a plaintext connection) \
                                 — riding the sqlx lane instead"
                                    .into(),
                            ));
                        }
                    }
                    _ => return Err(desync("auth more-data")),
                },
                _ => return Err(desync("auth response")),
            }
        }
    }

    // ---- packet layer -----------------------------------------------------

    /// Exact read served out of `rd_buf` first, refilling in large unzeroed
    /// chunks so multi-packet metadata handshakes (`prepare`/`execute` column
    /// definitions) never issue two small syscalls per packet.
    async fn read_exact_into(
        io: &mut IoBox,
        tls_buf: &mut [u8],
        tls_pos: &mut usize,
        tls_len: &mut usize,
        rd_buf: &mut bytes::BytesMut,
        mut dst: &mut [u8],
    ) -> Result<()> {
        use bytes::Buf as _;
        if *tls_pos < *tls_len {
            let avail = *tls_len - *tls_pos;
            let take = dst.len().min(avail);
            dst[..take].copy_from_slice(&tls_buf[*tls_pos..*tls_pos + take]);
            *tls_pos += take;
            if *tls_pos == *tls_len {
                *tls_pos = 0;
                *tls_len = 0;
            }
            dst = &mut dst[take..];
        }
        if !dst.is_empty() && !rd_buf.is_empty() {
            let take = dst.len().min(rd_buf.len());
            dst[..take].copy_from_slice(&rd_buf[..take]);
            rd_buf.advance(take);
            dst = &mut dst[take..];
        }
        while !dst.is_empty() {
            if dst.len() >= (64 << 10) {
                io.read_exact(dst).await.map_err(io_err)?;
                break;
            }
            if rd_buf.capacity() - rd_buf.len() < (64 << 10) {
                rd_buf.reserve(64 << 10);
            }
            let n = io.read_buf(rd_buf).await.map_err(io_err)?;
            if n == 0 {
                return Err(io_err(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            let take = dst.len().min(rd_buf.len());
            dst[..take].copy_from_slice(&rd_buf[..take]);
            rd_buf.advance(take);
            dst = &mut dst[take..];
        }
        Ok(())
    }

    async fn read_exact_buffered(&mut self, dst: &mut [u8]) -> Result<()> {
        Self::read_exact_into(
            &mut self.io,
            &mut self.tls_buf,
            &mut self.tls_pos,
            &mut self.tls_len,
            &mut self.rd_buf,
            dst,
        )
        .await
    }

    /// Read one packet payload into `self.buf` (16MB continuations appended).
    async fn read_packet(&mut self) -> Result<&[u8]> {
        self.buf.clear();
        loop {
            let mut head = [0u8; 4];
            Self::read_exact_into(
                &mut self.io,
                &mut self.tls_buf,
                &mut self.tls_pos,
                &mut self.tls_len,
                &mut self.rd_buf,
                &mut head,
            )
            .await?;
            let len = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
            if head[3] != self.seq {
                return Err(desync("packet sequence"));
            }
            self.seq = self.seq.wrapping_add(1);
            let start = self.buf.len();
            if start + len > MAX_PAYLOAD {
                return Err(desync("payload past max_allowed_packet"));
            }
            self.buf.resize(start + len, 0);
            Self::read_exact_into(
                &mut self.io,
                &mut self.tls_buf,
                &mut self.tls_pos,
                &mut self.tls_len,
                &mut self.rd_buf,
                &mut self.buf[start..],
            )
            .await?;
            if len < 0xFF_FFFF {
                return Ok(&self.buf);
            }
        }
    }

    async fn write_packet(&mut self, payload: &[u8]) -> Result<()> {
        let wr = &mut self.io;
        // Fast path: small commands (every SQL/auth/stmt packet) go out in one
        // write_all so TCP_NODELAY never splits the 4-byte header from the body.
        if payload.len() <= 4096 {
            let mut pkt = Vec::with_capacity(4 + payload.len());
            let n = payload.len();
            pkt.extend_from_slice(&(n as u32).to_le_bytes()[..3]);
            pkt.push(self.seq);
            self.seq = self.seq.wrapping_add(1);
            pkt.extend_from_slice(payload);
            wr.write_all(&pkt).await.map_err(io_err)?;
            return wr.flush().await.map_err(io_err);
        }
        let mut rest = payload;
        loop {
            let n = rest.len().min(0xFF_FFFF);
            let mut head = [0u8; 4];
            head[..3].copy_from_slice(&(n as u32).to_le_bytes()[..3]);
            head[3] = self.seq;
            self.seq = self.seq.wrapping_add(1);
            wr.write_all(&head).await.map_err(io_err)?;
            wr.write_all(&rest[..n]).await.map_err(io_err)?;
            rest = &rest[n..];
            // A payload of exactly 16MB-1 needs an empty continuation.
            if rest.is_empty() && n < 0xFF_FFFF {
                break;
            }
            if rest.is_empty() && n == 0xFF_FFFF {
                let mut h = [0u8; 4];
                h[3] = self.seq;
                self.seq = self.seq.wrapping_add(1);
                wr.write_all(&h).await.map_err(io_err)?;
                break;
            }
        }
        wr.flush().await.map_err(io_err)
    }

    // ---- commands ---------------------------------------------------------

    /// COM_QUERY for statements with no resultset (SET ...).
    pub(crate) async fn exec(&mut self, sql: &str) -> Result<()> {
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd).await?;
        let p = self.read_packet().await?;
        match p.first() {
            Some(0x00) => Ok(()),
            Some(0xFF) => Err(parse_err(&p[1..])),
            _ => Err(desync("exec response")),
        }
    }

    /// Execute `SHOW BINLOG EVENTS IN '<file>' FROM <from_pos> LIMIT <skip>, 1`
    /// over `COM_QUERY` (MySQL refuses `SHOW BINLOG EVENTS` in prepared
    /// statements with error 1295) and return column 1 (`Pos`) of the first
    /// row, or `None` if no row was returned. Leaves the connection clean for
    /// immediate `binlog_dump_flags` on the same socket.
    pub(crate) async fn show_binlog_event_pos(
        &mut self,
        file: &str,
        from_pos: u32,
        skip: u64,
    ) -> Result<Option<u64>> {
        let escaped = file.replace('\\', "\\\\").replace('\'', "''");
        let sql = format!(
            "SHOW BINLOG EVENTS IN '{escaped}' FROM {from_pos} LIMIT {skip}, 1"
        );
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd).await?;

        let deprecate_eof = self.deprecate_eof;
        let p = self.read_packet().await?;
        match p.first() {
            Some(0xFF) => return Err(parse_err(&p[1..])),
            Some(0x00) => return Ok(None),
            None => return Err(desync("empty SHOW BINLOG EVENTS response")),
            _ => {}
        }
        let (ncols, _) = lenenc(p)?;
        let ncols = ncols as usize;
        for _ in 0..ncols {
            self.read_packet().await?;
        }
        if !deprecate_eof {
            self.read_packet().await?;
        }

        let mut out_pos: Option<u64> = None;
        loop {
            let row = self.read_packet().await?;
            match row.first() {
                Some(0xFF) => return Err(parse_err(&row[1..])),
                Some(0xFE) if (deprecate_eof && row.len() < 0xFF_FFFF) || row.len() <= 9 => {
                    break;
                }
                _ => {
                    if out_pos.is_none() && ncols >= 2 {
                        // Text protocol row: length-encoded strings (0xFB = NULL).
                        let mut o = 0usize;
                        if row.get(o) == Some(&0xFB) {
                            o += 1;
                        } else {
                            let (n0, w0) = lenenc(&row[o..])?;
                            o += w0 + n0 as usize;
                        }
                        if o < row.len() && row[o] != 0xFB {
                            let (n1, w1) = lenenc(&row[o..])?;
                            let start = o + w1;
                            let end = start + n1 as usize;
                            if end <= row.len() {
                                if let Ok(s) = std::str::from_utf8(&row[start..end]) {
                                    out_pos = s.trim().parse::<u64>().ok();
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(out_pos)
    }

    /// Execute a 1-RTT text `COM_QUERY` (`0x03`) and return the columns of the
    /// first row (`None` inside the `Vec` for SQL `NULL`, `Ok(None)` if 0 rows),
    /// draining through the trailing EOF/OK packet so the socket stays aligned.
    pub(crate) async fn query_one_text_row(
        &mut self,
        sql: &str,
    ) -> Result<Option<Vec<Option<String>>>> {
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x03);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd).await?;

        let deprecate_eof = self.deprecate_eof;
        let p = self.read_packet().await?;
        match p.first() {
            Some(0xFF) => return Err(parse_err(&p[1..])),
            Some(0x00) => return Ok(None),
            None => return Err(desync("empty COM_QUERY response")),
            _ => {}
        }
        let (ncols, _) = lenenc(p)?;
        let ncols = ncols as usize;
        for _ in 0..ncols {
            self.read_packet().await?;
        }
        if !deprecate_eof {
            self.read_packet().await?;
        }

        let mut first_row: Option<Vec<Option<String>>> = None;
        loop {
            let row = self.read_packet().await?;
            match row.first() {
                Some(0xFF) => return Err(parse_err(&row[1..])),
                Some(0xFE) if (deprecate_eof && row.len() < 0xFF_FFFF) || row.len() <= 9 => {
                    break;
                }
                _ => {
                    if first_row.is_none() {
                        let mut cols = Vec::with_capacity(ncols);
                        let mut o = 0usize;
                        for _ in 0..ncols {
                            if o >= row.len() {
                                return Err(desync("short text row"));
                            }
                            if row[o] == 0xFB {
                                o += 1;
                                cols.push(None);
                            } else {
                                let (n, w) = lenenc(&row[o..])?;
                                let start = o + w;
                                let end = start + n as usize;
                                if end > row.len() {
                                    return Err(desync("truncated text cell"));
                                }
                                let s = std::str::from_utf8(&row[start..end])
                                    .map_err(|_| desync("non-utf8 text cell"))?
                                    .to_string();
                                cols.push(Some(s));
                                o = end;
                            }
                        }
                        first_row = Some(cols);
                    }
                }
            }
        }
        Ok(first_row)
    }

    /// COM_STMT_PREPARE → (statement id, column count).
    pub(crate) async fn prepare(&mut self, sql: &str) -> Result<(u32, usize)> {
        self.seq = 0;
        let mut cmd = Vec::with_capacity(1 + sql.len());
        cmd.push(0x16);
        cmd.extend_from_slice(sql.as_bytes());
        self.write_packet(&cmd).await?;
        let p = self.read_packet().await?;
        match p.first() {
            Some(0x00) => {}
            Some(0xFF) => return Err(parse_err(&p[1..])),
            _ => return Err(desync("prepare response")),
        }
        if p.len() < 12 {
            return Err(desync("short prepare-ok"));
        }
        let stmt_id = u32::from_le_bytes(p[1..5].try_into().unwrap());
        let ncols = u16::from_le_bytes([p[5], p[6]]) as usize;
        let nparams = u16::from_le_bytes([p[7], p[8]]) as usize;
        // Param + column definitions (span SELECTs carry no params, but be
        // exact); pre-8.0 servers add an EOF after each block.
        for _ in 0..nparams {
            self.read_packet().await?;
        }
        if nparams > 0 && !self.deprecate_eof {
            self.read_packet().await?;
        }
        for _ in 0..ncols {
            self.read_packet().await?;
        }
        if ncols > 0 && !self.deprecate_eof {
            self.read_packet().await?;
        }
        Ok((stmt_id, ncols))
    }

    /// COM_STMT_EXECUTE (no params) — consumes the column definitions and
    /// leaves the stream positioned at the first row packet.
    pub(crate) async fn execute(&mut self, stmt_id: u32) -> Result<()> {
        self.seq = 0;
        let mut cmd = [0u8; 10];
        cmd[0] = 0x17;
        cmd[1..5].copy_from_slice(&stmt_id.to_le_bytes());
        cmd[5] = 0; // CURSOR_TYPE_NO_CURSOR
        cmd[6..10].copy_from_slice(&1u32.to_le_bytes());
        self.write_packet(&cmd).await?;
        let p = self.read_packet().await?;
        match p.first() {
            Some(0xFF) => return Err(parse_err(&p[1..])),
            Some(0x00) => return Err(desync("resultset-less span SELECT")),
            _ => {}
        }
        let (ncols, _) = lenenc(p)?;
        for _ in 0..ncols {
            self.read_packet().await?;
        }
        if !self.deprecate_eof {
            self.read_packet().await?;
        }
        Ok(())
    }

    /// The rows already buffered, each handed to `each` in place: one
    /// synchronous pass over every whole packet in the read buffer instead
    /// of two awaited reads and a copy per row (a row of a 34M-row read is
    /// ~25 bytes, so the per-packet overhead was most of its cost). A packet
    /// cut by the buffer's end, or a 16 MiB continuation, goes the
    /// [`next_row`] way. `Ok(false)` at the end of the resultset.
    pub(crate) async fn rows_buffered(&mut self, mut each: impl FnMut(&[u8]) -> Result<()>) -> Result<bool> {
        self.rows_buffered_until(|p| {
            each(p)?;
            Ok(true)
        })
        .await
    }

    /// Like [`rows_buffered`], except `each` returns `Ok(false)` to pause
    /// mid-buffer (e.g. once an output chunk crosses its target size) without
    /// overshooting or discarding unread buffered packets.
    pub(crate) async fn rows_buffered_until(
        &mut self,
        mut each: impl FnMut(&[u8]) -> Result<bool>,
    ) -> Result<bool> {
        self.raw_frames_until(|view| match view {
            FrameView::Batch {
                buf,
                deprecate_eof,
                mut seq,
            } => {
                let mut at = 0usize;
                let mut end = false;
                let mut paused = false;
                while buf.len() - at >= 4 {
                    let len =
                        u32::from_le_bytes([buf[at], buf[at + 1], buf[at + 2], 0]) as usize;
                    if len >= 0xFF_FFFF || buf.len() - at - 4 < len {
                        break;
                    }
                    if buf[at + 3] != seq {
                        return Err(desync("packet sequence"));
                    }
                    let p = &buf[at + 4..at + 4 + len];
                    let mut keep_going = true;
                    match p.first() {
                        Some(0x00) => keep_going = each(p)?,
                        Some(0xFF) => return Err(parse_err(&p[1..])),
                        Some(0xFE) if deprecate_eof || p.len() <= 5 => end = true,
                        _ => return Err(desync("row packet header")),
                    }
                    seq = seq.wrapping_add(1);
                    at += 4 + len;
                    if end {
                        break;
                    }
                    if !keep_going {
                        paused = true;
                        break;
                    }
                }
                Ok(FrameStep {
                    consumed: at,
                    seq,
                    end,
                    paused,
                })
            }
            FrameView::Giant(p) => {
                let keep_going = each(p)?;
                Ok(FrameStep {
                    consumed: 0,
                    seq: 0,
                    end: false,
                    paused: !keep_going,
                })
            }
        })
        .await
    }

    /// Synchronously hand already-buffered wire bytes to `handler(FrameView::Batch { .. })`
    /// without performing any socket I/O. Pairs with [`Self::fill_raw_once`] so multiple
    /// concurrent `MyWire` streams can multiplex into one shared encoder via `FuturesUnordered`.
    pub(crate) fn drain_raw_buffered(
        &mut self,
        mut handler: impl FnMut(FrameView<'_>) -> Result<FrameStep>,
    ) -> Result<RawDrain> {
        use bytes::Buf as _;
        if self.is_tls {
            if !self.rd_buf.is_empty() {
                if self.tls_pos > 0 {
                    self.tls_buf.copy_within(self.tls_pos..self.tls_len, 0);
                    self.tls_len -= self.tls_pos;
                    self.tls_pos = 0;
                }
                let need = self.tls_len + self.rd_buf.len();
                if self.tls_buf.len() < need {
                    self.tls_buf.resize(need.max(256 << 10), 0);
                }
                self.tls_buf[self.tls_len..need].copy_from_slice(&self.rd_buf);
                self.tls_len = need;
                self.rd_buf.clear();
            }
            if self.tls_pos < self.tls_len {
                let step = handler(FrameView::Batch {
                    buf: &self.tls_buf[self.tls_pos..self.tls_len],
                    deprecate_eof: self.deprecate_eof,
                    seq: self.seq,
                })?;
                self.seq = step.seq;
                if step.consumed > 0 {
                    self.tls_pos += step.consumed;
                    if self.tls_pos == self.tls_len {
                        self.tls_pos = 0;
                        self.tls_len = 0;
                    }
                }
                if step.end {
                    return Ok(RawDrain::End);
                }
                if step.paused {
                    return Ok(RawDrain::Paused);
                }
                let rem = self.tls_len - self.tls_pos;
                if rem >= 4 {
                    let p0 = self.tls_pos;
                    let len = u32::from_le_bytes([
                        self.tls_buf[p0],
                        self.tls_buf[p0 + 1],
                        self.tls_buf[p0 + 2],
                        0,
                    ]) as usize;
                    if len >= 0xFF_FFFF {
                        return Ok(RawDrain::Giant);
                    }
                }
            }
            return Ok(RawDrain::NeedMore);
        }

        if !self.rd_buf.is_empty() {
            let step = handler(FrameView::Batch {
                buf: &self.rd_buf[..],
                deprecate_eof: self.deprecate_eof,
                seq: self.seq,
            })?;
            self.seq = step.seq;
            if step.consumed > 0 {
                self.rd_buf.advance(step.consumed);
            }
            if step.end {
                return Ok(RawDrain::End);
            }
            if step.paused {
                return Ok(RawDrain::Paused);
            }
            if self.rd_buf.len() >= 4 {
                let len = u32::from_le_bytes([
                    self.rd_buf[0],
                    self.rd_buf[1],
                    self.rd_buf[2],
                    0,
                ]) as usize;
                if len >= 0xFF_FFFF {
                    return Ok(RawDrain::Giant);
                }
            }
        }
        Ok(RawDrain::NeedMore)
    }

    /// Perform one async socket read into the wire buffer (`256 KiB` spare so
    /// unique `BytesMut` reclaims in-place without allocating 4× 1 MiB `mmap`s).
    pub(crate) async fn fill_raw_once(&mut self) -> Result<()> {
        if self.is_tls {
            if self.tls_pos > 0 {
                self.tls_buf.copy_within(self.tls_pos..self.tls_len, 0);
                self.tls_len -= self.tls_pos;
                self.tls_pos = 0;
            }
            let need_cap = if self.tls_len >= 4 {
                let len = u32::from_le_bytes([
                    self.tls_buf[0],
                    self.tls_buf[1],
                    self.tls_buf[2],
                    0,
                ]) as usize;
                (4 + len).max(self.tls_len + (64 << 10)).max(256 << 10)
            } else {
                (self.tls_len + (256 << 10)).max(256 << 10)
            };
            if self.tls_buf.len() < need_cap {
                self.tls_buf.resize(need_cap, 0);
            }
            let first = self
                .io
                .read(&mut self.tls_buf[self.tls_len..])
                .await
                .map_err(io_err)?;
            if first == 0 {
                return Err(io_err(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            self.tls_len += first;
            let mut total = first;
            while total < (256 << 10) && self.tls_len < self.tls_buf.len() {
                use futures::FutureExt as _;
                match self
                    .io
                    .read(&mut self.tls_buf[self.tls_len..])
                    .now_or_never()
                {
                    Some(Ok(0)) | None => break,
                    Some(Ok(more)) => {
                        self.tls_len += more;
                        total += more;
                    }
                    Some(Err(e)) => return Err(io_err(e)),
                }
            }
            return Ok(());
        }

        const PLAIN_CHUNK: usize = 512 << 10;
        let min_spare = if self.rd_buf.len() >= 4 {
            let len = u32::from_le_bytes([
                self.rd_buf[0],
                self.rd_buf[1],
                self.rd_buf[2],
                0,
            ]) as usize;
            (4 + len).saturating_sub(self.rd_buf.len()).max(PLAIN_CHUNK)
        } else {
            PLAIN_CHUNK
        };
        if self.rd_buf.capacity() - self.rd_buf.len() < min_spare {
            self.rd_buf.reserve(min_spare);
        }
        let first = self.io.read_buf(&mut self.rd_buf).await.map_err(io_err)?;
        if first == 0 {
            return Err(io_err(std::io::Error::from(
                std::io::ErrorKind::UnexpectedEof,
            )));
        }
        // Coalesce immediately-readable socket bytes up to `PLAIN_CHUNK` so
        // `FuturesUnordered` + `epoll_wait` + 15-col staging fire ~4x less often.
        let mut total = first;
        while total < PLAIN_CHUNK && self.rd_buf.len() < self.rd_buf.capacity() {
            use futures::FutureExt as _;
            match self.io.read_buf(&mut self.rd_buf).now_or_never() {
                Some(Ok(0)) | None => break,
                Some(Ok(more)) => total += more,
                Some(Err(e)) => return Err(io_err(e)),
            }
        }
        Ok(())
    }

    /// Zero-copy packet-window driver: hands the contiguous `&self.rd_buf[..]`
    /// slice directly to `handler(FrameView::Batch { .. })`, compacting straddling
    /// packet tails in-place via `BytesMut::reserve` so normal packets (< 16 MiB)
    /// never fall back to `next_row().await`.
    pub(crate) async fn raw_frames_until(
        &mut self,
        mut handler: impl FnMut(FrameView<'_>) -> Result<FrameStep>,
    ) -> Result<bool> {
        use bytes::Buf as _;
        const WINDOW: usize = 384 << 10;
        if self.is_tls {
            // If `execute()` left a few trailing bytes in `rd_buf` after column defs,
            // move them once into `tls_buf` so the entire resultset streams directly
            // in-place out of `tls_buf` with zero per-record `memcpy` or `memset`.
            if !self.rd_buf.is_empty() {
                if self.tls_pos > 0 {
                    self.tls_buf.copy_within(self.tls_pos..self.tls_len, 0);
                    self.tls_len -= self.tls_pos;
                    self.tls_pos = 0;
                }
                let need = self.tls_len + self.rd_buf.len();
                if self.tls_buf.len() < need {
                    self.tls_buf.resize(need.max(512 << 10), 0);
                }
                self.tls_buf[self.tls_len..need].copy_from_slice(&self.rd_buf);
                self.tls_len = need;
                self.rd_buf.clear();
            }
            loop {
                if self.tls_pos < self.tls_len {
                    let step = handler(FrameView::Batch {
                        buf: &self.tls_buf[self.tls_pos..self.tls_len],
                        deprecate_eof: self.deprecate_eof,
                        seq: self.seq,
                    })?;
                    self.seq = step.seq;
                    if step.consumed > 0 {
                        self.tls_pos += step.consumed;
                        if self.tls_pos == self.tls_len {
                            self.tls_pos = 0;
                            self.tls_len = 0;
                        }
                    }
                    if step.end {
                        return Ok(false);
                    }
                    if step.paused {
                        return Ok(true);
                    }
                    let rem = self.tls_len - self.tls_pos;
                    if rem >= 4 {
                        let p0 = self.tls_pos;
                        let len = u32::from_le_bytes([
                            self.tls_buf[p0],
                            self.tls_buf[p0 + 1],
                            self.tls_buf[p0 + 2],
                            0,
                        ]) as usize;
                        if len >= 0xFF_FFFF {
                            return match self.next_row().await? {
                                Some(p) => {
                                    let _ = handler(FrameView::Giant(p))?;
                                    Ok(true)
                                }
                                None => Ok(false),
                            };
                        }
                    }
                }
                if self.bulk_short_read {
                    self.bulk_short_read = false;
                    tokio::task::yield_now().await;
                }
                if self.tls_pos > 0 {
                    self.tls_buf.copy_within(self.tls_pos..self.tls_len, 0);
                    self.tls_len -= self.tls_pos;
                    self.tls_pos = 0;
                }
                let need_cap = if self.tls_len >= 4 {
                    let len = u32::from_le_bytes([
                        self.tls_buf[0],
                        self.tls_buf[1],
                        self.tls_buf[2],
                        0,
                    ]) as usize;
                    (4 + len).max(self.tls_len + (64 << 10)).max(512 << 10)
                } else {
                    (self.tls_len + (448 << 10)).max(512 << 10)
                };
                if self.tls_buf.len() < need_cap {
                    self.tls_buf.resize(need_cap, 0);
                }
                let first = self
                    .io
                    .read(&mut self.tls_buf[self.tls_len..])
                    .await
                    .map_err(io_err)?;
                if first == 0 {
                    return Err(io_err(std::io::Error::from(
                        std::io::ErrorKind::UnexpectedEof,
                    )));
                }
                self.tls_len += first;
                let mut total = first;
                while total < (448 << 10) && self.tls_len < self.tls_buf.len() {
                    use futures::FutureExt as _;
                    match self
                        .io
                        .read(&mut self.tls_buf[self.tls_len..])
                        .now_or_never()
                    {
                        Some(Ok(0)) | None => break,
                        Some(Ok(more)) => {
                            self.tls_len += more;
                            total += more;
                        }
                        Some(Err(e)) => return Err(io_err(e)),
                    }
                }
                self.bulk_short_read = total < (4 << 10);
            }
        }

        loop {
            if !self.rd_buf.is_empty() {
                let step = handler(FrameView::Batch {
                    buf: &self.rd_buf[..],
                    deprecate_eof: self.deprecate_eof,
                    seq: self.seq,
                })?;
                self.seq = step.seq;
                if step.consumed > 0 {
                    self.rd_buf.advance(step.consumed);
                }
                if step.end {
                    return Ok(false);
                }
                if step.paused {
                    return Ok(true);
                }
                // Only a >= 16 MiB multi-packet continuation takes the slow path.
                if self.rd_buf.len() >= 4 {
                    let len = u32::from_le_bytes([
                        self.rd_buf[0],
                        self.rd_buf[1],
                        self.rd_buf[2],
                        0,
                    ]) as usize;
                    if len >= 0xFF_FFFF {
                        return match self.next_row().await? {
                            Some(p) => {
                                let _ = handler(FrameView::Giant(p))?;
                                Ok(true)
                            }
                            None => Ok(false),
                        };
                    }
                }
            }
            if self.bulk_short_read {
                self.bulk_short_read = false;
                tokio::task::yield_now().await;
            }
            let min_spare = if self.rd_buf.len() >= 4 {
                let len = u32::from_le_bytes([
                    self.rd_buf[0],
                    self.rd_buf[1],
                    self.rd_buf[2],
                    0,
                ]) as usize;
                (4 + len).saturating_sub(self.rd_buf.len()).max(192 << 10)
            } else {
                192 << 10
            };
            if self.rd_buf.capacity() - self.rd_buf.len() < min_spare {
                let want = min_spare.max(WINDOW.saturating_sub(self.rd_buf.len()));
                self.rd_buf.reserve(want);
            }
            let n = self.io.read_buf(&mut self.rd_buf).await.map_err(io_err)?;
            if n == 0 {
                return Err(io_err(std::io::Error::from(
                    std::io::ErrorKind::UnexpectedEof,
                )));
            }
            self.bulk_short_read = n < (64 << 10);
        }
    }

    /// Next binary row payload, `None` at end of the resultset.
    pub(crate) async fn next_row(&mut self) -> Result<Option<&[u8]>> {
        let deprecate_eof = self.deprecate_eof;
        let p = self.read_packet().await?;
        match p.first() {
            Some(0xFF) => Err(parse_err(&p[1..])),
            // Terminator: OK-with-0xFE-header (8.0, DEPRECATE_EOF) or the
            // legacy EOF packet (≤ 5 bytes). A real row never starts 0xFE —
            // binary rows start 0x00.
            Some(0xFE) if deprecate_eof || p.len() <= 5 => Ok(None),
            Some(0x00) => Ok(Some(p)),
            _ => Err(desync("row packet header")),
        }
    }

    // ---- binlog replication ------------------------------------------------

    /// Become a replica: session dance + COM_BINLOG_DUMP from `file`:`pos`.
    /// TERMINAL — after this the connection only streams binlog events
    /// (control queries need their own connection). `server_id` must be
    /// nonzero and unique per attached replica; a heartbeat is requested so
    /// idle streams still wake the drain loop.
    pub(crate) async fn binlog_dump(
        &mut self,
        server_id: u32,
        file: &str,
        pos: u32,
        heartbeat_secs: u64,
    ) -> Result<()> {
        self.binlog_dump_flags(server_id, file, pos, 0, heartbeat_secs)
            .await
    }

    /// Variant of [`binlog_dump`](Self::binlog_dump) allowing explicit
    /// `COM_BINLOG_DUMP` flags (e.g. `0x01` = `BINLOG_DUMP_NON_BLOCK` so
    /// catch-up shard workers receive immediate EOF instead of blocking).
    pub(crate) async fn binlog_dump_flags(
        &mut self,
        server_id: u32,
        file: &str,
        pos: u32,
        flags: u16,
        heartbeat_secs: u64,
    ) -> Result<()> {
        // Mirror the server's checksum setting, heartbeat interval, and a 1 h
        // net_write_timeout (spilled tx replay pauses socket reads) in one RTT.
        let ns = heartbeat_secs.max(1) * 1_000_000_000;
        self.exec(&format!(
            "SET @master_binlog_checksum = @@global.binlog_checksum, \
             @master_heartbeat_period = {ns}, \
             @@session.net_write_timeout = 3600"
        ))
        .await?;
        self.binlog_cap = MAX_PAYLOAD.min(crate::logbased::drain::tx_buf_limit());
        self.binlog_buf = bytes::BytesMut::with_capacity(1 << 20);
        self.binlog_short_read = false;
        self.binlog_catching_up = false;
        self.seq = 0;
        let mut cmd = Vec::with_capacity(11 + file.len());
        cmd.push(0x12); // COM_BINLOG_DUMP
        cmd.extend_from_slice(&pos.to_le_bytes());
        cmd.extend_from_slice(&flags.to_le_bytes());
        cmd.extend_from_slice(&server_id.to_le_bytes());
        cmd.extend_from_slice(file.as_bytes());
        self.write_packet(&cmd).await
        // From here the sequence id runs continuously (wrapping) for the
        // connection's lifetime — read_packet's check already handles wrap.
    }

    /// Read one packet payload into a FRESH owned buffer (16MB continuations
    /// appended), for the binlog stream only. The query path keeps the reused
    /// `self.buf` + borrowed-slice shape; the binlog drain holds events across
    /// awaits, and the borrow forced mysource to copy every event — this hands
    /// out ownership instead. `read_buf` through a `limit()` fills the spare
    /// capacity WITHOUT zeroing it first (the packet body used to be memset
    /// and then immediately overwritten), and the limit guarantees we can
    /// never consume bytes of the next packet's header.
    async fn read_packet_owned(&mut self) -> Result<bytes::Bytes> {
        // One event is also bounded by the transaction cap: 1 GiB is far
        // past what a 256 MB process survives, so a large LONGBLOB row was
        // an OOM kill, not the refusal below (P2).
        self.read_packet_capped(MAX_PAYLOAD.min(crate::logbased::drain::tx_buf_limit()))
            .await
    }

    async fn read_packet_capped(&mut self, cap: usize) -> Result<bytes::Bytes> {
        use bytes::{Buf as _, BufMut};
        let mut out = bytes::BytesMut::new();
        loop {
            let mut head = [0u8; 4];
            self.read_exact_buffered(&mut head).await?;
            let len = u32::from_le_bytes([head[0], head[1], head[2], 0]) as usize;
            if head[3] != self.seq {
                return Err(desync("packet sequence"));
            }
            self.seq = self.seq.wrapping_add(1);
            let need = out.len() + len;
            if need > cap {
                return Err(Error::Transfer(format!(
                    "mysql binlog: one event is past {} MiB (APITAP_TX_BUF_BYTES, at most \
                     max_allowed_packet's 1 GiB) and this process would run out of memory \
                     holding it. Shrink the row on the source, or raise APITAP_TX_BUF_BYTES \
                     if the process has that much memory. The watermark is untouched.",
                    cap >> 20
                )));
            }
            out.reserve(len);
            if !self.rd_buf.is_empty() {
                let take = (need - out.len()).min(self.rd_buf.len());
                out.extend_from_slice(&self.rd_buf[..take]);
                self.rd_buf.advance(take);
            }
            while out.len() < need {
                let want = need - out.len();
                let n = self
                    .io
                    .read_buf(&mut (&mut out).limit(want))
                    .await
                    .map_err(io_err)?;
                if n == 0 {
                    return Err(desync("binlog stream closed mid-packet"));
                }
            }
            if len < 0xFF_FFFF {
                return Ok(out.freeze());
            }
        }
    }

    /// Synchronously pop the next complete `< 16 MiB` binlog event already
    /// sitting in `self.binlog_buf` without performing any socket I/O.
    /// Returns `Ok(None)` when fewer bytes than a complete single-packet event
    /// are currently buffered.
    pub(crate) fn pop_buffered_binlog_event(&mut self) -> Result<Option<BinlogRead>> {
        use bytes::Buf;
        if self.binlog_buf.len() < 4 {
            return Ok(None);
        }
        let cap = if self.binlog_cap > 0 {
            self.binlog_cap
        } else {
            MAX_PAYLOAD.min(crate::logbased::drain::tx_buf_limit())
        };
        let len = u32::from_le_bytes([
            self.binlog_buf[0],
            self.binlog_buf[1],
            self.binlog_buf[2],
            0,
        ]) as usize;
        if len > cap || len >= 0xFF_FFFF || self.binlog_buf.len() < 4 + len {
            return Ok(None);
        }
        if self.binlog_buf[3] != self.seq {
            return Err(desync("packet sequence"));
        }
        self.seq = self.seq.wrapping_add(1);
        let mut p = self.binlog_buf.split_to(4 + len).freeze();
        p.advance(4);
        match p.first() {
            Some(0x00) => {
                p.advance(1);
                Ok(Some(BinlogRead::Event(p)))
            }
            Some(0xFF) => Err(parse_err(&p[1..])),
            Some(0xFE) if p.len() <= 9 => Ok(Some(BinlogRead::Eof)),
            _ => Err(desync("binlog stream packet")),
        }
    }

    /// Next raw binlog event using the zero-copy 1 MiB framing window
    /// (`self.binlog_buf`) with a single `tokio::time::timeout(silence, ...)`
    /// per socket refill instead of per event, and a cached `APITAP_TX_BUF_BYTES`
    /// cap instead of locking `std::env::var` per event.
    pub(crate) async fn next_binlog_event_in(
        &mut self,
        silence: std::time::Duration,
    ) -> Result<BinlogRead> {
        use bytes::Buf;
        const WINDOW: usize = 384 << 10;
        let cap = if self.binlog_cap > 0 {
            self.binlog_cap
        } else {
            MAX_PAYLOAD.min(crate::logbased::drain::tx_buf_limit())
        };
        let cap_err = || {
            Error::Transfer(format!(
                "mysql binlog: one event is past {} MiB (APITAP_TX_BUF_BYTES, at most \
                 max_allowed_packet's 1 GiB) and this process would run out of memory \
                 holding it. Shrink the row on the source, or raise APITAP_TX_BUF_BYTES \
                 if the process has that much memory. The watermark is untouched.",
                cap >> 20
            ))
        };

        loop {
            if self.binlog_buf.len() >= 4 {
                let len = u32::from_le_bytes([
                    self.binlog_buf[0],
                    self.binlog_buf[1],
                    self.binlog_buf[2],
                    0,
                ]) as usize;
                if len > cap {
                    return Err(cap_err());
                }
                if len < 0xFF_FFFF {
                    if self.binlog_buf.len() >= 4 + len {
                        if self.binlog_buf[3] != self.seq {
                            return Err(desync("packet sequence"));
                        }
                        self.seq = self.seq.wrapping_add(1);
                        let mut p = self.binlog_buf.split_to(4 + len).freeze();
                        p.advance(4);
                        return match p.first() {
                            Some(0x00) => {
                                p.advance(1);
                                Ok(BinlogRead::Event(p))
                            }
                            Some(0xFF) => Err(parse_err(&p[1..])),
                            Some(0xFE) if p.len() <= 9 => Ok(BinlogRead::Eof),
                            _ => Err(desync("binlog stream packet")),
                        };
                    }
                } else {
                    // Rare 16 MiB continuation packet: assemble all parts cleanly.
                    let mut out = bytes::BytesMut::new();
                    loop {
                        while self.binlog_buf.len() < 4 {
                            if !self.refill_binlog_window(silence, 4 - self.binlog_buf.len(), WINDOW).await? {
                                return Ok(BinlogRead::TimedOut);
                            }
                        }
                        let plen = u32::from_le_bytes([
                            self.binlog_buf[0],
                            self.binlog_buf[1],
                            self.binlog_buf[2],
                            0,
                        ]) as usize;
                        if self.binlog_buf[3] != self.seq {
                            return Err(desync("packet sequence"));
                        }
                        self.seq = self.seq.wrapping_add(1);
                        if out.len() + plen > cap {
                            return Err(cap_err());
                        }
                        self.binlog_buf.advance(4);
                        let mut rem = plen;
                        out.reserve(plen);
                        while rem > 0 {
                            if self.binlog_buf.is_empty() {
                                if !self.refill_binlog_window(silence, rem.min(WINDOW), WINDOW).await? {
                                    return Ok(BinlogRead::TimedOut);
                                }
                            }
                            let take = rem.min(self.binlog_buf.len());
                            out.extend_from_slice(&self.binlog_buf[..take]);
                            self.binlog_buf.advance(take);
                            rem -= take;
                        }
                        if plen < 0xFF_FFFF {
                            let mut p = out.freeze();
                            return match p.first() {
                                Some(0x00) => {
                                    p.advance(1);
                                    Ok(BinlogRead::Event(p))
                                }
                                Some(0xFF) => Err(parse_err(&p[1..])),
                                Some(0xFE) if p.len() <= 9 => Ok(BinlogRead::Eof),
                                _ => Err(desync("binlog stream packet")),
                            };
                        }
                    }
                }
            }
            let min_need = if self.binlog_buf.len() >= 4 {
                let len = u32::from_le_bytes([
                    self.binlog_buf[0],
                    self.binlog_buf[1],
                    self.binlog_buf[2],
                    0,
                ]) as usize;
                (4 + len).saturating_sub(self.binlog_buf.len())
            } else {
                4 - self.binlog_buf.len()
            };
            if !self.refill_binlog_window(silence, min_need, WINDOW).await? {
                return Ok(BinlogRead::TimedOut);
            }
        }
    }

    /// Hint whether the binlog drain is actively catching up behind `stop_line`:
    /// while true, `refill_binlog_window` skips the 5 ms steady-state coalescing
    /// sleep so short reads never stall catch-up throughput.
    #[inline]
    pub(crate) fn set_binlog_catching_up(&mut self, catching_up: bool) {
        self.binlog_catching_up = catching_up;
    }

    async fn refill_binlog_window(
        &mut self,
        silence: std::time::Duration,
        min_need: usize,
        window: usize,
    ) -> Result<bool> {
        // Drain any residual bytes sitting in rd_buf from pre-dump commands.
        if !self.rd_buf.is_empty() {
            self.binlog_buf.extend_from_slice(&self.rd_buf);
            self.rd_buf.clear();
            return Ok(true);
        }
        // Coalesce tiny steady-state packets (5 ms) ONLY when not catching up,
        // the window drained, AND the previous read was short (< 64 KiB).
        if !self.binlog_catching_up && self.binlog_buf.is_empty() && self.binlog_short_read {
            tokio::time::sleep(std::time::Duration::from_micros(5_000)).await;
        }
        let target_spare = min_need.max(window);
        if self.binlog_buf.capacity() - self.binlog_buf.len() < min_need.max(64 << 10) {
            self.binlog_buf.reserve(target_spare);
        }
        let n = match tokio::time::timeout(silence, self.io.read_buf(&mut self.binlog_buf)).await {
            Ok(r) => r.map_err(io_err)?,
            Err(_) => return Ok(false),
        };
        if n == 0 {
            return Err(desync("binlog stream closed mid-packet"));
        }
        self.binlog_short_read = n < (64 << 10);
        Ok(true)
    }

    /// Next raw binlog event: the full event bytes (19-byte header + body,
    /// checksum still attached — the decoder strips it per the session's
    /// algorithm). `None` only in non-block mode; ERR packets become errors.
    /// Owned `Bytes`: the drain buffers events across windows, and handing
    /// ownership out deletes the copy-per-event it used to make.
    pub(crate) async fn next_binlog_event(&mut self) -> Result<Option<bytes::Bytes>> {
        let p = self.read_packet_owned().await?;
        match p.first() {
            Some(0x00) => Ok(Some(p.slice(1..))),
            Some(0xFF) => Err(parse_err(&p[1..])),
            Some(0xFE) if p.len() <= 9 => Ok(None),
            _ => Err(desync("binlog stream packet")),
        }
    }

    /// The first column of the first row of a one-column SELECT, as text
    /// (`None` for SQL NULL or no row). For the few control questions the
    /// binlog connection must answer about ITSELF before it dumps.
    pub(crate) async fn query_text(&mut self, sql: &str) -> Result<Option<String>> {
        let (stmt, ncols) = self.prepare(sql).await?;
        if ncols != 1 {
            return Err(desync("query_text wants one column"));
        }
        self.execute(stmt).await?;
        let mut out = None;
        let mut first = true;
        while let Some(row) = self.next_row().await? {
            if !first {
                continue;
            }
            first = false;
            // [0x00][null bitmap: (1 + 7 + 2) / 8 = 1 byte][lenenc value]
            let null = row.get(1).ok_or_else(|| desync("short text row"))? & 0b100 != 0;
            if !null {
                let body = row.get(2..).ok_or_else(|| desync("short text row"))?;
                let (n, w) = lenenc(body)?;
                let v = body
                    .get(w..w + n as usize)
                    .ok_or_else(|| desync("short text value"))?;
                out = Some(String::from_utf8_lossy(v).into_owned());
            }
        }
        self.stmt_close(stmt).await?;
        Ok(out)
    }

    /// COM_STMT_CLOSE — fire and forget (no server response).
    pub(crate) async fn stmt_close(&mut self, stmt_id: u32) -> Result<()> {
        self.seq = 0;
        let mut cmd = [0u8; 5];
        cmd[0] = 0x19;
        cmd[1..5].copy_from_slice(&stmt_id.to_le_bytes());
        self.write_packet(&cmd).await
    }

    /// COM_QUIT — polite hangup for the canary connection.
    pub(crate) async fn quit(mut self) {
        self.seq = 0;
        let _ = self.write_packet(&[0x01]).await;
    }
}

/// Borrowed event slice from [`FlatBinlogReader`] (zero `BytesMut::split_to`,
/// zero atomic refcounts, zero per-event heap allocation).
pub(crate) enum FlatBinlogEvent<'a> {
    Event(&'a [u8]),
    Eof,
    TimedOut,
}

/// Zero-atomic flat-buffer MySQL binlog packet reader backed by a single reused
/// `512 KiB` `Vec<u8>`. Avoids `700 MiB` of `BytesMut` reallocation and
/// page-fault churn on high-speed parallel binlog catch-up streams.
pub(crate) struct FlatBinlogReader {
    buf: Vec<u8>,
    pos: usize,
    carry: Vec<u8>,
}

impl FlatBinlogReader {
    pub(crate) fn new(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap.max(64 << 10)),
            pos: 0,
            carry: Vec::new(),
        }
    }

    async fn refill(
        &mut self,
        w: &mut MyWire,
        silence: std::time::Duration,
        min_need: usize,
    ) -> Result<bool> {
        if self.pos > 0 {
            let rem = self.buf.len() - self.pos;
            if rem == 0 {
                self.buf.clear();
            } else {
                self.buf.copy_within(self.pos.., 0);
                self.buf.truncate(rem);
            }
            self.pos = 0;
        }
        if !w.rd_buf.is_empty() {
            self.buf.extend_from_slice(&w.rd_buf);
            w.rd_buf.clear();
            return Ok(true);
        }
        if !w.binlog_buf.is_empty() {
            self.buf.extend_from_slice(&w.binlog_buf);
            w.binlog_buf.clear();
            return Ok(true);
        }
        let want = min_need.max(256 << 10);
        if self.buf.capacity() - self.buf.len() < min_need.max(64 << 10) {
            self.buf.reserve(want);
        }
        let n = match tokio::time::timeout(silence, w.io.read_buf(&mut self.buf)).await {
            Ok(r) => r.map_err(io_err)?,
            Err(_) => return Ok(false),
        };
        if n == 0 {
            return Err(desync("binlog stream closed mid-packet"));
        }
        Ok(true)
    }

    /// Read the next binlog event as a borrowed `&[u8]` slice directly inside
    /// `self.buf` (or `self.carry` for rare `>= 16 MiB` multi-packet events).
    pub(crate) async fn next_event<'a>(
        &'a mut self,
        w: &mut MyWire,
        silence: std::time::Duration,
    ) -> Result<FlatBinlogEvent<'a>> {
        let cap = if w.binlog_cap > 0 {
            w.binlog_cap
        } else {
            MAX_PAYLOAD.min(crate::logbased::drain::tx_buf_limit())
        };
        loop {
            let avail = self.buf.len() - self.pos;
            if avail >= 4 {
                let p = self.pos;
                let len = u32::from_le_bytes([
                    self.buf[p],
                    self.buf[p + 1],
                    self.buf[p + 2],
                    0,
                ]) as usize;
                if len > cap {
                    return Err(Error::Transfer(format!(
                        "mysql binlog: one event is past {} MiB (APITAP_TX_BUF_BYTES)",
                        cap >> 20
                    )));
                }
                if len < 0xFF_FFFF {
                    if avail >= 4 + len {
                        if self.buf[p + 3] != w.seq {
                            return Err(desync("packet sequence"));
                        }
                        w.seq = w.seq.wrapping_add(1);
                        let start = p + 4;
                        let end = start + len;
                        self.pos = end;
                        let payload = &self.buf[start..end];
                        return match payload.first() {
                            Some(0x00) => Ok(FlatBinlogEvent::Event(&payload[1..])),
                            Some(0xFF) => Err(parse_err(&payload[1..])),
                            Some(0xFE) if payload.len() <= 9 => Ok(FlatBinlogEvent::Eof),
                            _ => Err(desync("binlog stream packet")),
                        };
                    }
                    let need = (4 + len) - avail;
                    if !self.refill(w, silence, need).await? {
                        return Ok(FlatBinlogEvent::TimedOut);
                    }
                    continue;
                }
                // Rare >= 16 MiB continuation packet: assemble into `self.carry`.
                self.carry.clear();
                loop {
                    while self.buf.len() - self.pos < 4 {
                        let need = 4 - (self.buf.len() - self.pos);
                        if !self.refill(w, silence, need).await? {
                            return Ok(FlatBinlogEvent::TimedOut);
                        }
                    }
                    let hp = self.pos;
                    let plen = u32::from_le_bytes([
                        self.buf[hp],
                        self.buf[hp + 1],
                        self.buf[hp + 2],
                        0,
                    ]) as usize;
                    if self.buf[hp + 3] != w.seq {
                        return Err(desync("packet sequence"));
                    }
                    w.seq = w.seq.wrapping_add(1);
                    if self.carry.len() + plen > cap {
                        return Err(Error::Transfer(format!(
                            "mysql binlog: one event is past {} MiB (APITAP_TX_BUF_BYTES)",
                            cap >> 20
                        )));
                    }
                    self.pos += 4;
                    let mut rem = plen;
                    self.carry.reserve(plen);
                    while rem > 0 {
                        if self.pos == self.buf.len() {
                            if !self.refill(w, silence, rem.min(256 << 10)).await? {
                                return Ok(FlatBinlogEvent::TimedOut);
                            }
                        }
                        let take = rem.min(self.buf.len() - self.pos);
                        self.carry
                            .extend_from_slice(&self.buf[self.pos..self.pos + take]);
                        self.pos += take;
                        rem -= take;
                    }
                    if plen < 0xFF_FFFF {
                        return match self.carry.first() {
                            Some(0x00) => Ok(FlatBinlogEvent::Event(&self.carry[1..])),
                            Some(0xFF) => Err(parse_err(&self.carry[1..])),
                            Some(0xFE) if self.carry.len() <= 9 => Ok(FlatBinlogEvent::Eof),
                            _ => Err(desync("binlog stream packet")),
                        };
                    }
                }
            }
            let need = 4 - avail;
            if !self.refill(w, silence, need).await? {
                return Ok(FlatBinlogEvent::TimedOut);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn over(io: tokio::io::DuplexStream) -> MyWire {
        MyWire {
            io: Box::new(io) as IoBox,
            rd_buf: bytes::BytesMut::new(),
            bulk_short_read: false,
            is_tls: false,
            tls_buf: Vec::new(),
            tls_pos: 0,
            tls_len: 0,
            seq: 0,
            buf: Vec::new(),
            deprecate_eof: true,
            fd: -1,
            server_version: String::new(),
            connection_id: 0,
            binlog_buf: bytes::BytesMut::new(),
            binlog_cap: 0,
            binlog_short_read: false,
            binlog_catching_up: false,
        }
    }

    /// P2: a binlog payload past the cap is refused at the header that
    /// crosses it, before its body is buffered; one under it assembles.
    #[tokio::test]
    async fn a_binlog_payload_past_the_cap_is_refused_before_it_is_buffered() {
        use tokio::io::AsyncWriteExt;
        let (mut peer, ours) = tokio::io::duplex(1 << 16);
        let mut w = over(ours);
        // A 16 MB continuation header: nothing behind it is ever read.
        peer.write_all(&[0xFF, 0xFF, 0xFF, 0]).await.unwrap();
        drop(peer); // an uncapped reader would fail on EOF, not hang
        let e = w.read_packet_capped(1 << 20).await.unwrap_err().to_string();
        assert!(e.contains("APITAP_TX_BUF_BYTES"), "{e}");

        let (mut peer, ours) = tokio::io::duplex(1 << 16);
        let mut w = over(ours);
        peer.write_all(&[3, 0, 0, 0, b'a', b'b', b'c'])
            .await
            .unwrap();
        assert_eq!(&w.read_packet_capped(1 << 20).await.unwrap()[..], b"abc");
    }

    /// Live binlog-protocol probe — the layout questions the manuals leave
    /// fuzzy (checksum on the FDE and on artificial events, heartbeat
    /// framing, event-header fields) answered by a real server before
    /// mybinlog.rs commits to them:
    ///
    ///   MY_URL=mysql://root:bench@127.0.0.1:3307/bench \
    ///   cargo test -p apitap-core binlog_probe_live -- --ignored --nocapture
    #[test]
    #[ignore]
    fn binlog_probe_live() {
        let url = std::env::var("MY_URL").expect("set MY_URL");
        let name = |t: u8| match t {
            2 => "QUERY",
            4 => "ROTATE",
            15 => "FORMAT_DESCRIPTION",
            16 => "XID",
            19 => "TABLE_MAP",
            27 => "HEARTBEAT",
            30 => "WRITE_ROWS_v2",
            31 => "UPDATE_ROWS_v2",
            32 => "DELETE_ROWS_v2",
            33 => "GTID",
            34 => "ANONYMOUS_GTID",
            35 => "PREVIOUS_GTIDS",
            40 => "TRANSACTION_PAYLOAD",
            41 => "HEARTBEAT_V2",
            _ => "?",
        };
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                // Control connection: coordinates + traffic generation.
                let pool = sqlx::mysql::MySqlPoolOptions::new()
                    .max_connections(2)
                    .connect(&url)
                    .await
                    .expect("control pool");
                let row: (String, u64, String, String, String) =
                    sqlx::query_as("SHOW MASTER STATUS")
                        .fetch_one(&pool)
                        .await
                        .expect("master status");
                let (file, pos) = (row.0, row.1 as u32);
                println!("== coordinates {file}:{pos}");

                let gen = {
                    let pool = pool.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(std::time::Duration::from_millis(700)).await;
                        for sql in [
                            "DROP TABLE IF EXISTS bench.cdc_probe",
                            "CREATE TABLE bench.cdc_probe (id INT PRIMARY KEY, v VARCHAR(300), d DECIMAL(12,4), ts TIMESTAMP(6) NULL, b TINYINT(1))",
                            "INSERT INTO bench.cdc_probe VALUES (1, REPEAT('x',260), 1234.5678, '2026-08-05 01:02:03.000004', 1)",
                            "UPDATE bench.cdc_probe SET v='updated', d=NULL WHERE id=1",
                            "DELETE FROM bench.cdc_probe WHERE id=1",
                        ] {
                            sqlx::query(sql).execute(&pool).await.expect(sql);
                        }
                    })
                };

                let mut w = MyWire::connect(&url).await.expect("replica connect");
                w.binlog_dump(0x6170_6901, &file, pos, 2)
                    .await
                    .expect("binlog dump");
                println!("== streaming");

                let end = std::time::Instant::now() + std::time::Duration::from_secs(15);
                let mut n = 0;
                while std::time::Instant::now() < end && n < 80 {
                    let ev = tokio::time::timeout(
                        std::time::Duration::from_secs(6),
                        w.next_binlog_event(),
                    )
                    .await;
                    let e = match ev {
                        Err(_) => {
                            println!("-- 6s idle, no heartbeat");
                            continue;
                        }
                        Ok(r) => match r.expect("event") {
                            Some(e) => e.to_vec(),
                            None => {
                                println!("== EOF");
                                break;
                            }
                        },
                    };
                    n += 1;
                    assert!(e.len() >= 19, "short event {}: {:02x?}", e.len(), e);
                    let ts = u32::from_le_bytes(e[0..4].try_into().unwrap());
                    let typ = e[4];
                    let declared = u32::from_le_bytes(e[9..13].try_into().unwrap());
                    let log_pos = u32::from_le_bytes(e[13..17].try_into().unwrap());
                    let flags = u16::from_le_bytes(e[17..19].try_into().unwrap());
                    println!(
                        "[{n:02}] {:<20} ts={ts} declared={declared} actual={} log_pos={log_pos} flags={flags:#06x} tail={:02x?}",
                        name(typ),
                        e.len(),
                        &e[e.len() - 4..]
                    );
                    if typ == 15 {
                        println!(
                            "     FDE binlog_ver={} header_len={} alg_byte@[len-5]={} (declared==actual? {})",
                            u16::from_le_bytes(e[19..21].try_into().unwrap()),
                            e[19 + 2 + 50 + 4],
                            e[e.len() - 5],
                            declared as usize == e.len()
                        );
                    }
                    if typ == 4 {
                        println!(
                            "     ROTATE artificial={} pos={} name={:?}",
                            ts == 0,
                            u64::from_le_bytes(e[19..27].try_into().unwrap()),
                            String::from_utf8_lossy(&e[27..e.len() - 4])
                        );
                    }
                }
                gen.await.expect("traffic");
                println!("== {n} events seen");
                assert!(n > 0, "no events streamed");
            });
    }

    #[test]
    fn lenenc_all_widths() {
        assert_eq!(lenenc(&[0x2a]).unwrap(), (42, 1));
        assert_eq!(lenenc(&[0xFA]).unwrap(), (250, 1));
        assert_eq!(lenenc(&[0xFC, 0x10, 0x27]).unwrap(), (10_000, 3));
        assert_eq!(lenenc(&[0xFD, 0x40, 0x42, 0x0F]).unwrap(), (1_000_000, 4));
        assert_eq!(
            lenenc(&[0xFE, 0, 0x10, 0xA5, 0xD4, 0xE8, 0, 0, 0]).unwrap(),
            (1_000_000_000_000, 9)
        );
        assert!(lenenc(&[0xFB]).is_err());
        assert!(lenenc(&[]).is_err());
    }

    #[test]
    fn scrambles_are_involutive_xors_of_the_documented_hashes() {
        // The formulas are XORs of hash chains — verify both directions
        // recover the first hash, which is what the server checks.
        let nonce: Vec<u8> = (1..=20).collect();
        let s = scramble_sha2("bench", &nonce);
        let h1 = Sha256::digest(b"bench");
        let h2 = Sha256::digest(h1);
        let mut h3 = Sha256::new();
        h3.update(h2);
        h3.update(&nonce);
        let h3 = h3.finalize();
        let recovered: Vec<u8> = s.iter().zip(h3.iter()).map(|(a, b)| a ^ b).collect();
        assert_eq!(recovered.as_slice(), h1.as_slice());
        assert_eq!(s.len(), 32);

        let s = scramble_native("bench", &nonce);
        assert_eq!(s.len(), 20);
        assert!(scramble_sha2("", &nonce).is_empty());
    }

    #[test]
    fn err_packet_parses_code_and_message() {
        let mut b = vec![0x28, 0x04]; // 1064
        b.extend_from_slice(b"#42000syntax error");
        let e = parse_err(&b);
        let msg = format!("{e}");
        assert!(msg.contains("1064"), "{msg}");
        assert!(msg.contains("syntax error"), "{msg}");
    }

    #[test]
    fn url_parse_decodes_credentials_and_gates_tls() {
        let i =
            parse_my_url("mysql://ro%40ot:p%23w@db.example:3307/bench?ssl-mode=disabled").unwrap();
        assert_eq!(i.user, "ro@ot");
        assert_eq!(i.password, "p#w");
        assert_eq!(i.port, 3307);
        assert_eq!(i.db, "bench");
        assert!(matches!(i.ssl, SslPref::Disabled));
        // Same for the MySQL client: brackets off, or the connect is a DNS
        // lookup of a literal "[…]" string.
        let i6 = parse_my_url("mysql://u:p@[2001:db8::1]:3307/bench").unwrap();
        assert_eq!((i6.host.as_str(), i6.port), ("2001:db8::1", 3307));
        assert_eq!(parse_my_url("mysql://u:p@h/bench").unwrap().host, "h");
        // required is now spoken natively (encrypt, no verification)…
        let i = parse_my_url("mysql://u:p@h/db?ssl-mode=required").unwrap();
        assert!(matches!(i.ssl, SslPref::Required));
        // …and no ssl-mode means preferred, like the mainline client — but
        // the client knows nobody ASKED, so a cleartext fallback stays quiet.
        let i = parse_my_url("mysql://u:p@h/db").unwrap();
        assert_eq!(i.ssl, SslPref::Preferred { explicit: false });
        let i = parse_my_url("mysql://u:p@h/db?ssl-mode=preferred").unwrap();
        assert_eq!(i.ssl, SslPref::Preferred { explicit: true });
        // verify_identity is spoken natively now: chain AND hostname.
        let i = parse_my_url("mysql://u:p@h/db?ssl-mode=verify_identity").unwrap();
        assert_eq!(i.ssl, SslPref::VerifyIdentity);
        assert!(i.ssl.verifies());
        assert!(!SslPref::Required.verifies());
        // MySQL writes it with an underscore; a hyphen is the same mode.
        assert_eq!(
            parse_my_url("mysql://u:p@h/db?ssl-mode=VERIFY-IDENTITY")
                .unwrap()
                .ssl,
            SslPref::VerifyIdentity
        );
        // verify_ca checks the chain but NOT the hostname, which rustls cannot
        // express — refused by name rather than silently moved either way.
        assert!(parse_my_url("mysql://u:p@h/db?ssl-mode=verify_ca").is_err());
        // P2-9: ssl-ca (and its aliases) reaches the raw plane.
        let ci =
            parse_my_url("mysql://u:p@h/db?ssl-mode=verify_identity&ssl-ca=/etc/ca.pem").unwrap();
        assert_eq!(ci.ssl_ca.as_deref(), Some("/etc/ca.pem"));
        let ci = parse_my_url("mysql://u:p@h/db?sslrootcert=/x.pem").unwrap();
        assert_eq!(ci.ssl_ca.as_deref(), Some("/x.pem"));
        assert!(parse_my_url("mysql://u:p@h/db?ssl-mode=whatever").is_err());
    }

    /// HandshakeV10 builder for the truncation fuzz: proto 10, version
    /// "8.0.0", thread id, 8B nonce-1, filler, caps low, charset, status,
    /// caps high, auth len, 10B reserved, 12B nonce-2 + NUL, plugin name.
    fn hs_sample(secure: bool, plugin_auth: bool) -> Vec<u8> {
        let mut p = vec![10];
        p.extend_from_slice(b"8.0.0\0");
        p.extend_from_slice(&42u32.to_le_bytes());
        p.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 0]);
        let mut low = (CLIENT_PROTOCOL_41) as u16;
        if secure {
            low |= CLIENT_SECURE_CONNECTION as u16;
        }
        p.extend_from_slice(&low.to_le_bytes());
        p.push(45);
        p.extend_from_slice(&2u16.to_le_bytes());
        let mut high = 0u16;
        if plugin_auth {
            high |= (CLIENT_PLUGIN_AUTH >> 16) as u16;
        }
        p.extend_from_slice(&high.to_le_bytes());
        p.push(21);
        p.extend_from_slice(&[0u8; 10]);
        p.extend_from_slice(&[9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 0]);
        p.extend_from_slice(b"caching_sha2_password\0");
        p
    }

    /// P1-9: every truncation of a handshake must return Ok or Err — never
    /// panic. The old guard checked `pos + 3` where the fixed block reads
    /// six bytes, and the plugin tail sliced `p[pos..]` with `pos` possibly
    /// past the end. Both shapes are in the samples (with and without
    /// CLIENT_SECURE_CONNECTION).
    #[test]
    fn any_truncated_handshake_errors_instead_of_panicking() {
        for secure in [true, false] {
            for plugin_auth in [true, false] {
                let sample = hs_sample(secure, plugin_auth);
                for cut in 0..sample.len() {
                    let _ = parse_handshake(&sample[..cut]);
                }
                let hs = parse_handshake(&sample).unwrap();
                assert!(hs.caps & CLIENT_PROTOCOL_41 != 0);
                if secure && plugin_auth {
                    // The full extended block: the named plugin is read.
                    assert_eq!(hs.plugin, "caching_sha2_password");
                } else {
                    // Without both caps the parser never reads the plugin
                    // bytes (the sample keeps them, which is exactly what a
                    // cap-inconsistent truncation looks like) — the name
                    // defaults and is never empty.
                    assert!(!hs.plugin.is_empty());
                }
            }
        }
    }

    #[test]
    fn handshake_parses_caps_nonce_and_plugin() {
        // A minimal HandshakeV10: proto 10, version "8.0.0", thread id,
        // 8B nonce-1, filler, caps low (PROTOCOL_41|SSL|SECURE), charset,
        // status, caps high (PLUGIN_AUTH|DEPRECATE_EOF), auth len 21,
        // 10B reserved, 12B nonce-2 + NUL, plugin name.
        let mut p = vec![10];
        p.extend_from_slice(b"8.0.0\0");
        p.extend_from_slice(&42u32.to_le_bytes());
        p.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 0]);
        let low = (CLIENT_PROTOCOL_41 | CLIENT_SSL | CLIENT_SECURE_CONNECTION) as u16;
        p.extend_from_slice(&low.to_le_bytes());
        p.push(45);
        p.extend_from_slice(&2u16.to_le_bytes());
        let high = ((CLIENT_PLUGIN_AUTH | CLIENT_DEPRECATE_EOF) >> 16) as u16;
        p.extend_from_slice(&high.to_le_bytes());
        p.push(21);
        p.extend_from_slice(&[0u8; 10]);
        p.extend_from_slice(&[9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 0]);
        p.extend_from_slice(b"caching_sha2_password\0");
        let hs = parse_handshake(&p).unwrap();
        assert_eq!(hs.nonce, (1..=20).collect::<Vec<u8>>());
        assert_eq!(hs.plugin, "caching_sha2_password");
        assert!(hs.caps & CLIENT_SSL != 0);
        assert!(hs.caps & CLIENT_DEPRECATE_EOF != 0);
    }

    #[test]
    fn parse_handshake_extracts_connection_id() {
        let mut p = vec![10];
        p.extend_from_slice(b"8.0.36\0");
        p.extend_from_slice(&0x1234_5678u32.to_le_bytes());
        p.extend_from_slice(&[1, 2, 3, 4, 5, 6, 7, 8, 0]);
        p.extend_from_slice(&(CLIENT_PROTOCOL_41 as u16).to_le_bytes());
        let hs = parse_handshake(&p).unwrap();
        assert_eq!(hs.server_version, "8.0.36");
        assert_eq!(hs.connection_id, 0x1234_5678);
    }
}
