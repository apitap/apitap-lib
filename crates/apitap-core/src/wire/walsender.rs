//! Minimal Postgres WALSENDER client — the replication connection
//! `mode="log_based"` drains. Hand-rolled like the SigV4 and Iceberg-REST
//! layers: mainline drivers can't open `replication=database` sessions, and
//! the protocol surface we need is small and frozen — startup + auth
//! (SCRAM-SHA-256 / md5 / cleartext), simple query (the replication grammar:
//! IDENTIFY_SYSTEM, CREATE_REPLICATION_SLOT, START_REPLICATION), and
//! CopyBoth framing (XLogData in, standby-status-update out).
//!
//! Regular SQL (state reads, prechecks) stays on sqlx over normal
//! connections; this type is used ONLY for the walsender session.
//!
//! TLS is terminated here, before the startup message, through the Postgres
//! SSLRequest handshake. `sslmode` means what it means in libpq: `disable`
//! never encrypts, `prefer` tries and says so out loud if the server refuses,
//! `require` encrypts WITHOUT verifying the certificate (libpq's own meaning
//! — most managed instances present a self-signed one), and `verify-full`
//! checks the chain against the bundled trust anchors and the hostname
//! against the certificate. The transport is an enum rather than a boxed
//! trait object so the cleartext read path keeps the concrete call this whole
//! module exists to preserve.

use crate::error::{Error, Result};
use crate::wire::pgoutput::lsn_to_string;
use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use bytes::Buf as _;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::str::FromStr;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
// rustls comes through tokio-rustls so the two can never disagree on version.
use tokio_rustls::rustls;

/// Microseconds between the Unix and Postgres (2000-01-01) epochs.
const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;

/// The socket rides as SPLIT halves so the CopyBoth read side can be scanned
/// synchronously by the drain (TCP is full-duplex — standby writes never
/// contend). The 0.59/0.60 shape put the read half in a pump task behind an
/// mpsc channel; at the <=0.6-core quota that is the runtime the CDC drain
/// actually runs on, the channel hop and the per-frame `read_exact` are pure
/// overhead — measured as the per-change wall of the 3M/min design
/// (2026-10-08 §4.1, L1b). The read half is now one owned 1 MiB window
/// scanned in place (`FrameScanner` below).
pub(crate) struct Walsender {
    /// Read half — owned directly; the scanner borrows it per refill and
    /// simple queries read it directly outside CopyBoth.
    rd: Option<BufReader<PgRead>>,
    wr: BufWriter<PgWrite>,
    /// Set once START_REPLICATION enters CopyBoth mode.
    copying: bool,
    /// COPY OUT reached ReadyForQuery (`copy_out_next` state).
    copy_eof: bool,
    /// OWNED sliding window for the framed COPY plane: consumed prefix
    /// compacts away, refills APPEND (and grow past the target when one
    /// element is larger than the window — the property the fill_buf lease
    /// could not give, where zero-progress re-leases spun forever).
    co_win: Vec<u8>,
    co_win_pos: usize,
    /// COPY OUT frame-scan state, carried across `fill_buf` windows: a
    /// partially-read message header, and how many payload bytes of the
    /// current message remain (to copy for 'd' / to skip for the rest).
    co_head: [u8; 5],
    co_head_len: u8,
    co_tag: u8,
    co_left: usize,
    /// ErrorResponse body accumulates here ('E' payload spans windows too).
    co_err: Vec<u8>,
    /// The CopyBoth read half's window scanner, `Some` exactly while
    /// `copying`.
    scan: Option<FrameScanner>,
    /// Whether THIS CopyBoth session actually negotiated `binary 'true'`
    /// (the v2b START_REPLICATION entered copy mode) — the CDC drain reads
    /// it to decide whether tuple cells are send-format bytes (RowBinary
    /// destination bodies) or text. A pre-14 server falls back to text and
    /// this stays false.
    stream_binary: bool,
    /// The lsn the last standby status reported; a keepalive request
    /// repeats it so a ping never confirms anything new.
    reported: u64,
    /// The socket's descriptor (-1 off Unix): a read-lane connection sizes
    /// its receive buffer after the startup exchange ([`crate::rcvbuf`]).
    fd: i32,
    host: String,
    port: u16,
    cancel_key: Option<(i32, i32)>,
}

/// The CopyBoth read half, scanned synchronously over one owned window
/// (design 2026-10-08 §4.1, L1b). The 0.60 shape paid, per WAL frame: one
/// `BytesMut::with_capacity` + two `read_exact` awaits in the pump task, one
/// mpsc hop and one semaphore permit. Here a 1 MiB window is filled by one
/// `read_buf` syscall, and frames are handed out as `split_to` slices of that
/// window — no per-frame allocation, no task, no channel. A frame cut by the
/// window edge carries only its fragment into the next fill (the tail stays
/// in place; `BytesMut::reserve` copies just it when growth is needed), and
/// the half-open silence budget costs one timer per refill instead of one per
/// event.
pub(crate) struct FrameScanner {
    /// Unconsumed bytes: the partial frame tail plus whatever whole frames
    /// the consumer has not taken. Split-off frames keep the allocation
    /// alive by refcount, so handing slices out never invalidates them.
    win: bytes::BytesMut,
    /// When the current wait for bytes began; `None` while bytes flow. The
    /// silence deadline is anchored here, across the pings sent inside it.
    quiet_since: Option<std::time::Instant>,
    silence: std::time::Duration,
    /// How long a read may wait before the caller asks the server for a
    /// keepalive (N10): half the silence budget, at most 30 s.
    ping: std::time::Duration,
    coalesce_us: u64,
    /// True when the last socket read returned `< 64 KiB` (live steady-state
    /// trickle); false during full-speed catch-up so backlogs never sleep.
    short_read: bool,
}

/// The scan window's fill target: one syscall per ~1 MiB instead of one per
/// ~1 KB frame. Memory is 1-2 allocations of this size per slot, fixed.
const SCAN_WINDOW: usize = 1 << 20;

impl FrameScanner {
    pub(crate) fn new() -> Self {
        Self {
            win: bytes::BytesMut::with_capacity(SCAN_WINDOW),
            quiet_since: None,
            silence: crate::logbased::drain::silence_budget(),
            ping: ping_interval(crate::logbased::drain::silence_budget()),
            coalesce_us: read_coalesce_us(),
            short_read: false,
        }
    }

    /// One whole frame if the window holds one; `None` when it needs a
    /// refill. The announced length is validated against the 1 GB protocol
    /// cap BEFORE anything waits on the payload — a hostile length must not
    /// grow the window.
    fn step(&mut self) -> Result<Option<(u8, bytes::Bytes)>> {
        let w = &self.win[..];
        if w.len() < 5 {
            return Ok(None);
        }
        let len = u32::from_be_bytes(w[1..5].try_into().unwrap()) as usize;
        if !(4..=MAX_FRAME).contains(&len) {
            return Err(Error::Transfer(format!(
                "walsender: message announces {len} bytes, past the 1 GB \
                 protocol limit — the peer on this socket is not answering \
                 the Postgres frontend protocol"
            )));
        }
        let total = 1 + len;
        if w.len() < total {
            return Ok(None);
        }
        let mut f = self.win.split_to(total).freeze();
        let tag = f[0];
        // Pointer bump past the 5-byte header (tag + length), not a second
        // handle: the body stays a slice of the same window allocation.
        f.advance(5);
        Ok(Some((tag, f)))
    }

    /// Refill the window: drain the BufReader's own buffer first (the
    /// startup handshake may have left bytes there), else one socket read
    /// into spare capacity. Bounded by the silence budget — the one timer
    /// per refill that keeps the half-open guarantee (G0.5). `false` when a
    /// ping interval passed with nothing to read.
    async fn refill_stream<R: tokio::io::AsyncRead + Unpin>(
        &mut self,
        rd: &mut BufReader<R>,
        is_tls: bool,
    ) -> Result<bool> {
        let buffered = {
            let b = rd.buffer();
            if b.is_empty() {
                0
            } else {
                self.win.extend_from_slice(b);
                b.len()
            }
        };
        if buffered > 0 {
            rd.consume(buffered);
            self.quiet_since = None;
            return Ok(true);
        }
        // Coalesce tiny steady-state packets ONLY when the window drained AND
        // the previous socket read was short, so carried partial WAL frames
        // and full-speed backlogs never incur extra 5 ms timer sleeps.
        if self.coalesce_us > 0 && self.win.is_empty() && self.short_read {
            tokio::time::sleep(std::time::Duration::from_micros(self.coalesce_us)).await;
        }
        // Ensure at least 64 KiB of spare capacity before `read_buf` so the
        // tail of a 1 MiB BytesMut never chops kernel TCP buffers into tiny
        // sub-KB reads.
        if self.win.capacity() - self.win.len() < (64 << 10) {
            self.win.reserve(SCAN_WINDOW);
        }
        let silent = || {
            Error::Transfer(format!(
                "log_based: replication stream silent for {}s — the source \
                 answered no keepalive request (half-open connection?); \
                 aborting at the last committed watermark \
                 (APITAP_REPLICATION_SILENCE_SECS sets the budget)",
                self.silence.as_secs()
            ))
        };
        // The budget times the READ itself, from its start (MASTER M-22):
        // the old deadline was anchored at the last refill, so any consumer
        // (apply) slower than the budget made the NEXT refill fail "silent
        // for 120s" without reading a byte — a BigQuery MERGE or an Iceberg
        // commit is enough, and follow then dies at the first slow apply. A
        // read parked for the whole budget still means a half-open socket,
        // which is the detection that matters.
        //
        // The budget is not left to the server's own keepalives (N10): with
        // wal_sender_timeout = 0 it sends none, past 240 s its pings are
        // further apart than 120 s, and while it decodes WAL for tables we
        // do not track it says nothing at all. Every ping interval of quiet
        // returns `false`, the caller sends a status asking for a reply, and
        // only a server that answers none of them for the budget is dead.
        let since = *self.quiet_since.get_or_insert_with(std::time::Instant::now);
        let left = self.silence.saturating_sub(since.elapsed());
        if left.is_zero() {
            return Err(silent());
        }
        let n = match tokio::time::timeout(
            left.min(self.ping),
            read_into_window(rd.get_mut(), &mut self.win, is_tls),
        )
        .await
        {
            Ok(r) => r.map_err(io_err)?,
            Err(_) if since.elapsed() >= self.silence => return Err(silent()),
            Err(_) => return Ok(false),
        };
        if n == 0 {
            return Err(Error::Transfer(
                "walsender: stream ended unexpectedly".into(),
            ));
        }
        // On TLS (`PgRead::Tls`), `read_into_window` drains all already-ready
        // TLS records up to `SCAN_WINDOW`, so `n < 16 KiB` only holds when the
        // socket genuinely went `Poll::Pending` during a live steady trickle.
        let short_thresh = if is_tls { 16 << 10 } else { 64 << 10 };
        self.short_read = n < short_thresh;
        self.quiet_since = None;
        Ok(true)
    }

    /// The next raw frame, refilling as needed; `None` when the stream has
    /// been quiet for a ping interval and the caller should ask the server
    /// for a keepalive. Cancel-safe: a `read_buf` future dropped by a timeout
    /// has consumed nothing, and the next call resumes the same frame.
    pub(crate) async fn next_raw(
        &mut self,
        rd: &mut BufReader<PgRead>,
    ) -> Result<Option<(u8, bytes::Bytes)>> {
        let is_tls = matches!(rd.get_ref(), PgRead::Tls(_));
        self.next_raw_from(rd, is_tls).await
    }

    async fn next_raw_from<R: tokio::io::AsyncRead + Unpin>(
        &mut self,
        rd: &mut BufReader<R>,
        is_tls: bool,
    ) -> Result<Option<(u8, bytes::Bytes)>> {
        loop {
            if let Some(f) = self.step()? {
                return Ok(Some(f));
            }
            if !self.refill_stream(rd, is_tls).await? {
                return Ok(None);
            }
        }
    }
}

/// Read into `win`. Over plaintext TCP a single `read_buf` already pulls up to
/// spare capacity from the kernel; over TLS (`tokio_rustls`), `poll_read`
/// yields at most ONE TLS record per poll, and Postgres `walsender` flushes
/// each ~500 B `XLogData` row as its own TLS record. Without draining the
/// already-ready records in the same refill, every single row triggers
/// `short_read = true` and a 5 ms coalesce sleep (~180 rows/s over TLS).
///
/// Safe Rust: polls `read_buf` once per iteration via `poll_fn`, stopping as
/// soon as `win` fills to `SCAN_WINDOW`, spare capacity falls below 16 KiB, or
/// the underlying reader returns `Poll::Pending` (genuinely caught up).
async fn read_into_window<R: tokio::io::AsyncRead + Unpin>(
    r: &mut R,
    win: &mut bytes::BytesMut,
    is_tls: bool,
) -> std::io::Result<usize> {
    use std::future::Future as _;
    let mut total = r.read_buf(win).await?;
    if total == 0 || !is_tls {
        return Ok(total);
    }
    while win.len() < SCAN_WINDOW && win.capacity() - win.len() >= (16 << 10) {
        let mut fut = std::pin::pin!(r.read_buf(win));
        let extra = std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
            std::task::Poll::Ready(res) => std::task::Poll::Ready(Some(res)),
            std::task::Poll::Pending => std::task::Poll::Ready(None),
        })
        .await;
        match extra {
            Some(Ok(0)) | None => break,
            Some(Ok(n)) => total += n,
            // Preserve the bytes already read; the next refill will surface the error.
            Some(Err(_)) => break,
        }
    }
    Ok(total)
}

/// Half the silence budget, at most 30 s — the default wal_sender_timeout's
/// own keepalive cadence.
fn ping_interval(silence: std::time::Duration) -> std::time::Duration {
    (silence / 2).min(std::time::Duration::from_secs(30))
}

/// Default pre-refill coalescing sleep: when the reader's buffer is empty,
/// wait this long before the next fill so one `recv` carries more than the
/// last arriving message. Measured 2026-10-08: recvfrom averages ~5 KB in
/// both modes and 22% of catch-up CPU sits in recvfrom+epoll, because epoll
/// wakes on the first arrival. A `SO_RCVLOWAT` experiment made the tokio
/// reader park forever (ET epoll + watermark, killed by wal_sender_timeout in
/// 60 s), so the sleep is the safe form: it never delays a read that has data
/// — it only lets more accumulate first (system review 2026-10-07 §5.3 L2).
///
/// The value was 500 µs until the park-cost pass (dev 2026-10-12, §14.31):
/// perf showed ~15 % of CPU in park/task-switch, and each emptied window
/// costs one timed park. Sweep at 0.5 core: off = 10.0 µs/change (disaster),
/// 500 µs = 7.0–7.2, 2 ms = 6.93, **5 ms = 6.71/6.91 (n=2)**, 10 ms = 6.75
/// (no further gain) — the knee, −6 % CPU/change for ≤5 ms of added latency
/// on an empty window, far below `wal_sender_timeout/2`.
const READ_COALESCE_US: u64 = 5000;

/// `APITAP_PG_BINARY` tri-state: `1/true/on` forces binary pgoutput on every
/// lane, `0/off/false` forces it off, unset defers to the caller — which
/// turns it ON for ClickHouse destinations (the RowBinary body path, measured
/// +15% there) and leaves every other lane on text (their renderers are
/// text-native; the binary wire is neutral for them, but no win is claimed).
pub(crate) fn pg_binary_setting() -> Option<bool> {
    match std::env::var("APITAP_PG_BINARY").ok().as_deref() {
        Some("1") | Some("true") | Some("on") => Some(true),
        Some("0") | Some("off") | Some("false") => Some(false),
        _ => None,
    }
}

/// `APITAP_READ_COALESCE_US` (microseconds): unset = 5000 (the knee of the
/// sweep above); `0`/`off` disables (the A/B control); junk falls back — a
/// typo cannot silently change it.
fn read_coalesce_us() -> u64 {
    match std::env::var("APITAP_READ_COALESCE_US") {
        Ok(v) if v == "0" || v.eq_ignore_ascii_case("off") => 0,
        Ok(v) => v
            .parse::<u64>()
            .ok()
            .filter(|n| *n > 0)
            .unwrap_or(READ_COALESCE_US),
        Err(_) => READ_COALESCE_US,
    }
}

/// Receive-buffer size the replication socket asks the kernel for
/// (`APITAP_RECV_BUF_BYTES`): unset = 4 MiB, `0`/`off` leaves the kernel
/// default. A window then lands in one or two larger reads instead of many
/// small ones; capped by `net.core.rmem_max` (untried-levers inventory #6,
/// design §14.26).
const RECV_BUF_BYTES: usize = 4 << 20;

fn connect_timeout_secs() -> u64 {
    std::env::var("APITAP_PG_CONNECT_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|&n| n > 0)
        .unwrap_or(30)
}

fn recv_buffer_bytes() -> usize {
    // One parser for every plane (`crate::rcvbuf::env_buf`).
    match crate::rcvbuf::env_buf() {
        crate::rcvbuf::EnvBuf::Autotune => 0,
        crate::rcvbuf::EnvBuf::Bytes(n) => n,
        crate::rcvbuf::EnvBuf::Unset => RECV_BUF_BYTES,
    }
}

// The socket closes when this type is dropped, whatever path got us here.
//
// The plaintext transport did this for free: `TcpStream::into_split` gives
// an `OwnedWriteHalf` that shuts the write side down on drop. The TLS
// transport does NOT — `tokio::io::split` halves have no `Drop` and share
// one lock, so the fd survives until BOTH halves go. With the read half in
// a pump task (the 0.59/0.60 shape) the write half dropping left the read
// half parked in `read_frame` on a dead connection; a replication slot
// stayed `active` and the NEXT run refused it as in use. The scanner owns
// no task — the read half is a field of `self` again, so both halves go
// with one drop and this failure mode cannot exist.

/// The opt-in that lets a cleartext/MD5 authentication downgrade through on
/// an unverified channel; anything but exactly "1" is a no (system review
/// 2026-10-07, auth downgrade).
fn auth_downgrade_allowed() -> bool {
    std::env::var("APITAP_ALLOW_INSECURE_AUTH").ok().as_deref() == Some("1")
}

/// Postgres caps a protocol message at 1 GB (PQ_LARGE_MESSAGE_LIMIT), so any
/// length past it is not a message this side should try to hold. Every place
/// that allocates from a wire-supplied length checks against this.
const MAX_FRAME: usize = 1 << 30;

/// The frame reader, reachable from the torture harness in this crate.
///
/// A test-only door rather than a widened visibility: the reader's contract
/// is with this module, and the harness needs to run the real one — feeding
/// it a socket — without anything about the production path changing shape
/// to accommodate a test.
#[cfg(test)]
pub(super) async fn read_frame_for_test(rd: &mut BufReader<PgRead>) -> Result<(u8, bytes::Bytes)> {
    read_frame(rd).await
}

async fn read_frame(rd: &mut BufReader<PgRead>) -> Result<(u8, bytes::Bytes)> {
    let mut head = [0u8; 5];
    rd.read_exact(&mut head).await.map_err(io_err)?;
    let len = u32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
    if len < 4 {
        return Err(Error::Transfer("walsender: bad message length".into()));
    }
    // The length is four bytes off the wire and this line allocates it, so a
    // peer that is not the server it claims to be — a hijacked port, a proxy
    // answering with its own protocol, a corrupted frame — could ask for 4 GB
    // before anything downstream has a chance to reject the message. Postgres
    // itself caps a protocol message at 1 GB (PQ_LARGE_MESSAGE_LIMIT), so
    // anything past that is not a message this side should try to hold.
    if len > MAX_FRAME {
        return Err(Error::Transfer(format!(
            "walsender: message announces {len} bytes, past the 1 GB protocol \
             limit — the peer on this socket is not answering the Postgres \
             frontend protocol"
        )));
    }
    // BytesMut, so every text cell downstream is a refcounted slice of this
    // one allocation instead of getting its own malloc (see pgoutput::Cell).
    // `with_capacity` + `read_buf`: the old `zeroed` paid calloc, a zero-fill
    // and a memcpy per frame (~1 KB each at 1M frames/window); `read_buf`
    // fills through `BufMut` and never writes a zero nobody reads (L1a,
    // system review 2026-10-07 §5.3).
    let want = len - 4;
    let mut body = bytes::BytesMut::with_capacity(want);
    while body.len() < want {
        let n = rd.read_buf(&mut body).await.map_err(io_err)?;
        if n == 0 {
            return Err(Error::Transfer(
                "walsender: stream ended inside a frame body".into(),
            ));
        }
    }
    Ok((head[0], body.freeze()))
}

/// One event out of the CopyBoth stream.
#[derive(Debug)]
pub(crate) enum WalEvent {
    /// One pgoutput message payload starting at `wal_start`.
    XLogData {
        wal_start: u64,
        payload: bytes::Bytes,
    },
    /// Primary keepalive: server's current WAL end and whether it wants an
    /// immediate reply.
    Keepalive { wal_end: u64, reply_requested: bool },
}

/// A parsed simple-query result: rows of text-format columns.
pub(crate) type Rows = Vec<Vec<Option<String>>>;

// ── the transport ───────────────────────────────────────────────────────────
//
// An ENUM, not a boxed trait object. This whole module exists because the
// generic path was too slow — `copy_out_raw` through four future layers
// profiled at ~30% of a 0.5-core budget — so the plaintext read path stays a
// direct call on a concrete `OwnedReadHalf` with one predictable branch in
// front of it. A `Box<dyn AsyncRead>` would put a vtable dispatch on every
// one of ten million reads to buy nothing on the connections that do not use
// TLS, which is most of them.

/// Read half of either transport.
pub(crate) enum PgRead {
    Tcp(OwnedReadHalf),
    Tls(tokio::io::ReadHalf<tokio_rustls::client::TlsStream<TcpStream>>),
}

/// Write half of either transport.
enum PgWrite {
    Tcp(OwnedWriteHalf),
    Tls(tokio::io::WriteHalf<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl tokio::io::AsyncRead for PgRead {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            PgRead::Tcp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            PgRead::Tls(s) => std::pin::Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for PgWrite {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.get_mut() {
            PgWrite::Tcp(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            PgWrite::Tls(s) => std::pin::Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            PgWrite::Tcp(s) => std::pin::Pin::new(s).poll_flush(cx),
            PgWrite::Tls(s) => std::pin::Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.get_mut() {
            PgWrite::Tcp(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            PgWrite::Tls(s) => std::pin::Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// Ask the server to switch the connection to TLS, and do it.
///
/// The Postgres SSLRequest is not part of the message protocol: it is eight
/// raw bytes sent before anything else — a length of 8 and the magic 80877103
/// — answered by ONE byte, `S` (proceed) or `N` (refused). There is no error
/// response and no way to negotiate; a server that answers `N` will never
/// speak TLS on this connection.
/// Returns the upgraded stream, or the ORIGINAL stream back when the server
/// answered `N`. Handing the socket back matters: after a refusal the
/// connection is still perfectly usable for a cleartext startup, which is what
/// `sslmode=prefer` means and what libpq does — opening a second connection
/// would be a wasted round trip and a second entry in the server's log.
async fn tls_upgrade(
    mut stream: TcpStream,
    host: &str,
    verify: bool,
    root_cert: Option<&str>,
) -> Result<std::result::Result<tokio_rustls::client::TlsStream<TcpStream>, TcpStream>> {
    let mut req = [0u8; 8];
    req[..4].copy_from_slice(&8u32.to_be_bytes());
    req[4..].copy_from_slice(&80_877_103u32.to_be_bytes());
    stream.write_all(&req).await.map_err(io_err)?;
    stream.flush().await.map_err(io_err)?;
    let mut answer = [0u8; 1];
    stream.read_exact(&mut answer).await.map_err(io_err)?;
    if answer[0] != b'S' {
        return Ok(Err(stream));
    }
    let cfg = cached_pg_tls_config(verify, root_cert)?;
    let name = rustls::pki_types::ServerName::try_from(host.to_string())
        .map_err(|e| Error::Transfer(format!("postgres tls servername: {e}")))?;
    let tls = tokio_rustls::TlsConnector::from(cfg)
        .connect(name, stream)
        .await
        .map_err(|e| {
            Error::Transfer(format!(
                "postgres tls handshake: {e}{}",
                match (verify, root_cert) {
                    (true, Some(p)) => format!(
                        " — sslmode=verify-full checked the chain against {p} and the \
                         hostname against the certificate. If the CA is right, the \
                         name you connected to is probably not one the certificate \
                         carries."
                    ),
                    (true, None) => " — sslmode=verify-full checks the chain against \
                         the bundled trust anchors and the hostname against the \
                         certificate. For a PRIVATE CA, point sslrootcert= at its \
                         PEM file; sslmode=require encrypts without verifying, which \
                         is a different thing and worth choosing deliberately."
                        .to_string(),
                    _ => String::new(),
                }
            ))
        })?;
    Ok(Ok(tls))
}

/// Accept-anything verifier for `sslmode=require`, which is libpq's own
/// meaning: encrypt, do not verify. Never used for `verify-full`.
fn cached_pg_tls_config(
    verify: bool,
    root_cert: Option<&str>,
) -> Result<std::sync::Arc<rustls::ClientConfig>> {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, OnceLock};
    static CACHE: OnceLock<Mutex<HashMap<(bool, Option<String>), Arc<rustls::ClientConfig>>>> =
        OnceLock::new();
    let key = (verify, root_cert.map(str::to_string));
    let map = CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(guard) = map.lock() {
        if let Some(cfg) = guard.get(&key) {
            return Ok(Arc::clone(cfg));
        }
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Transfer(format!("postgres tls: {e}")))?;
    let cfg = if verify {
        let mut roots = rustls::RootCertStore::empty();
        match root_cert {
            Some(path) => {
                let pem = std::fs::read_to_string(path)
                    .map_err(|e| Error::InvalidInput(format!("sslrootcert {path}: {e}")))?;
                let certs = pem_certs(&pem);
                if certs.is_empty() {
                    return Err(Error::InvalidInput(format!(
                        "sslrootcert {path} contains no CERTIFICATE block — an empty \
                         trust store would verify nothing, so this is refused rather \
                         than accepted"
                    )));
                }
                for c in certs {
                    roots
                        .add(c)
                        .map_err(|e| Error::InvalidInput(format!("sslrootcert {path}: {e}")))?;
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        builder.with_root_certificates(roots).with_no_client_auth()
    } else {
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

#[derive(Debug)]
struct NoVerify(std::sync::Arc<rustls::crypto::CryptoProvider>);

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

/// What the URL asks of the transport, in libpq's own vocabulary.
///
/// The names are libpq's and so are the meanings — a user who writes
/// `sslmode=require` in a psql connection string and in an apitap URL should
/// get the same thing from both. In particular `require` ENCRYPTS BUT DOES
/// NOT VERIFY: that is what libpq has always meant by it, and quietly making
/// it stricter would break connections to the self-signed certificates most
/// managed Postgres instances present, while quietly making it weaker would
/// be a lie. `verify-full` is the one that checks the chain and the hostname.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SslMode {
    /// No TLS at all.
    Disable,
    /// Try TLS; if the server says no, continue in cleartext. libpq's default,
    /// and apitap's — the bool says whether the URL ASKED for it or simply did
    /// not mention ssl, which decides whether a cleartext fallback is worth
    /// telling the operator about. Someone who wrote `sslmode=prefer` wrote
    /// something that reads like "please encrypt" and deserves to know it did
    /// not; someone who wrote nothing at all holds no belief to correct, and a
    /// security note on every run against a local database is noise that
    /// teaches people to ignore security notes.
    Prefer { explicit: bool },
    /// TLS required. Certificate NOT verified (libpq semantics).
    Require,
    /// TLS required, chain verified against the system roots, hostname checked.
    VerifyFull,
}

struct ConnInfo {
    host: String,
    port: u16,
    user: String,
    password: String,
    db: String,
    ssl: SslMode,
    /// `sslrootcert=` — the CA to verify against INSTEAD of the bundled trust
    /// anchors, which is libpq's meaning: naming a root replaces the store,
    /// it does not add to it.
    root_cert: Option<String>,
    /// `options` (URL `?options=` / `PGOPTIONS`), sent in the startup packet
    /// so `-csearch_path=…` means the same here as on the sqlx pool.
    options: Option<String>,
}

/// Certificates out of a PEM file, without a parser crate.
///
/// A PEM file is base64 between `-----BEGIN CERTIFICATE-----` markers and
/// nothing else, and this reads exactly that. It is deliberately strict: a
/// file that contains something else (a key, a mangled block) yields no
/// certificates and the caller refuses, rather than quietly verifying against
/// an empty store — which would accept everything.
pub(crate) fn pem_certs(pem: &str) -> Vec<rustls::pki_types::CertificateDer<'static>> {
    const BEGIN: &str = "-----BEGIN CERTIFICATE-----";
    const END: &str = "-----END CERTIFICATE-----";
    let mut out = Vec::new();
    let mut rest = pem;
    while let Some(i) = rest.find(BEGIN) {
        let after = &rest[i + BEGIN.len()..];
        let Some(j) = after.find(END) else { break };
        let b64: String = after[..j].chars().filter(|c| !c.is_whitespace()).collect();
        if let Some(der) = b64_decode(&b64) {
            out.push(rustls::pki_types::CertificateDer::from(der));
        }
        rest = &after[j + END.len()..];
    }
    out
}

/// Standard base64, no padding assumptions beyond `=`.
fn b64_decode(s: &str) -> Option<Vec<u8>> {
    const T: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut idx = [255u8; 256];
    for (i, c) in T.iter().enumerate() {
        idx[*c as usize] = i as u8;
    }
    let (mut acc, mut bits, mut out) = (0u32, 0u32, Vec::with_capacity(s.len() * 3 / 4));
    for c in s.bytes() {
        if c == b'=' {
            break;
        }
        let v = idx[c as usize];
        if v == 255 {
            return None;
        }
        acc = (acc << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    Some(out)
}

/// Reject an ssl mode this client cannot honour, before any socket is opened.
///
/// Called by the CDC driver: the control pool it opens first is sqlx's, and
/// sqlx accepts modes the replication client does not, so without this the
/// failure surfaces later and describes the wrong problem.
pub(crate) fn check_ssl_mode(url: &str) -> Result<()> {
    parse_url(url).map(|_| ())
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
fn parse_url(url: &str) -> Result<ConnInfo> {
    let u = reqwest::Url::parse(url).map_err(|e| crate::urlerr::bad_url("postgres url", url, e))?;
    // Mode spelling is validated here first, for the named refusals below
    // (verify-ca, typos) — sqlx's own parse error says less.
    let mut url_ssl: Option<SslMode> = None;
    for (k, v) in u.query_pairs() {
        // BOTH spellings. libpq writes `sslmode`, sqlx accepts `sslmode` and
        // `ssl-mode`, and this project's own MySQL parser accepts both — so a
        // URL written with the hyphen encrypted its sqlx pool and silently
        // ran the replication socket in cleartext.
        if k == "sslmode" || k == "ssl-mode" {
            url_ssl = Some(ssl_mode_named(&v)?);
        }
        // Client certificates are a different feature (the server must also
        // be configured for them), and silently dropping them means a
        // confusing authentication failure later. Named now.
        if matches!(&*k, "sslcert" | "sslkey" | "ssl-cert" | "ssl-key") {
            return Err(Error::InvalidInput(format!(
                "{k} is not supported on the replication connection — apitap does \
                 not do client-certificate authentication there yet. Remove it and \
                 authenticate with a password, or use mode='replace'/'append', \
                 whose lane does support it."
            )));
        }
    }
    // WHICH server, database and role: exactly what the sqlx pool dials
    // (MASTER review M-6). sqlx starts from the PG* environment, applies the
    // authority, then every query key in order (`?host=`, `hostaddr`, `port`,
    // `dbname`, `user`, `password`, `options` — last wins), then `.pgpass`.
    // Reading the authority alone sent the raw COPY plane and the walsender
    // to a different server than the pool that planned the read.
    let o = sqlx::postgres::PgConnectOptions::from_str(url)
        .map_err(|e| Error::InvalidInput(format!("postgres url: {e}")))?;
    if o.get_socket().is_some() || o.get_host().starts_with('/') {
        return Err(Error::InvalidInput(
            "a Unix-socket Postgres URL is not supported on the replication / raw \
             COPY connection — give a TCP host"
                .into(),
        ));
    }
    // The password sqlx settled on (URL, `?password=`, PGPASSWORD, then
    // .pgpass) is only exposed through its canonical URL.
    let canon = sqlx::ConnectOptions::to_url_lossy(&o);
    let password = percent_decode(canon.password().unwrap_or(""))?;
    let host = connectable_host(o.get_host()).to_string();
    let mut ssl = match url_ssl {
        Some(m) => m,
        None => match std::env::var("PGSSLMODE") {
            Ok(v) => ssl_mode_named(&v)?,
            Err(_) => SslMode::Prefer { explicit: false },
        },
    };
    // The pools' default, on the replication socket too (round 2 §1.1.5): a
    // URL that says nothing about TLS to a non-local EFFECTIVE host gets
    // verified TLS. Explicit values (URL or PGSSLMODE) always win.
    if matches!(ssl, SslMode::Prefer { explicit: false })
        && !crate::dialect::postgres::host_is_local(&host)
    {
        ssl = SslMode::VerifyFull;
    }
    // sqlx's three spellings of the CA (M-21), then PGSSLROOTCERT.
    let root_cert = u
        .query_pairs()
        .filter(|(k, _)| matches!(&**k, "sslrootcert" | "ssl-root-cert" | "ssl-ca"))
        .map(|(_, v)| v.to_string())
        .last()
        .or_else(|| std::env::var("PGSSLROOTCERT").ok());
    Ok(ConnInfo {
        host,
        port: o.get_port(),
        user: o.get_username().to_string(),
        password,
        db: o.get_database().unwrap_or("").to_string(),
        ssl,
        root_cert,
        options: o.get_options().map(str::to_string),
    })
}

/// A Postgres `sslmode` value, or its refusal by name.
fn ssl_mode_named(v: &str) -> Result<SslMode> {
    Ok(match v {
        "disable" => SslMode::Disable,
        // libpq treats `allow` as "plaintext first, TLS only if that fails".
        // Nobody deploys it deliberately and the distinction buys nothing
        // here, so it maps to the same attempt order as `prefer`.
        "prefer" | "allow" => SslMode::Prefer { explicit: true },
        "require" => SslMode::Require,
        "verify-full" => SslMode::VerifyFull,
        // verify-ca means "check the chain but not the hostname". rustls's
        // standard verifier does both together, so it is refused by name
        // rather than silently upgraded or downgraded.
        "verify-ca" => {
            return Err(Error::InvalidInput(
                "sslmode=verify-ca is not implemented — it verifies the \
                 certificate chain while skipping the hostname check, \
                 which this client cannot express. Use verify-full (chain \
                 AND hostname) or require (encrypt without verifying)."
                    .into(),
            ))
        }
        other => {
            return Err(Error::InvalidInput(format!(
                "sslmode={other} is not a Postgres ssl mode — use disable, \
                 prefer, require or verify-full"
            )))
        }
    })
}

pub(crate) fn percent_decode(s: &str) -> Result<String> {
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

/// The `logical_decoding_work_mem` override, if the operator asked for one.
///
/// **Default: none — the server's own value stands.** apitap used to raise it
/// to 1 GiB on EVERY replication session, including production instances whose
/// settings the operator chose for their own memory budget; with `slots=N` a
/// 2-4 GB source could be pushed into OOM by the client's knob (system review
/// 2026-10-07, P5). Raising it does keep a big transaction's ReorderBuffer off
/// pg_replslot spill files (measured 14.5 s → 11.9 s on a 500K-row-tx window),
/// so `APITAP_DECODE_WORKMEM` remains as an explicit opt-in, honored up to
/// 256 MiB — the client's own cage cannot put more to use — and anything
/// larger is refused by name rather than silently clamped.
fn decode_workmem_override() -> Result<Option<String>> {
    const CAP: u64 = 256 << 20;
    let Ok(v) = std::env::var("APITAP_DECODE_WORKMEM") else {
        return Ok(None);
    };
    let v = v.trim().to_string();
    if matches!(v.as_str(), "" | "0" | "off") {
        return Ok(None);
    }
    let bytes = parse_pg_size(&v).ok_or_else(|| {
        Error::InvalidInput(format!(
            "APITAP_DECODE_WORKMEM='{v}' is not a Postgres size (e.g. '64MB', '256MB')"
        ))
    })?;
    if bytes > CAP {
        return Err(Error::InvalidInput(format!(
            "APITAP_DECODE_WORKMEM='{v}' exceeds the 256 MiB cap: this setting is applied to the \
             SOURCE database's decoding session, so a larger value risks the source's memory. \
             Lower it, or leave it unset to follow the server's own logical_decoding_work_mem."
        )));
    }
    Ok(Some(v))
}

/// Postgres GUC size strings: an integer or decimal followed by an optional
/// unit (`kB`, `MB`, `GB`, `TB`, `B`, case-insensitive, space allowed).
fn parse_pg_size(s: &str) -> Option<u64> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let n: f64 = num.trim().parse().ok()?;
    if !n.is_finite() || n < 0.0 {
        return None;
    }
    let mult: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1.0,
        "k" | "kb" => 1024.0,
        "m" | "mb" => 1024.0 * 1024.0,
        "g" | "gb" => 1024.0 * 1024.0 * 1024.0,
        "t" | "tb" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    Some((n * mult) as u64)
}

pub(crate) fn parse_backend_key_data(msg: &[u8]) -> Option<(i32, i32)> {
    Some((
        i32::from_be_bytes(msg.get(0..4)?.try_into().ok()?),
        i32::from_be_bytes(msg.get(4..8)?.try_into().ok()?),
    ))
}

pub(crate) fn encode_cancel_request(pid: i32, secret: i32) -> [u8; 16] {
    let mut pkt = [0u8; 16];
    pkt[0..4].copy_from_slice(&16u32.to_be_bytes());
    pkt[4..8].copy_from_slice(&80_877_102u32.to_be_bytes());
    pkt[8..12].copy_from_slice(&pid.to_be_bytes());
    pkt[12..16].copy_from_slice(&secret.to_be_bytes());
    pkt
}

pub(crate) async fn send_cancel_request(host: &str, port: u16, pid: i32, secret: i32) {
    use tokio::io::AsyncWriteExt as _;
    let pkt = encode_cancel_request(pid, secret);
    let _ = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        let mut tcp = TcpStream::connect((host, port)).await.ok()?;
        tcp.write_all(&pkt).await.ok()?;
        tcp.flush().await.ok()
    })
    .await;
}

pub(crate) fn spawn_cancel_request(host: String, port: u16, pid: i32, secret: i32) {
    tokio::spawn(async move { send_cancel_request(&host, port, pid, secret).await; });
}

impl Walsender {
    /// Open a `replication=database` session and authenticate.
    ///
    /// The startup `options` field carries an explicit
    /// `APITAP_DECODE_WORKMEM` when (and only when) the operator set one, so a
    /// big transaction's ReorderBuffer can stay off pg_replslot spill files.
    /// By default nothing is raised: the server's own value applies. If the
    /// server rejects the PARAMETER, retry plain (and say so) rather than fail
    /// a connection that worked fine before this optimization. Any other
    /// error is the answer: every error used to fall through, so a wrong
    /// password cost two failed logins, and the operator's setting was
    /// dropped without a word (P2).
    pub(crate) async fn connect(url: &str) -> Result<Self> {
        if let Some(workmem) = decode_workmem_override()? {
            let opts = format!("-c logical_decoding_work_mem={workmem}");
            match Self::connect_with(url, Some(&opts), true).await {
                Ok(ws) => return Ok(ws),
                Err(e) if is_guc_rejection(&e) => crate::progress::warn(&format!(
                    "APITAP_DECODE_WORKMEM={workmem} was refused by the server ({e}); \
                     decoding with the server's own logical_decoding_work_mem"
                )),
                Err(e) => return Err(e),
            }
        }
        Self::connect_with(url, None, true).await
    }

    /// Plain (non-replication) SQL session on the same hand-rolled stack.
    ///
    /// This is the COPY OUT data plane: sqlx's `copy_out_raw` yields one
    /// refcounted `Bytes` per CopyData message (≈ one per ROW) through four
    /// future layers — a 10M-row read is a 10M-poll storm that profiled at
    /// ~30% of the 0.5-core budget. Here the frames coalesce straight out of
    /// a 1 MiB read buffer into one reused Vec. Plain TCP only — callers
    /// fall back to the sqlx plane when the URL demands TLS.
    pub(crate) async fn connect_sql(url: &str) -> Result<Self> {
        Self::connect_with(url, None, false).await
    }

    /// [`Self::connect_sql`] for a read lane (`read()`, `sql()`): the socket
    /// is not given the transfer planes' fixed 4 MiB receive buffer; the
    /// caller sizes it by [`crate::rcvbuf::apply`] once the round trip is
    /// known.
    pub(crate) async fn connect_read(url: &str) -> Result<Self> {
        let secs = connect_timeout_secs();
        match tokio::time::timeout(std::time::Duration::from_secs(secs), Self::connect_inner_buf(url, None, false, false, false)).await {
            Ok(r) => r,
            Err(_) => Err(Error::Transfer(format!(
                "walsender connect: no startup answer in {secs} s (APITAP_PG_CONNECT_TIMEOUT_SECS)"
            ))),
        }
    }

    fn read_idle_pool() -> &'static std::sync::Mutex<std::collections::HashMap<(u64, String), Vec<(std::time::Instant, Self)>>> {
        static POOL: std::sync::OnceLock<
            std::sync::Mutex<std::collections::HashMap<(u64, String), Vec<(std::time::Instant, Walsender)>>>,
        > = std::sync::OnceLock::new();
        POOL.get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
    }

    fn clean_read_pool_key(url: &str) -> String {
        match url.split_once("__apitap_snapshot=") {
            Some((head, tail)) => {
                let (_, rest) = tail.split_once('&').map_or((tail, ""), |(a, b)| (a, b));
                let mut clean = head.trim_end_matches(['?', '&']).to_string();
                if !rest.is_empty() {
                    clean.push(if clean.contains('?') { '&' } else { '?' });
                    clean.push_str(rest);
                }
                clean
            }
            None => url.to_string(),
        }
    }

    /// Checkout a warm idle read-plane `Walsender` for `url` (TTL 30 s, max 12/URL),
    /// or dial a fresh one (with best-effort `SET jit = off` to avoid 200 ms PG 17
    /// LLVM JIT compilation on large `COPY (SELECT ...)` scans).
    pub(crate) async fn connect_read_pooled(url: &str) -> Result<(Self, bool)> {
        let clean = Self::clean_read_pool_key(url);
        let key = (crate::pool_scope::current_runtime_pool_scope(), clean.clone());
        if let Ok(mut guard) = Self::read_idle_pool().lock() {
            if let Some(list) = guard.get_mut(&key) {
                let now = std::time::Instant::now();
                while let Some((ts, ws)) = list.pop() {
                    if now.duration_since(ts).as_secs() < 30 {
                        return Ok((ws, true));
                    }
                }
            }
        }
        let mut ws = Self::connect_read(&clean).await?;
        let _ = ws.simple_query("SET jit = off").await;
        Ok((ws, false))
    }

    /// Return a cleanly-finished read-plane `Walsender` to the warm pool.
    /// Under a tight PostgreSQL role cap (`headroom < 16`), drop immediately
    /// instead of holding an idle socket open.
    pub(crate) fn return_read_pooled(self, url: &str) {
        if !self.co_window().is_empty() {
            return;
        }
        let clean = Self::clean_read_pool_key(url);
        if crate::source::postgres::PgSource::is_tight_pg_url(&clean) {
            return;
        }
        crate::source::postgres::ensure_pg_idle_reaper();
        let key = (crate::pool_scope::current_runtime_pool_scope(), clean);
        let mut expired: Vec<Walsender> = Vec::new();
        if let Ok(mut guard) = Self::read_idle_pool().lock() {
            let list = guard.entry(key).or_default();
            let now = std::time::Instant::now();
            let mut i = 0;
            while i < list.len() {
                if now.duration_since(list[i].0).as_secs() >= 30 {
                    expired.push(list.swap_remove(i).1);
                } else {
                    i += 1;
                }
            }
            if list.len() < 12 {
                list.push((now, self));
            }
        }
        drop(expired);
    }

    /// Reap all warm idle read-plane sockets older than 30 s, dropping sockets
    /// outside the mutex so idle connections close even without new Studio queries.
    pub(crate) fn reap_read_pooled_expired() -> usize {
        let mut expired: Vec<Walsender> = Vec::new();
        if let Ok(mut guard) = Self::read_idle_pool().lock() {
            let now = std::time::Instant::now();
            guard.retain(|_, list| {
                let mut i = 0;
                while i < list.len() {
                    if now.duration_since(list[i].0).as_secs() >= 30 {
                        expired.push(list.swap_remove(i).1);
                    } else {
                        i += 1;
                    }
                }
                !list.is_empty()
            });
        }
        let n = expired.len();
        drop(expired);
        n
    }

    /// Whether `read_idle_pool` currently holds at least one idle socket for `url`.
    pub(crate) fn has_read_pooled(url: &str) -> bool {
        let clean = Self::clean_read_pool_key(url);
        Self::read_idle_pool()
            .lock()
            .ok()
            .is_some_and(|g| g.iter().any(|((_, u), l)| u == &clean && !l.is_empty()))
    }

    /// Drop any warm idle read-plane sockets for `url` outside the mutex and
    /// return how many sockets were evicted.
    pub(crate) fn evict_read_pooled(url: &str) -> usize {
        let clean = Self::clean_read_pool_key(url);
        let mut removed: Vec<Walsender> = Vec::new();
        if let Ok(mut guard) = Self::read_idle_pool().lock() {
            guard.retain(|(_, u), list| {
                if u == &clean {
                    removed.extend(list.drain(..).map(|(_, ws)| ws));
                    false
                } else {
                    true
                }
            });
        }
        let n = removed.len();
        drop(removed);
        n
    }

    /// Drop all warm idle read-plane sockets owned by runtime pool `scope_id`
    /// outside the mutex (B393 pre-shutdown teardown).
    pub(crate) fn evict_read_pooled_scope(scope_id: u64) -> usize {
        let mut removed: Vec<Walsender> = Vec::new();
        if let Ok(mut guard) = Self::read_idle_pool().lock() {
            guard.retain(|(s, _), list| {
                if *s == scope_id {
                    removed.extend(list.drain(..).map(|(_, ws)| ws));
                    false
                } else {
                    true
                }
            });
        }
        let n = removed.len();
        drop(removed);
        n
    }

    #[cfg(test)]
    pub(crate) fn read_pooled_count_for_scope_for_test(scope_id: u64) -> usize {
        Self::read_idle_pool()
            .lock()
            .ok()
            .map(|g| {
                g.iter()
                    .filter(|((s, _), _)| *s == scope_id)
                    .map(|(_, l)| l.len())
                    .sum()
            })
            .unwrap_or(0)
    }

    /// The time zone a session of this URL's role and database starts in
    /// when its client sets none: the role's, the database's or the
    /// server's setting (round P p10). Every apitap connection pins UTC at
    /// startup (sqlx sends `TimeZone=UTC` itself), so `pg_settings.reset_val`
    /// read there says UTC whatever the server's default is.
    pub(crate) async fn default_timezone(url: &str) -> Result<String> {
        let secs = connect_timeout_secs();
        let mut ws = match tokio::time::timeout(std::time::Duration::from_secs(secs), Self::connect_inner_buf(url, None, false, false, true)).await {
            Ok(r) => r?,
            Err(_) => return Err(Error::Transfer(format!("walsender connect: no startup answer in {secs} s (APITAP_PG_CONNECT_TIMEOUT_SECS)"))),
        };
        let rows = ws.simple_query("SHOW TimeZone").await?;
        rows.first()
            .and_then(|r| r.first().cloned().flatten())
            .ok_or_else(|| Error::Transfer("SHOW TimeZone returned no row".into()))
    }

    /// The socket's descriptor (-1 where there is none to give).
    pub(crate) fn raw_fd(&self) -> i32 {
        self.fd
    }

    pub(crate) fn cancel_key(&self) -> Option<(i32, i32)> {
        self.cancel_key
    }

    pub(crate) fn cancel_target(&self) -> Option<(String, u16, i32, i32)> {
        let (pid, secret) = self.cancel_key()?;
        Some((self.host.clone(), self.port, pid, secret))
    }

    /// Connect, TLS and startup (auth included) under one deadline. None of
    /// them had one: a server that accepted the socket and then stalled (a
    /// pooler queue, an auth hook) parked the run forever — keepalive only
    /// finds dead peers, not quiet live ones (P2, T19).
    /// `APITAP_PG_CONNECT_TIMEOUT_SECS`, default 30.
    async fn connect_with(url: &str, options: Option<&str>, replication: bool) -> Result<Self> {
        let secs = connect_timeout_secs();
        match tokio::time::timeout(
            std::time::Duration::from_secs(secs),
            Self::connect_inner(url, options, replication),
        )
        .await
        {
            Ok(r) => r,
            Err(_) => Err(Error::Transfer(format!(
                "walsender connect: no startup answer in {secs} s (APITAP_PG_CONNECT_TIMEOUT_SECS)"
            ))),
        }
    }

    async fn connect_inner(url: &str, options: Option<&str>, replication: bool) -> Result<Self> {
        Self::connect_inner_buf(url, options, replication, true, false).await
    }

    async fn connect_inner_buf(url: &str, options: Option<&str>, replication: bool, fixed_rcvbuf: bool, bare: bool) -> Result<Self> {
        let ci = parse_url(url)?;
        let stream = TcpStream::connect((ci.host.as_str(), ci.port))
            .await
            .map_err(|e| {
                Error::Transfer(format!("walsender connect {}:{}: {e}", ci.host, ci.port))
            })?;
        stream.set_nodelay(true).ok();
        // Bursts land in fewer, larger reads with a bigger receive buffer
        // (inventory #6, design §14.26). `0` leaves the kernel default.
        let rcvbuf = if fixed_rcvbuf { recv_buffer_bytes() } else { 0 };
        if rcvbuf > 0 {
            use socket2::SockRef;
            SockRef::from(&stream).set_recv_buffer_size(rcvbuf).ok();
        }
        // A replication socket can go half-open (NAT rebind, silent
        // middlebox) and the kernel then parks every read forever. Keepalive
        // makes the death visible: probes start after 60 s and repeat every
        // 10 s, so a read errors in a bounded couple of minutes (system
        // review 2026-10-07, G0.5).
        {
            use socket2::{SockRef, TcpKeepalive};
            let ka = TcpKeepalive::new()
                .with_time(std::time::Duration::from_secs(60))
                .with_interval(std::time::Duration::from_secs(10));
            SockRef::from(&stream).set_tcp_keepalive(&ka).ok();
        }
        #[cfg(unix)]
        let fd = {
            use std::os::fd::AsRawFd as _;
            stream.as_raw_fd()
        };
        #[cfg(not(unix))]
        let fd = -1;
        // TLS is negotiated BEFORE the startup message, so it happens here or
        // not at all.
        let (r, w) = match ci.ssl {
            SslMode::Disable => {
                // 8 KiB (the tokio default) means a syscall every few WAL
                // messages; a drain moves millions. Same reasoning as the
                // vendored sqlx socket buffer bump.
                let (r, w) = stream.into_split();
                (PgRead::Tcp(r), PgWrite::Tcp(w))
            }
            SslMode::Prefer { explicit } => {
                match tls_upgrade(stream, &ci.host, false, ci.root_cert.as_deref()).await? {
                    Ok(tls) => {
                        let (r, w) = tokio::io::split(tls);
                        (PgRead::Tls(r), PgWrite::Tls(w))
                    }
                    // The server said no. `prefer` means exactly that this is
                    // allowed — but it is also the case a reviewer of a URL would
                    // never guess from reading it, so the run says so. Once per
                    // process, not once per connection: a `slots=8` run opens
                    // nine of these and the ninth copy tells nobody anything.
                    Err(plain) => {
                        if explicit {
                            static SAID: std::sync::Once = std::sync::Once::new();
                            let (h, p) = (ci.host.clone(), ci.port);
                            SAID.call_once(|| {
                                crate::progress::warn(&format!(
                                    "postgres {h}:{p} refused TLS and sslmode=prefer permits \
                                 cleartext — this connection is NOT encrypted. \
                                 sslmode=require makes that a failure instead."
                                ));
                            });
                        }
                        let (r, w) = plain.into_split();
                        (PgRead::Tcp(r), PgWrite::Tcp(w))
                    }
                }
            }
            SslMode::Require | SslMode::VerifyFull => {
                let verify = ci.ssl == SslMode::VerifyFull;
                match tls_upgrade(stream, &ci.host, verify, ci.root_cert.as_deref()).await? {
                    Ok(tls) => {
                        let (r, w) = tokio::io::split(tls);
                        (PgRead::Tls(r), PgWrite::Tls(w))
                    }
                    Err(_) => {
                        return Err(Error::Transfer(format!(
                            "postgres {}:{} answered the SSLRequest with 'N': it is \
                             not built with TLS support, or ssl is off in \
                             postgresql.conf. sslmode={} does not permit a cleartext \
                             fallback.",
                            ci.host,
                            ci.port,
                            if verify { "verify-full" } else { "require" }
                        )));
                    }
                }
            }
        };
        let mut ws = Self {
            rd: Some(BufReader::with_capacity(1 << 20, r)),
            wr: BufWriter::with_capacity(64 << 10, w),
            copying: false,
            copy_eof: false,
            co_win: Vec::new(),
            co_win_pos: 0,
            co_head: [0; 5],
            co_head_len: 0,
            co_tag: 0,
            co_left: 0,
            co_err: Vec::new(),
            scan: None,
            stream_binary: false,
            reported: 0,
            fd,
            host: ci.host.clone(),
            port: ci.port,
            cancel_key: None,
        };
        ws.startup(&ci, options, replication, bare).await?;
        Ok(ws)
    }

    async fn startup(
        &mut self,
        ci: &ConnInfo,
        options: Option<&str>,
        replication: bool,
        bare: bool,
    ) -> Result<()> {
        // StartupMessage: no tag; length + protocol 3.0 + kv pairs.
        let mut body = Vec::with_capacity(128);
        body.extend_from_slice(&196_608u32.to_be_bytes()); // protocol 3.0
        let mut params: Vec<(&str, &str)> = vec![
            ("user", ci.user.as_str()),
            ("database", ci.db.as_str()),
            ("client_encoding", "UTF8"),
            // Pin the session timezone: pgoutput renders timestamptz TEXT in
            // the session's zone, and the apply paths (MySQL especially)
            // depend on the offset being a fixed +00. The SQL plane pins it
            // too — the sqlx pool it replaces does the same in after_connect.
            ("TimeZone", "UTC"),
            // Pin the REST of the text-rendering GUCs for the same reason.
            // Everything on this connection arrives as the string the session
            // renders, and the bootstrap runs under sqlx, which pins
            // DateStyle=ISO and extra_float_digits at its own startup — so
            // the CDC lane must render a value exactly the way the bootstrap
            // did, or one value round-trips as two different strings: a
            // server with DateStyle='German, DMY' bootstraps 2026-08-23 and
            // then streams 23.08.2026 into the same destination column.
            // IntervalStyle=postgres is the server default made explicit;
            // extra_float_digits=3 makes floats round-trip exactly on every
            // server version (pre-12 truncates float4 at 8 digits without it).
            ("DateStyle", "ISO"),
            ("IntervalStyle", "postgres"),
            ("extra_float_digits", "3"),
            // pgoutput's text cells go through byteaout, which reads THIS
            // session's bytea_output: a role or database set to 'escape'
            // streamed `\000A` where every apply expects `\x0041`, and the
            // MySQL, Iceberg and BigQuery lanes refused every window (deep
            // review D33). The COPY plane dials through here too.
            ("bytea_output", "hex"),
            // The CDC bootstrap's walsender exports the slot's snapshot and
            // then sends nothing for the whole full load: idle in
            // transaction to the server, killed by a role or database
            // idle_in_transaction_session_timeout, and every later load or
            // span failed "invalid snapshot identifier" (deep review 2, N8;
            // D31 had fixed only the bulk read's holder). The GUC exists on
            // every server pgoutput runs on; PG 17's transaction_timeout is
            // set after connecting, where the version is known.
            ("idle_in_transaction_session_timeout", "0"),
        ];
        if bare {
            // Only who and where: the session then starts in the role's,
            // database's or server's own settings ([`Walsender::default_timezone`]).
            params.truncate(3);
        }
        if replication {
            params.push(("replication", "database"));
        }
        let merged = match (ci.options.as_deref(), options) {
            (Some(a), Some(b)) => Some(format!("{a} {b}")),
            (a, b) => a.or(b).map(str::to_string),
        };
        if let Some(o) = merged.as_deref() {
            params.push(("options", o));
        }
        for (k, v) in params {
            body.extend_from_slice(k.as_bytes());
            body.push(0);
            body.extend_from_slice(v.as_bytes());
            body.push(0);
        }
        body.push(0);
        let len = (body.len() + 4) as u32;
        self.wr
            .write_all(&len.to_be_bytes())
            .await
            .map_err(io_err)?;
        self.wr.write_all(&body).await.map_err(io_err)?;
        self.wr.flush().await.map_err(io_err)?;

        // Auth conversation, then drain parameters until ReadyForQuery.
        let mut scram: Option<ScramState> = None;
        loop {
            let (tag, msg) = self.read_message().await?;
            match tag {
                b'R' => {
                    // `read_frame` guarantees the length field is at least 4,
                    // which is a length of ZERO body bytes — so these slices
                    // are the peer's word, not a fact. A hijacked port, a
                    // proxy answering with its own protocol, or one corrupt
                    // frame aborted the whole host process here, and this is a
                    // library: the process it aborts is the caller's.
                    let short =
                        || Error::Transfer("walsender: truncated authentication request".into());
                    let code =
                        u32::from_be_bytes(msg.get(0..4).ok_or_else(short)?.try_into().unwrap());
                    // A cleartext or MD5 request is a downgrade the PEER
                    // chooses, not us: on an unverified channel a MITM can
                    // ask for the password itself, and MD5 is offline-
                    // crackable even over TLS. Allowed only when the channel
                    // is verified (verify-full) or the operator opted in
                    // (system review 2026-10-07, auth downgrade).
                    let downgrade_ok = ci.ssl == SslMode::VerifyFull || auth_downgrade_allowed();
                    let guard_downgrade = |what: &str| -> Result<()> {
                        if downgrade_ok {
                            return Ok(());
                        }
                        Err(Error::Transfer(format!(
                            "walsender: the server asked for a {what}, which exposes \
                             the password on an unverified channel (a MITM can ask \
                             for cleartext, and MD5 is offline-crackable). Use \
                             sslmode=verify-full, or set APITAP_ALLOW_INSECURE_AUTH=1 \
                             if the network is trusted"
                        )))
                    };
                    match code {
                        0 => {} // AuthenticationOk
                        3 => {
                            guard_downgrade("cleartext password")?;
                            self.send_password(&ci.password).await?;
                        }
                        5 => {
                            guard_downgrade("MD5 password")?;
                            let salt: [u8; 4] =
                                msg.get(4..8).ok_or_else(short)?.try_into().unwrap();
                            self.send_password(&md5_password(&ci.user, &ci.password, salt))
                                .await?;
                        }
                        10 => {
                            // SASL: mechanisms as cstr list. We speak
                            // SCRAM-SHA-256, without channel binding.
                            let mechs = msg
                                .get(4..)
                                .and_then(|b| std::str::from_utf8(b).ok())
                                .unwrap_or("");
                            if !mechs.contains("SCRAM-SHA-256") {
                                return Err(Error::Transfer(format!(
                                    "walsender: server offers SASL {mechs:?}, only \
                                     SCRAM-SHA-256 is supported"
                                )));
                            }
                            let st = ScramState::start();
                            let first = st.client_first();
                            let mut b = Vec::new();
                            b.extend_from_slice(b"SCRAM-SHA-256\0");
                            b.extend_from_slice(&(first.len() as u32).to_be_bytes());
                            b.extend_from_slice(first.as_bytes());
                            self.send_msg(b'p', &b).await?;
                            scram = Some(st);
                        }
                        11 => {
                            let server_first =
                                std::str::from_utf8(msg.get(4..).ok_or_else(bad_scram)?)
                                    .map_err(|_| bad_scram())?;
                            let st = scram.as_mut().ok_or_else(bad_scram)?;
                            let fin = st.client_final(server_first, &ci.password)?;
                            self.send_msg(b'p', fin.as_bytes()).await?;
                        }
                        12 => {
                            let server_final =
                                std::str::from_utf8(msg.get(4..).ok_or_else(bad_scram)?)
                                    .map_err(|_| bad_scram())?;
                            let st = scram.as_ref().ok_or_else(bad_scram)?;
                            st.verify_server(server_final)?;
                        }
                        other => {
                            return Err(Error::Transfer(format!(
                                "walsender: unsupported auth method {other}"
                            )))
                        }
                    }
                }
                b'K' => {
                    if let Some(key) = parse_backend_key_data(&msg) {
                        self.cancel_key = Some(key);
                    }
                }
                b'S' | b'N' => {} // ParameterStatus / Notice
                b'Z' => {
                    // ReadyForQuery — but when the exchange was SCRAM,
                    // reaching here is not authentication. AuthenticationOk
                    // and ReadyForQuery are words ANY peer can say; the
                    // server-final v= signature is the one artifact that
                    // requires the stored key to produce. It proves the far
                    // end holds the verifier — a fake server is caught — but
                    // not that nothing relays the exchange: without channel
                    // binding, only a verified certificate (verify-full)
                    // rules a relay out. A peer that skipped
                    // AuthenticationSASLFinal is refused here rather than
                    // trusted.
                    if let Some(st) = scram.as_ref() {
                        st.require_verified()?;
                    }
                    return Ok(());
                }
                b'E' => return Err(parse_error(&msg)),
                other => {
                    return Err(Error::Transfer(format!(
                        "walsender startup: unexpected message {:?}",
                        other as char
                    )))
                }
            }
        }
    }

    async fn send_password(&mut self, pw: &str) -> Result<()> {
        let mut b = pw.as_bytes().to_vec();
        b.push(0);
        self.send_msg(b'p', &b).await
    }

    async fn send_msg(&mut self, tag: u8, body: &[u8]) -> Result<()> {
        self.wr.write_all(&[tag]).await.map_err(io_err)?;
        self.wr
            .write_all(&((body.len() + 4) as u32).to_be_bytes())
            .await
            .map_err(io_err)?;
        self.wr.write_all(body).await.map_err(io_err)?;
        self.wr.flush().await.map_err(io_err)?;
        Ok(())
    }

    async fn read_message(&mut self) -> Result<(u8, bytes::Bytes)> {
        let rd = self.rd.as_mut().expect("direct read outside CopyBoth");
        read_frame(rd).await
    }

    /// Run one simple-protocol query (the replication grammar included) and
    /// collect text rows. Must not be called while in CopyBoth mode.
    pub(crate) async fn simple_query(&mut self, sql: &str) -> Result<Rows> {
        assert!(!self.copying, "simple_query during CopyBoth");
        let mut b = sql.as_bytes().to_vec();
        b.push(0);
        self.send_msg(b'Q', &b).await?;
        let mut rows = Vec::new();
        let mut err: Option<Error> = None;
        loop {
            let (tag, msg) = self.read_message().await?;
            match tag {
                b'T' => {} // RowDescription — text rows, we index positionally
                b'D' => {
                    // Field count and every field length are the peer's
                    // numbers. Slicing on them directly panics on a truncated
                    // frame, which in a library means the caller's process
                    // dies instead of seeing an error it could handle.
                    let short = || Error::Transfer("walsender: truncated DataRow".into());
                    let n = u16::from_be_bytes(msg.get(0..2).ok_or_else(short)?.try_into().unwrap())
                        as usize;
                    // Capacity is bounded by what the frame could possibly
                    // hold: two bytes per field at the absolute minimum.
                    let mut row = Vec::with_capacity(n.min(msg.len() / 2 + 1));
                    let mut o = 2usize;
                    for _ in 0..n {
                        let l = i32::from_be_bytes(
                            msg.get(o..o + 4).ok_or_else(short)?.try_into().unwrap(),
                        );
                        o += 4;
                        if l < 0 {
                            row.push(None);
                        } else {
                            let l = l as usize;
                            let cell = msg.get(o..o + l).ok_or_else(short)?;
                            row.push(Some(String::from_utf8_lossy(cell).into_owned()));
                            o += l;
                        }
                    }
                    rows.push(row);
                }
                b'C' | b'I' | b'S' | b'N' => {} // CommandComplete/EmptyQuery/ParameterStatus/Notice
                b'E' => err = Some(parse_error(&msg)),
                b'Z' => break,
                b'W' => {
                    // CopyBothResponse — START_REPLICATION accepted.
                    self.copying = true;
                    return Ok(rows);
                }
                other => {
                    return Err(Error::Transfer(format!(
                        "walsender query: unexpected message {:?}",
                        other as char
                    )))
                }
            }
        }
        match err {
            Some(e) => Err(e),
            None => Ok(rows),
        }
    }

    /// Send `COPY ... TO STDOUT` and consume up to the CopyOutResponse.
    /// On a server error the conversation is drained back to ReadyForQuery
    /// so the connection stays usable for the next span.
    pub(crate) async fn copy_out_start(&mut self, sql: &str) -> Result<()> {
        assert!(!self.copying, "copy_out during CopyBoth");
        self.copy_eof = false;
        self.co_head_len = 0;
        self.co_tag = 0;
        self.co_left = 0;
        self.co_err.clear();
        let mut b = sql.as_bytes().to_vec();
        b.push(0);
        self.send_msg(b'Q', &b).await?;
        loop {
            let (tag, msg) = self.read_message().await?;
            match tag {
                b'H' => return Ok(()), // CopyOutResponse
                b'S' | b'N' => {}      // ParameterStatus / Notice
                b'E' => {
                    let e = parse_error(&msg);
                    self.drain_to_ready().await?;
                    return Err(e);
                }
                other => {
                    return Err(Error::Transfer(format!(
                        "copy_out: unexpected message {:?}",
                        other as char
                    )))
                }
            }
        }
    }

    /// Append CopyData payloads into `buf` (cleared first) until it holds at
    /// least `target` bytes or the COPY ends. Returns `false` exactly once:
    /// when the stream is consumed through ReadyForQuery and `buf` is empty.
    ///
    /// The frame scan is SYNCHRONOUS over `fill_buf` windows: one await
    /// refills ~1 MiB, then message headers parse and payload runs copy in
    /// a plain loop. The previous shape (two async `read_exact` per
    /// message ≈ per row) profiled at 23.7% of a 0.5-core read — 20M
    /// future polls per 10M rows was the whole cost.
    pub(crate) async fn copy_out_next(&mut self, buf: &mut Vec<u8>, target: usize) -> Result<bool> {
        buf.clear();
        if self.copy_eof {
            return Ok(false);
        }
        loop {
            let rd = self
                .rd
                .as_mut()
                .expect("copy_out while the read half is present");
            // ONE await per window; everything below is a sync scan.
            let avail = rd.fill_buf().await.map_err(io_err)?;
            if avail.is_empty() {
                return Err(Error::Transfer(
                    "copy_out: connection closed mid-stream".into(),
                ));
            }
            let n = avail.len();
            let mut i = 0usize;
            let mut done = false;
            let mut err: Option<Error> = None;
            // Local copies keep the scan in registers; write back after.
            let mut co_tag = self.co_tag;
            let mut co_left = self.co_left;
            while i < n {
                if co_left > 0 {
                    // Inside a message payload: one run, bounded by the window.
                    let take = (n - i).min(co_left);
                    match co_tag {
                        b'd' => buf.extend_from_slice(&avail[i..i + take]),
                        b'E' => self.co_err.extend_from_slice(&avail[i..i + take]),
                        _ => {} // Z status byte / CopyDone / CommandComplete / …
                    }
                    co_left -= take;
                    i += take;
                    if co_left == 0 {
                        match co_tag {
                            b'Z' => {
                                done = true;
                                break;
                            }
                            b'E' => {
                                err = Some(parse_error(&std::mem::take(&mut self.co_err)));
                                break;
                            }
                            // A filled piece returns; the tail of the window
                            // stays buffered for the next call.
                            b'd' if buf.len() >= target => break,
                            _ => {}
                        }
                    }
                    continue;
                }
                let (tag, len) = if self.co_head_len == 0 && n - i >= 5 {
                    // Common case: the whole header sits in the window.
                    let tag = avail[i];
                    let len = u32::from_be_bytes(avail[i + 1..i + 5].try_into().unwrap()) as usize;
                    i += 5;
                    (tag, len)
                } else {
                    // Straddling header: accumulate across windows.
                    let have = self.co_head_len as usize;
                    let take = (n - i).min(5 - have);
                    self.co_head[have..have + take].copy_from_slice(&avail[i..i + take]);
                    self.co_head_len += take as u8;
                    i += take;
                    if self.co_head_len < 5 {
                        break; // window exhausted mid-header
                    }
                    self.co_head_len = 0;
                    (
                        self.co_head[0],
                        u32::from_be_bytes(self.co_head[1..5].try_into().unwrap()) as usize,
                    )
                };
                if len < 4 {
                    err = Some(Error::Transfer("copy_out: bad message length".into()));
                    break;
                }
                match tag {
                    b'd' | b'Z' | b'E' | b'c' | b'C' | b'S' | b'N' | b'A' => {}
                    other => {
                        err = Some(Error::Transfer(format!(
                            "copy_out: unexpected message {:?}",
                            other as char
                        )));
                        break;
                    }
                }
                co_tag = tag;
                co_left = len - 4;
                // Z carries a status byte and E a body in practice, but a
                // zero-payload one must still terminate, not no-op.
                if co_left == 0 && matches!(tag, b'Z' | b'E') {
                    if tag == b'Z' {
                        done = true;
                    } else {
                        err = Some(parse_error(&[]));
                    }
                    break;
                }
            }
            self.co_tag = co_tag;
            self.co_left = co_left;
            rd.consume(i);
            if let Some(e) = err {
                self.copy_eof = true;
                self.drain_to_ready().await?;
                return Err(e);
            }
            if done {
                self.copy_eof = true;
                return Ok(!buf.is_empty());
            }
            if buf.len() >= target {
                return Ok(true);
            }
        }
    }

    /// The unconsumed owned window.
    pub(crate) fn co_window(&self) -> &[u8] {
        &self.co_win[self.co_win_pos..]
    }

    pub(crate) fn co_advance(&mut self, n: usize) {
        self.co_win_pos += n;
    }

    /// Compact the consumed prefix, then APPEND fresh bytes: first any
    /// leftovers the BufReader holds, else a direct socket read. Always
    /// adds at least one byte or errors — the zero-progress guarantee the
    /// framed consumer relies on.
    pub(crate) async fn co_refill(&mut self) -> Result<()> {
        if self.co_win_pos > 0 {
            if self.co_win_pos >= self.co_win.len() {
                self.co_win.clear();
            } else {
                let len = self.co_win.len();
                self.co_win.copy_within(self.co_win_pos.., 0);
                self.co_win.truncate(len - self.co_win_pos);
            }
            self.co_win_pos = 0;
        }
        let rd = self
            .rd
            .as_mut()
            .expect("copy_out while the read half is present");
        let buffered_len = {
            let b = rd.buffer();
            if !b.is_empty() {
                self.co_win.extend_from_slice(b);
                b.len()
            } else {
                0
            }
        };
        if buffered_len > 0 {
            rd.consume(buffered_len);
            return Ok(());
        }
        let reserve_bytes = match rd.get_ref() {
            PgRead::Tcp(_) => (1usize << 20).saturating_sub(self.co_win.len()).max(256 << 10),
            PgRead::Tls(_) => 64 << 10,
        };
        self.co_win.reserve(reserve_bytes);
        let n = rd
            .get_mut()
            .read_buf(&mut self.co_win)
            .await
            .map_err(io_err)?;
        if n == 0 {
            return Err(Error::Transfer(
                "copy_out: connection closed mid-stream".into(),
            ));
        }
        Ok(())
    }

    /// Handle ONE control message at the head of the owned window (the
    /// framed consumer stopped on a non-'d' header). Returns true when the
    /// COPY conversation is DONE (ReadyForQuery consumed).
    pub(crate) async fn co_control(&mut self) -> Result<bool> {
        while self.co_window().len() < 5 {
            self.co_refill().await?;
        }
        let w = self.co_window();
        let tag = w[0];
        let len = u32::from_be_bytes(w[1..5].try_into().unwrap()) as usize;
        if len < 4 {
            return Err(Error::Transfer("copy_out: bad message length".into()));
        }
        // Same ceiling as `read_frame`, and for the same reason: this loop
        // refills until the window holds `len` bytes, so a peer answering
        // with 0xFFFFFFFF grows `co_win` to four gigabytes before anything
        // downstream gets a chance to reject the message.
        if len > MAX_FRAME {
            return Err(Error::Transfer(format!(
                "copy_out: message announces {len} bytes, past the 1 GB \
                 protocol limit — the peer on this socket is not answering \
                 the Postgres frontend protocol"
            )));
        }
        while self.co_window().len() < 5 + (len - 4) {
            self.co_refill().await?;
        }
        let body_len = len - 4;
        match tag {
            b'Z' => {
                self.co_advance(5 + body_len);
                self.copy_eof = true;
                return Ok(true);
            }
            b'E' => {
                let body = self.co_window()[5..5 + body_len].to_vec();
                self.co_advance(5 + body_len);
                let e = parse_error(&body);
                self.copy_eof = true;
                // Drain to ReadyForQuery through the window.
                loop {
                    while self.co_window().len() < 5 {
                        self.co_refill().await?;
                    }
                    let w = self.co_window();
                    let t = w[0];
                    let l = u32::from_be_bytes(w[1..5].try_into().unwrap()) as usize;
                    // Draining after an error is still the peer's protocol,
                    // and a peer that just sent us an error is exactly the
                    // one worth not trusting with an allocation. The length
                    // also has to be at least 4 or the advance below would
                    // walk backwards through the window.
                    if !(4..=MAX_FRAME).contains(&l) {
                        return Err(e);
                    }
                    while self.co_window().len() < 1 + l {
                        self.co_refill().await?;
                    }
                    self.co_advance(1 + l);
                    if t == b'Z' {
                        return Err(e);
                    }
                }
            }
            // CopyDone / CommandComplete / ParameterStatus / Notice / …
            b'c' | b'C' | b'S' | b'N' | b'A' => {
                self.co_advance(5 + body_len);
                return Ok(false);
            }
            other => {
                return Err(Error::Transfer(format!(
                    "copy_out: unexpected message {:?}",
                    other as char
                )))
            }
        }
    }

    async fn drain_to_ready(&mut self) -> Result<()> {
        loop {
            let (tag, _) = self.read_message().await?;
            if tag == b'Z' {
                return Ok(());
            }
        }
    }

    /// `START_REPLICATION SLOT ... LOGICAL ...` — enters CopyBoth mode.
    ///
    /// Tries pgoutput proto v2 with `streaming` first: the server then ships
    /// a big transaction WHILE decoding it (blocks flush every
    /// `logical_decoding_work_mem`), so the client consumes concurrently
    /// with the server's own WAL scan instead of waiting for the full
    /// decode. The flush threshold is the server's own value unless the
    /// operator set `APITAP_DECODE_WORKMEM` (capped at 256 MiB); the client
    /// never raises it implicitly. If the server refuses v2 (pre-14), fall
    /// back to v1.
    ///
    /// `APITAP_PG_BINARY=1` adds `binary 'true'` (PG14+) to the first
    /// attempt: the walsender then ships `send`-format tuples instead of
    /// running every column through its text output function. Those output
    /// functions execute inside the ONE pegged walsender process that is the
    /// measured per-slot ceiling (benchmarks/gcp-cdc-100tables.md Part 7);
    /// with binary on, apitap renders the text itself (wire::pgbindec) on a
    /// core that idles 60%+ in every receipt. Opt-in while the renderer's
    /// type coverage is the common scalar set — an unsupported OID fails the
    /// drain loudly, before anything is applied or confirmed.
    pub(crate) async fn start_replication(
        &mut self,
        slot: &str,
        start_lsn: u64,
        publication: &str,
        want_binary: bool,
    ) -> Result<()> {
        let binary = want_binary;
        // Re-issued rather than trusted because the startup `options` attempt
        // falls back to a plain connection when the server rejects it, and a
        // run that quietly lost an explicit setting is how a large transaction
        // starts spilling to pg_replslot. With no `APITAP_DECODE_WORKMEM` the
        // server's own value stands (review P5: apitap used to raise 1 GiB on
        // every session, including production sources it does not own).
        if let Some(workmem) = decode_workmem_override()? {
            self.simple_query(&format!(
                "SET logical_decoding_work_mem = '{}'",
                workmem.replace('\'', "")
            ))
            .await
            .ok();
        }
        if binary {
            let v2b = format!(
                "START_REPLICATION SLOT \"{slot}\" LOGICAL {} (\"proto_version\" '2', \
                 \"publication_names\" '{publication}', \"streaming\" 'true', \
                 \"binary\" 'true')",
                lsn_to_string(start_lsn)
            );
            // A refusal (pre-14 server) falls through to the text attempts —
            // simple_query drains to ReadyForQuery, the session stays usable.
            let _ = self.simple_query(&v2b).await;
            if self.copying {
                self.stream_binary = true;
            }
        }
        if !self.copying {
            let v2 = format!(
                "START_REPLICATION SLOT \"{slot}\" LOGICAL {} (\"proto_version\" '2', \
                 \"publication_names\" '{publication}', \"streaming\" 'true')",
                lsn_to_string(start_lsn)
            );
            if self.simple_query(&v2).await.is_err() || !self.copying {
                // (already set above from APITAP_DECODE_WORKMEM)
                let v1 = format!(
                    "START_REPLICATION SLOT \"{slot}\" LOGICAL {} (\"proto_version\" '1', \
                     \"publication_names\" '{publication}')",
                    lsn_to_string(start_lsn)
                );
                self.simple_query(&v1).await?;
            }
        }
        if !self.copying {
            return Err(Error::Transfer(
                "walsender: START_REPLICATION did not enter copy mode".into(),
            ));
        }
        // Hand the read half to the scanner: from here until
        // stop_replication, frames arrive through the owned window while
        // this task decodes — no pump task, no channel (L1b).
        self.scan = Some(FrameScanner::new());
        Ok(())
    }

    /// Whether the running CopyBoth session negotiated `binary 'true'` — see
    /// the field docs. Read once per run by the drain to pick destination
    /// body formats.
    pub(crate) fn stream_binary(&self) -> bool {
        self.stream_binary
    }

    /// Next CopyBoth event. `None` when the server ended the stream.
    pub(crate) async fn next_event(&mut self) -> Result<Option<WalEvent>> {
        assert!(self.copying, "next_event outside CopyBoth");
        loop {
            let next = {
                let rd = self.rd.as_mut().expect("read half present in CopyBoth");
                let scan = self.scan.as_mut().expect("scanner present in CopyBoth");
                scan.next_raw(rd).await?
            };
            let Some((tag, msg)) = next else {
                // Quiet for a ping interval: ask for a keepalive (N10). The
                // lsn is the last one this session reported — nothing new is
                // confirmed, and before any report it is InvalidXLogRecPtr,
                // which the server takes as "no position".
                self.standby_status(self.reported, true).await?;
                continue;
            };
            match tag {
                b'd' => {
                    // XLogData carries a 25-byte header; a keepalive 18. A
                    // frame shorter than the header it claims is a protocol
                    // error, not a reason to panic on a slice.
                    let short = || Error::Transfer("walsender: truncated CopyData frame".into());
                    match msg.first() {
                        Some(b'w') => {
                            if msg.len() < 25 {
                                return Err(short());
                            }
                            let wal_start = u64::from_be_bytes(msg[1..9].try_into().unwrap());
                            // bytes 9..17 wal_end, 17..25 server clock — unused.
                            // `advance` on the owned Bytes: a pointer bump
                            // with no refcount promotion — `slice(25..)`
                            // allocated a second handle per frame (L1a,
                            // system review 2026-10-07 §5.3).
                            let mut payload = msg;
                            payload.advance(25);
                            return Ok(Some(WalEvent::XLogData { wal_start, payload }));
                        }
                        Some(b'k') => {
                            if msg.len() < 9 {
                                return Err(short());
                            }
                            let wal_end = u64::from_be_bytes(msg[1..9].try_into().unwrap());
                            let reply_requested = msg.get(17).copied().unwrap_or(0) == 1;
                            return Ok(Some(WalEvent::Keepalive {
                                wal_end,
                                reply_requested,
                            }));
                        }
                        _ => {
                            return Err(Error::Transfer("walsender: unknown CopyData frame".into()))
                        }
                    }
                }
                b'c' => {
                    // Server CopyDone: acknowledge and fall out of copy mode.
                    self.copying = false;
                    return Ok(None);
                }
                b'E' => return Err(parse_error(&msg)),
                b'N' => {} // NoticeResponse
                other => {
                    return Err(Error::Transfer(format!(
                        "walsender copy: unexpected message {:?}",
                        other as char
                    )))
                }
            }
        }
    }

    /// Standby status update — reports `lsn` as written/flushed/applied.
    /// This is the ONLY thing that lets Postgres discard slot WAL; callers
    /// send it exactly once per run, after the destination commit.
    pub(crate) async fn standby_status(&mut self, lsn: u64, request_reply: bool) -> Result<()> {
        self.reported = lsn;
        let now_us = chrono::Utc::now().timestamp_micros() - PG_EPOCH_OFFSET_US;
        let mut b = Vec::with_capacity(35);
        b.push(b'r');
        for _ in 0..3 {
            b.extend_from_slice(&lsn.to_be_bytes());
        }
        b.extend_from_slice(&now_us.to_be_bytes());
        b.push(request_reply as u8);
        self.send_msg(b'd', &b).await
    }

    /// Leave CopyBoth mode cleanly (CopyDone handshake) so the session can
    /// run further simple queries or close gracefully.
    pub(crate) async fn stop_replication(&mut self) -> Result<()> {
        if !self.copying {
            return Ok(());
        }
        self.send_msg(b'c', &[]).await?;
        // Bounded. This waits for the server to finish the CopyBoth
        // conversation, and a path that is half-dead — a NAT or load
        // balancer that reaped the flow without sending an RST — never
        // sends the ReadyForQuery this loop is waiting for. Unbounded, a
        // run that had already failed then parked here indefinitely
        // instead of returning the error it was carrying. The drain is
        // over either way; the only question is how long to be polite
        // about it.
        const DRAIN_SECS: u64 = 30;
        let mut err: Option<Error> = None;
        let drained = tokio::time::timeout(std::time::Duration::from_secs(DRAIN_SECS), async {
            loop {
                let next = {
                    let rd = self.rd.as_mut().expect("read half present in CopyBoth");
                    let scan = self.scan.as_mut().expect("scanner present in CopyBoth");
                    scan.next_raw(rd).await?
                };
                // A quiet interval here needs no ping: the 30 s bound ends it.
                let Some((tag, msg)) = next else { continue };
                match tag {
                    b'Z' => return Ok(()),
                    b'E' => err = Some(parse_error(&msg)),
                    _ => {} // drain in-flight frames (d/c/N/C)
                }
            }
        })
        .await;
        self.copying = false;
        self.scan = None;
        match drained {
            Ok(Ok(())) => match err {
                Some(e) => Err(e),
                None => Ok(()),
            },
            Ok(Err(e)) => Err(e),
            Err(_) => match err {
                Some(e) => Err(e),
                None => Err(Error::Transfer(format!(
                    "walsender: the server did not finish the replication \
                     conversation within {DRAIN_SECS}s — the connection is \
                     half-open (a firewall or load balancer reaped it). The \
                     window's data is unaffected; re-run to continue from the \
                     watermark."
                ))),
            },
        }
    }
}

fn io_err(e: std::io::Error) -> Error {
    // This socket serves BOTH the replication connection and the bulk raw-COPY
    // plane (connect_sql), so the message must not name a subsystem the caller
    // may not be using: a bulk transfer that died here used to report
    // "walsender io: early eof", sending users to read up on replication
    // settings that had nothing to do with it.
    if e.kind() == std::io::ErrorKind::UnexpectedEof {
        return Error::Transfer(
            "postgres closed the connection mid-stream — a server restart, a pg_terminate_backend, an idle/statement timeout, or a dropped network path. Nothing was committed at the destination (bulk loads swap only at the end, and a CDC watermark advances only with its data), so re-running is safe and is the recovery."
                .into(),
        );
    }
    Error::Transfer(format!("postgres wire io: {e}"))
}

fn bad_scram() -> Error {
    Error::Transfer("walsender: malformed SCRAM exchange".into())
}

fn parse_error(msg: &[u8]) -> Error {
    // ErrorResponse: fields of (type u8, cstr) until 0.
    let (mut code, mut text) = (String::new(), String::new());
    let mut i = 0;
    while i < msg.len() && msg[i] != 0 {
        let t = msg[i];
        let end = msg[i + 1..].iter().position(|&c| c == 0).map(|p| i + 1 + p);
        let Some(end) = end else { break };
        let v = String::from_utf8_lossy(&msg[i + 1..end]).into_owned();
        match t {
            b'C' => code = v,
            b'M' => text = v,
            _ => {}
        }
        i = end + 1;
    }
    Error::Transfer(format!("walsender: server error {code}: {text}"))
}

/// A startup refusal of a `-c` parameter: invalid_parameter_value (22023),
/// undefined_object (42704), or insufficient_privilege (42501, a SUSET GUC
/// for a non-superuser) — the codes `parse_error` puts in its text.
fn is_guc_rejection(e: &Error) -> bool {
    let m = e.to_string();
    ["22023", "42704", "42501"]
        .iter()
        .any(|c| m.contains(&format!("walsender: server error {c}:")))
}

fn md5_password(user: &str, password: &str, salt: [u8; 4]) -> String {
    use md5::Md5;
    let inner = hex::encode(Md5::digest(format!("{password}{user}")));
    let outer = hex::encode(Md5::digest([inner.as_bytes(), &salt].concat()));
    format!("md5{outer}")
}

// ============================================================================
// SCRAM-SHA-256 (RFC 5802/7677), no channel binding (gs2 header "n,,").
// ============================================================================

struct ScramState {
    nonce: String,
    client_first_bare: String,
    /// Set by client_final for verify_server.
    server_signature: std::cell::RefCell<Option<Vec<u8>>>,
    /// Set ONLY by verify_server accepting a matching v= signature. This is
    /// the bit `require_verified` gates startup on: without it, a peer could
    /// skip AuthenticationSASLFinal, say AuthenticationOk, and be believed.
    verified: std::cell::Cell<bool>,
}

impl ScramState {
    fn start() -> Self {
        let nonce = uuid::Uuid::new_v4().simple().to_string();
        let client_first_bare = format!("n=,r={nonce}");
        Self {
            nonce,
            client_first_bare,
            server_signature: Default::default(),
            verified: Default::default(),
        }
    }

    fn client_first(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    fn client_final(&self, server_first: &str, password: &str) -> Result<String> {
        let mut r = None;
        let mut s = None;
        let mut i = None;
        for part in server_first.split(',') {
            match part.split_once('=') {
                Some(("r", v)) => r = Some(v.to_string()),
                Some(("s", v)) => s = Some(v.to_string()),
                Some(("i", v)) => i = v.parse::<u32>().ok(),
                _ => {}
            }
        }
        let (r, s, i) = (
            r.ok_or_else(bad_scram)?,
            s.ok_or_else(bad_scram)?,
            i.ok_or_else(bad_scram)?,
        );
        if !r.starts_with(&self.nonce) {
            return Err(Error::Transfer("walsender: SCRAM nonce mismatch".into()));
        }
        // The iteration count is the peer's number, and it drives the
        // synchronous PBKDF2 loop in `hi` on a runtime thread — before
        // anything about this peer has been authenticated. RFC 7677's own
        // example vector uses 4096 and real servers ship 4096–15000
        // (Postgres defaults to 4096); a peer demanding orders of magnitude
        // more is broken or burning our CPU on purpose (i=2^31 pins a core
        // for hours before any authentication result). Refused by name, not
        // silently clamped — a clamped count would compute the wrong proof
        // and surface as a baffling authentication failure.
        const MAX_ITERATIONS: u32 = 1_000_000;
        if i > MAX_ITERATIONS {
            return Err(Error::Transfer(format!(
                "walsender: SCRAM server-first demands i={i} PBKDF2 \
                 iterations, past the {MAX_ITERATIONS} cap. Real servers use \
                 4096–15000; a count this size is a misconfigured or hostile \
                 peer, and obeying it would pin a core before authentication."
            )));
        }
        let salt = B64.decode(&s).map_err(|_| bad_scram())?;
        let salted = hi_cached(password.as_bytes(), &salt, i);
        let client_key = hmac_sha256(&salted, b"Client Key");
        let stored_key = Sha256::digest(&client_key);
        let without_proof = format!("c={},r={r}", B64.encode(b"n,,"));
        let auth_message = format!("{},{server_first},{without_proof}", self.client_first_bare);
        let client_sig = hmac_sha256(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(client_sig.iter())
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = hmac_sha256(&salted, b"Server Key");
        *self.server_signature.borrow_mut() =
            Some(hmac_sha256(&server_key, auth_message.as_bytes()));
        Ok(format!("{without_proof},p={}", B64.encode(proof)))
    }

    /// The server-authentication half of SCRAM. The v= signature is
    /// HMAC(ServerKey, auth-message), and ServerKey comes out of the same
    /// salted password as our own proof — so a valid v= can only be produced
    /// by a peer that actually holds this user's stored credentials: a fake
    /// server, or one with a different password store, cannot produce it,
    /// which is why the startup loop refuses to finish until this has
    /// passed. It does NOT detect a man-in-the-middle that relays the real
    /// server's answer unchanged — apitap sends no channel binding, so only
    /// a verified certificate (sslmode=verify-full) rules that out.
    fn verify_server(&self, server_final: &str) -> Result<()> {
        let v = server_final
            .strip_prefix("v=")
            .ok_or_else(|| {
                Error::Transfer(
                    "walsender: SCRAM server-final carries no v= signature — the \
                 peer never proved it knows the password, as a fake server would \
                 not; refusing to treat the connection as authenticated."
                        .into(),
                )
            })?
            .trim_end_matches(['\0', '\n']);
        let got = B64.decode(v).map_err(|_| bad_scram())?;
        let want = self.server_signature.borrow();
        let want = want.as_deref().ok_or_else(bad_scram)?;
        // Constant-time compare: an early-exit == leaks how many leading
        // bytes matched through timing, which is the oracle that lets a
        // signature be forged byte by byte. Only the (public, fixed) length
        // may decide anything early.
        let mut diff = u8::from(want.len() != got.len());
        for (a, b) in want.iter().zip(got.iter()) {
            diff |= a ^ b;
        }
        if diff != 0 {
            return Err(Error::Transfer(
                "walsender: SCRAM server signature mismatch — the peer does \
                 NOT know this user's password. Either the connection is being \
                 intercepted (sslmode=require encrypts without verifying the \
                 certificate, so TLS alone rules nothing out) or it reached a \
                 server with a different password store."
                    .into(),
            ));
        }
        self.verified.set(true);
        Ok(())
    }

    /// The startup gate: SCRAM is complete ONLY once verify_server accepted
    /// a v= signature. AuthenticationOk and ReadyForQuery are claims any
    /// peer can make; the signature is the proof.
    fn require_verified(&self) -> Result<()> {
        if self.verified.get() {
            return Ok(());
        }
        Err(Error::Transfer(
            "walsender: the server completed SCRAM without ever sending its \
             v= signature (AuthenticationSASLFinal) — it never proved it \
             knows the password, as a fake server would not; refusing the \
             connection."
                .into(),
        ))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    hmac_sha256_arr(key, data).to_vec()
}

#[inline]
fn hmac_sha256_arr(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("any key length");
    m.update(data);
    m.finalize().into_bytes().into()
}

/// PBKDF2-HMAC-SHA256 with dkLen = one block (RFC 2898 `Hi` from RFC 5802), using stack `[u8; 32]`
/// intermediates and a bounded process-wide cache keyed by `(SHA256(password), salt, iterations)`
/// so parallel fan-in `Walsender` connections compute PBKDF2 once per `(user, salt, i)`.
fn hi_cached(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    static SCRAM_CACHE: std::sync::OnceLock<
        std::sync::Mutex<Vec<([u8; 32], Vec<u8>, u32, [u8; 32])>>,
    > = std::sync::OnceLock::new();
    let pw_hash: [u8; 32] = Sha256::digest(password).into();
    let cache = SCRAM_CACHE.get_or_init(|| std::sync::Mutex::new(Vec::new()));
    if let Ok(g) = cache.lock() {
        for (h, s, it, salted) in g.iter() {
            if *h == pw_hash && *it == iterations && s.as_slice() == salt {
                return *salted;
            }
        }
    }
    let mut first_msg = Vec::with_capacity(salt.len() + 4);
    first_msg.extend_from_slice(salt);
    first_msg.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac_sha256_arr(password, &first_msg);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac_sha256_arr(password, &u);
        for k in 0..32 {
            out[k] ^= u[k];
        }
    }
    if let Ok(mut g) = cache.lock() {
        if g.len() >= 16 {
            g.clear();
        }
        g.push((pw_hash, salt.to_vec(), iterations, out));
    }
    out
}

/// PBKDF2-HMAC-SHA256 with dkLen = one block (RFC 2898 `Hi` from RFC 5802).
#[cfg(test)]
fn hi(password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut u = hmac_sha256(password, &[salt, &1u32.to_be_bytes()].concat());
    let mut out = u.clone();
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for (o, b) in out.iter_mut().zip(u.iter()) {
            *o ^= b;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    /// P2: only a parameter refusal falls back to a plain startup.
    #[test]
    fn only_a_parameter_refusal_retries_without_it() {
        let frame = |code: &str| {
            let mut m = vec![b'C'];
            m.extend_from_slice(code.as_bytes());
            m.extend_from_slice(b"\0Mx\0\0");
            super::parse_error(&m)
        };
        assert!(super::is_guc_rejection(&frame("22023")));
        assert!(super::is_guc_rejection(&frame("42501")));
        assert!(
            !super::is_guc_rejection(&frame("28P01")),
            "a wrong password is the answer"
        );
        assert!(!super::is_guc_rejection(&crate::error::Error::Transfer(
            "walsender connect: refused".into()
        )));
    }

    /// P2/T19: a server that accepts the socket and never answers startup
    /// is a named error within the deadline, not a hang.
    #[test]
    fn a_silent_server_is_a_connect_timeout() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = l.local_addr().unwrap().port();
            tokio::spawn(async move {
                let (_held, _) = l.accept().await.unwrap();
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            });
            std::env::set_var("APITAP_PG_CONNECT_TIMEOUT_SECS", "2");
            let url = format!("postgres://u@127.0.0.1:{port}/d?sslmode=disable");
            let r = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                super::Walsender::connect_sql(&url),
            )
            .await;
            std::env::remove_var("APITAP_PG_CONNECT_TIMEOUT_SECS");
            let e = r
                .expect("the connect must give up by itself")
                .err()
                .expect("no server answered");
            assert!(
                e.to_string().contains("APITAP_PG_CONNECT_TIMEOUT_SECS"),
                "{e}"
            );
        });
    }

    /// The decode-work-memory policy: unset follows the server, an explicit
    /// value is honored up to 256 MiB, anything larger or unparseable is a
    /// loud refusal — never a silent 1 GiB raise on the user's source
    /// (system review 2026-10-07, P5).
    #[test]
    fn decode_workmem_follows_the_server_unless_explicitly_capped() {
        std::env::remove_var("APITAP_DECODE_WORKMEM");
        assert_eq!(super::decode_workmem_override().unwrap(), None);
        std::env::set_var("APITAP_DECODE_WORKMEM", "off");
        assert_eq!(super::decode_workmem_override().unwrap(), None);
        std::env::set_var("APITAP_DECODE_WORKMEM", "64MB");
        assert_eq!(
            super::decode_workmem_override().unwrap().as_deref(),
            Some("64MB")
        );
        std::env::set_var("APITAP_DECODE_WORKMEM", "256 MB");
        assert!(super::decode_workmem_override().is_ok());
        std::env::set_var("APITAP_DECODE_WORKMEM", "1GB");
        let e = super::decode_workmem_override().unwrap_err();
        assert!(e.to_string().contains("256 MiB cap"), "{e}");
        std::env::set_var("APITAP_DECODE_WORKMEM", "lots");
        assert!(super::decode_workmem_override().is_err());
        std::env::remove_var("APITAP_DECODE_WORKMEM");
        assert_eq!(super::parse_pg_size("1.5GB"), Some(1_610_612_736));
        assert_eq!(super::parse_pg_size("1024"), Some(1024));
        assert_eq!(super::parse_pg_size("64 kb"), Some(65536));
        assert_eq!(super::parse_pg_size("12x"), None);
    }

    /// A downgrade needs an explicit "1": unset, anything else, and even
    /// "true" are refusals (system review 2026-10-07, auth downgrade).
    #[test]
    fn insecure_auth_downgrade_needs_an_explicit_one() {
        std::env::remove_var("APITAP_ALLOW_INSECURE_AUTH");
        assert!(!super::auth_downgrade_allowed());
        std::env::set_var("APITAP_ALLOW_INSECURE_AUTH", "true");
        assert!(!super::auth_downgrade_allowed());
        std::env::set_var("APITAP_ALLOW_INSECURE_AUTH", "1");
        assert!(super::auth_downgrade_allowed());
        std::env::remove_var("APITAP_ALLOW_INSECURE_AUTH");
    }

    /// The receive-buffer knob: unset = the 4 MiB default, 0/off leaves the
    /// kernel default, junk falls back — a typo cannot silently turn the
    /// bump off (untried-levers inventory #6).
    #[test]
    fn recv_buffer_bytes_defaults_disables_and_rejects_junk() {
        let _g = crate::dialect::postgres::env_guard();
        std::env::remove_var("APITAP_RECV_BUF_BYTES");
        assert_eq!(super::recv_buffer_bytes(), super::RECV_BUF_BYTES);
        std::env::set_var("APITAP_RECV_BUF_BYTES", "0");
        assert_eq!(super::recv_buffer_bytes(), 0);
        std::env::set_var("APITAP_RECV_BUF_BYTES", "off");
        assert_eq!(super::recv_buffer_bytes(), 0);
        std::env::set_var("APITAP_RECV_BUF_BYTES", "not-a-number");
        assert_eq!(super::recv_buffer_bytes(), super::RECV_BUF_BYTES);
        std::env::set_var("APITAP_RECV_BUF_BYTES", "1048576");
        assert_eq!(super::recv_buffer_bytes(), 1 << 20);
        std::env::remove_var("APITAP_RECV_BUF_BYTES");
    }

    /// The coalescing knob: unset = 500 µs, 0/off disables (A/B control),
    /// junk falls back — a typo cannot silently turn coalescing off
    /// (system review 2026-10-07 §5.3 L2).
    #[test]
    fn the_read_coalescer_has_a_safe_default_and_an_off_switch() {
        std::env::remove_var("APITAP_READ_COALESCE_US");
        assert_eq!(super::read_coalesce_us(), super::READ_COALESCE_US);
        // The tuned default is part of the contract: a drift back to the
        // 500 µs of old would silently undo the measured win (§14.31).
        assert_eq!(super::READ_COALESCE_US, 5000);
        std::env::set_var("APITAP_READ_COALESCE_US", "0");
        assert_eq!(super::read_coalesce_us(), 0);
        std::env::set_var("APITAP_READ_COALESCE_US", "off");
        assert_eq!(super::read_coalesce_us(), 0);
        std::env::set_var("APITAP_READ_COALESCE_US", "junk");
        assert_eq!(super::read_coalesce_us(), super::READ_COALESCE_US);
        std::env::set_var("APITAP_READ_COALESCE_US", "2000");
        assert_eq!(super::read_coalesce_us(), 2000);
        std::env::remove_var("APITAP_READ_COALESCE_US");
    }

    use super::*;

    /// RFC 7677's published SCRAM-SHA-256 test vector — including the
    /// server-authentication half: the v= signature must be REQUIRED, not
    /// merely checked when the server happens to send one.
    #[test]
    fn scram_matches_the_rfc7677_vector() {
        let st = ScramState {
            nonce: "rOprNGfwEbeRWgbNEkqO".into(),
            client_first_bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".into(),
            server_signature: Default::default(),
            verified: Default::default(),
        };
        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                            s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let fin = st.client_final(server_first, "pencil").unwrap();
        assert_eq!(
            fin,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        // Before the server-final arrives, the exchange must NOT count as
        // complete — this is what the startup loop's gate leans on when a
        // peer skips AuthenticationSASLFinal and jumps to AuthenticationOk.
        assert!(st.require_verified().is_err(), "unverified must not pass");
        st.verify_server("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        st.require_verified().unwrap();
        // A signature the RFC vector does NOT produce (first byte flipped)
        // is a peer that does not know the password: rejected, and the
        // verified bit stays down.
        let st2 = ScramState {
            nonce: "rOprNGfwEbeRWgbNEkqO".into(),
            client_first_bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".into(),
            server_signature: Default::default(),
            verified: Default::default(),
        };
        st2.client_final(server_first, "pencil").unwrap();
        assert!(st2
            .verify_server("v=7rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .is_err());
        assert!(st2.require_verified().is_err(), "a bad v= must not verify");
        // And a server-final with no v= at all is the same refusal.
        assert!(st2.verify_server("e=other-error").is_err());
        assert!(st2.require_verified().is_err());
    }

    /// A hostile iteration count must be refused before the PBKDF2 loop
    /// runs, not obeyed (i=2^31 pins a core for hours) and not clamped
    /// (a clamped count computes the wrong proof).
    #[test]
    fn scram_refuses_a_hostile_iteration_count() {
        let st = ScramState {
            nonce: "rOprNGfwEbeRWgbNEkqO".into(),
            client_first_bare: "n=user,r=rOprNGfwEbeRWgbNEkqO".into(),
            server_signature: Default::default(),
            verified: Default::default(),
        };
        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                            s=W22ZaJ0SNY7soEsUEjb6gQ==,i=2000000000";
        let e = st.client_final(server_first, "pencil").unwrap_err();
        assert!(
            format!("{e}").contains("iterations"),
            "refusal names the cap"
        );
    }

    #[test]
    fn md5_password_matches_postgres_formula() {
        // Known-answer computed with PG's own algorithm.
        assert_eq!(
            md5_password("u", "p", [1, 2, 3, 4]),
            format!("md5{}", {
                use md5::{Digest, Md5};
                let inner = hex::encode(Md5::digest("pu"));
                hex::encode(Md5::digest([inner.as_bytes(), &[1, 2, 3, 4][..]].concat()))
            })
        );
    }

    #[test]
    fn error_response_parses_code_and_message() {
        let mut msg = Vec::new();
        msg.extend_from_slice(b"C42601\0");
        msg.extend_from_slice(b"Msyntax error\0");
        msg.push(0);
        let e = parse_error(&msg);
        let s = format!("{e}");
        assert!(s.contains("42601") && s.contains("syntax error"));
    }

    #[test]
    fn url_parse_reads_sslmode_and_decodes_credentials() {
        let _g = crate::dialect::postgres::env_guard();
        let ci = parse_url("postgres://u%40x:p%3Aw@h:5433/db").unwrap();
        assert_eq!((ci.user.as_str(), ci.password.as_str()), ("u@x", "p:w"));
        assert_eq!(
            (ci.host.as_str(), ci.port, ci.db.as_str()),
            ("h", 5433, "db")
        );
        // NOT libpq's default any more off-loopback: the replication socket
        // follows the pools and verifies TLS for a non-local host with no
        // sslmode (round 2 §1.1.5); loopback keeps `prefer`.
        assert_eq!(ci.ssl, SslMode::VerifyFull);
        assert_eq!(
            parse_url("postgres://u:p@127.0.0.1:5433/db").unwrap().ssl,
            SslMode::Prefer { explicit: false }
        );
        assert_eq!(
            parse_url("postgres://u:p@localhost/db").unwrap().ssl,
            SslMode::Prefer { explicit: false }
        );
        // An IPv6 literal must come out DIALLABLE, not URL-shaped: with the
        // brackets left on, connect() looks up "[::1]" in DNS.
        let ci6 = parse_url("postgres://u:p@[2001:db8::1]:5433/db").unwrap();
        assert_eq!((ci6.host.as_str(), ci6.port), ("2001:db8::1", 5433));
        assert_eq!(parse_url("postgres://u:p@[::1]/db").unwrap().host, "::1");
        // A name is left exactly as it was.
        assert_eq!(
            parse_url("postgres://u:p@db.example/x").unwrap().host,
            "db.example"
        );
        // Both spellings, because a URL that works for the pool must not
        // mean something weaker for the replication socket.
        assert_eq!(
            parse_url("postgres://u:p@h/db?ssl-mode=require")
                .unwrap()
                .ssl,
            SslMode::Require
        );
        for (q, want) in [
            ("disable", SslMode::Disable),
            ("prefer", SslMode::Prefer { explicit: true }),
            ("allow", SslMode::Prefer { explicit: true }),
            ("require", SslMode::Require),
            ("verify-full", SslMode::VerifyFull),
        ] {
            let ci = parse_url(&format!("postgres://u:p@h/db?sslmode={q}")).unwrap();
            assert_eq!(ci.ssl, want, "sslmode={q}");
        }
        // Refused by name rather than silently mapped to a neighbouring mode:
        // one of them would be weaker than asked for, the other stricter.
        assert!(parse_url("postgres://u:p@h/db?sslmode=verify-ca").is_err());
        assert!(parse_url("postgres://u:p@h/db?sslmode=yes-please").is_err());
    }

    /// M-6: the replication / raw COPY planes dial what the sqlx pool dials.
    /// Every query override and PG* variable sqlx honours wins over the
    /// authority here too, and `options` reaches the startup packet.
    #[test]
    fn the_url_resolves_like_the_sqlx_pool() {
        let _g = crate::dialect::postgres::env_guard();
        for v in [
            "PGHOST",
            "PGHOSTADDR",
            "PGPORT",
            "PGUSER",
            "PGPASSWORD",
            "PGDATABASE",
            "PGOPTIONS",
            "PGSSLMODE",
            "PGSSLROOTCERT",
        ] {
            std::env::remove_var(v);
        }
        let ci = parse_url(
            "postgres://u:p@decoy:5433/wrong?host=real.example&port=5544&dbname=right\
             &user=r&password=s%26t&options=-csearch_path%3Dsales",
        )
        .unwrap();
        assert_eq!(
            (ci.host.as_str(), ci.port, ci.db.as_str()),
            ("real.example", 5544, "right")
        );
        assert_eq!((ci.user.as_str(), ci.password.as_str()), ("r", "s&t"));
        assert_eq!(ci.options.as_deref(), Some("-csearch_path=sales"));
        // The TLS default follows the EFFECTIVE host, not the authority.
        assert_eq!(
            parse_url("postgres://u:p@db.example/x?host=127.0.0.1")
                .unwrap()
                .ssl,
            SslMode::Prefer { explicit: false }
        );
        assert_eq!(
            parse_url("postgres://u:p@localhost/x?host=db.example")
                .unwrap()
                .ssl,
            SslMode::VerifyFull
        );
        // hostaddr wins like host does.
        assert_eq!(
            parse_url("postgres://u:p@decoy/x?hostaddr=10.1.2.3")
                .unwrap()
                .host,
            "10.1.2.3"
        );
        // sqlx's other CA spellings.
        assert_eq!(
            parse_url("postgres://u:p@h/x?ssl-ca=/ca.pem")
                .unwrap()
                .root_cert
                .as_deref(),
            Some("/ca.pem")
        );

        // The environment fills what the URL leaves out — and PGSSLMODE is
        // the operator's explicit choice.
        std::env::set_var("PGPORT", "6000");
        std::env::set_var("PGDATABASE", "envdb");
        std::env::set_var("PGPASSWORD", "envpw");
        std::env::set_var("PGOPTIONS", "-cstatement_timeout=0");
        std::env::set_var("PGSSLMODE", "require");
        let ci = parse_url("postgres://u@h").unwrap();
        assert_eq!(
            (ci.port, ci.db.as_str(), ci.password.as_str()),
            (6000, "envdb", "envpw")
        );
        assert_eq!(ci.options.as_deref(), Some("-cstatement_timeout=0"));
        assert_eq!(ci.ssl, SslMode::Require);
        for v in [
            "PGPORT",
            "PGDATABASE",
            "PGPASSWORD",
            "PGOPTIONS",
            "PGSSLMODE",
        ] {
            std::env::remove_var(v);
        }
        // A socket is refused on this plane (the raw COPY caller falls back
        // to sqlx; the walsender says why).
        assert!(parse_url("postgres://u:p@h/x?host=/var/run/postgresql").is_err());
    }

    /// LIVE smoke against a real Postgres (`wal_level=logical`):
    ///
    ///   WAL_URL=postgres://user:pass@host/db \
    ///   cargo test -p apitap-core walsender_live -- --ignored --nocapture
    ///
    /// Creates a TEMPORARY slot (auto-dropped on disconnect), starts
    /// replication, generates a little traffic via a second walsender
    /// session's simple-query support, and decodes the events end-to-end.
    #[test]
    #[ignore]
    fn walsender_live() {
        use crate::wire::pgoutput::{self, PgoMessage};
        let url = std::env::var("WAL_URL").expect("set WAL_URL");
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let mut ws = Walsender::connect(&url).await.expect("connect");
                let sys = ws.simple_query("IDENTIFY_SYSTEM").await.expect("identify");
                println!("IDENTIFY_SYSTEM: {sys:?}");

                // A second session drives DDL/DML (walsender database mode
                // runs plain SQL too — same trick ape-dts leans on).
                let mut sql = Walsender::connect(&url).await.expect("sql conn");
                sql.simple_query(
                    "DROP TABLE IF EXISTS walsmoke; \
                     CREATE TABLE walsmoke(id int primary key, v text); \
                     DROP PUBLICATION IF EXISTS walsmoke_pub; \
                     CREATE PUBLICATION walsmoke_pub FOR TABLE walsmoke",
                )
                .await
                .expect("ddl");

                let _ = sql
                    .simple_query("SELECT pg_drop_replication_slot('apitap_walsmoke')")
                    .await; // leftover from an aborted run — best-effort
                let rows = ws
                    .simple_query(
                        "CREATE_REPLICATION_SLOT apitap_walsmoke TEMPORARY LOGICAL \
                         pgoutput EXPORT_SNAPSHOT",
                    )
                    .await
                    .expect("create slot");
                let consistent_point = rows[0][1].clone().expect("consistent_point");
                let snapshot = rows[0][2].clone();
                println!("slot at {consistent_point}, snapshot {snapshot:?}");
                assert!(snapshot.is_some(), "EXPORT_SNAPSHOT must yield a name");

                // Two separate simple-query batches = two source transactions,
                // so the drain sees two Commits.
                sql.simple_query(
                    "INSERT INTO walsmoke VALUES (1,'a'),(2,''); \
                     UPDATE walsmoke SET v='b' WHERE id=1; \
                     DELETE FROM walsmoke WHERE id=2",
                )
                .await
                .expect("dml");
                sql.simple_query("TRUNCATE walsmoke")
                    .await
                    .expect("truncate");

                let lsn = pgoutput::lsn_from_string(&consistent_point).unwrap();
                ws.start_replication("apitap_walsmoke", lsn, "walsmoke_pub", false)
                    .await
                    .expect("start replication");

                let (mut ins, mut upd, mut del, mut trunc, mut commits) = (0, 0, 0, 0, 0);
                let mut empty_string_seen = false;
                while commits < 2 {
                    match ws.next_event().await.expect("event") {
                        Some(WalEvent::XLogData { payload, .. }) => {
                            match pgoutput::decode(&payload, false, &Default::default(), false)
                                .map(|(m, _)| m)
                                .expect("decode")
                            {
                                PgoMessage::Insert { new, .. } => {
                                    ins += 1;
                                    if new.views().any(
                                        |c| matches!(c, pgoutput::Cellv::Text(t) if t.is_empty()),
                                    ) {
                                        empty_string_seen = true;
                                    }
                                }
                                PgoMessage::Update { .. } => upd += 1,
                                PgoMessage::Delete { .. } => del += 1,
                                PgoMessage::Truncate { .. } => trunc += 1,
                                PgoMessage::Commit { .. } => commits += 1,
                                _ => {}
                            }
                        }
                        Some(WalEvent::Keepalive {
                            reply_requested, ..
                        }) => {
                            if reply_requested {
                                ws.standby_status(lsn, false).await.unwrap();
                            }
                        }
                        None => break,
                    }
                }
                assert_eq!((ins, upd, del, trunc), (2, 1, 1, 1), "full op coverage");
                assert!(
                    empty_string_seen,
                    "empty string must arrive as Text(\"\"), not Null"
                );
                ws.stop_replication().await.expect("clean stop");
                sql.simple_query("DROP TABLE walsmoke; DROP PUBLICATION walsmoke_pub")
                    .await
                    .expect("cleanup");
                println!("walsender live smoke: ALL OPS CAPTURED, clean stop");
            });
    }

    #[test]
    fn scram_hi_cached_matches_rfc7677_vector_and_hits_cache() {
        use super::{hi, hi_cached, B64};
        use base64::Engine as _;
        // RFC 7677 §3 test vector: password="pencil", salt="W22ZaJ0SNY7soEsUEjb6gQ==", i=4096
        let salt = B64.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let want = hi(b"pencil", &salt, 4096);
        let got1 = hi_cached(b"pencil", &salt, 4096);
        let got2 = hi_cached(b"pencil", &salt, 4096);
        assert_eq!(got1.as_slice(), want.as_slice());
        assert_eq!(got2, got1);
        // Distinct password / salt / iteration count never collide
        let diff_pw = hi_cached(b"pencil2", &salt, 4096);
        assert_ne!(diff_pw, got1);
        let diff_it = hi_cached(b"pencil", &salt, 1024);
        assert_eq!(diff_it.as_slice(), hi(b"pencil", &salt, 1024).as_slice());
        assert_ne!(diff_it, got1);
    }

    /// Reproduces the 2026-12-13 Postgres TLS CDC stall (`BUG-2026-12-13-pg-multislot-cdc-stall`):
    /// PostgreSQL walsender flushes each ~500 B XLogData row as its own TLS record, and
    /// `tokio_rustls::client::TlsStream::poll_read` yields at most one TLS record per poll even
    /// when megabytes of records are already queued in kernel Recv-Q. Before the fix, every single
    /// 500 B record tripped `short_read = true` (< 16 KiB), drained `self.win` to empty, and slept
    /// `READ_COALESCE_US` (5 ms) on EVERY row (~385 s per 32 MiB window = ~180 rows/s).
    #[test]
    fn tls_backlog_small_records_do_not_sleep_per_record() {
        struct RecordCappedReader {
            records: std::collections::VecDeque<Vec<u8>>,
        }
        impl tokio::io::AsyncRead for RecordCappedReader {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                if let Some(rec) = self.records.pop_front() {
                    let take = rec.len().min(buf.remaining());
                    buf.put_slice(&rec[..take]);
                    if take < rec.len() {
                        self.records.push_front(rec[take..].to_vec());
                    }
                }
                std::task::Poll::Ready(Ok(()))
            }
        }

        let _g = crate::dialect::postgres::env_guard();
        std::env::remove_var("APITAP_READ_COALESCE_US");

        const N_FRAMES: usize = 200;
        const PAYLOAD_LEN: usize = 500;
        let mut records = std::collections::VecDeque::with_capacity(N_FRAMES);
        for _ in 0..N_FRAMES {
            let mut frame = Vec::with_capacity(5 + PAYLOAD_LEN);
            frame.push(b'd');
            frame.extend_from_slice(&((4 + PAYLOAD_LEN) as u32).to_be_bytes());
            frame.resize(5 + PAYLOAD_LEN, b'x');
            records.push_back(frame);
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut rd = tokio::io::BufReader::new(RecordCappedReader { records });
            let mut scan = FrameScanner::new();
            assert_eq!(scan.coalesce_us, READ_COALESCE_US);

            let t0 = std::time::Instant::now();
            for i in 0..N_FRAMES {
                let (tag, body) = scan
                    .next_raw_from(&mut rd, true)
                    .await
                    .expect("read ok")
                    .expect("frame present");
                assert_eq!(tag, b'd', "frame {i}");
                assert_eq!(body.len(), PAYLOAD_LEN, "frame {i}");
            }
            let elapsed = t0.elapsed();
            // Without draining ready TLS records per refill, 200 records * 5 ms >= 1.0 s.
            // With the fix, all 200 ready records coalesce in one refill (< 50 ms).
            assert!(
                elapsed < std::time::Duration::from_millis(250),
                "TLS backlog of {N_FRAMES} ready 500 B records took {elapsed:?} — slept per record!"
            );
            assert!(
                !scan.short_read,
                "a 100 KB ready TLS backlog must not stay flagged as short_read"
            );
        });
    }

    /// Steady-state TLS trickle (one 500 B record ready, then Poll::Pending) must
    /// still set `short_read = true` so idle streams keep their coalesce savings.
    #[test]
    fn tls_trickle_still_marks_short_read_when_pending() {
        struct OneThenPending {
            rec: Option<Vec<u8>>,
        }
        impl tokio::io::AsyncRead for OneThenPending {
            fn poll_read(
                mut self: std::pin::Pin<&mut Self>,
                _cx: &mut std::task::Context<'_>,
                buf: &mut tokio::io::ReadBuf<'_>,
            ) -> std::task::Poll<std::io::Result<()>> {
                if let Some(rec) = self.rec.take() {
                    buf.put_slice(&rec);
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut frame = Vec::with_capacity(505);
            frame.push(b'd');
            frame.extend_from_slice(&(504u32).to_be_bytes());
            frame.resize(505, b'y');
            let mut rd = tokio::io::BufReader::new(OneThenPending { rec: Some(frame) });
            let mut scan = FrameScanner::new();
            let (tag, body) = scan
                .next_raw_from(&mut rd, true)
                .await
                .expect("ok")
                .expect("frame");
            assert_eq!(tag, b'd');
            assert_eq!(body.len(), 500);
            assert!(
                scan.short_read,
                "a single 500 B TLS record followed by Pending must keep short_read=true"
            );
        });
    }

    #[test]
    fn encode_cancel_request_and_backend_key_data_wire_format() {
        let pkt = super::encode_cancel_request(12345, 0x0102_0304);
        assert_eq!(&pkt[0..4], &16u32.to_be_bytes());
        assert_eq!(&pkt[4..8], &80_877_102u32.to_be_bytes());
        assert_eq!(&pkt[8..12], &12345i32.to_be_bytes());
        assert_eq!(&pkt[12..16], &0x0102_0304i32.to_be_bytes());

        let neg = super::encode_cancel_request(-42, -999_999);
        assert_eq!(&neg[8..12], &(-42i32).to_be_bytes());
        assert_eq!(&neg[12..16], &(-999_999i32).to_be_bytes());

        assert_eq!(super::parse_backend_key_data(&neg[8..16]), Some((-42, -999_999)));
        assert_eq!(super::parse_backend_key_data(&neg[8..15]), None);

        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            use tokio::io::AsyncReadExt as _;
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let srv = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 16];
                sock.read_exact(&mut buf).await.unwrap();
                buf
            });
            super::send_cancel_request("127.0.0.1", port, 4242, -99).await;
            let got = srv.await.unwrap();
            assert_eq!(got, super::encode_cancel_request(4242, -99));
        });
    }
}
