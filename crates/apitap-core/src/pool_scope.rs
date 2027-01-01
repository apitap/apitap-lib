//! Per-runtime connection-pool scope isolation and pre-shutdown teardown (B393).
//!
//! `logbased::run::run_sloted` runs each PostgreSQL CDC slot group on its own
//! OS thread with a dedicated `tokio::runtime::Builder::new_current_thread()`
//! runtime. Process-global connection pools (`http::SHARED`,
//! `walsender::read_idle_pool`, `source::postgres` `shared_pools` &
//! `warm_snap_pool`, and `sink::s3` `s3_fast_pool`) bind their sockets and
//! background driver tasks to whichever Tokio runtime first created them. When
//! one slot group finishes and shuts down its runtime, any pooled client or
//! socket it left in a process-global cache dies — causing still-running
//! sibling groups and later cycles to fail with `"A Tokio 1.x context was
//! found, but it is being shutdown"` / `"error sending request"`.
//!
//! Scope `0` ([`GLOBAL_POOL_SCOPE`]) is the default process-wide scope outside
//! `run_sloted`, preserving existing behavior identically. Each `run_sloted`
//! group allocates a unique non-zero scope ID (`>= 1`), binds it via
//! [`RuntimePoolScopeGuard`], and awaits [`close_runtime_pool_scope`] inside
//! `rt.block_on(...)` BEFORE `drop(rt)` so every pooled client, `PgPool`,
//! `PgConnection`, `Walsender`, and S3 socket owned by that group is closed
//! cleanly inside its own live runtime.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

/// Default process-wide scope used outside per-group ephemeral runtimes.
pub(crate) const GLOBAL_POOL_SCOPE: u64 = 0;

thread_local! {
    static RUNTIME_POOL_SCOPE: Cell<u64> = const { Cell::new(GLOBAL_POOL_SCOPE) };
}

static NEXT_SCOPE_ID: AtomicU64 = AtomicU64::new(1);

/// Allocate a unique non-zero runtime pool scope ID (`>= 1`, never `0`).
pub(crate) fn next_runtime_pool_scope() -> u64 {
    loop {
        let id = NEXT_SCOPE_ID.fetch_add(1, Ordering::Relaxed);
        if id != GLOBAL_POOL_SCOPE {
            return id;
        }
    }
}

/// Current thread's runtime pool scope ID (`0` outside `run_sloted`).
#[inline]
pub(crate) fn current_runtime_pool_scope() -> u64 {
    RUNTIME_POOL_SCOPE.with(Cell::get)
}

/// RAII guard that installs `scope_id` in `RUNTIME_POOL_SCOPE` on entry and
/// restores the previous scope on drop (including unwinds). If the group
/// panicked before awaiting [`close_runtime_pool_scope`], `Drop` also runs a
/// synchronous eviction fallback so no dead clients/sockets remain in static
/// maps after the runtime shuts down.
pub(crate) struct RuntimePoolScopeGuard {
    scope_id: u64,
    prev: u64,
}

impl RuntimePoolScopeGuard {
    pub(crate) fn enter(scope_id: u64) -> Self {
        let prev = RUNTIME_POOL_SCOPE.with(|c| c.replace(scope_id));
        Self { scope_id, prev }
    }
}

impl Drop for RuntimePoolScopeGuard {
    fn drop(&mut self) {
        RUNTIME_POOL_SCOPE.with(|c| c.set(self.prev));
        if self.scope_id != GLOBAL_POOL_SCOPE {
            evict_runtime_pool_scope_sync(self.scope_id);
        }
    }
}

/// Cleanly remove and close every pooled client and connection owned by
/// `scope_id` inside that group's live Tokio runtime, BEFORE `drop(rt)`.
///
/// Async PostgreSQL pool/connection closes share a single 2-second total
/// budget ([`crate::source::postgres::SCOPE_PG_CLOSE_TIMEOUT`]) so a
/// still-borrowed connection or stalled network close can never wedge a
/// finished slot group. Refuses to tear down [`GLOBAL_POOL_SCOPE`] (`0`).
pub(crate) async fn close_runtime_pool_scope(scope_id: u64) {
    close_runtime_pool_scope_with_timeout(
        scope_id,
        crate::source::postgres::SCOPE_PG_CLOSE_TIMEOUT,
    )
    .await;
}

/// Implementation of [`close_runtime_pool_scope`] with an explicit total
/// timeout for async PostgreSQL pool/connection closes.
pub(crate) async fn close_runtime_pool_scope_with_timeout(
    scope_id: u64,
    pg_close_timeout: std::time::Duration,
) {
    if scope_id == GLOBAL_POOL_SCOPE {
        return;
    }
    crate::http::close_scope(scope_id);
    crate::wire::walsender::Walsender::evict_read_pooled_scope(scope_id);
    crate::sink::s3::evict_s3_fast_pool_scope(scope_id);
    crate::source::postgres::close_scope_with_timeout(scope_id, pg_close_timeout).await;
    // Give hyper / sqlx background tasks one poll inside this live runtime to
    // observe cancellation and close sockets cleanly before `drop(rt)`.
    tokio::task::yield_now().await;
}

/// Synchronous eviction fallback used on panic unwinds when
/// [`close_runtime_pool_scope`] was not awaited. O(1) no-op when
/// [`close_runtime_pool_scope`] already removed `scope_id`.
fn evict_runtime_pool_scope_sync(scope_id: u64) {
    if scope_id == GLOBAL_POOL_SCOPE {
        return;
    }
    crate::http::close_scope(scope_id);
    crate::wire::walsender::Walsender::evict_read_pooled_scope(scope_id);
    crate::source::postgres::evict_scope_sync(scope_id);
    crate::sink::s3::evict_s3_fast_pool_scope(scope_id);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use std::sync::{mpsc, Arc};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    /// Test-only scope setter that restores `RUNTIME_POOL_SCOPE` on drop
    /// WITHOUT evicting the scope — used exclusively to reproduce the pre-B393
    /// unscoped behavior on a private test key without touching scope `0`.
    struct RawScopeGuard {
        prev: u64,
    }

    impl RawScopeGuard {
        fn enter(scope_id: u64) -> Self {
            let prev = RUNTIME_POOL_SCOPE.with(|c| c.replace(scope_id));
            Self { prev }
        }
    }

    impl Drop for RawScopeGuard {
        fn drop(&mut self) {
            RUNTIME_POOL_SCOPE.with(|c| c.set(self.prev));
        }
    }

    /// Spawn a deterministic local HTTP/1.1 keep-alive mock server on its own
    /// background runtime thread:
    /// - `/warm` answers immediately (`200 OK`, body `"warm"`, `Connection: keep-alive`).
    /// - `/hold` notifies `hold_arrived_tx`, waits on `release_hold_rx`, then
    ///   answers (`200 OK`, body `"ok"`, `Connection: keep-alive`).
    /// - Any other path answers immediately (`200 OK`, body `"ok"`, `Connection: keep-alive`).
    fn spawn_mock_keepalive_http_server(
        hold_arrived_tx: mpsc::SyncSender<()>,
        release_hold_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> (
        std::net::SocketAddr,
        Arc<AtomicUsize>,
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<()>,
    ) {
        let (addr_tx, addr_rx) = mpsc::sync_channel(1);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_srv = Arc::clone(&accepted);
        let release_shared = Arc::new(tokio::sync::Mutex::new(Some(release_hold_rx)));
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("mock http server runtime");
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind mock http server");
                let addr = listener.local_addr().expect("mock http addr");
                let _ = addr_tx.send(addr);
                let mut stop_rx = stop_rx;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop_rx => break,
                        res = listener.accept() => {
                            let Ok((mut sock, _)) = res else { break };
                            accepted_srv.fetch_add(1, Ordering::SeqCst);
                            let hold_tx = hold_arrived_tx.clone();
                            let rel = Arc::clone(&release_shared);
                            tokio::spawn(async move {
                                let mut buf = Vec::new();
                                let mut tmp = [0u8; 4096];
                                loop {
                                    let hdr_end = loop {
                                        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                            break p + 4;
                                        }
                                        match sock.read(&mut tmp).await {
                                            Ok(0) | Err(_) => return,
                                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                        }
                                    };
                                    let header_str =
                                        String::from_utf8_lossy(&buf[..hdr_end]).to_string();
                                    let content_len: usize = header_str
                                        .lines()
                                        .find_map(|l| {
                                            let (k, v) = l.split_once(':')?;
                                            k.trim()
                                                .eq_ignore_ascii_case("content-length")
                                                .then(|| v.trim().parse::<usize>().ok())
                                                .flatten()
                                        })
                                        .unwrap_or(0);
                                    while buf.len() < hdr_end + content_len {
                                        match sock.read(&mut tmp).await {
                                            Ok(0) | Err(_) => return,
                                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                        }
                                    }
                                    buf.drain(..hdr_end + content_len);
                                    let req_line = header_str.lines().next().unwrap_or("");
                                    let resp: &'static [u8] = if req_line.contains(" /warm ") {
                                        b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nwarm"
                                    } else if req_line.contains(" /hold ") {
                                        let _ = hold_tx.send(());
                                        let rx_opt = rel.lock().await.take();
                                        if let Some(rx) = rx_opt {
                                            let _ = rx.await;
                                        }
                                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok"
                                    } else {
                                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok"
                                    };
                                    if sock.write_all(resp).await.is_err() {
                                        return;
                                    }
                                    if sock.flush().await.is_err() {
                                        return;
                                    }
                                }
                            });
                        }
                    }
                }
            });
        });
        let addr = addr_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("mock http server addr");
        (addr, accepted, stop_tx, handle)
    }

    /// Spawn a minimal local PostgreSQL v3 wire mock server that accepts
    /// plaintext `StartupMessage` (AuthenticationOk + ReadyForQuery) and
    /// answers every Simple Query (`Q`) with CommandComplete + ReadyForQuery.
    fn spawn_mock_pg_server() -> (
        u16,
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<()>,
    ) {
        let (port_tx, port_rx) = mpsc::sync_channel(1);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("mock pg server runtime");
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind mock pg server");
                let port = listener.local_addr().expect("mock pg addr").port();
                let _ = port_tx.send(port);
                let mut stop_rx = stop_rx;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop_rx => break,
                        res = listener.accept() => {
                            let Ok((mut sock, _)) = res else { break };
                            tokio::spawn(async move {
                                let mut len_buf = [0u8; 4];
                                if sock.read_exact(&mut len_buf).await.is_err() {
                                    return;
                                }
                                let startup_len = u32::from_be_bytes(len_buf) as usize;
                                if startup_len < 4 || startup_len > 65536 {
                                    return;
                                }
                                let mut body = vec![0u8; startup_len - 4];
                                if sock.read_exact(&mut body).await.is_err() {
                                    return;
                                }
                                // AuthenticationOk ('R', len=8, code=0) + ReadyForQuery ('Z', len=5, 'I')
                                let ready: &[u8] = &[
                                    b'R', 0, 0, 0, 8, 0, 0, 0, 0,
                                    b'Z', 0, 0, 0, 5, b'I',
                                ];
                                if sock.write_all(ready).await.is_err() {
                                    return;
                                }
                                loop {
                                    let mut hdr = [0u8; 5];
                                    if sock.read_exact(&mut hdr).await.is_err() {
                                        return;
                                    }
                                    let msg_len =
                                        u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                                    if msg_len < 4 || msg_len > 65536 {
                                        return;
                                    }
                                    let mut qbody = vec![0u8; msg_len - 4];
                                    if sock.read_exact(&mut qbody).await.is_err() {
                                        return;
                                    }
                                    if hdr[0] == b'X' {
                                        return;
                                    }
                                    if hdr[0] == b'S' {
                                        let rfq: &[u8] = &[b'Z', 0, 0, 0, 5, b'I'];
                                        if sock.write_all(rfq).await.is_err() {
                                            return;
                                        }
                                        continue;
                                    }
                                    // Queries containing `SELECT_WAIT` delay the
                                    // reply so `read_exact` deterministically
                                    // hits `WouldBlock` and polls Tokio's IO
                                    // driver (never racing loopback buffers).
                                    if qbody.windows(11).any(|w| w == b"SELECT_WAIT") {
                                        tokio::time::sleep(std::time::Duration::from_millis(150))
                                            .await;
                                    }
                                    // CommandComplete ('C', len=7, "OK\0") + ReadyForQuery ('Z', len=5, 'I')
                                    let ans: &[u8] = &[
                                        b'C', 0, 0, 0, 7, b'O', b'K', 0,
                                        b'Z', 0, 0, 0, 5, b'I',
                                    ];
                                    if sock.write_all(ans).await.is_err() {
                                        return;
                                    }
                                }
                            });
                        }
                    }
                }
            });
        });
        let port = port_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("mock pg server port");
        (port, stop_tx, handle)
    }

    #[test]
    fn b393_scope_guard_allocation_and_panic_restoration() {
        assert_eq!(current_runtime_pool_scope(), GLOBAL_POOL_SCOPE);
        let s1 = next_runtime_pool_scope();
        let s2 = next_runtime_pool_scope();
        assert_ne!(s1, GLOBAL_POOL_SCOPE);
        assert_ne!(s2, GLOBAL_POOL_SCOPE);
        assert_ne!(s1, s2);

        // Guard restores previous scope on panic AND runs sync eviction for
        // the panicked scope so no entries leak in `http::SHARED`.
        let panicked_scope = next_runtime_pool_scope();
        let res = std::panic::catch_unwind(|| {
            let _g = RuntimePoolScopeGuard::enter(panicked_scope);
            assert_eq!(current_runtime_pool_scope(), panicked_scope);
            let _c = crate::http::client_cached_for_test();
            assert!(crate::http::has_cached_scope_for_test(panicked_scope));
            panic!("simulated group panic");
        });
        assert!(res.is_err());
        assert_eq!(current_runtime_pool_scope(), GLOBAL_POOL_SCOPE);
        assert!(
            !crate::http::has_cached_scope_for_test(panicked_scope),
            "guard Drop must evict panicked scope from http::SHARED"
        );

        // `close_runtime_pool_scope(0)` must never tear down GLOBAL_POOL_SCOPE.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let _ = crate::http::client_cached_for_test();
            assert!(crate::http::has_cached_scope_for_test(GLOBAL_POOL_SCOPE));
            close_runtime_pool_scope(GLOBAL_POOL_SCOPE).await;
            assert!(
                crate::http::has_cached_scope_for_test(GLOBAL_POOL_SCOPE),
                "closing scope 0 must be a no-op"
            );
        });
    }

    /// B393 Test 1a (FIXED): Two `run_sloted`-style OS threads each running a
    /// `current_thread` Tokio runtime with distinct pool scopes (`scope_a != scope_b`).
    /// Group A warms the REAL `http::SHARED` cache, Group B starts an in-flight
    /// POST on its own scoped client, Group A closes its scope and completely
    /// drops its runtime while Group B is in flight -> Group B's in-flight POST
    /// AND subsequent GETs all succeed with `200 OK`, and Group A's entry is
    /// evicted cleanly.
    #[test]
    fn b393_http_scoped_groups_survive_sibling_runtime_shutdown() {
        let (hold_arrived_tx, hold_arrived_rx) = mpsc::sync_channel(1);
        let (release_hold_tx, release_hold_rx) = tokio::sync::oneshot::channel();
        let (addr, accepted, stop_srv, srv_handle) =
            spawn_mock_keepalive_http_server(hold_arrived_tx, release_hold_rx);

        let scope_a = next_runtime_pool_scope();
        let scope_b = next_runtime_pool_scope();
        let (a_warmed_tx, a_warmed_rx) = mpsc::sync_channel(1);
        let (a_finish_tx, a_finish_rx) = tokio::sync::oneshot::channel();

        // Group A (short): warms scoped SHARED client, waits until Group B's
        // request is in flight, closes scope_a inside rt_a, then drops rt_a.
        let handle_a = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = RuntimePoolScopeGuard::enter(scope_a);
            rt.block_on(async {
                let c = crate::http::client_cached_for_test();
                let resp = c
                    .get(format!("http://{addr}/warm"))
                    .send()
                    .await
                    .expect("group A warm GET");
                assert_eq!(resp.status().as_u16(), 200);
                assert_eq!(resp.text().await.unwrap(), "warm");
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                assert!(crate::http::has_cached_scope_for_test(scope_a));
                let _ = a_warmed_tx.send(());
                let _ = a_finish_rx.await;
                close_runtime_pool_scope(scope_a).await;
                assert!(
                    !crate::http::has_cached_scope_for_test(scope_a),
                    "scope_a must be evicted before rt_a drops"
                );
            });
            drop(_guard);
            drop(rt);
        });

        // Wait until Group A has established its keep-alive socket.
        a_warmed_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("group A warmed");

        let (b_can_followup_tx, b_can_followup_rx) = tokio::sync::oneshot::channel();
        // Group B (long): gets its own scoped SHARED client, sends in-flight
        // POST /hold while Group A shuts down & drops rt_a, then sends 3 more GETs.
        let handle_b = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = RuntimePoolScopeGuard::enter(scope_b);
            rt.block_on(async {
                let c = crate::http::client_cached_for_test();
                assert!(crate::http::has_cached_scope_for_test(scope_b));
                let resp = c
                    .post(format!("http://{addr}/hold"))
                    .body("iceberg-commit")
                    .send()
                    .await
                    .expect("group B in-flight POST must survive group A runtime shutdown");
                assert_eq!(resp.status().as_u16(), 200);
                assert_eq!(resp.text().await.unwrap(), "ok");

                let _ = b_can_followup_rx.await;
                let c2 = crate::http::client_cached_for_test();
                for i in 0..3 {
                    let r = c2
                        .get(format!("http://{addr}/after-{i}"))
                        .send()
                        .await
                        .unwrap_or_else(|e| {
                            panic!("group B post-shutdown GET #{i} failed: {}", crate::http::why(e))
                        });
                    assert_eq!(r.status().as_u16(), 200);
                    assert_eq!(r.text().await.unwrap(), "ok");
                }
                close_runtime_pool_scope(scope_b).await;
                assert!(!crate::http::has_cached_scope_for_test(scope_b));
            });
            drop(_guard);
            drop(rt);
        });

        // Wait until Group B's POST /hold has reached the server, then shut
        // down & completely join Group A BEFORE releasing Group B's response!
        hold_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("group B /hold arrived");
        let _ = a_finish_tx.send(());
        handle_a.join().expect("group A thread joined cleanly");
        assert!(
            !crate::http::has_cached_scope_for_test(scope_a),
            "scope_a must be gone after Group A exits"
        );
        assert!(
            crate::http::has_cached_scope_for_test(scope_b),
            "scope_b must remain live while Group B runs"
        );

        // Now release Group B's /hold response and follow-up GETs.
        let _ = release_hold_tx.send(());
        let _ = b_can_followup_tx.send(());
        handle_b.join().expect("group B thread joined cleanly");

        // Group A and Group B must have used independent TCP connections.
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            2,
            "scoped groups must not share keep-alive connections"
        );
        let _ = stop_srv.send(());
        let _ = srv_handle.join();
    }

    /// B393 Test 1b (REPRODUCTION of pre-B393 bug): When Group A and Group B
    /// share ONE unscoped cached `reqwest::Client` (same cache key, no
    /// per-group teardown), Group B checks out Group A's keep-alive connection
    /// driven by Group A's `current_thread` runtime; when Group A drops its
    /// runtime while Group B's request is in flight, Group B deterministically
    /// fails with an HTTP send error (`"error sending request"` / canceled).
    #[test]
    fn b393_unscoped_shared_http_client_fails_after_creator_runtime_shutdown() {
        let (hold_arrived_tx, hold_arrived_rx) = mpsc::sync_channel(1);
        let (release_hold_tx, release_hold_rx) = tokio::sync::oneshot::channel();
        let (addr, accepted, stop_srv, srv_handle) =
            spawn_mock_keepalive_http_server(hold_arrived_tx, release_hold_rx);

        // Intentionally give BOTH threads the SAME scope key (simulating old
        // process-global `OnceLock<reqwest::Client>`) on a private key != 0.
        let shared_key = next_runtime_pool_scope();
        let (a_warmed_tx, a_warmed_rx) = mpsc::sync_channel(1);
        let (a_finish_tx, a_finish_rx) = tokio::sync::oneshot::channel();

        let handle_a = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _raw = RawScopeGuard::enter(shared_key);
            rt.block_on(async {
                let c = crate::http::client_cached_for_test();
                let resp = c
                    .get(format!("http://{addr}/warm"))
                    .send()
                    .await
                    .expect("unscoped group A warm GET");
                assert_eq!(resp.status().as_u16(), 200);
                assert_eq!(resp.text().await.unwrap(), "warm");
                // Let hyper return the HTTP/1.1 connection to the idle pool.
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                let _ = a_warmed_tx.send(());
                let _ = a_finish_rx.await;
            });
            drop(rt);
        });

        a_warmed_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("unscoped group A warmed");

        let handle_b = std::thread::spawn(move || -> std::result::Result<u16, String> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _raw = RawScopeGuard::enter(shared_key);
            rt.block_on(async {
                let c = crate::http::client_cached_for_test();
                match tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    c.post(format!("http://{addr}/hold"))
                        .body("iceberg-commit")
                        .send(),
                )
                .await
                {
                    Ok(Ok(r)) => Ok(r.status().as_u16()),
                    Ok(Err(e)) => Err(crate::http::why(e)),
                    Err(_) => Err("timed out waiting on dead runtime".into()),
                }
            })
        });

        hold_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("unscoped group B /hold arrived");
        // Confirm Group B reused Group A's keep-alive connection (only 1 TCP conn).
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "unscoped Group B must have checked out Group A's pooled connection"
        );
        // Shut down & drop Group A's runtime BEFORE releasing /hold.
        let _ = a_finish_tx.send(());
        handle_a.join().expect("unscoped group A joined");
        let _ = release_hold_tx.send(());

        let b_res = handle_b.join().expect("unscoped group B joined");
        crate::http::close_scope(shared_key);
        let _ = stop_srv.send(());
        let _ = srv_handle.join();

        assert!(
            b_res.is_err(),
            "unscoped shared reqwest::Client must fail when creator runtime A shuts down, got {b_res:?}"
        );
    }

    /// B393 Test 2: Scope isolation & clean pre-shutdown teardown across ALL
    /// non-HTTP reachable pools: `source::postgres::shared_pools` (`PgPool`),
    /// `wire::walsender::read_idle_pool` (`Walsender`), and `sink::s3::s3_fast_pool`
    /// (`FastS3Conn`). Verifies:
    /// - `scope_a`, `scope_b`, and `GLOBAL_POOL_SCOPE (0)` never cross-contaminate.
    /// - `close_runtime_pool_scope(scope_a).await` removes & closes ONLY `scope_a`
    ///   (`pool_a.is_closed() == true`, zero leftover entries in `read_idle_pool`
    ///   and `s3_fast_pool`), while `scope_b` and `scope 0` stay open & healthy!
    /// - After Group A drops its runtime, Group B's pooled `Walsender` continues
    ///   executing `simple_query("SELECT 1")` cleanly on Group B's runtime.
    #[test]
    fn b393_postgres_walsender_and_s3_pools_scope_isolation_and_teardown() {
        let (pg_port, stop_pg, pg_handle) = spawn_mock_pg_server();
        let pg_url = format!("postgres://u@127.0.0.1:{pg_port}/d?sslmode=disable");
        let lazy_url = format!(
            "postgres://u:p@127.0.0.1:{pg_port}/b393_scope_test_{}",
            next_runtime_pool_scope()
        );

        // Local loopback listener for FastS3Conn checkin.
        let (s3_addr_tx, s3_addr_rx) = mpsc::sync_channel(1);
        let (s3_stop_tx, s3_stop_rx) = tokio::sync::oneshot::channel::<()>();
        let s3_srv_handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let _ = s3_addr_tx.send(l.local_addr().unwrap());
                let mut held = Vec::new();
                let mut stop = s3_stop_rx;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop => break,
                        res = l.accept() => {
                            if let Ok((s, _)) = res {
                                held.push(s);
                            } else {
                                break;
                            }
                        }
                    }
                }
            });
        });
        let s3_addr = s3_addr_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .unwrap();

        let scope_a = next_runtime_pool_scope();
        let scope_b = next_runtime_pool_scope();

        // Populate GLOBAL_POOL_SCOPE (0) with a lazy PgPool to prove scope 0 is untouched.
        let rt0 = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let pool_0 = rt0.block_on(async {
            let p = sqlx::postgres::PgPoolOptions::new()
                .max_connections(1)
                .connect_lazy(&lazy_url)
                .unwrap();
            crate::source::postgres::insert_shared_pool_for_test(&lazy_url, p.clone());
            p
        });

        let (a_ready_tx, a_ready_rx) = mpsc::sync_channel(1);
        let (b_ready_tx, b_ready_rx) = mpsc::sync_channel(1);
        let (a_close_tx, a_close_rx) = tokio::sync::oneshot::channel();
        let (a_gone_tx, a_gone_rx) = tokio::sync::oneshot::channel();

        let pg_url_a = pg_url.clone();
        let lazy_url_a = lazy_url.clone();
        let handle_a = std::thread::spawn(move || -> sqlx::PgPool {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = RuntimePoolScopeGuard::enter(scope_a);
            let pool_a = rt.block_on(async {
                let pool_a = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect_lazy(&lazy_url_a)
                    .unwrap();
                crate::source::postgres::insert_shared_pool_for_test(&lazy_url_a, pool_a.clone());

                let (ws_a, from_pool) =
                    crate::wire::walsender::Walsender::connect_read_pooled(&pg_url_a)
                        .await
                        .expect("group A connect_read_pooled");
                assert!(!from_pool, "group A first connect must be fresh");
                ws_a.return_read_pooled(&pg_url_a);

                crate::sink::s3::checkin_loopback_fast_s3_for_test(s3_addr).await;

                assert_eq!(
                    crate::source::postgres::shared_pool_count_for_scope_for_test(scope_a),
                    1
                );
                assert_eq!(
                    crate::wire::walsender::Walsender::read_pooled_count_for_scope_for_test(scope_a),
                    1
                );
                assert_eq!(
                    crate::sink::s3::s3_fast_pool_len_for_scope_for_test(scope_a),
                    1
                );

                let _ = a_ready_tx.send(());
                let _ = a_close_rx.await;

                // Pre-shutdown teardown inside Group A's live runtime.
                close_runtime_pool_scope(scope_a).await;

                assert!(
                    pool_a.is_closed(),
                    "close_runtime_pool_scope must call pool.close().await on scope_a PgPool"
                );
                assert_eq!(
                    crate::source::postgres::shared_pool_count_for_scope_for_test(scope_a),
                    0
                );
                assert_eq!(
                    crate::wire::walsender::Walsender::read_pooled_count_for_scope_for_test(scope_a),
                    0
                );
                assert_eq!(
                    crate::sink::s3::s3_fast_pool_len_for_scope_for_test(scope_a),
                    0
                );
                pool_a
            });
            drop(_guard);
            drop(rt);
            pool_a
        });

        a_ready_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("group A populated pools");

        let pg_url_b = pg_url.clone();
        let lazy_url_b = lazy_url.clone();
        let handle_b = std::thread::spawn(move || -> sqlx::PgPool {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = RuntimePoolScopeGuard::enter(scope_b);
            let pool_b = rt.block_on(async {
                let pool_b = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect_lazy(&lazy_url_b)
                    .unwrap();
                crate::source::postgres::insert_shared_pool_for_test(&lazy_url_b, pool_b.clone());

                // Group B must NOT steal Group A's pooled Walsender!
                let (ws_b, from_pool) =
                    crate::wire::walsender::Walsender::connect_read_pooled(&pg_url_b)
                        .await
                        .expect("group B connect_read_pooled");
                assert!(
                    !from_pool,
                    "scope_b must not check out scope_a's pooled Walsender"
                );
                ws_b.return_read_pooled(&pg_url_b);

                crate::sink::s3::checkin_loopback_fast_s3_for_test(s3_addr).await;

                let _ = b_ready_tx.send(());
                let _ = a_gone_rx.await;

                // Group A's runtime is now completely shut down and dropped.
                // Group B's pools must STILL be open and healthy!
                assert!(!pool_b.is_closed(), "scope_b PgPool must remain open");
                assert_eq!(
                    crate::source::postgres::shared_pool_count_for_scope_for_test(scope_b),
                    1
                );
                assert_eq!(
                    crate::wire::walsender::Walsender::read_pooled_count_for_scope_for_test(scope_b),
                    1
                );
                assert_eq!(
                    crate::sink::s3::s3_fast_pool_len_for_scope_for_test(scope_b),
                    1
                );

                // Re-checkout Group B's own pooled Walsender and execute a
                // delayed query so `WouldBlock` genuinely polls `rt_b`'s IO driver.
                let (mut ws_b2, from_pool2) =
                    crate::wire::walsender::Walsender::connect_read_pooled(&pg_url_b)
                        .await
                        .expect("group B re-checkout own pooled Walsender");
                assert!(from_pool2, "group B must reuse its own pooled Walsender");
                ws_b2
                    .simple_query("SELECT_WAIT")
                    .await
                    .expect("group B pooled Walsender must work after group A shutdown");
                ws_b2.return_read_pooled(&pg_url_b);

                close_runtime_pool_scope(scope_b).await;
                assert!(pool_b.is_closed());
                assert_eq!(
                    crate::wire::walsender::Walsender::read_pooled_count_for_scope_for_test(scope_b),
                    0
                );
                assert_eq!(
                    crate::sink::s3::s3_fast_pool_len_for_scope_for_test(scope_b),
                    0
                );
                pool_b
            });
            drop(_guard);
            drop(rt);
            pool_b
        });

        b_ready_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("group B populated pools");

        // Close & drop Group A completely while Group B is parked.
        let _ = a_close_tx.send(());
        let pool_a = handle_a.join().expect("group A joined");
        assert!(pool_a.is_closed());
        assert!(
            !pool_0.is_closed(),
            "GLOBAL_POOL_SCOPE (0) PgPool must remain open after scope_a closes"
        );

        let _ = a_gone_tx.send(());
        let pool_b = handle_b.join().expect("group B joined");
        assert!(pool_b.is_closed());
        assert!(
            !pool_0.is_closed(),
            "GLOBAL_POOL_SCOPE (0) PgPool must remain open after scope_b closes"
        );

        // Clean up our test-only entry from scope 0.
        rt0.block_on(async {
            if let Some(p) = crate::source::postgres::remove_shared_pool_for_test(&lazy_url) {
                p.close().await;
            }
        });
        drop(rt0);
        let _ = s3_stop_tx.send(());
        let _ = s3_srv_handle.join();
        let _ = stop_pg.send(());
        let _ = pg_handle.join();
    }

    /// B393 Test 2b (REPRODUCTION of pre-B393 bug on `Walsender::read_idle_pool`):
    /// If Group A returns a `Walsender` socket (bound to `rt_a`'s Tokio reactor)
    /// into an unscoped pool and drops `rt_a`, then Group B on `rt_b` pops that
    /// socket and fails with a Tokio reactor-shutdown error when querying on it.
    #[test]
    fn b393_unscoped_walsender_fails_after_creator_runtime_shutdown() {
        let (pg_port, stop_pg, pg_handle) = spawn_mock_pg_server();
        let pg_url = format!("postgres://u@127.0.0.1:{pg_port}/d?sslmode=disable");
        let shared_key = next_runtime_pool_scope();

        let pg_url_a = pg_url.clone();
        let handle_a = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _raw = RawScopeGuard::enter(shared_key);
            rt.block_on(async {
                let (ws, from_pool) =
                    crate::wire::walsender::Walsender::connect_read_pooled(&pg_url_a)
                        .await
                        .expect("unscoped group A connect_read_pooled");
                assert!(!from_pool);
                ws.return_read_pooled(&pg_url_a);
            });
            drop(rt);
        });
        handle_a.join().expect("group A exited and dropped rt_a");

        let pg_url_b = pg_url.clone();
        let handle_b = std::thread::spawn(move || -> crate::error::Result<()> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _raw = RawScopeGuard::enter(shared_key);
            rt.block_on(async {
                let (mut ws, from_pool) =
                    crate::wire::walsender::Walsender::connect_read_pooled(&pg_url_b)
                        .await
                        .expect("unscoped group B popped A's socket");
                assert!(from_pool, "unscoped group B must pop group A's socket");
                ws.simple_query("SELECT_WAIT").await.map(|_| ())
            })
        });
        let res = handle_b.join().expect("group B joined");
        crate::wire::walsender::Walsender::evict_read_pooled_scope(shared_key);
        let _ = stop_pg.send(());
        let _ = pg_handle.join();

        let err = res
            .expect_err("reusing Walsender TcpStream from dropped runtime A must fail")
            .to_string();
        assert!(
            err.contains("being shutdown") || err.contains("shutdown"),
            "expected Tokio runtime shutdown error, got: {err}"
        );
    }

    /// B393 timeout guard: when a scoped `PgPool` still has a borrowed
    /// connection (`pool.close().await` would otherwise wait indefinitely),
    /// `close_runtime_pool_scope_with_timeout(scope_id, 150ms)` MUST:
    /// 1. Synchronously remove ALL pools for `scope_id` from `shared_pools`
    ///    and evict `http::SHARED` + `walsender::read_idle_pool`.
    /// 2. Return cleanly within `< 1s` (bounded by the single total timeout).
    /// 3. Allow the simulated `run_sloted` group thread to deliver its outcome
    ///    via `tx.send(res)` promptly without wedging shutdown.
    #[test]
    fn b393_close_scope_timeout_bounds_stalled_pg_pool_and_delivers_group_result() {
        let (pg_port, stop_pg, pg_handle) = spawn_mock_pg_server();
        let scope_id = next_runtime_pool_scope();
        let pg_url = format!("postgres://u@127.0.0.1:{pg_port}/d?sslmode=disable");
        let pg_url_second = format!(
            "postgres://u@127.0.0.1:{pg_port}/b393_second_{scope_id}?sslmode=disable"
        );

        let (tx, rx) = mpsc::sync_channel::<std::result::Result<u64, String>>(1);
        let started = std::time::Instant::now();
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _scope_guard = RuntimePoolScopeGuard::enter(scope_id);
            let res: std::result::Result<u64, String> = rt.block_on(async {
                // Populate HTTP, Walsender, and TWO PgPools in this scope:
                // one with an actively borrowed connection (stalls `pool.close()`),
                // and a second lazy pool to verify the single total timeout covers all.
                let _http = crate::http::client_cached_for_test();
                assert!(crate::http::has_cached_scope_for_test(scope_id));

                let (ws, _) =
                    crate::wire::walsender::Walsender::connect_read_pooled(&pg_url)
                        .await
                        .expect("connect mock walsender");
                ws.return_read_pooled(&pg_url);
                assert_eq!(
                    crate::wire::walsender::Walsender::read_pooled_count_for_scope_for_test(scope_id),
                    1
                );

                let pool_stalled = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .test_before_acquire(false)
                    .connect(&pg_url)
                    .await
                    .expect("connect mock sqlx PgPool");
                // Hold the sole connection so `pool_stalled.close().await` blocks forever.
                let borrowed = pool_stalled
                    .acquire()
                    .await
                    .expect("borrow connection from mock PgPool");
                crate::source::postgres::insert_shared_pool_for_test(
                    &pg_url,
                    pool_stalled.clone(),
                );

                let pool_second = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect_lazy(&pg_url_second)
                    .unwrap();
                crate::source::postgres::insert_shared_pool_for_test(
                    &pg_url_second,
                    pool_second,
                );
                assert_eq!(
                    crate::source::postgres::shared_pool_count_for_scope_for_test(scope_id),
                    2
                );

                let t0 = std::time::Instant::now();
                close_runtime_pool_scope_with_timeout(
                    scope_id,
                    std::time::Duration::from_millis(150),
                )
                .await;
                let close_elapsed = t0.elapsed();

                assert!(
                    close_elapsed >= std::time::Duration::from_millis(100),
                    "expected close to wait for borrowed conn until timeout, took {close_elapsed:?}"
                );
                assert!(
                    close_elapsed < std::time::Duration::from_secs(1),
                    "close_runtime_pool_scope_with_timeout must bound stalled PgPool::close, took {close_elapsed:?}"
                );
                assert_eq!(
                    crate::source::postgres::shared_pool_count_for_scope_for_test(scope_id),
                    0,
                    "all PgPools for scope_id must be removed synchronously even on timeout"
                );
                assert!(
                    pool_stalled.is_closed(),
                    "pool_stalled.close() must have been initiated before timeout"
                );
                assert!(
                    !crate::http::has_cached_scope_for_test(scope_id),
                    "http::SHARED entry must be evicted"
                );
                assert_eq!(
                    crate::wire::walsender::Walsender::read_pooled_count_for_scope_for_test(scope_id),
                    0,
                    "walsender::read_idle_pool entry must be evicted"
                );

                drop(borrowed);
                drop(pool_stalled);
                Ok(42)
            });
            drop(_scope_guard);
            drop(rt);
            let _ = tx.send(res);
        });

        let delivered = rx
            .recv_timeout(std::time::Duration::from_secs(3))
            .expect("group thread must deliver tx.send(res) promptly");
        assert_eq!(delivered, Ok(42));
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "full simulated group teardown + tx.send(res) must finish in < 1s, took {:?}",
            started.elapsed()
        );
        handle.join().expect("group thread joined cleanly");
        let _ = stop_pg.send(());
        let _ = pg_handle.join();
    }

    /// Spawn a local HTTP/1.1 keep-alive mock BigQuery server on a dedicated
    /// background runtime thread for real `BqDest` CDC round-trips:
    /// - `GET /tables/orders` -> table schema
    /// - `GET /tables/_apitap_state` / `_apitap_source_rel` -> `{"numRows":"1"}`
    /// - `POST /queries` -> holds once when body contains `"hold_b_round"` (signaling
    ///   `hold_arrived_tx` and waiting on `release_hold_rx`), answers `CURRENT_TIMESTAMP`
    ///   queries with RFC3339 timestamp, and state queries with valid CDC LSN `"1000"`
    /// - `POST /jobs?uploadType=multipart` -> load job `j_bq_cdc`
    /// - `GET /jobs/...` -> `{"status":{"state":"DONE"}}`
    fn spawn_mock_bq_keepalive_server(
        hold_arrived_tx: mpsc::SyncSender<()>,
        release_hold_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> (
        std::net::SocketAddr,
        Arc<AtomicUsize>,
        tokio::sync::oneshot::Sender<()>,
        std::thread::JoinHandle<()>,
    ) {
        let (addr_tx, addr_rx) = mpsc::sync_channel(1);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let accepted = Arc::new(AtomicUsize::new(0));
        let accepted_srv = Arc::clone(&accepted);
        let release_shared = Arc::new(tokio::sync::Mutex::new(Some(release_hold_rx)));
        let handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("mock bq http server runtime");
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind mock bq http server");
                let addr = listener.local_addr().expect("mock bq http addr");
                let _ = addr_tx.send(addr);
                let mut stop_rx = stop_rx;
                loop {
                    tokio::select! {
                        biased;
                        _ = &mut stop_rx => break,
                        res = listener.accept() => {
                            let Ok((mut sock, _)) = res else { break };
                            accepted_srv.fetch_add(1, Ordering::SeqCst);
                            let hold_tx = hold_arrived_tx.clone();
                            let rel = Arc::clone(&release_shared);
                            tokio::spawn(async move {
                                let mut buf = Vec::new();
                                let mut tmp = [0u8; 4096];
                                loop {
                                    let hdr_end = loop {
                                        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                            break p + 4;
                                        }
                                        match sock.read(&mut tmp).await {
                                            Ok(0) | Err(_) => return,
                                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                        }
                                    };
                                    let header_str =
                                        String::from_utf8_lossy(&buf[..hdr_end]).to_string();
                                    let content_len: usize = header_str
                                        .lines()
                                        .find_map(|l| {
                                            let (k, v) = l.split_once(':')?;
                                            k.trim()
                                                .eq_ignore_ascii_case("content-length")
                                                .then(|| v.trim().parse::<usize>().ok())
                                                .flatten()
                                        })
                                        .unwrap_or(0);
                                    while buf.len() < hdr_end + content_len {
                                        match sock.read(&mut tmp).await {
                                            Ok(0) | Err(_) => return,
                                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                                        }
                                    }
                                    let req_body = String::from_utf8_lossy(
                                        &buf[hdr_end..hdr_end + content_len],
                                    )
                                    .to_string();
                                    buf.drain(..hdr_end + content_len);
                                    let req_line = header_str.lines().next().unwrap_or("");
                                    let json_body: &'static str = if req_line
                                        .starts_with("GET /projects/proj/datasets/ds/tables/orders ")
                                    {
                                        r#"{"schema":{"fields":[{"name":"id","type":"INT64"},{"name":"val","type":"STRING"}]}}"#
                                    } else if req_line.starts_with(
                                        "GET /projects/proj/datasets/ds/tables/_apitap_state ",
                                    ) || req_line.starts_with(
                                        "GET /projects/proj/datasets/ds/tables/_apitap_source_rel ",
                                    ) {
                                        r#"{"numRows":"1"}"#
                                    } else if req_line.starts_with("POST /projects/proj/queries ") {
                                        if req_body.contains("hold_b_round") {
                                            let _ = hold_tx.send(());
                                            let rx_opt = rel.lock().await.take();
                                            if let Some(rx) = rx_opt {
                                                let _ = rx.await;
                                            }
                                        }
                                        if req_body.contains("CURRENT_TIMESTAMP") {
                                            r#"{"jobComplete":true,"jobReference":{"jobId":"j_now","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"2026-12-31T10:00:00.000000Z"}]}]}"#
                                        } else {
                                            r#"{"jobComplete":true,"jobReference":{"jobId":"j_state","location":"US"},"totalRows":"1","rows":[{"f":[{"v":"1000"},{"v":"_lsn"},{"v":"log_based"},{"v":"2026-12-31 10:00:00.000000+00"}]}]}"#
                                        }
                                    } else if req_line.starts_with("POST /projects/proj/jobs") {
                                        r#"{"jobReference":{"jobId":"j_bq_cdc","location":"US"},"status":{"state":"DONE"}}"#
                                    } else if req_line.starts_with("GET /projects/proj/jobs/") {
                                        r#"{"status":{"state":"DONE"}}"#
                                    } else {
                                        "{}"
                                    };
                                    let resp = format!(
                                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{json_body}",
                                        json_body.len()
                                    );
                                    if sock.write_all(resp.as_bytes()).await.is_err() {
                                        return;
                                    }
                                    if sock.flush().await.is_err() {
                                        return;
                                    }
                                }
                            });
                        }
                    }
                }
            });
        });
        let addr = addr_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("mock bq http server addr");
        (addr, accepted, stop_tx, handle)
    }

    /// B393 BigQuery CDC Test A (Scoped — PASS): Two `current_thread` Tokio
    /// runtimes on separate OS threads (`run_sloted` shape), each entering a
    /// distinct `RuntimePoolScopeGuard` and running real `BqDest` CDC calls
    /// (`read_state`, `user_columns`, `set_source_rels` multipart load + poll)
    /// over the REAL `http::SHARED` cache (`mock_for_test_with_cached_http`).
    /// Short Group A completes 3 rounds, closes `scope_a`, and drops `rt_a`
    /// while Long Group B is mid-flight on round 5 of 30 -> Group B finishes
    /// all 30 rounds with 0 connection errors.
    #[test]
    fn b393_bq_dest_scoped_groups_survive_sibling_runtime_shutdown() {
        let (hold_arrived_tx, hold_arrived_rx) = mpsc::sync_channel(1);
        let (release_hold_tx, release_hold_rx) = tokio::sync::oneshot::channel();
        let (addr, accepted, stop_srv, srv_handle) =
            spawn_mock_bq_keepalive_server(hold_arrived_tx, release_hold_rx);
        let base = format!("http://{addr}");

        let scope_a = next_runtime_pool_scope();
        let scope_b = next_runtime_pool_scope();
        let (a_warmed_tx, a_warmed_rx) = mpsc::sync_channel(1);
        let (a_finish_tx, a_finish_rx) = tokio::sync::oneshot::channel();

        let base_a = base.clone();
        let handle_a = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = RuntimePoolScopeGuard::enter(scope_a);
            rt.block_on(async {
                let conn = crate::sink::bigquery::BqConn::mock_for_test_with_cached_http(
                    base_a,
                    "proj",
                    "ds",
                    Some("US".into()),
                );
                let dest = crate::logbased::dest_bq::BqDest::mock_for_test(conn);
                for round in 0..3u32 {
                    let wm = dest
                        .read_state("orders", "src_a")
                        .await
                        .unwrap_or_else(|e| panic!("group A read_state round {round}: {e}"));
                    assert_eq!(wm.map(|w| w.get()), Some(1000));
                    let cols = dest
                        .user_columns("orders")
                        .await
                        .unwrap_or_else(|e| panic!("group A user_columns round {round}: {e}"));
                    assert_eq!(cols, Some(vec!["id".into(), "val".into()]));
                    dest.store()
                        .set_source_rels(&[("orders", "src_a", 100 + round)])
                        .await
                        .unwrap_or_else(|e| panic!("group A set_source_rels round {round}: {e}"));
                }
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                assert!(crate::http::has_cached_scope_for_test(scope_a));
                let _ = a_warmed_tx.send(());
                let _ = a_finish_rx.await;
                close_runtime_pool_scope(scope_a).await;
                assert!(
                    !crate::http::has_cached_scope_for_test(scope_a),
                    "scope_a must be evicted before rt_a drops"
                );
            });
            drop(_guard);
            drop(rt);
        });

        a_warmed_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("group A warmed BqDest");

        let handle_b = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _guard = RuntimePoolScopeGuard::enter(scope_b);
            rt.block_on(async {
                let conn = crate::sink::bigquery::BqConn::mock_for_test_with_cached_http(
                    base,
                    "proj",
                    "ds",
                    Some("US".into()),
                );
                let dest = crate::logbased::dest_bq::BqDest::mock_for_test(conn);
                assert!(crate::http::has_cached_scope_for_test(scope_b));
                for round in 0..30u32 {
                    let sid = if round == 5 { "hold_b_round" } else { "src_b" };
                    let wm = dest
                        .read_state("orders", sid)
                        .await
                        .unwrap_or_else(|e| panic!("group B read_state round {round}: {e}"));
                    assert_eq!(wm.map(|w| w.get()), Some(1000));
                    let cols = dest
                        .user_columns("orders")
                        .await
                        .unwrap_or_else(|e| panic!("group B user_columns round {round}: {e}"));
                    assert_eq!(cols, Some(vec!["id".into(), "val".into()]));
                    dest.store()
                        .set_source_rels(&[("orders", "src_b", 200 + round)])
                        .await
                        .unwrap_or_else(|e| panic!("group B set_source_rels round {round}: {e}"));
                }
                close_runtime_pool_scope(scope_b).await;
                assert!(!crate::http::has_cached_scope_for_test(scope_b));
            });
            drop(_guard);
            drop(rt);
        });

        // Wait until Group B is mid-flight on round 5, then close & drop rt_a
        // completely BEFORE releasing Group B's round 5 response!
        hold_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("group B round 5 arrived");
        let _ = a_finish_tx.send(());
        handle_a.join().expect("group A thread joined cleanly");
        assert!(!crate::http::has_cached_scope_for_test(scope_a));
        assert!(crate::http::has_cached_scope_for_test(scope_b));

        let _ = release_hold_tx.send(());
        handle_b.join().expect("group B completed all 30 BqDest rounds cleanly");

        assert!(
            accepted.load(Ordering::SeqCst) >= 2,
            "scoped BqDest groups must use independent TCP connections"
        );
        let _ = stop_srv.send(());
        let _ = srv_handle.join();
    }

    /// B393 BigQuery CDC Test B (Unscoped — FAIL reproduction): Same two-group
    /// `BqDest` setup WITHOUT per-group scoping (both groups sharing one
    /// `http::SHARED` client created on Group A's runtime, no teardown) ->
    /// once Group A finishes and drops `rt_a` while Group B's `BqDest` call is
    /// in flight on the shared keep-alive socket, Group B deterministically
    /// fails with a connection / runtime-shutdown error.
    #[test]
    fn b393_bq_dest_unscoped_shared_http_fails_after_sibling_runtime_shutdown() {
        let (hold_arrived_tx, hold_arrived_rx) = mpsc::sync_channel(1);
        let (release_hold_tx, release_hold_rx) = tokio::sync::oneshot::channel();
        let (addr, accepted, stop_srv, srv_handle) =
            spawn_mock_bq_keepalive_server(hold_arrived_tx, release_hold_rx);
        let base = format!("http://{addr}");

        let shared_key = next_runtime_pool_scope();
        let (a_warmed_tx, a_warmed_rx) = mpsc::sync_channel(1);
        let (a_finish_tx, a_finish_rx) = tokio::sync::oneshot::channel();

        let base_a = base.clone();
        let handle_a = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _raw = RawScopeGuard::enter(shared_key);
            rt.block_on(async {
                let conn = crate::sink::bigquery::BqConn::mock_for_test_with_cached_http(
                    base_a,
                    "proj",
                    "ds",
                    Some("US".into()),
                );
                let dest = crate::logbased::dest_bq::BqDest::mock_for_test(conn);
                for round in 0..3u32 {
                    dest.read_state("orders", "src_a")
                        .await
                        .expect("unscoped group A warm read_state");
                    dest.store()
                        .set_source_rels(&[("orders", "src_a", 100 + round)])
                        .await
                        .expect("unscoped group A warm set_source_rels");
                }
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
                let _ = a_warmed_tx.send(());
                let _ = a_finish_rx.await;
            });
            drop(rt);
        });

        a_warmed_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("unscoped group A warmed BqDest");

        let handle_b = std::thread::spawn(move || -> std::result::Result<(), String> {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let _raw = RawScopeGuard::enter(shared_key);
            rt.block_on(async {
                let conn = crate::sink::bigquery::BqConn::mock_for_test_with_cached_http(
                    base,
                    "proj",
                    "ds",
                    Some("US".into()),
                );
                let dest = crate::logbased::dest_bq::BqDest::mock_for_test(conn);
                match tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    dest.read_state("orders", "hold_b_round"),
                )
                .await
                {
                    Ok(Ok(_)) => Ok(()),
                    Ok(Err(e)) => Err(e.to_string()),
                    Err(_) => Err("timed out waiting on dead runtime".into()),
                }
            })
        });

        hold_arrived_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("unscoped group B BqDest read_state arrived");
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            1,
            "unscoped Group B BqDest must have checked out Group A's pooled connection"
        );
        let _ = a_finish_tx.send(());
        handle_a.join().expect("unscoped group A joined");
        let _ = release_hold_tx.send(());

        let b_res = handle_b.join().expect("unscoped group B joined");
        crate::http::close_scope(shared_key);
        let _ = stop_srv.send(());
        let _ = srv_handle.join();

        assert!(
            b_res.is_err(),
            "unscoped BqDest sharing http::SHARED must fail after Group A drops its runtime, got {b_res:?}"
        );
    }
}
