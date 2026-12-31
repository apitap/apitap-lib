//! One flag, set by SIGTERM, read where stopping is safe.
//!
//! A scheduler that stops a task sends SIGTERM and follows it with SIGKILL a
//! few seconds later — Kubernetes on eviction, Airflow on a cleared run,
//! systemd on `stop`. Without a handler the first signal ends the process
//! immediately. That is *safe*: a CDC watermark is written after the rows it
//! covers, and a replay is idempotent, so nothing is lost or duplicated. But it
//! is wasteful — everything the in-flight window has drained is thrown away and
//! re-read on the next run, and on a busy table that is minutes per redeploy.
//!
//! So the signal sets a flag rather than ending anything. Both drains (the
//! Postgres walsender loop and the MySQL binlog loop) read it in the same place
//! they read their wall-clock deadline: between events, never inside a
//! half-decoded frame. The drain stops with its end position at the last
//! COMPLETE commit, the window applies, the watermark advances — exactly the
//! path a budget-limited window already takes every day.
//!
//! # Where this is armed, and where it deliberately is not
//!
//! Only around the incremental drain. A CDC table's FIRST run is a full
//! bootstrap load, and there SIGTERM stays fatal on purpose: a bulk load
//! publishes at the swap, so a bootstrap stopped halfway has nothing worth
//! landing, and swallowing the signal would leave the process ignoring its
//! scheduler for as long as the load takes — trading a clean stop for a
//! guaranteed SIGKILL later. Bulk `replace`/`append`/`merge` transfers arm
//! nothing for the same reason.
//!
//! # What it does to a handler that is already there
//!
//! It keeps it. Whatever SIGTERM pointed at before the run is called from
//! inside ours, right after the flag is set, so a host's own handler still sees
//! every signal it would have seen. This matters more than it looks: CPython's
//! `signal.signal(SIGTERM, ...)` installs a C trampoline that only sets a flag
//! and writes to the wakeup pipe — the Python function itself runs later, when
//! the interpreter next reaches the eval loop. During a transfer the main
//! thread is inside Rust, so that moment does not arrive until the run is over.
//! Chaining is what makes both true at once: the drain stops at its next safe
//! point, and the caller's Python handler still runs when control comes back.
//!
//! Two dispositions are left completely alone:
//!
//! * `SIG_IGN` — the process has deliberately said it does not want SIGTERM.
//! * a handler installed with `SA_SIGINFO`, which takes three arguments and may
//!   dereference a `siginfo_t` we have no safe way to forge. Calling it through
//!   the one-argument prototype would be a crash waiting for the worst possible
//!   moment, so we install nothing and leave it in charge. Such a host can opt
//!   in explicitly by calling [`request`].
//!
//! SIGINT is untouched. Taking ^C away from the interpreter is how a library
//! ends up swallowing a user's interrupt — so ^C during a transfer behaves
//! exactly as it did before this module existed, which is to say it waits for
//! the eval loop.
//!
//! # What it does not promise
//!
//! * SIGKILL is not catchable and is not handled. If the window's apply runs
//!   past the scheduler's grace period, SIGKILL still arrives — and that is
//!   still safe, for the reason it always was.
//! * A *second* SIGTERM is not absorbed. The handler restores the default
//!   disposition and re-raises, so an operator who wants the process gone now
//!   gets it gone now — including a process whose own handler would have
//!   survived the signal. Once to ask, twice to insist.
//! * Nothing is interrupted mid-read. If the source has gone quiet and the
//!   drain is blocked waiting on a socket, the flag is not seen until the next
//!   event or keepalive: seconds on a live connection, the second SIGTERM on a
//!   wedged one.
//! * A stop is a property of the PROCESS, not of one call. It is cleared when a
//!   run starts and no other run is in flight; a run that begins while another
//!   is still winding down inherits the stop, because a SIGTERM asked for the
//!   process to stop and starting more work would be answering a question
//!   nobody asked.
//!
//! `APITAP_GRACEFUL_STOP=0` skips installing the handler, so SIGTERM goes back
//! to ending the process. It does not disable [`request`], which is an explicit
//! call and not something a scheduler can do to you by surprise.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// Has a stop been asked for — by a signal, or through [`request`]?
static REQUESTED: AtomicBool = AtomicBool::new(false);
/// Has process exit been requested (e.g. container/host SIGTERM during CDC
/// bootstrap)? Unlike [`REQUESTED`], this flag is monotonic and is NEVER
/// cleared in production (neither by [`clear`] nor by [`Guard::install`]).
static PROCESS_EXIT: AtomicBool = AtomicBool::new(false);
/// Shared engine shutdown cleanup budget from the moment
/// [`request_process_exit`] fires (leaving >= 2s inside a 10s container stop
/// grace period for the host/agent closing heartbeat).
pub(crate) const PROCESS_EXIT_BUDGET: std::time::Duration =
    std::time::Duration::from_millis(7500);
/// Reserved inside [`PROCESS_EXIT_BUDGET`] (7.5s) for final marker/lock release.
pub(crate) const EXIT_MARKER_RESERVE: std::time::Duration =
    std::time::Duration::from_millis(500);
/// Single shared fallback cleanup window once [`PROCESS_EXIT_BUDGET`] has already elapsed.
pub(crate) const EXIT_FALLBACK_CLEANUP: std::time::Duration =
    std::time::Duration::from_secs(2);
/// Wall-clock instant when [`request_process_exit`] first fired. Stored under
/// a `Mutex` (resettable in `#[cfg(test)]`) and populated strictly BEFORE
/// `PROCESS_EXIT.store(true, Release)`.
static PROCESS_EXIT_AT: Mutex<Option<std::time::Instant>> = Mutex::new(None);
/// Wakes callers parked in [`wait_process_exit`] when [`request_process_exit`]
/// flips [`PROCESS_EXIT`].
static PROCESS_EXIT_NOTIFY: OnceLock<tokio::sync::Notify> = OnceLock::new();

fn process_exit_notify() -> &'static tokio::sync::Notify {
    PROCESS_EXIT_NOTIFY.get_or_init(tokio::sync::Notify::new)
}
/// How many SIGTERMs this armed period has taken.
///
/// Deliberately NOT the same thing as `REQUESTED`. An earlier version decided
/// "this is the second signal, insist" from `REQUESTED.swap(true)` returning
/// true — but `REQUESTED` is also set by [`request`], so a host that called
/// `apitap.request_stop()` had its next SIGTERM, the process's FIRST, treated
/// as the insistent second one and was killed mid-apply. The two questions are
/// different and now have different answers.
static SIGNALS: AtomicUsize = AtomicUsize::new(0);
/// The previous SIGTERM handler, if we chained one. Read from inside a signal
/// handler, so it lives in an atomic and never behind a lock.
static PREV: AtomicUsize = AtomicUsize::new(0);
/// Everything install/drop need to agree on, under one lock so that no thread
/// can ever observe "no run is armed" while our handler is still the live
/// disposition. Without the lock, a guard dropping and a guard installing could
/// interleave so that the installing one read OUR handler out of the live
/// disposition and recorded it as the host's — losing the host's handler for
/// good and pointing `PREV` at `on_sigterm` itself.
static STATE: Mutex<State> = Mutex::new(State {
    depth: 0,
    saved: None,
});

struct State {
    depth: usize,
    saved: Option<Saved>,
}

struct Saved(libc::sigaction);
// SAFETY: `sigaction` is plain C data — an integer, a bitmask and a couple of
// pointers to code. Moving it between threads copies bytes and nothing else.
unsafe impl Send for Saved {}

/// Has a stop been asked for?
pub(crate) fn requested() -> bool {
    REQUESTED.load(Ordering::Relaxed)
}

/// Ask the current CDC drain to stop at its next safe point.
///
/// Public so a host whose signal handling apitap will not touch — `SIG_IGN`, or
/// an `SA_SIGINFO` handler — can hand the request through itself, and so a
/// transfer running on another thread can be wound down from the main one.
/// Safe to call from anywhere, including a signal handler: it is one relaxed
/// atomic store.
///
/// It has no effect on a bulk transfer or on a CDC table's first (bootstrap)
/// run — see the module docs for why neither of those arms anything.
pub fn request() {
    REQUESTED.store(true, Ordering::Relaxed);
}

/// Clear the flag.
///
/// Called when a run starts and no other run is in flight. A run that begins
/// while another is still going does NOT clear it: a SIGTERM asked for the
/// process to stop, and a second thread starting work must not un-stop the
/// thread that already took the signal.
pub fn clear() {
    REQUESTED.store(false, Ordering::Relaxed);
}

/// Signal an irreversible process exit to abort in-flight CDC initial
/// bootstrap work safely, and also call [`request`] so active drains stop at
/// their next safe point.
///
/// Unlike [`request`], this flag is never cleared by [`clear`] or
/// [`Guard::install`]. Not intended to be called from inside a signal handler
/// (`OnceLock` / `Notify` are not async-signal-safe); call it from host/agent
/// shutdown code.
pub fn request_process_exit() {
    {
        let mut at = PROCESS_EXIT_AT.lock().unwrap_or_else(|e| e.into_inner());
        at.get_or_insert_with(std::time::Instant::now);
    }
    PROCESS_EXIT.store(true, Ordering::Release);
    request();
    process_exit_notify().notify_waiters();
}

/// Has irreversible process exit been requested via [`request_process_exit`]?
pub fn process_exit_requested() -> bool {
    PROCESS_EXIT.load(Ordering::Acquire)
}

/// Remaining time within [`PROCESS_EXIT_BUDGET`] since
/// [`request_process_exit`] fired, capped at `cap`. Returns `cap` if process
/// exit has not been requested yet, and `Duration::ZERO` once the shared 7.5s
/// budget has elapsed.
pub(crate) fn exit_remaining(cap: std::time::Duration) -> std::time::Duration {
    exit_remaining_reserved(cap, std::time::Duration::ZERO)
}

/// Remaining time within [`PROCESS_EXIT_BUDGET`] minus `reserve`, capped at `cap` (or `cap` off exit).
pub(crate) fn exit_remaining_reserved(
    cap: std::time::Duration,
    reserve: std::time::Duration,
) -> std::time::Duration {
    match *PROCESS_EXIT_AT.lock().unwrap_or_else(|e| e.into_inner()) {
        Some(start) => PROCESS_EXIT_BUDGET.saturating_sub(reserve).saturating_sub(start.elapsed()).min(cap),
        None => cap,
    }
}

/// Race `fut` against [`wait_process_exit`] (`biased;`).
pub(crate) async fn race_exit<T>(fut: impl std::future::Future<Output = T>) -> std::result::Result<T, ()> {
    tokio::select! { biased; _ = wait_process_exit() => Err(()), v = fut => Ok(v) }
}

/// Await `fut` normally when `!process_exit_requested()`, or within `exit_remaining_reserved(cap, reserve)` on exit.
pub(crate) async fn timeout_on_exit<T>(
    cap: std::time::Duration,
    reserve: std::time::Duration,
    fut: impl std::future::Future<Output = T>,
) -> std::result::Result<T, ()> {
    if !process_exit_requested() { return Ok(fut.await); }
    let rem = exit_remaining_reserved(cap, reserve);
    if rem.is_zero() { return Err(()); }
    tokio::time::timeout(rem, fut).await.map_err(|_| ())
}

pub(crate) async fn timeout_reserved<T>(
    cap: std::time::Duration,
    fut: impl std::future::Future<Output = T>,
) -> std::result::Result<T, ()> {
    timeout_on_exit(cap, EXIT_MARKER_RESERVE, fut).await
}

/// Remaining shared exit budget capped at `cap`, with a per-step floor of
/// `cap.min(EXIT_FALLBACK_CLEANUP)` (2s) so no cleanup step hits a 50ms cliff
/// near 7.5s or 0ms past 7.5s.
pub(crate) fn exit_cleanup_budget(cap: std::time::Duration) -> std::time::Duration {
    if !process_exit_requested() {
        return cap;
    }
    exit_remaining(cap).max(cap.min(EXIT_FALLBACK_CLEANUP))
}

/// Await `fut` normally when `dl` is `None`, or bound it to `dl`.
pub(crate) async fn timeout_deadline<T>(
    dl: Option<tokio::time::Instant>,
    fut: impl std::future::Future<Output = T>,
) -> std::result::Result<T, ()> {
    let Some(dl) = dl else { return Ok(fut.await); };
    let rem = dl.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() { return Err(()); }
    tokio::time::timeout(rem, fut).await.map_err(|_| ())
}

#[cfg(test)]
pub fn reset_process_exit_for_test() {
    PROCESS_EXIT.store(false, Ordering::Release);
    *PROCESS_EXIT_AT.lock().unwrap_or_else(|e| e.into_inner()) = None;
}

#[cfg(test)]
pub(crate) fn set_process_exit_at_for_test(t: std::time::Instant) {
    *PROCESS_EXIT_AT.lock().unwrap_or_else(|e| e.into_inner()) = Some(t);
}

/// Wait until [`request_process_exit`] is called. Returns immediately if it
/// has already been called.
pub(crate) async fn wait_process_exit() {
    if process_exit_requested() {
        return;
    }
    let notify = process_exit_notify();
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if process_exit_requested() {
            return;
        }
        notified.await;
        if process_exit_requested() {
            return;
        }
    }
}

extern "C" fn on_sigterm(sig: libc::c_int) {
    // Second signal of this armed period: give the operator what they asked
    // for. `signal` and `raise` are both on the async-signal-safe list; nothing
    // here allocates, locks, or touches the runtime.
    if SIGNALS.fetch_add(1, Ordering::Relaxed) >= 1 {
        unsafe {
            libc::signal(sig, libc::SIG_DFL);
            libc::raise(sig);
        }
        return;
    }
    REQUESTED.store(true, Ordering::Relaxed);
    // Hand the signal on to whoever had it before us. For CPython that is the
    // trampoline behind `signal.signal`, which sets a flag and writes one byte
    // to the wakeup pipe — async-signal-safe, and the reason a caller's Python
    // handler still runs once the transfer returns.
    let prev = PREV.load(Ordering::Relaxed);
    if prev != 0 {
        // SAFETY: `prev` is non-zero only when `install` read a one-argument
        // handler out of the live disposition that was neither SIG_DFL, SIG_IGN,
        // SA_SIGINFO, nor this function itself; and it is cleared only after
        // that handler is back in place.
        let f: extern "C" fn(libc::c_int) = unsafe { std::mem::transmute(prev) };
        f(sig);
    }
}

/// Arms the handler for as long as it is alive, then puts back exactly what was
/// there before. Install it around the INCREMENTAL drain only — see the module
/// docs on where this deliberately is not armed.
pub(crate) struct Guard;

impl Guard {
    pub(crate) fn install() -> Self {
        let mut st = STATE.lock().unwrap_or_else(|e| e.into_inner());
        st.depth += 1;
        if st.depth > 1 {
            // A run was already going. Its stop request, if it has one, stands.
            return Guard;
        }
        // First run in flight: start from clean. This happens even when the
        // handler itself is not installed below, because `request()` works
        // regardless and a flag nothing ever clears would poison every later
        // run in the process.
        clear();
        SIGNALS.store(0, Ordering::Relaxed);
        if std::env::var("APITAP_GRACEFUL_STOP").as_deref() == Ok("0") {
            return Guard;
        }
        // SAFETY: reading the current disposition with a null `act` is the
        // documented no-change query; the struct is plain C data.
        let cur = unsafe {
            let mut cur: libc::sigaction = std::mem::zeroed();
            if libc::sigaction(libc::SIGTERM, std::ptr::null(), &mut cur) != 0 {
                return Guard;
            }
            cur
        };
        if cur.sa_sigaction == libc::SIG_IGN || (cur.sa_flags & libc::SA_SIGINFO) != 0 {
            // Deliberately ignored, or a three-argument handler we cannot call
            // safely. Not ours to touch — see the module docs.
            return Guard;
        }
        let ours = on_sigterm as *const () as usize;
        let prev = if cur.sa_sigaction == libc::SIG_DFL || cur.sa_sigaction == ours {
            // `ours` should be unreachable now that install and drop share a
            // lock, but chaining a handler to itself is an unbounded recursion
            // inside a signal handler, and the check costs one comparison.
            0
        } else {
            cur.sa_sigaction
        };
        PREV.store(prev, Ordering::Relaxed);
        // SAFETY: the handler performs relaxed atomic loads/stores, an optional
        // call to the previous one-argument handler, and (on a second signal)
        // `signal`/`raise` — all async-signal-safe. No SA_SIGINFO, so the
        // one-argument prototype is the right one.
        unsafe {
            let mut act: libc::sigaction = std::mem::zeroed();
            act.sa_sigaction = ours;
            libc::sigemptyset(&mut act.sa_mask);
            // Carry the host's restart behaviour rather than imposing ours:
            // SA_RESTART belongs to the disposition, not to the thread, so
            // forcing it on would silently turn every EINTR in the process into
            // a restarted syscall for as long as the transfer runs. With no
            // host handler, SA_RESTART is the kinder default — a library should
            // not hand a caller a spurious EINTR they never had to handle.
            act.sa_flags = if prev != 0 {
                cur.sa_flags & libc::SA_RESTART
            } else {
                libc::SA_RESTART
            };
            if libc::sigaction(libc::SIGTERM, &act, std::ptr::null_mut()) != 0 {
                PREV.store(0, Ordering::Relaxed);
                return Guard;
            }
        }
        st.saved = Some(Saved(cur));
        Guard
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let mut st = STATE.lock().unwrap_or_else(|e| e.into_inner());
        st.depth -= 1;
        if st.depth > 0 {
            return;
        }
        if let Some(Saved(old)) = st.saved.take() {
            // Restore FIRST, clear the chain pointer second. A signal landing
            // between the two finds the host's own handler already back in
            // charge, which is the outcome we want; doing it the other way
            // round leaves a window where our handler is still armed with
            // nothing to chain to, and the host's handler never runs at all.
            //
            // SAFETY: `old` is the `sigaction` struct the kernel filled in for
            // us at install time; putting it back is the documented restore.
            unsafe {
                libc::sigaction(libc::SIGTERM, &old, std::ptr::null_mut());
            }
        }
        PREV.store(0, Ordering::Relaxed);
        SIGNALS.store(0, Ordering::Relaxed);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Every test here mutates PROCESS-wide state — the SIGTERM disposition and
    /// an env var. Cargo runs tests on parallel threads, so without this they
    /// would read each other's handlers and pass or fail by timing.
    pub(crate) static SERIAL: Mutex<()> = Mutex::new(());

    /// Serializes any test that sets `PROCESS_EXIT` or `REQUESTED` and resets
    /// both flags on acquire and drop.
    pub(crate) struct ProcessExitTestGuard(std::sync::MutexGuard<'static, ()>);

    impl ProcessExitTestGuard {
        pub(crate) fn acquire() -> Self {
            let g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
            reset_process_exit_for_test();
            clear();
            Self(g)
        }
    }

    impl Drop for ProcessExitTestGuard {
        fn drop(&mut self) {
            reset_process_exit_for_test();
            clear();
        }
    }

    fn disposition() -> usize {
        unsafe {
            let mut cur: libc::sigaction = std::mem::zeroed();
            assert_eq!(
                libc::sigaction(libc::SIGTERM, std::ptr::null(), &mut cur),
                0
            );
            cur.sa_sigaction
        }
    }

    /// Raise SIGTERM only once something is demonstrably armed to catch it.
    ///
    /// Without the precondition, a silently-failed install turns every test
    /// below into a signal-15 death of the whole `cargo test` process — no
    /// assertion message, no failing test name, just a harness that vanished.
    fn raise_sigterm_safely() {
        assert_ne!(
            disposition(),
            libc::SIG_DFL,
            "refusing to raise SIGTERM with the default disposition armed — \
             that would kill the test binary instead of failing a test"
        );
        unsafe { libc::raise(libc::SIGTERM) };
    }

    /// The whole point: a SIGTERM during a run is absorbed into a flag the
    /// drain can see, and the disposition is handed back on the way out.
    #[test]
    fn sigterm_becomes_a_flag_and_the_handler_is_returned() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(disposition(), libc::SIG_DFL, "test rig starts clean");
        {
            let _g = Guard::install();
            assert_ne!(disposition(), libc::SIG_DFL, "handler is in place");
            assert!(!requested(), "install clears any stale request");
            raise_sigterm_safely();
            assert!(requested(), "the signal turned into a request to stop");
        }
        assert_eq!(disposition(), libc::SIG_DFL, "disposition handed back");
        clear();
    }

    /// A run that begins with no other run in flight must not inherit a stale
    /// stop from a previous one.
    #[test]
    fn a_fresh_run_does_not_inherit_the_previous_stop() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        request();
        assert!(requested());
        let g = Guard::install();
        assert!(!requested());
        drop(g);
        clear();
    }

    /// …but a run starting while another is live must not un-stop it.
    #[test]
    fn a_second_run_starting_does_not_wipe_a_stop_meant_for_the_first() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let outer = Guard::install();
        raise_sigterm_safely();
        assert!(requested(), "run 1 has been asked to stop");
        let inner = Guard::install();
        assert!(requested(), "run 2 starting must not un-stop run 1");
        drop(inner);
        assert!(requested(), "nor may run 2 finishing un-stop it");
        drop(outer);
        clear();
    }

    /// The bug this file exists to never have again: `request_stop()` sets the
    /// same flag a signal sets, so an earlier version read the operator's FIRST
    /// SIGTERM as the insistent second one and killed the process mid-apply.
    #[test]
    fn request_stop_does_not_make_the_first_sigterm_lethal() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _g = Guard::install();
        request();
        assert!(requested());
        // Still alive after this is the assertion. On the old code the handler
        // saw REQUESTED already true, restored SIG_DFL and re-raised — and the
        // test binary died here with no failure reported.
        raise_sigterm_safely();
        assert_eq!(SIGNALS.load(Ordering::Relaxed), 1, "that was signal one");
        assert!(requested());
        drop(_g);
        clear();
    }

    /// Twice to insist — proven in a child process, because proving it in this
    /// one would kill the test harness.
    ///
    /// The parent arms the guard and only THEN forks, so the child inherits an
    /// armed disposition and a zeroed signal count and does nothing but raise,
    /// twice, and `_exit`. That keeps the child to `raise`, two relaxed atomics
    /// and `_exit` — all async-signal-safe, none of them touching the malloc
    /// lock or the mutex, which is what makes forking a threaded test binary
    /// safe here and would not be if the child ran `Guard::install()` itself.
    ///
    /// The e2e legs cannot prove this branch: a second SIGTERM that arrives
    /// after the guard has been restored also ends the process with SIGTERM,
    /// and from outside the two are the same death. Here they are not — if the
    /// second signal were absorbed the child would reach `_exit(3)` and the
    /// parent would see an exit status instead of a signal.
    #[test]
    fn the_second_signal_is_not_absorbed() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let _g = Guard::install();
        assert_ne!(disposition(), libc::SIG_DFL, "armed before the fork");
        // SAFETY: the child touches nothing but `raise`, two relaxed atomic
        // operations inside the inherited handler, and `_exit`.
        unsafe {
            let pid = libc::fork();
            assert!(pid >= 0, "fork failed");
            if pid == 0 {
                libc::raise(libc::SIGTERM); // absorbed: a request to stop
                libc::raise(libc::SIGTERM); // must not be absorbed
                libc::_exit(3); // reached only if the contract is broken
            }
            let mut status: libc::c_int = 0;
            assert_eq!(libc::waitpid(pid, &mut status, 0), pid, "waitpid");
            assert!(
                libc::WIFSIGNALED(status),
                "the child survived its second SIGTERM and exited {} instead",
                libc::WEXITSTATUS(status)
            );
            assert_eq!(
                libc::WTERMSIG(status),
                libc::SIGTERM,
                "died of the right signal"
            );
        }
        // The parent took no signal of its own.
        assert_eq!(SIGNALS.load(Ordering::Relaxed), 0);
        assert!(!requested());
        drop(_g);
        clear();
    }

    /// Nesting must not hand the disposition back while an outer run is still
    /// using it — the inner guard is a no-op on the way out.
    #[test]
    fn nested_guards_keep_the_handler_until_the_outer_one_drops() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        let outer = Guard::install();
        let inner = Guard::install();
        assert_ne!(disposition(), libc::SIG_DFL);
        drop(inner);
        assert_ne!(
            disposition(),
            libc::SIG_DFL,
            "inner drop must not disarm the outer run"
        );
        drop(outer);
        assert_eq!(disposition(), libc::SIG_DFL);
        clear();
    }

    /// A handler that was already there must still see the signal — that is
    /// what keeps a caller's `signal.signal(SIGTERM, ...)` working while a
    /// transfer holds the main thread inside Rust.
    #[test]
    fn an_existing_handler_is_chained_not_replaced() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        static THEIRS_RAN: AtomicBool = AtomicBool::new(false);
        extern "C" fn theirs(_: libc::c_int) {
            THEIRS_RAN.store(true, Ordering::Relaxed);
        }
        let theirs_ptr = theirs as *const () as usize;
        unsafe {
            let mut act: libc::sigaction = std::mem::zeroed();
            act.sa_sigaction = theirs_ptr;
            libc::sigemptyset(&mut act.sa_mask);
            act.sa_flags = libc::SA_RESTART;
            assert_eq!(
                libc::sigaction(libc::SIGTERM, &act, std::ptr::null_mut()),
                0
            );
        }
        {
            let _g = Guard::install();
            assert_ne!(disposition(), theirs_ptr, "ours is armed on top");
            raise_sigterm_safely();
            assert!(requested(), "we took the stop request");
            assert!(THEIRS_RAN.load(Ordering::Relaxed), "and they still ran");
        }
        assert_eq!(disposition(), theirs_ptr, "their handler is back in place");
        unsafe { libc::signal(libc::SIGTERM, libc::SIG_DFL) };
        clear();
    }

    /// Chaining must never point at us: a handler that calls itself is an
    /// unbounded recursion inside a signal handler.
    #[test]
    fn we_never_chain_to_our_own_handler() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        unsafe {
            let mut act: libc::sigaction = std::mem::zeroed();
            act.sa_sigaction = on_sigterm as *const () as usize;
            libc::sigemptyset(&mut act.sa_mask);
            act.sa_flags = libc::SA_RESTART;
            assert_eq!(
                libc::sigaction(libc::SIGTERM, &act, std::ptr::null_mut()),
                0
            );
        }
        {
            let _g = Guard::install();
            assert_eq!(PREV.load(Ordering::Relaxed), 0, "no self-chain recorded");
            raise_sigterm_safely();
            assert!(requested());
        }
        unsafe { libc::signal(libc::SIGTERM, libc::SIG_DFL) };
        clear();
    }

    /// SIG_IGN is a decision, not an accident. Leave it — but still manage the
    /// flag, or a `request_stop()` under such a host would never be cleared.
    #[test]
    fn a_deliberately_ignored_sigterm_is_left_ignored() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { libc::signal(libc::SIGTERM, libc::SIG_IGN) };
        request();
        {
            let _g = Guard::install();
            assert_eq!(disposition(), libc::SIG_IGN, "we did not arm over SIG_IGN");
            assert!(!requested(), "but the run still started from clean");
            unsafe { libc::raise(libc::SIGTERM) };
            assert!(!requested(), "and the signal stayed ignored");
        }
        assert_eq!(disposition(), libc::SIG_IGN);
        unsafe { libc::signal(libc::SIGTERM, libc::SIG_DFL) };
        clear();
    }

    /// A three-argument handler cannot be called through the one-argument
    /// prototype, so we install nothing rather than risk a crash inside a
    /// signal handler.
    #[test]
    fn a_sa_siginfo_handler_is_left_in_charge() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        extern "C" fn theirs(_: libc::c_int, _: *mut libc::siginfo_t, _: *mut libc::c_void) {}
        let theirs_ptr = theirs as *const () as usize;
        unsafe {
            let mut act: libc::sigaction = std::mem::zeroed();
            act.sa_sigaction = theirs_ptr;
            libc::sigemptyset(&mut act.sa_mask);
            act.sa_flags = libc::SA_SIGINFO;
            assert_eq!(
                libc::sigaction(libc::SIGTERM, &act, std::ptr::null_mut()),
                0
            );
        }
        {
            let _g = Guard::install();
            assert_eq!(disposition(), theirs_ptr, "we stayed out of the way");
        }
        unsafe { libc::signal(libc::SIGTERM, libc::SIG_DFL) };
        clear();
    }

    /// `APITAP_GRACEFUL_STOP=0` skips the handler — but must NOT skip the flag
    /// bookkeeping, or a `request_stop()` would latch for the process's life
    /// while the drains go on reading it.
    #[test]
    fn the_opt_out_skips_the_handler_but_still_clears_the_flag() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("APITAP_GRACEFUL_STOP", "0");
        request();
        {
            let _g = Guard::install();
            assert_eq!(disposition(), libc::SIG_DFL, "no handler armed");
            assert!(!requested(), "and the stale request was still cleared");
        }
        std::env::remove_var("APITAP_GRACEFUL_STOP");
        clear();
    }

    /// A guard that bails out (SIG_IGN, SA_SIGINFO, the opt-out) still holds a
    /// depth slot, so a concurrent run cannot re-enter the clearing path and
    /// wipe a pending stop.
    #[test]
    fn a_guard_that_installs_nothing_still_holds_the_depth() {
        let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
        std::env::set_var("APITAP_GRACEFUL_STOP", "0");
        let outer = Guard::install();
        request();
        let inner = Guard::install();
        assert!(
            requested(),
            "the second run must not clear the first's stop"
        );
        drop(inner);
        drop(outer);
        std::env::remove_var("APITAP_GRACEFUL_STOP");
        clear();
    }

    #[test]
    fn process_exit_is_isolated_from_drain_request_and_survives_guard_install() {
        let _guard = ProcessExitTestGuard::acquire();
        std::env::set_var("APITAP_GRACEFUL_STOP", "0");

        request();
        assert!(requested());
        assert!(!process_exit_requested());
        clear();
        assert!(!requested());
        assert!(!process_exit_requested());

        request_process_exit();
        assert!(process_exit_requested());
        assert!(requested());

        clear();
        assert!(!requested());
        assert!(process_exit_requested(), "clear() must never reset PROCESS_EXIT");

        request();
        {
            let _g = Guard::install();
            assert!(!requested(), "Guard::install() clears REQUESTED");
            assert!(
                process_exit_requested(),
                "Guard::install() must never reset PROCESS_EXIT"
            );
        }

        std::env::remove_var("APITAP_GRACEFUL_STOP");
    }

    #[test]
    fn wait_process_exit_wakes_immediately_and_on_signal() {
        let _guard = ProcessExitTestGuard::acquire();
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let task = tokio::spawn(wait_process_exit());
            tokio::task::yield_now().await;
            assert!(!task.is_finished(), "wait_process_exit must park before exit");
            request_process_exit();
            tokio::time::timeout(std::time::Duration::from_secs(2), task)
                .await
                .expect("wait_process_exit timed out")
                .expect("wait_process_exit panicked");
            tokio::time::timeout(std::time::Duration::from_secs(2), wait_process_exit())
                .await
                .expect("already-set wait_process_exit must return immediately");
        });
    }

    #[test]
    fn exit_remaining_shrinks_against_shared_deadline() {
        let _guard = ProcessExitTestGuard::acquire();
        assert_eq!(
            exit_remaining(std::time::Duration::from_secs(4)),
            std::time::Duration::from_secs(4)
        );
        request_process_exit();
        assert!(exit_remaining(std::time::Duration::from_secs(10)) <= PROCESS_EXIT_BUDGET);

        set_process_exit_at_for_test(std::time::Instant::now() - std::time::Duration::from_secs(6));
        let rem = exit_remaining(std::time::Duration::from_secs(4));
        assert!(
            rem > std::time::Duration::ZERO && rem <= std::time::Duration::from_millis(1600),
            "expected ~1.5s remaining, got {rem:?}"
        );

        set_process_exit_at_for_test(std::time::Instant::now() - std::time::Duration::from_secs(8));
        assert_eq!(
            exit_remaining(std::time::Duration::from_secs(4)),
            std::time::Duration::ZERO
        );
    }

    #[test]
    fn exit_remaining_reserved_preserves_non_exit_and_reserves_marker_window() {
        let _guard = ProcessExitTestGuard::acquire();
        let ten = std::time::Duration::from_secs(10);
        let cap = std::time::Duration::from_millis(2500);
        assert_eq!(exit_remaining(ten), ten);
        assert_eq!(exit_remaining_reserved(ten, EXIT_MARKER_RESERVE), ten);

        request_process_exit();
        assert!(exit_remaining(ten) <= PROCESS_EXIT_BUDGET);
        assert!(exit_remaining_reserved(ten, EXIT_MARKER_RESERVE) <= PROCESS_EXIT_BUDGET - EXIT_MARKER_RESERVE);

        let now = std::time::Instant::now();
        set_process_exit_at_for_test(now - std::time::Duration::from_millis(6800));
        let reserved = exit_remaining_reserved(cap, EXIT_MARKER_RESERVE);
        assert!(reserved <= std::time::Duration::from_millis(250), "got {reserved:?}");
        assert!(exit_remaining(PROCESS_EXIT_BUDGET) >= std::time::Duration::from_millis(500));

        set_process_exit_at_for_test(now - std::time::Duration::from_millis(7100));
        assert_eq!(exit_remaining_reserved(cap, EXIT_MARKER_RESERVE), std::time::Duration::ZERO);
        assert!(exit_remaining(PROCESS_EXIT_BUDGET) > std::time::Duration::ZERO);

        set_process_exit_at_for_test(now - std::time::Duration::from_millis(7600));
        assert_eq!(exit_remaining(cap), std::time::Duration::ZERO);
        assert_eq!(exit_remaining_reserved(cap, EXIT_MARKER_RESERVE), std::time::Duration::ZERO);
        assert_eq!(exit_cleanup_budget(PROCESS_EXIT_BUDGET), EXIT_FALLBACK_CLEANUP);
        assert_eq!(exit_cleanup_budget(std::time::Duration::from_millis(500)), std::time::Duration::from_millis(500));

        set_process_exit_at_for_test(now - std::time::Duration::from_secs(9));
        assert_eq!(exit_cleanup_budget(PROCESS_EXIT_BUDGET), EXIT_FALLBACK_CLEANUP);
    }

    #[test]
    fn exit_cleanup_budget_preserves_cap_off_exit() {
        let _guard = ProcessExitTestGuard::acquire();
        assert_eq!(exit_cleanup_budget(PROCESS_EXIT_BUDGET), PROCESS_EXIT_BUDGET);
    }

    #[test]
    fn exit_cleanup_budget_per_step_floor_eliminates_cliffs() {
        let _guard = ProcessExitTestGuard::acquire();
        let cap2500 = std::time::Duration::from_millis(2500);
        let cap500 = std::time::Duration::from_millis(500);
        request_process_exit();

        let now = std::time::Instant::now();
        set_process_exit_at_for_test(now - std::time::Duration::from_secs(1));
        let early = exit_cleanup_budget(PROCESS_EXIT_BUDGET);
        assert!(
            early > std::time::Duration::from_secs(6)
                && early <= std::time::Duration::from_millis(6600),
            "at t=1.0s remaining > 2s must win, got {early:?}"
        );

        for elapsed_ms in [5950u64, 7450u64, 9000u64] {
            set_process_exit_at_for_test(now - std::time::Duration::from_millis(elapsed_ms));
            assert_eq!(
                exit_cleanup_budget(PROCESS_EXIT_BUDGET),
                EXIT_FALLBACK_CLEANUP,
                "t={elapsed_ms}ms must get 2s floor"
            );
            assert_eq!(
                exit_cleanup_budget(cap2500),
                EXIT_FALLBACK_CLEANUP,
                "t={elapsed_ms}ms with 2.5s cap must get 2s floor"
            );
            assert_eq!(
                exit_cleanup_budget(cap500),
                cap500,
                "t={elapsed_ms}ms with 500ms cap must not exceed cap"
            );
            if elapsed_ms >= 7450 {
                assert_eq!(
                    exit_remaining_reserved(cap2500, EXIT_MARKER_RESERVE),
                    std::time::Duration::ZERO,
                    "t={elapsed_ms}ms must leave reserved reader/loader/sweep budget at 0"
                );
            }
        }
    }

    /// Strip comments and `mod tests { … }` blocks (matching braces in code
    /// only, same lexing approach as `lease::tests::outside_store`), returning
    /// `(non_test_code, non_test_string_literals)`.
    fn non_test_code_and_strings(src: &str) -> std::result::Result<(String, Vec<String>), String> {
        #[derive(PartialEq)]
        enum K {
            Code,
            Str,
        }
        let b = src.as_bytes();
        let mut runs: Vec<(K, String)> = vec![(K::Code, String::new())];
        let push = |runs: &mut Vec<(K, String)>, k: K, t: &str| match runs.last_mut() {
            Some((lk, lt)) if *lk == k && k == K::Code => lt.push_str(t),
            _ => runs.push((k, t.to_string())),
        };
        let mut i = 0;
        while i < b.len() {
            let rest = &src[i..];
            if rest.starts_with("//") {
                let end = rest.find('\n').map_or(src.len(), |n| i + n);
                push(&mut runs, K::Code, " ");
                i = end;
            } else if rest.starts_with("/*") {
                let (mut depth, mut j) = (0usize, i);
                while j < b.len() {
                    if src[j..].starts_with("/*") {
                        depth += 1;
                        j += 2;
                    } else if src[j..].starts_with("*/") {
                        depth -= 1;
                        j += 2;
                        if depth == 0 {
                            break;
                        }
                    } else {
                        j += 1;
                    }
                }
                push(&mut runs, K::Code, " ");
                i = j;
            } else if rest.starts_with("r\"")
                || rest.starts_with("r#")
                || rest.starts_with("br\"")
                || rest.starts_with("br#")
            {
                let start = if rest.starts_with('b') { i + 2 } else { i + 1 };
                let hashes = src[start..].bytes().take_while(|&c| c == b'#').count();
                if b.get(start + hashes) != Some(&b'"') {
                    push(&mut runs, K::Code, &src[i..i + 1]);
                    i += 1;
                    continue;
                }
                let close = format!("\"{}", "#".repeat(hashes));
                let body = start + hashes + 1;
                let end = src[body..].find(&close).ok_or("unterminated raw string")? + body;
                push(&mut runs, K::Str, &src[body..end]);
                push(&mut runs, K::Code, " \"\" ");
                i = end + close.len();
            } else if b[i] == b'"' || rest.starts_with("b\"") {
                let mut j = if b[i] == b'b' { i + 2 } else { i + 1 };
                let body = j;
                while j < b.len() && b[j] != b'"' {
                    j += if b[j] == b'\\' { 2 } else { 1 };
                }
                push(&mut runs, K::Str, &src[body..j.min(b.len())]);
                push(&mut runs, K::Code, " \"\" ");
                i = (j + 1).min(b.len());
            } else if b[i] == b'\'' {
                let lit = if b.get(i + 1) == Some(&b'\\') {
                    src.get(i + 3..).and_then(|s| s.find('\'').map(|n| i + 3 + n + 1))
                } else {
                    let c = src[i + 1..].chars().next().map_or(0, char::len_utf8);
                    (b.get(i + 1 + c) == Some(&b'\'')).then_some(i + 2 + c)
                };
                match lit {
                    Some(end) => {
                        push(&mut runs, K::Code, " ' ' ");
                        i = end;
                    }
                    None => {
                        push(&mut runs, K::Code, "'");
                        i += 1;
                    }
                }
            } else {
                let c = rest.chars().next().unwrap();
                push(&mut runs, K::Code, &rest[..c.len_utf8()]);
                i += c.len_utf8();
            }
        }
        let mut out = String::new();
        let mut strings = Vec::new();
        let (mut cutting, mut depth) = (false, 0i64);
        for (k, t) in runs {
            if k == K::Str {
                if !cutting {
                    strings.push(t);
                }
                continue;
            }
            let mut code = t.as_str();
            loop {
                if !cutting {
                    match code.find("mod tests {") {
                        Some(at) => {
                            out.push_str(&code[..at]);
                            cutting = true;
                            depth = 1;
                            code = &code[at + "mod tests {".len()..];
                        }
                        None => {
                            out.push_str(code);
                            break;
                        }
                    }
                } else {
                    let mut end = None;
                    for (n, ch) in code.char_indices() {
                        match ch {
                            '{' => depth += 1,
                            '}' => {
                                depth -= 1;
                                if depth == 0 {
                                    end = Some(n + 1);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    match end {
                        Some(e) => {
                            cutting = false;
                            code = &code[e..];
                        }
                        None => break,
                    }
                }
            }
        }
        if cutting {
            return Err("unclosed `mod tests { … }` block".into());
        }
        Ok((out, strings))
    }

    fn contains_forbidden_sql_cancel(src: &str) -> std::result::Result<Option<&'static str>, String> {
        let (code, strings) = non_test_code_and_strings(src)?;
        let norm = |s: &str| {
            s.replace("\\\n", " ")
                .replace("\\n", " ")
                .replace("\\t", " ")
                .replace("\\r", " ")
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_ascii_lowercase()
        };
        for hay in std::iter::once(code.as_str()).chain(strings.iter().map(String::as_str)) {
            let n = norm(hay);
            if n.contains("kill query") {
                return Ok(Some("KILL QUERY"));
            }
            if n.contains("pg_cancel_backend") {
                return Ok(Some("pg_cancel_backend"));
            }
        }
        Ok(None)
    }

    /// Wajib 5 (reader-endpoint / load-balancer safety): never issue pooled SQL
    /// `KILL QUERY` or `pg_cancel_backend` from source readers. Behind a reader
    /// endpoint or LB (Aurora Reader Endpoint, ProxySQL, PgBouncer/HAProxy), a
    /// second pooled connection can land on a different backend replica and
    /// terminate an unrelated user's query. Postgres raw transfers use the
    /// wire-level `CancelRequest` packet on the backend's secret key; MySQL and
    /// fallback paths cancel via immediate TCP drop. Any future SQL Studio
    /// Cancel button (item 89) must add an explicit documented exception rather
    /// than weakening this guard.
    #[test]
    fn no_sql_kill_query_or_pg_cancel_backend_in_sources() {
        // Red controls: non-test SQL hits must trip the guard; comments and
        // `mod tests` must be ignored.
        assert_eq!(
            contains_forbidden_sql_cancel("fn f() { let _ = \"KILL QUERY 42\"; }").unwrap(),
            Some("KILL QUERY")
        );
        assert_eq!(
            contains_forbidden_sql_cancel("fn f() { let _ = \"SELECT pg_cancel_backend(1)\"; }").unwrap(),
            Some("pg_cancel_backend")
        );
        assert_eq!(
            contains_forbidden_sql_cancel(
                "// KILL QUERY and pg_cancel_backend in comments are allowed\n\
                 fn ok() {}\n\
                 mod tests { fn t() { let _ = \"KILL QUERY 1\"; let _ = \"pg_cancel_backend\"; } }"
            )
            .unwrap(),
            None
        );

        const FILES: &[(&str, &str)] = &[
            ("source/mysql.rs", include_str!("source/mysql.rs")),
            ("source/postgres.rs", include_str!("source/postgres.rs")),
        ];
        for (name, src) in FILES {
            let hit = contains_forbidden_sql_cancel(src)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(
                hit, None,
                "{name}: forbidden SQL cancel statement {hit:?} in non-test code \
                 (Wajib 5: unsafe behind reader endpoints / load balancers)"
            );
        }
    }
}
