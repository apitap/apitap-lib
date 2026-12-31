//! The `apitap._apitap` native module — a thin PyO3 shim over `apitap-core`.
//! The GIL is released for the whole transfer (`allow_threads`), so other Python
//! threads keep running while bytes move.

// Every `unsafe` operation states its own justification, even inside a
// function that is already unsafe to call — an unsafe fn's signature says
// what the CALLER must guarantee, not that its body may do anything.
#![deny(unsafe_op_in_unsafe_fn)]
#![recursion_limit = "256"]

mod capsule;

use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use std::ffi::CStr;
use tokio::runtime::Runtime;

pyo3::create_exception!(
    _apitap,
    LockedError,
    PyRuntimeError,
    "Another apitap run already holds this destination table.

A subclass of RuntimeError, so `except RuntimeError` keeps working — but a
scheduler that wants to back off can branch on THIS instead of matching the
message, which is the whole reason the engine keeps `locked` as its own error
variant. Raised at prepare, before a row moves: the destination is untouched."
);

/// The one place a core error becomes a Python one.
///
/// A function rather than five copies of the same `match`, because it WAS five
/// copies — and every one of them ended in a catch-all that flattened `Locked`
/// into a plain `RuntimeError`. That left callers matching on the message
/// prefix, which is exactly what keeping `Locked` a separate variant exists to
/// avoid. Adding a variant to `apitap_core::Error` now means editing one arm
/// here, not finding all five.
fn to_py(e: apitap_core::Error) -> PyErr {
    match e {
        apitap_core::Error::InvalidInput(m) => PyValueError::new_err(m),
        // Re-prefixed rather than passed bare: `Locked`'s Display is
        // "locked: {0}", and anything already matching that text keeps working.
        apitap_core::Error::Locked(m) => LockedError::new_err(format!("locked: {m}")),
        e => PyRuntimeError::new_err(e.to_string()),
    }
}

/// One shared multi-thread runtime for every call (building one per call would pay
/// thread-spawn latency each time).
///
/// The runtime is tagged with the PID that built it: after a `fork()` the
/// inherited runtime's worker threads do not exist in the child, so any
/// `spawn` there hangs forever — a `multiprocessing`/Celery-prefork child
/// deadlocks on its first task (review round 2 R2-10). A PID change rebuilds.
fn rt() -> std::sync::Arc<Runtime> {
    static RT: std::sync::Mutex<Option<(u32, std::sync::Arc<Runtime>)>> =
        std::sync::Mutex::new(None);
    let pid = std::process::id();
    {
        let g = RT.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((p, rt)) = &*g {
            if *p == pid {
                return rt.clone();
            }
        }
    }
    // Built OUTSIDE the lock. Building it spawns every worker thread, which
    // takes milliseconds; a fork() from another thread inside that window
    // gave the child a locked mutex whose owner does not exist there, and
    // its first apitap call blocked forever (P2). The lock now covers only
    // the check and the swap; a builder that lost a race leaks its runtime.
    // Size the shared runtime to the cgroup CPU quota when capped (instead of
    // spawning 16 worker threads inside a 0.5-core or 4-core container).
    let built = std::sync::Arc::new(match cpu_quota_cores() {
        Some(c) => {
            let w = (c.ceil() as usize).max(1);
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(w)
                .enable_all()
                .build()
                .expect("tokio runtime")
        }
        None => Runtime::new().expect("tokio runtime"),
    });
    let mut g = RT.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((p, rt)) = &*g {
        if *p == pid {
            std::mem::forget(built);
            return rt.clone();
        }
    }
    // The old runtime is leaked on purpose: its threads died with the fork,
    // and dropping it would try to join them.
    std::mem::forget(g.take());
    *g = Some((pid, built.clone()));
    built
}

/// Bulk transfers on a ≤1-core cgroup run on a single-threaded `current_thread`
/// runtime (zero cross-thread futex wakeups, zero work-stealing atomics, zero
/// multi-thread CFS quota throttling). Above 1 core (or uncapped), share `rt()`.
fn run_bulk<F, T>(fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    if let Some(c) = cpu_quota_cores() {
        if c <= 1.0 && apitap_core::runtime_workers_override().is_none() {
            return tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio current_thread runtime")
                .block_on(fut);
        }
    }
    rt().block_on(fut)
}

/// log_based's runtime is chosen by the quota, per the scale law
/// (design 2026-10-08 §5.2 — three regimes, one function):
///
/// - **A (≤ 1.0 core)**: `current_thread` on the calling thread. Measured
///   win at the half-core tier (RSS −10MB, wall neutral): the pipeline's
///   `Bytes` cells share refcounts, and on a multi-thread runtime the
///   drain/apply tasks land on different workers — the atomic ping-pong was
///   14.4% of samples with an 18% futex/syscall pool beside it. With at most
///   one core there is no CPU to parallelise anyway.
/// - **B (1.0–1.75)**: a fresh 2-worker multi-thread runtime — thread 1
///   scans/decodes/collapses, thread 2 renders/applies. L1b changed the
///   hand-off from one refcount per FRAME to one per 1 MiB window, which is
///   what makes the second thread worth its cross-core atomics (§5.2 note).
/// - **C (≥ 1.75)**: the slot fan-out runs N pipelines; the runtime gets
///   2 workers per pipeline (§5.6: N × 2) so each pipeline's drain/apply
///   overlap has real threads.
///
/// Bulk lanes keep the shared runtime: their parallel range pipes DO use
/// the cores.
fn run_cdc<F, T>(fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    // `APITAP_RUNTIME_WORKERS` overrides the quota-derived choice (the A/B
    // knob for re-testing regime B at the half-core tier after L1b changed
    // the hand-off refcount granularity); 1 = current_thread, as before.
    let workers = apitap_core::runtime_workers_override().or_else(|| match cpu_quota_cores() {
        Some(c) if c >= 1.75 => Some((c.round() as usize).saturating_mul(2).max(2)),
        Some(c) if c >= 1.0 => Some(2),
        Some(_) => None,
        None => std::thread::available_parallelism()
            .ok()
            .map(|n| n.get())
            .filter(|&n| n >= 2)
            .map(|n| n.clamp(2, 16)),
    });
    match workers {
        Some(1) | None => tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio current_thread runtime")
            .block_on(fut),
        Some(n) => tokio::runtime::Builder::new_multi_thread()
            .worker_threads(n)
            .enable_all()
            .build()
            .expect("tokio multi_thread runtime")
            .block_on(fut),
    }
}

/// cgroup v2 `cpu.max` ("<quota> <period>" or "max ..."), then v1. `None`
/// means unlimited/unknown — treated as small-tier (the conservative side:
/// current_thread never regressed wall anywhere we measured, multi-thread
/// is only provably better when a real >0.6-core quota exists).
fn cpu_quota_cores() -> Option<f64> {
    if let Ok(s) = std::fs::read_to_string("/sys/fs/cgroup/cpu.max") {
        let mut it = s.split_whitespace();
        if let (Some(q), Some(p)) = (it.next(), it.next()) {
            if q != "max" {
                if let (Ok(q), Ok(p)) = (q.parse::<f64>(), p.parse::<f64>()) {
                    if p > 0.0 {
                        return Some(q / p);
                    }
                }
            }
        }
    }
    let q = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us").ok()?;
    let p = std::fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us").ok()?;
    let (q, p) = (q.trim().parse::<f64>().ok()?, p.trim().parse::<f64>().ok()?);
    if q > 0.0 && p > 0.0 {
        Some(q / p)
    } else {
        None
    }
}

/// Returns `(rows, elapsed_ms, parallel)`; the Python wrapper turns it into a report.
/// `slots` accepts an int or "auto" (derive N from the cgroup CPU quota).
fn split_slots(
    slots: Option<pyo3::Bound<'_, pyo3::PyAny>>,
) -> pyo3::PyResult<(Option<usize>, bool)> {
    match slots {
        None => Ok((None, false)),
        Some(v) => {
            if let Ok(n) = v.extract::<usize>() {
                return Ok((Some(n), false));
            }
            if v.extract::<String>()
                .map(|s| s.eq_ignore_ascii_case("auto"))
                .unwrap_or(false)
            {
                return Ok((None, true));
            }
            Err(PyValueError::new_err("slots must be an int or \"auto\""))
        }
    }
}

#[pyfunction]
#[pyo3(signature = (src, dst, table, *, dest_table=None, parallel=None, cursor=None, chunk_bytes=None, durable=true, mode="replace", engine=None, order_by=None, on_cluster=None, partition_by=None, partition_by_per_table=None, order_by_per_table=None, changelog=false, slots=None))]
#[allow(clippy::too_many_arguments)]
fn transfer(
    py: Python<'_>,
    src: String,
    dst: String,
    table: String,
    dest_table: Option<String>,
    parallel: Option<usize>,
    cursor: Option<String>,
    chunk_bytes: Option<usize>,
    durable: bool,
    mode: &str,
    engine: Option<String>,
    order_by: Option<String>,
    on_cluster: Option<String>,
    partition_by: Option<String>,
    partition_by_per_table: Option<std::collections::HashMap<String, String>>,
    order_by_per_table: Option<std::collections::HashMap<String, String>>,
    changelog: bool,
    slots: Option<pyo3::Bound<'_, pyo3::PyAny>>,
) -> PyResult<(u64, u64, usize)> {
    apitap_core::check_env().map_err(to_py)?;
    let mode: apitap_core::Mode = mode
        .parse()
        .map_err(|e: apitap_core::Error| PyValueError::new_err(e.to_string()))?;
    let (slots, slots_auto) = split_slots(slots)?;
    let opts = apitap_core::TransferOptions {
        parallel,
        cursor,
        dest_table,
        chunk_bytes,
        durable,
        mode,
        engine,
        order_by,
        on_cluster,
        partition_by,
        partition_by_per_table: partition_by_per_table.unwrap_or_default(),
        order_by_per_table: order_by_per_table.unwrap_or_default(),
        changelog,
        slots,
        slots_auto,
        publish_empty: false,
        bq_cluster_by: None,
        known_pg_slots: Vec::new(),
        append_settle_secs: 0,
    };
    let cdc = matches!(opts.mode, apitap_core::Mode::LogBased);
    let out = py.detach(|| {
        if cdc {
            run_cdc(apitap_core::transfer(&src, &dst, &table, &opts))
        } else {
            run_bulk(apitap_core::transfer(&src, &dst, &table, &opts))
        }
    });
    match out {
        Ok(r) => Ok((r.rows, r.elapsed_ms, r.parallel)),
        Err(e) => Err(to_py(e)),
    }
}

/// Multi-table run. Exactly one of `tables`/`schema` is set (the Python wrapper
/// validates). Returns `(elapsed_ms, budget, [(table, rows, elapsed_ms, parallel,
/// error), …])` — per-table failures ride in the rows, not as an exception, so the
/// wrapper can report which tables landed.
#[pyfunction]
#[pyo3(signature = (src, dst, *, tables=None, schema=None, specs=None, parallel=None, cursor=None, chunk_bytes=None, durable=true, mode="replace", engine=None, order_by=None, on_cluster=None, partition_by=None, partition_by_per_table=None, order_by_per_table=None, changelog=false, slots=None))]
#[allow(clippy::too_many_arguments)]
#[allow(clippy::type_complexity)]
fn transfer_many(
    py: Python<'_>,
    src: String,
    dst: String,
    tables: Option<Vec<String>>,
    schema: Option<String>,
    specs: Option<Vec<(String, String)>>,
    parallel: Option<usize>,
    cursor: Option<String>,
    chunk_bytes: Option<usize>,
    durable: bool,
    mode: &str,
    engine: Option<String>,
    order_by: Option<String>,
    on_cluster: Option<String>,
    partition_by: Option<String>,
    partition_by_per_table: Option<std::collections::HashMap<String, String>>,
    order_by_per_table: Option<std::collections::HashMap<String, String>>,
    changelog: bool,
    slots: Option<pyo3::Bound<'_, pyo3::PyAny>>,
) -> PyResult<(u64, usize, Vec<(String, u64, u64, usize, Option<String>)>)> {
    apitap_core::check_env().map_err(to_py)?;
    let mode: apitap_core::Mode = mode
        .parse()
        .map_err(|e: apitap_core::Error| PyValueError::new_err(e.to_string()))?;
    // Per-table modes ({table: mode} on the Python side) parse up front so a
    // typo fails before anything moves.
    let parsed_specs: Option<Vec<(String, apitap_core::Mode)>> = match specs {
        None => None,
        Some(pairs) => Some(
            pairs
                .into_iter()
                .map(|(t, m)| match m.parse::<apitap_core::Mode>() {
                    Ok(m) => Ok((t, m)),
                    Err(e) => Err(PyValueError::new_err(format!("table {t:?}: {e}"))),
                })
                .collect::<PyResult<_>>()?,
        ),
    };
    let (slots, slots_auto) = split_slots(slots)?;
    let opts = apitap_core::TransferOptions {
        parallel,
        cursor,
        dest_table: None,
        chunk_bytes,
        durable,
        mode,
        engine,
        order_by,
        on_cluster,
        partition_by,
        partition_by_per_table: partition_by_per_table.unwrap_or_default(),
        order_by_per_table: order_by_per_table.unwrap_or_default(),
        changelog,
        slots,
        slots_auto,
        publish_empty: false,
        bq_cluster_by: None,
        known_pg_slots: Vec::new(),
        append_settle_secs: 0,
    };
    let cdc = matches!(opts.mode, apitap_core::Mode::LogBased);
    let out = py.detach(|| {
        let fut = async {
            if let Some(sp) = &parsed_specs {
                return apitap_core::transfer_tables(&src, &dst, sp, &opts).await;
            }
            match &tables {
                Some(ts) => apitap_core::transfer_many(&src, &dst, ts, &opts).await,
                None => apitap_core::transfer_schema(&src, &dst, schema.as_deref(), &opts).await,
            }
        };
        if cdc {
            run_cdc(fut)
        } else {
            run_bulk(fut)
        }
    });
    match out {
        Ok(r) => Ok((
            r.elapsed_ms,
            r.budget,
            r.tables
                .into_iter()
                .map(|t| (t.table, t.rows, t.elapsed_ms, t.parallel, t.error))
                .collect(),
        )),
        Err(e) => Err(to_py(e)),
    }
}

static STREAM_NAME: &CStr = c"arrow_array_stream";
static SCHEMA_NAME: &CStr = c"arrow_schema";

/// # Safety
/// CPython calls this once, GIL held, when a capsule from
/// `PgRead::__arrow_c_schema__` is collected; its pointer is the boxed
/// `ArrowSchema` handed to `PyCapsule_New`. A consumer that imported the
/// schema moved it out and left `release = None`, so only an unconsumed
/// schema is released here.
unsafe extern "C" fn schema_capsule_destructor(cap: *mut pyo3::ffi::PyObject) {
    // SAFETY: live capsule, GIL held, per the contract above.
    let p = unsafe { pyo3::ffi::PyCapsule_GetPointer(cap, SCHEMA_NAME.as_ptr()) };
    if p.is_null() {
        // SAFETY: GIL held.
        unsafe { pyo3::ffi::PyErr_Clear() };
        return;
    }
    let schema = p as *mut capsule::ArrowSchema;
    // SAFETY: the capsule owns this box and this runs once.
    unsafe {
        if let Some(rel) = (*schema).release {
            rel(schema);
        }
        drop(Box::from_raw(schema));
    }
}

/// # Safety
/// CPython calls this exactly once, with the GIL held, when the capsule this
/// module created is collected. `cap` is that capsule; its pointer is the
/// boxed `ArrowArrayStream` handed to `PyCapsule_New`, and nothing else holds
/// it by then.
unsafe extern "C" fn stream_capsule_destructor(cap: *mut pyo3::ffi::PyObject) {
    // SAFETY: `cap` is a live capsule and the GIL is held, per the contract
    // above. A name mismatch returns null and sets an error, which is not
    // ours to raise from a destructor — hence the clear.
    let p = unsafe { pyo3::ffi::PyCapsule_GetPointer(cap, STREAM_NAME.as_ptr()) };
    if p.is_null() {
        // SAFETY: GIL held.
        unsafe { pyo3::ffi::PyErr_Clear() };
        return;
    }
    let stream = p as *mut capsule::ArrowArrayStream;
    // SAFETY: the capsule owns this stream and this runs once, so nothing
    // else can be releasing it concurrently.
    unsafe {
        if let Some(rel) = (*stream).release {
            rel(stream);
        }
        drop(Box::from_raw(stream));
    }
}

/// The native read stream: hand it to any Arrow consumer via
/// `__arrow_c_stream__` (PyCapsule protocol). One-shot — the capsule owns
/// the stream after the first call.
#[pyclass]
struct PgRead {
    stream: Option<usize>, // *mut ArrowArrayStream, kept as usize for Send
    names: Vec<String>,
    /// How many pipes the read plan opened (0 for apitap.sql()).
    pipes: usize,
}

#[pymethods]
impl PgRead {
    /// How many pipes the read plan actually opened (after the memory clamp
    /// and the shared claim). 0 for `apitap.sql()`.
    #[getter]
    fn parallel(&self) -> usize {
        self.pipes
    }

    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__(
        &mut self,
        py: Python<'_>,
        requested_schema: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let _ = requested_schema;
        let ptr = self
            .stream
            .take()
            .ok_or_else(|| PyRuntimeError::new_err("read stream already consumed"))?
            as *mut capsule::ArrowArrayStream;
        unsafe {
            let cap = pyo3::ffi::PyCapsule_New(
                ptr as *mut std::ffi::c_void,
                STREAM_NAME.as_ptr(),
                Some(stream_capsule_destructor),
            );
            if cap.is_null() {
                return Err(PyErr::fetch(py));
            }
            Ok(pyo3::Bound::from_owned_ptr(py, cap).unbind())
        }
    }

    /// The stream's schema as an `arrow_schema` capsule, WITHOUT handing out
    /// the stream. DuckDB binds a PyCapsule object by its schema first: with
    /// no `__arrow_c_schema__` it opened the stream once for the schema alone
    /// and again for the scan, and the one-shot stream refused the scan
    /// ("read stream already consumed"). With it, DuckDB asks this, then
    /// opens the stream exactly once.
    fn __arrow_c_schema__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let stream = self
            .stream
            .ok_or_else(|| PyRuntimeError::new_err("read stream already consumed"))?
            as *mut capsule::ArrowArrayStream;
        let out = Box::into_raw(Box::new(capsule::ArrowSchema {
            format: std::ptr::null(),
            name: std::ptr::null(),
            metadata: std::ptr::null(),
            flags: 0,
            n_children: 0,
            children: std::ptr::null_mut(),
            dictionary: std::ptr::null_mut(),
            release: None,
            private_data: std::ptr::null_mut(),
        }));
        // SAFETY: `stream` is the live stream this object still owns (it is
        // only taken by `__arrow_c_stream__`), and `get_schema` writes a fresh,
        // independently released schema into `out` without touching the
        // stream's batches. `&self` under the GIL: nothing else uses it now.
        unsafe {
            let get = (*stream).get_schema.expect("get_schema");
            if get(stream, out) != 0 {
                drop(Box::from_raw(out));
                return Err(PyRuntimeError::new_err("read stream: schema export failed"));
            }
            let cap = pyo3::ffi::PyCapsule_New(
                out as *mut std::ffi::c_void,
                SCHEMA_NAME.as_ptr(),
                Some(schema_capsule_destructor),
            );
            if cap.is_null() {
                if let Some(rel) = (*out).release {
                    rel(out);
                }
                drop(Box::from_raw(out));
                return Err(PyErr::fetch(py));
            }
            Ok(pyo3::Bound::from_owned_ptr(py, cap).unbind())
        }
    }

    /// Column names, for repr/debug without consuming the stream.
    fn columns(&self) -> Vec<String> {
        self.names.clone()
    }
}

impl Drop for PgRead {
    fn drop(&mut self) {
        if let Some(p) = self.stream.take() {
            let stream = p as *mut capsule::ArrowArrayStream;
            unsafe {
                if let Some(rel) = (*stream).release {
                    rel(stream);
                }
                drop(Box::from_raw(stream));
            }
        }
    }
}

/// Start a parallel Arrow read; setup errors surface here as normal Python
/// exceptions, before any stream exists.
#[pyfunction]
#[pyo3(signature = (src, table=None, *, cursor=None, parallel=None, query=None, materialize=false, columns=None, push_where=None, where_sql=None, consumer_reserve=0))]
#[allow(clippy::too_many_arguments)]
fn read(
    py: Python<'_>,
    src: String,
    table: Option<String>,
    cursor: Option<String>,
    parallel: Option<usize>,
    query: Option<String>,
    materialize: bool,
    columns: Option<Vec<String>>,
    push_where: Option<String>,
    where_sql: Option<String>,
    consumer_reserve: u64,
) -> PyResult<PgRead> {
    apitap_core::check_env().map_err(to_py)?;
    let table = table.unwrap_or_default();
    let opts = apitap_core::ReadOptions {
        parallel,
        cursor,
        query,
        // to_polars()'s fast path: one giant batch per worker, no
        // mid-stream sealing, minimal FFI crossings.
        batch_bytes: materialize.then_some(usize::MAX >> 1),
        columns,
        push_where,
        where_sql,
        computed: Vec::new(),
        max_spans: None,
        gates: Vec::new(),
        key_range_hint: None,
        // What the Python consumer holds beside the read (to_parquet's
        // writer); the pipe count leaves it room.
        consumer_reserve,
        slow_start_first_file: false,
    };
    let handle = py
        .detach(|| rt().block_on(apitap_core::read_start(&src, &table, &opts)))
        .map_err(|e| match e {
            e => to_py(e),
        })?;
    let names = handle.schema.iter().map(|f| f.name.clone()).collect();
    let pipes = handle.pipes;
    let stream = capsule::new_stream(handle) as usize;
    Ok(PgRead {
        stream: Some(stream),
        names,
        pipes,
    })
}

/// apitap.sql(): a join + aggregate across databases, run in Rust; the
/// answer comes back as the same Arrow stream `read` returns.
#[pyfunction]
#[pyo3(signature = (query, sources))]
fn sql(
    py: Python<'_>,
    query: String,
    sources: std::collections::HashMap<String, String>,
) -> PyResult<PgRead> {
    apitap_core::check_env().map_err(to_py)?;
    let handle = py
        .detach(|| {
            // A chunk at a time when the answer is a stage table (past the
            // stage budget, on disk): a stream consumer (DuckDB, pyarrow's
            // reader, a parquet writer) never holds the whole answer.
            rt().block_on(apitap_core::sql_run_stream(&query, &sources))
        })
        .map_err(to_py)?;
    let names = handle.schema.iter().map(|f| f.name.clone()).collect();
    let stream = capsule::new_stream(handle) as usize;
    Ok(PgRead {
        stream: Some(stream),
        names,
        pipes: 0,
    })
}

/// apitap.sql(..., dest=...): the answer lands in `dst` as `table` through the
/// ordinary transfer. Returns (rows, elapsed_ms, parallel) like `transfer`.
#[pyfunction]
#[pyo3(signature = (query, sources, dst, table))]
fn sql_into(
    py: Python<'_>,
    query: String,
    sources: std::collections::HashMap<String, String>,
    dst: String,
    table: String,
) -> PyResult<(u64, u64, usize)> {
    apitap_core::check_env().map_err(to_py)?;
    let opts = apitap_core::TransferOptions {
        mode: apitap_core::Mode::Replace,
        ..Default::default()
    };
    let r = py
        .detach(|| rt().block_on(apitap_core::sql_run_into(&query, &sources, &dst, &table, &opts)))
        .map_err(to_py)?;
    Ok((r.rows, r.elapsed_ms, r.parallel))
}

/// `apitap.sql(..., dest=, mode="log_based")`: the incremental view, kept
/// by the source's change stream. Returns (rows, elapsed_ms, parallel).
#[pyfunction]
#[pyo3(signature = (query, sources, dst, table))]
fn sql_live(
    py: Python<'_>,
    query: String,
    sources: std::collections::HashMap<String, String>,
    dst: String,
    table: String,
) -> PyResult<(u64, u64, usize)> {
    apitap_core::check_env().map_err(to_py)?;
    let opts = apitap_core::TransferOptions {
        mode: apitap_core::Mode::Replace,
        ..Default::default()
    };
    let r = py
        .detach(|| rt().block_on(apitap_core::sql_run_live(&query, &sources, &dst, &table, &opts)))
        .map_err(to_py)?;
    Ok((r.rows, r.elapsed_ms, r.parallel))
}

/// Schema-only probe: (name, dtype-tag, nullable) per column, no workers
/// started. Tags: i16 i32 i64 f32 f64 bool date ts:utc ts:naive str text bin
/// decimal:<p>:<s> (`text` = read as a string from a non-text column) — the Python wrapper maps them onto polars dtypes for
/// the lazy plugin's up-front schema registration.
#[pyfunction]
fn read_schema(
    py: Python<'_>,
    src: String,
    table: String,
) -> PyResult<Vec<(String, String, bool)>> {
    apitap_core::check_env().map_err(to_py)?;
    let fields = py
        .detach(|| rt().block_on(apitap_core::read_schema(&src, &table)))
        .map_err(|e| match e {
            e => to_py(e),
        })?;
    Ok(fields
        .into_iter()
        .map(|f| {
            use apitap_core::ArrowKind as K;
            let tag = match f.kind {
                K::Int16 => "i16".to_string(),
                K::Int32 => "i32".to_string(),
                K::Int64 => "i64".to_string(),
                K::Float32 => "f32".to_string(),
                K::Float64 => "f64".to_string(),
                K::Bool => "bool".to_string(),
                K::Decimal { p, s } => format!("decimal:{p}:{s}"),
                K::Date32 => "date".to_string(),
                K::TimestampUtc => "ts:utc".to_string(),
                K::TimestampNaive => "ts:naive".to_string(),
                // `text`: a string the reader made out of a non-text column
                // (json, arrays, time, …) — polars String, never pushed down.
                K::Utf8 if f.rewritten => "text".to_string(),
                K::Utf8 => "str".to_string(),
                K::Binary => "bin".to_string(),
            };
            (f.name, tag, f.nullable)
        })
        .collect())
}

/// Ask a running transfer to stop at its next safe point.
///
/// A log_based run already handles SIGTERM for you — it chains to whatever
/// handler was there before, so `signal.signal(signal.SIGTERM, ...)` keeps
/// working and the drain still stops cleanly. This function is the door for
/// the cases that handler cannot reach: a host that installed a three-argument
/// (`SA_SIGINFO`) handler, a process that has SIGTERM set to `SIG_IGN`, or a
/// supervisor that decides to wind a job down for a reason of its own.
///
/// It is also the way to stop a transfer running on another thread:
///
/// ```python
/// t = threading.Thread(target=apitap.transfer, args=(src, dst), kwargs={...})
/// t.start()
/// ...
/// apitap.request_stop()   # the current window lands, then the run returns
/// ```
///
/// The current window finishes draining what it has, applies it, and advances
/// the watermark, rather than losing it to an abrupt exit.
///
/// Scope, because it is narrower than the name suggests: only a
/// `mode="log_based"` INCREMENTAL drain reads this. A bulk
/// replace/append/merge transfer does not, and neither does a CDC table's
/// first run, which is a bootstrap load — a bulk load publishes at the swap,
/// so neither has a point at which stopping early would leave anything worth
/// keeping. Calling it in those cases is harmless and does nothing.
///
/// Calling it when nothing is running is harmless too: a run that starts with
/// no other run in flight clears the flag first.
#[pyfunction]
fn request_stop() {
    apitap_core::shutdown::request();
}

/// The memory limit the engine sizes itself from, in bytes, or `None`.
#[pyfunction]
fn mem_limit_bytes() -> Option<u64> {
    apitap_core::mem_limit_bytes()
}

#[pymodule]
fn _apitap(m: &Bound<'_, PyModule>) -> PyResult<()> {
    apitap_core::tune_allocator();
    m.add_function(wrap_pyfunction!(request_stop, m)?)?;
    m.add_function(wrap_pyfunction!(mem_limit_bytes, m)?)?;
    m.add_function(wrap_pyfunction!(transfer, m)?)?;
    m.add_function(wrap_pyfunction!(transfer_many, m)?)?;
    m.add_function(wrap_pyfunction!(read, m)?)?;
    m.add_function(wrap_pyfunction!(sql, m)?)?;
    m.add_function(wrap_pyfunction!(sql_into, m)?)?;
    m.add_function(wrap_pyfunction!(sql_live, m)?)?;
    m.add_function(wrap_pyfunction!(read_schema, m)?)?;
    m.add_class::<PgRead>()?;
    m.add("LockedError", m.py().get_type::<LockedError>())?;
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
