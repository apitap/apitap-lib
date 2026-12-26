//! `apitap.read()` — parallel COPY-binary range scans decoded straight into
//! Arrow columnar batches, PULLED by the consumer (memory = the batches in
//! flight, never the table). The span machinery is the same one every bulk
//! route uses; the only new parts are the Arrow builders
//! ([`crate::wire::arrowcol`]) and this orchestration.

use crate::error::{Error, Result};
use crate::wire::arrowcol::{ArrowBatch, ArrowKind};

/// Tuning for [`read_start`]. Defaults are auto everywhere — the simple
/// call needs nothing but a URL and a table.
#[derive(Debug, Clone, Default)]
pub struct ReadOptions {
    /// Concurrent range pipes; `None` = auto (CPU heuristic capped by the
    /// cgroup memory budget). NOTE: batches from parallel pipes arrive in
    /// nondeterministic order — pass `Some(1)` for source order.
    pub parallel: Option<usize>,
    /// Numeric column to range-split on; `None` = the integer PK, else TID
    /// ranges, else a single stream.
    pub cursor: Option<String>,
    /// Raw SQL instead of a table (single stream; `table` ignored).
    pub query: Option<String>,
    /// Read ONLY these columns (source order preserved). `None` = all.
    /// The polars lazy plugin pushes its projection through here — a query
    /// that touches 2 of 15 columns then decodes 2 of 15 columns.
    pub columns: Option<Vec<String>>,
    /// Seal threshold override. `None` = auto from the cgroup budget;
    /// a huge value = the materialize fast path (each worker builds ONE
    /// giant batch — fewer FFI crossings, no consumer-side rechunk).
    pub batch_bytes: Option<usize>,
    /// SQL predicate ANDed into every span statement — the lazy plugin's
    /// FILTER pushdown. The server filters, so the wire and the decoders
    /// only carry survivors. Rendered by the trusted dialect-aware
    /// translator, never raw user text; the client-side filter still runs,
    /// so this is bandwidth, never correctness.
    pub push_where: Option<String>,
    /// The caller's own row predicate (`read(where=...)`), in the source's
    /// SQL. Unlike `push_where` it decides the result, so it is never dropped:
    /// it is parsed as exactly one expression in the source dialect, rendered
    /// back in canonical form and ANDed into every span statement. Text that
    /// is not one expression (`1=1) OR (1=1`, a second statement) is refused,
    /// because it would escape the span's own range and repeat rows.
    pub where_sql: Option<String>,
    /// Computed columns, Postgres only: (name, SQL expression yielding an
    /// `int8`). Each becomes a column of the read, selectable by name in
    /// `columns`. apitap.sql() ships an aggregate's argument this way, scaled
    /// to an exact integer, instead of the numeric columns it is made of.
    pub computed: Vec<(String, String)>,
    /// At most this many span statements (default: 6 per pipe, for skew).
    /// apitap.sql()'s key filter rides every statement, so it asks for one
    /// statement per pipe.
    pub max_spans: Option<usize>,
    /// Row gates the decoder applies (apitap.sql()'s join keys): a row
    /// whose gate column misses its set is dropped before its other columns
    /// decode. Column places are the read's. The consumer still checks every
    /// row, so a gate is work saved, never the answer; lanes that do not
    /// decode COPY binary ignore it.
    pub gates: Vec<std::sync::Arc<crate::wire::arrowcol::KeyGate>>,
    /// Bytes the CONSUMER holds beside the read whatever its pipe count
    /// (e.g. to_parquet's writer and its row-group buffer). The automatic
    /// pipe count and an explicit `parallel`'s memory clamp both leave this
    /// much of the limit to it. 0 = a consumer that holds one batch at a
    /// time (an Arrow/Polars stream).
    pub consumer_reserve: u64,
    /// Optional known integer bounds `(col, lo, hi)` on the split key (e.g.
    /// from `apitap.sql()`'s clamped join key range) so MySQL span planning
    /// splits `[lo..hi]` directly without re-running an unfiltered `MIN/MAX`
    /// or creating empty spans outside `[lo..hi]`.
    pub key_range_hint: Option<(String, i64, i64)>,
    /// When `true` (plain unaggregated/unordered `LIMIT N` previews), Iceberg scans
    /// finish file 0 before launching `buffer_unordered(pipes)` on the remaining files.
    /// Defaults to `false` so joins, aggregations, and top-K scans launch all pipes at `t = 0`.
    pub slow_start_first_file: bool,
    /// Optional execution deadline enforced on the source database (B225):
    /// Postgres sets transaction-local `statement_timeout`, MySQL sets session
    /// `max_execution_time` on a dedicated connection, MariaDB sets session
    /// `max_statement_time` on a dedicated connection — always keeping any shorter
    /// customer-configured database/role timeout intact. `None` for bulk transfers,
    /// CDC, and Resync.
    pub source_deadline: Option<std::time::Instant>,
}

/// Construct a clear timeout error for SQL Studio source-side or engine-side deadlines (B225).
pub(crate) fn sql_timeout_error(detail: &str) -> Error {
    Error::Transfer(format!("sql: query timed out ({detail})"))
}

/// Remaining milliseconds until `deadline`, or a timeout error if already expired.
pub(crate) fn remaining_timeout_ms(deadline: std::time::Instant) -> Result<u64> {
    let rem = deadline.saturating_duration_since(std::time::Instant::now());
    if rem.is_zero() {
        return Err(sql_timeout_error("exceeded execution time limit before reading from source"));
    }
    Ok(u64::try_from(rem.as_millis())
        .unwrap_or(u64::MAX)
        .clamp(1, i32::MAX as u64))
}

/// True when a raw source database error string indicates Postgres `statement_timeout`,
/// MySQL `max_execution_time` (3024), or MariaDB `max_statement_time` (1969).
pub(crate) fn is_source_timeout_message(msg: &str) -> bool {
    let low = msg.to_ascii_lowercase();
    low.contains("canceling statement due to statement timeout")
        || low.contains("57014")
        || low.contains("maximum statement execution time exceeded")
        || low.contains("max_statement_time exceeded")
        || (low.contains("query execution was interrupted")
            && (low.contains("3024") || low.contains("1969") || low.contains("time")))
}

/// Normalize a raw source database timeout error into a clear `sql: query timed out`
/// error when a `source_deadline` was active on the read (B225).
pub(crate) fn map_source_timeout_err(e: Error, deadline: Option<std::time::Instant>) -> Error {
    if let Some(dl) = deadline {
        let msg = e.to_string();
        if is_source_timeout_message(&msg) {
            let now = std::time::Instant::now();
            if now + std::time::Duration::from_millis(250) < dl {
                return sql_timeout_error(
                    "stopped by source database statement timeout limit",
                );
            }
            return sql_timeout_error(
                "stopped on source database after exceeding execution time limit",
            );
        }
    }
    e
}

/// One column of the result schema.
#[derive(Debug, Clone)]
pub struct ArrowField {
    pub name: String,
    pub kind: ArrowKind,
    pub nullable: bool,
    /// Read as TEXT although the source column is not text (json, arrays,
    /// enums, time, unconstrained numeric, …): a predicate on it compares
    /// the server's native value, not the string the reader sees, so the
    /// lazy pushdown must not cross the wire with it (MASTER M-46).
    pub rewritten: bool,
    /// Text whose compares ignore trailing spaces, as the server's do:
    /// fixed-width (Postgres `bpchar`, MySQL `CHAR`) or under a MySQL PAD
    /// SPACE collation (all but the 0900 and `nopad` ones). Postgres VARCHAR
    /// and TEXT keep them.
    pub padded: bool,
    /// Text under a case-insensitive collation (MySQL `_ci`): its compares
    /// fold case, as the server's do.
    pub ci: bool,
    /// And accent-insensitive (every MySQL `_ci` but `_as_ci`): `'é' = 'e'`.
    pub ai: bool,
    /// Text whose source orders it otherwise than by its bytes: the
    /// collation, as a refusal names it (a MySQL collation but `_bin`/
    /// `binary`; a Postgres locale but C/POSIX/C.UTF-8, set by apitap.sql()'s
    /// probe). apitap.sql() checks an ORDER BY on it (`sql::order`).
    pub locale: Option<String>,
    /// NULL sorts lowest at the column's source (MySQL: first ascending,
    /// last descending), not highest (Postgres): an ORDER BY on it without
    /// NULLS FIRST/LAST places NULLs as its source does (W1 round P).
    pub nulls_low: bool,
    /// apitap.sql(): the source server a stage table's text column was read
    /// from unchanged (a pass-through of a source column, not computed), so
    /// an ORDER BY on it can ask that server how its collation orders a pair
    /// (`sql::order::verify`). `None` for a source table's own columns.
    pub origin: Option<String>,
    /// apitap.sql() (p20): how this column's values compare as the text (or
    /// number) apitap holds them in, against how the source compares them
    /// (`TypeOrder`). Text proper is `Collated`; a type read as its text
    /// form (an enum, inet, interval, json, …) is only as good as its class,
    /// and a use it cannot carry is refused by name before any read.
    pub tord: TypeOrder,
}

/// How a column's values compare in apitap.sql() against how its source
/// compares them (p20, QA type sweep): an ALLOWLIST keyed on how the value
/// arrives; anything not listed is `Opaque`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TClass {
    /// Text proper (text, varchar, char, name, citext; MySQL's text types),
    /// or a native Arrow kind: compared as today (collation path).
    #[default]
    Collated,
    /// The text form's byte order is the type's own, and the source has
    /// MIN/MAX for it (Postgres `time`).
    ByteMinMax,
    /// The text form's byte order is the type's own, but the source has no
    /// MIN/MAX for it (uuid, macaddr, bit, varbit).
    Byte,
    /// An enum: equal labels are equal values, and a label literal is the
    /// value itself (`= 'active'`); its order is the declaration's, not the
    /// label's.
    Enum,
    /// One text form per value (equality and grouping exact), not ordered
    /// as the value (inet, cidr, oid, pg_lsn, "char", arrays of those
    /// element types, a MySQL SET or TIME).
    EqOnly,
    /// An unconstrained Postgres numeric or a MySQL DECIMAL past 38 digits
    /// read as decimal text: compared and grouped as a decimal
    /// (`sql::dec`), shown as the source wrote it.
    Decimal,
    /// Neither (interval, json/jsonb, money, timetz, ranges, composite,
    /// tsvector, xml, geometric, anything unknown): projection only.
    Opaque,
}

/// [`TClass`] with the source type a refusal names.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TypeOrder {
    pub class: TClass,
    pub ty: Option<std::sync::Arc<str>>,
}

impl TypeOrder {
    pub fn new(class: TClass, ty: &str) -> TypeOrder {
        TypeOrder { class, ty: Some(ty.into()) }
    }
    /// ORDER BY, top-N, an engine-evaluated `<`/`>`/BETWEEN.
    pub fn order_ok(&self) -> bool {
        matches!(self.class, TClass::Collated | TClass::ByteMinMax | TClass::Byte | TClass::Decimal)
    }
    /// MIN/MAX: ordered, and the source has the aggregate.
    pub fn minmax_ok(&self) -> bool {
        matches!(self.class, TClass::Collated | TClass::ByteMinMax | TClass::Decimal)
    }
    /// GROUP BY, DISTINCT, COUNT(DISTINCT), a join key.
    pub fn eq_ok(&self) -> bool {
        !matches!(self.class, TClass::Opaque)
    }
    /// `=` / `<>` / IN against a string literal evaluated by apitap: the
    /// literal must be the value's own text form.
    pub fn literal_eq_ok(&self) -> bool {
        matches!(self.class, TClass::Collated | TClass::Enum | TClass::Decimal)
    }
}

/// The class of a column apitap holds as Utf8, from its source type
/// (`udt`, a Postgres domain already resolved to its base) and the
/// Postgres type kind (`typtype`: 'e' enum, 'r'/'m' ranges, 'c'
/// composite) and category ('A' array). Non-Utf8 columns are native.
pub fn text_class(mysql: bool, udt: &str, typtype: &str, category: &str) -> TClass {
    let u = udt.to_ascii_lowercase();
    if mysql {
        return match u.as_str() {
            "char" | "varchar" | "text" | "tinytext" | "mediumtext" | "longtext" => TClass::Collated,
            "enum" => TClass::Enum,
            "set" | "time" => TClass::EqOnly,
            "decimal" | "newdecimal" => TClass::Decimal,
            _ => TClass::Opaque,
        };
    }
    if typtype == "e" {
        return TClass::Enum;
    }
    if category == "A" {
        // An array of a type whose text form is one per value: equal
        // arrays are equal texts. Order is element-wise: not the text's.
        return match u.as_str() {
            "_text" | "_varchar" | "_name" | "_int2" | "_int4" | "_int8" | "_uuid" | "_bool" | "_date" | "_oid" => TClass::EqOnly,
            _ => TClass::Opaque,
        };
    }
    match u.as_str() {
        "text" | "varchar" | "bpchar" | "name" | "citext" => TClass::Collated,
        "time" => TClass::ByteMinMax,
        "uuid" | "macaddr" | "macaddr8" | "bit" | "varbit" => TClass::Byte,
        "inet" | "cidr" | "oid" | "pg_lsn" | "char" => TClass::EqOnly,
        "numeric" => TClass::Decimal,
        _ => TClass::Opaque,
    }
}

/// The running read: a schema and a pull side. `next_batch` blocks the
/// calling (Python) thread until a batch, an error, or end-of-stream.
pub struct ReadHandle {
    pub schema: Vec<ArrowField>,
    /// The pipes the plan actually opened (span statements / workers): the
    /// count after the memory clamp and the shared claim, not the ask. A
    /// consumer can read it to know whether a fan-out happened at all.
    pub pipes: usize,
    rx: tokio::sync::mpsc::Receiver<Result<ArrowBatch>>,
    supervisor: tokio::task::JoinHandle<()>,
    completed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// The read's byte gate ([`BatchTx`]) and the units of the batch the
    /// consumer holds now: released when it asks for the next one.
    gate: Option<(std::sync::Arc<tokio::sync::Semaphore>, u32)>,
    held: u32,
    /// The read's claim on the pipes the open reads planned (given back
    /// when the handle drops).
    _planned: Option<crate::read_impl::ReadPlanned>,
    /// Optional buffer-recycling pool shared with workers' `BatchBuilder`s so
    /// consumed `ArrowBatch` `Vec`s return warm instead of triggering `mmap` /
    /// `clear_page_erms` zero-page faults on every batch in 256 MiB cages.
    recycle: Option<(std::sync::Arc<std::sync::Mutex<Vec<ArrowBatch>>>, usize)>,
}

/// The sending end of a read: a sealed batch takes its bytes from the read's
/// gate before it is queued, and gives them back when the consumer asks for
/// the batch after it (the fold has consumed it by then). The gate holds
/// what the read's pipes reserved for their batches, so sealed, queued and
/// in-hand batches stay inside it whatever the batch count; one batch larger
/// than the whole gate passes alone.
#[derive(Clone)]
pub(crate) struct BatchTx {
    tx: tokio::sync::mpsc::Sender<Result<ArrowBatch>>,
    gate: Option<(std::sync::Arc<tokio::sync::Semaphore>, u32)>,
}

/// A batch's bytes in gate units (KiB, rounded up), at most the whole gate.
fn gate_units(b: &ArrowBatch, cap: u32) -> u32 {
    u32::try_from(b.bytes().div_ceil(1024)).unwrap_or(u32::MAX).min(cap)
}

impl BatchTx {
    /// A gate of `bytes` (None: ungated, the count-bounded channel alone).
    pub(crate) fn new(tx: tokio::sync::mpsc::Sender<Result<ArrowBatch>>, bytes: Option<u64>) -> Self {
        let gate = bytes.map(|b| {
            let cap = u32::try_from(b.div_ceil(1024)).unwrap_or(u32::MAX >> 4).max(1);
            (std::sync::Arc::new(tokio::sync::Semaphore::new(cap as usize)), cap)
        });
        Self { tx, gate }
    }

    pub(crate) fn gate(&self) -> Option<(std::sync::Arc<tokio::sync::Semaphore>, u32)> {
        self.gate.clone()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    pub(crate) async fn send(&self, item: Result<ArrowBatch>) -> std::result::Result<(), ()> {
        if let (Ok(b), Some((g, cap))) = (&item, &self.gate) {
            g.acquire_many(gate_units(b, *cap)).await.map_err(|_| ())?.forget();
        }
        self.tx.send(item).await.map_err(|_| ())
    }
}

impl ReadHandle {
    pub(crate) fn new(
        schema: Vec<ArrowField>,
        rx: tokio::sync::mpsc::Receiver<Result<ArrowBatch>>,
        supervisor: tokio::task::JoinHandle<()>,
        completed: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            schema,
            pipes: 0,
            rx,
            supervisor,
            completed,
            gate: None,
            held: 0,
            _planned: None,
            recycle: None,
        }
    }

    pub(crate) fn with_recycle(
        mut self,
        pool: std::sync::Arc<std::sync::Mutex<Vec<ArrowBatch>>>,
        max_keep: usize,
    ) -> Self {
        self.recycle = Some((pool, max_keep));
        self
    }

    /// Return a consumed `ArrowBatch`'s column `Vec` allocations to the read's
    /// warm recycle pool (bounded to `max_keep` batches so peak RSS stays flat).
    pub(crate) fn recycle(&self, batch: ArrowBatch) {
        if let Some((pool, max_keep)) = &self.recycle {
            let max_bytes = if crate::pipeline::mem_limit_bytes().is_some_and(|m| m <= (384 << 20)) {
                2 << 20
            } else {
                8 << 20
            };
            if batch.bytes() <= max_bytes {
                if let Ok(mut g) = pool.lock() {
                    if g.len() < *max_keep {
                        g.push(batch);
                    }
                }
            }
        }
    }

    /// The handle of a read that opened `n` pipes.
    pub(crate) fn with_pipes(mut self, n: usize) -> Self {
        self.pipes = n;
        self
    }

    /// The handle of a read whose pipes are claimed in the read plan.
    pub(crate) fn with_planned(mut self, p: Option<crate::read_impl::ReadPlanned>) -> Self {
        self._planned = p;
        self
    }

    /// The handle of a gated read ([`BatchTx::gate`]).
    pub(crate) fn with_gate(mut self, gate: Option<(std::sync::Arc<tokio::sync::Semaphore>, u32)>) -> Self {
        self.gate = gate;
        self
    }

    /// The batch in hand is consumed: its bytes go back to the gate, and
    /// `next` (the one handed out now) takes its place.
    fn settle(&mut self, next: Option<&ArrowBatch>) {
        if let Some((g, cap)) = &self.gate {
            if self.held > 0 {
                g.add_permits(self.held as usize);
            }
            self.held = next.map_or(0, |b| gate_units(b, *cap));
        }
    }

    /// Blocking pull (called from an arbitrary consumer thread, GIL
    /// released). `Ok(None)` = clean end of stream.
    pub fn next_batch(&mut self) -> Result<Option<ArrowBatch>> {
        // NOT `rx.blocking_recv()`: tokio refuses to block from inside a
        // runtime context, and consumers like deltalake/datafusion pull from
        // one — the panic (pre-1.81) or abort would kill the process (review
        // round 2 R2-10). `futures::executor::block_on` polls from any
        // thread; the producer side keeps running on the runtime's workers.
        self.settle(None);
        match futures::executor::block_on(self.rx.recv()) {
            Some(Ok(b)) => {
                self.settle(Some(&b));
                Ok(Some(b))
            }
            Some(Err(e)) => {
                self.supervisor.abort();
                Err(e)
            }
            None => {
                if self.completed.load(std::sync::atomic::Ordering::Acquire) {
                    Ok(None)
                } else {
                    Err(Error::Transfer(
                        "read: stream ended before the scan completed".into(),
                    ))
                }
            }
        }
    }

    /// Async pull, for consumers already on the runtime (apitap.sql()).
    pub(crate) async fn recv(&mut self) -> Result<Option<ArrowBatch>> {
        self.settle(None);
        match self.rx.recv().await {
            Some(Ok(b)) => {
                self.settle(Some(&b));
                Ok(Some(b))
            }
            Some(Err(e)) => {
                self.supervisor.abort();
                Err(e)
            }
            None => {
                if self.completed.load(std::sync::atomic::Ordering::Acquire) {
                    Ok(None)
                } else {
                    Err(Error::Transfer(
                        "read: stream ended before the scan completed".into(),
                    ))
                }
            }
        }
    }

    /// Non-blocking pull: `None` = nothing ready yet, `Some(None)` = clean end.
    pub(crate) fn try_recv(&mut self) -> Result<Option<Option<ArrowBatch>>> {
        use tokio::sync::mpsc::error::TryRecvError;
        // Asking again means the batch in hand is consumed, whether or not
        // the next one is ready: holding its bytes past here could leave
        // the producers waiting on the gate behind an empty channel.
        self.settle(None);
        match self.rx.try_recv() {
            Ok(Ok(b)) => {
                self.settle(Some(&b));
                Ok(Some(Some(b)))
            }
            Ok(Err(e)) => {
                self.supervisor.abort();
                Err(e)
            }
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => {
                if self.completed.load(std::sync::atomic::Ordering::Acquire) {
                    Ok(Some(None))
                } else {
                    Err(Error::Transfer("read: stream ended before the scan completed".into()))
                }
            }
        }
    }

    /// A finished result as a stream: the batches are already here, so the
    /// supervisor has nothing to watch. Must be called on the runtime.
    pub fn ready(schema: Vec<ArrowField>, batches: Vec<ArrowBatch>) -> Self {
        let (tx, rx) = tokio::sync::mpsc::channel(batches.len().max(1));
        for b in batches {
            tx.try_send(Ok(b)).expect("channel sized to the batches");
        }
        let completed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        Self {
            schema,
            pipes: 0,
            rx,
            supervisor: tokio::spawn(async {}),
            completed,
            gate: None,
            held: 0,
            _planned: None,
            recycle: None,
        }
    }

    /// Consumer went away: stop the producers.
    pub fn cancel(&mut self) {
        self.supervisor.abort();
        self.rx.close();
    }
}

impl Drop for ReadHandle {
    fn drop(&mut self) {
        self.supervisor.abort();
    }
}

/// Probe, plan spans, spawn the scan and return the pull handle. Setup
/// errors (bad URL, missing table, unsupported types) surface HERE, before
/// any stream object exists on the Python side.
/// Schema-only probe (no workers started): the fields `read_start` would
/// emit for this table. The polars lazy plugin registers this up front and
/// starts the real read later with the query's projection pushed down.
pub async fn read_schema(src_url: &str, table: &str) -> Result<Vec<ArrowField>> {
    if crate::sql::mem::is_mem(src_url) {
        return crate::sql::mem::schema(src_url, table);
    }
    crate::read_impl::schema(src_url, table).await
}

pub async fn read_start(src_url: &str, table: &str, opts: &ReadOptions) -> Result<ReadHandle> {
    if crate::sql::mem::is_mem(src_url) {
        return crate::sql::mem::start(src_url, table, opts);
    }
    crate::read_impl::start(src_url, table, opts).await
}

#[cfg(test)]
mod gate_tests {
    use super::{BatchTx, ReadHandle};
    use crate::wire::arrowcol::{ArrowBatch, FinishedCol};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    fn batch(kib: usize) -> ArrowBatch {
        ArrowBatch { rows: kib * 128, cols: vec![FinishedCol::I64 { validity: None, data: vec![0; kib * 128] }], pre_gids: None }
    }

    /// The gate holds sealed, queued and in-hand batches to its bytes, not to
    /// the channel's count; a batch past the whole gate passes alone; the
    /// consumer's batch is given back when it asks for the next.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_gate_bounds_the_bytes_a_read_holds() {
        let (tx, rx) = tokio::sync::mpsc::channel(64);
        let tx = BatchTx::new(tx, Some(100 << 10));
        let gate = tx.gate();
        let sent = Arc::new(AtomicUsize::new(0));
        let (s2, t2) = (sent.clone(), tx.clone());
        let producer = tokio::spawn(async move {
            for kib in [40, 40, 40, 300, 10] {
                t2.send(Ok(batch(kib))).await.unwrap();
                s2.fetch_add(1, Ordering::SeqCst);
            }
        });
        drop(tx);
        let mut h = ReadHandle::new(Vec::new(), rx, tokio::spawn(async {}), Arc::new(AtomicBool::new(true))).with_gate(gate);
        // What the producer has sent, once it reached `want` (polled with a
        // 10 s bound, not a fixed sleep: on a loaded box the producer task
        // may not run within 100 ms, and the test failed on the timing, not
        // on the gate — round P p12 build). The "still waits" checks below
        // stay a settle-then-look: a gate that leaked would show there.
        async fn reach(sent: &AtomicUsize, want: usize) -> usize {
            let t0 = std::time::Instant::now();
            while sent.load(Ordering::SeqCst) < want && t0.elapsed() < std::time::Duration::from_secs(10) {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            sent.load(Ordering::SeqCst)
        }
        // 40 + 40 fit in 100 KiB; the third waits although the channel has room.
        assert_eq!(reach(&sent, 2).await, 2);
        assert_eq!(h.recv().await.unwrap().unwrap().rows, 40 * 128);
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        // In hand (40) + queued (40) still fill the gate: the third waits on.
        assert_eq!(sent.load(Ordering::SeqCst), 2);
        h.recv().await.unwrap().unwrap();
        assert_eq!(reach(&sent, 3).await, 3, "the first batch was given back");
        // The oversized batch waits until the gate is whole, then passes alone.
        h.recv().await.unwrap().unwrap();
        let big = h.recv().await.unwrap().unwrap();
        assert_eq!(big.rows, 300 * 128);
        assert_eq!(h.recv().await.unwrap().unwrap().rows, 10 * 128);
        producer.await.unwrap();
        assert!(h.recv().await.unwrap().is_none());
    }
}

#[cfg(test)]
mod type_order_tests {
    use super::{text_class, TClass};

    /// p20 (QA type sweep): the allowlist, keyed on how a value arrives.
    /// Anything not listed is Opaque; arrays only of one-spelling element
    /// types are EqOnly; an enum (also past a domain) is Enum.
    #[test]
    fn the_classification_is_an_allowlist() {
        let pg = |u: &str| text_class(false, u, "b", "");
        for u in ["text", "varchar", "bpchar", "name", "citext"] {
            assert_eq!(pg(u), TClass::Collated, "{u}");
        }
        assert_eq!(pg("time"), TClass::ByteMinMax);
        for u in ["uuid", "macaddr", "bit", "varbit"] {
            assert_eq!(pg(u), TClass::Byte, "{u}");
        }
        for u in ["inet", "cidr", "oid", "pg_lsn", "char"] {
            assert_eq!(pg(u), TClass::EqOnly, "{u}");
        }
        assert_eq!(pg("numeric"), TClass::Decimal);
        for u in ["interval", "jsonb", "json", "money", "timetz", "tsvector", "xml", "point", "some_new_type"] {
            assert_eq!(pg(u), TClass::Opaque, "{u}");
        }
        assert_eq!(text_class(false, "qa_pr_enum", "e", "E"), TClass::Enum);
        assert_eq!(text_class(false, "int4range", "r", "R"), TClass::Opaque);
        assert_eq!(text_class(false, "qa_ty_comp", "c", "C"), TClass::Opaque);
        assert_eq!(text_class(false, "_text", "b", "A"), TClass::EqOnly);
        assert_eq!(text_class(false, "_int4", "b", "A"), TClass::EqOnly);
        assert_eq!(text_class(false, "_numeric", "b", "A"), TClass::Opaque, "1.0 and 1.00 in an array");
        let my = |u: &str| text_class(true, u, "", "");
        for u in ["varchar", "char", "text", "longtext"] {
            assert_eq!(my(u), TClass::Collated, "{u}");
        }
        assert_eq!(my("enum"), TClass::Enum);
        assert_eq!(my("set"), TClass::EqOnly);
        assert_eq!(my("time"), TClass::EqOnly, "a signed duration: -01:00 and 100:00 do not order as text");
        assert_eq!(my("json"), TClass::Opaque);
        assert_eq!(my("decimal"), TClass::Decimal);
        assert_eq!(my("geometry"), TClass::Opaque);
    }
}
