# Contributing to ApiTap — Engineering & AI Agent Playbook

This document is the canonical operating manual for human contributors and AI coding agents working on `apitap-lib`. Every design invariant, profiling method, test rule, and benchmark gate below was forged from production incidents and multi-round performance campaigns. Follow it end-to-end from planning through PR merge.

---

## 1. Product Identity & Non-Negotiable Architecture Rules

1. **Small footprint, big data, fast (`0.5 vCPU / 256 MB`).**
   - ApiTap's primary headline contract is high throughput and bit-exact correctness inside a strict Linux container cage: `--cpus=0.5 --memory=256m --memory-swap=256m` (zero swap escape).
   - Headline claims and speed targets are evaluated on **wide 15-column OLTP tables** (mixed integers, floats, decimals, dates, timestamps, short/medium/long strings, JSON, and large text). Narrow 3-column or 5-column tables are diagnostic only and never replace a 15-column proof.
2. **ApiTap IS the engine.**
   - All data movement, wire-protocol framing, binary transcoding, Parquet/RowBinary encoding, parallelism (pipes, lanes, multi-table fan-out, replication slots), and cgroup memory budgeting live in **Rust (`crates/apitap-core`)**.
   - `py-apitap` stays a thin PyO3 ABI3 wrapper. Never move concurrency, batching, or engine logic into Python.
   - The source database only scans and streams rows (no `GROUP BY` / expression pushdown tricks, and no offloading row movement to uncaged server-side pull-apply helpers).
   - The public Python API remains one call: `apitap.transfer(...)`, `apitap.read(...)`, `apitap.sql(...)`.
3. **100% safe Rust & strict dependency discipline.**
   - `crates/apitap-core/src/lib.rs` enforces `#![deny(unsafe_op_in_unsafe_fn)]`. Do **not** introduce new `unsafe` code in the engine.
   - Do **not** add new Cargo dependencies or upgrade major crate versions (e.g., `parquet`, `arrow`, `sqlx`) without explicit maintainer approval and measured A/B wins.
   - Note `[patch.crates-io] sqlx-core = { path = "vendor/sqlx-core" }` in `Cargo.toml`: `sqlx-core` is intentionally vendored with a 512 KiB socket buffer instead of the 8 KiB default.
4. **Data-integrity & format compatibility contracts.**
   - **Default Parquet encoding on every lane:** adaptive dictionary (`RLE_DICTIONARY`) + `PLAIN` + standard `SNAPPY`.
     - `DELTA_BINARY_PACKED` (`int_encoding=delta`) is opt-in on `iceberg://` only (Spark with Iceberg < 1.10 rejects delta-encoded integer pages).
     - Iceberg-spec minimum-width decimals (`INT32` / `INT64` / minimum `FIXED`) apply to `iceberg://` only; `s3://`, `gs://`, BigQuery Parquet, and `to_parquet` keep `FIXED_LEN_BYTE_ARRAY(16)`.
   - **`mode="merge"` boundary semantics:** Always keep `>=` on the cursor predicate so boundary ties are never skipped; idle merges reach zero via stored tie signatures, not by switching to `>`.
   - **Loud refusals over silent corruption:** Refuse before publishing partial state when encountering corrupt or unrepresentable data — e.g., MySQL zero/partial dates (`0000-00-00`), Postgres `infinity` dates/timestamps on destinations without infinity, mid-CDC numeric type-class drift (`int8 -> float8`), purged WAL/binlogs, missing `PRIMARY KEY` in `log_based`, or `NULL` values targeting `REQUIRED` columns.

---

## 2. Repository & Crate Map

| Area | Path | Responsibility |
|---|---|---|
| Workspace & release profile | `Cargo.toml` | Rust edition 2021, MSRV `1.94`, `lto = "thin"`, `codegen-units = 1`, vendored `sqlx-core` |
| Transfer driver & planner | `crates/apitap-core/src/driver.rs`, `pipeline/mod.rs`, `plan.rs` | Route lifecycle, cgroup CPU/RAM detection, pipe/row-group sizing (`fit`) |
| Safety guards & leases | `crates/apitap-core/src/guard.rs`, `lease.rs` | Single-writer table claims, lease TTLs, atomic watermarks |
| Sources & sinks | `crates/apitap-core/src/source/`, `sink/` | Postgres, MySQL/MariaDB, ClickHouse, BigQuery, S3, GCS, Iceberg REST, Sheets, GitHub |
| Direct wire & Parquet encoders | `crates/apitap-core/src/wire/` | `pqfast.rs` (direct Parquet pages, `FastSnappy`, `ByteDict`, `PrimCol*`), `bqparquet.rs` (`ParquetEncoder`), `mywire.rs`, `mybinlog.rs`, `walsender.rs`, `pgcopy.rs`, `pgoutput.rs`, `arrowcol.rs` |
| Batch CDC (`mode="log_based"`) | `crates/apitap-core/src/logbased/` | `run.rs`, `myrun.rs`, `pgsnap.rs` (O(1)-RAM streaming PK anti-diff), `mysnap.rs` (consistent-snapshot catch-up), `dest_ch.rs`, `dest_ice.rs`, `dest_bq.rs`, `window.rs` |
| Cross-DB SQL & Arrow read | `crates/apitap-core/src/sql.rs`, `read.rs` | Direct-wire `apitap.sql()` and streaming Arrow/Polars `apitap.read()` |
| Python bindings | `py-apitap/` | Thin PyO3 ABI3 (`cp39-abi3`) wheel shim |
| E2E gates, claims & benchmarks | `benchmarks/gate.py`, `benchmarks/_claims.py`, `benchmarks/README.md`, `benchmarks/e2e_*.py` | Automated release gate matrix, claim-to-test registry, and reproducible benchmarks |
| Build & hygiene scripts | `benchmarks/pgo-build.sh`, `benchmarks/check-wheel-symbols.sh`, `benchmarks/audit.sh`, `benchmarks/miri.sh` | 3-stage PGO wheel builds, `manylinux2014` symbol audit, dependency audit, Miri checks |
| User-facing AI skill & MCP | `skills/apitap/` | End-user skill and MCP server for calling `apitap` (distinct from contributor rules) |
| Architecture & design docs | `docs/`, `docs/design/` | Failure modes, stability guarantees, SQL engine & speed-round work orders |

---

## 3. End-to-End Engineering Workflow (6 Phases)

Maintain honest separation between **Architect** (scope, invariants, adoption gates), **Engineer** (profiling, implementation, builds, benchmarks), and **QA** (independent truth checks, reader matrix, regression gates) — even when working solo or as an AI agent. Never validate a claim solely with the ad-hoc script that produced it.

### Phase 1 — Planning & Profiling (Measure Everything Before Editing)

Never guess bottlenecks or tune one micro-case blindly. Always profile inside the real `--cpus=0.5 --memory=256m --memory-swap=256m` Linux container first:

1. **Pure post-import CPU profile (`perf`):**
   - Attach `perf record -F 9999 -g -p <container_pid>` **after** `import apitap` completes so Python startup does not mask transfer CPU.
   - Mount the wheel's `site-packages` directory at the **identical path** on host and inside the container so `perf report` resolves Rust symbols inside `_apitap.abi3.so` instead of raw hex addresses.
2. **Kernel `sys` CPU, page-fault (`minflt`), and syscall attribution (`strace`):**
   - Trace allocations and socket I/O with `strace -f -e trace=mmap,munmap,mremap,recvfrom,writev -o /tmp/trace.log -p <pid>`.
   - Always write `strace` output to `-o <file>` — never attach an undrained stdout pipe, which deadlocks the traced process once the 64 KiB pipe fills.
3. **Account for Linux CFS `50 ms` quota physics at `--cpus=0.5`:**
   - `--cpus=0.5` grants a `50 ms` CPU burst per `100 ms` period. Wall time moves as a step function of `ceil(cpu_total_ms / 50 ms)` throttle pauses. Cutting `40–60 ms` of real `user + sys` CPU drops an entire `50 ms` throttle pause cleanly across repeats.
   - On Linux glibc, allocations `>= 128 KiB` (`DEFAULT_MMAP_THRESHOLD`) hit `mmap` + kernel zero-fill page faults (`clear_page_erms` / `minflt`) + `munmap` on every cycle unless buffers are recycled or zero-page pre-sized.
4. **Respect closed A/B decisions:**
   - Check `benchmarks/README.md`, `benchmarks/mimalloc-ab.md`, and `Cargo.toml` before re-testing closed levers (e.g., `mimalloc` lost twice on RSS `+25–50%`; `lto = "fat"` doubled build time without a stable win). Reopen a rejected idea only with new profiling evidence.

### Phase 2 — RED-to-GREEN Test Discipline (`Control the Test First`)

1. **See the test fail RED before trusting GREEN.**
   - For every bug fix, fast path, buffer-sizing invariant, or refusal guard, write a targeted unit or E2E test first (against unpatched code or a failing stub), run it, and record the `FAILED` assertion output.
   - Implement the fix only after confirming the test catches the exact failure mode, then re-run to verify `ok`.
2. **Resource-bounded Rust unit test command on Linux:**
   ```bash
   CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=2 cargo test -p apitap-core --lib
   ```
   Disabling debug info (`CARGO_PROFILE_TEST_DEBUG=0`) prevents linker OOM kills inside 4 GB build containers.
3. **Mandatory claim-matrix verification:**
   - Every E2E leg registered in `benchmarks/gate.py` must back at least one named claim in `benchmarks/_claims.py` or a `<!-- claim: leg.<name> -->` entry in `benchmarks/README.md`.
   - After every edit to `benchmarks/gate.py`, `benchmarks/_claims.py`, or `benchmarks/README.md`, run:
     ```bash
     python3 benchmarks/gate.py --matrix
     ```
   - Confirm **`0 GAP, 0 other problem(s)`** before committing.

### Phase 3 — Safe-Rust Implementation Patterns That Win at `0.5 vCPU / 256 MB`

Optimize the measured top contributors in one coherent pass rather than chasing 0.5% noise:

- **Direct wire-to-target transcoding:** Parse database wire buffers (`Walsender` binary `COPY`/`pgoutput`, `MyWire` binary rows/`COM_BINLOG_DUMP`) directly into columnar builders (`ParquetEncoder`, `pqfast`, ClickHouse `RowBinary`) with zero per-row heap allocations and bounded socket coalescing (`512 KiB` non-blocking `now_or_never()` drains).
- **Zero-fault buffer recycling:** Recover owned `Vec<u8>` buffers after HTTP/S3 uploads via safe `bytes::Bytes::try_into_mut` and swap them back into `SharedBuf` (`take_file_recycled`) so multi-file/multipart pipelines reuse 2 warm buffers instead of faulting `10–30 MiB` of fresh `mmap` pages per transfer.
- **Avoid accidental geometric reallocs & state resets across rollovers:** Keep rollover buffer capacity below multipart reallocation cliffs (`out_vec.capacity()` guards) and preserve encoder-lifetime metadata (`total_row_groups`, `skip_snappy`, adaptive dictionary decisions) across `finish_file()` rollovers.
- **Register-cursor encoders & lazy dictionary caches:**
  - Compress into pre-sized zero-page slices (`FastSnappy::compress_into` with inline 16-byte sloppy literal copies) instead of per-byte `Vec::push`/`extend_from_slice`.
  - Use lazily allocated (`Option<Box<...>>`), generation-tagged (`cache_gen: u16`), pin-first-resident direct-mapped caches (`ByteDict` `cache16` / `cache_long`) with upper hash tags (`h32`) and inline word-width equality checks to avoid cold `dict_plain` cache misses and PLT `bcmp` calls; release caches immediately on `spill_to_plain`.
- **Cooperative overlap on single/sub-core runtimes:** On `<= 1.25` vCPU `current_thread` Tokio runtimes, spawn background HTTP/S3 upload tasks (`tokio::spawn`) and yield periodically (`tokio::task::yield_now().await`) inside tight socket-drain loops so network I/O finishes and recycles buffers while encoding continues.
- **Fenced, atomic CDC & snapshot catch-up:** Snapshot accelerators (`pgsnap`, `mysnap`) must prove binlog/WAL continuity (never bypassing purged-log refusal), schema/table-identity continuity (`TABLE_ID` / OID), quiescence/ReadView consistency, and atomic commit of data + watermarks + companion metadata under table leases.

### Phase 4 — Wheel Builds, PGO, & Symbol Verification

1. **Build & compare like with like:**
   - State clearly in every benchmark table whether results came from a plain `--release` wheel or a 3-stage PGO wheel (`benchmarks/pgo-build.sh`). Never compare a PGO candidate against a non-PGO baseline (or vice versa) without labeling both.
2. **Verify `manylinux2014` symbol portability:**
   ```bash
   benchmarks/check-wheel-symbols.sh path/to/apitap-*.whl
   ```
   Confirm `OK` (no disallowed glibc symbols such as `mallinfo2`).
3. **Verify `.so` MD5 after every wheel install:**
   - `pip install` with an unchanged version string can silently retain the previous shared library. Always run `md5sum <venv>/.../apitap/_apitap.abi3.so` and verify the hash actually changed before benchmarking or gating.
   - **Rule of finality:** Nothing is "passed" or "ready" until verified on the **final wheel's `.so` MD5**. Any subsequent code edit requires a rebuild and re-verification.

### Phase 5 — Caged Benchmarking, 10-Run Memory Gate, Exactness & Rival Fairness

1. **Strict benchmark hygiene:**
   - Run headline benchmarks inside `--cpus=0.5 --memory=256m --memory-swap=256m` (and verify multi-core `--cpus=4.0 --memory=1024m` plus TLS paths to guarantee zero regressions).
   - Serialize timed runs and builds with a lock file (`flock`) so concurrent jobs never contaminate timings. If wall time and CPU-seconds move together across repeats in a CPU-quota cage, the host had contention — rerun cleanly.
   - **`APITAP_DEBUG` must be completely absent** from the environment (even `APITAP_DEBUG=""` enables debug logging!). **No `APITAP_TEST_*`** variables in timed runs.
   - Never modify benchmark worker timing boundaries to game startup/CPU attribution.
2. **Required statistical & stability gates:**
   - **`n >= 3` fresh end-to-end runs:** Report median, `[min–max]`, CPU (`user + sys`), peak cgroup memory, and `.so` MD5.
   - **10-run consecutive memory gate:** Every capped route must pass **10 consecutive runs** at `--cpus=0.5 --memory=256m --memory-swap=256m` with **peak RAM `<= 205 MB` and `0` OOM**.
   - **5/5 independent exactness check:** Verify `COUNT(*)`, `MIN(pk)`, `MAX(pk)`, integer `SUM`, and exact `DECIMAL` `SUM` against the source using an independent reader (DuckDB `iceberg_scan`, PyArrow, ClickHouse `FINAL` / `__current`, Postgres, BigQuery).
   - **Full regression gate:** Run the affected legs in `benchmarks/gate.py` (including fallback modes such as `APITAP_MY_SNAP_CDC=0`, TLS, MariaDB/MySQL 8.4, multi-table, and state-contract tests) on the final `.so` MD5.
3. **Rival benchmark fairness (`benchmarks/README.md`):**
   - Give every rival its best documented configuration.
   - Run `n >= 3` interleaved runs on identical hardware and container limits.
   - Report one honest ratio, disclose ApiTap's pipe/lane count, check exact row parity, and never present a container-capped failure or ceiling as low memory usage.

### Phase 6 — Finishing, Cleanup, & Pull Request Checklist

1. **Clean up test rigs immediately:**
   - Drop temporary benchmark/E2E destination tables, delete scratch S3/MinIO objects, purge rotated test binlogs, and drop temporary Postgres replication slots right after runs complete. Never drop shared benchmark seed datasets.
   - Verify free disk space stays comfortably above 50% on shared test hosts.
2. **Git & commit hygiene:**
   - Stage explicit file paths (`git add <file1> <file2> ...`). Never run blind `git add .` or `git add -A`.
   - Never split commits with `git apply --cached --unidiff-zero` on partial hunks.
   - Never commit credentials, secrets, private hostnames/IPs, personal local paths, compiled wheels/binaries (`.so`, `.whl`), or PGO profile artifacts (`*.profraw`, `merged.profdata`).
   - Write code, comments, documentation, and commit messages in **English**.
   - Do **not** add `Co-Authored-By` or AI attribution trailers to commits.
3. **Before opening a PR, confirm every box:**
   - [ ] All Rust unit tests pass (`cargo test -p apitap-core --lib`) including new tests verified **RED → GREEN**.
   - [ ] `benchmarks/check-wheel-symbols.sh` passes on the final wheel and `.so` MD5 is recorded.
   - [ ] `python3 benchmarks/gate.py --matrix` reports `0 GAP, 0 other problem(s)`.
   - [ ] Relevant `benchmarks/gate.py` E2E legs pass on the final `.so` MD5.
   - [ ] For performance/route changes: `n >= 3` headline numbers (`0.5 vCPU / 256 MB`, 15-column wide table), `10/10` memory gate (`peak <= 205 MB`, `0` OOM), `5/5` independent exactness, and TLS / multi-core / fallback regression checks are included in the PR body.
   - [ ] Temporary tables, scratch object-storage prefixes, and rotated binlogs/slots have been cleaned up.
