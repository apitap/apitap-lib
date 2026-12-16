# CLAUDE.md — ApiTap Repository Rules & Engineering Workflow

This file is the root context for AI coding agents (Claude Code, OpenCode, Antigravity, Codex, etc.) working on `apitap-lib`. For full details and examples, read [CONTRIBUTING.md](CONTRIBUTING.md) and [benchmarks/README.md](benchmarks/README.md).

## 1. Product Identity & Hard Invariants

- **Headline contract:** **Small footprint, big data, fast.** Every headline route is engineered for and verified inside a strict Linux container capped at **`0.5 vCPU / 256 MB` (`--cpus=0.5 --memory=256m --memory-swap=256m`)** on **wide 15-column OLTP tables**. Narrow 3/5-column benchmarks are diagnostic only.
- **Engine in safe Rust (`crates/apitap-core`):** All data movement, wire parsing, encoding, concurrency, and memory budgeting live in Rust — never in `py-apitap` (keep it a thin PyO3 ABI3 shim) and never offloaded via source `GROUP BY`/expression pushdown or server-side pull-apply. Keep the Python API one line (`apitap.transfer`, `apitap.read`, `apitap.sql`).
- **Zero new `unsafe`, zero unapproved deps:** `#![deny(unsafe_op_in_unsafe_fn)]` is active. Do not add `unsafe` blocks or add/upgrade Cargo crates without explicit maintainer approval and measured A/B proof. Respect `[patch.crates-io] sqlx-core = { path = "vendor/sqlx-core" }`.
- **Format & safety contracts:**
  - Default Parquet encoding everywhere: adaptive dictionary (`RLE_DICTIONARY`) + `PLAIN` + standard `SNAPPY`. `DELTA_BINARY_PACKED` (`int_encoding=delta`) and Iceberg minimum-width decimals (`INT32`/`INT64`/min `FIXED`) are scoped strictly to `iceberg://`.
  - `mode="merge"` keeps `>=` on cursor watermarks (deduplicate ties via stored tie signature, never `>`).
  - Never silently coerce unrepresentable values (MySQL zero/partial dates, unsupported `infinity` timestamps, mid-CDC type-class drift, purged WAL/binlogs) — refuse cleanly before publishing partial state.

## 2. Where Things Live

- **Rust core:** `crates/apitap-core/src/`
  - Lifecycle & memory planner: `driver.rs`, `pipeline/mod.rs`, `plan.rs`, `guard.rs`, `lease.rs`
  - Wire & Parquet fast paths: `wire/pqfast.rs`, `wire/bqparquet.rs`, `wire/mywire.rs`, `wire/mybinlog.rs`, `wire/walsender.rs`, `wire/pgcopy.rs`, `wire/pgoutput.rs`, `wire/arrowcol.rs`
  - Batch CDC (`mode="log_based"`): `logbased/run.rs`, `logbased/myrun.rs`, `logbased/pgsnap.rs`, `logbased/mysnap.rs`, `logbased/dest_{ch,ice,bq}.rs`, `logbased/window.rs`
  - Sources & sinks: `source/`, `sink/`; SQL & Arrow read: `sql.rs`, `read.rs`
- **Python wheel:** `py-apitap/`
- **Release gate & claims:** `benchmarks/gate.py`, `benchmarks/_claims.py`, `benchmarks/README.md`, `benchmarks/e2e_*.py`
- **Build & verification tools:** `benchmarks/pgo-build.sh`, `benchmarks/check-wheel-symbols.sh`, `benchmarks/audit.sh`, `benchmarks/miri.sh`
- **User-facing AI skill (do not mix with contributor rules):** `skills/apitap/` (and `GEMINI.md` via `gemini-extension.json`)

## 3. Mandatory 6-Phase Execution Loop

Follow this sequence strictly on every feature, fix, or speed round:

1. **Profile & Plan First:** Measure inside `--cpus=0.5 --memory=256m --memory-swap=256m` before editing. Capture post-import `perf record -F 9999 -g` (identical host/container `site-packages` path for symbols) and `strace -o /tmp/trace.log` (`mmap`/`munmap`/`mremap`/`recvfrom`/`writev`; never undrained pipes). Respect Linux CFS `50 ms` quota step-function physics and glibc `>= 128 KiB` `mmap`/`minflt` costs. Check `benchmarks/mimalloc-ab.md` and `benchmarks/README.md` before reopening rejected ideas.
2. **Control the Test First (RED → GREEN):** Write a unit or E2E test first, run it **without** the fix, and confirm it fails **RED** on the exact assertion before implementing the fix.
   - Bounded Linux test command: `CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=2 cargo test -p apitap-core --lib`
   - After editing `benchmarks/gate.py`, `_claims.py`, or `benchmarks/README.md`, run `python3 benchmarks/gate.py --matrix` and confirm `0 GAP, 0 other problem(s)`.
3. **Implement in Safe Rust:** Prefer direct wire-to-destination transcoding, recycled upload buffers (`Bytes::try_into_mut` -> `Vec<u8>`), monotonic encoder state across file rollovers, slice-cursor encoders, lazy generation-tagged dictionary caches, and cooperative `tokio::spawn` + `yield_now()` overlap on `<= 1.25` vCPU runtimes.
4. **Build Wheel, Check Symbols, Verify `.so` MD5:**
   - Run `benchmarks/check-wheel-symbols.sh <wheel.whl>` (no undefined `mallinfo2` / non-`manylinux2014` symbols).
   - Compare like with like (`plain --release` vs `plain --release`, `PGO` vs `PGO`) and label every table.
   - After `pip install`, verify `md5sum` of `_apitap.abi3.so` changed. Every final benchmark and gate must be proved on the **exact final `.so` MD5**.
5. **Benchmark, Memory Gate, Exactness & E2E Gates:**
   - `APITAP_DEBUG` must be **completely unset** (even `APITAP_DEBUG=""` enables debug logging!). No `APITAP_TEST_*` variables in timed runs. Serialize runs with `flock`.
   - Run `n >= 3` fresh runs (median + `[min–max]` + CPU + peak RAM) AND the **10-run consecutive memory gate** (`peak <= 205 MB`, `0` OOM at `--cpus=0.5 --memory=256m --memory-swap=256m`).
   - Verify **5/5 independent exactness** (`COUNT`, `MIN(pk)`, `MAX(pk)`, `SUM(int)`, `SUM(decimal)`) via independent readers (DuckDB `iceberg_scan`, PyArrow, ClickHouse `FINAL`/`__current`, Postgres, BigQuery), plus TLS / multi-core / fallback regression legs in `benchmarks/gate.py`.
   - Rival comparisons must follow `benchmarks/README.md` fairness rules (rival's best config, `n >= 3` interleaved, parallelism disclosed, exactness verified).
6. **Clean Up & Ship Clean Commits:**
   - Immediately drop scratch destination tables, delete temporary S3/MinIO objects, purge rotated test binlogs, and drop temporary replication slots. Never drop shared seed tables.
   - Never commit credentials, private hostnames/paths, `.so`/`.whl` binaries, or `.profraw`/`merged.profdata`.
   - Stage explicit file paths (never `git add .`). Write code, docs, and commit messages in **English** with **no `Co-Authored-By` or AI attribution lines**.
   - Never run `git commit`, `git push`, tag, PR creation, or PyPI publish unless explicitly requested by the user.
