# ApiTap Copilot & Code Review Instructions

Follow [CONTRIBUTING.md](../CONTRIBUTING.md) and [CLAUDE.md](../CLAUDE.md) for all changes in `apitap-lib`.

## Core Engineering Invariants

- **Target envelope:** Every transfer, SQL, read, and `mode="log_based"` CDC route must stay fast and bit-exact inside `--cpus=0.5 --memory=256m --memory-swap=256m` (memory gate: `peak <= 205 MB`, `0` OOM across 10 consecutive runs) on wide 15-column OLTP tables.
- **Rust core only:** Keep all engine logic, wire parsing, encoding, parallelism, and memory budgeting in `crates/apitap-core`. Keep `py-apitap` a thin PyO3 ABI3 wrapper and preserve the one-line Python API (`apitap.transfer`, `apitap.read`, `apitap.sql`). Do not offload work via source `GROUP BY`/expression pushdown or uncaged server pull-apply.
- **Safe Rust & minimal dependencies:** Respect `#![deny(unsafe_op_in_unsafe_fn)]`. Do not introduce new `unsafe` blocks or add/upgrade Cargo dependencies without maintainer approval and measured A/B proof. Preserve the vendored `sqlx-core` patch (`vendor/sqlx-core`).
- **Format & correctness contracts:**
  - Default Parquet encoding is adaptive dictionary (`RLE_DICTIONARY`) + `PLAIN` + standard `SNAPPY`. Scope `DELTA_BINARY_PACKED` (`int_encoding=delta`) and Iceberg minimum-width decimals (`INT32`/`INT64`/min `FIXED`) strictly to `iceberg://`.
  - Keep `>=` on `mode="merge"` cursor predicates (never skip ties with `>`).
  - Refuse corrupt or unrepresentable data loudly (MySQL zero/partial dates, unsupported `infinity` timestamps, mid-CDC numeric type-class drift, purged WAL/binlogs, `NULL` in `REQUIRED` columns) before publishing partial state.
  - Snapshot CDC fast paths (`pgsnap.rs`, `mysnap.rs`) must prove log continuity, table-identity continuity, ReadView/quiescence consistency, and atomic commit of data + watermarks under table leases.

## Testing, Benchmarking & PR Discipline

- **RED → GREEN tests:** Verify every new unit or E2E test fails **RED** without the fix before marking it complete. Run bounded Rust tests with `CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=2 cargo test -p apitap-core --lib`.
- **Gate matrix:** After editing `benchmarks/gate.py`, `benchmarks/_claims.py`, or `benchmarks/README.md`, run `python3 benchmarks/gate.py --matrix` and confirm `0 GAP, 0 other problem(s)`.
- **Wheel & `.so` verification:** Run `benchmarks/check-wheel-symbols.sh` on release/PGO wheels (`manylinux2014` symbol hygiene) and confirm `_apitap.abi3.so` MD5 changed after installation. Verify all final claims on the final `.so` MD5.
- **Benchmark hygiene:** Keep `APITAP_DEBUG` completely unset (an empty string still enables debug logging) and omit `APITAP_TEST_*` in timed runs. Report `n >= 3` medians + `[min–max]` + CPU + peak RAM, `10/10` memory gate, and `5/5` independent exactness (`COUNT`, `MIN`, `MAX`, integer `SUM`, exact `DECIMAL` `SUM`).
- **Hygiene & commits:** Clean up temporary tables, S3/MinIO scratch objects, and test binlogs/slots after runs. Never commit secrets, private hostnames/paths, `.so`/`.whl` binaries, or `.profraw`/`merged.profdata`. Write English code, docs, and commit messages with no `Co-Authored-By` or AI attribution trailers.
