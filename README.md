# apitap

**Move whole tables between databases at wire speed, in bounded memory.**

apitap is a transfer engine, not an API client. It speaks the databases' own
wire formats — binary `COPY`, RowBinary, `LOAD DATA`, logical replication, the
MySQL binlog — through its own Rust wire clients, moves tables over parallel
range pipes, publishes them with atomic swaps, and keeps memory flat no matter
how big the table is. The Python package is a thin binding in the spirit of
Polars: one call, no daemon, no local state files. Docs and a public sandbox
are at apitap.dev.

```bash
pip install apitap
```

```python
import apitap

report = apitap.transfer(
    "postgres://user:pass@src-host/db",
    "clickhouse://user:pass@warehouse:8123/db",
    table="public.events",
)
print(f"{report.rows:,} rows in {report.elapsed_ms} ms over {report.parallel} pipes")
```

The same call does incremental loads and batch CDC, and mixes modes per table:

```python
apitap.transfer(src, dst, table="public.orders", mode="append", cursor="id")
apitap.transfer(src, dst, table="public.orders", mode="log_based")      # full WAL capture
apitap.transfer(src, dst, tables={                                        # one call, one replication slot
    "orders":    "log_based",
    "customers": "log_based",
    "dim_date":  "replace",
})
df = apitap.read(src, table="public.orders").to_polars()                 # or .lazy() for tables bigger than RAM
```

And it joins tables of different databases itself, in Rust, exactly:

```python
apitap.sql("""SELECT o_orderpriority, SUM(l_extendedprice * (1 - l_discount)) AS revenue
              FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey
              WHERE l.l_shipdate > DATE '1995-03-15' GROUP BY 1 ORDER BY 1""",
           sources={"pg": PG_URL, "my": MYSQL_URL}).to_polars()
```

---

**Contents** — [At a glance](#at-a-glance) · [Why apitap](#why-apitap) ·
[Quick start](#quick-start) · [Connection URLs](#connection-urls) · [The API](#the-api) ·
[How a transfer runs](#how-a-transfer-runs) · [Incremental sync](#incremental-sync-append-and-merge) ·
[Batch CDC](#batch-cdc-modelog_based) · [Cross-source SQL](#cross-source-sql-apitapsql) · [Guarantees](#guarantees) · [Operating it](#operating-it) ·
[Performance, measured](#performance-measured) · [Type mapping](#type-mapping) ·
[Roadmap](#roadmap) · [Development](#development)

---

## At a glance

| Capability | What ships |
|---|---|
| **Sources** | `postgres://` · `mysql://` (MySQL 8.x, MariaDB) · `clickhouse://` · `gsheets://` · `github://` (repo CSVs as tables) · `github+api://` (issues, PRs, commits… as typed tables) |
| **Destinations** | `postgres://` · `mysql://` · `clickhouse://` · `bigquery://` · `gcs://` · `s3://` (AWS, MinIO, R2, any S3-compatible store) · `iceberg://` (REST catalogs with bearer auth) |
| **Modes** | `replace` (default, atomic swap) · `append` · `merge` (Postgres, Iceberg) · `log_based` batch CDC from Postgres and MySQL/MariaDB into Postgres, ClickHouse, MySQL, BigQuery, Iceberg |
| **Cross-DB SQL** | `apitap.sql()` joins and aggregates tables across different databases (all 22 TPC-H queries across Postgres × MySQL: CTEs, correlated subqueries, HAVING, LEFT JOIN) in apitap's own Rust engine, exact, inside a 256 MB container — into a streamed DataFrame, a destination table, or an incremental view |
| **DataFrames** | `apitap.read()` → polars, pyarrow, duckdb, pandas via the Arrow C stream protocol, zero-copy, no pyarrow dependency |
| **Runtime** | CPython ≥ 3.9, `abi3` wheels: `manylinux_x86_64` (the PGO build every gate leg and number here ran on), `manylinux_aarch64` and macOS `arm64` (built and unit-tested in CI, not PGO, not gated), plus sdist; the engine is Rust — nothing in the data path is Python |
| **Memory** | Bounded by *pipes × buffers*, planned from the container's cgroup limits — never by table size; a 256 MB container moves 100 GB |
| **AI agents & MCP** | Official MCP server (`uvx apitap-mcp`, [`io.github.apitap/apitap-mcp`](https://github.com/apitap/apitap-mcp)), Agent Skill (`npx skills add apitap/apitap-lib`) for Claude Code, Gemini CLI, Google Antigravity (`agy`) & Cursor, plus [`apitap.dev/llms.txt`](https://apitap.dev/llms.txt) |
| **Version & license** | `0.69.9` (pin `apitap==0.69.9` while pre-1.0) · MIT |

> **What's new in `0.69.0` – `0.69.9`**
> - **`0.69.9` — Bounded-Memory Multi-Table BigQuery CDC Bootstrap, Native Load-Time `CLUSTER BY` & Zero-Byte Live `__TABLES__` Telemetry:**
>   - Capped `Dest::Bq` bootstrap fan-out via `bq_bootstrap_lanes_for_mem` (`2` lanes at `<= 320 MiB`, `2..4` above) and passed `denom = concurrency * (1 + draining_groups)` to `transfer_within()`, eliminating 256 MB OOMs on wide multi-table BigQuery bootstraps with zero env overrides.
>   - Injected PK `clustering.fields` directly into BigQuery `configuration.load` on `Replace`, so tables arrive natively clustered on the initial Load/Copy job and `cluster_target()` skips post-bootstrap `CREATE OR REPLACE TABLE ... CLUSTER BY ... AS SELECT *` rewrites completely (`0` CTAS jobs verified in `INFORMATION_SCHEMA.JOBS_BY_PROJECT`).
>   - Exported `apitap_core::bq_live_table_stats()` querying BigQuery's free `__TABLES__` metadata (`0` bytes billed) for live agent progress & parity telemetry. Verified end-to-end inside `0.5 vCPU / 256 MB` (`--memory-swap=256m`, zero env overrides): 4 heavy 15-col JSONB tables (`1.6M` rows / `389.6 MB`) bootstrapped in **`53.08 s`** (`184.5 MiB` peak, `0 OOM`, `0 CTAS`) + `52K` live CDC mutations (`+40K INS / 8K UPD / 4K DEL`) in **`48.93 s`** (`150.2 MiB` peak, **4/4 BIT-EXACT `COUNT(*)` & `SUM(amount)`**).
> - **`0.69.8` — O(1)-RAM Two-Pointer Streaming PK Anti-Diff for `pgsnap` Postgres CDC:** replaced range-chunked PK anti-diff with a constant-memory (`~530 KiB`) two-pointer merge over ClickHouse's sorted `RowBinary` `toInt64(pk)` HTTP stream (`ChUnit::read_raw_stream`) and Postgres's B-tree index-only `COPY BINARY` stream restricted strictly to ClickHouse's existing `[ch_min, ch_max]` bounds (skipping 100% of newly inserted PKs above `ch_max`). Immune to arbitrary PK skew, 295M+ PK gaps, and Snowflake IDs up to `1B` rows inside `256 MB` RAM, with a `2.5 s` `EXPORT_SNAPSHOT` timeout for heavy live burst workloads (paired with `apitap-agent:0.69.8` removing the legacy `APITAP_CDC_WINDOW_BYTES` startup override that suppressed `pgsnap`/`mysnap`/`pgpeek` inside 256 MB containers).
> - **`0.69.7` — BigQuery `4.06×` Speed Round + Adaptive Multi-Table & Large-Table Postgres CDC (`7.86×` faster, `3.7×` less RAM) + RDS 2-Slot Headroom:**
>   - **BigQuery shared wire-to-Parquet & zero-copy multipart uploads:** `SharedBqHub` + `SharedBqWriter` fed by multi-connection `reader_fan_in`, lock-free vectorized `stage_pg_batch` + `push_pg_staged`, zero-copy `RecycledBqBuf` `uploadType=multipart` across a 24-table staging pool with sliding-window rate pacing and overlapped finalize. Inside `0.5 vCPU / 256 MB` (PGO vs `0.69.4` PGO, `n = 3` medians, 100% exact): PG → BigQuery `10M × 15` wide **`19.65 s`** (`508.9K/s`, **`4.06×` faster**, `120.4 MB` peak), PG → BigQuery `10M × 3` **`13.80 s`** (`725.2K/s`, **`3.33×` faster**; `4c/1G`: `10.13 s`, best `1.054M/s`), MySQL → BigQuery `11.8M × 15` wide **`31.58 s`** (`373.6K/s`, **`2.74×` faster**, `216.3 MB` peak; `4c/1G`: `19.90 s`).
>   - **Adaptive Multi-Table & Large-Table Postgres CDC + RDS 2-slot headroom:** unlocked `pgsnap` MVCC `COPY BINARY` catch-up for multi-table & multi-slot groups (`ctxs.len() >= 1`, `budget_denom >= 1`), added bounded chunked PK anti-diff (`<= 1M` rows/chunk across combined PG+CH PK bounds up to `100M` rows — lifting the old `2M`-row ceiling with flat `~48–58 MiB` RSS and zero missed boundary deletes), refreshed `pgsnap` markers after normal steady-state WAL drains so every burst activates `pgsnap` automatically, and enforced `free_slots - 2` headroom across `slots="auto"` and `pgpeek` so small RDS/Cloud SQL instances are never exhausted. Inside `0.5 vCPU / 256 MB` (`n = 3`, PG 16.13 TLS → ClickHouse `ReplacingMergeTree`, 100% exact): **`2.44 s`** (`409.8K changes/s`, **`57.6 MiB`** peak) vs `19.18 s` (`52.1K/s`, `213.5 MiB`) on 4 tables × `1M` post-trickle mutations (**`7.86×` faster**, `3.7×` less RAM), and **`3.13 s`** (`47.8 MiB` peak) vs `5.55 s` (`150.7 MiB`) on a `3.1M`-row table + `600K` mutations with boundary deletes (`chunks=4`, **`1.77×` faster**, `3.2×` less RAM).
> - **`0.69.6` — ClickHouse 26.x `ReplacingMergeTree` zero-DELETE `sorting_cols()` fix (`3.1×` live CDC speedup):** ClickHouse 26.x returns `system.tables.sorting_key` wrapped in outer parentheses (`"(id)"`, `"(tenant_id, id)"`, `"tuple()"`), which previously caused `sorting_cols()` in `dest_ch.rs` to compare `["(id)"] != ["id"]` and silently fall back to `delete-then-insert`. Unwrapping balanced outer parentheses in safe Rust restores the zero-DELETE append-only RowBinary `ReplacingMergeTree(_apitap_ver, _apitap_deleted)` fast path on ClickHouse 26.11: measured live on GCP NVMe in strict `0.5 vCPU / 256 MB` cages jumping MySQL → ClickHouse CDC from `~330K/s → 1.03M changes/s` (`3.1×`, `151 MiB` RSS) and combined MySQL + Postgres TLS CDC to `1.28M changes/s` (`0 DELETE`, `0 OOM`).
> - **`0.69.5` — Postgres TLS `log_based` CDC `388×` receive fix & continuous `standby_status` keepalives:** safe-Rust `read_into_window` drains all already-ready `tokio_rustls` TLS records up to `1 MiB` per refill instead of triggering a 5 ms coalesce sleep on every single ~500 B Postgres `XLogData` TLS record (measured `384.96 s → 0.99 s` per 32 MiB window over `sslmode=require` TLS on a 40.6 GB multi-slot Postgres 16 backlog in `0.5 vCPU / 256 MB`, while preserving trickle coalescing on `Poll::Pending`), plus periodic 10 s non-advancing `standby_status` heartbeats inside `drain()` and while awaiting bounded `win_tx` back-pressure so default `wal_sender_timeout = 60s` never drops long windows or slow applies.
> - **`0.69.4` — Safe-Rust `apitap.sql()` cross-DB engine & live CDC view speed round:** direct binary-wire single-table, 2-table join, semi-join, and `HAVING` lanes over Postgres `COPY BINARY` and MySQL binary protocol with bounded `ArrowBatch` buffer recycling, `4+4` staggered `try_fused_join`, star-join `ProbeDimCols` + `probe_star_noop` + L1 combined-group cache, ultra-sparse `IN (<= 256 keys)` semi-join filter (`APITAP_SQL_SPARSE_IN`), and zero-copy binary WAL/binlog incremental `mode="log_based"` SQL views. Inside `0.5 vCPU / 256 MB` (`n = 3` interleaved, 100% exact): **all 22 TPC-H SF=1.0 cross-DB queries** (Postgres × MySQL TLS) in **`31.94 s`** (`155.4 MB` peak, `1.85×` faster than `0.69.3` / `2.14×` vs `0.69.0`, 22/22 faster, source PG+MySQL server CPU `-27.3%`; `Q17` `3.84×`, `Q13` `3.25×`, `Q18` `3.02×`), **`10M` cross-DB wide join (`5M PG × 5M MySQL`) in `2.96–3.40 s` (`69.5 MB` peak)** (`7.0×` faster than DuckDB `22.6 s`; `clickhouse-local` & Polars OOM at `256 MB`), and **`300K`-mutation `mode="log_based"` live cross-DB SQL view in `0.55–0.59 s` (`70.2 MB` peak, `8.7–10.3×` faster)**.
> - **`0.69.3` — Safe-Rust MySQL & Postgres CDC catch-up speed round (`1.22M` & `602K changes/s` on `0.5 vCPU / 256 MB`):** paged zero-atomic `RawRowArena` with in-place overwrite and binary integer PK routing, 4-way parallel ClickHouse `ChOwnedRbStream` `RowBinary` fan-out, direct wire-to-Parquet Iceberg CDC upserts, quiescent consistent-snapshot 4-way binary delta + 1-col PK anti-diff (`mysnap` with multi-file binlog rotation support on MySQL 8.0+ and `pgsnap` MVCC `COPY BINARY` on Postgres 15+), and parallel log fallbacks (`M=4` staggered `COM_BINLOG_DUMP` `mypar` and `K=8` row-filtered binary slot peek `pgpeek`). Inside `0.5 vCPU / 256 MB` (`1,000,000` committed 15-col wide changes, `n = 3` median, `5/5` exact): **`0.82 s`** (`1.22M changes/s`, `61.6 MB` peak, `34.7×` vs `0.69.2`) MySQL → ClickHouse, **`1.66 s`** (`602K changes/s`, `61.2 MB` peak, `16.5×` vs `0.69.2`) Postgres → ClickHouse, and **`3.71 s`** (`134.9K changes/s`, `109.2 MB` peak, `3.94×` vs `0.69.2`) on `500K` Postgres → Iceberg wide changes.
> - **`0.69.2` — Direct wire-to-Parquet Iceberg & S3 speed round:** direct Postgres binary `COPY` (`PgParquetFramer`) and MySQL binary/text packet (`MyParquetFramer`) staging straight into columnar Parquet encoders, split inline/long `ByteDict` hash tables, pure-RLE run fast paths, and adaptive `PlainBytes` dictionary/compression probing. Inside `0.5 vCPU / 256 MB`: **`9.94 s`** (`1.01M rows/s`, `119 MB` peak) on 10M × 15 capped-cardinality Postgres → Iceberg (`5.1×` vs `0.69.1`), **`11.06 s`** (`904K rows/s`, `159 MB` peak) on 10M × 15 skewed wide Postgres → Iceberg (`4.6×` vs `0.69.1`), and **`18.85–19.94 s`** (`592K–626K rows/s`, `144 MB` peak; `26.68 s` TLS) on 11.8M × 15 wide MySQL → Iceberg (`3.5×` vs `0.69.1`).
> - **`0.69.1` — MySQL → ClickHouse RowBinary bulk & binlog CDC rewrite:** end-to-end safe-Rust `RbPlan` binary-row → `RowBinary` transcoder, vectored HTTP/1.1 chunked loader with zero-page-fault `ReclaimBuf` recycling, per-event arena binlog decoder skipping non-PK `UPDATE` before-images straight into `RowBinary`, and a cgroup-quota-sized Tokio runtime. Inside `0.5 vCPU / 256 MB`: **`1.81M rows/s`** (`5.53 s`, `75 MB` peak) on 10M × 15 OLTP cols, **`18.23 s`** (`82.5 MB` peak) on 11.8M × 15 wide cols (`4.86 GB`), **`100 tables × 1M` wide rows in `2m 43s` at `82 MB`**, and **`119.3K changes/s`** (`2.5×` faster) wide binlog CDC.
> - **`0.69.0` — Apache Iceberg & shared Parquet speed round:** `3.9×` faster `iceberg://` `replace` inside `0.5 vCPU / 256 MB` (`48.3–49.7 s` and `128 MB` written vs `194.6 s` / `498 MB` on `0.68.0`), `append` +1M in `8.0–8.3 s`, `merge` 1M in `8.8–10.3 s`, zero-row steady idle `merge` (commits no snapshot), spec decimal widths (`INT32`/`INT64`/narrowest `FIXED`) + opt-in `int_encoding=delta` on Iceberg, full `numeric(38,s)` precision, PG 14+ `ctid` page spans for full transfers and `read()`, cursor-value spans on indexed date/timestamp deltas, and a `to_parquet()` consumer memory reserve keeping 256 MB runs ≤ 190 MB.
> - **Upgrading from `≤ 0.67.2`:** re-bootstrap `log_based` Postgres → text-destination tables carrying `inet`/`cidr` or non-default `IntervalStyle` `interval` columns once (`10.0.0.2` spelling unified in `0.68.0`); incremental views from `0.66+` are adopted in place.

## Why apitap

Moving a lot of data should not require a lot of machine. Most ingestion
pipelines pay twice — once in wall-clock hours, once in the oversized workers
those hours run on. An engine that is careful about memory and wire formats
finishes the same job faster on the smallest container you can rent, and that
difference is real money every hour, on every pipeline.

Every headline result below was measured on the published PyPI wheel inside a
**`0.5 vCPU / 256 MB` container** (`--cpus=0.5 --memory=256m`) and
checksum-validated against the source (full methodology, rival tuning and
environments are under [Performance, measured](#performance-measured)):

| Workload (`0.5 vCPU / 256 MB` unless noted) | apitap | Peak RAM | Best rival in the same 256 MB box |
|---|---|---:|---|
| **MySQL → ClickHouse**, 10M × 15 OLTP cols (`0.69.1`) | **`5.53 s`** (`1.81M rows/s`) | `75.0 MB` | — |
| **MySQL → ClickHouse**, 11.8M × 15 wide cols (`4.86 GB`, `0.69.1`) | **`18.23 s`** (`31.93 s` TLS) | `82.5 MB` | `mysql \| clickhouse-client` `249.8 s` (`13.7×`) · tuned `ingestr` `384.6 s` (`21.1×`) · tuned `Sling` `1,038.9 s` (`57.0×`) · `dlt` / `clickhouse-local` fail |
| **MySQL → ClickHouse**, 100 tables × 1M wide rows (`41.3 GB`, `0.69.1`) | **`2m 43s`** (one call) | `82.0 MB` | — |
| **Postgres → ClickHouse**, 232M rows (`101 GB`) | **`8m 57s`** (fits `44 MB` cap; `30.3 s` = `3.3 GB/s` on 3 dedicated hosts) | `170.8 MB` | `ingestr` & `dlt + pyarrow` OOM in ~21 s |
| **Postgres → Iceberg**, 10M × 15 wide cols (`0.69.2`) | **`9.94–11.06 s`** (`0.90M–1.01M rows/s`, `250–289 MiB` Parquet) | `119–159 MB` | memory-bounded DuckDB `367.1 s` (`33.2×`); tuned DuckDB, `PyIceberg`, `ingestr`, `dlt` OOM at 256 MB |
| **MySQL → Iceberg**, 11.8M × 15 wide cols (`0.69.2`) | **`18.85–19.94 s`** (`26.68 s` TLS) | `144.3 MB` | DuckDB, `PyIceberg + ConnectorX`, `ingestr`, `dlt` all OOM at 256 MB (tuned DuckDB `182.4 s` at 512 MB) |
| **MySQL CDC → ClickHouse**, 1M × 15 wide changes (`0.69.3`) | **`0.82–0.88 s`** (`1.13M–1.22M changes/s`; `1.79M/s` on 5 cols) | `61.1–61.6 MB` | `ape-dts` `94.8 s` (`107.5×`, `38.2 MB` RAM) · `ingestr` & `Altinity Debezium` OOM/fail at 256 MB (`ingestr` `88.8 s` at 1 GB) |
| **Postgres CDC → ClickHouse**, 1M × 15 wide changes (`0.69.3`) | **`1.66–1.72 s`** (`582K–602K changes/s`; `1.04M/s` on 5 cols; `135K/s` → Iceberg) | `61.2 MB` | `ape-dts` `84.1 s` (`48.9×`, `25.4 MB` RAM) · `PeerDB` `203.0 s` (`118.1×`) · `walshadow`, `ingestr`, `dlt` OOM/timeout at 256 MB (`walshadow` `48.2 s` at 1 GB) |
| **Cross-DB SQL (`apitap.sql()`)**, 22Q TPC-H SF=1.0 / 10M join / 300K live view (`0.69.4`) | **`31.94 s`** (22Q) · **`2.96–3.40 s`** (10M join) · **`0.55–0.59 s`** (live CDC view) | `69.5–155.4 MB` | DuckDB `22.6 s` (`7.0×` on 10M join), `6.3–7.9 s` (`5.2–5.3×` on Q3/Q12); `clickhouse-local` OOM at 256 MB on Q3 & 10M join |
| **DataFrames**, `read().lazy()` filter + `group_by` over 50M rows | **`9.9 s`** (ties in-DB SQL; `to_parquet` 10M wide in `39.9–40.5 s`) | `~180 MB` | `ADBC` `45.2 s` · `polars + connectorx` OOM |

The next tiny-box goals are stated just as plainly: **`≥ 1.5M rows/s` on
15-column wide tables into `iceberg://` from Postgres and MySQL inside `0.5 vCPU
/ 256 MB`**, and **`≥ 1.0M changes/s` on 15-column wide Postgres CDC & live
concurrent-write log drains on `0.5 vCPU / 256 MB`**, with throughput that
scales up automatically when the container grows. If a number here looks wrong or a workload goes badly, open an issue —
this project has been corrected by its own failed runs more than once.

**Try it in a browser:** `apitap.dev/lab` runs the real PyPI wheel next to
`ingestr` and `dlt` against a seeded Postgres and ClickHouse; pick the box
(`1 GB / 2 vCPU` or `256 MB / 0.5 vCPU`), press run, and every result is
row-count-verified before a number appears.

## Quick start

```python
import apitap

PG = "postgres://user:pass@pg-host:5432/shop"
CH = "clickhouse://default:pass@ch-host:8123/analytics"      # clickhouse+https:// for TLS
MY = "mysql://user:pass@my-host:3306/shop"                   # TLS required off-loopback; ?ssl-mode=disabled to opt out

# 1. Full refresh — staging table, atomic swap, never a partial table
apitap.transfer(PG, CH, table="public.events")

# 2. Incremental — only rows past the destination's watermark (integer or timestamp cursor)
apitap.transfer(PG, CH, table="public.events", mode="append", cursor="id")
apitap.transfer(PG, "postgres://…/warehouse", table="public.customers", mode="merge", cursor="updated_at")

# 3. Batch CDC — first run bootstraps from a pinned snapshot, every later run drains the log
apitap.transfer(PG, CH, table="public.orders", mode="log_based")
apitap.transfer(MY, CH, table="shop.orders", mode="log_based")                # MySQL / MariaDB binlog
apitap.transfer(PG, CH, tables=["orders", "order_items", "payments"],        # one slot, one window, one watermark
                mode="log_based")
apitap.transfer(PG, CH, tables=["t1", "t2", …, "t100"], mode="log_based", slots=4)   # sharded over 4 slots
apitap.transfer(PG, CH, tables=["orders"], mode="log_based", changelog=True)         # append every change, keep history

# 4. Many tables, one memory budget — or a whole schema
apitap.transfer(PG, CH, tables=["public.a", "public.b"])
apitap.transfer(PG, CH, schema="public")
apitap.transfer(PG, CH, tables={"orders": "log_based", "customers": "log_based", "dim_date": "replace"})

# 5. ClickHouse DDL: engine, ORDER BY, ON CLUSTER
apitap.transfer(PG, CH, table="public.events",
                engine="ReplicatedReplacingMergeTree(ins_dt)", order_by="client_id, id", on_cluster="prod")

# 6. Warehouses, lakes, files
apitap.transfer(PG, "bigquery://my-project/raw?credentials=/path/key.json", table="public.events")
apitap.transfer(PG, "iceberg://catalog:8181/lake?warehouse=s3://lake/wh&endpoint=http://minio:9000",
                table="public.events", mode="merge")
apitap.transfer(PG, "s3://bucket/exports?format=parquet&endpoint=http://minio:9000", table="public.events")
apitap.transfer(PG, "gcs://bucket/exports?format=csv&credentials=/path/key.json", table="public.events")

# 7. Spreadsheets and repositories as sources (all-text columns, replace only)
apitap.transfer("gsheets://1AbC…?credentials=/path/key.json", PG, table="Sheet1")
apitap.transfer("github://apitap/apitap-lib/tests/data?ref=main", PG, table="users")
apitap.transfer("github+api://apitap/apitap-lib", CH, table="issues", mode="append", cursor="updated_at")

# 8. DataFrames — same parallel pipes, Arrow batches built in Rust
df  = apitap.read(PG, table="public.events").to_polars()
top = (apitap.read(PG, table="public.events").lazy()
       .filter(pl.col("amount") > 100).group_by("status").agg(pl.len())
       .collect(engine="streaming"))                                        # tables bigger than RAM
apitap.read(MY, table="shop.orders").to_parquet("orders.parquet")           # constant memory
```

Schedule any of these from cron, Airflow or Kubernetes; a CDC run is just the
same call again. There is nothing to install at the databases and nothing to
keep running between runs.

## Connection URLs

| Scheme | URL form | Options & defaults |
|---|---|---|
| **Postgres** | `postgres://user:pass@host:5432/db?sslmode=verify-full` | `sslmode` = `disable` · `prefer` · `require` · `verify-full` (`verify-ca` is refused by name — it cannot be expressed safely; `sslrootcert=/path/ca.crt` for a private CA). TLS is **required off-loopback** by default since `0.62` (`sslmode=verify-full` when unset); Unix sockets, loopback and an explicit `PGSSLMODE` are respected. Cleartext/MD5 auth on a non-`verify-full` channel is refused (`APITAP_ALLOW_INSECURE_AUTH=1` overrides). Unqualified tables default to `public.` |
| **MySQL / MariaDB** | `mysql://user:pass@host:3306/db?ssl-mode=verify_identity` | TLS is **required off-loopback** since `0.55.1`; `ssl-mode` = `disabled` (clear on purpose) · `required` (encrypt, no verify) · `verify_identity` (default off-loopback; `verify_ca` is refused). Tables are `db.table`, defaulting to the URL database |
| **ClickHouse** | `clickhouse://user:pass@host:8123/db`<br>`clickhouse+https://…:8443/db` | HTTP interface; sets `wait_end_of_query=1` (a failed `INSERT` fails the run), `session_timezone=UTC`, `limit=0`, `offset=0` and `*_overflow_mode=throw` (a source user needs `readonly=2`, not `1`) |
| **BigQuery** | `bigquery://project/dataset?credentials=/path/key.json` | Optional `&location=EU`; falls back to `GOOGLE_APPLICATION_CREDENTIALS`. Bulk modes use the free load/copy-job path (works on sandbox projects); CDC needs billing (row-level DML) |
| **GCS** | `gcs://bucket[/prefix]?format=csv\|parquet` | Optional `&credentials=/path/key.json`. `csv` = one composed `.csv.gz` per table (atomic visibility); `parquet` = directory of ZSTD parts |
| **S3-compatible** | `s3://bucket[/prefix]?format=parquet[&endpoint=…]` | Optional `region`, `access_key_id`, `secret_access_key`, `session_token` (`AWS_*` env vars are the fallback). An explicit `endpoint` selects path-style addressing (MinIO, R2, OVH, Scaleway, Hetzner); SigV4 signed natively with no AWS SDK |
| **Iceberg** | `iceberg://host[:port]/namespace?warehouse=s3://…` | REST catalog with optional `base`, bearer `token` (static; expiry mid-run fails with nothing committed), `tls=0\|1`, S3 `endpoint`/`region`/`access_key_id`/`secret_access_key`, and `int_encoding=plain\|delta`. Works with Lakekeeper, Polaris, Nessie, R2 Data Catalog (not SigV4-catalog AWS Glue REST / S3 Tables); format v2, single-level namespace, `s3://` storage. Default Parquet encoding is adaptive dictionary (`distinct ≤ rows/5` on group 1) + `PLAIN`; `int_encoding=delta` opts non-dictionary int/date/timestamp/decimal columns into `DELTA_BINARY_PACKED` (DuckDB, PyIceberg and PyArrow read directly; Spark/Flink vectorized reads require Iceberg ≥ 1.10) |
| **Google Sheets** | `gsheets://<spreadsheet_id>?credentials=/path/key.json` | Tabs are tables, row 1 is the header, every column arrives as nullable displayed text |
| **GitHub files** | `github://owner/repo[/dir]?ref=main` | `.csv` files become tables (RFC 4180, streamed); `GITHUB_TOKEN` / `GH_TOKEN` enables private repos and the 5,000/h rate limit |
| **GitHub API** | `github+api://owner/repo` | `issues`, `pull_requests`, `commits`, `stargazers`, `releases`, `issue_comments`, `workflow_runs`, `branches`, `tags`, `labels` as typed tables + a `raw` jsonb column; incremental where the API filters server-side |

A password containing `@ / ? # : [ ]` must be percent-encoded, or the URL means
something else (`p@ss` turns `ss` into the host): `quote(password, safe='')`
from `urllib.parse`. apitap never prints a password — a URL that fails to parse
is shown with the secret struck out and the offending character named.

## The API

### `apitap.transfer()`

```python
apitap.transfer(src, dst, table=None, *, tables=None, schema=None, dest_table=None,
                mode="replace", cursor=None, parallel=None, chunk_bytes=None, durable=True,
                engine=None, order_by=None, on_cluster=None, partition_by=None,
                changelog=False, slots=None) -> TransferReport
```

| Option | Applies to | Meaning |
|---|---|---|
| `table` / `tables` / `schema` | all | Pass **exactly one**: a single table (`schema.table` or bare), a list of tables, a `{table: mode}` dict (per-table modes; all `log_based` members share one slot), or every base table of a schema |
| `dest_table` | single table | Destination table name; defaults to `table`. Multi-table runs keep source names |
| `mode` | all | `replace` · `append` · `merge` · `log_based` |
| `cursor` | append / merge / read | Integer or date/timestamp column; defaults to the integer primary key |
| `parallel` | bulk / read | Concurrent range pipes; defaults to auto-planned from cgroup CPU **and** memory; an explicit value is never overridden |
| `chunk_bytes` | bulk | Bytes coalesced per send, default `4 MiB` (floor `64 KiB`); thinned to `2 MiB` automatically on tight memory caps |
| `durable` | Postgres dest | `False` loads via an `UNLOGGED` staging table (~30% faster wall); the swapped-in table stays unlogged until `ALTER TABLE … SET LOGGED` |
| `engine`, `order_by`, `on_cluster` | ClickHouse dest | MergeTree family engine (`Replicated*` included), `ORDER BY` (string or `{table: clause}` dict; defaults to cursor, dedup key on `Replacing*`), and `ON CLUSTER` DDL (requires `Replicated*`). `append` into an existing table treats it as authoritative and verifies engine family, arguments and `ORDER BY` agree |
| `partition_by` | ClickHouse, BigQuery changelog | Column name = monthly partitions on both engines, or verbatim ClickHouse expression; accepts `{table: clause}` for multi-table runs; defaults to monthly on `_apitap_at` |
| `changelog` | `log_based` → ClickHouse / BigQuery | `True` appends every change with `_apitap_op` (`I`/`U`/`D`/`T`, `B` for bootstrap), `_apitap_lsn`, `_apitap_seq`, `_apitap_at`, and creates a `<table>__current` view — no part is ever mutated |
| `slots` | `log_based`, many tables, Postgres | Drain the group across `N` parallel replication slots (deterministic partition of the sorted table list; changing `N` renames slots and is refused until old state is cleared) |

**Results and errors.** `TransferReport(rows, elapsed_ms, parallel, tables)`;
for a multi-table run `tables` is a tuple of `TableResult(table, rows,
elapsed_ms, parallel, error)` and `rows` sums the successful ones. Bad input —
unknown table, unsupported type, a bad URL — raises `ValueError` at probe time,
never mid-copy; transfer failures raise `RuntimeError`; `apitap.LockedError`
(a `RuntimeError` subclass) means another run already holds the destination
table, so a scheduler can back off on a type; `apitap.MultiTransferError`
carries `.report` when some tables of a multi-table run failed — the ones that
succeeded are committed. The GIL is released for the whole transfer.
`apitap.request_stop()` asks a running CDC drain to land its window and return.

### `apitap.read()`

```python
apitap.read(src, table=None, *, cursor=None, parallel=None, query=None, columns=None, where=None) -> Reader
```

| `Reader` method / property | What you get |
|---|---|
| `.to_polars()` · `.to_arrow()` · `.to_pandas()` | Whole table materialized as one Arrow batch per pipe in Rust (fewest FFI crossings) |
| `.lazy()` | Polars `LazyFrame` over the stream; `.collect(engine="streaming")` runs in constant memory; column projection **and** a conservative filter subset (arithmetic, comparisons, `AND`/`OR`, string `=`) push down into SQL |
| `.batches()` | Iterator of small Polars DataFrames, one per Arrow batch |
| `.to_parquet(path, compression="zstd", row_group_bytes=None)` | Stream table → Parquet file at constant memory (writer residency is priced into the pipe count); returns row count |
| `.columns` · `.parallel` | `.columns` probes column names without starting the stream; `.parallel` reports the pipes actually opened after the memory clamp |
| `__arrow_c_stream__` | `pl.DataFrame(reader)`, `pa.table(reader)`, DuckDB, pandas — zero-copy Arrow C stream |

`parallel=1` preserves source order; `columns=` reads a projection; `where=`
is a row filter in the source's own SQL, run by the server (one expression,
e.g. `"l_shipdate > DATE '1995-03-15'"`; `.lazy()` filters still push down on
top of it); `query=` is refused today (whole tables and cursor ranges only). Typed end to end:
int16/32/64, float32/64, bool, decimal128, date32, timestamp µs (UTC or naive),
utf8, binary; uuid, json/jsonb and exotic types arrive as text, so every table
reads.

## How a transfer runs

```
probe ─► cursor & spans ─► negotiate wire format ─► stage ─► N parallel pipes ─► count ─► atomic swap
```

1. **Probe** the source catalog: columns, types, nullability, primary key,
   row estimate. Everything that can fail on types fails here.
2. **Plan spans.** A full Postgres transfer or read splits by `ctid` page
   ranges (PG 14+ TID range scans, no index needed); a `delta` predicate
   (append/merge) splits by integer cursor ranges — or, on Postgres when a
   `date`/`timestamp` cursor leads a valid btree index, by cursor-value ranges
   so only the delta is scanned — while PG < 14 and partitioned parents keep
   integer-cursor splits (`parallel × 6`, so stragglers balance); anything else
   streams as one span. The lazy plugin's pushed-down filter rides inside every
   span statement.
3. **Negotiate the wire format** — the first format the destination accepts
   that the source can produce for every column:

   | Route | How bytes move |
   |---|---|
   | **Postgres → Postgres** | Raw binary `COPY` passthrough: zero row decode, like `psql \| psql` without the shell |
   | **Postgres → ClickHouse** | Binary `COPY` transcoded in flight to `RowBinary` (byte swaps, epoch rebasing, exact `numeric → Decimal`); TSV fallback only for types `RowBinary` cannot carry |
   | **Postgres → MySQL** | Binary `COPY` rendered in flight as `LOAD DATA` text (exact `numeric` up to `DECIMAL(65,30)`, `bytea` as HEX) |
   | **Postgres → BigQuery / GCS / S3 / Iceberg** | Binary `COPY` → typed Parquet column chunks (ZSTD-1) built in allocation-free column arenas with adaptive per-column dictionaries (`distinct ≤ rows/5`, `PLAIN` elsewhere; opt-in `DELTA_BINARY_PACKED` on Iceberg via `int_encoding=delta`), lazy definition levels, and spec decimal widths (`INT32`/`INT64`/narrowest `FIXED` on Iceberg, `FIXED(16)` on plain Parquet lanes), no `arrow` dependency; small cores take CSV+gzip into BigQuery |
   | **MySQL → ClickHouse / Postgres / MySQL** | Binary-protocol rows read by apitap's own MySQL wire client (`1 MiB` compacting RX window, reused connections) and transcoded via a compiled `RbPlan` tape straight into ClickHouse `RowBinary` over vectored HTTP/1.1 chunked streams with zero-page-fault `ReclaimBuf` recycling — or into binary `COPY` / `LOAD DATA` text |
   | **ClickHouse → ClickHouse** | `RowBinary` relayed untouched, every column cast server-side to the exact destination type so bytes match by construction |
   | **Sheets / GitHub → any** | Streamed text rows framed directly into the destination's native load format |

4. **Stage.** A staging table (or object prefix) named with this run's
   identity is created; it mirrors the source DDL on same-engine routes and
   maps types losslessly otherwise.
5. **Pipes.** Each pipe is one source connection streaming its spans into one
   destination loader (one `COPY`, one HTTP `INSERT`, one `LOAD DATA`, one
   resumable upload…), coalescing to `chunk_bytes` and recycling its buffers.
   A failed pipe cancels its siblings before anything is swept.
6. **Count and swap.** The staged count must equal what the loaders report;
   then `DROP` + `RENAME` (Postgres, one transaction), `EXCHANGE TABLES`
   (ClickHouse), `RENAME TABLE` (MySQL), a copy job (BigQuery), a snapshot
   commit (Iceberg), or a server-side copy of parts (GCS/S3). A 0-row source
   never touches an existing table.

### Planned parallelism & bounded memory

Parallelism and memory are planned up front from the container's cgroup limits,
never hoped:

| Route | CPU pipe target (clamp) | Per-pipe memory model (`40 MiB` base reserved) |
|---|---|---|
| **Postgres → Postgres** | `1 × cores` (`1–8`) | `10 × chunk_bytes` |
| **Postgres / ClickHouse → ClickHouse** | `8 × cores` (`2–32`) | `10 × chunk_bytes` |
| **MySQL → ClickHouse** | `8 × cores` (`8–16`) | `10 × chunk_bytes` + recycled `ReclaimBuf` ring |
| **MySQL → Postgres** | `4 × cores` (`2–8`) | `10 × chunk_bytes` |
| **MySQL → MySQL** | `4 × cores` (`2–16`) | `10 × chunk_bytes` |
| **Any → BigQuery / Parquet / Iceberg** | `2 × cores` (`2–8`) | `10 × chunk_bytes` + `8 MiB` part + `1 MiB` frame + `2 MiB` page + `24 / 8 / 4 MiB` row group (sized to fit) |

- **Cgroup-quota Tokio runtime:** inside a `≤ 1`-core cgroup quota, bulk
  transfers run on a single-threaded Tokio runtime — eliminating cross-thread
  work-stealing overhead and Linux CFS multi-thread quota throttling.
- **Thin chunks before fewer pipes:** when RAM (not CPU) is the bottleneck,
  `chunk_bytes` thins from `4 MiB` to `2 MiB` before dropping a pipe, so a
  `128 MB` container runs a differently shaped plan rather than a starved copy
  of the `256 MB` one. `APITAP_MEM_BUDGET` caps the budget below the cgroup in
  shared containers.
- **Shared multi-table budget:** multi-table runs draw from **one** shared pipe
  pool, scheduled largest-first with per-table grants re-fitted to real span
  counts, keeping peak RAM at the single-table ceiling whether you move 1 table
  or 100.
- **`read()` and `.to_parquet()` reserves:** `read()` sizes Arrow batches as
  `(mem − 56 MiB) / (4 × (workers + queue + 1))` (clamped `1–32 MiB`), and
  `.to_parquet()` subtracts its PyArrow ParquetWriter consumer reserve first so
  `256 MB` runs stay ≤ `190 MB`.

## Incremental sync (append and merge)

`mode="append"` loads rows whose `cursor` is past the destination's watermark;
`mode="merge"` does the same and upserts by the destination's primary key
(Postgres: one `INSERT … SELECT DISTINCT ON (pk) … ON CONFLICT DO UPDATE`;
Iceberg: an equality-delete file plus the delta's data files in **one**
snapshot). Merge is not available on ClickHouse, MySQL or BigQuery — use
`append`, or `log_based` for a true replica.

- The watermark lives in **`_apitap_state`**, a plain table in the
  destination (`dest_table, source_id, cursor_col, watermark, mode, last_rows,
  synced_at`), written in the same transaction as the data on Postgres; on
  Iceberg it is a table property committed in the same snapshot, accompanied on
  `merge` by a boundary tie signature (`apitap.watermark-tie.<src>`: count and
  order-independent 128-bit tuple digest at the max cursor) so `merge` keeps
  `>=` without ever skipping a late tie while a steady idle merge moves **0
  rows and commits no snapshot** (a stateless footer bootstrap that moves 0 rows
  stores a properties-only watermark update once so subsequent idle runs are
  stateful). On ClickHouse, MySQL and BigQuery (no cross-statement transaction) the next run
  takes the *greatest* of the state row and `max(cursor)` in the data — a crash
  between the two costs a bounded re-read, never a skip. BigQuery's state table
  is append-only (no DML on sandbox projects); readers take the newest row.
- The first run of a missing table is a `replace`. An emptied table carries no
  watermark, so `TRUNCATE` is a legitimate resync. `replace` clears every
  source's state for the table.
- `append` assumes the cursor is monotonic with commit order; for update-prone
  or concurrently written tables use `merge` with an `updated_at` cursor, or
  CDC. A state row written by a different cursor, or by a CDC drain (whose
  watermark is an LSN), is **refused**, never silently reinterpreted.
- Fan-in — two `append` runs from *different* sources into one table — is
  supported: each (table, source) has its own watermark.

## Batch CDC: `mode="log_based"`

Every change the log saw — inserts, updates (primary-key changes included),
deletes, `TRUNCATE`, unchanged-TOAST columns — captured on a schedule, with no
daemon and no extra columns in your rows.

**Postgres source.** The first run creates a logical replication slot
(`pgoutput`) and a publication for the member tables, exports the slot's
snapshot, and bootstraps with a full load pinned to it — no gap, no duplicate.
Every later run drains the WAL delta. Requirements: `wal_level=logical`, a role
that can create the publication (table ownership or superuser) and replicate, a
primary key on every member (`REPLICA IDENTITY FULL` works for the rest;
`NOTHING` is refused), and `max_replication_slots` ≥ the slots you use.
`logical_decoding_work_mem` follows the server's value (`APITAP_DECODE_WORKMEM`
opts into a per-session value, capped at 256 MiB).

**MySQL / MariaDB source.** The binlog coordinate is captured *before* an
idempotent full load, then every later run drains the binlog from it — the same
guarantee without a slot. Requirements: `log_bin=ON`, `binlog_format=ROW`,
`binlog_row_image=FULL`, no binlog compression or partial-JSON row values,
UTF-8 (utf8mb4) string columns, a primary key per table, and `REPLICATION
SLAVE`/`REPLICATION CLIENT`. MyISAM/Aria transactions ending on a `QUERY
COMMIT` are handled; a purged binlog, a position ahead of the server, or a
changed server identity is refused with its remedy. `server_id` is minted
uniquely per connection.

**How a window lands.** The drain reads the log into a *window* bounded by
bytes (default `(mem − 24 MiB) / 16`, capped at 24 MiB — 14.5 MiB in a 256 MB
container; `APITAP_CDC_WINDOW_BYTES` overrides), by `APITAP_WINDOW_MAX_SECS`,
or by the stop line captured at run start; a window never spans a source
table's column change, and one source transaction is never split. Each table's
changes are collapsed to one final image per key, then applied **set-based**:
delete the touched keys, insert the final images, in one unit per window whose
watermark commits with the data — one transaction on Postgres and MySQL, one
fenced multi-statement transaction on BigQuery, one snapshot on Iceberg, and
on ClickHouse a key table + lightweight `DELETE` + one `INSERT` per table with
the watermark written in one statement. The next window drains while the
previous one applies. Replaying a window is idempotent, so a crash anywhere
converges on the next run.

| Destination | Apply shape | Notes |
|---|---|---|
| **Postgres** | Temp tables + `COPY` + `DELETE USING` + `INSERT SELECT`, one tx per table-window | A destination FK pointing into the group is refused at admission; a PK is added after bootstrap |
| **ClickHouse** | MergeTree family; lightweight `DELETE` (patch parts on 25.7+); binary `pgoutput` (Postgres) and arena-decoded binlog events skipping non-PK `UPDATE` before-images (MySQL/MariaDB) stream directly as `RowBinary` | `Replicated*` and `ON CLUSTER` tables are refused for CDC unless `APITAP_CH_CDC_ALLOW_REPLICATED=1` **and** the URL names one node; `changelog=True` makes each window one `INSERT` and never mutates a part |
| **MySQL** | `TEMPORARY` tables + `LOAD DATA LOCAL` + `DELETE … JOIN` + `INSERT SELECT`, one tx | GTID-enforced destinations work |
| **BigQuery** | All-`STRING` staging table + one `MERGE` per table inside a fenced transaction | Needs a **billed** project (DML); `changelog=True` replaces the ~7 s `MERGE` floor with a load job plus one `INSERT … SELECT` |
| **Iceberg** | Data file + equality-delete file + watermark properties in **one** snapshot | Single-column integer/text/uuid key, unpartitioned tables, format v2; Iceberg drains are the one destination the concurrency guard does not cover |

**Groups and slots.** `tables=[…]` shares **one** slot: every member lands at
the same LSN each window, one retention risk, one watermark; a group fails as a
unit and nothing is confirmed past a window every member applied. `slots=N`
splits a large group across N slots drained concurrently — Postgres decodes
each slot in one `walsender` process that saturates a core long before apitap
does, so on 100 tables / 100M changes `slots=4` went from 121,789 to 278,947
changes/s (2.29×; every slot decodes the whole WAL and keeps its own tables, so
gains flatten past 4–16). The source pays one busy core per slot.

**Memory.** Windows are sized from the cgroup; the bootstrap uses the bulk
planner (divided by `slots`); one source transaction is capped at the drain's
share of the cage (7/8 of the memory limit minus what the process holds and
what the drain keeps beside it; 256 MiB with no limit; `APITAP_TX_BUF_BYTES`
sets it, a value above the limit is refused), counted in resident bytes at its
commit: past it a replica lane spills it to disk and lands it whole, a
changelog lane or an incremental view **refuses** it with its table, size and
how the cap was derived rather than OOM-killing the container. Measured: a 2.1M-event backlog
replays inside a 0.5 vCPU / **44 MB** container (33 MB peak); the 30-table
group runs under 200 MB.

**What it does not do.** DDL is not replicated: when a source column set
changes the window closes at that point, and a destination that lacks the
column is refused with the remedy (`mode="replace"` once to realign). A CDC
schedule paused past the source's retention (`wal_status = lost`, a purged
binlog) is refused before replication starts — clear the table's
`_apitap_state` rows to re-bootstrap. `changelog=True` is at-least-once on
ClickHouse (the append and the watermark are two statements, so a crash
between them can leave duplicate history under a new `_apitap_lsn`;
`<table>__current` stays correct); row stores and Iceberg refuse it.

## Cross-source SQL: `apitap.sql()`

```python
apitap.sql(query, *, sources, dest=None, table=None, mode=None) -> SqlResult | TransferReport
```

`sources` names each database (`{"pg": "postgres://…", "my": "mysql://…"}`);
the query calls tables `name.table`. Without `dest=` the answer is a
`SqlResult` (an Arrow stream read a chunk at a time: `.to_polars()`, or hand
it to DuckDB / pyarrow);
with `dest=` and `table=` it lands in any destination through the ordinary
transfer path (typed, staged, atomic swap) and a `TransferReport` comes back;
with `mode="log_based"` as well it is an **incremental view** (below).

**What runs.** One table, two tables joined on an integer key, or a star of
three or more: one aggregated (fact) table, every other table joined by its
key — single or two-column (`partsupp` on `(ps_partkey, ps_suppkey)`) — to a
table already joined. Then:

| Construct | Supported |
|---|---|
| **Joins** | `INNER JOIN … ON a.k = b.k` or comma form with equalities in `WHERE`; integer join keys on database tables, while a sheet/CSV/GitHub API text key is parsed as an integer (`'010'` equals `'10'`, spaces trimmed, empty cell is `NULL`, non-integer refused); database text join keys (direct, CTE, or derived) are refused |
| **`WHERE`** | Per-table conditions (comparisons, `BETWEEN`, `IN`, `LIKE`, `IS NULL`, `AND`/`OR`/`NOT`, date literals, folded constants) push down to each server; cross-table `OR` (TPC-H Q19) evaluates per matched row while pushing single-table implied clauses; cross-table column comparisons (`l.shipdate > o.orderdate`) run on joined rows when both sides are numbers, dates, or same-kind timestamps |
| **Subqueries** | `IN` / `EXISTS` / `NOT IN` / `NOT EXISTS (SELECT …)`, including `IN (SELECT k … GROUP BY k HAVING SUM/COUNT/AVG(…) > x)` (TPC-H Q18) |
| **Expressions** | Arithmetic in aggregates, `CASE WHEN … THEN … END` over one table, `EXTRACT(YEAR FROM col)`, derived tables `FROM (SELECT …) AS t` without `GROUP BY` |
| **Aggregates** | `SUM`, `COUNT(*)`, `COUNT(col)`, `MIN`, `MAX`, `AVG`; decimals exact (`i128`, digit for digit), integer overflow widened, floats `f64` |
| **Result clauses** | `GROUP BY` (columns of any joined table), `ORDER BY` (exact decimals), `LIMIT`, `HAVING`, `COUNT(DISTINCT col)`, plain `SELECT` without aggregates |
| **Staged queries** | `WITH` (nested CTEs), derived tables with `GROUP BY`, scalar subqueries, correlated scalar subqueries as `NULL`-rejecting comparisons (TPC-H Q2, Q17, Q20, Q22), `EXISTS` comparing two tables' columns (Q21), `LEFT JOIN … GROUP BY` the preserved table's key with `COUNT(*)` or aggregates of a joined-table column (Q13) |

Refused before a row is read, naming the piece: `SELECT *`, `UNION`, window
functions, `WITH RECURSIVE`, `OFFSET`/`FETCH`/`LIMIT BY` at any depth, right
and full outer joins, a `LEFT JOIN` grouped coarser than its key or with
`HAVING`/`DISTINCT` or an aggregate over an expression of the joined table, a
correlated subquery in any other place, a CTE shadowing another, a timestamp
scalar subquery used as a literal, a `WHERE` expression over two tables'
columns (`l.a * 2 > o.b`), a comparison of two tables' text columns (their
collations may differ) or of unlike kinds (a date against a timestamp or a
number), joins on non-integer keys (a database's text column as a join key included).

**How it runs.** Each server only scans and sends: its table's conditions and
columns go into its own `SELECT`, never a join, aggregate or another table's
keys (opt-in exceptions below). The join key's range is asked of both sides
and intersected; the smaller side becomes a direct-address key map (dimension
tables load concurrently into their own maps); the large side streams past it
over parallel pipes, and the decoder drops rows whose key the map lacks before
decoding their other columns. Aggregates fold as rows arrive — no joined row is
ever built. A build past its memory budget (40% of the cgroup limit) splits into
key-range passes; on a Postgres table stored in key order each pass scans only
the pages its keys lie in, and a MySQL table without a leading index on the key
is read once and its rows spilled to disk by range (grace) instead of re-read.
Groups past an eighth of the limit are answered in parts of a `GROUP BY`
column. A query the engine cannot answer in one pass (CTEs, subqueries,
`HAVING`, `COUNT(DISTINCT)`, `LEFT JOIN`) runs as stages: each inner answer is a
stage table, held in memory up to a sixteenth of the limit for all stages
together, then written to disk in chunks of at most 8 MiB and read back a chunk
at a time. The final answer leaves the same way, so a 5.7M-row answer reaches
DuckDB or a `dest=` table at 244 MB peak.

**Consistency and semantics.** Every read of one Postgres server in a query —
passes, page spans, dimension and late reads, subqueries, every stage — runs
in **one exported snapshot** for the whole statement, so an UPDATE committing
mid-query never loses or doubles a row. MySQL sources take no snapshot: a
statement reading one MySQL table twice can see two states. Text compares follow the column's collation: Postgres `CHAR(n)` ignores
trailing spaces, VARCHAR/TEXT do not; a MySQL `_ci` column compares
case-insensitively, `_ai_ci` / `general_ci` also accent-insensitively
(`'Brésil' = 'bresil'`), PAD SPACE collations ignore trailing spaces, and a
`GROUP BY` on such a column makes the server's groups (shown as the first value
met). Not emulated: the full Unicode collation algorithm beyond accents and the
common Latin base letters; text join keys compare bytewise.

**Incremental views** (`mode="log_based"`, needs `dest=`, `table=`): the first
run reads the tables once at a replication snapshot (Postgres slot snapshot;
MySQL `FLUSH TABLES WITH READ LOCK` + consistent snapshot + binlog position),
every later run moves the answer by the changes since — no re-read. One
Postgres table, or a Postgres × MySQL join; `SUM`/`COUNT`/`AVG`
(`MIN`/`MAX` refused: a delete needs the rest of the group); Postgres tables
need `REPLICA IDENTITY FULL`. State lives in `APITAP_STATE_DIR` (default
`~/.apitap/views`), bucketed on disk with a SHA-256 per block.

**Measured: TPC-H across two databases, a 10g seed** (not standard SF10:
lineitem 60.3M, partsupp 52.8M, customer 9.9M rows on Postgres; orders 69.9M,
part 13.1M, supplier 0.65M on MySQL; about 29 GB), 0.5 vCPU / 256 MB container
(`--cpus=0.5 --memory=256m`, swap off), the 0.67.0 release wheel, one run each.
lineitem, partsupp and customer in PostgreSQL; orders, part, supplier, nation
and region in MySQL. All 22 answers equal DuckDB's (decimals digit for digit;
Q1's float `AVG` columns to the last digits of summation order).

| Query | Wall | CPU | Peak | | Query | Wall | CPU | Peak |
|---|---:|---:|---:|---|---|---:|---:|---:|
| Q1 | 62.2 s | 31.1 s | 200 MB | | Q12 | 12.8 s | 3.5 s | 98 MB |
| Q2 | 30.7 s | 11.8 s | 130 MB | | Q13 | 171.6 s | 71.8 s | 259 MB |
| Q3 | 39.8 s | 12.8 s | 162 MB | | Q14 | 12.6 s | 5.2 s | 165 MB |
| Q4 | 13.2 s | 3.9 s | 116 MB | | Q15 | 20.2 s | 6.1 s | 113 MB |
| Q5 | 33.4 s | 12.0 s | 123 MB | | Q16 | 82.7 s | 30.4 s | 150 MB |
| Q6 | 3.8 s | 1.0 s | 50 MB | | Q17 | 29.4 s | 10.9 s | 179 MB |
| Q7 | 24.7 s | 10.2 s | 176 MB | | Q18 | 55.7 s | 19.4 s | 219 MB |
| Q8 | 36.8 s | 14.4 s | 148 MB | | Q19 | 11.3 s | 3.3 s | 53 MB |
| Q9 | 77.4 s | 26.7 s | 189 MB | | Q20 | 16.7 s | 6.5 s | 149 MB |
| Q10 | 24.9 s | 8.1 s | 156 MB | | Q21 | 103.2 s | 32.0 s | 175 MB |
| Q11 | 55.0 s | 22.7 s | 147 MB | | Q22 | 16.8 s | 7.6 s | 90 MB |

Total 934.9 s of wall and 351.4 s of CPU for all 22; no query passed 259 MB
(the cgroup peak, page cache included). The twelve 0.66.0 ran (Q3–Q10, Q12, Q14,
Q18, Q19) take 346.4 s against 0.66.0's 342.7 s; side by side on one host the
two releases are within each query's run-to-run spread. Q13 (a LEFT JOIN of
9.9M customers to 69.9M orders, grouped twice) is the slowest at 171.6 s. A
plain SELECT of 5.7M rows streamed into DuckDB finishes in 225 s inside the same
cage. *What these do not show:* no other engine was run under the same cap
(DuckDB, the truth, ran with more memory); the servers did no join or aggregate
work for apitap; this is not standard SF10, and no bounded-memory claim is made
at larger scales (Q9 at SF50 was not run to completion).

**Limits.** An answer read into a Python list (`.to_polars()`, `fetchall`) is
bounded by Python's objects, not the engine: past roughly 500K wide rows in
256 MB, stream it to DuckDB/pyarrow or land it with `dest=`. A Postgres view or
partitioned table as the large side is re-read per key-range pass (no page
spans). MySQL sources take no snapshot. A process killed mid-query (SIGKILL) or
a stream held open to interpreter exit can leave stage files in the temp
directory. `dest=` with a 0-row answer creates no table.

**Opt-in levers** (off by default because they move work onto the source):
`APITAP_SQL_KEY_FILTER=1` sends a selective build's keys to Postgres as a
bitmap filter; `APITAP_SQL_PUSH_ARGS=1` has Postgres compute an aggregate's
argument as one scaled int8 (rerun without it on overflow).

## Guarantees

- **Atomic.** Rows land in a staging object and are published in one metadata
  operation; readers never see a partial table and a mid-run failure leaves
  the previous table untouched. **0-row guard:** an empty source never wipes a
  destination.
- **Exact types or a refusal.** Every mapping is lossless by construction
  (exact `NUMERIC` up to `DECIMAL(65)`, `BIGINT UNSIGNED` → `numeric(20,0)`,
  UTC-normalized timestamps, `jsonb` round trips); a value a destination
  cannot hold — `NaN` into MySQL, `infinity` dates, a year outside MySQL's
  range — fails the run instead of being coerced. The 15-column benchmark
  schema is asserted byte-faithful, values and column types, in the test suite.
- **One run per destination table.** The run's identity (start time, mode,
  source, nonce) is part of every staging name, so a run can only publish what
  it minted; a second run is refused at `prepare` with `LockedError` naming
  the run that holds the table. A run announces itself *before* it looks, so
  two runs starting in the same instant cannot both proceed (when each sees
  the other, both fail loudly with nothing written). Drains are guarded the
  same way against bulk runs and against each other, across versions since
  0.55.1. A drain renews a **lease** while it runs and every write it makes is
  conditional on that lease, so a drain killed outright stops blocking its
  table once the lease lapses (`APITAP_LEASE_TTL_SECS`, 300 s) and the next
  run resumes from the watermark; a killed *bulk* run's staging holds data and
  must be dropped by hand — the error names it, and nothing collects it on a
  guess.
- **Refuse rather than corrupt or hang.** A source transaction past the
  buffer cap, a half-open replication socket (TCP keepalive plus a 120 s
  silence budget, `APITAP_REPLICATION_SILENCE_SECS`), a lost slot, a foreign
  key into a CDC group, a non-UTF-8 MySQL column, a `REPLICA IDENTITY NOTHING`
  table, a cursor or lane mismatch in `_apitap_state`, an ambiguous Iceberg
  commit (settled by the client-chosen snapshot id, never assumed failed) —
  each is a named error before or instead of a wrong write. One source feeding
  two destinations gets two slots, because slot names carry the destination's
  identity.
- **Safe by default.** TLS required for MySQL off-loopback; cleartext/MD5
  Postgres auth refused off a verified channel; credentials only in the
  `Authorization` header, never in a URL or a log line; a `Link` header that
  leaves the GitHub API host is not followed; every wire decoder is run
  against mutated and truncated input in the test suite, and lengths a peer
  chooses are capped before they become allocations.
- **Stoppable.** A `log_based` run takes the first SIGTERM — what Kubernetes,
  Airflow and systemd send — as a request to land the window in flight,
  advance the watermark and exit 0, and chains to any handler your process
  installed; a second SIGTERM is not absorbed. Bulk runs and a CDC table's
  first (bootstrap) run stay killable, since a half-done bulk load has nothing
  worth keeping.

Every one of these sentences is a row in the release gate's claim matrix
(317 cells, 0 gaps), proved by a leg that asks the *server* what happened, not
the exit code — including what a killed process leaves behind, produced on
purpose against live databases. 0.69.0/0.69.1 ran **274 end-to-end gate legs**
against live servers — every skip or missing-fixture leg is named explicitly in
the gate's output, because a skipped leg is a reported leg.

## Operating it

### Live progress

On an interactive terminal, one rewritten line every 2 s with zero flags:

```
apitap ▸ bank_transfer · 6,261,134 rows · 2.37 GB · ≈63% (est) · 844K/s · 0:08 · 32 pipes
```

Everywhere else — Airflow, Kubernetes, `docker logs`, cron — a plain `key=value`
line every 30 s, flushed per line, no ANSI:

```
2026-08-17T06:48:41Z apitap progress table=bank_transfer rows=206656 bytes=8495323 rows_per_s=497554 bytes_per_s=20453727 elapsed_s=0.4 pipes=32
2026-08-17T06:48:42Z apitap done     table=bank_transfer rows=1000000 bytes=413190127 rows_per_s=608954 bytes_per_s=251614149 elapsed_s=1.8 pipes=32
```

A CDC run counts changes and windows (`cdc window 3 · 1,240,000 changes`) and
emits a `slot.wal` gauge with the WAL the slot is retaining on the source,
warning past `APITAP_SLOT_WAL_WARN` (4 GB) — the difference between a paused
schedule and a full source disk. `APITAP_PROGRESS=json` makes every line one
JSON object for Loki/Fluentd. Security-relevant notes print even when progress
is off.

### Environment knobs

All knobs are optional; the built-in defaults are the measured ones:

| Variable | Default | Effect |
|---|---|---|
| `APITAP_PROGRESS` / `APITAP_PROGRESS_INTERVAL` | `auto` · `2 s` / `30 s` | `0` silences, `json` emits structured JSON lines; cadence in seconds |
| `APITAP_MEM_BUDGET` | cgroup limit | Plan pipes, batches and windows against a smaller budget in a shared container (`200M`, `1G`) |
| `APITAP_RUNTIME_WORKERS` | cgroup CPU quota | Override Tokio runtime worker count (defaults to single-thread bulk runtime at `≤ 1` core) |
| `APITAP_GRACEFUL_STOP` | `1` | `0` = exit on the first `SIGTERM` instead of landing the CDC window in flight |
| `APITAP_LEASE_TTL_SECS` | `300` (`30–3600`) | Seconds a CDC drain's claim outlives its last lease renewal |
| `APITAP_CDC_WINDOW_BYTES` | auto (`≤ 24 MiB`) | Bytes buffered per CDC window (`32 MiB` is the measured sweet spot at `256 MB`) |
| `APITAP_WINDOW_MAX_SECS` | `3600` | Wall-clock cap on a single CDC window |
| `APITAP_TX_BUF_BYTES` | `7/8 × (limit − held − planned)` (`256 MiB` uncapped) | Single-transaction resident buffer cap: spill point on replica lanes, refusal threshold on changelog lanes and views; values above the cgroup limit are refused |
| `APITAP_REPLICATION_SILENCE_SECS` | `120` | Silence budget on the replication socket (may only be lowered) |
| `APITAP_READ_COALESCE_US` | `5000` (µs) | Coalesce window before a plain-TCP replication `recvfrom` so `epoll` reads full chunks instead of ~5 KB wakeups (−6% CPU/change); reads with buffered data never wait, keeping keepalives immediate; `0`/`off` disables |
| `APITAP_DECODE_WORKMEM` | server default | Per-session `logical_decoding_work_mem`, capped at `256 MiB` |
| `APITAP_CDC_APPLY_LANES` | auto (`1–16` CH, `≤ 8` BQ, `1` PG/MY) | Concurrent table applies per CDC window (`min((mem − 96 MiB)/20 MiB, 16·cores)` on ClickHouse) |
| `APITAP_CH_MAX_BODY` | one request per pipe | Cap each ClickHouse HTTP request body (`512K`, `64M`) behind proxies with body limits |
| `APITAP_CH_CDC_ALLOW_REPLICATED` | unset | Allow CDC into a `Replicated*` ClickHouse table when the URL points at a single node |
| `APITAP_HTTP_CONNECT_TIMEOUT` / `APITAP_HTTP_READ_TIMEOUT` | `15 s` / `off` | Connect deadline; total request read deadline stays `off` so long loads are monitored by TCP keepalive instead |
| `APITAP_ALLOW_INSECURE_AUTH` | `0` | `1` accepts cleartext/MD5 password prompts on an unverified Postgres channel |
| `APITAP_SLOT_WAL_WARN` | `4G` | Retained-WAL warning threshold |
| `APITAP_PG_BINARY` | `auto` | Binary `pgoutput`: auto-enabled on ClickHouse lanes when every column has a binary renderer; `1` forces on, `0` forces text |
| `APITAP_STATE_DIR` | `~/.apitap/views` | On-disk state directory for `apitap.sql(mode="log_based")` incremental views |
| `APITAP_SQL_BUILD_BYTES` | `40%` of memory limit | Max bytes an `apitap.sql()` key map holds before splitting into key-range passes |
| `APITAP_SQL_GROUP_BYTES` | `1/8` of memory limit | Max bytes an `apitap.sql()` `GROUP BY` holds before partitioning by a group column |
| `APITAP_SQL_STAGE_BYTES` | `1/16` of memory limit | Combined in-memory budget for stage tables and streamed answers before spilling `8 MiB` disk chunks |
| `APITAP_SQL_GRACE` | `1` | `0` re-reads probe ranges from the server instead of grace-spilling MySQL rows to disk |
| `APITAP_SQL_SNAPSHOT` | `1` | `0` runs each `apitap.sql()` read in its own snapshot (concurrent `UPDATE`s can shift rows) |
| `APITAP_SQL_SPARSE_IN` | `1` | `0` disables automatic `WHERE col IN (<= 256 sparse keys)` semi-join / late-lookup filtering in `apitap.sql()` |
| `APITAP_SQL_KEY_FILTER` / `APITAP_SQL_PUSH_ARGS` | `0` | Opt-in source pushdown: send selective join keys as a Postgres bitmap filter / evaluate aggregate args on Postgres |
| `APITAP_SQL_VIEW_PG_AGG` | `0` | `1` lets an incremental view's bootstrap pre-aggregate the non-`GROUP BY` Postgres side on Postgres |
| `APITAP_DEBUG` | `off` | Print per-phase diagnostic timings to `stderr` |

A/B escape hatches also exist (`APITAP_RAW_COPY=0`, `APITAP_MY_RAW=0`,
`APITAP_MY_ARROW=0`, `APITAP_CH_RAW_HTTP=0`, `APITAP_BATCH_BYTES`,
`APITAP_BQ_APPLY_LANES`, `APITAP_BQ_CLUSTER=0`, `APITAP_GSHEETS_PAGE_ROWS`, and
for `apitap.sql()` `APITAP_SQL_GATE=0`, `APITAP_SQL_NARROW=0`,
`APITAP_SQL_OVERLAP=0`, `APITAP_SQL_PREFETCH=0`, `APITAP_SQL_PROBE_PIPES`,
`APITAP_SQL_VIEW_BULK=0`, `APITAP_SQL_VIEW_BUCKET_BYTES`); they select slower
reference lanes or force a shape for measuring and are not tuning knobs.

### Troubleshooting

| Symptom | Why it happens | Fix |
|---|---|---|
| `invalid port number`, or a connect error naming a host you never typed | A password containing `@ / ? # : [ ]` is being parsed as URL syntax | Percent-encode with `quote(password, safe='')` before building the URL |
| `mysql source connect TLS: server does not support TLS` | TLS is required off-loopback and the server has none | Append `?ssl-mode=disabled` to opt into cleartext explicitly, or enable TLS |
| `sslmode=verify-ca is not implemented` | Chain-only verification cannot be expressed safely | Use `verify-full` or `require` |
| `postgres source connect TLS: server does not support TLS` / private-CA error | TLS is required off-loopback by default and the server lacks TLS or uses a private CA | Set `?sslmode=require` (encrypt, no verify), `?sslmode=disable` (clear on purpose), or `sslrootcert=/path/ca.crt` |
| ClickHouse `413 Payload Too Large` | Reverse proxy (e.g. nginx) caps HTTP request bodies | Set `APITAP_CH_MAX_BODY=512K` (for bulk, also pass `chunk_bytes=256*1024`) |
| `log_based: … Replicated… refused` | CDC into a replicated/cluster table would apply to one replica | Point the URL at a single node and set `APITAP_CH_CDC_ALLOW_REPLICATED=1`, or use a non-replicated table |
| `locked: another apitap run is already loading this table` | Active peer run, or a killed bulk run's leftover staging object | Wait for active runs; killed CDC drains self-heal after `APITAP_LEASE_TTL_SECS`; drop the named staging object of a killed bulk run once |
| `wal_status = lost` / `binlog … purged` | Schedule was paused longer than source log retention | Delete the table's `_apitap_state` rows (both `t` and `schema.t` spellings) and re-run to re-bootstrap |
| `one transaction … exceeds the cap` | Single source transaction exceeds `APITAP_TX_BUF_BYTES` | Split the writer's transaction, or raise `APITAP_TX_BUF_BYTES` within the container limit |
| `state row tracks cursor 'x'` / `is CDC-managed` | Destination table is already owned by another mode or cursor | Keep the existing mode/cursor, or clear `_apitap_state` rows to hand ownership over |
| `column 'c' is in the WAL but not in the … target` | Source table gained a column | Run `mode="replace"` once to realign schema, then resume `log_based` |
| `string column … charset latin1` | Non-UTF-8 MySQL text cannot round-trip losslessly through CDC | Convert the column to `utf8mb4` |
| BigQuery CDC fails on DML | Sandbox (no-billing) GCP project | Enable billing for BigQuery CDC; bulk modes work on free sandbox projects |

## Performance, measured

Every benchmark below transfers the same 15-column benchmark schema (`ingestr`'s
schema and value generators unless noted), each tool isolated in its own
container with identical cgroup limits, stock Docker databases, warm runs, and
the destination checksummed against the source (19 per-column aggregates or full
15-column CRC32 order-independent digest) before a time counts. Every rival runs
its documented best configuration. Timing is measured inside the container
around the transfer call.

### MySQL 8.0 → ClickHouse 24.8 at `0.5 vCPU / 256 MB` (`0.69.1`)

Cgroup: `--cpus=0.5 --memory=256m --memory-swap=256m`, `apitap 0.69.1` from PyPI,
`n = 3` interleaved rounds, 15-column CRC32 digest verified. Source table:
`11,800,000` rows × 15 wide columns (`4.86 GB` ClickHouse `RowBinary`, `5.04 GB`
InnoDB). Every rival was tested on both its default settings and its best
memory-tuned configuration inside `256 MB` (`GOMEMLIMIT=185MiB GOGC=50
--batch-size 16 --page-size 10000` on native Go `ingestr`, `GOMEMLIMIT=195MiB
GOGC=50` on native Go `Sling`, `chunk_size=5000` + `DOUBLE` precision hint on
`dlt + pyarrow`, and 1-way vs 4-way calibrated C/C++ `mysql --quick |
clickhouse-client`). `apitap` auto-plans `8` PK-range pipes with zero flags;
every surviving contender saturated the `0.5 vCPU` quota (`cpu_s ≈ 0.48–0.50 ×
wall_s`), so multiple streams do not exceed the half-core ceiling — the gap is
CPU instructions per row. (On the 1M-row seed, an uncaged server-side `INSERT
INTO … SELECT * FROM mysql(…)` inside ClickHouse takes `6.82 s` and truncates
`DATETIME(6)` microseconds; `apitap 0.69.1` inside `0.5 vCPU / 256 MB` finishes
the same 1M rows in `2.79 s` container wall / `1.57 s` pure transfer with exact
microseconds.)

| Contender (`0.5 vCPU / 256 MB`, `11.8M × 15` wide cols, `n = 3` interleaved) | Outcome | Median wall (R1 / R2 / R3) | Median `memory.peak` | Wall ratio vs apitap |
|---|---|---:|---:|---:|
| **apitap 0.69.1** (`?ssl-mode=disabled`, `pipes=8`, pure transfer `16.49 s` = `295.7 MB/s`) | **PASS 3/3, 15-col CRC32 exact** | **`18.23 s`** (`17.85 / 19.03 / 18.23`) | **`82.5 MB`** | **`1.00×`** |
| **apitap 0.69.1** (default TLS negotiated, `pipes=8`, pure transfer `30.35 s`) | **PASS 3/3, 15-col CRC32 exact** | **`31.93 s`** (`31.93 / 33.14 / 31.08`) | **`76.8 MB`** | `1.75×` |
| `mysql 8.0 --quick \| clickhouse-client 24.8` (native C/C++ TSV pipe, 1-way fastest) | PASS 3/3 | `249.81 s` (`246.1 / 249.8 / 250.7`) | `131.6 MB` | `13.71×` slower |
| `ingestr 1.1.82` (native Go, **tuned** `GOMEMLIMIT=185MiB`, `batch=16`; default OOMs in ~4 s 3/3) | PASS 3/3 | `384.59 s` (`383.4 / 384.6 / 388.8`) | `167.4 MB` | `21.10×` slower |
| `Sling 1.6.9` (native Go, **tuned** `GOMEMLIMIT=195MiB GOGC=50`; default OOMs 2/3) | PASS 3/3 | `1,038.90 s` (`1022.8 / 1042.7 / 1038.9`) | `188.4 MB` | `57.00×` slower |
| `dlt 1.33.0` (`pyarrow` **tuned** `chunk=5000`; default `connectorx` OOMs in ~10 s 3/3) | FAIL (>20m deadline, 0 rows; 1M seed took `144.6 s` at `256.0 MB`) | `>1,200.4 s` | `256.0 MB` | `>65.8×` slower |
| `clickhouse-local 24.8` (`mysql() → remote()`, `max_block_size=4096`) | FAIL 3/3 (`MEMORY_LIMIT_EXCEEDED` at ~76 s) | aborted | `248.0 MB` | — |

- **Standard OLTP 15-column shape (`10M × 15`, `1.05 GB` InnoDB):** **`5.53 s`
  median / `5.12 s` best (`1.81M–1.95M rows/s`, `75 MB` peak)** inside `0.5 vCPU
  / 256 MB` (`4.45 s` / `2.25M rows/s` at `16 vCPU / 4 GB`, `119 MB` peak).
- **100 tables × 1M wide rows (`100M` rows, `41.3 GB` RowBinary) in one
  `schema=` call:** **`163.3 s` (`2m 43s`) at `82 MB` peak** inside `0.5 vCPU /
  256 MB` (`126.1 s` at `16 vCPU / 4 GB`, `248 MB` peak).

### Apache Iceberg, S3 & Parquet at `0.5 vCPU / 256 MB` (`0.69.0`)

Measured on `0.69.0` from PyPI (`n = 3`, 33-check truth suite + 4-reader
verification across DuckDB, PyIceberg, PyArrow and REST catalog attach, plus a
10-run memory gate with `0` OOMs). `apitap` auto-plans `2` `ctid`-span pipes on
Postgres → Iceberg/S3 inside `256 MB`; raw `psql COPY BINARY → /dev/null` in the
same `0.5 vCPU` cage takes `27.4–29.6 s` just to drain the source bytes:

| Workload (`0.5 vCPU / 256 MB`, 10M × 15 wide cols unless noted) | `apitap 0.69.0` | `0.68.0` | Peak RAM & notes |
|---|---:|---:|---|
| **Postgres → `iceberg://` (`replace`)** | **`48.3–49.7 s`** | `188.7–196.5 s` | `123–137 MB` peak · `128 MB` Parquet written (was `498 MB`) over `2` `ctid` pipes |
| **Postgres → `iceberg://` (`append` +1M)** | **`8.0–8.3 s`** | `19.7–20.7 s` | Cursor-value spans on the indexed delta |
| **Postgres → `iceberg://` (`merge` 1M: 500K upd + 500K ins)** | **`8.8–10.3 s`** | `22.3–34.8 s` | Equality-delete + delta data files in 1 snapshot |
| **Postgres → `iceberg://` (steady idle `merge`)** | **`0` rows, `0.15–0.18 s`** | `1–3` rows + a snapshot | Commits **no snapshot** (`apitap.watermark-tie.<src>`) |
| **MySQL → `iceberg://` (`replace`)** | **`67.0–72.9 s`** | `198.0–203.1 s` | 33/33 truth checks exact on both builds |
| **Postgres → `s3://` Parquet (`replace`)** | **`51.6–53.6 s`** | `185.7–189.0 s` | `139 MB` 10-run max peak |
| **`apitap.read().to_parquet()`** | **`39.9–40.5 s`** | `70.9–73.5 s` | `176–185 MB` peak (`190 MB` 10-run max) vs `227–231 MB` on `0.68.0` |
| **Postgres → `iceberg://` (`10 tables × 1M`, `linux/aarch64`, `n = 3` interleaved)** | **`19.9–20.6 s`** | `40.4–45.0 s` | One call, shared pipe budget, 10/10 tables exact |

- **Rivals in the same `0.5 vCPU / 256 MB` cage (`10M × 15` Postgres →
  Iceberg):** default DuckDB `2.0.1`, `PyIceberg` + ADBC/ConnectorX, `ingestr`,
  and `dlt` all OOM; memory-bounded DuckDB finishes in `356.5 s` at `256 MB`
  and `90.2 s` at `512 MB`.
- **Vertical scaling (`10M × 15` Postgres → `iceberg://`, `replace / append +1M
  / merge 1M`):** **`15.0 s / 3.05 s / 5.00 s`** at `2 vCPU / 1 GB`, and **`11.1 s
  / 2.08 s / 5.10 s`** at `8 vCPU / 4 GB` (`0.68.0`: `49.2 s` / `30.6 s` replace;
  the one cell `0.69.0` loses is `8 vCPU` `merge`, `5.10 s` vs `4.69 s`). At `16 vCPU / 4 GB`: Postgres → GCS
  10M takes **`15.5 s`** (`csv.gz`) / **`18.2 s`** (Parquet) vs `ingestr` `124 s`
  and `dlt` ~7–29 min; Postgres → S3/MinIO Parquet takes **`14.5 s`** vs `dlt`
  `379 s` (`ingestr` OOM-killed with 0 objects).

### Full-refresh matrix at `16 vCPU / 4 GB` (`10M × 15` rows)

| Route | apitap | ingestr 1.0.75 | dlt default | dlt + pyarrow |
|---|---:|---:|---:|---:|
| **Postgres → Postgres** | **`20.2 s`** (`15.5 s` `durable=False`) | `500 s` | `2,604 s` | `708 s` |
| **Postgres → ClickHouse** | **`9.9 s`** | `111 s` | `1,893 s` | `360 s` |
| **MySQL → ClickHouse** | **`10.4 s`** (`4.45 s` OLTP shape in `0.69.1`) | `97 s` | `2,231 s` | failed (type inference) |
| **MySQL → Postgres** | **`22.5 s`** (`19.5 s` `durable=False`) | `481 s` | `2,899 s` | failed (type inference) |
| **Postgres → MySQL** | **`64.3 s`** | `366 s` | `329.7 s` at 1M (`52×`) | `181.5 s` at 1M (`28×`) |
| **Postgres → BigQuery** | **`28.4 s`** | `860 s` | `2,160 s` | — |
| **ClickHouse → ClickHouse** | **`8.4 s`** (`20.6 s` inside `256 MB`) | — | — | — |

`dlt + connectorx` was OOM-killed on every route at the same `4 GB`. At 10M rows
on Postgres → ClickHouse the source itself is the floor: 16 parallel binary
`COPY` streams to `/dev/null` take ~11 s on that host with no tool involved.

### Multi-table transfers & 100 GB scale at `0.5 vCPU / 256 MB`

Three interleaved rounds, mover capped at `0.5 vCPU / 256 MB`, databases uncapped:

| Job | apitap | Rival in the same 256 MB box |
|---|---|---|
| **Postgres → ClickHouse**, 10 × 1M rows, one call | **`18.4 s`**, `119 MB` peak, 30/30 MATCH | `walshadow 0.1.2`: OOM-killed 6/6 legs (needs ~550 MB; ~125 s at 1 GB) |
| **MySQL → ClickHouse**, 10 × 1M rows, one call | **`36.1 s`**, `99 MB` peak, 30/30 MATCH | `ingestr 1.1.61`: OOM-killed 6/6 legs, 0 rows |
| **Postgres → ClickHouse CDC**, 30 tables, 30M-row bootstrap | **`63.8 s`**, `105 MB` peak, 60/60 MATCH; then 2.97M changes at flat `65.6 MB` | `walshadow`: OOM-killed 8/8 legs, ≤ 70,656 rows |
| **MySQL → ClickHouse CDC**, 30 tables, 30M-row bootstrap | **`106.2 s`**, `119 MB` peak, 60/60 MATCH; then 2.97M changes at flat `55.5 MB` | `ingestr`: refuses ClickHouse as a CDC destination |
| **Postgres → ClickHouse**, 5M rows (`apitap.dev/lab` rig) | **`25.6 s`** (`29.1 s` at `1 GB / 2 vCPU` — fewer pipes, less insert contention) | `ingestr 1.1.1`: `201 s`; `dlt 1.29 + pyarrow`: OOM-killed |
| **Postgres → Postgres**, TPC-H 10 tables × 1M / × 5M, one `schema=` call | **`33 s` / `168 s`**, **`52–53 MB`** peak, 10/10 | `dlt`: OOM-killed in 7–14 s; `ingestr` (10 sequential runs): `327 s` / `1,238 s` |

**100 GB scale:** `232M` rows (`101 GB`, 15 columns), Postgres → ClickHouse
inside `0.5 vCPU / 256 MB` finishes in **`8m 57s`** at `170.8 MB` peak (`ingestr`
and `dlt + pyarrow` OOM in ~21 s on the same box); the same 101 GB table also
completes inside a **`44 MB`** memory cap. `100M` rows (`46 GB`) at `16 vCPU /
4 GB`: **`139.2 s`** over 32 pipes (`1.2 TB/hour`, larger than the source's page
cache). Across three dedicated GCE machines over an internal VPC, the 232M-row
table moves in **`30.3 s`** (~`3.3 GB/s`).

### Batch CDC

Mover capped at `0.5 vCPU / 256 MB` unless noted, writer unconstrained, every
leg row-count and digest verified:

| Workload | Measured result |
|---|---|
| **1.00M wide 15-col changes** (`200K` base + `100K` `INSERT` / `800K` `UPDATE` / `100K` `DELETE` in `25K` txns), MySQL 8.0 → ClickHouse `ReplacingMergeTree` (`0.69.3`, `n = 3`) | **`0.818 s` (`1.223M changes/s`, `61.6 MB` peak)** at `0.5 vCPU / 256 MB` (`34.7×` vs `0.69.2`; `n = 10` stability gate: **`0.848 s` / `1.179M/s`**, `61.1 MB` max, `0` OOM; GTID rival showdown: **`0.882 s` / `1.134M/s`** vs `ape-dts` `94.8 s` [`107.5×`, `38.2 MB`], `ingestr` `88.8 s` at `1 GB` / OOM at `256 MB`). Uses 4 parallel consistent-snapshot `MyWire` binary lanes + 1 PK anti-diff lane on quiescent high-churn backlogs; falls back to `M = 4` staggered `COM_BINLOG_DUMP` (**`3.143 s` / `318.2K/s`**, `136.0 MB`) or 1-stream binlog on active writes/small deltas. Diagnostic 5-col: **`0.559 s` (`1.789M/s`, best `2.048M/s`)** |
| **1.00M wide 15-col changes** (`200K` base + `100K` `INSERT` / `800K` `UPDATE` / `100K` `DELETE` in `25K` txns), Postgres 16.13 → ClickHouse `ReplacingMergeTree` (`0.69.3`, `n = 3`) | **`1.660 s` (`602.4K changes/s`, `61.2 MB` peak)** at `0.5 vCPU / 256 MB` (`16.5×` vs `0.69.2`; rival showdown: **`1.719 s` / `581.8K/s`** vs `ape-dts` `84.1 s` [`48.9×`, `25.4 MB`], `PeerDB v0.37.18` `203.0 s` [`118.1×`], `ClickHouse/walshadow v0.2.1` OOM at `256 MB` / `48.2 s` at `1 GB`). Uses 4 MVCC snapshot-pinned `COPY BINARY` delta lanes + 1 PK anti-diff lane on PG 15+ high-churn backlogs; falls back to `K = 8` row-filtered binary slot peek (**`6.21–7.54 s` / `133K–161K/s`**, `165–183 MB`) or 1-stream `walsender`. Diagnostic 5-col: **`0.958 s` (`1.044M/s`, best `1.288M/s`)** |
| **500K wide 15-col changes**, Postgres 16.13 → Apache Iceberg (`0.69.3`, `n = 3`) | **`3.708 s` (`134.9K changes/s`, `109.2 MB` peak)** at `0.5 vCPU / 256 MB` (`3.94×` vs `0.69.2`); **`2.974 s` (`168.1K/s`, `133.8 MB` peak)** at `4 vCPU / 1 GB` |
| **1.503M wide 15-col changes** (80% `UPDATE` / 10% `INSERT` / 10% `DELETE`), MySQL binlog → ClickHouse `ReplacingMergeTree` (`0.69.1`, `n = 3` interleaved) | **`12.60 s` (`119.3K changes/s`, `50 MB` peak)** at `0.5 vCPU / 256 MB` (`2.5×` faster than `0.69.0`); **`5.07 s` (`296.4K changes/s`, `316.8K/s` best, `49 MB` peak)** at `4 vCPU / 2 GB` |
| **650K-event window**, Postgres → Postgres, all tools at `0.5 vCPU / 256 MB` | **apitap `12 s`** · `ape-dts` `22 s` · `ingestr` `78 s` · `pipelinewise` `227 s` (`12 s` unchanged on 16 cores) |
| **650K-event backlog**, MySQL → ClickHouse (`0.25.0` baseline vs `ape-dts`) | **`15.6 s`**; `ape-dts` had not converged at `900 s` |
| **10 tables, 40M changes/source** (80M total) | MySQL binlog **`84K–135K changes/s`** (5-col updates to inserts); Postgres WAL **`51K/s`** (5 cols) to **`34K/s`** (15 wide cols — 92% of raw `pg_recvlogical` stream speed in the same cage) |
| **`changelog=True` vs replica** | Free on Postgres; **`+34%`** faster on MySQL (**`113.8K/s`**) |
| **30 tables in one slot**, 15 columns, `0.5 vCPU` | **`31,679 changes/s` = `1.90M/min`** pure catch-up (`15.35 µs` client CPU/change, `163 MB`, 30/30); ~`1.50M/min` paced by a `35K/s` writer |
| **1 table sustained live pacing** (`0.59.0` wheel) | Kept up with a **`2.19M/min`** writer for `150 s` at **`0.40` core**, `101 MB` peak, digest matched |
| **100 tables, 100M changes**, `1 vCPU` | `slots=4`: **`278,947 changes/s`** (`2.29×` single slot) |
| **180M changes, 4 sharded Postgres → 1 ClickHouse** (`6 CPU / 2 GB`) | apitap **`125 s`** apply work, `400/400` tables verified, `~3 µs` CPU/change; PeerDB (best config) DNF at ~89% when the 30-min cap fell (`~47 µs/change`, `5.9/6` cores pegged, `n = 1`) |
| **Stress boundary:** 1M changes/table/min × 30 tables at `0.5 vCPU` | **Refused cleanly** — WAL slot was lost before commit and the error named the lost slot |

### Cross-source SQL: `apitap.sql()`

All inside `0.5 vCPU / 256 MB` (`--cpus=0.5 --memory=256m --memory-swap=256m`, `n = 3` interleaved, cold one-shot queries verified exact against DuckDB / full recompute; `apitap` opens up to 8 parallel `ctid` / PK-range streams inside the same half-core quota, while rivals use tuned low-memory settings + disk spill):

| Workload (`0.5 vCPU / 256 MB`, live Postgres × live MySQL) | apitap (`0.69.4`) | Peak RAM | Comparison & source DB CPU impact |
|---|---|---:|---|
| **22-Query Cross-DB TPC-H SF=1.0** (PG × MySQL TLS) | **`31.94 s`** (`30.97–33.22 s`) | `155.4 MB` | `1.85×` faster than `0.69.3` (`58.93 s`, `190.8 MB`), `2.14×` vs `0.69.0` (`68.41 s`), **22/22 faster** (`Q17` `3.84×`, `Q13` `3.25×`, `Q18` `3.02×`); total source PG+MySQL server CPU cut **`-27.3%`** (`179.4 s` → `130.4 s`) |
| **`10M` Cross-DB Wide Join** (`5M PG × 5M MySQL`) | **`2.96–3.40 s`** (`3.22 s` showdown) | `69.5 MB` | DuckDB 1.5.5 `22.62 s` (`7.04×`, `237.8 MB`) · DuckDB 2.0.1 `25.06 s` (`7.80×`) · `clickhouse-local 25.8` OOM at `256 MB` & `512 MB` (`17.80 s` at `1 GB`) · Polars+streaming cursors OOM at `256 MB` (`89.25 s` at `512 MB`) |
| **TPC-H `Q12` & `Q3`** (2-table filtered & 3-table star) | **`1.19 s`** (`Q12`) · **`1.53 s`** (`Q3`) | `41–64 MB` | `Q12`: `clickhouse-local` `2.93 s` (`2.47×`) · DuckDB `6.29–8.25 s` (`5.3–7.0×`) · Polars `21.84 s` (`18.4×`). `Q3`: DuckDB `7.92–9.95 s` (`5.2–6.5×`) · `clickhouse-local` OOM at `256 MB` (`11.34 s` at `512 MB`) |
| **Live CDC Cross-DB SQL View** (`mode="log_based"`, `300K` mutations / `450K` images) | **`0.55–0.59 s`** (`min 0.46 s`) | `70.2 MB` | **`8.7–9.5×`** faster than `0.69.3` (`5.16 s`, `99.7 MB`) and **`9.5–10.3×`** vs `0.69.0` (`5.64 s`); incremental WAL + binlog drain exact against full recompute |

### DataFrames: `apitap.read()`

All inside `0.5 vCPU / 256 MB` unless noted:

- **10M Postgres rows → Polars:** **`13.2 s`** at `~100 MB` (uncapped bench box:
  `14.9 s` vs `connectorx` `55.9 s`, `pandas` `295 s`).
- **11.8M string-heavy MySQL rows → Polars:** **`29 s`** at `126 MB`;
  count-style scans in **`3.4 s`** (driver-based readers: `51 s`).
- **`.lazy()` filter + `group_by` over 50M rows:** **`9.9 s`** at `~180 MB`
  (`polars + connectorx` OOMs until 1–2 GB; `ADBC` `45.2 s`).
- **Parquet & cross-DB Polars joins:** 10M × 15 wide rows via `.to_parquet()` in
  **`39.9–40.5 s`** (`176–185 MB` peak); 50M filtered rows sunk to Parquet in
  **`34 s`**; Postgres-50M × MySQL-50M join in Polars in **`154 s`** on `0.5
  vCPU` (`165 s` on 4 cores).

### What these numbers do not show

Source and destination ran on one host (loopback) in most rows; a two-instance
control landed within noise and a `netem` study found the gap *narrows* as RTT
rises, so WAN production is slower than this and the margin is smaller.
Databases were uncapped and ordinary-sized — a 1.5 GB ClickHouse cannot receive
a 5M-row insert from any tool. First-run install time is excluded for everyone.
The CDC rows use a 15-column shape; row width moves every number. Two legs in
the original runs failed because the benchmark filled its own disk and were
re-run after cleanup; a comparison that retracted one of our own numbers
(`5.2×` → `2.6×` on `read()`) is recorded the same way.

## Type mapping

**Postgres source** → each destination (RowBinary / Parquet lanes; anything not
listed rides as text):

| Postgres | ClickHouse | MySQL | BigQuery | Iceberg / Parquet |
|---|---|---|---|---|
| `int2` · `int4` · `int8` | `Int16` · `Int32` · `Int64` | `SMALLINT` · `INT` · `BIGINT` | `INT64` | `long` |
| `float4` · `float8` | `Float32` · `Float64` | `FLOAT` · `DOUBLE` | `FLOAT64` | `float` · `double` |
| `numeric(p,s)`, p ≤ 38 | `Decimal(p,s)` | `DECIMAL(p,s)` (≤ 65,30) | `NUMERIC` / `BIGNUMERIC` | `decimal(p,s)` (`INT32` ≤ 9, `INT64` ≤ 18, minimum `FIXED` on Iceberg; `FIXED(16)` on plain Parquet) |
| `numeric` unconstrained | `Float64` | `DOUBLE` (range-checked) | `BIGNUMERIC`, exact (FLOAT64 before 0.65.0) | text lane |
| `bool` | `UInt8` | `TINYINT(1)` | `BOOL` (INT64 on the text lane before 0.65.0) | `boolean` |
| `date` | `Date32` | `DATE` | `DATE` | `date` |
| `timestamp` · `timestamptz` | `DateTime64(6)` · `DateTime64(6,'UTC')` | `DATETIME(6)` (UTC session) | `DATETIME` · `TIMESTAMP` | `timestamp` · `timestamptz` |
| `uuid` | `UUID` | `CHAR(36)` | `STRING` | `string` |
| `text` · `varchar(n)` · `bpchar` · `json` | `String` | `LONGTEXT` · `VARCHAR(n)` | `STRING` | `string` |
| `jsonb` | `String` | `JSON` | `STRING` | `string` |
| `bytea` | `String` holding the `\x`-hex text | `LONGBLOB` (via HEX) | `BYTES` (STRING `\x`-hex text before 0.65.0) | `binary` |

**MySQL source:** `tinyint`…`bigint` → ClickHouse `Int8`…`Int64` /
`UInt8`…`UInt64` for `unsigned`; → Postgres `smallint`/`int`/`bigint` widened for
`unsigned`, `bigint unsigned` → `numeric(20,0)`. `decimal(p,s)` exact (p ≤ 38 →
`Decimal`, larger → `String` on ClickHouse; `numeric` on Postgres up to
`DECIMAL(65)`). `datetime` → `DateTime64(6)` / `timestamp`; `timestamp` →
`DateTime64(6,'UTC')` / `timestamptz` (sessions run UTC). `json` → `String` /
`jsonb`; `enum`/`set`/`time` → text; `binary`/`blob`/`bit` → `String` (the bytes) / `bytea` /
BigQuery `BYTES` (refused before 0.65.0).
Same-engine routes (pg → pg, my → my) mirror the source DDL verbatim, charset
and collation included.

## Roadmap

- [x] Postgres, MySQL/MariaDB, ClickHouse, Google Sheets, GitHub files and the
      GitHub API as sources; Postgres, MySQL, ClickHouse, BigQuery, GCS,
      S3-compatible stores and Apache Iceberg as destinations — the full mesh
      enforced by a test that fails the build on an unlisted pair
- [x] Incremental `append` / `merge` with a transactional state table
- [x] Batch CDC from Postgres and MySQL/MariaDB into five destinations; groups
      on one slot, `slots=N`, `changelog=True`, per-table modes in one call
- [x] `apitap.read()` → polars / pyarrow / duckdb / pandas with projection and
      filter pushdown; Parquet sinks at constant memory; cross-engine joins
- [x] Multi-table and whole-schema transfers under one memory budget
- [x] Concurrency guard with run identity in every artifact name, leases that
      let a killed drain heal itself, SIGTERM that lands the window, progress
      in terminal / plain / JSON shapes
- [ ] **`≥ 1.5M rows/s` on 15-column wide tables into `iceberg://` from Postgres
      and MySQL on 0.5 vCPU / 256 MB**, scaling automatically with cores and RAM
- [x] **3M changes/min of Postgres WAL CDC on 0.5 vCPU / 256 MB**, scaling
      automatically with the box (`0.69.3`: `36.1M/min = 602.4K/s` Postgres 15+
      `pgsnap` & `9.67M/min = 161.1K/s` `K=8` `pgpeek`; `73.4M/min = 1.22M/s`
      MySQL `mysnap` & `19.1M/min = 318.2K/s` `M=4` `mypar`)
- [ ] **`≥ 1.0M changes/s` on 15-column wide Postgres CDC & live concurrent-write
      log drains on 0.5 vCPU / 256 MB**
- [x] `apitap.sql()`: joins and aggregates across databases in Rust, exact, one
      snapshot per Postgres server, incremental views over Postgres × MySQL
- [x] `apitap.sql()`: all 22 TPC-H queries (CTEs, correlated subqueries,
      HAVING, COUNT(DISTINCT), LEFT JOIN by key), answers streamed
- [ ] `apitap.sql()`: incremental views over three or more tables; window
      functions, UNION, outer joins beyond LEFT JOIN by key
- [ ] `query=` for `read()` (arbitrary SQL, not just tables)
- [ ] Snowflake destination
- [x] aarch64 and macOS arm64 wheels, plus an sdist (0.67.1)

## Development

```bash
cargo test -p apitap-core           # engine tests (MSRV 1.94; a patched sqlx-core is vendored)
uv pip install -e py-apitap         # build the wheel with maturin (needs Rust)
python benchmarks/gate.py --matrix  # release pre-flight: every claim × engine must have a proving leg
```

Everything lives in one crate, `crates/apitap-core`; `py-apitap` is a thin PyO3
shim that releases the GIL and exports an Arrow C stream for `read()`.
`pipeline/` runs every bulk route's lifecycle and holds the route table and the
memory planner; `source/` and `sink/` implement `Source` and `Sink` per engine;
`wire/` holds the encoders and apitap's own wire clients (Postgres walsender and
`COPY`, `pgoutput`, MySQL protocol and binlog, RowBinary, `LOAD DATA` text,
Parquet, Arrow); `logbased/` is CDC (the drain/collapse/window pipeline, groups
and slots, one apply per destination); `naming.rs`, `guard.rs` and `lease.rs`
are the run identity, the announce-then-check guard and the fence every CDC
write is conditional on. Encoders are deliberately per-(source, format) and
fully monomorphized — there is no neutral in-memory row representation, because
the fast lanes *are* the product. A new destination is one `sink/<name>.rs`
(plus a `logbased/dest_<name>.rs` for CDC) and its route-table arms; it then
works with every source whose wire format it accepts.

The release gate runs 274 end-to-end legs (317 claim-matrix cells, 0 gaps)
against live servers (Postgres with logical replication, MySQL 8.4, MariaDB,
ClickHouse, MinIO and a REST Iceberg catalog, BigQuery, older wheels for upgrade
and rollback legs) and prints one verdict; a skipped leg is a reported leg.
Longer write-ups — the benchmark ledgers with raw logs, the failure-mode
catalogue, the CDC design and the 3M/min plan, the per-release reviews — live
under `benchmarks/`, `docs/`, `docs/design/` and `docs/review/` in this
repository.

## License

MIT.
