# apitap

**Move whole tables between databases at wire speed, in bounded memory.**

apitap is an open-source transfer engine — a Rust core with Python bindings, in the
spirit of Polars. It moves data the way the databases themselves would: raw
wire-format streams, parallel range pipes, atomic swaps, and memory that stays flat
no matter how big the table is.

```bash
pip install apitap
```

Ships `abi3` wheels for **Linux `x86_64`** (PGO-built and gated), **Linux `aarch64`**, and **macOS `arm64`** (Python ≥ 3.9, zero mandatory Python dependencies), plus an sdist.

```python
import apitap

report = apitap.transfer(
    "postgres://user:pass@src-host/db",
    "clickhouse://user:pass@warehouse/db",
    table="public.events",
)
print(f"{report.rows:,} rows in {report.elapsed_ms} ms over {report.parallel} pipes")
```

## Try it before you install it

**[apitap.dev/extract](https://apitap.dev/extract)** runs a published apitap
wheel (it can trail the newest release) against sandbox databases in your
browser, each run in its own **256 MB / 0.5 vCPU** container, and can race the
same plan through dlt and ingestr next to it.

The container limits the **tool**, not the databases. Measured 2026-07 on 0.13
wheels, PG → ClickHouse:

| PG → ClickHouse, 5M rows | tool in 256 MB / 0.5 vCPU | tool in 1 GB / 2 vCPU |
|---|---|---|
| **apitap** | **25.6 s** | **29.1 s** |
| ingestr 1.1.1 | 201 s | 62.1 s |
| dlt 1.29 + pyarrow | **OOM-killed** | 208 s |

dlt materializes the result set, so it dies before the data arrives; ingestr
streams and survives but crawls; apitap barely notices the box — it is marginally
*faster* on the small one, because fewer vCPUs means fewer pipes and less insert
contention at the destination.

And it holds at scale: **100 GB — 232M rows — through that same 256 MB /
0.5 vCPU container in 8m57s**, peak RSS 170.8 MB, every row checksum-verified;
on that table ingestr v1.1.14 and dlt 1.29.1 (pyarrow) are OOM-killed in
~21 s. Peak memory is `pipes × chunk_bytes`, never table size — the same
100 GB also lands inside a **44 MB** container. Give it real hardware and the
same zero-config call does the same 100 GB in **30.3 seconds** (~3.3 GB/s,
three dedicated GCE machines — where the alternatives had landed zero rows
when cut). On memory-capped boxes the chunk size auto-thins to fit the cgroup, so the
128 MB tier is not a smaller version of the 256 MB one — it is a differently
shaped run. Ladder, methodology and raw logs:
[benchmarks/profiling.md](https://github.com/apitap/apitap-lib/blob/main/benchmarks/profiling.md)
· [gcp-benchmark.md](https://github.com/apitap/apitap-lib/blob/main/benchmarks/gcp-benchmark.md).

## Routes

Six sources × seven destinations, enforced by a test that fails the build if any
pair is neither implemented nor explicitly deferred with a reason.

**Sources:** `postgres://` · `mysql://` · `clickhouse://` (→ ClickHouse today) ·
`gsheets://` (tabs as tables) · `github://` (repo CSVs as tables) ·
`github+api://` (issues, PRs, commits, stars … as typed tables)

**Destinations:** `postgres://` · `mysql://` · `clickhouse://` · `bigquery://` ·
`gcs://` (CSV.gz or Parquet) · `s3://` (S3-compatible — AWS, MinIO, R2,
OVH/Scaleway/Hetzner object storage; Parquet, SigV4-signed, no SDK) ·
`iceberg://` (Apache Iceberg via any REST catalog — AWS S3 Tables & AWS Glue REST with native
SigV4 + vended S3 credentials, GCP BigLake Iceberg REST on `gs://` with OAuth2 + vended GCS tokens,
Lakekeeper, Polaris, Nessie, R2 Data Catalog; **replace, append, merge and log_based CDC are all real
snapshot commits**, incremental state rides in the table itself)

Each pair negotiates the fastest wire format both sides speak — for example:

| route | how it moves |
|---|---|
| `postgres://` → `postgres://` | raw binary `COPY` passthrough — no row decode at all |
| `postgres://` → `clickhouse://` | binary COPY transcoded in-flight to `RowBinary` |
| `mysql://` → `clickhouse://` | binary wire protocol transcoded straight into `RowBinary` (`5.53 s` / `1.81M rows/s` on 10M × 15 OLTP cols at `75 MB` RAM inside `0.5 vCPU / 256 MB` in `0.69.1`) |
| `postgres://`/`mysql://` → `iceberg://`/`s3://` | direct wire-to-Parquet staging into adaptive-dictionary Snappy Parquet + REST snapshot commit — inside **`0.5 vCPU / 256 MB`**: **`9.94–12.61 s`** (up to `1.02M rows/s`, `111–119 MB` peak) on 10M × 15 Postgres → Iceberg, **`11.06–11.84 s`** (`845K–904K rows/s`, `145 MB` peak) on skewed wide Postgres → Iceberg, and **`17.86–18.24 s`** (`647K–661K rows/s`, best `17.01 s` / `694K/s`, `25.59 s` TLS, `137–140 MB` peak) on 11.8M × 15 wide MySQL → Iceberg (all latest rivals — `DuckDB 2.0.1`, `ingestr v1.1.103`, `PyIceberg`, `dlt 1.33.0` — OOM/timeout at `256 MB` and remain `6.5–15.7×` slower even at `512 MB–1 GB`) |
| `postgres://` → `mysql://` | binary COPY rendered in-flight as `LOAD DATA` text |
| `mysql://` → `postgres://` | wire decode → binary COPY (exact decimals to `DECIMAL(65,30)`) |
| `clickhouse://` → `clickhouse://` | `RowBinary` relayed untouched — 10M rows server-to-server in 8.4 s, or 20.6 s in a 256 MB container |
| `postgres://`/`mysql://` → `clickhouse://`/`bigquery://`/…, `mode="log_based"` | change streams: in `0.69.3`, up to **`1.22M changes/s`** MySQL → ClickHouse (`0.82 s`, `61.6 MB` RAM) and **`602K changes/s`** Postgres → ClickHouse (`1.66 s`, `61.2 MB` RAM) on `1,000,000` 15-col wide changes inside **half a core / 256 MB** (quiescent snapshot-delta lanes with automatic fallback to `M=4` parallel binlog `318K/s`, `K=8` PG15+ binary slot peek `133–161K/s`, or single-stream CDC); 40M+ steady-stream changes verified per source ([stress ledger](https://apitap.dev/docs/cdc-stress), [changelog ledger](https://github.com/apitap/apitap-lib/blob/main/benchmarks/changelog-cdc.md)). A **30-table group** of 15-column tables in one slot, same half core: **1.90M changes/min** pure catch-up, ~1.50M/min paced, checksum-exact under 200 MB ([0.58 campaign](https://github.com/apitap/apitap-lib/blob/main/benchmarks/cdc-steady-30t-0.58.md)) |
| any → `bigquery://` (bulk) | Parquet or CSV load jobs — free path, sandbox-safe (CDC into BigQuery needs a billed project) |

Every transfer stages and swaps in atomically — readers never see a partial table,
an empty source never wipes a good one, and a mid-run failure leaves the previous
table untouched. Since 0.55.0 the run's identity is part of the staging object's
name, so **two runs of one destination table cannot touch each other's work**: the
second is refused at `prepare`, before a row moves, and raises
`apitap.LockedError` (a `RuntimeError` subclass) naming the run that holds the
table — so a scheduler backs off on a type, not on a message match. Fan-in is
unaffected: two `append` runs from *different* sources into one table have
independent watermarks and both proceed. Since 0.56.0 a run announces itself
before it looks, so two runs starting in the same instant can never both
proceed, and `mode="log_based"` drains are guarded too — a drain and a bulk run
refuse each other, and so do two drains (Postgres, MySQL, ClickHouse and
BigQuery destinations; Iceberg drains are not guarded) — from 0.57.0 also beside
a 0.55.1 bulk run, though a 0.55.1 drain is invisible to every other run, so
upgrade drains before bulk jobs. A drain killed outright stops blocking its table
by itself once its lease lapses (`APITAP_LEASE_TTL_SECS`, 300 s by default) and
the next run resumes from the watermark; a killed bulk run's staging still needs
a manual drop. What each failure leaves behind is measured on the
[failure modes](https://apitap.dev/docs/failure-modes) page.

What happens when a run does *not* finish — killed process, cut connection, DDL
mid-run, a CDC schedule paused past the source's retention — is written down
per case, each one produced on purpose against live servers:
[failure modes](https://apitap.dev/docs/failure-modes). What you may depend on
and what may still move: [stability](https://apitap.dev/docs/stability).

## How fast?

**10M rows, every tool capped at 16 vCPU / 4 GB, auto settings, stock Docker
databases** — measured from the published wheel, every number checksum-validated
across engines:

| route | apitap | [ingestr](https://github.com/bruin-data/ingestr) | dlt (default) | dlt + pyarrow |
|---|---|---|---|---|
| Postgres → Postgres | **20.2 s** | 500 s | 2 604 s | 708 s |
| Postgres → ClickHouse | **9.9 s** | 111 s | 1 893 s | 360 s |
| MySQL → ClickHouse | **10.4 s** | 97 s | 2 231 s | failed¹ |
| MySQL → Postgres | **22.5 s** | 481 s | 2 899 s | failed¹ |
| Postgres → MySQL | **64.3 s** | 366 s | — ² | — ² |
| Postgres → BigQuery | **28.4 s** | 860 s | 2 160 s | — |

¹ dlt's pyarrow backend refuses MySQL `DOUBLE` without hand-written schema hints;
its connectorx backend was OOM-killed on all four routes at the same 4 GB cap.
² dlt has no native MySQL destination; via its documented `sqlalchemy` path it is
28–52× slower (measured at 1M).

**The tool alone capped at 0.5 vCPU / 256 MB** (`--cpus=0.5 --memory=256m`, every landed table checksum-matched):
- **Streaming Iceberg & Amazon S3 Tables SQL engine (`0.73.0` – `0.73.4`):** native `iceberg://` source for `apitap.read()` and `apitap.sql()` with Iceberg v2 manifest `WHERE` pushdown, metadata-only `key_range`, zero-ArrowBatch fused Iceberg probe/star-join aggregator (`StarDimLookup` 2-bit/4-bit L2-resident dims, `Direct4` nibble build maps, slice-batch dictionary build, pooled `RangeBufPools`, and fast 64-bit Snappy decode), handling 1.1B-row / 145 GB 15-column Amazon S3 Tables analytical & 4-way star joins inside `0.5 vCPU / 256 MiB` (`0` OOM, 100% bit-exact).
- **Production-grade Apache Iceberg CDC & schema evolution (`0.72.0`):** automatic Iceberg v2 schema evolution across `log_based`, `merge`, `append`, and `replace` (`ADD COLUMN` with monotonic `field_id`, `DROP COLUMN`, and safe type widenings `int→long`, `float→double`, `decimal(p1,s)→decimal(p2,s)` while loudly refusing incompatible drift); **composite primary keys** (multi-column `equality_ids` equality-delete Parquet files + multi-column TOAST refetch across PG/MySQL `log_based` & `merge`); **1-commit batched multi-window Iceberg REST drains** (streams each window's Parquet files straight to object storage, drops RAM buffers immediately, commits 1 `AddSnapshot` per drain with 64-window safety checkpoints and crash-safe PG `confirmed_flush_lsn`: `>= 8` windows in `0.653 s` / `33.7 MiB` PG and `0.240 s` / `39.2 MiB` MySQL, **`9.7–31.0 MiB` peak across `10/10` consecutive `0.5 vCPU / 256 MB` runs**, `0 OOM`, 100% DuckDB `1.5.5` bit-exact); **Iceberg v2 manifest column min/max bounds** (`lower_bounds`/`upper_bounds` with 16-char UTF-8/16-byte truncation + `value_counts`/`null_value_counts`/`nan_value_counts`); plus single-table `tables=[...]` fan-in parity (`1M × 15` MySQL → Iceberg `replace` in **`1.752 s` / `570.6K rows/s`** vs `0.71.0`'s `3.03 s` / `330.2K/s`, **`104.0 MiB`** peak), smooth live progress ticks, and `APITAP_MEM_LIMIT_MB` fallback.
- **Zero-static-key Serverless BYOC credentials (`0.71.0`):** native auto-refreshing **AWS ECS / Fargate Task Role & EKS Pod Identity** STS credentials (`AWS_CONTAINER_CREDENTIALS_FULL_URI` / `http://169.254.170.2${AWS_CONTAINER_CREDENTIALS_RELATIVE_URI}`, static or rotating-file `Authorization`, refreshed 5 min ahead of `Expiration`) across `s3://`, AWS S3 Tables, and AWS Glue Iceberg REST; plus native auto-refreshing **Google Cloud Run / GCE / GKE Metadata Server ADC** (`http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token` with `Metadata-Flavor: Google`, `expires_in`-aware 5 min pre-refresh, automatic `/project/project-id` discovery, and inline service-account JSON support) across `bigquery://`, `gcs://`, GCP BigLake `gs://`, and `gsheets://` — zero cloud SDKs, zero static keys.
- **Cloud Apache Iceberg REST Catalogs & parallel multi-table CDC (`0.70.0`):** zero-SDK native connectors for **AWS S3 Tables** (`s3tables` SigV4, double-encoded ARN `CanonicalURI`, vended S3 credentials, delete-free `CatalogProperties` `IceGuard`), **AWS Glue Iceberg REST** (`glue` SigV4, `&location=s3://...` + Glue database `LocationUri` auto-discovery, vended/IAM S3), and **GCP BigLake Iceberg REST** (`gs://` storage, RSA-2048 Service Account OAuth2 + vended `gcs.oauth2.token`, multi-level namespaces, `256 KiB` resumable uploads + `Range` GET) across `replace`, `append`, `merge`, and `log_based` CDC; plus **6-lane parallel multi-table Iceberg CDC window flush & 3-RTT pipelined commit** with harvested `TableMetadata` cache (`3.25×` parallel / `~6×–7×` net WAN speedup, **`38.5–65.4 MiB`** peak across `10/10` runs in `0.5 vCPU / 256 MB`, `0 OOM`), raw `BYTE_ARRAY` Parquet/Iceberg encoding for Postgres `bytea` and MySQL `BINARY`/`VARBINARY`/`*BLOB`/`BIT`, `<80 ms` multi-table `log_based` pre-flight validation, stale keep-alive retry, and `live_progress_snapshot()`.
- **Postgres → Apache Iceberg (`0.69.2` / `0.69.3`):** 10M × 15-col rows in **`9.94 s`** (`1.01M rows/s`, `119 MB` peak) capped-cardinality and **`11.06 s`** (`904K rows/s`, `159 MB` peak) skewed wide (`4.6–5.1×` faster than `0.69.1`; `dlt + pyiceberg` is OOM-killed at 256 MB even on 1M rows); `append` +1M delta in **`8.0–8.3 s`**, `merge` 1M upsert delta in **`8.8–10.3 s`**, and `log_based` CDC `500K` wide 15-col changes in **`3.71 s`** (`134.9K changes/s`, `109.2 MB` peak).
- **MySQL → Apache Iceberg (post-`0.69.10`):** 11.8M × 15-col wide rows in **`17.86–18.24 s`** (`647K–661K rows/s`, best **`17.01 s` / `694K/s`**, `137–140 MB` peak; **`25.59 s`** TLS, `10/10` `256 MB` memory gate `144.1 MB` max peak `0 OOM`); `DuckDB 2.0.1` (`177.1 s` @ `512 MB`), `ingestr v1.1.103` (`179.3 s` @ `1 GB`), `PyIceberg + ConnectorX 0.4.6` (OOM through `1 GB`), and `dlt 1.33.0` (`> 600 s`) all OOM/timeout at `256 MB`.
- **MySQL & Postgres → ClickHouse (`0.69.1` – `0.69.3`):** 10M × 15 OLTP rows MySQL → ClickHouse in **`5.53 s`** (`1.81M rows/s`, `75 MB` peak); `log_based` CDC `1,000,000` wide 15-col changes in **`0.82 s`** (`1.22M changes/s`, `61.6 MB` peak) from MySQL and **`1.66 s`** (`602K changes/s`, `61.2 MB` peak) from Postgres (`PeerDB v0.37.18` `203.0 s`, `ClickHouse/walshadow v0.2.1` OOM at 256 MB).
- **MySQL & MariaDB → Apache Iceberg `log_based` CDC (`0.69.10`):** general binlog equality-delete delta lane (MySQL 8.0/8.4, MariaDB, GTID, multi-table, PK rekey, text PKs, `TRUNCATE`) plus consistent-snapshot 4-way binary `MyWire` → direct `ParquetEncoder` (`FastSnappy::compress_into` + lazy `4096`-slot `ByteDict` + recycled `6.0 MiB` S3 upload buffers) `Operation::Overwrite` catch-up (`mysnap`). Replicates `1,000,000` 15-col wide CDC mutations into Iceberg in **`0.472–0.474 s`** (**`2.11M–2.12M changes/s`**, best **`2.23M/s`**, **`55.5–58.1 MB` peak**, `10/10` consecutive `256 MB` runs `0 OOM`; **`0.618 s` / `1.62M changes/s`** over TLS; **`0.396 s` / `2.52M changes/s`** at `4c / 1G`) inside `0.5 vCPU / 256 MB`, 5/5 bit-exact across DuckDB `iceberg_scan` & PyArrow.
- **Bounded-memory multi-table BigQuery CDC bootstrap & native load-time clustering (`0.69.9`):** capped BigQuery bootstrap concurrency (`2` lanes at `<= 320 MiB`) with `denom = concurrency * (1 + draining_groups)` so wide multi-table bootstraps run OOM-free in `256 MB` with zero env overrides, injected PK `clustering.fields` directly into BigQuery `configuration.load` (`0` post-bootstrap CTAS rewrites), and added zero-byte-billed `__TABLES__` live stats (`apitap_core::bq_live_table_stats`). Verified in `0.5 vCPU / 256 MB` (`1.6M` heavy JSONB rows across 4 tables in `53.08 s`, `184.5 MiB` peak, + `52K` live CDC ops in `48.93 s`, `150.2 MiB` peak, 4/4 BIT-EXACT).
- **O(1)-RAM two-pointer streaming PK anti-diff (`0.69.8`):** upgraded `pgsnap` Postgres → ClickHouse `ReplacingMergeTree` CDC to stream sorted PG index-only PKs (bounded to ClickHouse's `[ch_min, ch_max]`) against ClickHouse's sorted `RowBinary` HTTP stream in constant `~530 KiB` RAM — 100% immune to arbitrary PK skew, 295M+ PK gaps, and Snowflake IDs up to `1B` rows inside `256 MB` cages, with a `2.5 s` `EXPORT_SNAPSHOT` burst timeout.
- **BigQuery `4.06×` speed round + Adaptive multi-table & large-table Postgres CDC + RDS 2-slot headroom (`0.69.7`):** shared wire-to-Parquet BigQuery writers (`SharedBqHub`), zero-copy `RecycledBqBuf` multipart uploads across a 24-table staging pool, and overlapped finalize delivering PG → BigQuery `10M × 15` wide in **`19.65 s`** (`508.9K/s`, **`4.06×`**, `120.4 MB` peak), PG → BigQuery `10M × 3` in **`13.80 s`** (`725.2K/s`, `3.33×`; `4c/1G`: `10.13 s`, best `1.054M/s`), and MySQL → BigQuery `11.8M × 15` wide in **`31.58 s`** (`373.6K/s`, `2.74×`) inside `0.5 vCPU / 256 MB`; plus unlocked multi-table & large-table (`> 2M` up to `100M` rows via bounded `<= 1M`-row chunked PK anti-diff) `pgsnap` Postgres CDC with post-drain marker refresh and `free_slots - 2` RDS headroom delivering **`7.86×` faster** (`19.18 s → 2.44 s`, `409.8K changes/s`, **`57.6 MiB`** vs `213.5 MiB` peak) on 4 tables × `1M` post-trickle PG TLS mutations and **`1.77×` faster** (`5.55 s → 3.13 s`, **`47.8 MiB`** vs `150.7 MiB`) on a `3.1M`-row table + `600K` mutations with boundary deletes.
- **ClickHouse 26.x zero-DELETE `ReplacingMergeTree` CDC (`0.69.6`):** fixed `sorting_cols()` unwrapping of ClickHouse 26.x parenthesized `sorting_key` (`"(id)"`, `"(a, b)"`, `"tuple()"`), restoring the append-only RowBinary tombstone fast path (`0 DELETE`) and boosting live `0.5 vCPU / 256 MB` MySQL → ClickHouse CDC **`3.1×`** (`~330K/s → 1.03M changes/s`, combined MySQL + Postgres TLS **`1.28M changes/s`**, `0 OOM`).
- **Postgres TLS `log_based` CDC (`0.69.5`):** fixed per-record 5 ms coalesce sleep over `sslmode=require` TLS (`384.96 s → 0.99 s` per 32 MiB window, **`388×` faster** on production TLS WAL backlogs) and added 10 s `standby_status` keepalives during long drains and apply back-pressure so default `wal_sender_timeout = 60s` never drops active streams.
- **Cross-DB SQL & live CDC views (`apitap.sql()`, `0.69.4`):** all **22 TPC-H SF=1.0** cross-DB queries (Postgres × MySQL TLS) in **`31.94 s`** (`155.4 MB` peak, `1.85×` faster than `0.69.3`, source PG+MySQL server CPU `-27.3%`; `Q17` `3.84×`, `Q13` `3.25×`, `Q18` `3.02×`); **`10M` cross-DB wide join (`5M PG × 5M MySQL`)** in **`2.96–3.40 s`** (`69.5 MB` peak — `7.0×` faster than DuckDB `22.6 s`, while `clickhouse-local` and Polars OOM at 256 MB); and **`300K`-mutation `mode="log_based"` live cross-DB SQL view** in **`0.55–0.59 s`** (`70.2 MB` peak, `8.7–10.3×` faster).
- **Multi-table capped runs (`0.57.0` from PyPI, ten tables in one call, three interleaved rounds):**
Postgres → ClickHouse 10M rows in **18.4 s** at a 119 MB peak where walshadow
0.1.2 is OOM-killed in every leg; MySQL → ClickHouse in **36.1 s** at 99 MB where
ingestr 1.1.61 is OOM-killed in every leg; a **30-table CDC group** bootstraps
30M rows in **63.8 s** at 105 MB and then drains windows at a peak that does not
trend up. Ledgers:
[pg→ch](https://github.com/apitap/apitap-lib/blob/main/benchmarks/bench-capped-pg-ch-0.57.md) ·
[my→ch](https://github.com/apitap/apitap-lib/blob/main/benchmarks/bench-capped-my-ch-0.57.md) ·
[pg→ch CDC](https://github.com/apitap/apitap-lib/blob/main/benchmarks/bench-capped-pg-ch-cdc-0.57.md) ·
[my→ch CDC](https://github.com/apitap/apitap-lib/blob/main/benchmarks/bench-capped-my-ch-cdc-0.57.md).
At fleet scale, 180M changes from four sharded Postgres into one ClickHouse with
both movers capped at 6 CPU / 2 GB, apitap completes 400/400 tables in 125 s of
apply work at ~3 µs of CPU per change where PeerDB did not finish
([docs/vs.md](https://github.com/apitap/apitap-lib/blob/main/docs/vs.md)).

Full methodology, validation queries, and honest caveats — including what these
runs do *not* show:
[benchmarks/README.md](https://github.com/apitap/apitap-lib/blob/main/benchmarks/README.md).

## API

```python
apitap.transfer(
    src, dst, table=None, *,
    tables=None,         # a list of tables, or…
    schema=None,         # …a whole schema — one shared resource budget
    dest_table=None,     # defaults to `table`
    mode="replace",      # "append"/"merge" incremental · "log_based" batch CDC
    cursor=None,         # auto: integer PK; PK-less Postgres uses TID ranges
    parallel=None,       # auto: CPU- and memory-aware; an explicit value wins
    chunk_bytes=None,    # per-send coalescing, default 4 MiB
    durable=True,        # False = UNLOGGED staging on Postgres dests (~-30% wall)
    engine=None, order_by=None, on_cluster=None,   # ClickHouse DDL
    partition_by=None,   # analytical dests: PARTITION BY of the created table (monthly on a column)
    changelog=False,     # log_based into ClickHouse/BigQuery: append every change, keep history
    slots=None,          # log_based, many tables, Postgres: drain over N replication slots
) -> TransferReport      # .rows, .elapsed_ms, .parallel, .tables
```

`mode="append"` loads only rows past the last synced watermark; `mode="merge"`
upserts the delta by primary key. `mode="log_based"` is **batch CDC** for
Postgres and MySQL sources. Postgres: the first run creates a logical
replication slot and bootstraps with a full load pinned to the slot's
exported snapshot (no gap, no duplicates). MySQL: the binlog coordinate is
captured before an idempotent full load — same guarantee, no slot needed.
Every later run drains the log delta — inserts, updates
(PK changes included), deletes, TRUNCATEs, TOAST handled — and applies it
set-based in one destination transaction that also advances the LSN
watermark. Schedule the same call from cron/Airflow; no daemon. The watermark lives in **`_apitap_state`** — a
plain, queryable table in the destination database, one row per (table, source),
written **in the same transaction as the data** on Postgres and BigQuery
(BigQuery lands each window in a staging table and applies one `MERGE` — it
needs a project with billing, since CDC uses row-level DML). On Iceberg it lives
in the table's own properties, committed **in the same snapshot as the data**.
No local state files, no opaque blobs, no extra columns in your rows. A 1M-row delta lands on a 10M-row
table in ~10 s — cost is proportional to the delta, not the table.

Into an analytical destination you can also ask for `changelog=True`: instead of
keeping ClickHouse or BigQuery a *replica*, apitap appends **every** operation
with an `_apitap_op` column (`I`/`U`/`D`/`T`, plus `B` for the bootstrap
baseline) and a `<table>__current` view that derives the current state. Nothing
is ever updated or deleted — so ClickHouse never mutates a part and BigQuery
never runs a `MERGE` (a window becomes a load job plus one `INSERT … SELECT`;
it still needs a billed project, since `INSERT` is DML). The log is partitioned
by time (monthly by default; `partition_by`/`order_by` override it), and you
keep the history a replica throws away. Measured **free on the Postgres
lane and 34% faster on the MySQL one**
([ledger](https://github.com/apitap/apitap-lib/blob/main/benchmarks/changelog-cdc.md)).

Multi-table runs share one pipe budget, so peak memory is a single table's ceiling
no matter how many tables you pass. Each table lands atomically and independently:
one failure never poisons its siblings.

The GIL is released for the whole transfer. Errors are `ValueError` for bad input
(unknown table, unsupported type — always at probe time, never mid-copy) and
`RuntimeError` for transfer failures — with `apitap.LockedError` (a
`RuntimeError` subclass) for the one case a scheduler wants to branch on:
another run already holds this destination table. A multi-table run with some
failed tables raises `apitap.MultiTransferError`, whose `.report` lists every
table's outcome; the tables that succeeded are already committed.

**Stopping and watching a run.** A `mode="log_based"` run takes the first
SIGTERM — what Kubernetes, Airflow and systemd send — as a request to land the
window in flight, advance the watermark and exit 0; a second SIGTERM is not
absorbed. `apitap.request_stop()` asks the same from another thread or from a
host that owns its signal handlers. Every run reports progress with no flag: a
rewritten line on a terminal, plain `key=value` lines every 30 s in a container
or DAG log, or one JSON object per line with `APITAP_PROGRESS=json` — rows or
changes, bytes, windows, pipes, and the WAL a replication slot is retaining on
the source ([stopping](https://github.com/apitap/apitap-lib/blob/main/docs/usage.md#stopping-a-run-on-purpose) ·
[progress](https://github.com/apitap/apitap-lib/blob/main/docs/usage.md#progress-while-it-runs)).

**Safe by default.** MySQL connections to any non-loopback host require TLS
(say `ssl-mode=disabled` in the URL to send credentials in clear on purpose);
Postgres refuses a cleartext or MD5 password request on a channel that is not
`sslmode=verify-full`, since a man-in-the-middle can ask for one. A CDC drain
refuses — with the table, the size and the knob — rather than buffering one
source transaction without end, fails a half-open replication socket inside a
silence budget instead of parking forever, and refuses a lost replication slot,
a destination foreign key into a CDC group, or a non-UTF-8 MySQL column before a
row moves. No error message ever echoes a password: a URL that fails to parse is
shown with the secret struck out and the offending character named.

### `apitap.sql()` — Cross-database SQL & live CDC views

Join and aggregate tables across Postgres and MySQL directly in apitap's safe-Rust
engine inside a **256 MB / 0.5 vCPU** container — into a zero-copy Polars/Arrow
DataFrame, a destination table (`dest=`, `table=`), or an incremental CDC view
(`mode="log_based"`):

```python
# One-shot cross-DB join & aggregate (all 22 TPC-H queries supported, exact decimals):
df = apitap.sql(
    """SELECT o_orderpriority, SUM(l_extendedprice * (1 - l_discount)) AS revenue
       FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey
       WHERE l.l_shipdate > DATE '1995-03-15' GROUP BY 1 ORDER BY 1""",
    sources={"pg": "postgres://…", "my": "mysql://…"},
).to_polars()

# Incremental cross-DB SQL view kept up to date from Postgres WAL + MySQL binlog:
apitap.sql(
    """SELECT o.o_orderpriority, COUNT(*), SUM(l.l_extendedprice)
       FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey
       GROUP BY 1""",
    sources={"pg": "postgres://…", "my": "mysql://…"},
    dest="clickhouse://…/analytics",
    table="revenue_by_priority",
    mode="log_based",
)
```

### `apitap.read()` → Arrow / polars

```python
df = apitap.read(src, table="events").to_polars()    # polars DataFrame

# tables BIGGER than RAM: one line, ordinary polars, streaming underneath —
top = (apitap.read(src, table="events").lazy()
       .filter(pl.col("amount") > 100)
       .group_by("status").agg(pl.len())
       .collect(engine="streaming"))

# MySQL reads the same way — and joins ACROSS engines are just polars:
orders = apitap.read("postgres://…", table="orders").lazy()
events = apitap.read("mysql://…", table="events").lazy()
daily = orders.join(events, on="id").group_by("day").agg(pl.len()).collect(engine="streaming")

# land a FILTERED projection straight to Parquet, streaming end to end:
(apitap.read(src, table="events").lazy()
 .filter(pl.col("amount") > 100).select("id", "amount")
 .sink_parquet("events.parquet", compression="zstd"))

apitap.read(src, table="events").to_parquet("events.parquet")  # full-table dump
tbl = apitap.read(src, table="events").to_arrow()              # pyarrow Table
```

The same parallel pipes every transfer route uses feed Rust-side
Arrow column builders; batches cross into Python zero-copy through the Arrow
C stream protocol (`__arrow_c_stream__`), so polars, pyarrow, duckdb and
pandas consume the reader natively — the wheel depends on none of them.
Postgres rides raw binary COPY; MySQL rides its own hand-rolled wire
client — binary-protocol rows decode straight off the socket into the
column builders (no driver, no per-row allocations).
`.lazy()` registers the stream as a polars scan and pushes the query's
COLUMN PROJECTION all the way into the SQL: a query touching 2 of 15
columns makes the server serialize and this side decode only those 2 — and
as of 0.26, the FILTER pushes too: a conservative subset of the predicate
(arithmetic, comparisons, AND/OR) becomes a SQL `WHERE`, so the server
skips serializing rows the query was going to drop (a 50M-row `%3` filter
+ group_by fell from 11.9 s to **7.0 s** on half a core; anything the
translator can't prove safe simply stays a client-side filter). The
compute itself (filter/group/join) stays in polars, and no loop ever
appears in your code. Typed end to end (int16/32/64, float32/64, bool,
decimal128, date32, timestamp µs, utf8, binary); uuid/jsonb/exotics
arrive as text, so every table reads.
Measured on the bench box: 10M rows → polars in **14.9 s** (connectorx
55.9 s, pandas 295 s, same box). In a **0.5 vCPU / 256 MB** container:
ten million Postgres rows stream through in **13.2 s** flat at ~100 MB;
11.8 million MySQL rows (15 columns, string-heavy) stream through in
**29 s at 126 MB** on the same half core — count-style thin scans in
**3.4 s** — where driver-based readers take 51 s for the same drain;
a real `.lazy()` filter + group_by lands in **2.4 s** — and the
same query over FIFTY million rows in **9.9 s** at a flat ~180 MB, tying
raw SQL run inside Postgres itself. The lazy plan also SINKS: 50M rows
filtered and landed as Parquet in **34 s inside that same container**,
row-count-verified against the database. Cross-engine works at scale —
a Postgres-50M × MySQL-50M join (one polars expression, 100M rows,
digit-verified) runs in **165 s on 4 cores**, and two engines extract
CONCURRENTLY: 50M from Postgres + 50M from MySQL, aggregated per day and
joined across engines, **154 s total on the half-core / 256 MB box** —
the Postgres leg hides entirely inside the MySQL scan.
Alternatives, same cage, same query, same digits: plain polars
(`read_database_uri`/connectorx) is OOM-killed at 256 MB — and needs
1–2 GB before it survives at all; ADBC (`iter_batches`) does stream, but
single-connection: **45.2 s where apitap takes 9.9 s** (4–5× across every
shape we measured).
`parallel=1` preserves source order; `cursor=` picks the split column;
`columns=` reads a projection directly.

Full usage guide — connection URLs, per-route type mappings, incremental semantics,
troubleshooting:
[docs/usage.md](https://github.com/apitap/apitap-lib/blob/main/docs/usage.md).

## Roadmap

- [x] The route mesh — Postgres, MySQL, Google Sheets, GitHub files and the
      GitHub API into Postgres, MySQL, ClickHouse, BigQuery, GCS, S3-compatible
      object stores (MinIO, R2, …) and Apache Iceberg
- [x] Incremental sync — `mode="append"` / `mode="merge"` (transactional state table)
- [x] Batch CDC — `mode="log_based"`: log drains on a schedule, every
      operation captured, snapshot-pinned bootstrap, a crash-safe watermark
      committed with the data. **Postgres (logical replication), MySQL and
      MariaDB (binlog) sources**, into Postgres, ClickHouse, MySQL, BigQuery
      or Iceberg; `changelog=True` keeps the whole audit trail instead of a
      replica, and `slots=N` drains a sharded source over N parallel
      replication slots — the MySQL race:
      a 650K-event backlog caught up in **15.6 s on 0.5 vCPU / 256 MB**
      where ape-dts did not converge in 900 s; windows fit a 64 MB container
- [x] Apache Iceberg destination — overwrite/append/row-delta snapshots on any
      REST catalog; watermarks committed as table properties **in the same
      snapshot as the data**; bootstrap from parquet footer stats (picks up
      incremental on tables written by Spark/Trino/pyiceberg too)
- [x] Multi-table and whole-schema transfers under one memory budget
- [x] ClickHouse table engines — `engine=`, `order_by=`, `on_cluster=`
- [x] `apitap.read()` → Arrow / polars / pyarrow / duckdb — zero-copy Arrow C
      stream, 10M → polars 14.9 s (connectorx 55.9 s); `.lazy()` runs ordinary
      polars queries with projection pushdown — 50M rows, filter+group_by,
      0.5 vCPU / 256 MB: 9.1 s; `.to_parquet()` streams a table to a file at
      constant memory; `columns=` for direct projections
- [x] MySQL source for `read()` — a hand-rolled wire client decodes
      binary-protocol rows straight into Arrow, 1.8× a driver-based full
      drain (5.5× on thin scans) at 0.5 vCPU / 256 MB; cross-engine joins
      (MySQL × Postgres) are one ordinary polars expression
- [ ] **3M changes/min of CDC on 0.5 vCPU / 256 MB**, rising by itself when
      the box grows — measured today: 1.90M/min catch-up on a 30-table group;
      the design is written and the levers are measured one at a time
      ([docs/design](https://github.com/apitap/apitap-lib/tree/main/docs/design))
- [ ] `query=` for `read()` (arbitrary SQL, not just tables)
- [ ] Snowflake destination
- [x] aarch64 + macOS arm64 wheels, plus an sdist (0.67.1)

## Claude Code, Gemini CLI, AGY & MCP

Authoring pipelines with an AI coding agent? Install the official zero-secret MCP server (`env:VAR_NAME` credential isolation, offline call/SQL validator, live schema probe) and Agent Skill:

```bash
claude mcp add --scope user apitap -- uvx apitap-mcp
npx skills add apitap/apitap-lib
```

Or feed [`https://apitap.dev/llms.txt`](https://apitap.dev/llms.txt) ([full manual](https://apitap.dev/llms-full.txt)) to any LLM. Guide: [`apitap.dev/docs/llm-tooling`](https://apitap.dev/docs/llm-tooling) · Source: [`github.com/apitap/apitap-mcp`](https://github.com/apitap/apitap-mcp).

## License

MIT. Source: [github.com/apitap/apitap-lib](https://github.com/apitap/apitap-lib).
