<h1 align="center" style="border-bottom: none">
  <a href="https://apitap.dev" target="_blank">
    <img alt="apitap" src=".github/assets/apitap-mark.svg" width="108" />
  </a>
  <br />
  apitap
</h1>

<p align="center">
  <strong>Move tables, stream log-based CDC, and run cross-DB SQL in bounded memory.</strong>
  <br />
  A safe-Rust data movement engine with a one-line Python API — designed to run cleanly inside <code>0.5 vCPU / 256 MB</code>.
</p>

<p align="center">
  <a href="https://pypi.org/project/apitap/">
    <img alt="PyPI" src="https://img.shields.io/pypi/v/apitap?style=flat-square&color=E2490B&label=PyPI" />
  </a>
  <a href="https://pepy.tech/projects/apitap">
    <img alt="Downloads" src="https://img.shields.io/pypi/dm/apitap?style=flat-square&color=57534E&label=downloads" />
  </a>
  <a href="https://github.com/apitap/apitap-lib/blob/main/LICENSE">
    <img alt="License" src="https://img.shields.io/badge/license-MIT-57534E?style=flat-square" />
  </a>
  <a href="https://apitap.dev">
    <img alt="Docs" src="https://img.shields.io/badge/docs-apitap.dev-1C1917?style=flat-square" />
  </a>
</p>

<p align="center">
  <a href="#quickstart">Quickstart</a> ·
  <a href="#how-it-works">How it works</a> ·
  <a href="#benchmarks">Benchmarks</a> ·
  <a href="#connectors">Connectors</a> ·
  <a href="#byoc-cloud-optional">BYOC Cloud</a> ·
  <a href="https://apitap.dev/lab">Live Sandbox</a> ·
  <a href="docs/usage.md">Docs</a>
</p>

<br />

<p align="center">
  <a href="https://apitap.dev">
    <img width="1440" alt="apitap v0.73.3 architecture: 7 live sources including PostgreSQL, MySQL, Amazon S3 Tables & Iceberg, ClickHouse, Sheets and GitHub through apitap-core (Rust, 0.5 vCPU / 256 MB) running natively on AWS Fargate, Google Cloud Run, Cloudflare Containers and Docker" src=".github/assets/apitap-architecture.svg" />
  </a>
</p>

---

## What apitap replaces

Most teams don't need four distributed systems just to replicate Postgres or MySQL into a warehouse or Apache Iceberg.

| | Typical CDC / Ingestion Stack | apitap |
|---|---|---|
| **Components** | Debezium + Kafka + Flink/Spark + Orchestrator | One Python call (`pip install apitap`) or one Docker container |
| **Memory footprint** | 8–64 GB RAM (JVM workers & brokers) | Flat **`256 MB`** (planned from container cgroup limits) |
| **How rows move** | Row-by-row JSON / JDBC / Python objects | Native binary wire (`COPY`, `RowBinary`, binlog, WAL, ZSTD Parquet) |
| **Operational state** | Brokers, topics, local checkpoints | Zero daemon, zero local state files; watermarks live in the destination |

> **Try it in a browser:** [apitap.dev/lab](https://apitap.dev/lab) runs the published PyPI wheel next to `ingestr` and `dlt` inside a `0.5 vCPU / 256 MB` box with live row-count verification.

---

## Quickstart

```bash
pip install apitap
```

### 1. Sync a table (full refresh or incremental)

```python
import apitap

PG = "postgres://user:pass@pg-host:5432/shop"
CH = "clickhouse://default:pass@ch-host:8123/analytics"

# Full refresh — parallel pipes, staging table, atomic swap
report = apitap.transfer(PG, CH, table="public.events")
print(f"{report.rows:,} rows in {report.elapsed_ms} ms over {report.parallel} pipes")

# Incremental — only rows past the destination's watermark
apitap.transfer(PG, CH, table="public.events", mode="append", cursor="id")
```

### 2. Log-based CDC (Postgres WAL & MySQL binlog)

The first call bootstraps from a consistent snapshot; every subsequent call drains only the changes and commits atomically.

```python
# Multiple tables share one replication slot and one memory budget
apitap.transfer(PG, CH, tables=["orders", "customers", "payments"], mode="log_based")

# Works across warehouses & lakehouses with the same call
apitap.transfer(PG, "bigquery://my-project/raw?credentials=/path/key.json",
                tables=["orders", "customers"], mode="log_based")
apitap.transfer(PG, "iceberg://catalog:8181/lake?warehouse=s3://lake/wh&endpoint=http://minio:9000",
                table="public.orders", mode="log_based")
```

### 3. Cross-database & Apache Iceberg SQL without staging

Join Postgres, MySQL, ClickHouse, and **Amazon S3 Tables / Apache Iceberg** directly in Rust inside `256 MB` (`$0` Athena scan fees) — into a DataFrame, a destination table, or a live incremental CDC view.

```python
df = apitap.sql("""
    SELECT c.tier, SUM(e.amount) AS revenue
    FROM s3t.orders_100m e
    JOIN pg.customers c ON e.customer_id = c.id
    WHERE e.id BETWEEN 45000001 AND 55000000
    GROUP BY c.tier
""", sources={"s3t": S3_TABLES_ICEBERG_URL, "pg": PG}).to_polars()
```

### 4. Stream large tables into Polars, DuckDB, or Parquet

```python
import polars as pl

# Zero-copy Arrow C Stream with projection & filter pushdown
summary = (
    apitap.read(PG, table="public.events")
    .lazy()
    .filter(pl.col("amount") > 100)
    .group_by("status").agg(pl.len())
    .collect(engine="streaming")
)

# Constant-memory Parquet export
apitap.read(PG, table="public.events").to_parquet("events.parquet")
```

Schedule any of these from cron, Airflow, Dagster, or Kubernetes — the Python GIL is released for the entire run.

---

## How it works

apitap stays fast on small machines for three straightforward reasons:

1. **Native wire formats end-to-end.** Instead of decoding every row into Python or JSON objects, `apitap-core` (safe Rust, `#![forbid(unsafe_code)]`) reads Postgres binary `COPY`, MySQL binary wire, logical WAL, and binlog frames and transcodes them in-flight into `RowBinary`, binary `COPY`, or ZSTD Parquet.
2. **Memory planned from cgroups, never table size.** Before opening pipes, apitap reads your container's CPU and memory cap and sizes its worker count and recycled buffer pool to fit comfortably below it — so a `256 MB` container moves `100 GB` tables without OOM.
3. **Atomic publication & exact parity.** Bulk loads write to a staging table, verify counts, and swap atomically (`EXCHANGE TABLES`, `RENAME`, or Iceberg snapshot commit). Log-based CDC tracks watermarks in the destination so retries never double-count or drop rows.

---

## Benchmarks

Every result below was measured on the published PyPI wheel inside strict **`--cpus=0.5 --memory=256m`** containers and validated for exact row-count and checksum parity against the source.

### Live Production Stress-Test (`v0.69.8` & `v0.69.9`, GCP Spot + NVMe)

<p align="center">
  <a href="https://apitap.dev/articles/weekend-to-3-73m-cdc-and-732m-rows-on-half-a-core">
    <img width="1440" alt="apitap live production stress-test proof: 3.73M CDC rows/s peak and 731.97M rows in 5 minutes across 20 ClickHouse tables, plus BigQuery heavy 15-col JSONB CDC with 0 CTAS inside 0.5 vCPU / 256 MB" src=".github/assets/apitap-live-soak.svg" />
  </a>
</p>

### Head-to-Head vs Rivals (`0.5 vCPU / 256 MB`)

<p align="center">
  <img width="1440" alt="apitap benchmark comparison inside 0.5 vCPU / 256 MB across log-based CDC, Apache Iceberg bulk load, and 10M cross-DB SQL join" src=".github/assets/apitap-benchmarks.svg" />
</p>

| Workload (`0.5 vCPU / 256 MB`) | apitap | Peak RAM | Notes |
|---|---:|---:|---|
| **Amazon S3 Tables SQL (`100M × 50M` & 4-Way Multi-JOIN)** *(AWS Fargate `ap-southeast-2`, `v0.73.3`)* | **`45.31 s`** (`10.08 s` pruned) | `62–191 MiB` | `11/11` queries (`S1`–`S9`, up to `100M × 50M × 1M × 100K` in `52.06 s`) bit-exact, `0 OOM`, `26.1×` manifest pruning, `$0` Athena · [Read report](https://apitap.dev/articles/100-million-rows-amazon-s3-tables-sql-and-cdc-in-256mb-fargate) |
| **AWS Fargate 100M Dual-Engine Bootstrap + CDC → S3 Tables** *(1 Agent, `0.5c / 256m`)* | **`46.9 s`** (`2.13M/s`) / **`1.54M/s`** peak | `6.2` / `243 MiB` | `50M PG + 50M MySQL` bootstrap + `145.1M` CDC rows verified `10/10` bit-exact, Zero-Key IAM Task Role + `21.1 s` In-VPC SQL join |
| **Postgres TLS + MySQL → ClickHouse CDC** *(5-min soak)* | **`3.73M rows/s` peak** | `14–73 MiB` | `731.9M` rows across 20 tables (`20/20` bit-exact, `0 OOM`) · [Read report](https://apitap.dev/articles/weekend-to-3-73m-cdc-and-732m-rows-on-half-a-core) |
| **MySQL → Apache Iceberg CDC** *(1M × 15 wide)* | **`0.47 s`** (`2.12M/s`) | `55.5 MB` | `10/10` memory gate (`0 OOM`), `1.62M/s` over TLS; DuckDB, PyIceberg & `dlt` OOM or lack CDC |
| **MySQL → ClickHouse CDC** *(1M × 15 wide)* | **`0.82 s`** (`1.22M/s`) | `61.6 MB` | `107×` faster than `ape-dts`; `ingestr` & Debezium OOM/fail |
| **Postgres → ClickHouse CDC** *(1M × 15 wide)* | **`1.66 s`** (`602K/s`) | `61.2 MB` | `49×` vs `ape-dts`, `118×` vs `PeerDB`; `walshadow` & `dlt` OOM |
| **Postgres → Apache Iceberg** *(10M × 15 wide)* | **`9.94–12.61 s`** (`0.79M–1.01M/s`) | `111–119 MB` | `6.5–15.7×` faster than `DuckDB 2.0.1`, `ingestr v1.1.103` & `PyIceberg` even at `512 MB–1 GB`; all rivals OOM/timeout at `256 MB` |
| **Postgres → BigQuery** *(10M × 15 bulk / 4-table JSONB CDC)* | **`19.65 s`** / **`53.08 s`** | `120` / `184 MB` | Free load jobs; native load-time PK clustering (`0` CTAS rewrites) |
| **Cross-DB SQL (`5M PG × 5M MySQL` join)** | **`2.96 s`** | `69.5 MB` | `7.0×` faster than DuckDB; 22Q TPC-H SF=1.0 in `31.94 s` (`155 MB`) |

<details>
<summary><strong>Full benchmark breakdown &amp; honest caveats</strong></summary>

#### Additional Measured Routes (`0.5 vCPU / 256 MB`)

| Workload | apitap | Peak RAM | Best rival in the same 256 MB box |
|---|---:|---:|---|
| **MySQL → ClickHouse** *(10M × 15 OLTP)* | `5.53 s` (`1.81M rows/s`) | `75.0 MB` | — |
| **MySQL → ClickHouse** *(11.8M × 15 wide, 4.86 GB)* | `18.23 s` (`31.93 s` TLS) | `82.5 MB` | `mysql \| clickhouse-client` `249.8 s` (`13.7×`) · `ingestr` `384.6 s` (`21.1×`) · `Sling` `1,038.9 s` (`57×`) |
| **MySQL → ClickHouse** *(100 tables × 1M, 41.3 GB)* | `2m 43s` (one call) | `82.0 MB` | — |
| **MySQL → Apache Iceberg** *(11.8M × 15 wide)* | `17.86–18.24 s` (`25.59 s` TLS) | `137–140 MB` | `DuckDB 2.0.1`, `ingestr v1.1.103`, `PyIceberg + ConnectorX`, `dlt 1.33.0` all OOM/timeout at `256 MB` (`9.9–10.2×` slower even at `512 MB–1 GB`) |
| **Postgres → ClickHouse** *(232M rows, 101 GB)* | `8m 57s` (`30.3 s` on 3 hosts) | `170.8 MB` | `ingestr` & `dlt + pyarrow` OOM in ~21 s |
| **Live CDC Cross-DB SQL View** *(300K mutations)* | `0.55–0.59 s` | `70.2 MB` | Incremental WAL/binlog view, zero staging DB |
| **Polars Streaming (`read().lazy()`)** *(50M rows)* | `9.9 s` | `~180 MB` | `ADBC` `45.2 s` · `polars + connectorx` OOM |

#### What these numbers do not show
- Headline benchmarks run on the published `manylinux_x86_64` PGO wheel (`CPython >= 3.9`, `abi3`); `manylinux_aarch64` and macOS `arm64` wheels are built and unit-tested in CI.
- High-throughput CDC runs assume clean VPC-local or loopback bandwidth; cross-region public internet links are network-bound rather than engine-bound.
- If a workload underperforms or a number looks off, [open an issue](https://github.com/apitap/apitap-lib/issues) — this engine has been improved by its own bug reports more than once.

</details>

---

## Connectors

| System | Source | Destination | `replace` | `append` / `merge` | `log_based` CDC | `apitap.sql()` |
|---|:---:|:---:|:---:|:---:|:---:|:---:|
| **PostgreSQL** (`postgres://`) | ✅ | ✅ | ✅ | ✅ / ✅ | ✅ | ✅ |
| **MySQL / MariaDB** (`mysql://`) | ✅ | ✅ | ✅ | ✅ / — | ✅ | ✅ |
| **ClickHouse** (`clickhouse://`) | ✅ | ✅ | ✅ | ✅ / — | ✅ *(dest)* | ✅ |
| **Apache Iceberg** (`iceberg://`) | ✅ *(`read()` & `sql()`)* | ✅ | ✅ | ✅ / ✅ | ✅ *(PG, MySQL & MariaDB)* | ✅ |
| **Google BigQuery** (`bigquery://`) | — | ✅ | ✅ | ✅ / — | ✅ *(dest, 0 CTAS)* | — |
| **S3 / MinIO / R2** (`s3://`) | — | ✅ | ✅ | — | — | — |
| **Google Cloud Storage** (`gcs://`) | — | ✅ | ✅ | — | — | — |
| **Polars / Arrow / DuckDB / Parquet** | — | ✅ (`read()`) | ✅ | — | — | ✅ |
| **Google Sheets & GitHub** | ✅ | — | ✅ | ✅ *(GitHub API)* | — | — |

> **Cloud & self-hosted Iceberg catalogs supported natively (`v0.73.3`):** **AWS S3 Tables** (`SigV4` + vended credentials + Zero-Key ECS/Fargate Task Role), **AWS Glue Iceberg REST**, **GCP BigLake (`gs://` + ADC)**, **Snowflake Open Catalog** (`OAuth2 client_credentials`), **Databricks Unity Catalog**, **Cloudflare R2 Data Catalog**, **Lakekeeper**, **Apache Polaris**, and **Nessie**.

---

## BYOC Cloud (Optional)

Need a lightweight UI to manage 24/7 CDC pipelines, live parity checks, WAL disk caps, and In-VPC PII redaction without database credentials leaving your network?

Sign in at **[apitap.dev/cloud](https://apitap.dev/cloud)**, generate a workspace token, and pair one outbound-only `256 MB` container in your VPC:

```bash
docker run -d --name apitap-vpc-agent --restart unless-stopped \
  --cpus=0.5 --memory=256m --memory-swap=256m \
  -e APITAP_AGENT_ID="prod-vpc-01" \
  -e APITAP_TOKEN="<workspace-token>" \
  -e APITAP_CONTROL_PLANE="https://apitap.dev/cloud/api" \
  ghcr.io/apitap/agent:latest
```

---

## AI Agents & MCP

If you use **Claude Code, Cursor, Codex, Gemini CLI, or Antigravity**, apitap provides first-class tooling:

- **MCP Server:** `uvx apitap-mcp` ([`apitap/apitap-mcp`](https://github.com/apitap/apitap-mcp))
- **Agent Skill:** `npx skills add apitap/apitap-lib`
- **LLM Docs:** [`apitap.dev/llms.txt`](https://apitap.dev/llms.txt)

---

## Documentation & Reference

Full technical documentation lives in `docs/`:

- [`docs/usage.md`](docs/usage.md) — connection URLs, TLS defaults, ClickHouse DDL options, Iceberg settings, environment variables, and troubleshooting
- [`docs/sql.md`](docs/sql.md) — `apitap.sql()` syntax, join execution, pushdown rules, and incremental CDC views
- [`docs/failure-modes.md`](docs/failure-modes.md) — atomic swaps, watermarks, replication slots, and recovery guarantees
- [`docs/stability.md`](docs/stability.md) — cross-database type mapping matrix and compatibility notes

<details>
<summary><strong>Connection URL quick reference</strong></summary>

| Scheme | Example URL | Notes |
|---|---|---|
| `postgres://` | `postgres://user:pass@host:5432/db?sslmode=verify-full` | TLS required off-loopback; `sslrootcert=` supported; unqualified tables default to `public.` |
| `mysql://` | `mysql://user:pass@host:3306/db?ssl-mode=verify_identity` | MySQL 8.x & MariaDB; TLS required off-loopback (`?ssl-mode=disabled` to opt out) |
| `clickhouse://` | `clickhouse://user:pass@host:8123/db` | Use `clickhouse+https://` for TLS; sets `wait_end_of_query=1` and UTC session |
| `iceberg://` | `iceberg://host:8181/ns?warehouse=s3://bucket/wh&endpoint=...` | REST catalog (v2), adaptive dictionary + ZSTD Parquet; optional `token=`, `int_encoding=delta` |
| `bigquery://` | `bigquery://project/dataset?credentials=/path/key.json` | Bulk uses free load/copy jobs; CDC uses native load-time PK clustering (`0` CTAS) |
| `s3://` | `s3://bucket/prefix?format=parquet&endpoint=...` | Native Rust SigV4 (AWS, MinIO, R2, OVH, Scaleway); no AWS SDK |
| `gcs://` | `gcs://bucket/prefix?format=parquet&credentials=/path/key.json` | Composed `.csv.gz` or ZSTD Parquet parts |

Percent-encode special characters (`@ / ? # : [ ]`) in passwords with `urllib.parse.quote(password, safe='')`. apitap never logs passwords.

</details>

<details>
<summary><strong>Python API signatures</strong></summary>

```python
apitap.transfer(
    src, dst, table=None, *,
    tables=None, schema=None, dest_table=None,
    mode="replace",       # "replace" | "append" | "merge" | "log_based"
    cursor=None, parallel=None, chunk_bytes=None, durable=True,
    engine=None, order_by=None, on_cluster=None, partition_by=None,
    changelog=False, slots=None,
) -> TransferReport

apitap.read(
    src, table=None, *,
    cursor=None, parallel=None, columns=None, where=None,
) -> Reader  # .to_polars() | .to_arrow() | .to_pandas() | .lazy() | .batches() | .to_parquet()

apitap.sql(
    query, *, sources: dict[str, str],
    dest=None, table=None, mode=None,
) -> SqlResult | TransferReport
```

</details>

<details>
<summary><strong>Recent releases (<code>v0.69.0</code> – <code>v0.73.4</code>)</strong></summary>

- **`v0.73.4`** — Zero-ArrowBatch fused Iceberg/S3 Tables SQL engine (`try_probe_direct_agg_from_iceberg`, L2-resident 2-bit/4-bit `StarDimLookup`, slice-batch dictionary `try_build_direct_from_iceberg`, `Direct4` nibble build maps, pooled `RangeBufPools`, and 64-bit fast Snappy decode): up to `10×` faster across 1.1B-row / 145 GB 15-column Amazon S3 Tables analytical & 4-way star-join workloads inside `0.5 vCPU / 256 MiB` AWS ECS Fargate (`0` OOM, 100% bit-exact); paired with `ghcr.io/apitap/agent:0.75.5`.
- **`v0.73.3`** — Iceberg v2 SQL manifest `WHERE` pushdown (`26.1×` faster filtered scan on 100M Amazon S3 Tables: `10.08 s`), metadata-only `ice_read::key_range`, and out-of-core multi-pass key-range joins unlocking `100M × 50M` (`45.31 s` / `120.52 s`) & `100M × 50M × 1M × 100K` (`52.06 s`) inside `0.5 vCPU / 256 MiB` AWS ECS Fargate (`0` OOM); paired with `ghcr.io/apitap/agent:0.75.4` auto-`LIMIT` preview guard and `apitap-mcp==0.73.3`.
- **`v0.73.0` – `v0.73.2`** — Native streaming `iceberg://` source for `apitap.read()` & `apitap.sql()` (sparse HTTP Range Parquet projection, v2 equality/position deletes, OAuth2 `client_credentials` auto-refresh), multi-table Iceberg CDC idle watermark & PG slot LSN clamp fixes, and explicit `Content-Length` GCS uploads.
- **`v0.72.0`** — Production-grade Iceberg v2 CDC inside `0.5 vCPU / 256 MB`: automatic schema evolution (`ADD`/`DROP`/re-add/safe-widen), composite PKs + TOAST refetch, 1-commit batched multi-window drains, and O(ncols)-RAM v2 manifest min/max bounds & counts.
- **`v0.70.0` – `v0.71.0`** — Cloud Iceberg REST catalogs (AWS S3 Tables, AWS Glue, GCP BigLake, Snowflake Open Catalog, Databricks Unity, Cloudflare R2) + native zero-key AWS ECS/Fargate Task Role, EKS Pod Identity & GCP Metadata Server ADC.
- **`v0.69.11`** — Direct wire-to-Parquet Iceberg showdown (`FastSnappy` 4K, L2-hot page sealing, cross-RG `ByteDict`): `6.5–15.7×` faster than DuckDB 2.0.1, `ingestr`, and `PyIceberg` while running inside `256 MB`.
- **`v0.69.10`** — MySQL & MariaDB → Apache Iceberg `log_based` CDC: **2.11M–2.12M changes/s** (`0.472–0.474 s` median, best `2.23M/s`, `55.5–58.1 MB` peak, `1.62M/s` over TLS) on `1M × 15` wide mutations inside `0.5 vCPU / 256 MB` (`10/10` memory gate, `0 OOM`).
- **`v0.69.9`** — Bounded-memory BigQuery multi-table CDC (`184.5 MiB` peak), native load-time PK clustering (`0` CTAS rewrites), and zero-byte-billed `__TABLES__` parity polling.
- **`v0.69.8`** — O(1)-RAM (`~530 KiB`) Two-Pointer Streaming PK Anti-Diff (`pgsnap` up to 1B rows): **3.73M CDC rows/s peak** and **731.9M rows in 5 min** (`20/20` bit-exact, `0 OOM`).
- **`v0.69.7`** — BigQuery `4.06×` speed round (`19.65 s` for 10M × 15) + adaptive chunked `pgsnap` Postgres CDC (`7.86×` faster).
- **`v0.69.6`** — ClickHouse 26.x parenthesized `sorting_cols()` zero-DELETE `ReplacingMergeTree` fix (`3.1×` live CDC speedup).
- **`v0.69.5`** — Postgres TLS `log_based` CDC `388×` receive fix (`read_into_window`) + continuous 10 s `standby_status` keepalives.
- **`v0.69.4`** — Safe-Rust direct-wire `apitap.sql()` engine & live CDC views (`31.94 s` 22Q TPC-H, `7.0×` vs DuckDB on 10M join).
- **`v0.69.3`** — MySQL & Postgres CDC catch-up speed round (`1.22M` & `602K changes/s` in `0.5 vCPU / 256 MB`).
- **`v0.69.2`** — Direct wire-to-Parquet Iceberg & S3 (`1.01M rows/s` PG → Iceberg, `626K rows/s` MySQL → Iceberg).
- **`v0.69.1`** — MySQL → ClickHouse `RowBinary` rewrite (`1.81M rows/s`, `75 MB` peak; `100 tables × 1M` in `2m 43s`).
- **`v0.69.0`** — Apache Iceberg & shared Parquet speed round (`3.9×` faster `replace`, `ctid` page spans, spec decimals).

</details>

---

## Roadmap

- **In progress:** Pushing bulk **Postgres & MySQL → Apache Iceberg** past `1.5M rows/s` on 15-column wide tables inside `0.5 vCPU / 256 MB`, and expanding out-of-core embedded query capabilities.
- **Upcoming:** Snowflake destination connector, Apache Iceberg v3 deletion vectors, and automated Iceberg compaction telemetry in [apitap.dev/cloud](https://apitap.dev/cloud).

---

## Development & License

Built in safe Rust (`crates/apitap-core`) and PyO3/maturin (`py-apitap`).

```bash
cargo test --lib -p apitap-core
maturin develop --release -m py-apitap/Cargo.toml
```

Released under the **[MIT License](LICENSE)**.
