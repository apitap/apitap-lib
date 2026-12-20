---
name: apitap
description: >-
  Move tables, incremental deltas, and log_based CDC streams between Postgres,
  MySQL, MariaDB, ClickHouse, BigQuery, S3/MinIO/R2, GCS, Apache Iceberg (REST
  catalog), Google Sheets, and GitHub in one Python call inside bounded memory
  (256 MB / 0.5 vCPU), stream database tables zero-copy into Polars/Arrow/Parquet,
  or execute cross-database SQL joins and aggregations with apitap.sql().
  TRIGGER when: user imports `apitap`, mentions `apitap.transfer`, `apitap.read`,
  or `apitap.sql`, asks to replicate/sync/CDC tables between databases or into
  ClickHouse/Iceberg/BigQuery/S3/Parquet in Python with low memory, or wants to
  join tables across Postgres and MySQL without staging.
license: MIT
compatibility: Python 3.9+, Linux x86_64 / aarch64 & macOS arm64. pip install apitap (latest 0.73.1).
metadata:
  author: apitap
  version: "0.73.1"
  homepage: https://apitap.dev
---

# apitap — Wire-Speed Data Movement, Batch CDC & Cross-DB SQL (`0.73.1`)

`apitap` is a Rust data-movement and cross-database SQL engine with a one-line Python API (`pip install apitap`, zero mandatory Python dependencies). Peak RAM is bounded by `pipes × chunk_bytes` (auto-clamped to cgroup memory limits, designed for `0.5 vCPU / 256 MB` containers), never table size.

## Anti-Hallucination Rules (Read Before Writing Code)

1. **Only 4 top-level entry points exist**: `apitap.transfer(...)`, `apitap.read(...)`, `apitap.sql(...)`, `apitap.request_stop()`.
2. **NEVER invent `dlt` / `Airbyte` / `pandas` kwargs**: `write_disposition=`, `primary_key=`, `batch_size=`, `workers=`, `incremental=`, `credentials=`, and `chunksize=` **do not exist**. Credentials and endpoint params belong in the URL strings (`src`, `dst`).
3. **Pass exactly ONE scope kwarg to `transfer()`**: `table="public.orders"`, `tables=["orders", "items"]` (or `tables={"orders": "log_based", "dim_date": "replace"}`), or `schema="public"`.
4. **Always percent-encode passwords in URLs**: `urllib.parse.quote(pw, safe="")` (`safe=""` encodes `/` as well as `@`, `:`, `?`, `#`).
5. **ClickHouse port is HTTP (`8123` / `8443`), NEVER native TCP (`9000`)**: Do NOT copy `dlt`/`clickhouse-driver` `:9000` URLs; `apitap` streams `RowBinary` over HTTP (`clickhouse://...@host:8123/db`) or HTTPS (`clickhouse+https://...@host:8443/db`).
6. **MySQL & Iceberg Docker TLS defaults**: Off-loopback `mysql://` (including Docker `my:3306`) defaults to `ssl-mode=verify_identity` (append `?ssl-mode=disabled` for plaintext or `?ssl-mode=required` for self-signed). Non-loopback `iceberg://` (including Docker `icecat:8181`) defaults to HTTPS (append `&tls=0` for plaintext HTTP REST catalogs).
7. **Multi-table fan-out lives inside ONE `apitap.transfer(..., tables=[...])` call**: Never spawn per-table Python loops/subprocesses; engine-side fan-out moves 100 tables (`100M rows`) in ~75 s inside `256 MB` RAM.
8. **`apitap.sql()` rules**: Never write `SELECT *` (name explicit columns at every depth), join DB tables on integer keys, avoid `UNION` / window functions / `OFFSET`.

## Decision Tree: Pick the Right Call

```text
1. Copy / sync / CDC tables into a DB, warehouse, S3, or Iceberg → apitap.transfer(src, dst, ...)
   • Full atomic refresh (staging + swap)                        → mode="replace" (default)
   • Append new rows past max(cursor)                            → mode="append", cursor="id"
   • Upsert changed rows into Postgres or Iceberg                → mode="merge", cursor="updated_at"
   • Capture INSERT/UPDATE/DELETE/TRUNCATE via PG WAL / binlog   → mode="log_based" (cron/Airflow, no daemon)
   • Keep append-only CDC audit history in ClickHouse / BigQuery → mode="log_based", changelog=True
2. Stream Postgres, MySQL, or Iceberg (`iceberg://`) into Polars/Arrow/Parquet → apitap.read(src, table=...)
   • Fits in RAM                                                 → .to_polars() / .to_arrow()
   • Larger than RAM (pushes column projection + sparse Range)   → .lazy() ... .collect(engine="streaming")
   • Dump table straight to Parquet in constant 256 MB RAM       → .to_parquet("out.parquet")
3. Join & aggregate across servers (e.g. PG × MySQL, PG × Iceberg/S3 Tables) → apitap.sql(query, sources={"pg": ..., "ice": ...})
   • Return DataFrame / Arrow stream                             → .to_polars() (or pass to DuckDB)
   • Materialize result atomically into a destination table      → dest="clickhouse://...", table="rollup"
   • Maintain incremental cross-DB view via CDC                  → dest=..., table=..., mode="log_based"
```

## Core Patterns & Exact Signatures

### 1. `apitap.transfer()` — Full Load, Incremental & Daemonless Batch CDC

```python
import os
from urllib.parse import quote
import apitap

SRC = f"postgres://app:{quote(os.environ['PG_PASS'], safe='')}@pg.internal:5432/prod?sslmode=require"
DST = f"clickhouse+https://ingest:{quote(os.environ['CH_PASS'], safe='')}@ch.internal:8443/raw"

# Single table full refresh (stages in orders__apitap_staging, swaps atomically)
rep = apitap.transfer(SRC, DST, table="public.orders")

# Scheduled batch CDC across multiple tables (shares 1 replication slot, or N with slots="auto")
try:
    rep = apitap.transfer(
        SRC,
        DST,
        tables=["public.orders", "public.order_items", "public.payments"],
        mode="log_based",
        slots="auto",          # PG multi-table CDC only: concurrent walsender slots
        changelog=False,       # True = append-only _apitap_op history + <table>__current view
    )
    print(f"{rep.rows:,} changes in {rep.elapsed_ms} ms ({rep.parallel} pipes)")
except apitap.LockedError:
    pass  # previous scheduled run still holds destination table; back off cleanly
except apitap.MultiTransferError as err:
    # For bulk multi-table runs: succeeded tables ARE committed; inspect failures:
    for t in err.report.tables or ():
        if t.error:
            print(f"FAILED {t.table}: {t.error}")
```

Exact `transfer()` kwargs: `table=None`, `tables=None`, `schema=None`, `dest_table=None` (single-table only), `parallel=None`, `cursor=None`, `chunk_bytes=None`, `durable=True` (PG dest `UNLOGGED` if `False`), `mode="replace"`, `engine=None`, `order_by=None`, `on_cluster=None` (ClickHouse dest), `partition_by=None`, `changelog=False` (CH/BQ `log_based`), `slots=None` (PG multi-table `log_based`).

### 2. `apitap.read()` — Zero-Copy Wire-to-Arrow / Polars

```python
import apitap
import polars as pl

# Larger-than-RAM aggregation in 256 MB (projection + predicate pushed to SQL)
df = (
    apitap.read(SRC, table="public.events")
    .lazy()
    .filter((pl.col("amount") > 100) & (pl.col("status") == "paid"))
    .group_by("country")
    .agg(pl.len().alias("n"), pl.col("amount").sum().alias("rev"))
    .collect(engine="streaming")
)

# Constant-memory table dump to ZSTD Parquet
rows = apitap.read(SRC, table="public.events", where="created_at >= '2026-01-01'").to_parquet("events.parquet")
```

Exact `read()` kwargs: `table=None` (required; `query=` is not yet enabled), `cursor=None`, `parallel=None` (`1` preserves row order), `columns=None`, `where=None`. Consume each `Reader` instance **once**.

### 3. `apitap.sql()` — Cross-Database SQL in 256 MB

```python
import apitap

SOURCES = {
    "pg": "postgres://ro:pass@pg.internal:5432/shop?sslmode=disable",
    "my": "mysql://ro:pass@my.internal:3306/crm?ssl-mode=disabled",
}

df = apitap.sql("""
    SELECT c.country, COUNT(*) AS orders, SUM(o.amount) AS revenue
    FROM pg.orders o
    INNER JOIN my.customers c ON o.customer_id = c.id
    WHERE o.created_at >= TIMESTAMP '2026-01-01 00:00:00'
    GROUP BY c.country
    ORDER BY revenue DESC
    LIMIT 20
""", sources=SOURCES).to_polars()
```

Exact `sql()` kwargs: `sources: dict[str, str]`, `dest: str | None = None`, `table: str | None = None`, `mode: str | None = None` (`None`, `"replace"`, or `"log_based"`).

## Deep-Dive References (Load on Demand)

- Connection URLs (Iceberg REST, S3/MinIO/R2, BigQuery, GCS, ClickHouse, Sheets, GitHub), CDC server setup, and env vars → [url-schemes-and-cdc.md](references/url-schemes-and-cdc.md)
- `apitap.sql()` supported grammar, refused-query rewrites, and `apitap.read()` pushdown details → [sql-and-read.md](references/sql-and-read.md)
- If the `apitap` MCP server (`apitap-mcp`) is active, use `apitap_validate_call`, `apitap_inspect_source` (with `env:VAR_NAME` so secrets stay out of chat), `apitap_run_sql`, and `apitap_inspect_state`.
