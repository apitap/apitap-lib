# 1.1 Billion-Row (`145.03 GB` Parquet, 15 Heavy Columns) Amazon S3 Tables Showdown in `0.5 vCPU / 256 MiB` AWS Fargate: ApiTap `0.73.3` vs DuckDB `2.0.1` vs Polars `2.2.0`

> [!IMPORTANT]
> **On `1,101,101,000` rows (`145.03 GB` / `135.07 GiB` compressed ZSTD Parquet, `~323 GB` raw — `566×` larger than RAM) inside a kernel-enforced `0.5 vCPU / 256 MiB` (`268,435,456` bytes) AWS ECS Fargate container:**
> - **ApiTap `0.73.3`:** **`8 / 8` PASSED 100% BIT-EXACT (`4 / 4` JOINs PASSED, `0` OOM)**, peak RSS **`61.5 – 209.0 MiB`**, total compute for all 8 queries = **`$0.0415`** (`B6` `1B × 100M` full-span JOIN = **`17.52 min`**, `117.1 MiB` RSS, **`$0.0086`**).
> - **DuckDB `2.0.1` (optimized `110MB`/`160MB` + `preserve_insertion_order=false` + `50 GiB` SSD spill):** **`3 / 8` PASSED (`0 / 4` JOINs PASSED)** — **faster than ApiTap on single-table pruned slices (`B2` `37.2s`, `B3` `32.2s`)**, but hit **OOM on all 4 joins** (`failed to allocate data of size 128.0 MiB` / Linux cgroup `exit -9`).
> - **Polars `2.2.0` (optimized lazy `scan_iceberg` + `engine="streaming"` + `60 GiB` SSD spill):** **`3 / 8` PASSED (`0 / 4` JOINs PASSED)** — **blazing fast on single-table global agg (`B4` `47.29s`) and pruned Top-K (`B3` `20.20s`)**, but hit **instant Linux cgroup OOM-kill (`exit -9` in `4.7–8.1 s`) on all 4 joins and `B2`**.

---

## 1. Dataset (`1,101,101,000` Rows, 15 Heavy Production Columns — Exact Iceberg Snapshot Bytes)

All three engines queried the **exact same 5 real Amazon S3 Tables** in `ap-southeast-2` (`apitap-fg-1b-15col-0733`, `icebergCompaction` disabled):

| Table (`bench.*`) | Rows | Cols | Key Production Columns | Parquet Files | Exact Compressed Parquet Size |
|---|---:|---:|---|---:|---:|
| **`orders_1b`** | `1,000,000,000` | **15** | `BIGINT`×3, `INT`, `status`, `currency`, `payment_channel`, `BOOLEAN`, `3×NUMERIC`, `TIMESTAMPTZ`, unique `UUID` (`trace_uuid`), 28-char high-entropy `merchant_ref`, ~115B unique `JSONB` (`payload_json`) | `400` | **`123.66 GiB` (`132.78 GB`)** |
| **`orders_100m`** | `100,000,000` | **15** | **`id = 10*g - ((g-1)%10)` spanning `10..999,999,991` (FULL 1B key space — ZERO skipped files in `orders_1b`!)**, `grp_1000`, `payout_rail`, `is_settled`, `3×NUMERIC`, `TIMESTAMPTZ`, unique `UUID`, `gateway_ref`, `audit_json` | `80` | **`11.40 GiB` (`12.24 GB`)** |
| **`users_1m`** | `1,000,000` | `4` | `id`, `tier`, `country`, `email` | `8` | `12.50 MiB` |
| **`products_100k`** | `100,000` | `4` | `id`, `category`, `sku`, `unit_price` | `8` | `1.27 MiB` |
| **`regions_dim`** | `1,000` | `3` | `id`, `zone`, `region_name` | `8` | `0.01 MiB` |
| **Total (5 Tables)** | **`1,101,101,000`** | **15-col facts** | **`~323 GB` raw wire (`566×` container RAM)** | **`504`** | **`135.07 GiB` (`145.03 GB`)** |

---

## 2. Fairness Disclosures & Rival Optimizations

Every engine ran in its own dedicated isolated AWS ECS Fargate task in `ap-southeast-2` with identical compute & memory caps (`cpu: 512` = `0.5 vCPU`, hard kernel cgroup memory cap `256 MiB` = `268,435,456` bytes, Zero-Key IAM Task Role), and each rival received its **best documented out-of-core configuration + `60 GiB` local ephemeral SSD spill disk**:
- **ApiTap `0.73.3`** (`f6796a8ebd20493381a6263c4fef2f6a`): `APITAP_MEM_LIMIT_MB=256`, `APITAP_DEBUG` unset, default 8 parallel S3 read pipes (`20 GiB` default disk, zero disk spill used).
- **DuckDB `2.0.1`** (`26479049b5074fb5affaf4127152e399`): Native `ATTACH ... (TYPE iceberg, ENDPOINT_TYPE s3_tables)`, extensions pre-installed before timed runs, `SET threads = 2`, `SET preserve_insertion_order = false`, `SET temp_directory = '/tmp/spill'`, `SET max_temp_directory_size = '50GiB'`, tested at `memory_limit = '160MB'` with **automatic retry at `memory_limit = '110MB'`** whenever `160MB` hit a kernel cgroup OOM-kill (`exit -9`). Fast queries (`B1`–`B3`) ran `n = 3`.
- **Polars `2.2.0` + `pyiceberg 0.11.1`** (`17dbbe6a0eb141d4b730978e5cd5897f`): Dependencies pre-installed via a separate `768 MiB` initContainer so `pip install` never touched Polars' `256 MiB` container; `POLARS_MAX_THREADS=2`, `POLARS_TEMP_DIR=/tmp/spill` (`60 GiB` SSD), lazy `pl.scan_iceberg(catalog.load_table(...))` with explicit minimal `.select([...])` column projection & `.filter(...)` pushdown BEFORE joins/aggs, executed with `.collect(engine="streaming")`. Fast queries (`B1`–`B3`) ran `n = 3`.
- **CPU-quota disclosure:** Inside a `0.5 vCPU` quota cage, wall time and CPU-seconds are a single measurement; we report wall time once per query.

---

## 3. Complete Head-to-Head Results (`0.5 vCPU / 256 MiB` AWS Fargate)

| Query | Workload on Real Amazon S3 Tables (`145.03 GB` Parquet) | **ApiTap `0.73.3`** *(Time · Peak RSS)* | **DuckDB `2.0.1`** *(Tuned `110MB/160MB` + 50GiB SSD)* | **Polars `2.2.0`** *(Lazy `engine="streaming"` + 60GiB SSD)* |
|---|---|---|---|---|
| **`B1`** | `1B` Preview `LIMIT 101` (all 15 wide cols `UUID+JSONB`) | **`1.09 s`** · **`89.4 MiB`** *(PASS)* | `4.28 s` med (`3.29–4.37s`) · `246.0 MiB` *(PASS)* | `1.82 s` med (`1.80–1.84s`) · `200.9 MiB` *(PASS)* |
| **`B2`** | `1B` Pruned `50M`-row Slice (`450M..500M`, `COUNT+SUM`) | `88.55 s` (`1.48m`) · **`63.3 MiB`** *(PASS)* | **`37.22 s`** med (`32.8–38.8s`, `110MB`; `160MB` OOM) · `246.0 MiB` *(PASS)* | **OOM-KILL (`exit -9`)** in `8.09 s` (`256.0 MiB`) |
| **`B3`** | `1B` Pruned `20M`-row Wide 13-Col Top-K (`UUID+JSONB`) | `57.70 s` (`0.96m`) · **`145.7 MiB`** *(PASS)* | `32.15 s` med (`30.9–33.3s`, `110MB`; `160MB` OOM) · `246.0 MiB` *(PASS)* | **`20.20 s`** med (`19.8–21.2s`) · `256.0 MiB` *(PASS)* |
| **`B4`** | Full **`1,000,000,000`-Row** Global Agg (`COUNT`, `SUM`, `MIN`, `MAX`, **0 pruning**) | `1,043.15 s` (`17.39m`) · **`61.5 MiB`** *(PASS)* | **FAIL** (`160MB` OOM-kill `535s`; `110MB` HTTP timeout `683s`) | **`47.29 s`** (`0.79m`) · `255.9 MiB` *(PASS — **22× faster!**)* |
| **`B5`** | Full **`1B × 1M × 100K`** 3-Way Star JOIN (`1B` matched) | **`689.78 s` (`11.50m`)** · **`79.6 MiB`** *(PASS)* | **OOM-KILL (`exit -9`)** (`160MB`: `67.2s`; `110MB`: `150.2s`) | **OOM-KILL (`exit -9`)** in `4.65 s` (`255.9 MiB`) |
| **`B6`** | **HEADLINE: `1B × 100M` Full-Span JOIN** (`145.03 GB`, **0 skipped files**, 3× `SUM`) | **`1,050.96 s` (`17.52m`)** · **`117.1 MiB`** *(PASS · **$0.0086**)* | **OOM** (`160MB`: cgroup kill `26.3s`; `110MB`: `failed to allocate 128.0 MiB` in `82.3s`) | **OOM-KILL (`exit -9`)** in `4.67 s` (`255.9 MiB`) |
| **`B7`** | **`1B × 100M`** Full-Span `1,000`-Group Multi-Pass JOIN | **`1,318.96 s` (`21.98m`)** · **`209.0 MiB`** *(PASS)* | **OOM** (`160MB`: cgroup kill `41.5s`; `110MB`: `failed to allocate 128.0 MiB` in `71.9s`) | **OOM-KILL (`exit -9`)** in `5.08 s` (`256.0 MiB`) |
| **`B8`** | **4-Way Monster `1B × 100M × 1M × 100K`** Full-Span JOIN | **`801.74 s` (`13.36m`)** · **`134.6 MiB`** *(PASS)* | **OOM** (`160MB`: cgroup kill `24.4s`; `110MB`: `failed to allocate 128.0 MiB` in `76.7s`) | **OOM-KILL (`exit -9`)** in `5.09 s` (`256.0 MiB`) |
| **Score** | **Total Passed / JOINs Passed / OOM Count** | **`8 / 8` · `4 / 4` JOINs · `0` OOM** | **`3 / 8` · `0 / 4` JOINs · `5` FAIL** | **`3 / 8` · `0 / 4` JOINs · `5` OOM-KILL** |

### Why Each Engine Behaved This Way (Honest Systems Analysis)
1. **Polars `2.2.0` (`engine="streaming"`) & DuckDB `2.0.1` win on single-table Parquet scans (`B2`, `B3`, `B4`):** Their vectorized columnar scan kernels are significantly faster on pure single-table aggregations/Top-K (`B4` `47.3s` on Polars; `B2` `37.2s` on DuckDB `110MB`), though both ride at the edge of the `256 MiB` limit (`246–256 MiB` cgroup).
2. **Why both DuckDB `2.0.1` and Polars `2.2.0` scored `0 / 4` on every 1B JOIN inside `256 MiB`:**
   - **DuckDB `2.0.1`** threw the exact same error across `B6`, `B7`, and `B8` even with `50 GiB` of local SSD spill and `preserve_insertion_order=false`: `Out of Memory Error: failed to allocate data of size 128.0 MiB (../104.9 MiB used)`. Its hash-join operator requires a single contiguous `128 MiB` hash-table allocation that cannot fit inside a `110 MB` budget, while raising `memory_limit` to `160 MB` exceeds the `256 MiB` container once Python + DuckDB shared libraries + HTTP buffers are included (`exit -9`).
   - **Polars `2.2.0`**'s streaming engine does not partition/multi-pass large remote Iceberg hash-join build sides under a `256 MiB` cgroup cap, hitting Linux OOM-kill (`exit -9`) in `4.65–5.09 s` on every join (`B5`–`B8`).
3. **Why ApiTap `0.73.3` passed `8 / 8` (`4 / 4` JOINs) with `0` OOM (`61.5–209.0 MiB`):**
   - ApiTap's planner computes key ranges from Iceberg v2 manifest bounds, splits oversized build sides into bounded key-range passes that each fit strictly inside `40%` of the cgroup cap (`~102 MiB`), prunes both sides per pass via manifest/row-group bounds, and folds aggregates directly without materializing joined rows. Notably, `B6` (`1B × 100M` full-span join: `1,050.96 s`) added only **`+7.8 s` (`+0.7%`)** over the single-table 1B scan `B4` (`1,043.15 s`) because non-matching rows' decimal columns are skipped before decoding!

- **Related 151M 15-col + MySQL 8.4 receipt:** [`benchmarks/fargate-s3tables-100m-15col.md`](./fargate-s3tables-100m-15col.md)
