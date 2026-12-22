# 1.1 Billion-Row (`145.03 GB` Parquet, 15 Heavy Columns) Amazon S3 Tables Showdown in `0.5 vCPU / 256 MiB` AWS Fargate: ApiTap `0.73.3` vs DuckDB `2.0.1` vs Polars `2.2.0`

> [!IMPORTANT]
> **On `1,101,101,000` rows (`145.03 GB` / `135.07 GiB` compressed ZSTD Parquet, `~323 GB` raw — `566×` larger than RAM) inside a kernel-enforced `0.5 vCPU / 256 MiB` (`268,435,456` bytes) AWS ECS Fargate container:**
> - **ApiTap `0.73.3`:** **`8 / 8` PASSED 100% BIT-EXACT (`4 / 4` JOINs PASSED, `0` OOM)**, peak RSS **`61.5 – 209.0 MiB`**, total pure SQL compute for all 8 queries = **`$0.0415`** (`B6` `1B × 100M` full-span JOIN = **`17.52 min`**, `117.1 MiB` RSS, **`$0.0086`**).
> - **DuckDB `2.0.1` (optimized `110MB`/`160MB` + `preserve_insertion_order=false` + `50 GiB` SSD spill):** **`3 / 8` PASSED (`0 / 4` JOINs PASSED)** — **faster than ApiTap on single-table pruned slices (`B2` `37.2s`, `B3` `32.2s`)**, but hit **OOM on all 4 joins** (`failed to allocate data of size 128.0 MiB` / Linux cgroup `exit -9`).
> - **Polars `2.2.0` (optimized lazy `scan_iceberg` + `engine="streaming"` + `60 GiB` SSD spill):** **`3 / 8` PASSED (`0 / 4` JOINs PASSED)** — **blazing fast on single-table global agg (`B4` `47.29s`) and pruned Top-K (`B3` `20.20s`)**, but hit **instant Linux cgroup OOM-kill (`exit -9` in `4.7–8.1 s`) on all 4 joins and `B2`**.

---

## 1. Detailed Dataset & All 5 Table Schemas (`1,101,101,000` Rows, `145.03 GB` Parquet)

All three engines queried the **exact same 5 real Amazon S3 Tables** in `ap-southeast-2` (`arn:aws:s3tables:ap-southeast-2:582169339965:bucket/apitap-fg-1b-15col-0733`, namespace `bench`, `icebergCompaction` disabled so zero background compaction skewed numbers or billing):

| Table (`bench.*`) | Rows | Cols | Role | Parquet Files | Exact Compressed Parquet Bytes | Size (`GiB` / `GB`) |
|---|---:|---:|---|---:|---:|---:|
| **`orders_1b`** | `1,000,000,000` | **15** | Primary wide fact table (`UUID + 28-char TEXT + ~115B JSONB + 3×NUMERIC + TIMESTAMPTZ`) | `400` | `132,776,529,462` B | **`123.66 GiB` (`132.78 GB`)** |
| **`orders_100m`** | `100,000,000` | **15** | Secondary wide settlement fact table (**keys `10..999,999,991` spanning full 1B range — 0 skipped files**) | `80` | `12,243,577,691` B | **`11.40 GiB` (`12.24 GB`)** |
| **`users_1m`** | `1,000,000` | `4` | Customer dimension table (`tier`, `country`, `email`) | `8` | `13,105,163` B | `12.50 MiB` (`0.013 GB`) |
| **`products_100k`** | `100,000` | `4` | Product catalog dimension (`category`, `sku`, `unit_price`) | `8` | `1,335,340` B | `1.27 MiB` (`0.001 GB`) |
| **`regions_dim`** | `1,000` | `3` | Region lookup dimension (`zone`, `region_name`) | `8` | `13,970` B | `0.01 MiB` |
| **Total (5 Tables)** | **`1,101,101,000`** | **15-col facts** | **`~323 GB` raw wire (`566×` container RAM)** | **`504`** | **`145,034,561,626` B** | **`135.07 GiB` (`145.03 GB`)** |

### Exact Column-by-Column DDLs & Data Distributions

#### 1) `bench.orders_1b` (`1,000,000,000` rows · 15 columns · `132.78 GB` ZSTD Parquet)
```sql
CREATE TABLE bench.orders_1b (
    id              BIGINT,         -- 1 .. 1,000,000,000 (unique primary/join key)
    user_id         BIGINT,         -- 1 .. 1,000,000  (((g - 1) % 1000000) + 1) -> FK to users_1m.id
    product_id      BIGINT,         -- 1 .. 100,000    (((g - 1) % 100000) + 1)  -> FK to products_100k.id
    region_id       INT,            -- 1 .. 1,000      (((g - 1) % 1000) + 1)    -> FK to regions_dim.id
    status          TEXT,           -- 'paid' | 'refunded' | 'pending' | 'shipped' (250M rows each)
    currency        TEXT,           -- 'USD' | 'EUR' | 'SGD' | 'IDR' | 'AUD'
    payment_channel TEXT,           -- 'stripe_card' | 'adyen_sepa' | 'xendit_va' | 'apple_pay' | 'bank_wire' | 'paypal_express'
    is_priority     BOOLEAN,        -- true on 20% of rows (g % 5 = 0)
    amount          NUMERIC(12,2),  -- 1.00 .. 1000.00 (exact global SUM = 500,500,000,000.00)
    fee             NUMERIC(10,2),  -- 1.00 .. 10.00   (exact global SUM = 5,500,000,000.00)
    tax_amount      NUMERIC(10,2),  -- 0.25 .. 25.00   ((((g - 1) % 100) + 1) * 0.25)
    created_at      TIMESTAMPTZ,    -- 2026-01-01T00:00:00Z + (g % 31,536,000) seconds
    trace_uuid      UUID,           -- md5(g::text)::uuid (1 billion unique high-entropy UUIDs)
    merchant_ref    TEXT,           -- 'MCH-' || substr(md5, 1, 20) || '-' || (g % 997) (27-28 chars unique)
    payload_json    JSONB           -- ~115B unique 5-key JSON per row (ip, device, risk, attempt, ref)
);
```
- **Real sample row from `B1` (`id = 8403077`):**
  `trace_uuid = a8b7af2c-5444-ef95-edb4-bfe9130c91e6`, `merchant_ref = MCH-a8b7af2c5444ef95edb4-361`, `payload_json = {"ip": "10.128.56.133", "ref": "bfe9130c91e6", "risk": 77, "device": "android-15", "attempt": 3}`.

#### 2) `bench.orders_100m` (`100,000,000` rows · 15 columns · `12.24 GB` ZSTD Parquet)
```sql
CREATE TABLE bench.orders_100m (
    id              BIGINT,         -- 10*g - ((g-1)%10), spanning 10 .. 999,999,991 across the FULL 1B key space!
    user_id         BIGINT,         -- 1 .. 1,000,000  -> FK to users_1m.id
    product_id      BIGINT,         -- 1 .. 100,000    -> FK to products_100k.id
    region_id       INT,            -- 1 .. 1,000      -> FK to regions_dim.id
    grp_1000        INT,            -- 1 .. 1,000      (exact 100,000 rows per group for B7)
    status          TEXT,           -- 'paid' | 'refunded' | 'pending' | 'shipped' (25,000,000 each)
    payout_rail     TEXT,           -- 'fednow' | 'sepa_inst' | 'bi_fast' | 'swift_gpi' | 'ach_nextday'
    is_settled      BOOLEAN,        -- 50% true / 50% false (g % 2 = 0)
    net_amount      NUMERIC(12,2),  -- (((id - 1) % 1000) + 1) * 0.95
    fx_rate         NUMERIC(10,6),  -- 1.000000 .. 1.300000
    settlement_fee  NUMERIC(10,2),  -- (((id - 1) % 10) + 1) * 0.50
    settled_at      TIMESTAMPTZ,    -- 2026-01-02T00:00:00Z + (g % 31,536,000) seconds
    settlement_uuid UUID,           -- md5('settle-' || g::text)::uuid (100M unique UUIDs)
    gateway_ref     TEXT,           -- 'GW-' || substr(md5, 1, 20) || '-' || (g % 991) (26-27 chars unique)
    audit_json      JSONB           -- unique JSON per row: {"bank":"bk-7","batch":420,"hash":"...","verified":true}
);
```
- **Why `id = 10*g - ((g-1)%10)` matters:** Every 10-row block in `orders_1b` has a match in `orders_100m` from `id = 10` all the way to `id = 999,999,991`. That guarantees **zero manifest pruning shortcuts** on `orders_1b` during `B6`, `B7`, and `B8` — every single one of the `400` Parquet files in `orders_1b` (`132.78 GB`) and all `80` files in `orders_100m` (`12.24 GB`) must be touched.

#### 3) Dimension Tables (`users_1m`, `products_100k`, `regions_dim`)
```sql
CREATE TABLE bench.users_1m (       -- 1,000,000 rows · 4 cols · 8 Parquet files · 12.50 MiB
    id      BIGINT,                 -- 1 .. 1,000,000
    tier    TEXT,                   -- 'enterprise' | 'free' | 'starter' | 'pro'
    country TEXT,                   -- 'US' | 'EU' | 'SG' | 'ID' | 'AU'
    email   TEXT                    -- 'user_' || id || '@example.com'
);

CREATE TABLE bench.products_100k (  -- 100,000 rows · 4 cols · 8 Parquet files · 1.27 MiB
    id         BIGINT,              -- 1 .. 100,000
    category   TEXT,                -- 'cat_0' .. 'cat_9'
    sku        TEXT,                -- 'SKU-0000001' .. 'SKU-0100000'
    unit_price NUMERIC(10,2)        -- 1.00 .. 500.00
);

CREATE TABLE bench.regions_dim (    -- 1,000 rows · 3 cols · 8 Parquet files · 0.01 MiB
    id          BIGINT,             -- 1 .. 1,000
    zone        TEXT,               -- 'zone_0' .. 'zone_4'
    region_name TEXT                -- 'Region-1' .. 'Region-1000'
);
```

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

---

## 4. All 8 Exact Verbatim SQL Queries (`B1`–`B8`) & Verified Bit-Exact Outputs

*(DuckDB ran the exact same SQL with `s3t.bench.<table_name>` via `ATTACH '<bucket_arn>' AS s3t (TYPE iceberg, ENDPOINT_TYPE s3_tables)`. Polars ran the identical projections, filters, joins, and aggregations via `pl.scan_iceberg(...).collect(engine="streaming")`.)*

### `B1` — 1B 15-Column Wide Preview (`LIMIT 101`)
```sql
SELECT id, user_id, product_id, region_id, status, currency, payment_channel, is_priority,
       amount, fee, tax_amount, created_at, trace_uuid, merchant_ref, payload_json
FROM s3t.orders_1b
LIMIT 101;
```
- **Verified output:** `101` rows × `15` cols (`UUID`, 28-char `merchant_ref`, ~115B `payload_json`) · ApiTap **`1.09 s`** (`89.4 MiB`) · Polars `1.82 s` (`200.9 MiB`) · DuckDB `4.28 s` (`246.0 MiB`).

### `B2` — 1B Manifest-Pruned 50M-Row Slice (`450M..500M`)
```sql
SELECT COUNT(*) AS n, SUM(amount) AS sum_amt, SUM(fee) AS sum_fee
FROM s3t.orders_1b
WHERE id BETWEEN 450000001 AND 500000000;
```
- **Verified output:** `n = 50,000,000`, `sum_amt = 25,025,000,000.00`, `sum_fee = 275,000,000.00` (95% files skipped) · DuckDB `110MB` **`37.22 s`** (`246.0 MiB`) · ApiTap `88.55 s` (`63.3 MiB`) · Polars **OOM-KILL (`exit -9`)** `8.09 s`.

### `B3` — 1B Pruned 20M-Row Wide 13-Col Top-K (`UUID + merchant_ref + JSONB`)
```sql
SELECT id, user_id, status, currency, payment_channel, is_priority,
       amount, fee, tax_amount, created_at, trace_uuid, merchant_ref, payload_json
FROM s3t.orders_1b
WHERE id BETWEEN 480000001 AND 500000000 AND is_priority = true
ORDER BY amount DESC, id ASC
LIMIT 100;
```
- **Verified output:** `100` rows × `13` wide cols (`id = 480001000, 480002000, 480003000, 480004000, ...`, `amount = 1000.00`) · Polars **`20.20 s`** (`256.0 MiB`) · DuckDB `110MB` `32.15 s` (`246.0 MiB`) · ApiTap `57.70 s` (`145.7 MiB`).

### `B4` — Full `1,000,000,000`-Row Global Aggregation (0 Pruning)
```sql
SELECT COUNT(*) AS n, SUM(amount) AS sum_amt, SUM(fee) AS sum_fee,
       MIN(amount) AS min_amt, MAX(amount) AS max_amt
FROM s3t.orders_1b;
```
- **Verified output:** `n = 1,000,000,000`, `sum_amt = 500,500,000,000.00`, `sum_fee = 5,500,000,000.00`, `min_amt = 1.00`, `max_amt = 1000.00` · Polars **`47.29 s`** (`255.9 MiB`) · ApiTap `1,043.15 s` / `17.39m` (`61.5 MiB`) · DuckDB **FAIL** (`160MB` OOM `535s`; `110MB` HTTP timeout `683s`).

### `B5` — Full `1B × 1M × 100K` 3-Way Star Multi-JOIN (`1,000,000,000` Matched Rows)
```sql
SELECT u.tier, p.category, COUNT(*) AS n, SUM(o.amount) AS sum_amt, SUM(o.fee) AS sum_fee
FROM s3t.orders_1b o
JOIN s3t.users_1m u ON o.user_id = u.id
JOIN s3t.products_100k p ON o.product_id = p.id
GROUP BY u.tier, p.category
ORDER BY sum_amt DESC
LIMIT 20;
```
- **Verified output:** `20` groups × `50,000,000` = `1,000,000,000` matched rows (top: `enterprise / cat_0`: `sum_amt = 25,500,000,000.00`, `sum_fee = 500,000,000.00`) · ApiTap **`689.78 s` (`11.50m`)**, `79.6 MiB` · DuckDB **OOM-KILL (`exit -9`)** · Polars **OOM-KILL (`exit -9`)** `4.65 s`.

### `B6` — HEADLINE: `1B × 100M` Full-Span Fact-to-Fact JOIN (`145.03 GB`, 0 Skipped Files, 3× `SUM`)
```sql
SELECT o2.status, COUNT(*) AS n,
       SUM(o1.amount) AS sum_amt, SUM(o1.fee) AS sum_fee, SUM(o1.tax_amount) AS sum_tax
FROM s3t.orders_1b o1
JOIN s3t.orders_100m o2 ON o1.id = o2.id
GROUP BY o2.status
ORDER BY o2.status ASC;
```
- **Verified bit-exact output (`100,000,000` matched rows):**
  - `paid`: `25,000,000` · `12,875,000,000.00` · `125,000,000.00` · `343,750,000.00`
  - `pending`: `25,000,000` · `12,375,000,000.00` · `125,000,000.00` · `343,750,000.00`
  - `refunded`: `25,000,000` · `12,650,000,000.00` · `150,000,000.00` · `287,500,000.00`
  - `shipped`: `25,000,000` · `12,150,000,000.00` · `150,000,000.00` · `287,500,000.00`
  - **Grand total:** `100,000,000` rows · `$50,050,000,000.00` amount · `$550,000,000.00` fee · `$1,262,500,000.00` tax.
- **Timing & Cost:** ApiTap **`1,050.96 s` (`17.52m`)**, **`117.1 MiB`**, **`$0.0086`** compute · DuckDB **OOM** (`failed to allocate data of size 128.0 MiB`) · Polars **OOM-KILL (`exit -9`)** `4.67 s`.

### `B7` — `1B × 100M` Full-Span `1,000`-Group Multi-Pass Key-Range Split JOIN
```sql
SELECT o2.grp_1000, COUNT(*) AS n, SUM(o1.amount) AS sum_amt
FROM s3t.orders_1b o1
JOIN s3t.orders_100m o2 ON o1.id = o2.id
GROUP BY o2.grp_1000
ORDER BY o2.grp_1000 ASC
LIMIT 25;
```
- **Verified output:** `25` rows (`grp_1000 = 1..25`, exact `100,000` rows/group; `grp=1: 1,000,000.00`, `grp=2: 1,900,000.00`, `grp=3: 2,800,000.00`, `grp=4: 3,700,000.00`) · ApiTap **`1,318.96 s` (`21.98m`)**, `209.0 MiB` · DuckDB **OOM** · Polars **OOM-KILL (`exit -9`)** `5.08 s`.

### `B8` — 4-Way Monster `1B × 100M × 1M × 100K` Full-Span Multi-JOIN
```sql
SELECT u.tier, p.category, o2.status, COUNT(*) AS n, SUM(o1.amount) AS sum_amt
FROM s3t.orders_1b o1
JOIN s3t.orders_100m o2 ON o1.id = o2.id
JOIN s3t.users_1m u ON o1.user_id = u.id
JOIN s3t.products_100k p ON o1.product_id = p.id
GROUP BY u.tier, p.category, o2.status
ORDER BY sum_amt DESC
LIMIT 20;
```
- **Verified output:** `20` groups × `5,000,000` = `100,000,000` matched rows (top: `free / cat_1 / paid = 2,955,000,000.00`, `starter / cat_2 / refunded = 2,910,000,000.00`, `pro / cat_3 / pending = 2,865,000,000.00`, `enterprise / cat_4 / shipped = 2,820,000,000.00`) · ApiTap **`801.74 s` (`13.36m`)**, `134.6 MiB` · DuckDB **OOM** · Polars **OOM-KILL (`exit -9`)** `5.09 s`.

---

## 5. Exact Rival Engine Harness Configs (Reproducibility)

### DuckDB `2.0.1` (`0.5 vCPU / 256 MiB` Fargate + `60 GiB` ephemeral SSD)
```python
con = duckdb.connect(":memory:")
con.execute("LOAD aws; LOAD httpfs; LOAD iceberg;")
con.execute("SET threads = 2;")
con.execute(f"SET memory_limit = '{mem_limit}';")        # '160MB', auto-retry '110MB' on cgroup exit -9
con.execute("SET temp_directory = '/tmp/spill';")
con.execute("SET max_temp_directory_size = '50GiB';")
con.execute("SET preserve_insertion_order = false;")
con.execute(f"CREATE SECRET (TYPE s3, KEY_ID '{ak}', SECRET '{sk}', SESSION_TOKEN '{st}', REGION 'ap-southeast-2');")
con.execute(f"ATTACH '{bucket_arn}' AS s3t (TYPE iceberg, ENDPOINT_TYPE s3_tables);")
```

### Polars `2.2.0` + `pyiceberg 0.11.1` (`0.5 vCPU / 256 MiB` Fargate + `768 MiB` pip initContainer + `60 GiB` SSD)
```python
os.environ["POLARS_MAX_THREADS"] = "2"
os.environ["POLARS_TEMP_DIR"] = "/tmp/spill"
# Example B6 (minimal projection pushdown BEFORE join, executed with streaming engine):
o1 = pl.scan_iceberg(catalog.load_table("bench.orders_1b")).select(["id", "amount", "fee", "tax_amount"])
o2 = pl.scan_iceberg(catalog.load_table("bench.orders_100m")).select(["id", "status"])
df = (
    o1.join(o2, on="id", how="inner")
    .group_by("status")
    .agg([pl.len().alias("n"), pl.col("amount").sum().alias("sum_amt"),
          pl.col("fee").sum().alias("sum_fee"), pl.col("tax_amount").sum().alias("sum_tax")])
    .sort("status")
    .collect(engine="streaming")
)
```

---

## 6. Actual AWS Fargate Billing Breakdown (`ap-southeast-2`)

| ECS Fargate Task | Compute / Spec | Billed Wall | Compute + IPv4 USD |
|---|---|---:|---:|
| Seed `orders_1b` (`1B × 15 cols`, `132.78 GB`) | ARM64 Spot `16 vCPU / 32 GB` | `42.66 min` | `$0.1756` |
| Seed `orders_100m` + 3 dims (`101.1M`) | ARM64 Spot `8 vCPU / 16 GB` | `4.25 min` | `$0.0091` |
| **ApiTap `0.73.3`** (all 8 queries, `8/8` PASS) | On-Demand `0.5 vCPU / 256 MiB` | `84.88 min` (`84.20m` SQL) | **`$0.0490`** (`$0.0415` pure SQL · **`$0.0086`** for `B6`) |
| **DuckDB `2.0.1`** (`3/8` PASS, `0/4` JOINs) | On-Demand `0.5 vCPU / 256 MiB` | `36.15 min` | `$0.0240` |
| **Polars `2.2.0`** (`3/8` PASS, `0/4` JOINs) | On-Demand `0.5 vCPU / 256 MiB` | `14.34 min` | `$0.0095` |
| **Total All 5 Fargate Tasks** | **Athena billed = `$0.00`** | — | **`$0.2673`** *(~Rp4,930 gross)* |

- **Related 151M 15-col + MySQL 8.4 receipt:** [`benchmarks/fargate-s3tables-100m-15col.md`](./fargate-s3tables-100m-15col.md)
