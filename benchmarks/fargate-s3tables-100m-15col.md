# Live AWS ECS Fargate (`0.5 vCPU / 256 MiB`) — 151M-Row 15-Column Heavy (`UUID + JSONB`) Amazon S3 Tables SQL & MySQL 8.4 Messy-Types Benchmark

> **Result:** **15 / 15 SQL queries passed 100% bit-exact with 0 OOM** directly inside a real AWS ECS Fargate container (`ap-southeast-2`, `0.5 vCPU`, hard kernel cgroup memory limit `256 MiB` = `268,435,456` bytes, Zero-Key IAM Task Role, `$0` AWS Athena scan cost) running PyPI `apitap==0.73.3` over **`151,101,000` rows (`19.43 GB` / `18.10 GiB` compressed ZSTD Parquet, ~`43.2 GB` raw wire)** across 5 real Amazon S3 Tables — **76× larger than the container's entire RAM limit**.
>
> - **Peak RSS across all 15 queries:** `59.7 MiB – 161.5 MiB` (inside `256 MiB` hard cap; `94.5 MiB` headroom even during a full 100M-row 13-column `UUID + high-entropy TEXT + JSONB` scan)
> - **Exact AWS Fargate compute cost (`ap-southeast-2` On-Demand rates verified from AWS Cost Explorer: `$0.04856/vCPU-hr` + `$0.00532/GB-hr`):**
>   - **11 apples-to-apples queries (`S1`–`S9` + `Q7`):** `1,057.54 s` (`17.63 min`) = **`$0.0087`**
>   - **All 15 queries (including full-100M 13-col `UUID + JSONB` Top-K):** `1,749.78 s` (`29.16 min`) = **`$0.0144`** compute (`$0.0148` full container billed compute, `$0.0173` all-in incl. Public IPv4)
> - **MySQL `8.4.13` messy-types proof:** `M1` valid messy types (`BIGINT UNSIGNED` max `u64`, `DECIMAL(38,6)`, `JSON`, `ENUM`, `SET`, `YEAR` `0000`, `TIME` `'120:45:30'`) round-tripped **100% bit-exact**; `M2` lax `'0000-00-00'` failed fast (`transfer: malformed/zero binary DATE`, `0` snapshots/bytes committed); `M3` `POINT`/`GEOMETRY` refused upfront (`mysql type 'point' is not supported yet`, `0` rows written).

---

## 1. Environment & Methodology

- **Date (UTC):** `2026-12-22`
- **Engine:** `apitap==0.73.3` (official PyPI wheel, `apitap-core 0.73.3`, pure safe Rust)
- **Region & Storage:** AWS `ap-southeast-2` (Sydney), real Amazon S3 Tables Iceberg REST catalog (`iceberg://s3tables.ap-southeast-2.amazonaws.com/bench?warehouse=...`), authenticated via native ECS Fargate IAM Task Role (zero static AWS keys)
- **Container Cage:** AWS ECS Fargate task `c91141989fac48b28c5db9de50c8ff71` (`apitap-fg-sql15-256m:1`, `cpu: 512` = `0.5 vCPU`, task `memory: 1024`, container hard `"memory": 256` enforcing `/sys/fs/cgroup/memory.max = 268435456` bytes, `APITAP_MEM_LIMIT_MB=256`, `APITAP_DEBUG` absent)
- **Isolation:** Every SQL query ran in its own fresh child Python subprocess consuming the Arrow C Stream via `pyarrow.RecordBatchReader.from_stream()`, recording wall time, child `ru_maxrss`, row counts, sample rows, and closed-form checksums.

---

## 2. Exact 15-Column Heavy Dataset (Verified from Iceberg Snapshot Metadata)

Two parallel in-region Fargate Spot seeders (`8 vCPU / 16 GB`, `apitap==0.73.3`) wrote `151,101,000` rows into 5 real Amazon S3 Tables (peak write `1.81M rows/s` / `495.1 MB/s`; `orders_100m` total transfer `146.12 s`, `orders_50m` `63.36 s`):

| Table (`bench.*`) | Rows | Cols | Key Production Columns | Parquet Files | Exact Compressed Parquet Size |
|---|---:|---:|---|---:|---:|
| **`orders_100m`** | `100,000,000` | **15** | `id`, `user_id`, `product_id`, `region_id`, `status`, `currency`, `payment_channel`, `is_priority`, `amount NUMERIC(12,2)`, `fee NUMERIC(10,2)`, `tax_amount NUMERIC(10,2)`, `created_at TIMESTAMPTZ`, unique `trace_uuid UUID` (`md5::uuid`), 28-char high-entropy `merchant_ref TEXT`, ~115B unique `payload_json JSONB` | `80` | **`12.34 GiB` (`13.25 GB`)** |
| **`orders_50m`** | `50,000,000` | **15** | `id`, `user_id`, `product_id`, `region_id`, `grp_1000`, `status`, `payout_rail`, `is_settled`, `net_amount NUMERIC(12,2)`, `fx_rate NUMERIC(10,6)`, `settlement_fee NUMERIC(10,2)`, `settled_at TIMESTAMPTZ`, unique `settlement_uuid UUID`, 27-char high-entropy `gateway_ref TEXT`, unique `audit_json JSONB` | `40` | **`5.74 GiB` (`6.17 GB`)** |
| **`users_1m`** | `1,000,000` | `4` | `id`, `tier`, `country`, `email` | `8` | `12.50 MiB` |
| **`products_100k`** | `100,000` | `4` | `id`, `category`, `sku`, `unit_price` | `8` | `1.27 MiB` |
| **`regions_dim`** | `1,000` | `3` | `id`, `zone`, `region_name` | `8` | `0.01 MiB` |
| **Total (5 Tables)** | **`151,101,000`** | **15-col facts** | **`~43.2 GB` raw uncompressed wire** | **`144`** | **`18.10 GiB` (`19.43 GB`)** |

---

## 3. All 15 SQL Query Results on `0.5 vCPU / 256 MiB` AWS Fargate

Includes direct apples-to-apples comparison against the earlier 7-column narrow baseline (`~1.5 GB` compressed Parquet) plus 4 new wide-column stress tests (`W1`–`W4`):

| Query | Workload on Real Amazon S3 Tables | 7-Col Narrow (`~1.5 GB`) | **15-Col Heavy UUID+JSONB (`19.43 GB`)** | **15-Col Peak RSS** | Checksum |
|---|---|---:|---:|---:|---|
| **`S1`** | 100M Global Agg (`COUNT`, `SUM(amount)`, `SUM(fee)`, `MIN`, `MAX`) | `43.62 s` (`0.73m`) | **`103.46 s` (`1.72m`)** | **`59.7 MiB`** | `PASS_BIT_EXACT` (`100M`, `$50.05B`) |
| **`S2`** | 100M Multi-Col `GROUP BY region_id, status + ORDER BY LIMIT 30` | `71.30 s` (`1.19m`) | **`122.62 s` (`2.04m`)** | **`60.3 MiB`** | `PASS_BIT_EXACT` (`100K`/grp) |
| **`S3`** | 100M Slice `WHERE id BETWEEN 45M..55M` (Iceberg Manifest Pruning) | `10.08 s` (`0.17m`) | **`18.74 s` (`0.31m`)** | **`60.1 MiB`** | `PASS_BIT_EXACT` (`10M` rows) |
| **`S4`** | 100M Non-Indexed Top-K `ORDER BY amount DESC, id ASC LIMIT 100` | `141.91 s` (`2.37m`) | **`152.28 s` (`2.54m`)** | **`68.1 MiB`** | `PASS_BIT_EXACT` (`100` rows) |
| **`S5`** | 2-Way JOIN: `100M × 1M` (`orders_100m JOIN users_1m`) | `33.55 s` (`0.56m`) | **`80.89 s` (`1.35m`)** | **`65.7 MiB`** | `PASS_BIT_EXACT` (`100M` matched) |
| **`S6`** | 3-Way Multi-JOIN: `100M × 1M × 100K` | `57.80 s` (`0.96m`) | **`66.18 s` (`1.10m`)** | **`75.9 MiB`** | `PASS_BIT_EXACT` (`100M` matched) |
| **`S7`** | 4-Way Star Multi-JOIN: `100M × 1M × 100K × 1K + HAVING` | `58.01 s` (`0.97m`) | **`66.92 s` (`1.12m`)** | **`77.7 MiB`** | `PASS_BIT_EXACT` (`100M` matched) |
| **`S8a`** | Fact-to-Fact `100M × 50M` (`<255` grps, Direct8 1-Pass + Prune) | `45.31 s` (`0.76m`) | **`114.00 s` (`1.90m`)** | **`113.0 MiB`** | `PASS_BIT_EXACT` (`50M` matched) |
| **`S8b`** | Fact-to-Fact `100M × 50M` (`1,000` grps, Multi-Pass Key-Range Split) | `120.52 s` (`2.01m`) | **`220.76 s` (`3.68m`)** | **`153.0 MiB`** | `PASS_BIT_EXACT` (`50K`/grp) |
| **`S9`** | 4-Way Monster `100M × 50M × 1M × 100K` | `52.06 s` (`0.87m`) | **`111.15 s` (`1.85m`)** | **`129.2 MiB`** | `PASS_BIT_EXACT` (`50M` matched) |
| **`Q7`** | 100M Preview `LIMIT 101` (**ALL 15 cols incl. `UUID + merchant_ref + JSONB`**) | `0.46 s` (`0.01m`) | **`0.54 s` (`0.01m`)** | **`88.0 MiB`** | `PASS_BIT_EXACT` (`101 × 15`) |
| **`W1`** | **Full 100M Wide 8-Col Agg** (`currency`, `channel`, `status`, `is_priority`, `3×NUMERIC`, `TIMESTAMPTZ`) | — | **`134.84 s` (`2.25m`)** | **`64.2 MiB`** | `PASS_BIT_EXACT` (`20M` priority) |
| **`W2`** | **Full 100M Non-Indexed Wide Top-K** projecting **13 heavy cols** (`UUID + merchant_ref + JSONB + TIMESTAMPTZ + 3×NUMERIC`, **zero file pruning**) | — | **`400.61 s` (`6.68m`)** | **`161.5 MiB`** | `PASS_BIT_EXACT` (`100 × 13`) |
| **`W3`** | **Wide Fact-to-Fact `100M × 50M` Multi-Decimal + Rail + Boolean JOIN** (`25M` matched across both 15-col tables) | — | **`128.07 s` (`2.13m`)** | **`114.7 MiB`** | `PASS_BIT_EXACT` (`25M` matched) |
| **`W4`** | **Pruned 100M Slice (`45M..55M`) Wide Top-K** projecting **13 heavy cols** (`UUID + merchant_ref + JSONB`) | — | **`28.72 s` (`0.48m`)** | **`134.6 MiB`** | `PASS_BIT_EXACT` (`100 × 13`) |

### Key Takeaways on Wide Rows inside `256 MiB`
1. **Columnar projection keeps narrow-projection queries flat in RAM:** Even when the underlying S3 Table grew ~13× from `~1.5 GB` to `19.43 GB` compressed Parquet (`orders_100m` = `13.25 GB`), `S1`–`S7` ran at **`59.7 – 77.7 MiB` peak RSS** because unused `UUID`, `merchant_ref`, and `JSONB` columns are never fetched from Parquet.
2. **Even a full 100M-row scan of 13 heavy wide columns (`W2`) never breaks `256 MiB`:** Streaming `100,000,000` rows of unique `UUID`, 28-char high-entropy `merchant_ref`, and unique `JSONB` (~`12.3 GiB` compressed / ~`27 GB` raw, zero file pruning) for a non-indexed `ORDER BY amount DESC, id ASC LIMIT 100` took **`400.61 s` (`6.68 min`)** on `0.5 vCPU` at **`161.5 MiB` peak RSS** — leaving `94.5 MiB` of spare RAM headroom.
3. **Manifest pruning turns wide-row Top-K from minutes into seconds:** Adding a `10M`-row `WHERE id BETWEEN 45M..55M` slice (`W4`, still projecting all 13 heavy `UUID + merchant_ref + JSONB` columns) dropped wall time by **13.9×** (`400.61 s → 28.72 s`).

---

## 4. Live MySQL `8.4.13` → Amazon S3 Tables Messy-Types Proof

Executed directly against a live `mysql:8.4.13` sidecar in the same Fargate run (`df6dae34a8d14b20891fdcf08b2d92d6`, `apitap==0.73.3`):

| Test | MySQL `8.4.13` Schema & Data | Observed Behavior | Verdict |
|---|---|---|---|
| **`M1`** | `BIGINT UNSIGNED` (`1`, `2`, `18446744073709551615`), `INT UNSIGNED` (`4294967295`, `0`), `TINYINT(1)`, `DECIMAL(38,6)` (`123456789012345678901234567890.123456`, `-99999999999999999999.000001`), `JSON`, `ENUM`, `SET` (`'vip,manual_review'`, `''`), `YEAR` (`2026`, `0000`, `1999`), `TIME` (`'120:45:30'`, `'-05:10:00'`) | Transferred to Amazon S3 Tables in `0.45 s`; read back via `apitap.sql()` with **every value bit-exact** (zero truncation on max `u64` or 38-digit decimals, exact `120:45:30` duration, exact `YEAR` `0` and `2026`). | **`PASS_BIT_EXACT`** |
| **`M2`** | `SET SESSION sql_mode=''`; `INSERT (1, '2026-12-22'), (2, '0000-00-00')` into `DATE` column | Failed fast with `transfer: malformed/zero binary DATE`. Verified in S3 Tables Iceberg REST metadata: **`0` active snapshots, `0` Parquet files, `0` bytes committed**. | **`PASS_FAIL_FAST`** |
| **`M3`** | `CREATE TABLE (id INT PRIMARY KEY, loc POINT)` with `ST_GeomFromText('POINT(1 2)')` | Refused upfront with `mysql type 'point' is not supported yet`. **`0` rows written**. | **`PASS_FAIL_FAST`** |

---

## 5. Exact Cost Breakdown (`ap-southeast-2`, Verified from AWS Cost Explorer Unit Rates)

Unit rates verified directly from account AWS Cost Explorer line items (`ap-southeast-2`):
- Fargate On-Demand Linux x86_64: `$0.04856 / vCPU-hr` + `$0.00532 / GB-hr` (`20 GiB` ephemeral storage included)
- VPC Public IPv4: `$0.005 / IP-hr`

| Scope | Measured Duration | Compute Cost (USD) | All-In incl. Public IPv4 (USD) | AWS Athena Scan Cost |
|---|---:|---:|---:|---:|
| **11 Apples-to-Apples Queries (`S1`–`S9` + `Q7`)** | `1,057.54 s` (`17.63 min`) | **`$0.0087`** | `$0.0102` | `$0.00` |
| **All 15 Queries (incl. Full-100M 13-Col `UUID+JSONB`)** | `1,749.78 s` (`29.16 min`) | **`$0.0144`** | `$0.0168` | `$0.00` |
| **Entire Benchmark Container (`pullStartedAt → stoppedAt`)** | `1,798.76 s` (`29.98 min`) | **`$0.0148`** | `$0.0173` | `$0.00` |

*(For completeness, the one-time parallel `8 vCPU / 16 GB` Fargate Spot seeding run that generated and uploaded all `151.1M` rows / `19.43 GB` Parquet cost `$0.0538` total across all seeder runs. All temporary AWS resources were torn down immediately after verification.)*
