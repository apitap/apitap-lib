# pg → Apache Iceberg: the three-phase showdown

The `iceberg://` destination's birth certificate. Iceberg's whole point is
incremental, so a full-load race alone would miss it. Every tool ran three
phases against the same live Postgres: a full load, then a 1M-row append
delta, then a 1M-row merge delta (500k updates + 500k inserts). Every phase
capped at **16 vCPU / 4 GB**, every result validated by reading the Iceberg
table back and checksumming against the source.

Rig: OVH VPS (16 vCPU / 61 GB), MinIO + `apache/iceberg-rest-fixture` REST
catalog in docker, source `postgres:16-alpine` with the ingestr benchmark
schema (15 columns incl. JSONB). Raw: [iceberg-showdown-raw.log](iceberg-showdown-raw.log).

## Update (`0.69.11` Full-Load Speed Round & Latest-Rivals Showdown at `0.5 vCPU / 256 MB`)

### Safe-Rust Engine Optimizations (`0` new `unsafe`, `0` new Cargo dependencies)

Focused on the direct binary-wire → Parquet staging path (`pqfast.rs`, `bqparquet.rs`, `mywire.rs`, `mysql.rs`), keeping default Parquet encoding at adaptive dictionary (`RLE_DICTIONARY`) + `PLAIN` + standard `SNAPPY` (`0` `DELTA_BINARY_PACKED` unless `int_encoding=delta`):

- **Specialized `FastSnappy::compress_block_4k` & `compress_into_slice`:** statically `< 4096` shift-20 hash table (zero bounds checks), immediate 16-byte (`2 × u64`) match fast-exit, and 1-check copy emission — cutting MySQL Snappy CPU ~45% and shrinking MySQL Parquet output.
- **L2-hot streaming `PlainBytes::seal_hot_pages`:** compresses `>= 128 KiB` plain byte pages in-place into non-truncating `sealed_pages[..sealed_pages_len]` while cache-hot (`36%` floor, keeping `skip_snappy == Some(false)` across row groups; reduces MySQL row groups `415 → 262`).
- **Fixed-width AVX2-friendly `PlainBytes::push_staged_slices`:** specialized `<= 32` / `<= 64` / `<= 128 B` inline copies with interior `min`/`max` fast-skip (cutting `libc memcpy` from `5.00% → 1.06%`).
- **L2-bounded cross-row-group persistent `ByteDict` + non-truncating cursors:** `4096`-slot / `<= 6144`-entry (`<= 768 KiB`) dictionary persistence (`!run_only`) with exact per-row-group `prepare_rg_minmax()`, cached compressed `DictionaryPage`, and cursor resets eliminating per-row-group `memset(0)`.
- **`20 MiB` wire-cap row groups + recycled `14 MiB` `SharedBuf` multipart buffers:** plus `384 KiB` TCP / `512 KiB` TLS `MyWire` drain windows, `TLS13_AES_128_GCM_SHA256` preference, single-body 15-col `stage_my_packet_batch`, and cached `DECIMAL(p,4)` staging.

### 4-Way Rotated Interleaved `n=3` Progression (`0.5 vCPU / 256 MB`, `--memory-swap=256m`, `APITAP_DEBUG` absent)

| Leg (`0.5c / 256m`, `n=3` rotated interleaved) | `0.69.10` plain | `0.69.10` PGO | `0.69.11` plain | `0.69.11` PGO | Plain Δ | PGO Δ |
|---|---:|---:|---:|---:|---:|---:|
| **MySQL → Iceberg plain** (`11.8M × 15`) | 20.343s | 19.852s | **18.945s** (`144.2 MB`) | **18.243s** `[17.296–19.336]` (**647K/s**, min **682K/s**, `140.1 MB`) | **-6.9%** | **-8.1% wall / -9.0% CPU** |
| **MySQL → Iceberg TLS** (`11.8M × 15`) | 28.851s | 27.198s | **25.988s** (`146.5 MB`) | **25.588s** `[23.573–25.828]` (**461K/s**, min **501K/s**, `147.1 MB`) | **-9.9%** | **-5.9% wall / -10.1% CPU** |
| **Postgres → Iceberg** (`10M × 15`, clean rerun) | 11.776s | 10.550s | **10.271s** `[9.971–10.368]` (**974K/s**, best **9.832s / 1.017M/s**, `113.5 MB`) | 10.976s (`113.4 MB`) | **-12.8%** | +4.0% |
| **Postgres → Iceberg skewed** (`10M × 15`, clean rerun) | 12.037s | 12.150s | **11.838s** `[11.443–12.312]` (**845K/s**, best **10.804s / 926K/s**, `145.0 MB`) | 12.474s (`148.9 MB`) | **-1.7%** | +2.7% |
| *Diagnostic: Postgres `10M × 3` (narrow)* | 4.347s | 4.492s | **3.890s** (**2.571M/s**, `135.6 MB`) | **4.032s** (**2.480M/s**, `137.4 MB`) | **-10.5%** | **-10.2%** |

- **10/10 Consecutive `256 MB` Memory Gate:** `10/10` PASS (`0` OOM), `max_peak = 144.1 MB` (`<= 205 MB` gate; PG `108.4–112.3 MB`, MySQL `134.6–144.1 MB`), `delta_chunks = 0` via PyArrow, DuckDB `2.0.1` `iceberg_scan` exact, `817/817` Rust unit tests PASS, `7/7` Iceberg E2E suite PASS.

### Head-to-Head vs Latest Open-Source Rivals (`0.5 vCPU / 256 MB` + `512 MB → 1 GB` Memory Ladder)

All contenders ran on the same Linux x86_64 host (`python:3.13-slim`, `--network=host`, `--cpus=0.5`, `--memory-swap` equal to `--memory`, `APITAP_DEBUG` absent, rotated interleaved `n=3` at `256 MB`, `n=1` memory ladder at `512 MB → 1 GB` for every contender that OOMed at `256 MB`), verified untimed via independent **DuckDB `2.0.1` `iceberg_scan`** (`COUNT(*)`, `MIN/MAX/SUM(id)`, `SUM(big_int)`, non-null checks across all 15 columns), and purged immediately after each leg.

#### Postgres `10,000,000 × 15` → Apache Iceberg (`0.5 vCPU`)

| Tool & Best Config | `256 MB` (`n=3` interleaved) | First Passing RAM | Passing `xfer_s` (`0.5c`) | Throughput | Peak RSS (`cgroup`) | `busy` (`cpu/wall`) | vs `apitap` @ `256 MB` | Exact |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| **`apitap` (PGO, 8 pipes, default)** | **12.613s** `[10.584–12.826]` | **256 MB** | **12.613s** (min `10.584s`) | **792.8K/s** (min `944.8K/s`) | **111.1 MB** `[109.2–135.5]` | 0.47 | **1.0×** | 3/3 EXACT |
| `DuckDB 2.0.1` (tuned `threads=1`) | OOM (`kernel_oom`, `200.6s`) | **512 MB** | 84.531s (`82.820s` @1G) | 118.3K/s (`120.7K/s` @1G) | 288.5 MB (`305.0 MB` @1G) | 0.48 | **6.7× slower** (`6.6×` @1G) | EXACT |
| `DuckDB 2.0.1` (default) | OOM (`kernel_oom`, `10.4s`) | **512 MB** | 88.540s (`81.725s` @1G) | 112.9K/s (`122.4K/s` @1G) | 346.0 MB (`311.7 MB` @1G) | 0.47 | **7.0× slower** (`6.5×` @1G) | EXACT |
| `ingestr v1.1.103` (tuned Go CLI) | OOM (`kernel_oom`, `66.3s`) | **1 GB** *(OOM @512M)* | 118.427s | 84.4K/s | 1024.0 MB | 0.49 | **9.4× slower** | EXACT |
| `PyIceberg 0.12.0 + ADBC 1.13.0` | OOM (`kernel_oom`, `165.2s`, `25k`) | **512 MB** (`100k`) | 150.159s (`147.860s` @1G) | 66.6K/s (`67.6K/s` @1G) | 317.3 MB (`307.7 MB` @1G) | 0.50 | **11.9× slower** (`11.7×` @1G) | EXACT |
| `PyIceberg 0.12.0 + ConnectorX 0.4.6` | OOM (`kernel_oom`, `10.5s`) | **512 MB** (`100k, p1`) | 197.835s (`192.433s` @1G) | 50.5K/s (`52.0K/s` @1G) | 424.6 MB (`396.1 MB` @1G) | 0.50 | **15.7× slower** (`15.3×` @1G) | EXACT |
| `dlt 1.33.0` (tuned `chunk=5k`) | **TIMEOUT (`> 600s`)** | `> 600s` @ `0.5c` | — | — | — | — | DNF (`> 47×`) | — |

#### MySQL `11,800,000 × 15` → Apache Iceberg (`0.5 vCPU`, plain TCP)

| Tool & Best Config | `256 MB` (`n=3` interleaved) | First Passing RAM | Passing `xfer_s` (`0.5c`) | Throughput | Peak RSS (`cgroup`) | `busy` (`cpu/wall`) | vs `apitap` @ `256 MB` | Exact |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| **`apitap` (PGO, 8 pipes, default)** | **17.861s** `[17.007–18.543]` | **256 MB** | **17.861s** (min `17.007s`) | **660.7K/s** (min `693.8K/s`) | **137.3 MB** `[134.4–147.6]` | 0.48 | **1.0×** | 3/3 EXACT |
| `DuckDB 2.0.1` (tuned `threads=1`) | OOM (`engine_oom`, `34.3s`) | **512 MB** | 177.148s | 66.6K/s | 340.8 MB | 0.48 | **9.9× slower** | EXACT |
| `ingestr v1.1.103` (tuned Go CLI) | OOM (`kernel_oom`, `20.5s`) | **1 GB** *(OOM @512M)* | 179.327s | 65.8K/s | 1024.0 MB | 0.50 | **10.0× slower** | EXACT |
| `DuckDB 2.0.1` (default) | OOM (`engine_oom`, `33.4s`) | **512 MB** | 181.713s | 64.9K/s | 364.0 MB | 0.47 | **10.2× slower** | EXACT |
| `PyIceberg 0.12.0 + ConnectorX 0.4.6` | OOM (`kernel_oom`, `9.4s`) | **DNF (`> 1 GB`)** | OOM @512M & @1G | — | 1024.3 MB | 0.50 | DNF (`> 1 GB`) | — |
| `dlt 1.33.0` (tuned `chunk=5k`) | **TIMEOUT (`> 600s`)** | `> 600s` @ `0.5c` | — | — | — | — | DNF (`> 33×`) | — |

*(Note: PyPI does not publish an `adbc-driver-mysql` wheel.)*

#### `1,000,000 × 15` Wide at `0.5 vCPU / 256 MB` (`n=3` interleaved)

- **Postgres `1M × 15`:** **`apitap`** median **`2.394s`** `[2.237–3.052s]` (`417.7K/s`, `151.3 MB` peak, 3/3 exact) vs **`PyIceberg 0.12.0 + ADBC 1.13.0`** (calibrated to `batch=25k` + `gc.collect()`) median **`23.283s`** `[22.935–24.748s]` (`42.9K/s`, **`9.7×` slower**, `256.0 MB` peak, 3/3 exact). `DuckDB 2.0.1` (`engine_oom`), `PyIceberg + ConnectorX 0.4.6`, `ingestr v1.1.103`, and `dlt 1.33.0` all OOM at `256 MB`.
- **MySQL `1M × 15`:** **`apitap`** median **`2.238s`** `[1.911–2.812s]` (`446.8K/s`, `110.9 MB` peak, 3/3 exact). All four rivals (`DuckDB 2.0.1`, `PyIceberg + ConnectorX 0.4.6`, `ingestr v1.1.103`, `dlt 1.33.0`) OOM at `256 MB`.

#### Fairness & Methodology Disclosures

- **Best-config calibration at `256 MB`:** Before running the showdown, each rival was smoke-tested on 20k rows (11/11 PASS) and calibrated on `1M × 15` at `256 MB`: `DuckDB 2.0.1` tested `memory_limit` across `160MB`, `200MB`, and `210MB` with `threads=1, preserve_insertion_order=false, temp_directory='/tmp/duck'` (all hit `engine_oom` on the wide schema; scaled to `384MB` @ `512 MB` and `800MB` @ `1 GB`); `PyIceberg + ADBC` was tuned down to `batch=25k` at `256 MB` (making `1M` pass) and raised back to `100k` at `>= 512 MB`; `ingestr v1.1.103` tested both `GOMEMLIMIT=140MiB / --batch-size 8 --page-size 5000` and `GOMEMLIMIT=185MiB / --batch-size 16 --page-size 10000` with `--extract-parallelism 1 --destination-parallelism 1` (scaled to `420MiB` @ `512 MB` and `880MiB` @ `1 GB`); `dlt 1.33.0` used `backend="pyarrow"`, `chunk_size=5000`, `DATA_WRITER__BUFFER_MAX_ITEMS=2000`, `DATA_WRITER__FILE_MAX_ITEMS=25000`, `WORKERS=1`, and `float_val: double` hints.
- **`apitap` parallelism disclosure:** `apitap` (zero knobs) opened **`8` PK-range pipes** (`r.parallel = 8`) via its auto-planner. Inside a strict `--cpus=0.5` cgroup quota, extra pipes cannot buy extra CPU (`busy = 0.47–0.48`, CPU-quota saturated just like the rivals' `0.47–0.50`); they only overlap network and S3 wait.
- **One speedup ratio & wire floors:** In a `0.5 vCPU` quota cage, wall and CPU are one measurement for CPU-saturated runs (`busy >= 0.45`), so only one speedup ratio is reported. Reference raw wire drain floors at `0.5 vCPU`: single-stream `psql COPY BINARY → /dev/null` takes `27.4–29.6 s` on PG `10M × 15`; Linux kernel loopback `copy_to_user` alone takes `~4.8–5.0 s` (`2.4–2.5 CPU-s`) for PG `4.60 GB` wire and `~5.4–5.6 s` (`2.7–2.8 CPU-s`) for MySQL `5.65 GB` wire.

## Update (Post-`0.69.10` Full-Load Speed Round & Latest-Rivals Showdown at `0.5 vCPU / 256 MB`)

### Safe-Rust Engine Optimizations (`0` new `unsafe`, `0` new Cargo dependencies)

Focused on the direct binary-wire → Parquet staging path (`pqfast.rs`, `bqparquet.rs`, `mywire.rs`, `mysql.rs`), keeping default Parquet encoding at adaptive dictionary (`RLE_DICTIONARY`) + `PLAIN` + standard `SNAPPY` (`0` `DELTA_BINARY_PACKED` unless `int_encoding=delta`):

- **Specialized `FastSnappy::compress_block_4k` & `compress_into_slice`:** statically `< 4096` shift-20 hash table (zero bounds checks), immediate 16-byte (`2 × u64`) match fast-exit, and 1-check copy emission — cutting MySQL Snappy CPU ~45% and shrinking MySQL Parquet output.
- **L2-hot streaming `PlainBytes::seal_hot_pages`:** compresses `>= 128 KiB` plain byte pages in-place into non-truncating `sealed_pages[..sealed_pages_len]` while cache-hot (`36%` floor, keeping `skip_snappy == Some(false)` across row groups; reduces MySQL row groups `415 → 262`).
- **Fixed-width AVX2-friendly `PlainBytes::push_staged_slices`:** specialized `<= 32` / `<= 64` / `<= 128 B` inline copies with interior `min`/`max` fast-skip (cutting `libc memcpy` from `5.00% → 1.06%`).
- **L2-bounded cross-row-group persistent `ByteDict` + non-truncating cursors:** `4096`-slot / `<= 6144`-entry (`<= 768 KiB`) dictionary persistence (`!run_only`) with exact per-row-group `prepare_rg_minmax()`, cached compressed `DictionaryPage`, and cursor resets eliminating per-row-group `memset(0)`.
- **`20 MiB` wire-cap row groups + recycled `14 MiB` `SharedBuf` multipart buffers:** plus `384 KiB` TCP / `512 KiB` TLS `MyWire` drain windows, `TLS13_AES_128_GCM_SHA256` preference, single-body 15-col `stage_my_packet_batch`, and cached `DECIMAL(p,4)` staging.

### 4-Way Rotated Interleaved `n=3` Progression (`0.5 vCPU / 256 MB`, `--memory-swap=256m`, `APITAP_DEBUG` absent)

| Leg (`0.5c / 256m`, `n=3` rotated interleaved) | `0.69.10` plain | `0.69.10` PGO | New plain | New PGO | Plain Δ | PGO Δ |
|---|---:|---:|---:|---:|---:|---:|
| **MySQL → Iceberg plain** (`11.8M × 15`) | 20.343s | 19.852s | **18.945s** (`144.2 MB`) | **18.243s** `[17.296–19.336]` (**647K/s**, min **682K/s**, `140.1 MB`) | **-6.9%** | **-8.1% wall / -9.0% CPU** |
| **MySQL → Iceberg TLS** (`11.8M × 15`) | 28.851s | 27.198s | **25.988s** (`146.5 MB`) | **25.588s** `[23.573–25.828]` (**461K/s**, min **501K/s**, `147.1 MB`) | **-9.9%** | **-5.9% wall / -10.1% CPU** |
| **Postgres → Iceberg** (`10M × 15`, clean rerun) | 11.776s | 10.550s | **10.271s** `[9.971–10.368]` (**974K/s**, best **9.832s / 1.017M/s**, `113.5 MB`) | 10.976s (`113.4 MB`) | **-12.8%** | +4.0% |
| **Postgres → Iceberg skewed** (`10M × 15`, clean rerun) | 12.037s | 12.150s | **11.838s** `[11.443–12.312]` (**845K/s**, best **10.804s / 926K/s**, `145.0 MB`) | 12.474s (`148.9 MB`) | **-1.7%** | +2.7% |
| *Diagnostic: Postgres `10M × 3` (narrow)* | 4.347s | 4.492s | **3.890s** (**2.571M/s**, `135.6 MB`) | **4.032s** (**2.480M/s**, `137.4 MB`) | **-10.5%** | **-10.2%** |

- **10/10 Consecutive `256 MB` Memory Gate:** `10/10` PASS (`0` OOM), `max_peak = 144.1 MB` (`<= 205 MB` gate; PG `108.4–112.3 MB`, MySQL `134.6–144.1 MB`), `delta_chunks = 0` via PyArrow, DuckDB `2.0.1` `iceberg_scan` exact, `817/817` Rust unit tests PASS, `7/7` Iceberg E2E suite PASS.

### Head-to-Head vs Latest Open-Source Rivals (`0.5 vCPU / 256 MB` + `512 MB → 1 GB` Memory Ladder)

All contenders ran on the same Linux x86_64 host (`python:3.13-slim`, `--network=host`, `--cpus=0.5`, `--memory-swap` equal to `--memory`, `APITAP_DEBUG` absent, rotated interleaved `n=3` at `256 MB`, `n=1` memory ladder at `512 MB → 1 GB` for every contender that OOMed at `256 MB`), verified untimed via independent **DuckDB `2.0.1` `iceberg_scan`** (`COUNT(*)`, `MIN/MAX/SUM(id)`, `SUM(big_int)`, non-null checks across all 15 columns), and purged immediately after each leg.

#### Postgres `10,000,000 × 15` → Apache Iceberg (`0.5 vCPU`)

| Tool & Best Config | `256 MB` (`n=3` interleaved) | First Passing RAM | Passing `xfer_s` (`0.5c`) | Throughput | Peak RSS (`cgroup`) | `busy` (`cpu/wall`) | vs `apitap` @ `256 MB` | Exact |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| **`apitap` (PGO, 8 pipes, default)** | **12.613s** `[10.584–12.826]` | **256 MB** | **12.613s** (min `10.584s`) | **792.8K/s** (min `944.8K/s`) | **111.1 MB** `[109.2–135.5]` | 0.47 | **1.0×** | 3/3 EXACT |
| `DuckDB 2.0.1` (tuned `threads=1`) | OOM (`kernel_oom`, `200.6s`) | **512 MB** | 84.531s (`82.820s` @1G) | 118.3K/s (`120.7K/s` @1G) | 288.5 MB (`305.0 MB` @1G) | 0.48 | **6.7× slower** (`6.6×` @1G) | EXACT |
| `DuckDB 2.0.1` (default) | OOM (`kernel_oom`, `10.4s`) | **512 MB** | 88.540s (`81.725s` @1G) | 112.9K/s (`122.4K/s` @1G) | 346.0 MB (`311.7 MB` @1G) | 0.47 | **7.0× slower** (`6.5×` @1G) | EXACT |
| `ingestr v1.1.103` (tuned Go CLI) | OOM (`kernel_oom`, `66.3s`) | **1 GB** *(OOM @512M)* | 118.427s | 84.4K/s | 1024.0 MB | 0.49 | **9.4× slower** | EXACT |
| `PyIceberg 0.12.0 + ADBC 1.13.0` | OOM (`kernel_oom`, `165.2s`, `25k`) | **512 MB** (`100k`) | 150.159s (`147.860s` @1G) | 66.6K/s (`67.6K/s` @1G) | 317.3 MB (`307.7 MB` @1G) | 0.50 | **11.9× slower** (`11.7×` @1G) | EXACT |
| `PyIceberg 0.12.0 + ConnectorX 0.4.6` | OOM (`kernel_oom`, `10.5s`) | **512 MB** (`100k, p1`) | 197.835s (`192.433s` @1G) | 50.5K/s (`52.0K/s` @1G) | 424.6 MB (`396.1 MB` @1G) | 0.50 | **15.7× slower** (`15.3×` @1G) | EXACT |
| `dlt 1.33.0` (tuned `chunk=5k`) | **TIMEOUT (`> 600s`)** | `> 600s` @ `0.5c` | — | — | — | — | DNF (`> 47×`) | — |

#### MySQL `11,800,000 × 15` → Apache Iceberg (`0.5 vCPU`, plain TCP)

| Tool & Best Config | `256 MB` (`n=3` interleaved) | First Passing RAM | Passing `xfer_s` (`0.5c`) | Throughput | Peak RSS (`cgroup`) | `busy` (`cpu/wall`) | vs `apitap` @ `256 MB` | Exact |
|---|---:|---:|---:|---:|---:|---:|---:|:---:|
| **`apitap` (PGO, 8 pipes, default)** | **17.861s** `[17.007–18.543]` | **256 MB** | **17.861s** (min `17.007s`) | **660.7K/s** (min `693.8K/s`) | **137.3 MB** `[134.4–147.6]` | 0.48 | **1.0×** | 3/3 EXACT |
| `DuckDB 2.0.1` (tuned `threads=1`) | OOM (`engine_oom`, `34.3s`) | **512 MB** | 177.148s | 66.6K/s | 340.8 MB | 0.48 | **9.9× slower** | EXACT |
| `ingestr v1.1.103` (tuned Go CLI) | OOM (`kernel_oom`, `20.5s`) | **1 GB** *(OOM @512M)* | 179.327s | 65.8K/s | 1024.0 MB | 0.50 | **10.0× slower** | EXACT |
| `DuckDB 2.0.1` (default) | OOM (`engine_oom`, `33.4s`) | **512 MB** | 181.713s | 64.9K/s | 364.0 MB | 0.47 | **10.2× slower** | EXACT |
| `PyIceberg 0.12.0 + ConnectorX 0.4.6` | OOM (`kernel_oom`, `9.4s`) | **DNF (`> 1 GB`)** | OOM @512M & @1G | — | 1024.3 MB | 0.50 | DNF (`> 1 GB`) | — |
| `dlt 1.33.0` (tuned `chunk=5k`) | **TIMEOUT (`> 600s`)** | `> 600s` @ `0.5c` | — | — | — | — | DNF (`> 33×`) | — |

*(Note: PyPI does not publish an `adbc-driver-mysql` wheel.)*

#### `1,000,000 × 15` Wide at `0.5 vCPU / 256 MB` (`n=3` interleaved)

- **Postgres `1M × 15`:** **`apitap`** median **`2.394s`** `[2.237–3.052s]` (`417.7K/s`, `151.3 MB` peak, 3/3 exact) vs **`PyIceberg 0.12.0 + ADBC 1.13.0`** (calibrated to `batch=25k` + `gc.collect()`) median **`23.283s`** `[22.935–24.748s]` (`42.9K/s`, **`9.7×` slower**, `256.0 MB` peak, 3/3 exact). `DuckDB 2.0.1` (`engine_oom`), `PyIceberg + ConnectorX 0.4.6`, `ingestr v1.1.103`, and `dlt 1.33.0` all OOM at `256 MB`.
- **MySQL `1M × 15`:** **`apitap`** median **`2.238s`** `[1.911–2.812s]` (`446.8K/s`, `110.9 MB` peak, 3/3 exact). All four rivals (`DuckDB 2.0.1`, `PyIceberg + ConnectorX 0.4.6`, `ingestr v1.1.103`, `dlt 1.33.0`) OOM at `256 MB`.

#### Fairness & Methodology Disclosures

- **Best-config calibration at `256 MB`:** Before running the showdown, each rival was smoke-tested on 20k rows (11/11 PASS) and calibrated on `1M × 15` at `256 MB`: `DuckDB 2.0.1` tested `memory_limit` across `160MB`, `200MB`, and `210MB` with `threads=1, preserve_insertion_order=false, temp_directory='/tmp/duck'` (all hit `engine_oom` on the wide schema; scaled to `384MB` @ `512 MB` and `800MB` @ `1 GB`); `PyIceberg + ADBC` was tuned down to `batch=25k` at `256 MB` (making `1M` pass) and raised back to `100k` at `>= 512 MB`; `ingestr v1.1.103` tested both `GOMEMLIMIT=140MiB / --batch-size 8 --page-size 5000` and `GOMEMLIMIT=185MiB / --batch-size 16 --page-size 10000` with `--extract-parallelism 1 --destination-parallelism 1` (scaled to `420MiB` @ `512 MB` and `880MiB` @ `1 GB`); `dlt 1.33.0` used `backend="pyarrow"`, `chunk_size=5000`, `DATA_WRITER__BUFFER_MAX_ITEMS=2000`, `DATA_WRITER__FILE_MAX_ITEMS=25000`, `WORKERS=1`, and `float_val: double` hints.
- **`apitap` parallelism disclosure:** `apitap` (zero knobs) opened **`8` PK-range pipes** (`r.parallel = 8`) via its auto-planner. Inside a strict `--cpus=0.5` cgroup quota, extra pipes cannot buy extra CPU (`busy = 0.47–0.48`, CPU-quota saturated just like the rivals' `0.47–0.50`); they only overlap network and S3 wait.
- **One speedup ratio & wire floors:** In a `0.5 vCPU` quota cage, wall and CPU are one measurement for CPU-saturated runs (`busy >= 0.45`), so only one speedup ratio is reported. Reference raw wire drain floors at `0.5 vCPU`: single-stream `psql COPY BINARY → /dev/null` takes `27.4–29.6 s` on PG `10M × 15`; Linux kernel loopback `copy_to_user` alone takes `~4.8–5.0 s` (`2.4–2.5 CPU-s`) for PG `4.60 GB` wire and `~5.4–5.6 s` (`2.7–2.8 CPU-s`) for MySQL `5.65 GB` wire.

## Update (`0.69.0` – `0.69.3`): `0.5 vCPU / 256 MB` Capped Tier

Following the `0.69.0`–`0.69.3` direct wire-to-Parquet speed rounds (`PgParquetFramer` / `MyParquetFramer` staging binary wire frames directly into columnar ZSTD Parquet encoders), `iceberg://` runs at full 10M+ row scale inside the **`0.5 vCPU / 256 MB`** container cage (`--cpus=0.5 --memory=256m --memory-swap=256m`), every run verified exact against source:

| workload (`0.5 vCPU / 256 MB` container) | apitap (`0.69.2` / `0.69.3`) | peak RAM | rivals in `256 MB` |
|---|---|---|---|
| **Postgres → Iceberg `replace`**, `10M × 15` capped-cardinality (`0.69.2`) | **`9.94 s` (`1.01M rows/s`)** | `119 MB` | `dlt + pyiceberg` OOM-killed (`exit 137`) even at `1M` rows (`chunk_size` 250–2000); `ingestr` has no Iceberg dest |
| **Postgres → Iceberg `replace`**, `10M × 15` skewed wide (`0.69.2`) | **`11.06 s` (`904K rows/s`)** | `159 MB` | `4.6×` faster than `0.69.1` (`48.3–49.7 s`), `17.6×` faster than `0.68.0` (`194.6 s`) |
| **MySQL → Iceberg `replace`**, `11.8M × 15` wide (`0.69.2`) | **`18.85–19.94 s` (`592K–626K rows/s`)** (`26.68 s` TLS) | `144 MB` | `3.5×` faster than `0.69.1` (`66.97 s`) |
| **Postgres → Iceberg `append`**, `+1M × 15` delta (`0.69.0+`) | **`8.0–8.3 s`** | `≤ 190 MB` | commits append snapshot + watermark property atomically |
| **Postgres → Iceberg `merge`**, `1M × 15` upsert delta (`0.69.0+`) | **`8.8–10.3 s`** (idle re-run = `0` rows, `0` snapshots) | `≤ 190 MB` | streamed equality-delete row-delta snapshot |
| **Postgres → Iceberg `log_based` CDC**, `500K × 15` wide changes (`0.69.3`) | **`3.71 s` (`134.9K changes/s`)** | `109.2 MB` | `3.94×` faster than `0.69.2` |

## Original Birth-Certificate Race (`16 vCPU / 4 GB`)

| phase | apitap (`iceberg://`) | dlt 1.29.1 (filesystem + `table_format="iceberg"`) | pyiceberg 0.11.1 DIY (connectorx → arrow → REST) | ingestr v1.1.15 |
|---|---|---|---|---|
| **full** (10.3M rows) | **15.2 s** · 773 MB · MATCH | OOM-killed (peak = 4096 MB cap, 0 rows) | OOM-killed at 62 s (peak = cap, 0 rows) | no Iceberg destination |
| **append** (+1M delta) | **2.2 s** · 541 MB · MATCH | OOM-killed (kept re-loading its pending package) | unreachable — no state survived the full-load OOM | — |
| **merge** (1M delta upsert) | **3.8 s** · 383 MB · MATCH | OOM-killed | unreachable | — |

apitap's merge moved 1,050,000 rows (the 1M delta plus 50k watermark-tie
re-reads — merge deliberately uses `>=` so a tie can never be *skipped*; the
upsert dedupes re-reads for free) and committed one row-delta snapshot:
an equality-delete file of the delta's keys plus the delta's data files.
Read-back count after merge: 11,800,000 — exactly the source.

## What actually failed, precisely

- **dlt** extracts to local parquet first (≈6.5 min for phase-full on this
  box), then hands the load to pyiceberg — which logged
  `Unable to resolve region for bucket apitap-lake` against MinIO and
  crossed the 4 GiB ceiling; the kernel killed it. On every later phase it
  re-discovered the crashed run's pending load package and died the same
  way. A **fairness rerun** with root-cleaned state and explicit
  `AWS_ENDPOINT_URL` + `AWS_DEFAULT_REGION` (+ the same creds as env vars)
  reproduced both failures exactly: the region error, then peak = 4096 MB.
  Four attempts total, zero rows landed in any of them — its
  iceberg-on-S3-compatible path appears to both ignore the endpoint during
  region resolution and materialize beyond 4 GiB at this scale.
- **pyiceberg DIY** is the canonical hand-written path: `connectorx`
  `read_sql` → one arrow table → `catalog.create_table` + `append`.
  `read_sql` materializes the whole result set, so at 10.3M × 15 columns it
  was OOM-killed in about a minute — and because its watermark state lived in
  a local JSON file that never got written, both incremental phases died on a
  `KeyError` before moving a byte. That contrast is the design point: apitap
  keeps the watermark in the Iceberg table's own properties, in the same
  snapshot commit as the data. There is no local state to lose.
- **ingestr** (v1.1.15) has no Iceberg destination at all — verified by
  grepping the installed package: zero mentions.

## Validation notes (honesty section)

- Full and append phases were validated with DuckDB's `iceberg` extension
  (`iceberg_scan` on the exact `metadata-location`), count + `sum(id)`
  against live Postgres.
- The merge phase exposed a **reader**-side limit: DuckDB's `iceberg_scan`
  ground through 30+ GB of RAM applying a 1.05M-key equality delete to an
  11.8M-row table and had to be killed. The recorded MATCH comes from a
  semantically identical manual merge-on-read query (older-sequence files
  anti-joined against the delete file's keys, newer-sequence files unioned)
  which finishes in seconds. Engines differ in MoR read maturity; the
  *written* layout is spec-correct either way.
- The smoke suite (same raw log) also validates upsert content directly:
  after two merges, `small_str='UPDATED'` row counts in the table equal the
  source exactly (200,000 = 200,000), and DuckDB *did* apply the smaller
  smoke-scale equality deletes correctly.

## Why apitap holds at 4 GB

Same reason as every other route: the engine never materializes the table.
Postgres binary COPY streams through the parquet encoder into S3 multipart
parts, ~8 MiB in flight per pipe; the Iceberg commit at the end is a few KB
of Avro manifests plus one REST POST. Peak memory is pipes × chunk, not table
size. The 100 GB ladder in [profiling.md](profiling.md) is the same story
with three more zeros.
