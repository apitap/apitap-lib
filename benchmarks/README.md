# Benchmark methodology

Every number apitap publishes comes from the harness in this directory. This page
records what runs, where the numbers came from, and what the results do and do not
show. If anything here looks unfair, open an issue; the harness is small enough
to audit in one sitting.

Companion write-ups in this directory:

- **[profiling.md](profiling.md)** — the hot-path profiling story (hotpath-rs,
  feature-gated in the crate), the buffer-recycling optimization it produced
  (alloc churn −95%, peak RSS −42%), the 44 MB floor probes, the **100 GB
  ladder** (232M rows through 256→44 MB containers), and the same-box control
  runs where latest ingestr and dlt+pyarrow OOM in ~21 s.
  Raw: [100gb-ladder-raw.log](100gb-ladder-raw.log),
  [hotpath-profile-raw.log](hotpath-profile-raw.log).
- **[mimalloc-ab.md](mimalloc-ab.md)** — the allocator swap that measured worse
  and was rejected — twice: Round 2 re-ran it on the recycled engine and it
  lost again (RSS +25-50% for a wash in time). The allocator question is
  closed. Raw: [mimalloc-ab-raw.log](mimalloc-ab-raw.log).
- **Session 2** (in [profiling.md](profiling.md), same page, later section) —
  the retune the 100 GB ladder paid for: the memory→pipes budget refitted to
  measured whole-container peaks (locked by a unit test), **auto thin pipes**
  (2 MiB chunks when memory — not CPU — caps the pipe count: the 128 MB tier
  went 58 s → 23.4 s on 10M rows), and the MySQL 8.4 silent-hang fix
  (mysql_async 0.37 + a 30 s loud deadline on every sink connection).
  Raw: [session2-raw.log](session2-raw.log).
- **[gcp-benchmark.md](gcp-benchmark.md)** — dedicated-machine rounds on
  Google Cloud. Round A/B: every tool uncapped on equal hardware. **Round C:
  the same 232M-row / 101 GB table as the OVH ladder on a three-machine
  internal-VPC rig — apitap 30.3 s (×3, checksum-matched, ~3.3 GB/s); latest
  ingestr and dlt+pyarrow had landed 0 rows when cut.**
  Raw: [gcp-round-c-raw.log](gcp-round-c-raw.log).
- **[logbased-cdc.md](logbased-cdc.md)** — `mode="log_based"` batch CDC: the
  correctness e2e (PK-change, insert+delete-in-window, empty string, 200 KB
  unchanged-TOAST — all row-by-row validated) and a head-to-head against
  ape-dts on one 650K-event window. Includes the apply mistake their
  design caught us in (ON CONFLICT vs clear-then-insert, 16.2 s → 2.8 s)
  and where the remaining time honestly goes (Postgres's own logical
  decoding). Raw: [logbased-cdc-raw.log](logbased-cdc-raw.log).
- **[bench-capped-my-ch-0.57.md](bench-capped-my-ch-0.57.md)** — the capped
  tier, MySQL → ClickHouse: 10 tables × 1M rows × 15 columns, all ten
  synced concurrently in ONE job inside ONE container at **0.5 CPU / 256 MB**,
  3 interleaved rounds. **apitap 0.57.0 (PyPI): median 36.1 s, 99 MB peak,
  30/30 tables checksum-MATCH. ingestr 1.1.61: OOM-killed in 6 of 6 legs
  (both its native 10-process model and one process at a time), 0 rows** —
  plus a ceiling probe locating that cage at 100k–400k rows for one table.
  Raw: [bench-capped-my-ch-0.57-raw.log](bench-capped-my-ch-0.57-raw.log).
- **[iceberg-showdown.md](iceberg-showdown.md)** — the `iceberg://`
  destination's full-load speed round & latest-rivals showdown at **0.5 vCPU /
  256 MB** (+ `512 MB → 1 GB` memory ladder): **apitap 12.61 s** (`111 MB` peak)
  on Postgres `10M × 15` and **17.86 s** (`137 MB` peak) on MySQL `11.8M × 15`,
  all verified exact via DuckDB `2.0.1` `iceberg_scan`, while `DuckDB 2.0.1`,
  `ingestr v1.1.103`, `PyIceberg 0.12.0` (`ADBC` / `ConnectorX`), and `dlt 1.33.0`
  all OOM/timeout at `256 MB` and remain `6.5–15.7×` slower even at `512 MB–1 GB`;
  plus the original three-phase `16 vCPU / 4 GB` race (**15.2 s · 2.2 s · 3.8 s**).
  Raw: [iceberg-showdown-raw.log](iceberg-showdown-raw.log).
- **[bench-capped-pg-ch-0.57.md](bench-capped-pg-ch-0.57.md)** — the capped
  tier, Postgres → ClickHouse: 10 × 1M rows in one job at **0.5 CPU / 256 MB**,
  **apitap 0.57.0 median 18.4 s, 119 MB peak, 30/30 MATCH**; walshadow 0.1.2
  OOM-killed in 6/6 legs (its base backup alone needs ~550 MB; at 1 GB it
  lands all ten in ~125 s). Raw: [bench-capped-pg-ch-0.57-raw.log](bench-capped-pg-ch-0.57-raw.log).
- **[bench-capped-pg-ch-cdc-0.57.md](bench-capped-pg-ch-cdc-0.57.md)** — the
  same tier, **CDC**: thirty tables in ONE group (one slot, one publication,
  one call), **30M-row bootstrap in a median 63.8 s at 105 MB, 60/60 MATCH**;
  walshadow OOM-killed in 8/8 legs; then a five-minute window of 2.97M
  changes drained at a 65.6 MB peak that does not trend up.
- **[bench-capped-my-ch-cdc-0.57.md](bench-capped-my-ch-cdc-0.57.md)** — the
  MySQL-source twin: 30 tables, **30M-row bootstrap in 106.2 s at 119 MB,
  60/60 MATCH**, then 2.97M changes at a flat 55.5 MB peak — and the honest
  number that started the next campaign: **2,880 changes/s** while busy, the
  MySQL group applying its members serially.
- **[bench-capped-pg-ch-cdc-stress-0.57.md](bench-capped-pg-ch-cdc-stress-0.57.md)**
  — the question "can 0.5 CPU / 256 MB absorb 1,000,000 changed rows per table
  per minute across 30 tables?" and the answer **no**, with the shape of the
  no: the writer offered ~1.03M/table/min, the slot was lost before the drain
  committed a change, and the refusal said so.
- **[cdc-steady-30t-0.58.md](cdc-steady-30t-0.58.md)** — the 0.58 campaign on
  that 30-table group: quota-aware apply lanes, one batched state write per
  window, the statement census, binary pgoutput measured and left opt-in, and
  the record that stands — **31,679 changes/s = 1.90M/min pure catch-up at
  0.5 CPU (15.35 µs/change, 163 MB, 30/30)**, ~1.50M/min paced; the curve is
  flat above 1 CPU and the ledger says why. The 2M/min verdict is "not
  reached", in those words.
- **[wal-tcp-cost-0.58.md](wal-tcp-cost-0.58.md)** — the measurement B2.7
  asked for: the WAL stream is already coalesced to ~0.6 packets per change,
  the removable transport share is single digits, so a Unix socket is not the
  lever — the per-change cost is userspace and scheduler, which is where the
  3M/min design goes ([docs/design/](../docs/design/)).
- **[cdc-stress.md](cdc-stress.md)** — 80M changes through a 256 MB box: ten
  tables into ClickHouse from Postgres and from MySQL, CDC side at
  0.5 CPU / 256 MB, writer unconstrained; 40M rows verified per source. The
  v0.30.0 update on the page: 132K changes/s on the 5-column rig, 37K/s on
  the 15-wide-column rig — 92% of what `pg_recvlogical` manages in the same
  cage doing nothing but receiving.
- **[changelog-cdc.md](changelog-cdc.md)** — `changelog=True` vs replica:
  free on the Postgres lane, 34% faster on the MySQL one (113.8K/s), and
  where the recorded 132–135K/s headline comes from.
- **[gcp-cdc-100tables.md](gcp-cdc-100tables.md)** — the 13-part ledger: 100
  tables × 15 columns, 10M and 100M changes per round, the serial bottleneck
  found (one walsender per slot), `slots=N` swept (4 slots: 121,789 →
  278,947 changes/s), the 100M/minute attempt from four sharded sources, and
  apitap vs PeerDB at equal cages — including the rounds that refuted our own
  theories. The summary is in [docs/vs.md](../docs/vs.md).
- **[read-showdown.md](read-showdown.md)** — `apitap.read()` → polars vs
  connectorx and ADBC, with the audit that retracted one of our own numbers
  (5.2× became 2.6×, and the page says why).
- **[tpch-cross-engine.md](tpch-cross-engine.md)** — TPC-H SF 33.34 across a
  live Postgres and a live MySQL, landed as a Parquet lake and joined, every
  stage inside 0.5 CPU / 256 MB.
- **[wan-latency.md](wan-latency.md)** — what added RTT costs a transfer: the
  prediction that parallel pipes widen the gap under latency was tested and
  came back false (the gap narrows), with the netem rig that showed it.
- Engineering ledgers behind the releases, kept as written:
  [cdc-apply-0.28.0.md](cdc-apply-0.28.0.md), [cdc-apply-profile.md](cdc-apply-profile.md),
  [ch-ingest-r3.md](ch-ingest-r3.md), [ch-ingest-receipts.md](ch-ingest-receipts.md),
  [bq-cdc-optimize.md](bq-cdc-optimize.md), [drepper-notes.md](drepper-notes.md).

## What the harness measures (and how)

Features of [`run-server.sh`](run-server.sh) that the write-ups above rely on —
each added when a benchmark outgrew the previous version of the harness:

- **`PEAK_MB`** — every run prints the container cgroup's `memory.peak`; peak
  RSS is a first-class output next to wall time (added when the mimalloc A/B
  needed trustworthy memory numbers).
- **Scale-safe cross-engine checksums** — string columns validate via an
  order-independent SUM of per-row 32-bit md5 prefixes, computed independently
  by Postgres and ClickHouse and compared as one string. The previous
  `md5(string_agg(...))` crossed Postgres's 1 GiB buffer limit around ~110M
  rows — at 232M the *validator* broke before the engine did. The two
  formulations were verified byte-identical on both engines before the swap.
- **Cached source checksums** — the source sum is a full-table scan that only
  changes when the seed does; it is cached per (db, table, validator-formula
  hash) and invalidated on re-seed, so a 5-rung ladder pays the ~10-minute
  scan once.
- **`PARALLEL=` / explicit `chunk_bytes`** — env passthrough for pipe-count
  and chunk experiments (how the forced-pipe rows in the 100 GB ladder and the
  thin-pipe cells were produced). Auto behavior is always reported alongside.
- **Dest hygiene** — every run ends by dropping the destination table and
  staging; competitor runs get identical treatment, and any capped/killed run
  records the rows that had actually landed at cut time.

## What is compared

PG→PG full-table transfer: **apitap** (this library) vs **[ingestr](https://github.com/bruin-data/ingestr)**,
the closest comparable OSS tool (single-command DB→DB copies, Python ecosystem).

To keep it apples-to-apples we run **ingestr's own benchmark**, not one we invented:

- **Schema + data**: [`seed.sql`](seed.sql) is ingestr's benchmark table verbatim —
  the 15-column schema from their `benchmarks/sql/postgres_seed.sql` and the value
  generators ported 1:1 from their `benchmarks/sql/duckdb_seed.sql` (same string
  shapes, same distributions, same JSONB payloads).
- **Invocation**: ingestr is called exactly as their own benchmark runner calls it
  (`ingestr ingest --source-uri … --source-table … --dest-uri … --dest-table …
  --yes --full-refresh`), at their **latest release** (1.0.75 at the time of the
  recorded runs — their own runner pins the older 0.14.141, which is slower; we
  benchmark against the newest because that is the fairer fight).
- **Work**: both tools perform a full refresh of the same table into the same
  destination database. apitap runs with **zero configuration** — no knobs set; it
  auto-sizes to whatever CPU/memory it finds.

The later comparisons on this page and in the companion ledgers keep that rule
and widen the field: dlt in all three of its backends, ape-dts and pipelinewise
on CDC, walshadow and PeerDB on ClickHouse, connectorx and ADBC on `read()`.
Every rival runs its own documented or source-verified best configuration, a
number counts only after the destination is read back and matches the source,
and a run that was wrong is kept on the page with the correction.

## Validation — a time only counts if the data is right

After each tool finishes, the destination is checksummed against the source with 19
per-column aggregates (row count, integer sums, `md5(string_agg(… ORDER BY id))` for
strings, float/decimal sums, boolean counts, min/max for date/timestamp/timestamptz,
a JSONB field digest). **Any mismatch fails the run.** The test suite
(`py-apitap/tests/test_ingestr_schema.py`) additionally asserts the destination's
*column types* match the source exactly.

## Recorded results

### Ubuntu VPS, resource-capped (2026-07-10)

Environment:

- Host: Ubuntu VPS (OVH), 16 vCPU / 61 GB, NVMe; otherwise-idle.
- **Each tool ran inside its own docker container capped at `--cpus=2 --memory=2g`**
  (`python:3.12-slim` base). No other limits or tuning for either tool.
- Timing measured **inside** the container around the transfer only — container
  startup, image pulls, and pip/uv installs are excluded (all images warm).
- Postgres: `postgres:16-alpine` in docker, `--shm-size=1g`, source and destination
  databases on **one instance** (loopback; see "what this does not show").
- apitap 0.1.0 (this repo, `pip`-built wheel), ingestr 1.0.75 on Python 3.12.

| rows | apitap | ingestr 1.0.75 | speedup | validated |
|---|---|---|---|---|
| 1,000,000 | **4.9 s** (2 pipes) | 55.5 s | 11.4× | both ✅ |
| 10,000,000 | **40.7 s** (2 pipes) | 564.8 s | **13.9×** | both ✅ |

Notes observed during the runs:

- apitap auto-clamped to 2 parallel pipes — `num_cpus` reads the cgroup limit, so the
  auto-sizing needed no flags.
- The gap is partly structural, visible live in `pg_stat_user_tables`: dlt (ingestr's
  engine) full-refresh loads all rows into a temp table
  (`…_ti_<timestamp>`) and then **rewrites every row** into the final table — two full
  writes. apitap COPYs once into a staging table and swaps it in with a metadata-only
  `DROP` + `RENAME` in one transaction.
- `docker stats` during the runs told the deeper story: **apitap's container idled at
  ~24% of one core** (it pipes bytes; the actual work happens inside Postgres — the
  destination's write path is the bottleneck, i.e. the transfer runs as fast as the
  database itself can go), while **ingestr pegged its CPU cap** (it decodes every row
  into Python objects and re-encodes them — its own CPU is its bottleneck). Giving
  apitap more cores wouldn't make it faster; giving ingestr more cores would, at cost.

### Postgres → ClickHouse, same environment (2026-07-11)

Same harness (`DEST=clickhouse ./benchmarks/run-server.sh`), same caps (2 vCPU / 2 GB
per tool), destination `clickhouse-server:24.8` in docker, ingestr via dlt's native
clickhouse destination. Validation adds cross-engine normalization (decimal
`trim_scale`, formatted timestamps, `Int128` big-int sums — ClickHouse's plain `sum()`
wraps Int64 silently at 10M of this data) and still requires every aggregate to match.

| rows | apitap | ingestr 1.0.75 | speedup | validated |
|---|---|---|---|---|
| 1M | **4.7 s** | 14.1 s | 3.0× | both ✅ |
| 10M | **10.7 s** | 134.7 s | **12.6×** | both ✅ |

The apitap 10M number is the result of a measured optimization ladder (each step
checksum-gated): 37.5 s CSV baseline → parallel range pipes (17.1) → TSV (14.9) →
work-stealing span queue + one insert per worker (13.9) → **Postgres binary COPY
transcoded in-flight to RowBinary (10.4–10.7)**. At that point the source database
itself is the wall: 16 parallel `COPY … (FORMAT binary)` to `/dev/null` — no apitap,
no ClickHouse — measure ~11 s on this host. The tool's own container is idle enough
that capping it at 2 vCPU vs uncapping it changes nothing; throughput scales with the
databases' cores.

### MySQL → ClickHouse, same environment (2026-07-11)

Same harness pattern and caps; source `mysql:8` in docker, seeded by
[`seed_mysql.sql`](seed_mysql.sql) (the same 15 generators ported to MySQL dialect).
MySQL has no COPY protocol, so apitap decodes the wire values and encodes RowBinary
directly — a fundamentally more expensive source than Postgres, visible in the numbers.
String checksums use order-independent `SUM(CRC32(col))` on both engines
(a 10M `GROUP_CONCAT` is not practical on MySQL); ints, exact decimals, dates,
timestamps (UTC session) and a JSON field are validated as before.

| rows | apitap | ingestr 1.0.75 | speedup | validated |
|---|---|---|---|---|
| 10M | **17.9 s** (16 pipes) | 107.1 s | **6.0×** | both ✅ |

Unlike the Postgres routes (byte pipes), the MySQL decode is real CPU inside apitap —
so this route scales with the TOOL's cores too. Same run with more CPU for apitap's
container (MySQL at a 6 GB buffer pool): 4 vCPU → 10.8 s, 8 vCPU / 24 pipes →
**10.0 s**, and it plateaus there — at that point MySQL itself serving 10M rows over
its per-row wire protocol is the measured wall (12 vCPU and uncapped runs land the
same). A protocol without bulk export sets a higher floor than Postgres' COPY.

### MySQL → Postgres, same environment (2026-07-11)

Same caps and pattern; apitap decodes the MySQL wire values and encodes Postgres
**binary COPY** directly (exact `numeric` up to DECIMAL(65) via digit-string encoding,
`BIGINT UNSIGNED` → `numeric(20,0)`, JSON → `jsonb`, epochs rebased) into a staging
table swapped in atomically. Validation: full-table aggregates (counts, integer sums,
exact decimal, byte lengths, date/timestamp bounds under a UTC session) plus an
ordered-md5 content hash over a 1-in-997 sample of the string and JSON columns
(a 10M `GROUP_CONCAT` is not practical on MySQL).

| rows | apitap | ingestr 1.0.75 | speedup | validated |
|---|---|---|---|---|
| 10M | **23.8 s** (8 pipes) | 504.7 s | **21.2×** | both ✅ |

### Grand run — all four routes at 8 vCPU / 4 GB each (2026-07-11)

One sequential run of every route × both tools, identical caps of **8 vCPU / 4 GB per
tool**, same seeds, every result checksum-validated (the PG-source routes with the
17-aggregate canonical checksum; the MySQL-source routes with full aggregates plus a
1-in-997 ordered-md5 content sample — remember MySQL's `group_concat_max_len`
defaults to 1024 BYTES, which silently truncates and once produced a false MISMATCH
for both tools until bumped):

| route | apitap | ingestr 1.0.75 | speedup |
|---|---|---|---|
| Postgres → Postgres | **21.2 s** (8 pipes) | 509.2 s | 24.0× |
| Postgres → ClickHouse | **10.6 s** (16 pipes) | 110.1 s | 10.4× |
| MySQL → ClickHouse | **10.7 s** (16 pipes) | 95.0 s | 8.9× |
| MySQL → Postgres | **19.5 s** (12 pipes) | 505.6 s | **25.9×** |

Two observations. apitap's PG→PG dropped from 40.7 s (2 pipes under the 2-vCPU cap) to
21.2 s at 8 auto pipes: the routes scale with cores. ingestr's times barely moved
from the 2-vCPU runs (564.8→509.2, 134.7→110.1, 107.1→95.0, 504.7→505.6) — extra
cores don't help a mostly serial pipeline.

### Big box — 16 vCPU / 4 GB each, stock databases (2026-07-11)

Fresh stock containers with log caps, fresh seeds, both tools capped identically at
the host's full 16 cores (so tool and databases share the machine — effectively
uncapped). apitap counts validated on every route:

| route | apitap | ingestr 1.0.75 | speedup |
|---|---|---|---|
| Postgres → Postgres | **27 s** (8 pipes) | 545 s | 20.2× |
| Postgres → ClickHouse | **13 s** (16 pipes) | 119 s | 9.2× |
| MySQL → ClickHouse | **14 s** (16 pipes) | 100 s | 7.1× |
| MySQL → Postgres | **27 s** (12 pipes) | 520 s | 19.3× |

(Ops footnote: the first attempt at the ingestr legs died because a NEIGHBORING
container on the host, unrelated to either tool, was in a logging loop that filled
the disk. The legs were re-run after cleanup.)

### Tiny box — 0.5 vCPU / 256 MB each (2026-07-11)

The smallest container anyone would rent, both tools capped identically, 10M rows,
stock databases. apitap completed every route with validated counts (its pipe count
auto-derives from the cgroup's CPU **and memory** — an earlier build OOM'd here at the
CPU-derived 8 pipes, which is exactly why the memory cap exists). ingestr also
completed every route (dlt spills to disk) — 7.5–15× slower:

| route | apitap | ingestr 1.0.75 |
|---|---|---|
| Postgres → Postgres | **68 s** (1 pipe) | 868 s |
| Postgres → ClickHouse | **28 s** (5 pipes) | 428 s |
| MySQL → ClickHouse | **53 s** (8 pipes) | 399 s |
| MySQL → Postgres | **58 s** (4 pipes) | 849 s |

(Two ingestr legs initially failed on this host because the benchmark itself had
filled the disk; they were re-run after cleanup and passed — recorded here because a
benchmark that hides its own operational mistakes isn't worth trusting.)

### vs dlt directly — default, pyarrow, and connectorx backends (2026-07-12)

ingestr is a CLI over [dlt](https://dlthub.com); to separate the wrapper from the
engine we also ran dlt's own `sql_database` source directly, in its three documented
backends, against the same seeds, same box, same caps (16 vCPU / 4 GB each), auto
settings on both sides. apitap here is the PGO release wheel; every completed result
below checksum-validated:

| route | apitap (PyPI wheel) | dlt (default) | dlt + pyarrow | dlt + connectorx |
|---|---|---|---|---|
| Postgres → Postgres | **20.2 s** | 2 604 s (43 min) | 708 s | OOM-killed |
| Postgres → ClickHouse | **9.9 s** | 1 893 s | 360 s | OOM-killed |
| MySQL → ClickHouse | **10.4 s** | 2 231 s | failed (type inference) | OOM-killed |
| MySQL → Postgres | **22.5 s** | 2 899 s (48 min) | failed (type inference) | OOM-killed |

(Re-run in full after apitap 0.1.0 shipped, with apitap installed from PyPI like any
user would — `pip install apitap`, wheel sha256 verified identical to the release
build. dlt's numbers reproduced within 0.1–2% of the previous day's run.)

Notes, all reproducible:

- **dlt default (sqlalchemy backend)** moves row objects through Python one at a
  time — 125–210× slower than apitap. ingestr's 508 s on the same pg→pg route shows
  how much of ingestr's speed is ingestr's own tuning on top of dlt, not dlt itself.
- **dlt + pyarrow** (the Arrow path) is a real ~4× improvement over dlt's default —
  and still 33–35× slower than apitap where it runs. On the MySQL source it failed
  outright with auto settings: dlt infers MySQL `DOUBLE` as `decimal(38,9)` and the
  Arrow conversion refuses (`PyToArrowConversionException … Consider setting
  precision and scale hints`) — moving this table requires hand-written schema hints.
- **dlt + connectorx** (the Rust/Arrow extractor, dlt's fastest documented backend)
  was OOM-killed (exit 137) on ALL four routes: it materializes the full result set
  in memory, and 10M rows does not fit in the same 4 GB cap apitap runs in — apitap
  moves the same table in 256 MB. Bounded memory is a design property, not a knob.
- **Tuning dlt per dltHub's own benchmark blog changes nothing here.** We re-ran
  the pyarrow legs with the exact recipe from
  [dlthub.com/blog/benchmark-dlthub](https://dlthub.com/blog/benchmark-dlthub)
  (workers 8/8/8, `chunk_size=150000`, typed loader formats — parquet for
  ClickHouse, csv for Postgres): pg→ch 370 s (vs 360 s untuned), pg→pg 701 s (vs
  694 s). dlt's workers parallelize across *tables*; their TPC-H benchmark had
  eight. On the single-big-table job — the case this benchmark measures — dlt's
  extract is one sequential reader no matter the settings, while apitap
  parallelizes *within* the table over key ranges. Their headline (~360M rows/hour,
  tuned, narrow TPC-H rows, BigQuery file loads) and our measurement (~100M
  rows/hour on this wider table) are consistent once row width and table count are
  accounted for; apitap moves ~3.5B rows/hour on the same table, untuned.
- dlt's ClickHouse destination ignores `http_port`/`secure` URL query parameters;
  they must be passed as `DESTINATION__CLICKHOUSE__CREDENTIALS__*` env vars (the
  first attempt at every CH leg failed on TLS port 8443 until we did).
- The two dlt-default `→ Postgres` legs outlived our first 40-minute timeout; they
  were left to finish and their full wall times are reported.

**"But dltHub's own benchmark says 360M rows/hour?"** It does — and both numbers are
right. Rows are not a unit: their TPC-H rows average **185 bytes** (43.3M rows = 8 GB);
this benchmark's rows average **462 bytes** (10M rows = 4.41 GB, measured with
`pg_table_size`). Normalize to bytes and their tuned headline is **68 GB/hour** while
dlt+pyarrow measured here does **44 GB/hour** on one wide table — the same class once
you account for the remaining two differences: TPC-H is *eight* tables (dlt's workers
parallelize across tables, so their extract ran 8 streams where a single-table job
gets one), and their destination is BigQuery, which ingests uploaded parquet files
server-side, outside the measured pipeline. apitap on the same single table moves
**~1.6 TB/hour** (4.41 GB in 9.9 s) — ~23× their headline per byte, untuned, from the
published wheel.

### Scale check — 100M rows / 46 GB, one transfer (2026-07-12)

To make the throughput claim honest beyond a 10-second burst, the pg→ch route was
re-run at 10× the size: 100M rows (46.4 GB by `pg_table_size`, same 464-byte rows),
apitap installed from PyPI, same 16 vCPU / 4 GB cap. **139.2 s, 32 pipes,
checksum-MATCH — a measured 1.2 TB/hour**, sustained past the source's page cache
(the 10M table fits in RAM; this one doesn't, so real disk reads are included).
Row-rate: ~2.6 billion rows/hour.

### M2 Pro laptop, uncapped (2026-07-10)

MacBook M2 Pro (10 cores / 16 GB), docker PG, no resource caps, 100k rows, warm
caches: apitap 0.4 s vs ingestr 1.0.75 2.9 s. Small-row runs flatter apitap (fixed
per-run overhead dominates ingestr at this scale) — treat the capped 10M run above as
the representative number.

### Postgres → BigQuery — apitap vs ingestr vs dlt (2026-07-15)

Same 10M-row / 15-column table, same VPS (OVH Canada), BigQuery dataset in
`US`, each tool in its own container capped at **2 vCPU / 2 GB**, timed inside
the container (image build/install not counted), 9 aggregate checksums
(count, sums, decimal sum, string lengths, bool count, max timestamp/date)
required to MATCH Postgres before a time counts. The BigQuery project is a
**sandbox (no billing)** — every tool used the free load-job path.

| tool | wall time | vs apitap | validated |
|---|---|---|---|
| **apitap** (this repo) | **41.7 s** | — | 9/9 MATCH |
| ingestr 1.0.75 | 860 s | 20.6× slower | 9/9 MATCH |
| dlt 1.x default (`sql_database`, no backend hint) | 2,160 s | 51.8× slower | 9/9 MATCH |

Uncapped, apitap does the same transfer in **37.2 s** over 8 pipes.

The apitap number was 85.1 s when this table was first recorded; the
optimization pass below (same day, same environment, re-validated) halved
it. The ingestr/dlt numbers predate that pass but their tooling didn't
change; the ranking wasn't close either way.

Scripts: [`run-bigquery.sh`](run-bigquery.sh) (all three tools, env-driven
caps/rows/backend) + [`validate-bigquery.sh`](validate-bigquery.sh) (the 9
aggregates). The tiny-box run is the same script with
`ROWS=1000000 CAP_CPUS=0.5 CAP_MEM=256m DLT_BACKEND=pyarrow`.

Honest notes:

- All three tools ingest through BigQuery **load jobs** (free); the gap is in
  the extract/encode leg, not in BigQuery. dlt's default backend extracts
  row-by-row in Python (one core pegged for ~31 of its 36 minutes); ingestr
  (dlt underneath, tuned) streams via its own arrow path. apitap reads
  Postgres text COPY and transcodes to gzipped NDJSON in Rust, N pipes in
  parallel, each feeding its own resumable load job.
- Network context matters: the runner is in Canada, the dataset in `US`
  multi-region. gzip (~5× fewer bytes on the wire) is part of apitap's
  margin; a runner inside GCP would shrink the upload leg for everyone.
- Two earlier dlt runs "failed silently" — that was a bug in OUR harness
  (`docker run` without `-i`, so the pipeline script never reached Python),
  not in dlt. Fixed, rerun, and the number above is dlt's real one.
- One ingestr run was discarded because our validator, not ingestr, was
  wrong (`bool` lands as BOOL vs apitap's INT64; the comparison query needed
  a cast). Its second run differed by 1.7% (875 s vs 860 s).
- Types differ slightly across tools (BOOL vs INT64 for `boolean`; ingestr
  and dlt add `_dlt_id`/`_dlt_load_id` columns). Checksums compare the 15
  source columns only.

### Postgres → BigQuery on a tiny box — 0.5 vCPU / 256 MB (2026-07-15)

Same environment as above, 1M rows (kept small deliberately — the project now
has billing enabled and validation queries are billed), each tool capped at
**0.5 vCPU / 256 MB**:

| tool | outcome | validated |
|---|---|---|
| **apitap** | **16–18 s**, 2 pipes (27.4 s before the optimization pass) | 9/9 MATCH |
| ingestr 1.0.75 | **OOM-killed** (exit 137) ~100k rows in; its own progress log read 310 MB just before the kernel killed it | no table landed |
| dlt 1.x + pyarrow backend | **OOM-killed** (exit 137) during extract | no table landed |

This is the point of the streaming design rather than a gotcha: apitap's
memory is bounded by pipe count × chunk buffers (~tens of MB), independent of
table size, so the same 256 MB container that moves 1M rows also moves 100M.
ingestr at 2 vCPU / 2 GB reported a 556 MB peak on the 10M run — it needs the
headroom; at 256 MB it cannot finish 1M. Both failures were rerun once to
capture the real exit codes; neither is a harness artifact this time.

### The BigQuery optimization pass (2026-07-15) — instrument first, then cut

Per-phase instrumentation (`APITAP_DEBUG=1`) on the tiny box showed the time
was NOT where intuition said (gzip was 1.4 s): the wall was `job_wait` —
gzip files aren't splittable, so BigQuery parsed each worker's single big
file single-threaded while apitap sat idle. Levers, one at a time, 3 runs
each, checksums on every configuration:

1. **File rotation + background job polls** — a new load job every ~12 MiB
   compressed, polled while the next file streams (job_wait 14–18 s → 5–9 s).
2. **CSV instead of NDJSON** — probed live that BigQuery CSV keeps the
   NULL vs empty-string distinction (unquoted empty = NULL, quoted `""` =
   empty), so the reason for NDJSON was void; ~40% fewer bytes into the
   compressor, much faster server-side parse (job_wait → 2.7–4 s).
3. **zlib-rs gzip backend + bulk-run escape loops** (transcode −30%).
4. **Client-side watermark** — loaders track `MAX(cursor)` during transcode;
   one less billed query per incremental run.
5. **Per-worker staging tables + time-gated rotation** — BigQuery allows ~5
   metadata updates / 10 s / table; fast workers sealing 12 MiB files every
   second tripped `rateLimitExceeded` at 10M. Each worker now loads into its
   own staging (one multi-source copy job finalizes) and seals at
   ≥12 MiB **and** ≥6 s (hard cap 96 MiB).

6. **Parquet lane** (binary COPY → typed column chunks → Parquet ZSTD-1, no
   text round-trip, no `arrow` dependency) — BigQuery's fastest parse
   (job_wait ~2-3 s at every scale). Its typed builders cost more CPU per
   row than CSV string-slinging, so it wins where cores exist and loses on
   half-core boxes: the lane is picked per connection (4+ pipes → Parquet,
   fewer → CSV). Measured: 10M uncapped 37.2 → **26.9-27.9 s**; 10M at
   2 vCPU statistically tied (41.7 vs 41.7-45.6); tiny box stays on CSV.
   `json`/`jsonb` land as STRING on this lane (BigQuery rejects Parquet
   loads into JSON columns).

Net: 10M capped 85.1 s → **41.7 s**; 10M uncapped 71.2 s → **26.9 s**;
tiny-box 1M 27.4 s → **16–18 s**. All re-validated 9/9.

## What these runs do NOT show

Recorded honestly, because a benchmark is only useful if its edges are visible:

- **No WAN**: source and destination Postgres were on the same host (loopback). The
  recorded runs measure tool overhead + throughput under identical conditions, not
  network transfer. A follow-up 1M run with source and destination as **two separate
  Postgres instances** (each its own container/WAL/buffers) landed within noise of the
  single-instance numbers — apitap 4.5 s vs ingestr 56.3 s (12.6×), both validated —
  so the topology isn't what the gap is made of. WAN-separated runs are future work.
- **The Postgres server itself was uncapped** (both tools hit the same server, so this
  is symmetric, but absolute numbers depend on it).
- **First-run install time is excluded by design** — the first ingestr invocation
  downloads its dependency tree; we report warm runs only. apitap's wheel install is
  likewise excluded.
- **One workload**: full-refresh of one wide table. Incremental syncs, many-small-runs,
  and non-Postgres routes are not covered by these numbers.
- ingestr runs on Python **3.12** rather than 3.13 because its `pendulum` dependency
  ships no CPython 3.13 arm64 wheel and its sdist fails to build (pyo3 link error);
  the ingestr version is identical.

## Reproduce it

Laptop (docker + uv required):

```bash
uv venv .venv && uv pip install -e py-apitap --python .venv/bin/python
.venv/bin/python benchmarks/run.py --rows 1000000 --with-ingestr            # uncapped
.venv/bin/python benchmarks/run.py --rows 1000000 --with-ingestr --capped   # 2 cpu / 2g each
```

Linux server (docker required; no Python/psql needed on the host):

```bash
./benchmarks/run-server.sh                       # 1M rows, capped 2 cpu / 2g each
ROWS=10000000 ./benchmarks/run-server.sh         # the 10M run
CAP_CPUS=4 CAP_MEM=4g ./benchmarks/run-server.sh # different caps
```

By default the server script starts its own throwaway Postgres containers bound to
`127.0.0.1` only. Benchmark an existing server instead with
`benchmarks/.env` (see [`.env.example`](.env.example)). Tear down afterwards:

```bash
docker rm -f apitap-bench-pg-src apitap-bench-pg-dst
```

Run everything twice and report the second (warm) number. If your numbers disagree
with the table above, please open an issue with the full output.

## The release gate

`benchmarks/gate.py` runs every e2e leg against the wheel installed in the
interpreter that runs it, and prints one verdict. It runs on the bench VPS,
from the repo root, with the containers this directory's scripts bring up:

```bash
source ~/apitap-057.env                     # the variables below
~/gate-venv/bin/python benchmarks/gate.py --self-test
~/gate-venv/bin/python benchmarks/gate.py --matrix   # release pre-flight: exit 0 or do not tag
~/gate-venv/bin/python benchmarks/gate.py            # every leg the rig can run
```

A skipped leg is a reported leg: the gate exits 3 when anything was skipped, and
the summary names the capability that was missing. The 0.59.0 wheel shipped on
**87 legs — 87 passed, 0 failed, 0 skipped** (63 scripts, several run once per
engine) in 7,289 s; its log and bench are in
[docs/review/2026-10-07-release-0.59.0.md](../docs/review/2026-10-07-release-0.59.0.md).

**What the rig needs.**

| variable | what it points at | legs that need it |
|---|---|---|
| `BQ_SA` | the service-account JSON of the gate's BigQuery project | every `bq` leg |
| `APITAP_PY_0551` | a venv python holding `apitap==0.55.1` | upgrade and rollback legs |
| `APITAP_PY_0560` | a venv python holding `apitap==0.56.0` | upgrade legs, and the RED control of every new leg |
| `APITAP_MY_GTID_URL` | `mysql://root:bench@127.0.0.1:3311/bench` (`apitap-bench-my-gtid`, started by `run-server.sh`) | GTID-destination legs |

The old-release interpreters are prepared once from PyPI; the gate never
installs anything, and refuses an interpreter that resolves to its own apitap
(an upgrade leg run against itself compares a wheel with itself):

```bash
python3 -m venv ~/gate-0551-venv && ~/gate-0551-venv/bin/pip install apitap==0.55.1 pyarrow polars duckdb psycopg2-binary google-auth requests
python3 -m venv ~/gate-0560-venv && ~/gate-0560-venv/bin/pip install apitap==0.56.0 pyarrow polars duckdb psycopg2-binary google-auth requests
```

**Claims, not just legs.** Every sentence the docs promise about the guard, the
lease, the apply contracts and memory is a row in [`_claims.py`](_claims.py), a
`claim:` marker comment in the doc that says it, and the legs that declare
they prove it on each engine. `--matrix` fails on a cell no leg proves (GAP), a
marker the table does not know, a claim no doc carries, or a paragraph that no
longer says what the table requires. A cell this rig cannot prove is WAIVED in
`_claims.py`, and its caveat must be printed beside the claim, word for word.
After a run the gate prints each claim cell it touched as PASS, FAIL or SKIP.

**Regression claims.** A leg that backs no sentence in the user docs still
guards something that once broke. Each one is its own claim, carried here:

| leg | what it keeps true |
|---|---|
| <!-- claim: leg.e2e_failure_modes --> `e2e_failure_modes.py` | what a killed run leaves behind |
| <!-- claim: leg.e2e_replace_hazards --> `e2e_replace_hazards.py` | replace never publishes a partial table |
| <!-- claim: leg.e2e_long_names --> `e2e_long_names.py` | a name at the identifier limit is safe |
| <!-- claim: leg.e2e_url_errors --> `e2e_url_errors.py` | bad URLs fail at probe, not mid-copy |
| <!-- claim: leg.e2e_progress --> `e2e_progress.py` | the progress record says what it means |
| <!-- claim: leg.e2e_read --> `e2e_read.py` | read() -> Arrow/polars, typed end to end |
| <!-- claim: leg.e2e_savepoint --> `e2e_savepoint.py` | a streamed savepoint rolls back for real |
| <!-- claim: leg.e2e_http_deadline --> `e2e_http_deadline.py` | HTTP deadlines bound a stuck destination |
| <!-- claim: leg.e2e_logbased_dests.ch --> `e2e_logbased_dests.py ch` | the same drain into ClickHouse |
| <!-- claim: leg.e2e_logbased_dests.my --> `e2e_logbased_dests.py my` | the same drain into MySQL |
| <!-- claim: leg.e2e_ch_insert_only --> `e2e_ch_insert_only.py` | a Replacing destination takes the tombstone path, FINAL exact; a user's own `ReplacingMergeTree(v)` keeps the classic path and its deletes apply |
| <!-- claim: leg.e2e_pg_ch_binary_types --> `e2e_pg_ch_binary_types.py` | a PG→CH table binary pgoutput cannot render drains on text |
| <!-- claim: leg.e2e_read_pg_types --> `e2e_read_pg_types.py` | read() of PG types without a send decoder equals the server's ::text |
| <!-- claim: leg.e2e_pg_url_planes --> `e2e_pg_url_planes.py` | read() and the walsender dial the server the URL resolves to |
| <!-- claim: leg.e2e_parallel_apply_barrier --> `e2e_parallel_apply_barrier.py` | parallel apply treats truncate/masked windows as barriers |
| <!-- claim: leg.e2e_ch_residue_crash --> `e2e_ch_residue_crash.py` | a CH residue op cut between DELETE and INSERT replays exact |
| <!-- claim: leg.e2e_group_member_ahead --> `e2e_group_member_ahead.py` | a group member already past a window does not apply it again |
| <!-- claim: leg.e2e_pg_deferred_key_swap --> `e2e_pg_deferred_key_swap.py` | a DEFERRABLE-key swap keeps both rows |
| <!-- claim: leg.e2e_ch_lb_504 --> `e2e_ch_lb_504.py` | an LB 504 after a forwarded EXCHANGE never republishes old data |
| <!-- claim: leg.e2e_ch_flipped_race --> `e2e_ch_flipped_race.py` | a CH first run that loses the race refuses; the peer keeps its table |
| <!-- claim: leg.e2e_ch_drop_after_publish --> `e2e_ch_drop_after_publish.py` | a CH staging DROP refused after the publish never re-lands the delta |
| <!-- claim: leg.e2e_refusal_leaves_nothing --> `e2e_refusal_leaves_nothing.py` | a run refused after its announcement leaves no staging behind |
| <!-- claim: leg.e2e_ice_unsigned_cursor --> `e2e_ice_unsigned_cursor.py` | an Iceberg append on a BIGINT UNSIGNED cursor resumes after run 1 |
| <!-- claim: leg.e2e_ice_late_commit --> `e2e_ice_late_commit.py` | a failure after an ambiguous Iceberg commit never sweeps what a late commit lands |
| <!-- claim: leg.e2e_s3_publish_faults --> `e2e_s3_publish_faults.py` | an S3 publish fault leaves a readable table and no lock |
| <!-- claim: leg.e2e_my_replace_fk --> `e2e_my_replace_fk.py` | a MySQL replace into an FK-referenced table is refused before the load |
| <!-- claim: leg.e2e_my_cdc_dests.pg --> `e2e_my_cdc_dests.py pg` | MySQL CDC into Postgres: BLOB/BINARY/BIT bytes and TIMESTAMP instants land as the source holds them, under a non-UTC destination zone; a zero TIMESTAMP is refused, never 1970 |
| <!-- claim: leg.e2e_my_cdc_dests.ch --> `e2e_my_cdc_dests.py ch` | MySQL CDC into ClickHouse: a DECIMAL is spelled one way whether the bulk load or the binlog wrote it |
| <!-- claim: leg.e2e_my_cdc_dests.ice --> `e2e_my_cdc_dests.py ice` | MySQL CDC into Iceberg: naive UTC TIMESTAMP, DATETIME, DECIMAL, PK rekey, text PK, and TRUNCATE match source SHA-256 digests; zero TIMESTAMP and BIGINT UNSIGNED PK are refused cleanly |
| <!-- claim: leg.e2e_my_partial_dates --> `e2e_my_partial_dates.py` | a MySQL/MariaDB partial date ('2024-05-00') is refused by the bulk load, never shifted to another day |
| <!-- claim: leg.e2e_ch_alter_type --> `e2e_ch_alter_type.py` | a source column that changes number class mid-CDC (int8 → float8) never lands in ClickHouse as reinterpreted bits |
| <!-- claim: leg.e2e_my_sink_warnings --> `e2e_my_sink_warnings.py` | a MySQL destination never publishes rows LOAD DATA silently dropped or changed: case/accent-distinct text keys all land, a timestamptz 'infinity' is refused, never 0000-00-00 |
| <!-- claim: leg.e2e_pg_search_path --> `e2e_pg_search_path.py` | an unqualified Postgres destination stays in the schema it lives in, under search_path "$user", public |
| <!-- claim: leg.e2e_pg_parallel_snapshot --> `e2e_pg_parallel_snapshot.py` | a parallel Postgres read sees one table state: an UPDATE committing mid-read neither loses nor doubles a row |
| <!-- claim: leg.e2e_ch_body_cut --> `e2e_ch_body_cut.py` | a ClickHouse 200 whose body never arrives fails the run; it is never read as an empty answer |
| <!-- claim: leg.e2e_ch_replace_lossy --> `e2e_ch_replace_lossy.py` | a ClickHouse replace without engine= never silently strips PARTITION BY, TTL, codecs or the engine of the table it replaces |
| <!-- claim: leg.e2e_ch_profile_limits --> `e2e_ch_profile_limits.py` | a ClickHouse profile with limit/offset/max_result_rows=break cannot shorten a transfer, either direction |
| <!-- claim: leg.e2e_ch_source_u64 --> `e2e_ch_source_u64.py` | a parallel ClickHouse read on a UInt64 cursor past i64::MAX reads every row |
| <!-- claim: leg.e2e_my_binlog_format --> `e2e_my_binlog_format.py` | MySQL CDC is exact under binlog_checksum=NONE across a rotate and a TRUNCATE; a STATEMENT-format write to a tracked table is refused, not dropped |
| <!-- claim: leg.e2e_pg_mixed_case_pk --> `e2e_pg_mixed_case_pk.py` | Postgres CDC of a mixed-case table (beside a lower-case twin) whose PRIMARY KEY has INCLUDE columns is exact |
| <!-- claim: leg.e2e_pg_state_schema --> `e2e_pg_state_schema.py` | Postgres CDC state lives in the destination schema's _apitap_state, where a bulk replace clears it |
| <!-- claim: leg.e2e_ice_toast_refetch --> `e2e_ice_toast_refetch.py` | an Iceberg CDC drain refetches TOAST holes through the source's primary key: no sequential scan, every body intact |
| <!-- claim: leg.e2e_my_require_pk --> `e2e_my_require_pk.py` | a MySQL destination with sql_require_primary_key=ON takes replace, append (keyed and key-less) and CDC |
| <!-- claim: leg.e2e_my_del_reinsert --> `e2e_my_del_reinsert.py` | a key deleted and re-inserted in one CDC window applies to a MySQL destination instead of wedging the lane on Warning 1062 |
| <!-- claim: leg.e2e_my_ci_key_change --> `e2e_my_ci_key_change.py` | mysql -> mysql log_based with a utf8mb4_0900_ai_ci text PRIMARY KEY: an UPDATE that only changes the key's case lands the new spelling once, instead of the key load refusing Warning 1062 on every rerun |
| <!-- claim: leg.e2e_my_fk_cascade --> `e2e_my_fk_cascade.py` | mysql -> clickhouse log_based of a table whose foreign key is ON DELETE CASCADE refuses, naming the constraint, instead of a green drain that keeps the cascaded-away child rows |
| <!-- claim: leg.e2e_my_lossy_replace --> `e2e_my_lossy_replace.py` | a pg -> mysql replace into a pre-created table with a secondary index, a trigger and a DEFAULT refuses, naming them, and leaves the table as it was; a table apitap created replaces twice |
| <!-- claim: leg.e2e_pg_snapshot_idle --> `e2e_pg_snapshot_idle.py` | a parallel Postgres read whose role has a 2 s idle_in_transaction_session_timeout keeps its exported snapshot and lands every row |
| <!-- claim: leg.e2e_pg_cdc_snapshot_idle --> `e2e_pg_cdc_snapshot_idle.py` | a pg -> pg log_based first run of a two-table group (2M rows each) as a role with idle_in_transaction_session_timeout = 2 s lands both tables whole: the slot's exporting walsender is not killed mid-bootstrap |
| <!-- claim: leg.e2e_pg_char_key_residue --> `e2e_pg_char_key_residue.py` | a masked update, and a masked update then delete, of a char(10) key apply on pg -> pg CDC instead of missing the blank-padded row |
| <!-- claim: leg.e2e_masked_then_delete.pg --> `e2e_masked_then_delete.py pg` | a masked update whose key the same window deletes applies on a Postgres destination whose row is already gone; a masked update of a missing row the window keeps is still refused |
| <!-- claim: leg.e2e_masked_then_delete.my --> `e2e_masked_then_delete.py my` | the same, into MySQL |
| <!-- claim: leg.e2e_my_composite_cursor --> `e2e_my_composite_cursor.py` | an append from MySQL without cursor= on PRIMARY KEY (tenant_id, sku) refuses instead of tracking tenant_id and skipping new skus; an explicit cursor= works |
| <!-- claim: leg.e2e_ch_tz_cursor --> `e2e_ch_tz_cursor.py` | ch -> ch append on a DateTime('America/Chicago') / DateTime('Asia/Jakarta') cursor resumes from the UTC watermark as an instant: no rows skipped, re-sent or refused |
| <!-- claim: leg.e2e_ch_sort_key_cursor --> `e2e_ch_sort_key_cursor.py` | ch -> ch append without cursor= on ORDER BY (user_id, ts) refuses instead of tracking user_id and skipping a new event of an existing user; a replace with parallel=2 copies every row |
| <!-- claim: leg.e2e_ch_replace_sort_key --> `e2e_ch_replace_sort_key.py` | ch -> ch replace with engine=ReplacingMergeTree and no order_by= over ORDER BY (event_date, id) and (tenant_id, id): the destination keeps the source's sorting key and all 100 rows survive OPTIMIZE FINAL |
| <!-- claim: leg.e2e_ch_order_by_per_table --> `e2e_ch_order_by_per_table.py` | pg -> ch replace of tables=[a, b] with order_by={a: "v, id", b: "k"} creates a ORDER BY (v, id) and b ORDER BY (k), not the cursor and tuple() |
| <!-- claim: leg.e2e_my_year_zero --> `e2e_my_year_zero.py` | a mysql -> mysql replace of a YEAR column holding 0000, 1901, 2026 and 2155 lands the same four values, not 2000 for the zero year |
| <!-- claim: leg.e2e_my_latin1_long_key --> `e2e_my_latin1_long_key.py` | a mysql -> mysql replace of a table keyed by VARCHAR(1000) CHARACTER SET latin1 lands every row, instead of being refused as a key MySQL cannot index |
| <!-- claim: leg.e2e_my_slow_source --> `e2e_my_slow_source.py` | a mysql -> mysql replace from a view silent for 4 s, into a destination whose global net_read_timeout is 1 s, lands both rows instead of dying "Packets out of sync" |
| <!-- claim: leg.e2e_my_wide_varchars --> `e2e_my_wide_varchars.py` | a pg -> mysql replace of a table with varchar(255) and two varchar(10000) columns lands every row instead of ERROR 1118 "Row size too large"; id, title and body stay VARCHAR and notes, past the 65,535-byte budget, becomes LONGTEXT |
| <!-- claim: leg.e2e_pg_quiet_stream --> `e2e_pg_quiet_stream.py` | pg -> ch log_based follow for 14 s against a source with wal_sender_timeout = 0 and a 4 s silence budget: the idle stream is asked for keepalives instead of failing "silent for 4s", a row inserted 8 s in lands, and the run ends cleanly |
| <!-- claim: leg.e2e_to_parquet_budget --> `e2e_to_parquet_budget.py` | `read().to_parquet()` of ~110 MB under APITAP_MEM_BUDGET=256M on an uncapped host writes one row group per engine batch, not the single group 128 MB buffering makes; every row is in the file |
| <!-- claim: leg.e2e_to_polars_2gib_column --> `e2e_to_polars_2gib_column.py` | `read(parallel=1).to_polars()` of 9M rows of 256-byte text (~2.1 GiB in one column) returns every row and byte instead of "varlen column past i32 offsets in one batch" |
| <!-- claim: leg.e2e_ch_changelog_mass_mask --> `e2e_ch_changelog_mass_mask.py` | one UPDATE masking 20,000 TOASTed rows applies on changelog=True into ClickHouse: the readback is chunked under max_query_size and __current equals the source |
| <!-- claim: leg.e2e_ch_changelog_ext_key --> `e2e_ch_changelog_ext_key.py` | pg -> ch changelog=True on a table whose text key is stored out of line: one window sets a new out-of-line body, then updates another column; `__current` holds the new body, not the pre-window one |
| <!-- claim: leg.e2e_ch_tombstone_sort_key --> `e2e_ch_tombstone_sort_key.py` | pg -> ch log_based into `ReplacingMergeTree(_apitap_ver, _apitap_deleted)` with `order_by="tenant_id, id"` over key id: a delete and a tenant move leave FINAL equal to the source (9 rows, id 6 once) |
| <!-- claim: leg.e2e_ch_tombstone_upgrade --> `e2e_ch_tombstone_upgrade.py` | a ReplacingMergeTree(_apitap_ver, _apitap_deleted) table ORDER BY (tenant_id, id) over key id, filled with versions by 0.62.1 (APITAP_PY_0621), takes a masked update on this build and every key keeps its newest TOASTed body under FINAL |
| <!-- claim: leg.e2e_ch_append_skip_index --> `e2e_ch_append_skip_index.py` | two pg -> ch appends into a pre-created table with a bloom_filter INDEX and a PROJECTION land all 150 rows and keep both, instead of every run failing "Tables have different secondary indices" |
| <!-- claim: leg.e2e_text_source_order_by --> `e2e_text_source_order_by.py` | `github://` (this repo's tests/data/people.csv, read over the network) into ClickHouse with order_by='id': all 1501 rows land with the file's values, quoted CRLF, empty fields as NULL and the short row included |
| <!-- claim: leg.e2e_ch_journal_window --> `e2e_ch_journal_window.py` | pg -> ch: a run cut mid-residue after journalling a masked update, then a replay whose 1 MiB budget ends its first window sooner, applies the later masked update in the next window instead of the dead attempt's journalled image; the destination equals the source |
| <!-- claim: leg.e2e_ch_journal_upgrade --> `e2e_ch_journal_upgrade.py` | pg -> ch: a 0.62.0 run (APITAP_PY_0620) cut between a TOAST re-key's DELETE and INSERT, replayed on this build, re-lands the re-key from the 0.62.0 journal row; the destination equals the source |
| <!-- claim: leg.e2e_pg_other_slots --> `e2e_pg_other_slots.py` | a run names every other inactive apitap slot that publishes its tables, with what it retains and the statement that drops it |
| <!-- claim: leg.e2e_my_auth_plugin --> `e2e_my_auth_plugin.py` | a MySQL user on an auth plugin apitap does not speak (MariaDB ed25519) is told which plugins work and the ALTER USER that switches |
| <!-- claim: leg.e2e_my_local_infile_off --> `e2e_my_local_infile_off.py` | a pg -> MySQL replace of 1M rows (~70 MB) into a stock mysql:8.4 (local_infile=OFF, the 8.0+ default) fails in under a second naming `SET PERSIST local_infile = 1`; after it, the same run lands every row. RED on 0.66.0: the run hung past 120 s with no error (the refused LOAD DATA never read its stream, the producer blocked on the full channel) |
| <!-- claim: leg.e2e_my_load_killed --> `e2e_my_load_killed.py` | a pg -> MySQL replace of 3M rows (~200 MB) whose LOAD DATA connection is KILLed mid-load, then one whose staging table is dropped: each run ends with an error within seconds, none blocked at the 120 s deadline. Not seen RED (b8dee28 also ended in an error in both modes); it guards the loader releasing its task before joining it |
| <!-- claim: leg.e2e_my_lower_case_names --> `e2e_my_lower_case_names.py` | MySQL CDC on a lower_case_table_names=1 server follows a table named in mixed case |
| <!-- claim: leg.e2e_read_pushdown.pg --> `e2e_read_pushdown.py pg` | read().lazy() pushdown on Postgres returns exactly the rows polars keeps (narrow-int arithmetic, f32, casts, text-read columns, a server-rejected predicate) |
| <!-- claim: leg.e2e_read_pushdown.my --> `e2e_read_pushdown.py my` | the same on MySQL (json read as text included) |
| <!-- claim: leg.e2e_my_time_fraction.my --> `e2e_my_time_fraction.py my` | MySQL CDC carries a negative TIME with a fraction (every fsp) as the server holds it |
| <!-- claim: leg.e2e_my_time_fraction.maria --> `e2e_my_time_fraction.py maria` | the same on MariaDB |
| <!-- claim: leg.e2e_ch_schema_listing --> `e2e_ch_schema_listing.py` | schema= on a ClickHouse source moves every user table, including ones whose name merely resembles apitap's |
| <!-- claim: leg.e2e_pg_residue_typmod --> `e2e_pg_residue_typmod.py` | a Postgres CDC residue write (masked update) never truncates a value to fit a narrower column; it is refused |
| <!-- claim: leg.e2e_pg_nonowner_drain --> `e2e_pg_nonowner_drain.py` | a Postgres CDC drain runs as a REPLICATION role that does not own the publication |
| <!-- claim: leg.e2e_my_cdc_hardening.tagged --> `e2e_my_cdc_hardening.py tagged` | MySQL 8.4 transactions with a tagged GTID (event 42) drain instead of wedging the lane |
| <!-- claim: leg.e2e_my_cdc_hardening.truncate --> `e2e_my_cdc_hardening.py truncate` | a MySQL TRUNCATE written with a leading comment reaches the destination |
| <!-- claim: leg.e2e_my_cdc_hardening.txcap --> `e2e_my_cdc_hardening.py txcap` | one ~5 MB MySQL transaction (UPDATE every row + inserts + deletes) past a 256 KB `APITAP_TX_BUF_BYTES` spills to disk and lands whole in several chunks, equal to the source; a changelog=True lane still refuses naming the table and why, watermark untouched (0.65.0: refused on every lane) |
| <!-- claim: leg.e2e_my_cdc_hardening.state --> `e2e_my_cdc_hardening.py state` | MySQL `_apitap_state` keys are binary-collated: tables differing only in case keep separate watermarks |
| <!-- claim: leg.e2e_my_cdc_hardening.enum --> `e2e_my_cdc_hardening.py enum` | a MySQL ENUM label holding a backslash or a newline lands from CDC with the bytes the bulk load wrote |
| <!-- claim: leg.e2e_my_cdc_hardening.dropped --> `e2e_my_cdc_hardening.py dropped` | writes then DROP TABLE, drained after the drop: refused naming the drop and the recovery, watermark kept |
| <!-- claim: leg.e2e_ch_hardening.dt64 --> `e2e_ch_hardening.py dt64` | a ClickHouse DateTime64(9) column travels as exact text: its nanoseconds survive CH → CH |
| <!-- claim: leg.e2e_ch_hardening.cursor --> `e2e_ch_hardening.py cursor` | a String cursor holding a backslash is stored as the value itself, and the next append takes each row exactly once |
| <!-- claim: leg.e2e_ch_hardening.clock --> `e2e_ch_hardening.py clock` | a drain's newer watermark wins over a `_apitap_state` row stamped by a clock running an hour ahead |
| <!-- claim: leg.e2e_pg_hardening.notnull --> `e2e_pg_hardening.py notnull` | a Postgres `mode="replace"` keeps the destination's NOT NULL columns (attnotnull is no constraint row) |
| <!-- claim: leg.e2e_pg_hardening.pub --> `e2e_pg_hardening.py pub` | a Postgres replace keeps the destination in its FOR TABLE publication, column list and row filter included |
| <!-- claim: leg.e2e_pg_hardening.nullcursor --> `e2e_pg_hardening.py nullcursor` | a parallel Postgres read over an integer cursor copies the rows whose cursor is NULL |
| <!-- claim: leg.e2e_null_cursor_spans --> `e2e_null_cursor_spans.py` | a parallel MySQL read (parallel=4) over a nullable integer cursor copies the rows whose cursor is NULL into Postgres: 1000 rows, 900 with a cursor |
| <!-- claim: leg.e2e_ch_null_cursor_parallel --> `e2e_ch_null_cursor_parallel.py` | pg -> ch append with cursor=c and parallel=4 over 100 NULL cursors fails loudly (a ClickHouse cursor cannot be NULL), as the serial read does, instead of a green run with 900 of 1000 rows |
| <!-- claim: leg.e2e_s3_nested_sweep --> `e2e_s3_nested_sweep.py` | a table published under another table's S3 directory (prefix `<p>/events`, table clicks) keeps every part and all 300 rows through two publishes of `events` at `<p>`, which keeps one generation of its own |
| <!-- claim: leg.e2e_parquet_pg_time --> `e2e_parquet_pg_time.py` | pg -> s3 format=parquet with a time column is refused naming the column and the ::text cast, instead of a green run writing time_send bytes as an invalid-UTF-8 STRING |
| <!-- claim: leg.e2e_my_partition_ddl --> `e2e_my_partition_ddl.py` | mysql -> clickhouse CDC on a RANGE-partitioned table: after `ALTER TABLE ... DROP PARTITION p1` the next drain refuses, naming the statement and the re-bootstrap, instead of keeping the dropped rows on a green run |
| <!-- claim: leg.e2e_my_ch_bootstrap_order --> `e2e_my_ch_bootstrap_order.py` | mysql -> clickhouse log_based with PRIMARY KEY (order_id, line_no) and no order_by= creates the table ORDER BY (order_id, line_no), and under ReplacingMergeTree(_apitap_ver, _apitap_deleted) all 50 rows survive OPTIMIZE FINAL |
| <!-- claim: leg.e2e_slots_bootstrap_serial --> `e2e_slots_bootstrap_serial.py` | pg -> pg log_based first run of two 1M-row tables with slots=2: the source, sampled every 50 ms, never serves both tables' COPYs at once, and both land whole |
| <!-- claim: leg.e2e_ch_replace_big_drop --> `e2e_ch_replace_big_drop.py` | on a throwaway ClickHouse 24.8 whose max_table_size_to_drop is 1 byte, two pg -> ch replaces with engine=ReplacingMergeTree publish (1500 rows, the second through the shadow EXCHANGE) and leave no apitap artifact |
| <!-- claim: leg.e2e_ice_null_cursor_group --> `e2e_ice_null_cursor_group.py` | mysql -> iceberg: with a data file whose cursor ts is NULL throughout next to one with values and no watermark property, an append on cursor='ts' derives its watermark from the footers and the next append lands 1010 rows, none twice |
| <!-- claim: leg.e2e_ice_required_null --> `e2e_ice_required_null.py` | pg -> iceberg append into a table created through the REST catalog with `amount` REQUIRED, one source NULL there: the run refuses naming the column and commits no snapshot |
| <!-- claim: leg.e2e_my_table_id_reuse --> `e2e_my_table_id_reuse.py` | on a throwaway MySQL 8.0 restarted twice, an untracked table that takes a tracked table's table id (checked in `SHOW BINLOG EVENTS`) never sends its rows to the tracked table's destination |
| <!-- claim: leg.e2e_ice_idle_merge --> `e2e_ice_idle_merge.py` | pg -> iceberg merge on a cursor with 4 rows tied at the max: idle merges report 0 rows and commit no snapshot; a late row at the watermark and a boundary row changed in place each move the 5 boundary rows and commit; with the tie property removed (a 0.68.0 table) one merge moves them once, then idle is 0 again; the table equals the source |
| <!-- claim: leg.e2e_ice_idle_state --> `e2e_ice_idle_state.py` | pg -> iceberg: after a replace, an idle append moves 0 rows, commits no snapshot and stores the footer-derived watermark (= source max); the next append moves exactly the 10 new rows |
| <!-- claim: leg.e2e_ice_failed_first_run --> `e2e_ice_failed_first_run.py` | pg -> iceberg replace into a table that does not exist, refused mid-load on a numeric NaN: no table is left in the catalog; the next good run lands 2 rows |
| <!-- claim: leg.e2e_pg_ctid_replace_concurrent --> `e2e_pg_ctid_replace_concurrent.py` | pg -> iceberg replace of 1M rows (fillfactor 100) with parallel=4 (ctid spans), then apitap.read(parallel=4) of the same table, each while a writer inserts 2k-row batches and updates random rows so their tuples move pages: every pre-existing row is read exactly once, no id twice, every value is one the source held, count within [before, after]; RED by mutation for overlapping page bounds (both lanes) and for spans without the shared snapshot (transfer lane; known gap: the read lane has no own RED for a missing shared snapshot, its spans all start together, and it is guarded through the transfer lane on the same code) |
| <!-- claim: leg.e2e_ice_int_encoding --> `e2e_ice_int_encoding.py` | pg -> iceberg, 50k rows: `int_encoding=fast` is refused and creates no table; the default URL writes no DELTA_BINARY_PACKED page; `int_encoding=delta` writes DELTA on id/ts, keeps the dictionary on a 5-value int, no DELTA on text, and the table equals the source |
| <!-- claim: leg.e2e_ice_commit_orphans --> `e2e_ice_commit_orphans.py` | mysql -> iceberg append behind a proxy: a commit POST answered 409 once, then retried and landed, leaves exactly 2 new avro objects (the landed manifest + list); a run whose commits are answered 400 fails, keeps the table's 150 rows and leaves no new avro object |
| <!-- claim: leg.e2e_ice_commit_redirect --> `e2e_ice_commit_redirect.py` | an Iceberg append whose catalog answers the commit POST with `302 Found` (Location = the same URL) fails the run naming the 302, and the table keeps its 100 rows; a green run would have to hold all 150 |
| <!-- claim: leg.e2e_pg_bytea_escape --> `e2e_pg_bytea_escape.py` | pg -> mysql CDC drained as a role with `bytea_output = 'escape'`: the insert and update land byte-exact (`1:7f80,2:5c0001fe`) instead of every window failing on "bytea value without \\x prefix" |
| <!-- claim: leg.e2e_pg_recreated_table --> `e2e_pg_recreated_table.py` | pg -> pg CDC: after `DROP TABLE` + `CREATE TABLE` + inserts on the source, the next drain refuses, saying the publication no longer carries the table and naming the re-bootstrap, instead of a green run that keeps the old rows and skips the new |
| <!-- claim: leg.e2e_pg_replaced_hub --> `e2e_pg_replaced_hub.py` | a Postgres hub table drained by log_based and replaced by another pipeline (which re-adds it to the publication): the next drain refuses naming the re-bootstrap instead of going on green over ids 1,2,3,12 against the hub's 10,11,12; after the re-bootstrap they are equal; with the oid record deleted, a change of the old table in the stream is refused too |
| <!-- claim: leg.e2e_pg_binary_historic --> `e2e_pg_binary_historic.py` | pg -> ch log_based: a table bootstrapped with an enum column, changed while it is an enum, then `ALTER COLUMN ... TYPE text` and changed again; the next drain lands all of it (the binary session stops at the historic enum Relation and the run drains on text) instead of "no text renderer for type OID" on every run |
| <!-- claim: leg.e2e_github_crawl_moves --> `e2e_github_crawl_moves.py` | a mock GitHub API (APITAP_GITHUB_API) with 250 issues, 100 a page, page-number links; issue 5 is updated right after the first page: merge with cursor=updated_at lands all 250 once (0.63.0: issue 5 twice, the PRIMARY KEY fails), and the next run brings issue 5's new version |
| <!-- claim: leg.e2e_pg_generated_cdc --> `e2e_pg_generated_cdc.py` | pg -> ch log_based of a table with `total GENERATED ALWAYS AS (qty * price) STORED`: on PG 16 the first run refuses naming `total` (0.63.0: every CDC insert and update landed it NULL); on PG 18 the publication carries it and the destination equals the source after an insert and an update |
| <!-- claim: leg.e2e_my_ch_odd_pk_names --> `e2e_my_ch_odd_pk_names.py` | mysql -> ch log_based of a table keyed by (`user$id`, `línea`): bootstrap and drain land all 3 rows ordered by both (0.63.0: refused "order_by contains unexpected character '$'") |
| <!-- claim: leg.e2e_changelog_order_by_dict --> `e2e_changelog_order_by_dict.py` | pg -> ch and mysql -> ch log_based changelog=True over two tables with order_by={a: "id, _apitap_lsn, _apitap_seq", b: "_apitap_lsn, id"}: bootstrap and drain land and each changelog table is ordered by its own entry (0.63.0: bootstrap fails "Missing columns: '_apitap_seq' '_apitap_lsn'") |
| <!-- claim: leg.e2e_my_replace_twice --> `e2e_my_replace_twice.py` | on the MySQL destination: pg -> mysql replaces a key-less table twice under sql_require_primary_key=ON, and mysql -> mysql replaces a table with a NOT NULL TIMESTAMP DEFAULT CURRENT_TIMESTAMP twice under explicit_defaults_for_timestamp=OFF; both second replaces land (0.63.0: refused over apitap's own `_apitap_rowid` AUTO_INCREMENT, and over the server's implicit DEFAULT) |
| <!-- claim: leg.e2e_append_null_cursor --> `e2e_append_null_cursor.py` | pg -> pg and mysql -> mysql: replace 3 rows whose updated_at is NULL, then append with cursor=updated_at: refused naming the cursor, still 3 rows (0.63.0: 6, every row twice); on Postgres a merge with the same cursor lands, 3 rows |
| <!-- claim: leg.e2e_ch_nullable_sort_col --> `e2e_ch_nullable_sort_col.py` | ch -> ch replace with order_by="user_id, id" over a Nullable(Int64) user_id: 16,384 rows land equal to the source (0.63.0: "span ended mid-row … the server aborted the query"); one NULL fails the run naming it, and the destination is untouched |
| <!-- claim: leg.e2e_my_ddl_spellings.mysql --> `e2e_my_ddl_spellings.py mysql` | mysql -> ch log_based, each case bootstrapped then drained after its DDL: `rename /* gh-ost */ table ...`, `ALTER /* cron */ TABLE t DROP PARTITION p` and `DISCARD PARTITION p TABLESPACE` on MySQL 8: every drain refuses (0.63.0: each one green, old rows kept) |
| <!-- claim: leg.e2e_my_ddl_spellings.maria --> `e2e_my_ddl_spellings.py maria` | the same on MariaDB 10.6 for `RENAME TABLE IF EXISTS`, `RENAME ... WAIT 1 TO` and `CREATE OR REPLACE DATABASE`: every drain refuses (0.63.0: each one green) |
| <!-- claim: leg.e2e_pg_rename_away --> `e2e_pg_rename_away.py` | pg -> ch log_based: bootstrap 1,2; RENAME the table away, insert 3, RENAME it back, insert 4: the next drain refuses naming the re-bootstrap (0.63.0: green, destination 1,2,4 against the source's 1,2,3,4) |
| <!-- claim: leg.e2e_ch_journal_legacy_window --> `e2e_ch_journal_legacy_window.py` | pg -> ch: attempt A on 0.62.0 drains T1 (id=1 to 'a'), a >1 MiB filler and T3 (id=1 to 'b') and dies after journalling T1; the replay on this build with a 1 MiB budget puts T3 in a second window: id=1 is 'b' and the destination equals the source (0.63.0: lost update, id=1 'a') |
| <!-- claim: leg.e2e_read_huge_numeric --> `e2e_read_huge_numeric.py` | `read().to_polars()` of a numeric(100,2) holding 0, NaN and a 50-digit value returns each as the source's text (0.63.0: "unexpected float8"; a zero or NaN alone came back as a tiny float) |
| <!-- claim: leg.e2e_read_duckdb --> `e2e_read_duckdb.py` | DuckDB joins a Postgres and a MySQL `apitap.read()` stream directly, with pyarrow made unimportable, and the answer equals the servers' own (0.65.0: "read stream already consumed", because DuckDB opened each stream twice without `__arrow_c_schema__`) |
| <!-- claim: leg.e2e_read_parallel_clamp --> `e2e_read_parallel_clamp.py` | `read(parallel=8)` under a 64 MiB limit reads every row with the planner's fit and a note naming both; `parallel=2` runs as asked (0.65.0: honoured as asked, and a 64 MiB cage OOM-killed parallel=6/8) |
| <!-- claim: leg.e2e_read_where --> `e2e_read_where.py` | `read(where=)` returns exactly the server's rows on Postgres and MySQL at parallel=4 with an OR predicate; `1=1) OR (1=1` and a second statement are refused before any row; `.lazy()` filters apply on top (0.65.0: no such argument) |
| <!-- claim: leg.e2e_sql_join --> `e2e_sql_join.py` | `apitap.sql()` over a Postgres and a MySQL table: the TPC-H Q3-shaped join (exact decimal SUM, COUNT(*), filters on both sides, GROUP BY a MySQL column, ORDER BY) equals the answer computed from each server's text; MIN/MAX/AVG/COUNT(col) skip a NULL; one-table GROUP BY; a WHERE comparing a column of each table (`l.shipdate > o.orderdate`) equals the answer from both servers; a LEFT JOIN without GROUP BY, an expression over both tables, a date compared with a number across tables and SELECT * are refused by name; a repeated GROUP BY-side key counts every match (0.65.0: no apitap.sql) |
| <!-- claim: leg.e2e_sql_github --> `e2e_sql_github.py` | `apitap.sql()` joins a mock github+api `issues` (230, NULL author included) with a Postgres table: WHERE `state = 'open'`, IN / OR / IS NOT NULL on the GitHub side evaluated per row in Rust, COUNT and SUM by a Postgres column equal to the mock; one GitHub table GROUP BY; `read(where=)` on github+api refused naming why (0.65.0: no apitap.sql, no github read lane) |
| <!-- claim: leg.e2e_sql_live --> `e2e_sql_live.py` | `apitap.sql(..., dest=, mode="log_based")` on a Postgres table (REPLICA IDENTITY FULL, 5000 rows): the first run bootstraps at the slot's exported snapshot; five rounds of random inserts, deletes, group-changing updates, WHERE-crossing updates and NULL amounts each land COUNT / SUM / SUM / AVG equal to Postgres's own answer, moved by change images with no re-read; a no-change run; a torn state file is rebuilt, not trusted; MIN and a table without REPLICA IDENTITY FULL refused naming the cause (0.65.0: no mode= on sql) |
| <!-- claim: leg.e2e_sql_live_join --> `e2e_sql_live_join.py` | `apitap.sql(..., mode="log_based")` over a Postgres lines × MySQL orders join with a WHERE on each side: the first run reads each table once (slot snapshot; FLUSH TABLES WITH READ LOCK + consistent snapshot + binlog position); six rounds of random traffic on both sides (line inserts/deletes/price and NULL changes/key moves; order inserts that give orphan lines their order, deletes, priority moves, WHERE crossings, re-keys) each land SUM/COUNT/COUNT(col) equal to a recompute from both servers; a no-change run; a torn state file rebuilt. RED on 0.62.1 (no mode=) and on a planted bug (an update's old image not subtracted: rounds 1-6 fail) |
| <!-- claim: leg.e2e_sql_snapshot --> `e2e_sql_snapshot.py` | `apitap.sql()` Postgres 600K lines (key order, fillfactor 100, no index: `ctid` page spans) × MySQL orders forced into ~60 key-range passes (`APITAP_SQL_BUILD_BYTES=64K`); once the query has asked the page parts, another session updates random lines by ctid (~4,000/s, each moving its tuple to the table end; ≥ 1,000 must move): every group's COUNT and SUM equal the unchanging table, and the run logs one pinned snapshot. RED with `--control` (`APITAP_SQL_SNAPSHOT=0`): 7,300–10,000 of 600K rows lost, twice |
| <!-- claim: leg.e2e_sql_tpch --> `e2e_sql_tpch.py` | `apitap.sql()` runs DuckDB's text of all 22 TPC-H queries (sf 0.01; customer, lineitem, partsupp on Postgres, the rest on MySQL) and every answer equals DuckDB's, rows sorted and compared; staged plans (WITH, derived tables, scalar and correlated subqueries, HAVING, COUNT DISTINCT, LEFT JOIN, EXISTS with an inequality) answer Q2 Q11 Q13 Q15 Q16 Q17 Q20 Q21 Q22. Then again under tiny budgets that force the large-query paths: stages on disk with GROUP BYs answered in parts (1K/8K), Q15's GROUP BY alias in parts (4K), and joins in many key ranges with the later ranges' probe rows spilled to disk (64K build budget, Q9 aside: its dimensions alone pass it). Last, a star plan under `APITAP_MEM_BUDGET=256M` whose two dimensions load one after the other (750K rows each, a payload a row: maps of 41 and 50 MiB, 67 MiB with the second's payload index) is answered, as 0.67.2 answered it: each dimension is held to the 102 MiB build budget alone (`dims` runs it alone). RED on 0.66.0: 13 of 22; Q15 at a 4K group budget RED before part columns resolved aliases; the two-dimension star RED on the W1 bf build ("the dimension w1_dim_a (67 MiB held) is larger than the build budget (61 MiB, after 40 MiB of the dimensions loaded before it)") |
| <!-- claim: leg.e2e_sql_bounded --> `e2e_sql_bounded.py` | `apitap.sql()` on the 10g seeds in a 0.5 core / 256 MiB container with the interpreter's apitap: TPC-H Q13 (customer LEFT JOIN 69M orders, grace-spilled over key-range passes) peaks at or under 240 MiB (`memory.peak`) and equals DuckDB's 36 rows; Q1 (lineitem alone, eight Postgres pipes) keeps the cgroup's socket memory within the receive buffers the engine reserved (`[mem] ... rcvbuf reserved=`) plus 4 MiB, answer equal. Both: no `[mem]` mark over its reservation (the engine's held rule: anon less glibc's free list, with kernel and sock, against the interval's larger end plus at most 16 MiB). Q13F: Q13 beside a 40 MiB polars frame (memory glibc never sees) answers equal and is not OOM-killed (0.67.2: OOM-killed 2 of 5; the held rule takes 5-6 pipes there against 0.67.2's 2, printed, not asserted until B9). RED on 0.67.2: Q13 peak 260 MiB, Q1 63 MiB of socket memory with nothing reserved; the build: Q13 216 MiB, Q1 16 MiB within 16 MiB reserved; the marks check RED with the raw-anon rule (`--raw`: Q13 1 mark over) |
| <!-- claim: leg.e2e_sql_shapes --> `e2e_sql_shapes.py` | `apitap.sql()` over small Postgres and MySQL tables, each case against a hand-written answer, DuckDB's answer, or a named refusal: correlated scalar under IS NULL refused, `_ci` columns read and ordered by their collation across parts, two IN over one CTE, LEFT JOIN grouped by its key (NULL key, unmatched keys, bare-column aggregates equal to DuckDB; CASE aggregates, coarser GROUP BY and HAVING refused), COUNT(DISTINCT) with NULLs, OFFSET/FETCH refused at every depth, CTE shadowing and IN under OR refused, timestamp scalars refused, plain SELECT with NULLs and LIMIT inside a group, LIMIT 0 keeping its columns (polars, DuckDB, dest=), build groups past and inside the 3/4 band including a build with no server, one snapshot per statement, a down source named only as an alias left alone, and a column of each table compared only between like kinds (two dates run; a date against a datetime, MySQL `_ai_ci` text, an integer against text refused: D1, wrong answers on 0.67.0), and a join key that is text on its server refused (D2: 0 rows on 0.67.1 where the servers give 4). RED on b8dee28 or p106 case by case (0.67 review), the cross_* cases on 0.67.0 |
| <!-- claim: leg.e2e_sql_limit --> `e2e_sql_limit.py` | `apitap.sql()` plain `SELECT … LIMIT n` and `WHERE … LIMIT n` stop reading once n rows are in, in the 0.5 core / 256 MiB cage, on fixtures where a cut inner read returns 0 rows; an aggregate under LIMIT keeps its groups. RED on 0.67.2: refused past the group budget |
| <!-- claim: leg.e2e_sql_topn --> `e2e_sql_topn.py` | `apitap.sql()` `ORDER BY … LIMIT n` over 3M and 60M rows keeps n rows as the read streams (int, decimal, date keys), equal to Postgres; a text key under a locale refused by name; a LIMIT whose rows alone pass the budget refused up front. RED on 0.67.2: OOM at 3M |
| <!-- claim: leg.e2e_sql_live_recreate --> `e2e_sql_live_recreate.py` | `apitap.sql(mode='log_based')`: a view whose source table is dropped and recreated is refused by name on its next drain (never "ok, 0 change images" over stale groups); after the reset the first run re-adds the table to the publication and later changes move the view; a view grouped by an inet column moves on UPDATE/DELETE, equal to Postgres. RED on p21 (stale "ok"; inet view stuck "state out of step") |
| <!-- claim: leg.e2e_cdc_type_spelling --> `e2e_cdc_type_spelling.py` | log_based pg→ClickHouse and pg→Postgres, under the default role and a role with IntervalStyle postgres_verbose / DateStyle 'SQL, DMY' / bytea_output escape / extra_float_digits 0 / TimeZone Asia/Kolkata: 16 types' values are byte-identical in the destination before and after an UPDATE (bootstrap spelling = stream spelling); 12 types as the PRIMARY KEY (inet, cidr, uuid, enum, numeric, char(4), "char", name, date, timestamptz, interval, bytea): UPDATE and DELETE hit the bootstrap row. RED on p21: inet keys (2 source rows, 4 destination rows), interval keys under the verbose role |
| <!-- claim: leg.e2e_sql_type_order --> `e2e_sql_type_order.py` | `apitap.sql()` over QA's type sweep (Postgres enum, inet, cidr, macaddr, interval, timetz, time, uuid, json, jsonb, text[], int[], unconstrained numeric, float8 NaN/-0, bytea, bool, bit, varbit, money, pg_lsn, oid, int4range, composite, domains over enum/int/text/numeric, xml, tsvector, point; MySQL ENUM, SET, TIME, YEAR, BIT, JSON, DECIMAL incl. past 38 digits, DATETIME(6), TIMESTAMP(3), BINARY/VARBINARY/BLOB, TINYINT(1), BIGINT UNSIGNED, FLOAT, DOUBLE, VARCHAR _bin): projection, ORDER BY asc/desc, MIN, MAX, GROUP BY, DISTINCT each exact against the server by row ids or refused by name; unconstrained numeric as a number ('10' > '9', 1.0 = 1.00, specials); comparisons over a CTE; MySQL COUNT(DISTINCT binary); domains read as their base type; a transfer of a domain column unchanged. RED on p19: enum/inet/interval/numeric/float/jsonb/… answered wrongly |
| <!-- claim: leg.e2e_sql_probe_count --> `e2e_sql_probe_count.py` | `apitap.sql()` planning round trips counted by Postgres itself (the leg's role logs its statements): a numeric/date-only statement asks the connection headroom once and no collations; every way to reach a text column still asks the collations (select list, WHERE, join key, USING, GROUP BY, DISTINCT, MIN/MAX, ORDER BY direct/alias/position, CTE and derived-table output, expression, cast, `*`, `t.*`, column-list alias; varchar, char(n), name, citext, a text domain, text[]); ORDER BY through an alias and a CTE under und-x-icu answers Postgres's order or is refused by name. RED on 0.67.2/p18: headroom 2, collations 1 for the numeric statement |
| <!-- claim: leg.e2e_sql_collation --> `e2e_sql_collation.py` | `apitap.sql()` GROUP BY and DISTINCT fold as the column's collation: PG `citext`, MySQL `_ci`/`_ai` equal the server's groups; a nondeterministic PG collation refused by name. RED on 0.67.2: citext 3 groups where PG has 2 |
| <!-- claim: leg.e2e_sql_nulls --> `e2e_sql_nulls.py` | `apitap.sql()` ORDER BY places NULLs as the column's source does (MySQL lowest, Postgres highest) and honours NULLS FIRST/LAST, equal to the server's ORDER BY. RED on 0.67.2 |
| <!-- claim: leg.e2e_sql_order_locale --> `e2e_sql_order_locale.py` | `apitap.sql()` ORDER BY text under a locale (ICU, the database default, MySQL `_ci`): equal to the server's own ORDER BY or refused by name with the first pair, ASC, DESC and mixed directions; ties in the collation broken by id. RED on p6 (DESC answered in byte order) |
| <!-- claim: leg.e2e_sql_pad_order --> `e2e_sql_pad_order.py` | `apitap.sql()` padded text compares as its own server: Postgres bpchar strips trailing spaces (`'' < '\t'`), MySQL PAD SPACE pads (`'a\t' < 'a'`); MIN/MAX, ORDER BY with and without LIMIT, GROUP BY, DISTINCT and WHERE equal the server, values compared as hex. RED on p8 |
| <!-- claim: leg.e2e_sql_minmax_text --> `e2e_sql_minmax_text.py` | `apitap.sql()` MIN/MAX of text under a byte collation (PG C, MySQL `_bin`, bpchar PAD) grouped, global, ORDER BY the MIN, join probe on one server and across two, MySQL `_ci` groups merged, CTE stage and pass-through columns, the parts path in the 256m cage (600K groups), and aggregates over both tables of a join through a CTE equal the server; linguistic collations and the two-table aggregate refused by name, the latter naming the CTE shape. RED on p7 |
| <!-- claim: leg.e2e_sql_minmax_dates --> `e2e_sql_minmax_dates.py` | `apitap.sql()` MIN/MAX of PG date/timestamp/timestamptz and MySQL DATE/DATETIME/TIMESTAMP, grouped, global, NULLs, ORDER BY the MAX … LIMIT and a pg×my join probe equal the server's; a date in arithmetic refused by name. RED on 0.67.2 and p10 (refused as arithmetic) |
| <!-- claim: leg.e2e_sql_date_buckets --> `e2e_sql_date_buckets.py` | `apitap.sql()` EXTRACT (YEAR … MINUTE, DOW, ISODOW, ISO WEEK, DOY) and `date_trunc` as GROUP BY / SELECT / ORDER BY keys, each column's source's definitions (MySQL WEEK = WEEK(d,0)), NULLs, joins on one and across two servers, LIMIT, equal the server; a timestamptz under a non-UTC default zone, HOUR of a date, MySQL DOW and MySQL week truncation refused by name. RED on p8 |
| <!-- claim: leg.e2e_sql_pool_wait --> `e2e_sql_pool_wait.py` | `apitap.sql()` on a server whose connections are held by others waits for one and answers exactly, or is refused by name within the bound; never sqlx's bare "pool timed out" |
| <!-- claim: leg.e2e_sql_pool_many --> `e2e_sql_pool_many.py` | `apitap.sql()` ten statements at once on a role with CONNECTION LIMIT 4 and 2: every statement exact or refused by name, none wrong, no raw "pool timed out". RED on p2 |
| <!-- claim: leg.e2e_sql_pool_low --> `e2e_sql_pool_low.py` | `apitap.sql()` on a role with one or two connections free: a one-table read and a join or star with two answer exactly; a join with one is refused by name; a MySQL account with MAX_USER_CONNECTIONS 1 answers. RED on p7 ("probing primary key … pool timed out") |
| <!-- claim: leg.e2e_sql_live_upgrade --> `e2e_sql_live_upgrade.py` | an incremental view built by the previous wheel (`APITAP_OLD_PKG`) keeps its replication slot when the new wheel runs it (adopted, no WAL left held); a view that cannot be adopted warns naming the old slot. RED with adoption disabled |
| <!-- claim: leg.e2e_sql_live_drain --> `e2e_sql_live_drain.py` | `apitap.sql(mode="log_based")` drains 500K change images in 50 transactions on Postgres and on the MySQL side of a join inside a 0.5 core / 256 MiB container, equal to the server, peaks printed; the largest single UPDATE drained is reported (166K rows, 332K images) |
| <!-- claim: leg.e2e_txcap_cage --> `e2e_txcap_cage.py` | one big transaction at 0.5 core / 256 MiB: QA's case-M view shape (lineitem-shaped Postgres table with no primary key joined to MySQL orders) and pg -> ClickHouse log_based (plain and changelog=True) take ladders of single UPDATEs; every step lands equal to the server or is refused by name (the cap and how it was derived), never exit 137; the plain lane spills and lands every step; `APITAP_TX_BUF_BYTES` above the cage refused by name. RED on p11 (case M exit 137 at 166K rows) |
| <!-- claim: leg.e2e_changelog_key_move --> `e2e_changelog_key_move.py` | one transaction of key moves (a PK table: moves leaving a STORAGE EXTERNAL text untouched, moves rewriting it, plain updates; a table with no primary key: every update a move) through an incremental view and changelog=True to ClickHouse; views and `__current` equal the server. RED on p11 (a view refused a masked key move: "no old image") |
| <!-- claim: leg.e2e_env_knobs --> `e2e_env_knobs.py` | every entry (transfer, read, read_schema, sql) refuses a junk value of `APITAP_RECV_BUF_BYTES` and of every numeric `APITAP_*` knob by name, and runs with a good one. RED on p8 (66 junk values accepted) |
| <!-- claim: leg.e2e_ch_toast_burst --> `e2e_ch_toast_burst.py` | CDC into a ReplacingMergeTree ClickHouse table: a burst of 3,000 unchanged-TOAST updates (plus re-updates, TOAST changes, deletes, inserts) drains in under a minute and lands the source exactly (count and checksum under FINAL). RED on 0.67.2: ~2 keys/s |
| <!-- claim: leg.e2e_pg_identity_nonkey --> `e2e_pg_identity_nonkey.py` | pg -> pg merge twice into a destination keyed by uuid with a non-key `seq GENERATED ALWAYS AS IDENTITY` (0.63.0: "column seq can only be updated to DEFAULT"); log_based into that shape with a masked update and an upsert; PG 18 append and merge between two tables with a VIRTUAL generated column (0.63.0: "cannot insert a non-DEFAULT value into column total"): all land and equal their sources |
| <!-- claim: leg.e2e_pg_restore_ddl --> `e2e_pg_restore_ddl.py` | a pg -> pg replace whose new rows break the destination's FK fails naming the FK, and the index and GRANT queued behind it are restored anyway |
| <!-- claim: leg.e2e_pg_identity_generated --> `e2e_pg_identity_generated.py` | pg -> pg append and merge (cursor=id) into a destination with `id GENERATED ALWAYS AS IDENTITY` and a STORED generated column land the source ids, and the generated column computes |
| <!-- claim: leg.e2e_pg_hardening.negscale --> `e2e_pg_hardening.py negscale` | PG15+ numeric(5,-2) / numeric(2,5) land as Decimal(7,0) / Decimal(5,5), values exact |
| <!-- claim: leg.e2e_pg_hardening.longname --> `e2e_pg_hardening.py longname` | a Postgres destination name past 63 bytes is refused, not silently cut |
| <!-- claim: leg.e2e_pg_hardening.fkref --> `e2e_pg_hardening.py fkref` | a Postgres `replace` into a table another table references is refused before anything is copied |
| <!-- claim: leg.e2e_pg_hardening.keepalive --> `e2e_pg_hardening.py keepalive` | every Postgres pool socket carries a TCP keepalive timer (`ss -o`), so a half-open COPY errors instead of hanging |
| <!-- claim: leg.e2e_pg_hardening.multigroup --> `e2e_pg_hardening.py multigroup` | a per-table mode map whose later group fails keeps the report of the group that landed |
| <!-- claim: leg.e2e_my_tls_ca --> `e2e_my_tls_ca.py` | the binlog drain verifies a private CA given as `ssl-ca=` under `verify_identity`; without it the connection is refused |
| <!-- claim: leg.e2e_pg_cdc_hardening.toastpk --> `e2e_pg_cdc_hardening.py toastpk` | an UPDATE beside a 2400-character out-of-line key drains: the key comes from the old image |
| <!-- claim: leg.e2e_pg_cdc_hardening.openstream --> `e2e_pg_cdc_hardening.py openstream` | a streamed transaction left open on the source does not hold a one-shot drain; after its commit every row lands once |
| <!-- claim: leg.e2e_pg_cdc_hardening.lockwait --> `e2e_pg_cdc_hardening.py lockwait` | a TOAST refetch behind an ACCESS EXCLUSIVE lock gives up (lock_timeout) and the rerun lands |
| <!-- claim: leg.e2e_pg_cdc_hardening.missingpg --> `e2e_pg_cdc_hardening.py missingpg` | a masked UPDATE (TOAST untouched) of a row missing at a Postgres destination is refused, not committed as a no-op |
| <!-- claim: leg.e2e_pg_cdc_hardening.missingmy --> `e2e_pg_cdc_hardening.py missingmy` | the same refusal at a MySQL destination |
| <!-- claim: leg.e2e_pg_cdc_hardening.twinkey --> `e2e_pg_cdc_hardening.py twinkey` | keys `abc` and `ABC` in one window both land in a MySQL destination (the delete twin keeps the key's binary collation) |
| <!-- claim: leg.e2e_s3_hardening.amp --> `e2e_s3_hardening.py amp` | an S3 prefix holding `&` (XML-escaped in listings) publishes, and a second replace leaves only the live parts |
| <!-- claim: leg.e2e_s3_hardening.numeric --> `e2e_s3_hardening.py numeric` | a PG15+ numeric(2,4) value (0.0012) lands exact in S3 parquet, not clamped to scale 2 |
| <!-- claim: leg.e2e_ice_hardening.v3 --> `e2e_ice_hardening.py v3` | an Iceberg table of format-version 3 is refused before anything is written |
| <!-- claim: leg.e2e_ice_hardening.numeric --> `e2e_ice_hardening.py numeric` | a PG15+ numeric(2,4) value lands exact in Iceberg (decimal(4,4)) |
| <!-- claim: leg.e2e_ice_hardening.schema --> `e2e_ice_hardening.py schema` | a schema evolved through the catalog during an append refuses the commit; nothing from that load lands |
| <!-- claim: leg.e2e_ice_hardening.void --> `e2e_ice_hardening.py void` | an Iceberg table whose partition spec is only `void` fields (unpartitioned in fact) takes an append |
| <!-- claim: leg.e2e_logbased_dests.ice --> `e2e_logbased_dests.py ice` | the same drain into Iceberg |
| <!-- claim: leg.e2e_logbased_multi --> `e2e_logbased_multi.py` | many tables share ONE replication slot |
| <!-- claim: leg.e2e_cdc_types --> `e2e_cdc_types.py` | bootstrap and drain agree on every type |
| <!-- claim: leg.e2e_cdc_retention --> `e2e_cdc_retention.py` | a schedule paused past retention is refused |
| <!-- claim: leg.e2e_toast_rekey --> `e2e_toast_rekey.py` | a key-changing UPDATE keeps its TOAST cols |
| <!-- claim: leg.e2e_partitioned --> `e2e_partitioned.py` | a partitioned table replicates at all |
| <!-- claim: leg.e2e_relayout --> `e2e_relayout.py` | one window never spans a source table's column change |
| <!-- claim: leg.e2e_my_liveness --> `e2e_my_liveness.py` | a dead binlog peer is noticed |
| <!-- claim: leg.e2e_ch_source --> `e2e_ch_source.py` | ClickHouse -> ClickHouse, RowBinary relayed |
| <!-- claim: leg.e2e_ch_cluster --> `e2e_ch_cluster.py` | a replicated destination is refused, not scattered |
| <!-- claim: leg.e2e_ch_body_cap --> `e2e_ch_body_cap.py` | APITAP_CH_MAX_BODY for proxied ClickHouse |
| <!-- claim: leg.e2e_changelog_ch --> `e2e_changelog_ch.py` | changelog=True on ClickHouse; a masked update under a NUMERIC + bool key resolves |
| <!-- claim: leg.e2e_changelog_my --> `e2e_changelog_my.py` | changelog=True on MySQL |
| <!-- claim: leg.e2e_tls --> `e2e_tls.py` | Postgres TLS, verified not just offered |
| <!-- claim: leg.e2e_tls_mysql --> `e2e_tls_mysql.py` | MySQL TLS, same |
| <!-- claim: leg.e2e_review_gate --> `e2e_review_gate.py` | the findings of the 0.42.0 review, as proofs |
| <!-- claim: leg.e2e_bq_cdc --> `e2e_bq_cdc.py` | CDC into BigQuery via staging + MERGE |
| <!-- claim: leg.e2e_changelog_bq --> `e2e_changelog_bq.py` | changelog=True on BigQuery |
| <!-- claim: leg.e2e_changelog_group --> `e2e_changelog_group.py` | changelog partition/order overrides |
| <!-- claim: leg.e2e_changelog_percolumn --> `e2e_changelog_percolumn.py` | per-column changelog config |
| <!-- claim: leg.e2e_parquet_capped --> `e2e_parquet_capped.py` | parquet pipes fit the memory cage they are planned into |
| <!-- claim: leg.e2e_to_parquet_memory --> `e2e_to_parquet_memory.py` | `apitap.read(...).to_parquet()` of the 10M x 15-col seed in a 256 MB / 0.5-cpu cage, 10 runs: no OOM and memory.peak <= 205 MB on every run (peaks printed, so a pyarrow upgrade that moves the writer's base shows here); one real file read back by DuckDB equals the table (count + integer sums). RED on cand7: 202-235 MB at the planner's default |
| <!-- claim: leg.e2e_iceberg_merge_capped --> `e2e_iceberg_merge_capped.py` | an Iceberg merge delta does not grow memory |
| <!-- claim: leg.e2e_fk_guard --> `e2e_fk_guard.py` | a destination FK into a CDC group is refused before any row moves; an FK whose parent is outside the group drains |
| <!-- claim: leg.e2e_my_charset_guard --> `e2e_my_charset_guard.py` | a non-UTF-8 MySQL string column is refused before a CDC run; utf8mb4 drains clean |
| <!-- claim: leg.e2e_myengine_commit --> `e2e_myengine_commit.py` | a MyISAM/Aria transaction ends on its QUERY `COMMIT` and lands; autocommit beside it too |
| <!-- claim: leg.e2e_tx_cap --> `e2e_tx_cap.py` | one Postgres transaction (UPDATE every row + inserts + deletes) past a 4 MiB `APITAP_TX_BUF_BYTES` spills to disk and replays in chunks, shipped after commit and streamed with a rolled-back savepoint, into ClickHouse MergeTree, ClickHouse tombstone engine and Postgres, each equal to the source; a changelog=True lane still refuses naming why (0.65.0: refused on every lane) |
| <!-- claim: leg.e2e_half_open --> `e2e_half_open.py` | a frozen source fails the drain inside its silence budget; the next run recovers every row |
| <!-- claim: leg.e2e_two_destinations --> `e2e_two_destinations.py` | one source into two destinations: each bootstraps and resumes its own slot |
| <!-- claim: leg.e2e_cdc_progress --> `e2e_cdc_progress.py` | a Postgres drain reports a non-zero count while it is still running |
| <!-- claim: leg.e2e_my_deadline_untracked_tx --> `e2e_my_deadline_untracked_tx.py` | mysql -> ch with `APITAP_MY_WINDOW_SECS=1`: one ~2M-row, 500-byte-padded transaction into an untracked table, then one tracked insert — within three one-shot runs the tracked row lands (deep review 3, R18: the deadline used to break mid-stream inside the untracked transaction, and every run re-read the same bytes, green, forever) |
| <!-- claim: leg.e2e_ch_legacy_dup_readback --> `e2e_ch_legacy_dup_readback.py` | pg -> ch: a masked update on a 0.62.x-shaped destination (tombstone columns, ORDER BY not the key) whose key is live twice reads the NEWEST version back — not the first line the scan reached — and the duplicate leaves the window healed (deep review 3, N2: the readback was a coin flip that could re-land the stale TOAST value) |
| <!-- claim: leg.e2e_slots_retry_budget --> `e2e_slots_retry_budget.py` | pg -> ch, slots=2, `APITAP_MEM_BUDGET=256M`: run 1's bootstrap plans the full cage (nothing drains beside it); the retry's re-bootstrap, with its sibling draining in the same process, plans the share — `mem_limit` halved on its own `[plan]` line, fewer pipes — and both tables land exact (deep review 3, D18: the retry used to load at the full single-table plan beside N-1 drains) |
| <!-- claim: leg.e2e_ch_legacy_tuple_engine --> `e2e_ch_legacy_tuple_engine.py` | pg -> ch: a destination rebuilt into the 0.62.x shape (plain ReplacingMergeTree over ORDER BY tuple()) refuses the drain with the re-bootstrap remedy, its window staying pending — while MergeTree over tuple() and ReplacingMergeTree ORDER BY id both drain and land (deep review 3, D16/R2: the engine's background merges used to fold the whole table into one row on green runs, with no note at all) |
| <!-- claim: leg.e2e_bq_readback_pages --> `e2e_bq_readback_pages.py` | pg -> BigQuery, changelog=True: 2,000 rows with their own 8 KiB out-of-line bodies, one UPDATE of another column on every row; the masked readback (~16 MB) spans several result pages, the drain succeeds, every `U` record carries its whole body and `__current` hashes equal to the source (deep review 1, D3: only the first ~10 MB page was read and the window failed "torn" on every run) |
| <!-- claim: leg.e2e_bq_empty_bootstrap --> `e2e_bq_empty_bootstrap.py` | pg -> BigQuery: a log_based bootstrap of an EMPTY table creates its target (replica and changelog=True), the first window lands; a re-bootstrap from a source emptied since leaves the destination empty, not the old rows (deep review 1, D4: the 0-row guard left no target and every window failed "target does not exist" forever) |
| <!-- claim: leg.e2e_my_cdc_dests.bq --> `e2e_my_cdc_dests.py bq` | MySQL -> BigQuery with BLOB/BINARY/BIT/VARBINARY columns and a BINARY(16) key: the bootstrap lands them BYTES, and hostile bytes (NUL, invalid UTF-8, `\\101`, BIT 0x01, a rekeyed key) through the binlog match the source digest, replica and changelog (0.64.0 refused the columns at the bootstrap; deep review 1, D8: the CDC apply read raw bytes as `\\x`-hex) |
| <!-- claim: leg.e2e_bq_bytes --> `e2e_bq_bytes.py` | pg -> BigQuery: a bytea is BYTES whether the text lane (parallel=2) or the binary lane (parallel=8) ran, every byte exact (NUL, 0xFF, a backslash, `\\x` inside the value, invalid UTF-8, empty, NULL); appends across the lanes land; a target an older release made STRING keeps its hex text on any pipe count; log_based bootstraps BYTES and its inserts, update and delete land exact (0.64.0: STRING holding `\\x`-hex, while the docs said BYTES) |
| <!-- claim: leg.e2e_bq_numeric --> `e2e_bq_numeric.py` | pg -> BigQuery: an unconstrained numeric is BIGNUMERIC on parallel=2 and 8 and every value exact (20 integer digits, 17 digits and .99, scale 36, negative, zero, NULL); a value past 38 fractional digits never lands rounded; a target an older release made FLOAT64 stays FLOAT64 on an append; log_based bootstraps BIGNUMERIC and a WAL update lands exact (0.64.0: FLOAT64, 99999999999999999.99 landed as 1e+17 with no error) |
| <!-- claim: leg.e2e_bq_job_retry --> `e2e_bq_job_retry.py` | pg -> BigQuery replace with a failure injected by the test lever `APITAP_TEST_BQ_FAIL=<load|copy>:<reason>:<n>`: one `backendError` on the copy job or on a file's load job runs again as a new job and the replace lands exact (count, sum, distinct ids, md5 of the text); `invalid` on either fails by name with no retry and leaves the target untouched; six `backendError`s on the copy stop after 5 retries, by name; a malformed lever is refused before the run; no staging left after any case (0.67.2: one `backendError` failed the replace, gate 2026-11-19) |
| <!-- claim: leg.e2e_bq_bool_lanes --> `e2e_bq_bool_lanes.py` | pg -> BigQuery: a Postgres boolean is BOOL whether the text lane (parallel=2) or the binary lane (parallel=8) ran, and an append across the two lands with the right values; a target an older release made INT64 keeps working on the text lane and the binary lane refuses it naming `mode='replace'`, landing nothing (deep review 2, N19: the type flipped with the pipe count) |
| <!-- claim: leg.e2e_bq_cluster_keys --> `e2e_bq_cluster_keys.py` | pg -> BigQuery: changelog=True on a float8 key bootstraps and applies; an explicit `order_by` naming a float column is refused by name and type; a 1M-row replica keyed (unconstrained numeric, int) bootstraps clustered on `id` alone (deep review 3, R22: CLUSTER BY on the FLOAT64 key failed every bootstrap) |
| <!-- claim: leg.e2e_bq_state_dml --> `e2e_bq_state_dml.py` | pg -> BigQuery, 12 tables appended in one run, twice: no LOAD job writes `_apitap_state` (asked of INFORMATION_SCHEMA.JOBS_BY_USER), every table has its state row, and the second run carries only the new rows (deep review 1, D19: one load job per table per run spent the shared state table's 1,500 modifications a day) |
| <!-- claim: leg.e2e_ice_cloud_catalogs --> `e2e_ice_cloud_catalogs.py` | AWS S3 Tables (`s3tables` SigV4 + double-encoded ARN + vended S3 creds), AWS Glue REST (`glue` SigV4 + vended S3 creds), and GCP BigLake (`gs://` + RSA-2048 JWT OAuth2 + `x-goog-user-project` + multi-level namespace + vended `gcs.oauth2.token` + 256 KiB resumable uploads + Range GET) verified end-to-end from Postgres & MySQL across `replace`, `append`, `merge`, and `log_based` CDC with DuckDB/Avro/Parquet exactness checks |
| <!-- claim: leg.e2e_ice_prod_cdc --> `e2e_ice_prod_cdc.py` | `v0.72.0` production-grade Iceberg CDC: automatic schema evolution (`ADD COLUMN` monotonic `field_id`, `DROP COLUMN` + re-add, safe widening `int->long` / `float->double` / `decimal(p1,s)->decimal(p2,s)`, loud refusal on incompatible drift across PG/MySQL `log_based` & `merge`), composite PK multi-column `equality_ids` deletes + composite TOAST refetch, 1-commit batched multi-window REST drains + smooth MySQL->Iceberg `replace` live progress & single-table `tables=[...]` fan-in, and Iceberg v2 manifest `lower_bounds`/`upper_bounds` + `value_counts`/`null_value_counts`/`nan_value_counts`, verified bit-exact via DuckDB `1.5.5` |

## Multi-table on the tiny box — TPC-H, 10 × 1M rows, 256 MB / 0.5 CPU

The multi-table release (`tables=[…]` / `schema=`) was benchmarked on REAL TPC-H
data: 10 tables × 1,000,000 rows each (lineitem ×3 — 16 columns, composite key,
TID path; orders ×3 — integer PK, range path; customer ×2; supplier ×2), sliced
from a scale-factor-15 TPC-H Postgres. Route PG→PG. The TOOL runs in a docker
container capped at `--cpus=0.5 --memory=256m`; both databases are stock,
uncapped. Latest released versions; per-tool cap 40 min; per-table checksums
(count + key sum + amount sum) gate every result.

| Tool | Multi-table mode | Wall | Peak RSS | Checksums |
|---|---|---:|---:|---|
| **apitap 0.6.0** | one call, `schema="public"` | **33 s** | **52 MB** | **10/10** |
| dlt 1.29.0 (pyarrow) | native `table_names=[…]` | OOM-killed at 7 s (rc 137) | >256 MB | 0/10 — nothing landed |
| dlt 1.29.0 (default) | native `table_names=[…]` | OOM-killed at 13 s (rc 137) | >256 MB | 0/10 — nothing landed |
| ingestr 1.1.0 | none for SQL copies — looped 10 invocations | 327 s | 194 MB | 10/10 |

Whether the others can run tables in parallel: **dlt: yes, natively** —
`sql_database(table_names=[…])` extracts tables through worker pools; on this
box that same fan-out is what pushes it past 256 MB before a single row lands
(both backends, within seconds). **ingestr: no** — `--source-table` takes one
table per invocation (multi-table exists only in its CDC mode), so its
multi-table story is a sequential loop, which does finish, 10× slower than
apitap's single call.

Honest note on apitap's own number: at 0.5 CPU the budget heuristic resolves to
ONE pipe, so the tables effectively stream one after another — the win here is
the engine's per-byte cost and bounded memory (52 MB used of 256 MB), not
cross-table concurrency. The concurrency shows on bigger boxes: on 16 cores the
same one-call multi-table run is ~2.1× faster than looping `transfer()`
per table, at identical peak RSS. Raw log: [`tinybox-tpch-raw.log`](tinybox-tpch-raw.log).

### Scaled up: 10 × 5M rows (50M, ~8 GB) — same 256 MB / 0.5 CPU box

Same setup, five times the data (lineitem and orders are pure 5M slices of the
SF-15 TPC-H; customer/supplier cycled). This run also answers "can the others
parallelize?" empirically, giving each tool its best available mode:

| Tool / mode | Wall | Peak RSS | Tables intact |
|---|---:|---:|---|
| **apitap** — one call, `schema=` | **168 s (2.8 min)** | **53 MB** | **10/10** |
| ingestr — sequential loop (its default) | 1,238 s (20.6 min) | 193 MB | 10/10 |
| ingestr — `--extract-partition-by` (intra-table parallel) | **refused**: `incremental-strategy "replace" cannot be combined with extract partitioning` — its parallelism is for bounded/incremental reads only, not full copies | — | 0/10 |
| ingestr — 10 invocations in parallel (shell) | 433 s | 188 MB | **3/10** — 7 processes OOM-killed inside the shared 256 MB |
| dlt (pyarrow, native `table_names` multi) | OOM-killed at 7 s | >256 MB | 0/10 |
| dlt (default) | OOM-killed at 14 s | >256 MB | 0/10 |

So on a full-table copy at this box size, neither competitor has a *usable*
parallel mode: dlt's native multi-table fan-out is what OOMs it, ingestr's
intra-table partitioning rejects `replace` loads outright, and OS-level
parallel ingestr silently loses 7 tables of 10. apitap's shared-budget
concurrency is the same code path that runs 10/10 checksum-clean in 53 MB —
and note the memory: 1M/table → 52-53 MB, 5M/table → 53 MB. The ceiling does
not move with data size, by construction.

An explicit `parallel=4` on this box (mixed-size workload) is ~1.4× faster
than the auto budget (the CPU heuristic resolves to 1 pipe on a 0.5-CPU
cgroup; memory would allow more) — the knob is there when you want it. Raw
log: [`tinybox-tpch5m-raw.log`](tinybox-tpch5m-raw.log).

## Postgres → GCS (files): apitap vs ingestr vs dlt

Same methodology as every other table here: same box, one tool at a time in a
`--cpus=16 --memory=4g` container, stock Postgres, the ingestr benchmark
schema, and **every output downloaded back from the bucket and
checksum-validated** (count | sum(id) | md5(small_str ordered)) before a time
counts. All five 1M outputs matched the source exactly — including ingestr's
and dlt's. Reproduce with [`run-gcs.sh`](run-gcs.sh); raw log in
[`gcs-showdown-raw.log`](gcs-showdown-raw.log).

**1M rows, PG → GCS:**

| tool | output | time | vs apitap |
|---|---|---|---|
| **apitap** `format=csv` | one composed `.csv.gz` | **4.7 s** | — |
| **apitap** `format=parquet` | 8 ZSTD part files | **5.3 s** | — |
| ingestr 1.0.75 (`gs://` dest) | 1 parquet file | 14.2 s | 3.0× |
| dlt `filesystem` + pyarrow backend | 4 parquet files | 42.6 s | 9.1× |
| dlt `filesystem` default backend | 4 parquet files | 173.8 s | **37×** |

**10M rows** (tools that finished 1M fast enough to attempt; dlt extrapolates
to ~7 min (pyarrow) / ~29 min (default) and was not run):

| tool | time | vs apitap |
|---|---|---|
| **apitap** `format=csv` | **15.5 s** | — |
| **apitap** `format=parquet` | **18.2 s** | — |
| ingestr 1.0.75 | 124.3 s | 8.0× |

Notes for fairness: ingestr's `gs://` destination also writes parquet, so the
parquet rows are apples-to-apples; dlt numbers use its documented `filesystem`
destination with `loader_file_format="parquet"`, fresh `pipelines_dir` per run,
and its faster pyarrow backend shown separately (its best case). apitap was
the gcs-feature build later released as-is (the dist wheel's sha256 is the
release). The bucket lived in `us-east1`; all tools shared the same network
path.

## Postgres → MySQL: apitap vs ingestr vs dlt

The 25th route (apitap 0.13.0's pgcopy-binary → `LOAD DATA` transcoder),
head-to-head on the same box. Each tool ran in an identical uncapped
`python:3.12-slim` container on the host network, against the same stock
Postgres source and stock MySQL 8 destination (both loopback Docker
containers), moving the ingestr benchmark table. **Every destination table
was checksum-validated** (count | sum(id) | md5(small_str ordered)) against
the source before a time counted — all four 1M outputs and both 10M outputs
matched exactly. Reproduce with [`run-mysql-dest.sh`](run-mysql-dest.sh);
raw log in [`pgmy-showdown-raw.log`](pgmy-showdown-raw.log).

dlt (1.29.0) has no native MySQL destination; its documented path is the
generic `sqlalchemy` destination (pymysql), shown with both its default and
its faster pyarrow source backend. ingestr was v1.1.1, warm run reported
(cold and warm were within 8%).

**1M rows, PG → MySQL:**

| tool | time | vs apitap |
|---|---|---|
| **apitap** | **6.4 s** | — |
| ingestr 1.1.1 | 32.8 s | 5.1× |
| dlt 1.29.0 `sqlalchemy` + pyarrow backend | 181.5 s | 28× |
| dlt 1.29.0 `sqlalchemy` default backend | 329.7 s | **52×** |

**10M rows** (dlt extrapolates to ~30 min (pyarrow) / ~55 min (default) and
was not run):

| tool | time | vs apitap |
|---|---|---|
| **apitap** | **64.3 s** | — |
| ingestr 1.1.1 | 366.4 s | 5.7× |

The shape mirrors every other route here: apitap streams Postgres binary
COPY and renders MySQL's `LOAD DATA` text dialect in-flight (one bulk-load
statement per pipe), while the Python tools decode rows into Python/Arrow
objects and re-insert them through SQLAlchemy. MySQL's own `LOAD DATA`
ingest speed is the floor on this route for every tool — apitap sits close
to it.

## PG → S3-compatible (MinIO) — the s3:// route's birth certificate

10M rows into Parquet-on-MinIO, every tool capped at 16 vCPU / 4 GB, 600 s
kill, and the SAME read-back validation for everyone: DuckDB reads each tool's
parquet straight off the object store and checksums it against Postgres.
Raw: [s3-showdown-raw.log](s3-showdown-raw.log).

| tool | wall | peak mem | read-back checksum |
|---|---|---|---|
| **apitap** (`s3://`, 8 pipes) | **14.5 s** | 758 MB | **MATCH** |
| ingestr v1.1.15 (S3 dest) | — | 4096 MB (= the cap) | **OOM-killed, 0 objects landed** |
| dlt 1.29.1 (filesystem+parquet, pyarrow) | 379.2 s (26×) | 2214 MB | MATCH |

ingestr read all 10M rows at ~228K rows/s (~1.3 cores) and was then killed by
the kernel before writing a single object — the extract-then-load buffer
crossed 4 GiB. dlt landed correct data (one 767 MiB parquet) at 26× apitap's
wall time. Note dlt emits JSON columns with schema-coercion warnings; the
checksum columns here (count, sum) pass — a full 16-aggregate cross-check of
its JSON handling is future work.

## PG → Google Cloud Storage — same fight, Google's object store

10M rows into Parquet-on-GCS (real GCS, Montreal region, uploaded over the
public internet from the OVH box), uniform 16 vCPU / 4 GB caps, validation by
DuckDB reading every tool's objects back through GCS's S3-compat endpoint.
Raw: [gcs-showdown-raw.log](gcs-showdown-raw.log).

| tool | wall | peak mem | read-back checksum |
|---|---|---|---|
| **apitap** (`gcs://`, 8 pipes) | **16.3 s** | 787 MB | **MATCH** |
| ingestr v1.1.15 | OOM-killed at 52 s | 4096 MB (= the cap) | **0 objects landed** |
| dlt 1.29.1 (filesystem + pyarrow) | 383.3 s (23.5×) | 1708 MB | MATCH |

The same shape as the S3 showdown, on a different cloud: ingestr read all 10M
rows (≈208K rows/s) and was killed by the kernel during its load stage with
nothing written; dlt landed correct data at 23.5× apitap's wall. Both of
apitap's GCS formats also validate at 1M (`format=parquet` and the composed
single-object `format=csv`) — counts and `sum(id)` exact.

## Constrain the tool, not the databases — PG → ClickHouse at 256 MB

The other tables here cap *everything* — tool and databases alike. This one caps
only the **tool**: source Postgres and destination ClickHouse are ordinary
servers, and the transfer process runs inside a container held to a fixed
memory and CPU ceiling. That isolates what a bounded-memory claim
actually turns on: how much RAM the mover itself needs.

Same protocol as everything else: one run at a time (concurrent runs distort
each other's timings), each in a fresh container, and **the destination row
count is read back and must match before a time counts**. Every number below is
verified. This is the rig behind **[apitap.dev/lab](https://apitap.dev/lab)** —
you can run these exact comparisons in a browser, no install.

**1,000,000 rows:**

| tool | tool box: 256 MB / 0.5 vCPU | tool box: 1 GB / 2 vCPU |
|---|---|---|
| **apitap 0.13.0** | **6.4 s** | **6.8 s** |
| ingestr 1.1.1 | 46.0 s | 12.9 s |
| dlt 1.29 + pyarrow | **OOM-killed** (exit 137) | 45 s |

**5,000,000 rows:**

| tool | tool box: 256 MB / 0.5 vCPU | tool box: 1 GB / 2 vCPU |
|---|---|---|
| **apitap 0.13.0** | **25.6 s** | **29.1 s** |
| ingestr 1.1.1 | 201 s | 62.1 s |
| dlt 1.29 + pyarrow | **OOM-killed** (exit 137, ~9 s in) | 208 s |

Three things worth reading off this:

- **dlt dies at 256 MB at either size** — it materializes the result set through
  pyarrow, so the ceiling is hit before the data is. Giving it 1 GB fixes the
  crash and it completes, ~7× slower than apitap.
- **ingestr survives 256 MB** — it streams, so it fits; it just crawls (46 s vs
  6.4 s at 1M, 201 s vs 25.6 s at 5M). Surviving a small box and being fast on
  one are different properties.
- **apitap barely notices the box.** 5M in 25.6 s at 256 MB vs 29.1 s at 1 GB —
  and the *smaller* box is marginally faster, because at 0.5 vCPU apitap opens
  fewer parallel pipes, which means less insert contention at ClickHouse. Its
  memory is bounded by design (chunk buffers), not by how much you hand it.

Caveat, stated plainly: the databases here are ordinary-sized. A 1.5 GB
ClickHouse cannot *receive* a 5M-row insert regardless of which tool sends it —
that is a destination limit, not a mover's, and conflating the two would make
any tool look broken.
